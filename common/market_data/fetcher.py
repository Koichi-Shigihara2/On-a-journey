"""
common/market_data/fetcher.py

yfinance統合層のデータ取得モジュール（BACKLOG [[MARKETDATA-LAYER-CONSTRUCTION-1]]、
2026-08-08確定の設計に基づく実装）。3つの独立したサブレイヤーごとに
取得関数を提供する:

    fetch_daily_prices(symbols)      日次価格層   → daily/{SYMBOL}.json
    fetch_weekly_attributes(symbols) 週次準静的属性層 → attributes/{SYMBOL}.json
    fetch_analyst_events(symbols)    イベント履歴層  → analyst_history/{SYMBOL}.json

backfill_daily_prices(symbols, period="1y") は一過性ツール（定期cronには
組み込まない、backfill_tech_pulse.py型）。日次収集開始前の過去分を一括
取得し、200日移動平均（get_ma_deviation(window=200)）等が即座に計算可能な
状態までdaily/を埋める。手動実行専用（CLIの--backfillフラグ経由）。

いずれも保存前に恒等式検証（validate_price_record / validate_attributes_record）
を行うが、検証失敗時も保存は拒否しない（_validation_warningsフィールドに
記録した上で保存継続（検知のみ・自動修正なし。SEC 層の検査ログ〈段7d で削除〉と同じ方針だった）、日次連続性に穴を作らないため）。
警告は各レコードの_validation_warningsと標準出力に出す（検証の結果を別に書いた
{SYMBOL}/market_data_violations_log.jsonは読み手0件のため2026-10-22に削除、
[[OUTPUT-INVENTORY-CHECK-1]]の市場データ層の段階2）。

daily/・attributes/・analyst_history/の書き込みは全て
tempfile→os.replace()でアトミック化する（BACKLOG確定事項3）。

本番消費者切替（BACKLOG着手順序4）が開始しており、
src/value/tanuki_valuation/beta_fetcher.py がcommon.market_data.reader
経由で本モジュールの生成データ（attributes/）に依存する最初の消費者と
なった（2026-08-11）。残り7本番消費者・2診断ツール・2周辺ツールの切替は
順次対応する。
"""

import json
import math
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional

import pandas as pd
import yaml
import yfinance as yf

# ── パス設定 ──────────────────────────────────────────────
MARKET_DATA_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.dirname(os.path.dirname(MARKET_DATA_DIR))  # common/market_data -> common -> リポジトリルート
_MONITOR_TICKERS_YAML = os.path.join(_REPO_ROOT, "config", "monitor_tickers.yaml")

# common.yfinance_utils.safe_yf_ticker()（リトライ2回・待機3秒）経由で
# .info を呼ぶための準備（src/value/tanuki_valuation/beta_fetcher.pyと同型
# パターン）。本ファイルはGitHub Actions上で`python common/market_data/
# fetcher.py ...`のようにスクリプトとして直接実行されるため、リポジトリ
# ルートがsys.pathに乗っていないと`from common.yfinance_utils import ...`
# が失敗する（相対importは`python -m`経由でない直接実行では使えないため
# 採用しない。実測確認済み）。
_repo_str = str(_REPO_ROOT)
if _repo_str not in sys.path:
    sys.path.insert(0, _repo_str)

try:
    from common.yfinance_utils import safe_yf_ticker as _safe_yf_ticker
    _USE_SAFE_YF = True
except ImportError:
    _USE_SAFE_YF = False

# 指数/ETF/商品ユニバース（既存消費者12ファイルの実使用実態から抽出、
# BACKLOG [[MARKETDATA-LAYER-CONSTRUCTION-1]]投資調査参照）。網羅リストでは
# なく、本番消費者切替時（着手順序3・4）に個別ファイルの参照銘柄と突合して
# 追加検討する前提の初期セット。
INDEX_ETF_COMMODITY_SYMBOLS: List[str] = [
    # 指数（Market Pulse: collect_and_send.py）
    "^GSPC", "^IXIC", "^DJI", "^NYA", "^RUT", "^VIX", "^VIX9D", "^TNX", "^N225",
    # ETF（Market Pulse: collect_and_send.py・breadth_calculator.py）
    "SPY", "QQQ", "GLD", "TLT", "HYG",
    # ETF（Market Pulse: collect_and_send.py、[[MARKETDATA-LAYER-
    # CONSTRUCTION-1]]着手順序4-6事前調査で判明した未収録分。IVW/IVEは
    # sentiment_scoreのgrowth_value〈9.0%〉、LQDはhyg_lqd_dir〈10.8%〉の
    # 算出に必須、2026-08-11追加）
    "IVW", "IVE", "LQD",
    # 商品先物（Market Pulse: collect_and_send.py）
    "CL=F", "GC=F",
    # 為替（Market Pulse: collect_and_send.py、ドル円表示専用。同事前調査で
    # 発見、2026-08-11追加）
    "JPY=X",
    # ETF（Market Pulse: breadth_calculator.py、[[MARKETDATA-LAYER-
    # CONSTRUCTION-1]]着手順序4-7事前調査で判明した未収録分。RSPは
    # fetch_rsp_spy_divergence()〈sentiment_scoreのrsp_spy_divergence
    # 10.0%〉の算出に必須、2026-08-11追加。SPYは既収録）
    "RSP",
    # ETF（Market Pulse: collect_and_send.py::collect_asset_flow()、
    # [[MARKETDATA-COLLECT-ASSET-FLOW-UNTRACKED-1]]で判明した未収録分。
    # SHV（超短期国債ETF）は資産フロー可視化7資産中の1つで唯一未収録
    # だったため_fetch_hist_legacy()の対象として残存していた、2026-08-13追加）
    "SHV",
    # Market Pulse 実装B（指示書㉖、2026-09-30）: 段階1・6のSOX、段階5のセクター4象限（セクターETF11本）、
    # 段階6の内訳（ドル指数）、^NDX（NASDAQ100。段階1の補足）。2021-01-01からバックフィル済み
    "^SOX", "^NDX", "DX-Y.NYB",
    "XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC",
    # Market Pulse 実装C（指示書㉗）: 段階8の先物の日足（S&P500先物・NASDAQ100先物・日経平均CME先物〈円建て〉）。
    # 表示用の最新値は取得時刻つきで別に取る（src/market/market_pulse/futures_snapshot.py）
    "ES=F", "NQ=F", "NIY=F",
    # 相場の局面（src/market/regime/regime.py、2026-12-25）: 急な下げの計器「銅 ÷ 金」の銅（3か月の変化だけを使う）
    "HG=F",
]


# ── 汎用ユーティリティ ────────────────────────────────────

def _resolve_base_dir(base_dir: Optional[str]) -> str:
    return base_dir if base_dir is not None else MARKET_DATA_DIR


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _numeric_or_none(value: Any) -> Optional[float]:
    """yfinance .infoの数値フィールドをNoneへ正規化する型ガード。

    ZETAの`trailingPE`が文字列"Infinity"として返るケースを実測確認済み
    （[[MARKETDATA-TRAILING-PE-STRING-INFINITY-1]]）。boolはPythonの
    isinstance(x, int)がTrueになる罠があるためint判定より先に除外する。
    """
    if isinstance(value, bool):
        return None
    if not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _dedupe_symbols(symbols: Optional[List[str]]) -> List[str]:
    seen = set()
    result: List[str] = []
    for s in symbols or []:
        s = str(s).strip().upper()
        if not s or s in seen:
            continue
        seen.add(s)
        result.append(s)
    return result


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if f != f:  # NaN
        return None
    return f


def _to_int(value: Any) -> Optional[int]:
    f = _to_float(value)
    return int(f) if f is not None else None


def _to_str_or_none(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return str(value)


from common.json_io import atomic_write_json as _atomic_write_json  # noqa: E402,F401  JSONの書き込みの1か所（規則10）


from common.json_io import load_json_or_default as _load_json  # noqa: E402,F401  JSONの読み込み（無い・壊れているときは既定値）の1か所


# ── NYSE営業日カレンダー（BACKLOG確定事項1） ──────────────

# 暦（NYSE・銘柄ごとの取引日）・日足の確定時刻と暫定の足・S&P500の構成銘柄は common/market_data/calendar_universe.py に置く
# （[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]、2026-10-23）。ここでは読み込んで使う
from common.market_data.calendar_universe import (  # noqa: E402
    FUTURES_SYMBOLS, bar_final_at, exchange_trading_days, is_flat_futures_bar, is_provisional_bar, is_symbol_trading_day,
    sp500_constituents,
)


# ── 保存前検証（BACKLOG確定事項5） ────────────────────────

def validate_price_record(record: Dict[str, Any]) -> List[str]:
    """日次価格レコードの恒等式検証。検証失敗時も保存は拒否しない
    （呼び出し側が_validation_warningsとして記録した上で保存する）。

    検証項目:
        - open/high/low/close（存在するもののみ） > 0
        - volume > 0
        - high >= close >= low
        - fifty_two_week_high >= fifty_two_week_low（両方存在する場合のみ。
          fetch_daily_prices()は.history()/yf.download()のみを使うため
          通常はこのフィールド自体が存在しない。将来的にyfinance側の値を
          付与するケースに備えた任意項目）
    """
    warnings: List[str] = []

    for field in ("open", "high", "low", "close"):
        if field not in record:
            continue
        value = record.get(field)
        if value is None or not (isinstance(value, (int, float)) and value > 0):
            warnings.append(f"{field} must be > 0 (got {value!r})")

    if "volume" in record:
        volume = record.get("volume")
        if volume is None or not (isinstance(volume, (int, float)) and volume > 0):
            warnings.append(f"volume must be > 0 (got {volume!r})")

    high, close, low = record.get("high"), record.get("close"), record.get("low")
    if high is not None and close is not None and low is not None:
        if not (high >= close >= low):
            warnings.append(
                f"expected high >= close >= low (got high={high}, close={close}, low={low})"
            )

    wk_high = record.get("fifty_two_week_high")
    wk_low = record.get("fifty_two_week_low")
    if wk_high is not None and wk_low is not None:
        if not (wk_high >= wk_low):
            warnings.append(
                f"expected fifty_two_week_high >= fifty_two_week_low "
                f"(got high={wk_high}, low={wk_low})"
            )

    return warnings


def validate_attributes_record(record: Dict[str, Any]) -> List[str]:
    """週次属性レコードの恒等式検証（時価総額 ≈ 株価×発行済株式数）。

    許容範囲: 相対2%または絶対$1,000,000のいずれか大きい方
    （common/sec_data/parser.py の _BS_IDENTITY_TOL_REL=0.02 を踏襲し、
    小型株向けに絶対フロアを追加。BACKLOG確定事項5）。
    current_price/shares_outstanding/market_cap のいずれかが欠落している
    場合（指数等）は検証をスキップする。
    """
    warnings: List[str] = []
    price = record.get("current_price")
    shares = record.get("shares_outstanding")
    reported_mcap = record.get("market_cap")

    if price is not None and shares is not None and reported_mcap is not None:
        computed_mcap = price * shares
        tolerance = max(reported_mcap * 0.02, 1_000_000)
        if abs(computed_mcap - reported_mcap) > tolerance:
            warnings.append(
                f"market_cap mismatch: reported={reported_mcap}, "
                f"computed(price*shares)={computed_mcap}, tolerance={tolerance}"
            )

    return warnings


# ── 日次価格層 ────────────────────────────────────────────

def _download_historical_bars(symbols: List[str], period: str = "5d",
                               start: Optional[str] = None) -> Dict[str, List[Dict[str, Any]]]:
    """yf.download()で複数銘柄の日足を一括取得し、銘柄ごとのOHLCVレコード
    のリスト（日付昇順）を返す（取得できなかった銘柄はキーごと欠落する）。
    日次バッチ（直近1件のみ使用）とバックフィル（全件使用）の共通実装。

    start（'YYYY-MM-DD'形式、省略可）を指定した場合はperiodを無視し
    yf.download(symbols, start=start, ...)で日付範囲を直接指定する
    （[[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-8前提作業1、
    2026-08-11追加）。`period="5y"`は「本日から遡って5年」を意味し
    時間経過で開始日がスライドするため、hypecore.py切替が要求する固定
    開始日（2021-01-01）を正確に満たせない（事前調査で実測: period="5y"
    は2021-08-11開始と約7ヶ月不足、period="max"は1980年からと約8.2倍の
    過剰取得と判明）。start指定はこの両方の問題を解消する。
    """
    if not symbols:
        return {}
    try:
        if start is not None:
            raw = yf.download(symbols, start=start, group_by="ticker",
                               auto_adjust=False, progress=False, threads=True)
        else:
            raw = yf.download(symbols, period=period, group_by="ticker",
                               auto_adjust=False, progress=False, threads=True)
    except Exception as e:
        print(f"   [WARN] yf.download失敗: {e}")
        return {}
    if raw is None or raw.empty:
        return {}

    results: Dict[str, List[Dict[str, Any]]] = {}
    for symbol in symbols:
        try:
            if isinstance(raw.columns, pd.MultiIndex):
                if symbol not in raw.columns.get_level_values(0):
                    print(f"   [{symbol}] データが取得結果に含まれない（スキップ）")
                    continue
                sub = raw[symbol]
            else:
                sub = raw
            sub = sub.dropna(how="all")
            if sub.empty:
                print(f"   [{symbol}] データが空（スキップ）")
                continue
            bars: List[Dict[str, Any]] = []
            for idx, row in sub.iterrows():
                bars.append({
                    "date": idx.strftime("%Y-%m-%d"),
                    "open": _to_float(row.get("Open")),
                    "high": _to_float(row.get("High")),
                    "low": _to_float(row.get("Low")),
                    "close": _to_float(row.get("Close")),
                    "volume": _to_int(row.get("Volume")),
                })
            results[symbol] = bars
        except Exception as e:
            print(f"   [{symbol}] データ解析エラー: {e}")
    return results


# ── 日足の行の書き込み（[[MARKETDATA-DAILY-ROW-WRITE-1]]、2026-11-03） ─────────────────────────
# daily/{SYMBOL}.json の行を書くのは write_daily_rows だけ（毎日の取得・暫定の行の置き換え・終値の無い行の取り直し・
# 過去分の取り込み〈--backfill、登録のStep 1.5〉・抜けた取引日の取り直し・暫定の印の付け直し・足なしの印は、みなこれを呼ぶ。
# 直接書く場所は tests/test_market_data_daily_write.py の DAILY_WRITE_ALLOWED の1か所で禁止）。
#   - 確定の行（`_provisional`でなく終値のある行）は上書きしない。値（open・high・low・close・volume・限月の欄）が違う行が来たら
#     書かずに _daily_rejected_overwrites.json に記録する（どの行・どの項目・前と新しい値・どの経路）。同じ値なら何もしない
#   - 直すのは理由を指定した経路だけ（CORRECTION_REASONS: 株式分割の調整・暫定の行の確定・明示の修正）。行の`_corrections`に
#     前の値・理由・時刻を残す
#   - 確定していない行（暫定の印・終値の無い行）は新しい足で置き換える（暫定の行の確定・終値の取り直しはここ）
#   - 暫定の印は、書く行すべてに同じ判定（calendar_universe.is_provisional_bar〈先物の平らな足・^N225の出来高0・確定時刻の前〉）で付ける
#   - 印だけを変える経路（reason=MARK_ONLY: --repair-provisional の印・足なしの印・先物の限月の切り替えの印）は値を変えられない
# 以前は経路ごとに書き方が違い、--backfill（登録のStep 1.5も）は既存の確定の行も取り直した値で上書きし（2026-10-26、FINDINGS）、
# 暫定の印は毎日の取得の時にだけ付いていた
DAILY_REJECT_LOG = "_daily_rejected_overwrites.json"
DAILY_REJECT_KEEP_DAYS = 90
CORRECTION_REASONS = {
    "split_adjust": "株式分割の調整",
    "provisional_final": "暫定の行の確定",
    "manual": "明示の修正",
    "auto_refresh": "確定後（前の値を取ったのが引けの24時間より後）の自動の取り直し",
}
# 確定の行を新しい足で上書きするが、台帳（_corrections）には残さない取り直し（引けの24時間以内の確定前後の揺れ。
# [[DAILY-BAR-REFRESH-1]]）。理由の決まりには入れない（台帳に載る理由ではない）
REFRESH_QUIET = "refresh"
REFRESH_DAYS = 2                 # 毎回の取得で取り直す直近の営業日の数
REFRESH_CLOSE_TOLERANCE = 0.01   # close がこれを超えて違う行は上書きせず印を付けて報告する（STEP 0 の決まり）
REFRESH_SETTLE_HOURS = 24        # 前に保存した値を取った時刻が、確定時刻からこの時間より後だった足が動いたときだけ台帳に残す
# 行に残す「この値を取った時刻」（UTC。write_daily_rows が取得・取り直し・暫定の確定で行を書くときに付ける）。台帳に残すかの判定だけが読む。
# Daily は1日1回なので、各足の2回目の取得（引けの約+24.5時間）は確定前の値が確定しただけで、「取り直した時点で24時間を過ぎている」
# では毎日ほぼ全銘柄が台帳に載った（2026-12-09、565行）。行に前の取得の時刻が無い（この欄の前の行）ときは台帳に残さない
FETCHED_AT = "_fetched_at"
REFRESH_CONFLICT_MARK = "_refresh_close_conflict"
_REFRESH_FIELDS = ("open", "high", "low", "close", "volume")
# Yahooが ^GSPC と同じ出来高の数字を返す指数（2026-12-04、11-25〜12-02 の ^NYA・^RUT は ^GSPC と一致）。出来高は「無し」として扱う:
# 取得では0にそろえ、取り直しでは出来高を上書きせず、読む側（reader）は None で返す。過去の行は書き換えない
NO_VOLUME_SYMBOLS = ("^NYA", "^RUT")


def _volume_not_refreshed(symbol: str) -> bool:
    """取り直しで出来高を上書きしない銘柄: ^で始まる指数と DX-Y.NYB。保存した出来高は全日が引けの+25分の同じ途中の値で日どうしの比が
    一貫しているが、Yahooの今の値（確定した全日分）に替えると、前日までが確定値・最新日だけ途中の値になり、前日比出来高比が偏る
    （^GSPC は保存/Yahoo 中央値0.58、12-03 の出来高比 1.04→0.60、Market Pulse の Distribution 判定が動かなくなる）。2026-12-04"""
    return symbol.startswith("^") or symbol == "DX-Y.NYB"
MARK_ONLY = "mark"
# 印の欄（値ではない）。_contract_roll は先物の限月の切り替えの印（"confirmed"・"possible"、common/market_data/futures_roll.py、
# [[EXTERNAL-SOURCE-CHANGE-WATCH-1]] B3、2026-11-04）。印だけを変える経路で付け、確定の行は値が同じなら印も含めてそのまま残る
_MARK_KEYS = ("_provisional", "_no_yahoo_bar", "_contract_roll", "_refresh_close_conflict")


def _row_values(r: Dict[str, Any]) -> Dict[str, Any]:
    """行の値（印・検証の警告・訂正の記録〈_で始まる欄〉と日付を除く）"""
    return {k: v for k, v in r.items() if not k.startswith("_") and k != "date"}


def _is_replaceable(r: Dict[str, Any]) -> bool:
    """確定していない行（暫定の印・終値の無い行）か"""
    return bool(r.get("_provisional")) or not _has_valid_close(r)


def _diff_fields(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    ov, nv = _row_values(old), _row_values(new)
    return {k: {"old": ov.get(k), "new": nv.get(k)} for k in sorted(set(ov) | set(nv)) if ov.get(k) != nv.get(k)}


def _log_rejected(base_dir: str, rejects: List[Dict[str, Any]], now: datetime) -> None:
    """拒んだ上書きの記録（同じ行・同じ新しい値は1件にまとめ、回数と最後の時刻を更新する。DAILY_REJECT_KEEP_DAYS日より前のものは捨てる）"""
    path = os.path.join(base_dir, DAILY_REJECT_LOG)
    doc = _load_json(path, default={"entries": []})
    at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    floor = (now - timedelta(days=DAILY_REJECT_KEEP_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    entries = [e for e in doc.get("entries", []) if (e.get("last_at") or "") >= floor]
    index = {(e["symbol"], e["date"], json.dumps({k: v["new"] for k, v in e["fields"].items()}, sort_keys=True)): e for e in entries}
    for r in rejects:
        key = (r["symbol"], r["date"], json.dumps({k: v["new"] for k, v in r["fields"].items()}, sort_keys=True))
        e = index.get(key)
        if e is None:
            e = {**r, "first_at": at, "last_at": at, "count": 0}
            entries.append(e)
            index[key] = e
        e["last_at"], e["count"] = at, e["count"] + 1
    doc = {"note": "確定の行への違う値の上書きを拒んだ記録（common/market_data/fetcher.py::write_daily_rows、[[MARKETDATA-DAILY-ROW-WRITE-1]]）。"
                   "直すなら理由を指定して write_daily_rows(reason=...) を呼ぶ",
           "entries": sorted(entries, key=lambda e: (e["symbol"], e["date"], e["first_at"]))}
    _atomic_write_json(path, doc)


def write_daily_rows(symbol: str, rows: List[Dict[str, Any]], base_dir: str, now: Optional[datetime] = None,
                     source: str = "", reason: Optional[str] = None, note: str = "") -> Dict[str, List[str]]:
    """daily/{symbol}.json に行を書く唯一の関数（規則は上の説明）。日付ごとの結果
    {"added", "replaced", "corrected", "marked", "unchanged", "rejected"}（日付の一覧）を返す。
    reason: None（ふつうの書き込み）・CORRECTION_REASONS のキー（確定の行を直す）・MARK_ONLY（印だけを変える）"""
    if reason is not None and reason not in (MARK_ONLY, REFRESH_QUIET) and reason not in CORRECTION_REASONS:
        raise ValueError(f"直す理由が決まりに無い: {reason}（{sorted(CORRECTION_REASONS)}・{MARK_ONLY}・{REFRESH_QUIET}）")
    now = now or datetime.now(timezone.utc)
    path = os.path.join(base_dir, "daily", f"{symbol}.json")
    payload = _load_json(path, default={"symbol": symbol, "records": []})
    by_date = {r["date"]: r for r in payload.get("records", []) if r.get("date")}
    out: Dict[str, List[str]] = {k: [] for k in ("added", "replaced", "corrected", "marked", "unchanged", "rejected")}
    rejects: List[Dict[str, Any]] = []
    for inc in rows:
        d = inc.get("date")
        if not d:
            continue
        old = by_date.get(d)
        if reason == MARK_ONLY:
            if old is None or _row_values(old) != _row_values(inc):
                out["rejected"].append(d)
                rejects.append({"symbol": symbol, "date": d, "source": source or "印の付け直し",
                                "fields": _diff_fields(old or {}, inc)})
                continue
            new = {k: v for k, v in old.items() if k not in _MARK_KEYS}
            new.update({k: (inc[k] if k == "_contract_roll" else True) for k in _MARK_KEYS if inc.get(k)})
            if new != old:
                by_date[d] = new
                out["marked"].append(d)
            else:
                out["unchanged"].append(d)
            continue
        new = {k: v for k, v in inc.items() if k not in _MARK_KEYS and k not in ("_validation_warnings", FETCHED_AT, "_corrections")}
        _mark_provisional(symbol, new, now)
        new["_validation_warnings"] = validate_price_record(new)
        if reason in (None, REFRESH_QUIET, "auto_refresh", "provisional_final"):
            new[FETCHED_AT] = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        if old is None:
            by_date[d] = new
            out["added"].append(d)
        elif _is_replaceable(old) and reason not in CORRECTION_REASONS:
            if {k: v for k, v in new.items() if k != FETCHED_AT} != {k: v for k, v in old.items() if k != FETCHED_AT}:
                by_date[d] = new
                out["replaced"].append(d)
            else:
                out["unchanged"].append(d)
        elif _row_values(old) == _row_values(new):
            out["unchanged"].append(d)          # 確定の行は値が同じなら印も含めてそのまま
        elif reason == REFRESH_QUIET:
            # 確定後の取り直し（引けの24時間以内）: 上書きするが台帳には残さない。これまでの台帳は引き継ぐ
            if old.get("_corrections"):
                new["_corrections"] = list(old["_corrections"])
            by_date[d] = new
            out["replaced"].append(d)
        elif reason in CORRECTION_REASONS:
            # 理由つきの直しは、暫定の行でも前の値・理由を行に残す（GC=Fの平らな足の取り直し、2026-11-03）
            prev = {k: v["old"] for k, v in _diff_fields(old, new).items()}
            new["_corrections"] = list(old.get("_corrections") or []) + [
                {"at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "reason": reason, "reason_label": CORRECTION_REASONS[reason],
                 "source": source, "prev": prev, **({"note": note} if note else {})}]
            by_date[d] = new
            out["corrected"].append(d)
        elif set(_diff_fields(old, new)) == {"volume"} and _volume_not_refreshed(symbol):
            out["unchanged"].append(d)          # 指数の出来高だけの差は、拒んだ記録にも残さない（毎回の取得で増えるため。他の欄が違えば記録する）
        else:
            out["rejected"].append(d)
            rejects.append({"symbol": symbol, "date": d, "source": source, "fields": _diff_fields(old, new)})
    if out["added"] or out["replaced"] or out["corrected"] or out["marked"]:
        payload["symbol"] = symbol
        payload["records"] = [by_date[d] for d in sorted(by_date)]
        _atomic_write_json(path, payload)
    if rejects:
        _log_rejected(base_dir, rejects, now)
        print(f"   [{symbol}] 確定の行への違う値の上書きを{len(rejects)}件拒んだ（{DAILY_REJECT_LOG}に記録）: "
              + ", ".join(f"{r['date']}({'・'.join(r['fields'])})" for r in rejects[:5]) + ("…" if len(rejects) > 5 else ""))
    return out


def correct_daily_rows(symbol: str, rows: List[Dict[str, Any]], reason: str, note: str = "",
                       base_dir: Optional[str] = None, now: Optional[datetime] = None) -> Dict[str, List[str]]:
    """確定の行を理由つきで直す（株式分割の調整・明示の修正等）。行の`_corrections`に前の値・理由を残す"""
    if reason not in CORRECTION_REASONS:
        raise ValueError(f"直す理由が決まりに無い: {reason}")
    return write_daily_rows(symbol, rows, _resolve_base_dir(base_dir), now=now, source=f"correct_daily_rows:{reason}",
                            reason=reason, note=note)


def _parse_fetched_at(v: Any) -> Optional[datetime]:
    """行の FETCHED_AT（UTC の ISO 文字列）を datetime に。無い・読めないときは None"""
    try:
        return datetime.strptime(v, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def refresh_recent_daily_rows(symbol: str, valid_bars: List[Dict[str, Any]], base_dir: str,
                              now: Optional[datetime] = None) -> Dict[str, List[str]]:
    """確定後の取り直し（[[DAILY-BAR-REFRESH-1]]）: 取得した足のうち直近 REFRESH_DAYS 営業日の行を、保存済みの確定の行と比べて上書きする。
    - close が REFRESH_CLOSE_TOLERANCE を超えて違う行は上書きせず、行に REFRESH_CONFLICT_MARK の印を付けて拒んだ記録（DAILY_REJECT_LOG）に残す
    - 前に保存した値を取った時刻（行の FETCHED_AT）が確定時刻から REFRESH_SETTLE_HOURS 時間より後だった行が動いたときだけ、理由 auto_refresh で
      _corrections に前の値を残す（確定前の値が確定しただけの取り直しは台帳に残さない。FETCHED_AT の無い行も残さない）
    - 確定前の足・先物・足なしの印の行・人の訂正（split_adjust・manual）のある行は触らない
    書くのは write_daily_rows だけ。返り値: {refreshed（上書き）, ledger（うち台帳に残した）, conflict（closeが1%超）}（日付の一覧）"""
    now = now or datetime.now(timezone.utc)
    out: Dict[str, List[str]] = {"refreshed": [], "ledger": [], "conflict": []}
    if symbol in FUTURES_SYMBOLS or not valid_bars:
        return out
    payload = _load_json(os.path.join(base_dir, "daily", f"{symbol}.json"), default={})
    stored = {r["date"]: r for r in payload.get("records", []) if r.get("date")}
    for b in valid_bars[-REFRESH_DAYS:]:
        d = b["date"]
        old = stored.get(d)
        if old is None or _is_replaceable(old) or old.get(NO_BAR_MARK):
            continue
        if any(c.get("reason") in ("split_adjust", "manual") for c in old.get("_corrections") or []):
            continue
        if is_provisional_bar(symbol, b, now):
            continue
        fields = [k for k in _REFRESH_FIELDS if not (k == "volume" and _volume_not_refreshed(symbol))]
        changed = [k for k in fields if old.get(k) != b.get(k)]
        if not changed:
            continue
        oc, nc = old.get("close"), b.get("close")
        if "close" in changed and oc and nc is not None and abs(nc / oc - 1) > REFRESH_CLOSE_TOLERANCE:
            out["conflict"].append(d)
            write_daily_rows(symbol, [{**old, REFRESH_CONFLICT_MARK: True}], base_dir, now=now, source="取り直しのclose差1%超", reason=MARK_ONLY)
            _log_rejected(base_dir, [{"symbol": symbol, "date": d, "source": "取り直しのclose差1%超（上書きしない）",
                                      "fields": _diff_fields(old, b)}], now)
            continue
        inc = {**{k: v for k, v in old.items() if not k.startswith("_")}, **{k: b.get(k) for k in fields}}
        final = bar_final_at(symbol, d)
        fetched = _parse_fetched_at(old.get(FETCHED_AT))
        late = fetched is not None and (final is None or fetched > final + timedelta(hours=REFRESH_SETTLE_HOURS))
        res = write_daily_rows(symbol, [inc], base_dir, now=now, source="refresh_recent_daily_rows",
                               reason="auto_refresh" if late else REFRESH_QUIET)
        if res["replaced"] or res["corrected"]:
            out["refreshed"].append(d)
            if late:
                out["ledger"].append(d)
    return out


def _append_daily_record(symbol: str, record: Dict[str, Any], base_dir: str, now: Optional[datetime] = None,
                         source: str = "fetch_daily_prices") -> Dict[str, List[str]]:
    """daily/{symbol}.json に1営業日分の行を書く（write_daily_rows。確定の行に違う値なら書かずに記録）。"""
    return write_daily_rows(symbol, [record], base_dir, now=now, source=source)


def _mark_provisional(symbol: str, record: Dict[str, Any], now: Optional[datetime] = None) -> Dict[str, Any]:
    """確定前の足なら`_provisional: True`を付ける（確定した足には付けない）。"""
    record.pop("_provisional", None)
    if is_provisional_bar(symbol, record, now):
        record["_provisional"] = True
    return record


def _replace_provisional_records(symbol: str, valid_bars: List[Dict[str, Any]], base_dir: str,
                                 now: Optional[datetime] = None, contract: Optional[str] = None,
                                 contract_closes: Optional[Dict[str, float]] = None) -> int:
    """daily/の暫定の行（`_provisional`）を、同じ日付の確定した足で置き換える。置き換えた件数を返す。
    確定した足がまだ無い日は、より新しい暫定の値で更新する（印は付けたまま）。"""
    path = os.path.join(base_dir, "daily", f"{symbol}.json")
    payload = _load_json(path, default=None)
    if not payload or not valid_bars:
        return 0
    by_date = {b["date"]: b for b in valid_bars}
    incoming = []
    for r in payload.get("records", []):
        b = by_date.get(r.get("date"))
        if b is not None and is_flat_futures_bar(symbol, b):
            b = None   # 先物の平らな足では置き換えない（値も印もそのまま。7日後に足なしの印になる）
        if r.get("_provisional") and b is not None:
            new = dict(b)
            if symbol in FUTURES_SYMBOLS and r.get("contract"):
                # 保存時と同じ限月の値で付け直す（連続シンボルの過去の足は、Yahooの乗り換え日の定義で別の限月になりうる）
                closes = contract_closes if (contract_closes is not None and r["contract"] == contract) else \
                    _contract_close_map(r["contract"], (datetime.strptime(r["date"], "%Y-%m-%d") - timedelta(days=10)).strftime("%Y-%m-%d"))
                _attach_contract_fields(new, r["contract"], closes)
            incoming.append(new)
    if not incoming:
        return 0
    res = write_daily_rows(symbol, incoming, base_dir, now=now, source="暫定の行の置き換え")
    after = {r.get("date"): r for r in _load_json(path, default={}).get("records", [])}
    replaced = sum(1 for d in res["replaced"] if not after.get(d, {}).get("_provisional"))
    if replaced:
        print(f"   [{symbol}] 暫定の行を{replaced}件、確定した日足で置き換えた")
    return replaced


def mark_and_repair_provisional_rows(rows: List[Dict[str, str]], base_dir: Optional[str] = None,
                                     now: Optional[datetime] = None, replace: bool = True) -> Dict[str, Any]:
    """一過性（CLIの--repair-provisional）: 確定前に保存された既存の行（rows=[{"symbol","date"}]、
    scripts/analysis/daily_intraday_rows_scan.py〈2026-12-19 に削除。復元の手がかりは docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md〉の結果）に暫定の印を付け、確定した日足で置き換える。
    置き換え・足なしの印は渡した日付の行だけ。Yahooに足が無い・先物の平らな足のまま確定時刻からNO_BAR_MARK_DAYS日を過ぎた行は、
    毎日の取得のbと同じ判定（_mark_no_bar_rows）で足なしの印にする（毎日の取得の取り直しはPROVISIONAL_REFETCH_MAX_DAYS日前までで、
    それより古い行には届かないため。2026-11-03 [[MARKETDATA-DAILY-ROW-WRITE-1]]）。
    replace=False（--keep-values）は確定した日足があっても置き換えない。確定した日足がまだ取れない行は印を付けたまま残す。"""
    base = _resolve_base_dir(base_dir)
    now = now or datetime.now(timezone.utc)
    by_sym: Dict[str, List[str]] = {}
    for r in rows:
        by_sym.setdefault(r["symbol"], []).append(r["date"])
    out: Dict[str, Any] = {}
    for sym, dates in sorted(by_sym.items()):
        path = os.path.join(base, "daily", f"{sym}.json")
        payload = _load_json(path, default=None)
        if not payload:
            continue
        ds = set(dates)
        write_daily_rows(sym, [{**rec, "_provisional": True} for rec in payload["records"] if rec.get("date") in ds],
                         base, now=now, source="--repair-provisional", reason=MARK_ONLY)
        raw = _download_historical_bars([sym], start=min(dates)).get(sym) or []
        got = [b for b in raw if b.get("date") in ds]
        bars = [b for b in got if _has_valid_close(b)]
        n = _replace_provisional_records(sym, bars, base_dir=base, now=now) if replace else 0
        no_bar = []
        if raw:   # 取得に失敗した銘柄は足なしと判定しない
            bar_dates = {b["date"] for b in got if not is_flat_futures_bar(sym, b)}
            no_bar = _mark_no_bar_rows(sym, bar_dates, min(dates), base, now, only_dates=ds)
        left = [r["date"] for r in _load_json(path, default={}).get("records", []) if r.get("_provisional") and r.get("date") in ds]
        out[sym] = {"marked": len(ds), "replaced_with_final": n, "no_bar": len(no_bar), "still_provisional": left}
    return out


def _has_valid_close(bar: Dict[str, Any]) -> bool:
    """終値が数値で0より大きい足か（終値の無い未確定の足を確定値として扱わない）。"""
    close = bar.get("close")
    return isinstance(close, (int, float)) and not math.isnan(close) and close > 0


def _repair_close_missing_records(symbol: str, valid_bars: List[Dict[str, Any]], base_dir: str) -> int:
    """daily/{symbol}.jsonのうち終値の無い行を、同じ日付の終値つきの足で置き換える。
    置き換えた件数を返す（[[MARKETDATA-DAILY-CLOSE-NONE-PERMANENT-1]]の自己修復）。"""
    path = os.path.join(base_dir, "daily", f"{symbol}.json")
    payload = _load_json(path, default=None)
    if not payload or not valid_bars:
        return 0
    by_date = {b["date"]: b for b in valid_bars}
    incoming = [dict(by_date[r["date"]]) for r in payload.get("records", []) if not _has_valid_close(r) and r.get("date") in by_date]
    repaired = len(write_daily_rows(symbol, incoming, base_dir, source="終値の無い行の取り直し")["replaced"]) if incoming else 0
    if repaired:
        print(f"   [{symbol}] 終値の無い行を{repaired}件取り直した")
    return repaired


# [[MARKETDATA-DAILY-CLOSE-NONE-RECUR-1]]（2026-09-30、指示書㉔）: 終値の無い足が3回（09-21・09-25・09-28の足）
# 再発した。同じ実行の中で、終値の無い銘柄だけを数分おきに取り直し、それでも取れなければ別の取得経路
# （Ticker.history(start, end)）を試す。推測では埋めない。回数・間隔は環境変数で変えられる。
CLOSE_RETRY_ATTEMPTS = int(os.environ.get("MARKET_DATA_CLOSE_RETRY_ATTEMPTS", "3"))
CLOSE_RETRY_WAIT_SEC = int(os.environ.get("MARKET_DATA_CLOSE_RETRY_WAIT_SEC", "180"))
RESET_WINDOW_MIN_SYMBOLS = 20


# [[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]（2026-09-30、指示書㉔の追加確認）: Yahooの日足が確定する前に保存された行
# （取引時間中・清算前の値）を「暫定」として印を付け、確定した日足が届いたら置き換える。日足の確定時刻（bar_final_at）と
# 暫定の判定（is_provisional_bar・is_flat_futures_bar）は calendar_universe.py（2026-10-23に移した）


# [[MARKETDATA-FUTURES-ROLL-1]]（2026-09-30）: 先物の連続シンボル（CL=F・GC=F）は限月の乗り換え日に前日比が不連続になる
# （2026-09-18: 夕方の取得で10月限→11月限に切り替わり、前日比−5.52%〈同じ11月限では−1.18%〉）。
# 取得時にYahooのunderlyingSymbol（例: CLX26.NYM）を行に記録し、その限月自身の終値・前営業日の終値も記録する
# （contract・contract_close・contract_prev_date・contract_prev_close）。Market Pulseは同じ限月どうしで前日比を計算する。
# FUTURES_SYMBOLS（先物の連続シンボル）は calendar_universe.py（日足の確定時刻・取引日の暦が先物かどうかで決まるため）


def _futures_contract(symbol: str) -> Optional[str]:
    """先物の連続シンボルが現在指している限月（YahooのunderlyingSymbol）。取れなければNone。"""
    try:
        return (yf.Ticker(symbol).info or {}).get("underlyingSymbol")
    except Exception as e:
        print(f"   [{symbol}] 限月の取得失敗: {e}")
        return None


def _contract_close_map(contract: str, start: str) -> Dict[str, float]:
    """限月（例: CLX26.NYM）自身の日足の終値 {日付: 終値}。"""
    return {b["date"]: b["close"] for b in _history_bars_single(contract, start=start) if _has_valid_close(b)}


def _attach_contract_fields(record: Dict[str, Any], contract: Optional[str], closes: Dict[str, float]) -> Dict[str, Any]:
    """先物の行に限月と、その限月自身の当日・前営業日の終値を付ける（取れない値は付けない。推測で補わない）。"""
    for k in ("contract", "contract_close", "contract_prev_date", "contract_prev_close"):
        record.pop(k, None)
    if not contract:
        return record
    record["contract"] = contract
    d = record["date"]
    if d in closes:
        record["contract_close"] = closes[d]
    prev = [x for x in sorted(closes) if x < d]
    if prev:
        record["contract_prev_date"] = prev[-1]
        record["contract_prev_close"] = closes[prev[-1]]
    return record


# 取り直しの対象から外す銘柄: 終値の無い足が「その時刻の仕様」として返る（取り直しても取れない）
_NO_CLOSE_EXPECTED = {"^N225"}


def _history_bars_single(symbol: str, start: str) -> List[Dict[str, Any]]:
    """yf.Ticker(symbol).history(start, end)で日足を取る（yf.downloadとは別の取得経路）。"""
    end = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
    try:
        df = yf.Ticker(symbol).history(start=start, end=end, auto_adjust=False)
    except Exception as e:
        print(f"   [{symbol}] history(start, end)失敗: {e}")
        return []
    if df is None or df.empty:
        return []
    return [{"date": idx.strftime("%Y-%m-%d"), "open": _to_float(row.get("Open")), "high": _to_float(row.get("High")),
             "low": _to_float(row.get("Low")), "close": _to_float(row.get("Close")), "volume": _to_int(row.get("Volume"))}
            for idx, row in df.dropna(how="all").iterrows()]


def _close_on(bars: List[Dict[str, Any]], day: str) -> bool:
    return any(b.get("date") == day and _has_valid_close(b) for b in bars or [])


def _retry_missing_closes(history: Dict[str, List[Dict[str, Any]]], attempts: Optional[int] = None,
                          wait_sec: Optional[int] = None, sleep=time.sleep) -> Dict[str, Any]:
    """最新の足に終値が無い銘柄だけを取り直し、取れた銘柄はhistoryを差し替える（その場で更新）。

    1. yf.download(period="5d")で、終値の無い銘柄だけをwait_sec秒おきにattempts回まで取り直す
    2. それでも取れない銘柄は、yf.Ticker().history(start, end)（別の取得経路）で同じ日の終値を探す
    どちらも、終値の無かった日と同じ日付の足に終値がある場合だけ採用する。
    Returns: {"initial": [...], "recovered_download": [...], "recovered_history": [...], "still_missing": [...]}
    """
    attempts = CLOSE_RETRY_ATTEMPTS if attempts is None else attempts
    wait_sec = CLOSE_RETRY_WAIT_SEC if wait_sec is None else wait_sec
    target = {s: b[-1]["date"] for s, b in history.items()
              if b and not _has_valid_close(b[-1]) and s not in _NO_CLOSE_EXPECTED}
    out = {"initial": sorted(target), "recovered_download": [], "recovered_history": [], "still_missing": []}
    pending = sorted(target)
    for i in range(attempts):
        if not pending:
            break
        print(f"   終値の無い足: {len(pending)}銘柄（{wait_sec}秒後に取り直し {i + 1}/{attempts}）")
        sleep(wait_sec)
        again = _download_historical_bars(pending, period="5d")
        for s in list(pending):
            if _close_on(again.get(s), target[s]):
                history[s] = again[s]
                out["recovered_download"].append(s)
                pending.remove(s)
    for s in list(pending):
        bars = _history_bars_single(s, start=history[s][0]["date"])
        if _close_on(bars, target[s]):
            history[s] = [b for b in bars if b["date"] <= target[s]]
            out["recovered_history"].append(s)
            pending.remove(s)
    out["still_missing"] = pending
    if out["initial"]:
        print(f"   終値の取り直し: 対象{len(out['initial'])}銘柄 / download再取得で{len(out['recovered_download'])} / "
              f"history(start, end)で{len(out['recovered_history'])} / 取れず{len(pending)}")
    return out


# [[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]・[[MARKETDATA-FUTURES-BACKFILL-ROWS-1]]（2026-10-11）: 確定時刻を過ぎても`_provisional`が
# 残る行があった（CL=F・GC=Fの09-07、JPY=Xの08-15・10-03、ES=F・NQ=F・NIY=Fの09-29・09-30）。置き換えが「その実行の5日窓に入った日付」
# だけで、窓から外れた行・Yahooが足を返さない日付の行を見直す処理が無く、休場日・週末の足を取引日かどうかを見ずに保存していた。
#   a: 確定時刻を過ぎた暫定の行の最古日から取り直す（窓の外も対象、最大PROVISIONAL_REFETCH_MAX_DAYS日）。確定済みの行は上書きしない
#   b: Yahooに足が無いまま確定時刻からNO_BAR_MARK_DAYS日を過ぎた暫定の行は、消さずに`_no_yahoo_bar`の印に変える（読む側は除外する）
#   c: 保存の前に、その銘柄の取引日かを確かめる（is_symbol_trading_day）
PROVISIONAL_REFETCH_MAX_DAYS = 90   # 10-11時点の最古の暫定の行（JPY=Xの08-15、57日前）を含み、bで7日後には印が変わるため通常は数日で足りる
NO_BAR_MARK_DAYS = 7
NO_BAR_MARK = "_no_yahoo_bar"
# 銘柄ごとの取引日（c）は calendar_universe.is_symbol_trading_day（^N225はJPX、先物はCME_TradeDate、JPY=Xは土日を除く）


def _stale_provisional_dates(symbol: str, base_dir: str, now: datetime) -> List[str]:
    """確定時刻を過ぎても`_provisional`が残る行の日付（足なしの印の行は除く）。"""
    payload = _load_json(os.path.join(base_dir, "daily", f"{symbol}.json"), default={})
    out = []
    for r in payload.get("records", []):
        if r.get("_provisional") and not r.get(NO_BAR_MARK) and r.get("date"):
            final = bar_final_at(symbol, r["date"])
            if final is None or final <= now:
                out.append(r["date"])
    return out


def _refetch_stale_provisional(symbols: List[str], history: Dict[str, List[Dict[str, Any]]], base_dir: str,
                               now: datetime) -> Dict[str, Dict[str, Any]]:
    """a: 確定時刻を過ぎた暫定の行が5日窓より古い銘柄だけ、その最古日（最大PROVISIONAL_REFETCH_MAX_DAYS日前）から取り直す。
    Returns: {symbol: {"start": 取り直しの開始日, "bars": [...]}}（取得できた銘柄だけ）"""
    floor = (now.date() - timedelta(days=PROVISIONAL_REFETCH_MAX_DAYS)).isoformat()
    by_start: Dict[str, List[str]] = {}
    for s in symbols:
        stale = _stale_provisional_dates(s, base_dir, now)
        if not stale:
            continue
        window_from = (history.get(s) or [{}])[0].get("date")
        oldest = max(min(stale), floor)
        if window_from is None or oldest < window_from:
            by_start.setdefault(oldest, []).append(s)
    out: Dict[str, Dict[str, Any]] = {}
    for start, group in sorted(by_start.items()):
        got = _download_historical_bars(group, start=start)
        for s in group:
            if got.get(s):
                out[s] = {"start": start, "bars": got[s]}
        print(f"   暫定の行の取り直し: {start}から{len(group)}銘柄（取得{sum(1 for s in group if got.get(s))}）")
    return out


def _mark_no_bar_rows(symbol: str, bar_dates: set, covered_from: Optional[str], base_dir: str, now: datetime,
                      only_dates: Optional[set] = None) -> List[str]:
    """b: 取得した範囲（covered_from以降）にYahooの足が無いまま、確定時刻からNO_BAR_MARK_DAYS日を過ぎた暫定の行は、
    行を消さずに`_provisional`を外して`_no_yahoo_bar`の印を付ける。印を付けた日付を返す。
    only_dates を渡すと、その日付の行だけ（--repair-provisional）。"""
    if covered_from is None:
        return []
    path = os.path.join(base_dir, "daily", f"{symbol}.json")
    payload = _load_json(path, default=None)
    if not payload:
        return []
    marked = []
    incoming = []
    for r in payload.get("records", []):
        d = r.get("date")
        if not r.get("_provisional") or r.get(NO_BAR_MARK) or not d or d < covered_from or d in bar_dates:
            continue
        if only_dates is not None and d not in only_dates:
            continue
        final = bar_final_at(symbol, d)
        if final is not None and now >= final + timedelta(days=NO_BAR_MARK_DAYS):
            incoming.append({**{k: v for k, v in r.items() if k != "_provisional"}, NO_BAR_MARK: True})
            marked.append(d)
    if marked:
        write_daily_rows(symbol, incoming, base_dir, now=now, source="足なしの印", reason=MARK_ONLY)
        print(f"   [{symbol}] Yahooに足が無い暫定の行{len(marked)}件に足なしの印: {', '.join(marked)}")
    return marked


def fetch_daily_prices(symbols: List[str], base_dir: Optional[str] = None,
                       now: Optional[datetime] = None) -> Dict[str, Any]:
    """日次価格層を取得・保存する。

    yf.download()で対象銘柄を一括取得し、銘柄ごとに直近1営業日分のOHLCVを
    daily/{SYMBOL}.jsonへ追記する。保存前にvalidate_price_record()で検証し、
    失敗しても保存は拒否しない（_validation_warningsに記録の上で保存継続）。

    本番バッチではsymbolsにget_default_symbol_universe()（S&P500構成銘柄＋
    監視銘柄＋指数/ETF/商品の和集合）を渡す想定。

    戻り値: {"status": "fetched" | "reset_window" | "no_symbols", ...}（指示書㉕、ワークフローの判定用）
    """
    base = _resolve_base_dir(base_dir)
    now = now or datetime.now(timezone.utc)
    target_symbols = _dedupe_symbols(symbols)
    if not target_symbols:
        return {"status": "no_symbols"}

    # [[MARKETDATA-DAILY-CLOSE-NONE-PERMANENT-1]]（2026-09-26）: 直近1件だけを
    # 無条件に保存していたため、yfinanceが終値の無い足（始値・高値・安値・途中の
    # 出来高のみ）を返した日にそれが確定値として保存され、以後二度と取り直されな
    # かった（2026-09-21に510銘柄・09-25に379銘柄）。5日分の足のうち終値のある
    # 足だけを扱い、終値の無い足は保存しない（次回実行時の5日窓で取り直される）。
    # あわせて、既存の終値の無い行が5日窓内で終値つきで取れた場合は置き換える
    # （自己修復）。既に終値のある過去の行は上書きしない（他システムの入力を
    # 動かさないため）。
    history = _download_historical_bars(target_symbols, period="5d")
    for _s in NO_VOLUME_SYMBOLS:
        for _b in history.get(_s) or []:
            _b["volume"] = 0
    # 指示書㉕ STEP A: 1回目の取得で半数以上の銘柄の最新の足に終値が無い場合は、Yahooが日足を作り直している
    # 時間帯（実測: 00:00〜01:26 UTC頃）に入っている。取り直しても取れないため、取り直さず何も保存せずに終了する
    with_bars = [s for s in target_symbols if history.get(s)]
    no_close = [s for s in with_bars if not _has_valid_close(history[s][-1]) and s not in _NO_CLOSE_EXPECTED]
    # 数銘柄だけの手動実行（workflow_dispatchのtickers指定など）は対象外（20銘柄以上の一括取得のときだけ判定する）
    if len(with_bars) >= RESET_WINDOW_MIN_SYMBOLS and len(no_close) * 2 >= len(with_bars):
        print(f"   終値の無い足が{len(no_close)}/{len(with_bars)}銘柄（半数以上）: Yahooの日足の作り直しの時間帯とみなし、"
              f"取り直さず保存せずに終了")
        return {"status": "reset_window", "no_close": len(no_close), "with_bars": len(with_bars)}
    retry = _retry_missing_closes(history)
    contracts: Dict[str, Optional[str]] = {}
    contract_closes: Dict[str, Dict[str, float]] = {}
    for s in target_symbols:
        if s in FUTURES_SYMBOLS and history.get(s):
            contracts[s] = _futures_contract(s)
            start = (datetime.strptime(history[s][0]["date"], "%Y-%m-%d") - timedelta(days=10)).strftime("%Y-%m-%d")
            contract_closes[s] = _contract_close_map(contracts[s], start) if contracts[s] else {}
    refetched = _refetch_stale_provisional(target_symbols, history, base, now)
    rejected_total = 0
    refresh_total = {"refreshed": 0, "ledger": 0, "conflict": 0}
    for symbol in target_symbols:
        # c: その銘柄の取引日でない足（土曜のJPY=X・Labor Dayの先物・日本の祝日の^N225）は保存にも置き換えにも使わない
        raw_bars = history.get(symbol) or []
        symbol_bars = [b for b in raw_bars if is_symbol_trading_day(symbol, b["date"])]
        skipped = [b["date"] for b in raw_bars if b not in symbol_bars]
        if skipped:
            print(f"   [{symbol}] 取引日でない足を保存しない: {', '.join(skipped)}")
        refetch = refetched.get(symbol)
        if refetch or raw_bars:
            # b: Yahooが返した日付（取引日かどうかを問わない）と、取得した範囲の始め
            # 先物の平らな足は「足が無い」のと同じに扱う
            bar_dates = {b["date"] for b in (refetch["bars"] if refetch else []) + raw_bars
                         if not is_flat_futures_bar(symbol, b)}
            covered_from = refetch["start"] if refetch else raw_bars[0]["date"]
        if not symbol_bars and not refetch:
            if not raw_bars:
                print(f"   [{symbol}] 日次データ取得失敗（スキップ）")
            continue
        valid_bars = [b for b in symbol_bars if _has_valid_close(b)]
        # a: 窓の外の暫定の行は、取り直した足で置き換える（同じ日付は5日窓の足を優先）
        replace_bars = {b["date"]: b for b in (refetch["bars"] if refetch else [])
                        if _has_valid_close(b) and is_symbol_trading_day(symbol, b["date"])}
        replace_bars.update({b["date"]: b for b in valid_bars})
        replace_bars = [replace_bars[d] for d in sorted(replace_bars)]
        if not symbol_bars:
            _replace_provisional_records(symbol, replace_bars, base_dir=base, now=now,
                                         contract=contracts.get(symbol), contract_closes=contract_closes.get(symbol))
            _mark_no_bar_rows(symbol, bar_dates, covered_from, base, now)
            continue
        if not _has_valid_close(symbol_bars[-1]):
            print(f"   [{symbol}] {symbol_bars[-1]['date']}の足に終値が無い（未確定のため保存せず、次回取り直す）")
        _repair_close_missing_records(symbol, valid_bars, base_dir=base)
        # ^N225の出来高0の足は、終値があっても取引時間中の値のため確定値として扱わない（暫定の印を付けて保存）
        _replace_provisional_records(symbol, replace_bars, base_dir=base, now=now,
                                     contract=contracts.get(symbol), contract_closes=contract_closes.get(symbol))
        _mark_no_bar_rows(symbol, bar_dates, covered_from, base, now)
        if not valid_bars:
            continue
        rr = refresh_recent_daily_rows(symbol, valid_bars, base, now)
        for k in refresh_total:
            refresh_total[k] += len(rr[k])
        if rr["conflict"]:
            print(f"   [{symbol}] 取り直しのcloseが{REFRESH_CLOSE_TOLERANCE:.0%}超違う行は上書きせず印を付けた: {', '.join(rr['conflict'])}")
        # 5日窓のうち、daily/に行の無い日の終値つきの足を追加する（既存の行は上書きしない）。
        # 以前は最新の足だけを保存したため、ある日の足に終値が無く翌日の実行で次の日の足が取れると、
        # その日は行ごと抜けたままになっていた（2026-09-28）
        path = os.path.join(base, "daily", f"{symbol}.json")
        have = {r.get("date") for r in _load_json(path, default={}).get("records", [])}
        for b in valid_bars[:-1]:
            if b["date"] not in have:
                filled = _mark_provisional(symbol, dict(b), now)
                if symbol in FUTURES_SYMBOLS:
                    _attach_contract_fields(filled, contracts.get(symbol), contract_closes.get(symbol) or {})
                _append_daily_record(symbol, filled, base_dir=base, now=now)
                print(f"   [{symbol}] 抜けていた{b['date']}の終値を追加")
        bar = valid_bars[-1]
        if is_flat_futures_bar(symbol, bar) and bar["date"] in have:
            print(f"   [{symbol}] {bar['date']}の足がO=H=L=C・出来高0のため、既存の行を上書きしない")
            continue

        record = _mark_provisional(symbol, dict(bar), now)
        if symbol in FUTURES_SYMBOLS:
            _attach_contract_fields(record, contracts.get(symbol), contract_closes.get(symbol) or {})
        record_warnings = validate_price_record(record)
        res = _append_daily_record(symbol, record, base_dir=base, now=now)
        rejected_total += len(res["rejected"])
        if record_warnings:
            print(f"   [{symbol}] 保存前検証で{len(record_warnings)}件の警告を検知（保存は継続）")
    return {"status": "fetched", "no_close_after_retry": len(retry["still_missing"]), "with_bars": len(with_bars),
            "rejected_overwrites": rejected_total, "refreshed_rows": refresh_total["refreshed"],
            "refresh_ledger_rows": refresh_total["ledger"], "refresh_close_conflicts": refresh_total["conflict"]}


def backfill_daily_prices(symbols: List[str], period: str = "1y",
                           start: Optional[str] = None,
                           base_dir: Optional[str] = None) -> None:
    """日次価格層の過去分を一括バックフィルする（一過性ツール、
    backfill_tech_pulse.py型。定期cronには組み込まない、手動実行専用）。

    daily/{SYMBOL}.jsonの日次収集は2026-08-10開始のため、200営業日分の
    移動平均（reader.get_ma_deviation(window=200)）が自然蓄積で計算可能に
    なるまで約10ヶ月かかる。yf.download(period=period)で過去分を一括取得し
    即座にこのブートストラップ欠落を解消する。

    start（'YYYY-MM-DD'形式、省略可）を指定した場合はperiodを無視し、
    _download_historical_bars()側でyf.download(symbols, start=start, ...)
    により日付範囲を直接指定する（[[MARKETDATA-LAYER-CONSTRUCTION-1]]
    着手順序4-8前提作業1、2026-08-11追加。hypecore.py切替が要求する
    start="2021-01-01"のような固定開始日には`period`文字列では正確に
    対応できないため）。

    行は write_daily_rows で書く（[[MARKETDATA-DAILY-ROW-WRITE-1]]、2026-11-03）。同じ日付の確定の行に違う値が来たら
    上書きせずに記録する（以前は取り直した値で上書きし、2026-10-26の9銘柄の取り込みで出来高・高値・安値が変わった）。
    暫定の行・終値の無い行は置き換え、暫定の印は毎日の取得と同じ判定で付ける。検証の警告は各レコードの
    _validation_warningsと、完了時の標準出力（警告の日数・終値の無い足の数）に出す。
    """
    base = _resolve_base_dir(base_dir)
    target_symbols = _dedupe_symbols(symbols)
    if not target_symbols:
        return

    history = _download_historical_bars(target_symbols, period=period, start=start)
    for symbol in target_symbols:
        bars = history.get(symbol)
        if not bars:
            print(f"   [{symbol}] バックフィルデータ取得失敗（スキップ）")
            continue

        new_records: List[Dict[str, Any]] = []
        dates_with_warnings: List[str] = []
        skipped_no_close = 0
        for bar in bars:
            if not _has_valid_close(bar):
                # 終値の無い足は確定値として保存しない（MARKETDATA-DAILY-CLOSE-NONE-PERMANENT-1）
                skipped_no_close += 1
                continue
            record = dict(bar)
            record_warnings = validate_price_record(record)
            record["_validation_warnings"] = record_warnings
            if record_warnings:
                dates_with_warnings.append(record["date"])
            new_records.append(record)

        res = write_daily_rows(symbol, new_records, base, source="--backfill")
        total = len(_load_json(os.path.join(base, "daily", f"{symbol}.json"), default={}).get("records", []))

        print(f"   [{symbol}] バックフィル完了: {len(new_records)}日分取得 → "
              f"追加{len(res['added'])}・置き換え{len(res['replaced'])}・同じ{len(res['unchanged'])}・拒否{len(res['rejected'])}"
              f"・累計{total}日分保存"
              + (f"（検証警告{len(dates_with_warnings)}日分）" if dates_with_warnings else "")
              + (f"（終値の無い足{skipped_no_close}本は保存せず）" if skipped_no_close else ""))


def repair_close_missing_records(symbols: List[str], base_dir: Optional[str] = None) -> Dict[str, int]:
    """daily/の終値の無い行だけを取り直す（[[MARKETDATA-DAILY-CLOSE-NONE-PERMANENT-1]]の
    既存行のバックフィル、手動実行専用。CLIの--repair-missing-closeフラグ経由）。

    backfill_daily_prices()は取得期間の全日付を上書きするため、既に終値のある行の
    出来高等も取得時点の値に置き換わる。本関数は終値の無い行の日付だけを対象に、
    その最古日からyf.download(start=...)で取り直し、同じ日付の終値つきの足で
    置き換える（終値のある行は変更しない）。取り直せなかった行はそのまま残す。
    戻り値は{symbol: 置き換えた件数}。
    """
    base = _resolve_base_dir(base_dir)
    targets: Dict[str, str] = {}
    for symbol in _dedupe_symbols(symbols):
        path = os.path.join(base, "daily", f"{symbol}.json")
        payload = _load_json(path, default=None)
        if not payload:
            continue
        missing = [r["date"] for r in payload.get("records", []) if r.get("date") and not _has_valid_close(r)]
        if missing:
            targets[symbol] = min(missing)
    result: Dict[str, int] = {}
    # 開始日ごとにまとめて一括取得する（銘柄ごとに取得するより呼び出し回数が少ない）
    by_start: Dict[str, List[str]] = {}
    for symbol, start in targets.items():
        by_start.setdefault(start, []).append(symbol)
    for start, group in sorted(by_start.items()):
        history = _download_historical_bars(group, start=start)
        for symbol in group:
            valid = [b for b in (history.get(symbol) or []) if _has_valid_close(b)]
            result[symbol] = _repair_close_missing_records(symbol, valid, base_dir=base)
    return result


# 取引所カレンダーがNYSEと異なる銘柄（休場日の行が無いのは正常）
_NON_NYSE_CALENDARS = {"^N225": "JPX"}


def find_missing_trading_days(symbol: str, base_dir: Optional[str] = None) -> List[str]:
    """daily/{symbol}.jsonの最古〜最新の範囲で、取引日なのに行ごと無い日付を返す
    （[[MARKETPULSE-TECHPULSE-QQQ-NULL-1]]、2026-09-26。QQQの2026-08-25のように行が
    抜けると、reader.get_ma_deviation()が窓内の欠損でNoneを返し続ける）。
    取引日はNYSEカレンダー（^N225はJPX）。"""
    base = _resolve_base_dir(base_dir)
    payload = _load_json(os.path.join(base, "daily", f"{symbol}.json"), default=None)
    records = (payload or {}).get("records", [])
    # 足なしの印（`_no_yahoo_bar`）の行は「行がある」と数える（Yahooに確定に使える足が無いことはbで確かめ済みで、
    # 取り直しても埋まらない。NIY=Fは平らな足の日が半分以上あり、抜けとして数えるとCHECK-57が増え続ける）
    have = {r["date"] for r in records if r.get("date")}
    if not have:
        return []
    lo, hi = min(have), max(have)
    days = exchange_trading_days(_NON_NYSE_CALENDARS.get(symbol, "NYSE"))
    return [d for d in days if lo <= d <= hi and d not in have]


def repair_missing_trading_days(symbols: List[str], base_dir: Optional[str] = None) -> Dict[str, Dict[str, List[str]]]:
    """行ごと抜けている取引日を実データで取り直す（推測で埋めない。手動実行専用、
    CLIの--repair-missing-daysフラグ経由）。

    抜けている日付の最古日からyf.download(start=...)で取得し、抜けている日付の
    足のうち終値のあるものだけを追加する（既存の行は変更しない）。
    戻り値は{symbol: {"filled": [...], "unresolved": [...]}}。
    """
    base = _resolve_base_dir(base_dir)
    result: Dict[str, Dict[str, List[str]]] = {}
    for symbol in _dedupe_symbols(symbols):
        missing = find_missing_trading_days(symbol, base_dir=base)
        if not missing:
            continue
        history = _download_historical_bars([symbol], start=min(missing))
        by_date = {b["date"]: b for b in (history.get(symbol) or []) if _has_valid_close(b)}
        filled = [d for d in missing if d in by_date]
        if filled:
            write_daily_rows(symbol, [dict(by_date[d]) for d in filled], base, source="抜けた取引日の取り直し")
        result[symbol] = {"filled": filled, "unresolved": [d for d in missing if d not in by_date]}
        print(f"   [{symbol}] 抜けていた取引日{len(missing)}日: 取得{len(filled)}日・取得できず{len(missing) - len(filled)}日")
    return result


# ── 週次準静的属性層 ──────────────────────────────────────

EPS_PERIODS = ("0q", "+1q", "0y", "+1y")      # yfinance の予想の期間: 当四半期・次の四半期・今年度・来年度


def _add_months_end(d: Any, months: int) -> Any:
    """d に months か月を足した日。d が月末なら足した月の月末、そうでなければ同じ日（その月に無ければ月末）。
    週ベースの会計期の期末（月末でない日）は近似になる"""
    import calendar as _cal
    y = d.year + (d.month - 1 + months) // 12
    m = (d.month - 1 + months) % 12 + 1
    last = _cal.monthrange(y, m)[1]
    was_last = d.day == _cal.monthrange(d.year, d.month)[1]
    return d.replace(year=y, month=m, day=last if was_last else min(d.day, last))


def _period_ends(info: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """予想の4期間の期末日（導出）と、その元。0y は次の決算年度末（nextFiscalYearEnd。無ければ lastFiscalYearEnd + 12か月）、+1y は +12か月、
    0q は直近の発表済み四半期末（mostRecentQuarter）+ 3か月、+1q は +6か月。**決算を発表すると 0q・+1q の期末日が1四半期進む**ので、
    変化を比べるときは同じ期末日の間だけで計算する（期末日が替わった回は『切り替わり』）。元の値も fiscal に残す（[[EPS-REVISION-OUTLOOK-MARK-1]]）"""
    from datetime import datetime as _dt, timezone as _tz
    info = info or {}

    def _d(key: str) -> Optional[Any]:
        v = info.get(key)
        try:
            return _dt.fromtimestamp(float(v), _tz.utc).date() if v else None
        except (TypeError, ValueError, OverflowError, OSError):
            return None
    mrq, nfye, lfye = _d("mostRecentQuarter"), _d("nextFiscalYearEnd"), _d("lastFiscalYearEnd")
    ends: Dict[str, Any] = {}
    if mrq:
        ends["0q"] = _add_months_end(mrq, 3).isoformat()
        ends["+1q"] = _add_months_end(mrq, 6).isoformat()
    y0 = nfye or (_add_months_end(lfye, 12) if lfye else None)
    if y0:
        ends["0y"] = y0.isoformat()
        ends["+1y"] = _add_months_end(y0, 12).isoformat()
    fiscal = {k: v.isoformat() for k, v in (("most_recent_quarter", mrq), ("next_fiscal_year_end", nfye), ("last_fiscal_year_end", lfye)) if v}
    return {"period_ends": ends, "fiscal": fiscal}


def _fetch_estimates(t: Any, info: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """アナリストの予想（売上の伸び・EPSの改定の件数）。[[TANUKI-GUIDANCE-REVISION-BLIND-1]] 案1（2026-11-25）。

    yfinanceの revenue_estimate（今年度 0y・来年度 +1y の売上予想の成長率・アナリスト数）と
    eps_revisions（同じ期のEPS予想の、直近7日・30日の引き上げ・引き下げの件数）を、表示専用で保存する
    （理論株価・判定には入れない）。取れない項目は入れない（空のまま）。呼び出しは追加の2回（週1回・対象は監視銘柄だけ）。
    """
    out: Dict[str, Any] = {}

    def _num(v: Any) -> Optional[float]:
        # numpy の int64・float64 も数として扱う（_numeric_or_none は Python の int/float だけを通す）
        if isinstance(v, bool) or v is None:
            return None
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        return None if math.isnan(f) else f

    try:
        rev = t.revenue_estimate
        if rev is not None and not rev.empty:
            g: Dict[str, Any] = {}
            n: Dict[str, Any] = {}
            for per in ("0y", "+1y"):
                if per in rev.index:
                    gv = _num(rev.loc[per].get("growth"))
                    nv = _num(rev.loc[per].get("numberOfAnalysts"))
                    if gv is not None:
                        g[per] = gv
                        n[per] = int(nv) if nv is not None else None
            if g:
                out["revenue_growth"] = g
                out["revenue_analysts"] = n
    except Exception as e:
        print(f"   revenue_estimate取得失敗（空のまま）: {e}")
    try:
        rv = t.eps_revisions
        if rv is not None and not rv.empty:
            r: Dict[str, Any] = {}
            for per in EPS_PERIODS:
                if per in rv.index:
                    row = rv.loc[per]
                    vals = {k: _num(row.get(c)) for k, c in
                            (("up_30d", "upLast30days"), ("down_30d", "downLast30days"),
                             ("up_7d", "upLast7days"), ("down_7d", "downLast7Days"))}
                    if any(v is not None for v in vals.values()):
                        r[per] = {k: (int(v) if v is not None else None) for k, v in vals.items()}
            if r:
                out["eps_revisions"] = r
    except Exception as e:
        print(f"   eps_revisions取得失敗（空のまま）: {e}")
    # 予想 EPS の現在・7・30・60・90日前（改定の幅）。4期間。[[EPS-REVISION-OUTLOOK-MARK-1]]（2026-11-28）
    try:
        tr = t.eps_trend
        if tr is not None and not tr.empty:
            trend: Dict[str, Any] = {}
            for per in EPS_PERIODS:
                if per in tr.index:
                    row = tr.loc[per]
                    vals = {k: _num(row.get(c)) for k, c in
                            (("current", "current"), ("ago_7d", "7daysAgo"), ("ago_30d", "30daysAgo"),
                             ("ago_60d", "60daysAgo"), ("ago_90d", "90daysAgo"))}
                    if any(v is not None for v in vals.values()):
                        trend[per] = vals
            if trend:
                out["eps_trend"] = trend
    except Exception as e:
        print(f"   eps_trend取得失敗（空のまま）: {e}")
    if out.get("eps_revisions") or out.get("eps_trend"):
        out.update(_period_ends(info))
    return out


def fetch_weekly_attributes(symbols: List[str], base_dir: Optional[str] = None,
                            estimates_symbols: Optional[Iterable[str]] = None) -> None:
    """週次準静的属性層を取得・保存する。

    銘柄ごとに.infoを1回呼び出し、PER（trailing/forward）/PEG/PSR/EV_EBITDA/
    β/セクター/業種/配当/株式数（sharesOutstanding/impliedSharesOutstanding）/
    Forward EPS/配当性向/アナリスト目標株価コンセンサス（mean/median/low/high/
    件数/推奨度）/totalDebtを抽出し、fetched_at（ISO8601 UTC）を付与して
    attributes/{SYMBOL}.jsonへ保存する。保存前にvalidate_attributes_record()で
    時価総額恒等式を検証するが、失敗しても保存は拒否しない。
    twoHundredDayAverageは保存しない（BACKLOG確定事項7、get_ma_deviation()が
    price_seriesから都度計算する設計のため）。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-2（data_fetcher.py切替）の
    事前調査で判明した必須フィールドを2026-08-11に追加（実装依頼「attributes/
    スキーマ拡張」）。追加時の判断根拠:
    - `previousClose`は追加しない: 株価フォールバック第3段はdaily/層
      （reader.get_latest_price()のclose）の責務であり、attributes/に
      重複保存すると「どちらが正か」の層またぎ問題を生む（BACKLOG確定事項4
      「層またぎ再計算の禁止」、twoHundredDayAverage非保存と同じ理由）。
    - `dividend_yield`のソースを`dividendYield`から`trailingAnnualDividendYield`
      に変更した: 実測（AAPL/KO/MSFT）でdividendYieldは百分率表記
      （例: AAPL=0.34≒0.34%）、trailingAnnualDividendYieldは小数表記
      （例: AAPL=0.00335≒0.335%）と**スケールが100倍異なる**ことを発見。
      data_fetcher.py（ディビデンドトラップ判定でtrailingAnnualDividendYield
      使用）との単位統一、および小数表記の方が他の比率フィールド
      （beta/per等）との一貫性が高いためtrailingAnnualDividendYieldに統一。
    - `peg_ratio`（trailingPegRatio優先・pegRatio フォールバック）は変更なし:
      実測で両者はほぼ同値（精度差のみ、単位不一致なし）であり、既存の
      フォールバック設計が既にdata_fetcher.py単体（pegRatioのみ参照）より
      堅牢なため、data_fetcher.py側が本フィールドへ合わせる想定。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-3（valuation_fetcher.py
    切替）の事前調査で判明した不足フィールドを2026-08-11に追加:
    - `enterprise_value`（`enterpriseValue`）: STONKS SILOのEV/Sales算出に
      必須。既存フィールドからの合成（market_cap+total_debt-cash等）は
      Yahoo側の実際のenterpriseValue計算式（優先株・少数株主持分等を含む
      可能性）と乖離するリスクがあるため、独自再計算はせず生の値をそのまま
      保存する。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-4（pipeline.py .calendar
    切替）で2026-08-11に`calendar`フィールドを追加:
    - `.info`とは別のyfinance API（`Ticker.calendar`、次回決算日等）を
      追加で1回呼び出し、`{"earnings_date": [ISO8601日付文字列, ...]}`の
      形で保存する。`.info`取得成功後の独立した呼び出しとして扱い、
      calendar取得の失敗は`.info`由来の他フィールドの保存を妨げない
      （空dictのまま保存継続）。pipeline.py側が使うのは次回決算日の
      配列のみのため、Dividend Date等の他フィールドは保存しない
      （実際に使用するフィールドのみを保存する既存方針を踏襲）。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-8前提作業2（hypecore.py
    切替の前提、attributes/スキーマ拡張）で2026-08-11に7フィールドを追加:
    - `revenue_growth`（`revenueGrowth`）・`earnings_growth`
      （`earningsGrowth`）・`gross_margins`（`grossMargins`）:
      hypecore.pyの.info参照フィールドをそのまま追加。
    - `recommendation_mean`（`recommendationMean`）: 数値のアナリスト
      推奨度（1=Strong Buy〜5=Sell）。既存の`analyst_recommendation_key`
      （`recommendationKey`由来の文字列、例:"buy"）とは別物のフィールド
      であり、混同を避けるため両方を保持する（片方をもう片方から導出
      しない、Yahoo側の生値をそのまま両方保存する既存方針を踏襲）。
    - `short_pct_float`（`shortPercentOfFloat`）・`short_ratio`
      （`shortRatio`）: hypecore.pyの.info参照フィールドをそのまま追加。
    - `average_volume`（`averageVolume`優先・`averageVolume10days`
      フォールバック）: hypecore.py::fetch_info_snapshot()の
      `avg_vol = info.get("averageVolume") or info.get("averageVolume10days")
      or 1`と同じフォールバック順序をそのまま踏襲する（既存の`peg_ratio`
      フィールドが`trailingPegRatio`優先・`pegRatio`フォールバックという
      同型のフォールバック設計を採用済み）。「現在の出来高」
      （hypecore.pyの`cur_vol = info.get("volume") or avg_vol`）は
      attributes/には保存しない: 出来高はdaily/層のOHLCVレコード
      （`reader.get_latest_price()["volume"]`）が正であり、attributes/に
      重複保存すると層またぎ問題を生む（BACKLOG確定事項4、
      previousClose非保存と同じ理由）。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序5（診断ツール2ファイル
    切替、audit.py::audit_ticker()のカナダ企業判定の前提）で2026-08-11に
    1フィールドを追加:
    - `country`（`info.get("country")`）: 生値をそのまま保存する単純な
      直接フィールド（フォールバックなし）。audit.py側が
      `country == "Canada"`判定にのみ使用する。

    .info呼び出しはcommon.yfinance_utils.safe_yf_ticker()（リトライ2回・
    待機3秒、beta_fetcher.py::fetch_yfinance_beta()と同型）経由で行う
    （import失敗時は無リトライの直接呼び出しにフォールバック）。全銘柄
    バッチ実行時の一時的なネットワーク不調による取りこぼしを減らすため。
    """
    base = _resolve_base_dir(base_dir)
    target_symbols = _dedupe_symbols(symbols)

    _est_set = set(estimates_symbols) if estimates_symbols is not None else set(get_monitor_tickers())
    for symbol in target_symbols:
        if _USE_SAFE_YF:
            t = _safe_yf_ticker(symbol)
            if t is None:
                print(f"   [{symbol}] .info取得失敗（リトライ後もNone、スキップ）")
                continue
            try:
                info = t.info
            except Exception as e:
                print(f"   [{symbol}] .info取得失敗（スキップ）: {e}")
                continue
        else:
            t = yf.Ticker(symbol)
            try:
                info = t.info
            except Exception as e:
                print(f"   [{symbol}] .info取得失敗（スキップ）: {e}")
                continue
        if not info:
            print(f"   [{symbol}] .info が空（スキップ）")
            continue

        # [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-4（pipeline.py
        # .calendar切替）の実装依頼で追加（2026-08-11）。次回決算日
        # （Earnings Date）のみを対象とし、.info単発呼び出しの失敗とは
        # 独立した失敗として扱う（calendar取得失敗が.info取得済みの
        # 他フィールド保存を妨げない）。calendar_dictの構造は{"earnings_
        # date": [ISO8601日付文字列, ...]}。取得失敗・空の場合は空dictの
        # まま保存し、reader.get_calendar()が空dictを返す（中立デフォルト）。
        calendar_dict: Dict[str, Any] = {}
        try:
            cal = t.calendar
            earnings_dates = cal.get("Earnings Date") if isinstance(cal, dict) else None
            if earnings_dates:
                calendar_dict["earnings_date"] = [
                    (d.isoformat() if hasattr(d, "isoformat") else str(d)[:10])
                    for d in earnings_dates
                ]
        except Exception as e:
            print(f"   [{symbol}] calendar取得失敗（次回決算日なしで継続）: {e}")

        # [[EPS-1]]（Next_Quarter_EPS N/A問題）で追加（2026-09-16）。
        # Ticker.quarterly_earnings（Ticker.earningsと同型）はyfinance側で
        # 常にNoneを返す廃止済みAPIと事前確認済み（着手順序4-8前提作業2、
        # DeprecationWarning: 'Ticker.earnings' is deprecated as not
        # available via API）。代わりにTicker.earnings_dates（カレンダー
        # ベースのDataFrame、未発表＝Reported EPSがNaNの行にもEPS Estimate
        # 列がアナリストコンセンサスとして入る）を使用する。calendarと同じく
        # .info取得の失敗とは独立した失敗として扱う（99銘柄実測で97/99が
        # 取得成功、欠損2件はいずれもEPS Estimate自体がアナリスト網羅性
        # 不足でNaN）。
        #
        # 「Reported EPSがNaN」だけでは不十分（ZETA実データで発見）:
        # 2022-05-10行はSurprise(%)=-111.11という値が入っているにも
        # 関わらずReported EPSはNaNという、Yahoo側の過去データ欠損行が
        # 存在する。単純に最初のNaN行を採用すると、この4年以上前の
        # 過去欠損行を「次回決算」と誤認する。日付が現在時刻より未来
        # であることも条件に加えて除外する。
        # 次の決算日（next_quarter_eps_date）は読み手0件のため2026-10-22から書かない。推定値だけを書く
        next_quarter_eps_estimate: Optional[float] = None
        try:
            edates = t.earnings_dates
            if edates is not None and not edates.empty and "Reported EPS" in edates.columns:
                now = pd.Timestamp.now(tz=edates.index.tz) if edates.index.tz is not None else pd.Timestamp.now()
                future = edates[edates["Reported EPS"].isna() & (edates.index > now)].sort_index()
                if not future.empty:
                    est = future.iloc[0].get("EPS Estimate")
                    if est is not None and not pd.isna(est):
                        next_quarter_eps_estimate = float(est)
            # 過去の発表日（今以前で最新の行）。Yahooは発表の後に calendar の予定日を次の四半期へ進めるため、
            # 「決算は反映前」の印（common/earnings_pending.py、[[EARNINGS-REFLECTION-LAG-1]]）はこの過去の日付でも決める。
            # 同じ earnings_dates の応答を使うので、取得の回数は増えない
            if edates is not None and not edates.empty:
                _now_e = pd.Timestamp.now(tz=edates.index.tz) if edates.index.tz is not None else pd.Timestamp.now()
                _past = edates[edates.index <= _now_e].sort_index()
                if not _past.empty:
                    calendar_dict["last_earnings_date"] = _past.index[-1].date().isoformat()
        except Exception as e:
            print(f"   [{symbol}] earnings_dates取得失敗（次期EPS推定なしで継続）: {e}")

        # アナリストの予想（監視銘柄だけ。週1回。[[TANUKI-GUIDANCE-REVISION-BLIND-1]] 案1、表示専用）
        estimates: Dict[str, Any] = {}
        if symbol in _est_set:
            estimates = _fetch_estimates(t, info)
            if estimates:
                estimates["fetched_at"] = _now_iso()

        fetched_at = _now_iso()
        record: Dict[str, Any] = {
            "symbol": symbol,
            "fetched_at": fetched_at,
            "current_price": _numeric_or_none(info.get("currentPrice") or info.get("regularMarketPrice")),
            "market_cap": _numeric_or_none(info.get("marketCap")),
            "enterprise_value": _numeric_or_none(info.get("enterpriseValue")),
            "trailing_pe": _numeric_or_none(info.get("trailingPE")),
            "forward_pe": _numeric_or_none(info.get("forwardPE")),
            "peg_ratio": _numeric_or_none(info.get("trailingPegRatio") or info.get("pegRatio")),
            "price_to_sales": _numeric_or_none(info.get("priceToSalesTrailing12Months")),
            "ev_to_ebitda": _numeric_or_none(info.get("enterpriseToEbitda")),
            "beta": _numeric_or_none(info.get("beta")),
            "sector": info.get("sector"),
            "industry": info.get("industry"),
            "country": info.get("country"),
            "dividend_yield": _numeric_or_none(info.get("trailingAnnualDividendYield")),
            "payout_ratio": _numeric_or_none(info.get("payoutRatio")),
            "shares_outstanding": _numeric_or_none(info.get("sharesOutstanding")),
            "implied_shares_outstanding": _numeric_or_none(info.get("impliedSharesOutstanding")),
            "forward_eps": _numeric_or_none(info.get("forwardEps")),
            "target_mean_price": _numeric_or_none(info.get("targetMeanPrice")),
            "target_median_price": _numeric_or_none(info.get("targetMedianPrice")),
            "target_low_price": _numeric_or_none(info.get("targetLowPrice")),
            "target_high_price": _numeric_or_none(info.get("targetHighPrice")),
            "analyst_count": _numeric_or_none(info.get("numberOfAnalystOpinions")),
            "analyst_recommendation_key": info.get("recommendationKey"),
            "recommendation_mean": _numeric_or_none(info.get("recommendationMean")),
            "total_debt": _numeric_or_none(info.get("totalDebt")),
            "revenue_growth": _numeric_or_none(info.get("revenueGrowth")),
            "earnings_growth": _numeric_or_none(info.get("earningsGrowth")),
            "gross_margins": _numeric_or_none(info.get("grossMargins")),
            "short_pct_float": _numeric_or_none(info.get("shortPercentOfFloat")),
            "short_ratio": _numeric_or_none(info.get("shortRatio")),
            "average_volume": _numeric_or_none(info.get("averageVolume") or info.get("averageVolume10days")),
            "calendar": calendar_dict,
            **({"estimates": estimates} if estimates else {}),
            "next_quarter_eps_estimate": next_quarter_eps_estimate,
        }

        record_warnings = validate_attributes_record(record)
        record["_validation_warnings"] = record_warnings

        path = os.path.join(base, "attributes", f"{symbol}.json")
        _atomic_write_json(path, record)
        if record_warnings:
            print(f"   [{symbol}] 保存前検証で{len(record_warnings)}件の警告を検知（保存は継続）")


# ── イベント履歴層 ────────────────────────────────────────

def _event_dedup_key(event: Dict[str, Any]):
    return (
        event.get("date"), event.get("firm"),
        event.get("to_grade"), event.get("from_grade"), event.get("action"),
    )


def fetch_analyst_events(symbols: List[str], base_dir: Optional[str] = None) -> None:
    """イベント履歴層を取得・保存する。

    銘柄ごとにupgrades_downgrades・earnings_history・recommendationsの
    3系統を取得し、analyst_history/{SYMBOL}.jsonへ追記型で保存する。
    (date, firm, to_grade, from_grade, action)をキーに重複イベントを
    排除する（同一イベントの再取得で無限増殖しない）。

    3系統は互いに独立した失敗として扱う（1系統の取得失敗が他系統の
    保存を妨げない、fetch_weekly_attributes()のcalendar追加と同型の
    設計。旧実装ではupgrades_downgrades取得失敗時に銘柄全体をスキップ
    していたが、3系統に拡張したことで挙動を改善した）。

    [[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序4-8前提作業3
    （hypecore.py切替の前提、analyst_history/スキーマ拡張）で
    2026-08-11に2系統を追加:
    - `earnings_history`: `Ticker.earnings_history`（直近3〜4四半期の
      ローリングウィンドウ、確定済みの不変の事実）を`quarter`
      （四半期末日）をキーに追記型で保存する。`surprise_percent`は
      Yahoo生値（小数）をそのまま保存し%変換はしない（既存の
      `dividend_yield`等と同じ「生値保存・変換は消費側」方針）。
      `Ticker.quarterly_earnings`（hypecore.pyのフォールバック①）は
      事前調査で現行yfinanceにおいて常にNoneを返す（DeprecationWarning:
      'Ticker.earnings' is deprecated as not available via API）ことを
      実測確認したため実装対象外とした。フォールバック②
      （`info['earningsGrowth']`）は着手順序4-8前提作業2で既に
      `attributes/{SYMBOL}.json`の`earnings_growth`として保存済みの
      ため重複実装しない（hypecore.py切替の実装時に消費側で参照する）。
    - `recommendations_history`: `Ticker.recommendations`
      （strongBuy/buy/hold/sell/strongSellの生カウント、"0m"=現時点の
      行のみ使用）を取得日（`date`、本関数の実行日。Weekly Updateで
      週次実行される）をキーに追記型で保存する。事前調査で本データは
      upgrades_downgrades・earnings_historyと異なり「不変の確定済み
      イベント」ではなく「取得時点のコンセンサススナップショット」
      という性質を持つ（同じ"-1m"ラベルでも取得時期により指す暦月・
      値が変わりうる）と判明したため、hypecore.py本体のコード内コメント
      （「現時点値を全期間に設定（将来は月次記録で上書き）」）が示す
      意図に沿い、週次スナップショットを日付キーで蓄積する設計とした
      （各エントリは「取得した日にはこう見えた」という事実として扱う、
      遡及改定があっても過去エントリは書き換えない）。
    """
    base = _resolve_base_dir(base_dir)
    target_symbols = _dedupe_symbols(symbols)
    fetched_date = _now_iso()[:10]

    for symbol in target_symbols:
        t = yf.Ticker(symbol)

        new_events: List[Dict[str, Any]] = []
        try:
            df = t.upgrades_downgrades
            if df is not None and not df.empty:
                for grade_date, row in df.iterrows():
                    date_str = grade_date.strftime("%Y-%m-%d") if hasattr(grade_date, "strftime") else str(grade_date)
                    new_events.append({
                        "date": date_str,
                        "firm": _to_str_or_none(row.get("Firm")),
                        "to_grade": _to_str_or_none(row.get("ToGrade")),
                        "from_grade": _to_str_or_none(row.get("FromGrade")),
                        "action": _to_str_or_none(row.get("Action")),
                        "price_target_action": _to_str_or_none(row.get("priceTargetAction")),
                        "current_price_target": _to_float(row.get("currentPriceTarget")),
                        "prior_price_target": _to_float(row.get("priorPriceTarget")),
                    })
        except Exception as e:
            print(f"   [{symbol}] upgrades_downgrades取得失敗（スキップ）: {e}")

        new_earnings: List[Dict[str, Any]] = []
        try:
            eh = t.earnings_history
            if eh is not None and not eh.empty:
                for quarter_date, row in eh.iterrows():
                    quarter_str = (
                        quarter_date.strftime("%Y-%m-%d") if hasattr(quarter_date, "strftime")
                        else str(quarter_date)
                    )
                    new_earnings.append({
                        "quarter": quarter_str,
                        "eps_actual": _to_float(row.get("epsActual")),
                        "eps_estimate": _to_float(row.get("epsEstimate")),
                        "eps_difference": _to_float(row.get("epsDifference")),
                        "surprise_percent": _to_float(row.get("surprisePercent")),
                    })
        except Exception as e:
            print(f"   [{symbol}] earnings_history取得失敗（スキップ）: {e}")

        new_recommendation: Optional[Dict[str, Any]] = None
        try:
            rec = t.recommendations
            if rec is not None and not rec.empty:
                cur_rows = rec[rec["period"] == "0m"]
                cur = cur_rows.iloc[0] if len(cur_rows) > 0 else rec.iloc[0]
                strong_buy = _to_int(cur.get("strongBuy")) or 0
                buy = _to_int(cur.get("buy")) or 0
                hold = _to_int(cur.get("hold")) or 0
                sell = _to_int(cur.get("sell")) or 0
                strong_sell = _to_int(cur.get("strongSell")) or 0
                total = strong_buy + buy + hold + sell + strong_sell
                new_recommendation = {
                    "date": fetched_date,
                    "strong_buy": strong_buy, "buy": buy, "hold": hold,
                    "sell": sell, "strong_sell": strong_sell,
                    "buy_hold_ratio": round((strong_buy + buy) / total, 4) if total > 0 else None,
                }
        except Exception as e:
            print(f"   [{symbol}] recommendations取得失敗（スキップ）: {e}")

        path = os.path.join(base, "analyst_history", f"{symbol}.json")
        payload = _load_json(path, default={
            "symbol": symbol, "events": [], "earnings_history": [], "recommendations_history": [],
        })

        merged_events = {_event_dedup_key(e): e for e in payload.get("events", [])}
        for e in new_events:
            merged_events[_event_dedup_key(e)] = e
        events = sorted(merged_events.values(), key=lambda e: e.get("date", ""), reverse=True)

        merged_earnings = {e.get("quarter"): e for e in payload.get("earnings_history", [])}
        for e in new_earnings:
            merged_earnings[e.get("quarter")] = e
        earnings_history = sorted(merged_earnings.values(), key=lambda e: e.get("quarter", ""), reverse=True)

        merged_recs = {r.get("date"): r for r in payload.get("recommendations_history", [])}
        if new_recommendation is not None:
            merged_recs[new_recommendation["date"]] = new_recommendation
        recommendations_history = sorted(merged_recs.values(), key=lambda r: r.get("date", ""), reverse=True)

        payload["symbol"] = symbol
        payload["events"] = events
        payload["earnings_history"] = earnings_history
        payload["recommendations_history"] = recommendations_history
        _atomic_write_json(path, payload)


# ── 銘柄ユニバース構築（S&P500 + 監視銘柄 + 指数/ETF/商品） ──

def get_monitor_tickers(config_path: Optional[str] = None) -> List[str]:
    """config/monitor_tickers.yaml の監視銘柄リストを返す。"""
    path = config_path or _MONITOR_TICKERS_YAML
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        return _dedupe_symbols(data.get("tickers", []))
    except Exception as e:
        print(f"   [WARN] monitor_tickers.yaml 読み込み失敗: {e}")
        return []


def repair_default_symbols(base_dir: Optional[str] = None) -> List[str]:
    """--repair-missing-days / --repair-missing-close の既定の対象。`daily/` にあるファイルのうち、
    今の取得の対象（get_default_symbol_universe）に入っている銘柄だけ。構成銘柄から外れて取得されなくなった
    銘柄は毎回Yahooに取りに行って失敗するため含めない（FINDINGS 2026-12-04）。"""
    base = _resolve_base_dir(base_dir)
    universe = set(get_default_symbol_universe(base_dir)) | set(get_theme_tickers())   # 日足の取得の対象（get_daily_symbol_universe と同じ）
    return sorted(os.path.splitext(n)[0] for n in os.listdir(os.path.join(base, "daily"))
                  if n.endswith(".json") and os.path.splitext(n)[0] in universe)


_THEME_LEDGER_JSON = os.path.join(_repo_str, "config", "theme_ledger.json")


def get_theme_tickers(config_path: Optional[str] = None) -> List[str]:
    """config/theme_ledger.json（THEME Pulse のテーマの台帳）の仲間の銘柄。日足だけを取る（属性・アナリストは取らない。
    浅い段・深い段・業種のマスターに入れないため）。無い・壊れているときは空（2026-12-25）。"""
    path = config_path or _THEME_LEDGER_JSON
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return _dedupe_symbols([t for th in data.get("themes", []) for t in th.get("tickers", [])])
    except Exception as e:
        print(f"   [WARN] theme_ledger.json 読み込み失敗: {e}")
        return []


def get_daily_symbol_universe(base_dir: Optional[str] = None) -> List[str]:
    """日足の取得の対象: get_default_symbol_universe ＋ テーマの台帳の仲間（get_theme_tickers）。"""
    return _dedupe_symbols(get_default_symbol_universe(base_dir) + get_theme_tickers())


def get_default_symbol_universe(base_dir: Optional[str] = None) -> List[str]:
    """S&P500構成銘柄＋監視銘柄＋指数/ETF/商品の和集合を返す
    （BACKLOG [[MARKETDATA-LAYER-CONSTRUCTION-1]]設計。fetch_daily_prices()の
    本番バッチ実行が対象とすべき銘柄ユニバース）。
    """
    universe: List[str] = []
    universe.extend(sp500_constituents(base_dir=base_dir))
    universe.extend(get_monitor_tickers())
    universe.extend(INDEX_ETF_COMMODITY_SYMBOLS)
    return _dedupe_symbols(universe)


if __name__ == "__main__":
    import argparse

    arg_parser = argparse.ArgumentParser(description="common/market_data 取得CLI")
    arg_parser.add_argument("symbols", nargs="*", help="対象銘柄（省略時はデフォルトユニバース）")
    arg_parser.add_argument("--layer", choices=["daily", "attributes", "analyst", "all"], default="all")
    arg_parser.add_argument(
        "--backfill", action="store_true",
        help="一過性: daily/の過去分を一括取得する（backfill_tech_pulse.py型、定期cronには組み込まない）",
    )
    arg_parser.add_argument(
        "--period", default="1y",
        help="--backfill時の取得期間（yfinance期間指定形式、デフォルト1y。--start指定時は無視される）",
    )
    arg_parser.add_argument(
        "--start", default=None,
        help="--backfill時の取得開始日（'YYYY-MM-DD'形式、指定時は--periodより優先される。"
             "periodは相対期間〈本日から遡ってN年等〉のため固定開始日を厳密に指定できない場合に使う）",
    )
    arg_parser.add_argument(
        "--repair-missing-close", action="store_true",
        help="一過性: daily/の終値の無い行だけを取り直す（銘柄省略時はdaily/の全ファイルが対象）",
    )
    arg_parser.add_argument(
        "--status-file", default=None,
        help="日次取得の結果（status: fetched / reset_window 等）をJSONで書き出す（ワークフローの判定用）",
    )
    arg_parser.add_argument(
        "--repair-provisional", default=None, metavar="SCAN_JSON",
        help="一過性: 削除済みの daily_intraday_rows_scan.py の結果（rows）の行に暫定の印を付け、確定した日足で置き換える"
             "（Yahooに足が無い・平らな足のまま確定時刻から7日を過ぎた行は足なしの印に）",
    )
    arg_parser.add_argument(
        "--keep-values", action="store_true",
        help="--repair-provisionalで、確定した日足があっても置き換えない（印だけ付ける）",
    )
    arg_parser.add_argument(
        "--repair-missing-days", action="store_true",
        help="一過性: daily/で行ごと抜けている取引日を実データで取り直す（銘柄省略時はdaily/の全ファイルが対象）",
    )
    args = arg_parser.parse_args()

    if args.repair_provisional:
        with open(args.repair_provisional, encoding="utf-8") as f:
            scan_rows = json.load(f)["rows"]
        print(json.dumps(mark_and_repair_provisional_rows(scan_rows, replace=not args.keep_values), ensure_ascii=False, indent=1))
        sys.exit(0)

    if args.repair_missing_days:
        base_for_repair = _resolve_base_dir(None)
        repair_symbols = (_dedupe_symbols(args.symbols) if args.symbols else repair_default_symbols(base_for_repair))
        res = repair_missing_trading_days(repair_symbols)
        print(json.dumps(res, ensure_ascii=False))
        sys.exit(0)

    if args.repair_missing_close:
        base_for_repair = _resolve_base_dir(None)
        repair_symbols = (_dedupe_symbols(args.symbols) if args.symbols else repair_default_symbols(base_for_repair))
        repaired = repair_close_missing_records(repair_symbols)
        print(f"終値の無い行の取り直し: {sum(repaired.values())}行（{sum(1 for v in repaired.values() if v)}銘柄）")
        sys.exit(0)

    symbols_arg = _dedupe_symbols(args.symbols) if args.symbols else get_default_symbol_universe()
    print(f"対象銘柄数: {len(symbols_arg)}")

    if args.backfill:
        backfill_daily_prices(symbols_arg, period=args.period, start=args.start)
    else:
        if args.layer in ("daily", "all"):
            # 日足だけはテーマの台帳の仲間も取る（銘柄を指定しないとき）
            daily_status = fetch_daily_prices(symbols_arg if args.symbols else get_daily_symbol_universe())
            print(f"日次取得の結果: {json.dumps(daily_status, ensure_ascii=False)}")
            if args.status_file:
                with open(args.status_file, "w", encoding="utf-8") as f:
                    json.dump(daily_status, f, ensure_ascii=False)
        if args.layer in ("attributes", "all"):
            fetch_weekly_attributes(symbols_arg)
        if args.layer in ("analyst", "all"):
            fetch_analyst_events(symbols_arg)
