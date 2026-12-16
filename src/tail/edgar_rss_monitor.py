#!/usr/bin/env python3
"""
TANUKI TAIL — edgar_rss_monitor.py

Core 銘柄（type=core）の 10-Q/10-K 提出を EDGAR Atom RSS で監視し、
新規提出を review_queue.json に追加する。

使用方法:
    python src/tail/edgar_rss_monitor.py
    python src/tail/edgar_rss_monitor.py --ticker PLTR SOFI

必要パッケージ: requests
環境変数:
    DISCORD_WEBHOOK  Discord Incoming Webhook URL（省略可）
"""

import os
import sys
import json
import time
import re
import argparse
import calendar
from datetime import datetime, date, timedelta
from typing import Optional, Dict, Any, List
from zoneinfo import ZoneInfo

try:
    import requests
except ImportError:
    print("requests が必要です: pip install requests")
    sys.exit(1)

# ── パス設定 ──────────────────────────────────────────────────
script_dir = os.path.dirname(os.path.abspath(__file__))
repo_root  = os.path.abspath(os.path.join(script_dir, "..", ".."))

DATA_DIR          = os.path.join(repo_root, "docs", "portfolio", "tail", "data")
POSITIONS_INDEX   = os.path.join(DATA_DIR, "positions_index.json")
POSITIONS_DIR     = os.path.join(DATA_DIR, "positions")
RSS_STATE_PATH    = os.path.join(DATA_DIR, "rss_state.json")
REVIEW_QUEUE_PATH = os.path.join(DATA_DIR, "review_queue.json")
RSS_FETCH_STATUS_PATH = os.path.join(DATA_DIR, "rss_fetch_status.json")

JST = ZoneInfo("Asia/Tokyo")

# ── SEC API 設定 ──────────────────────────────────────────────
# User-Agent・リクエストの間隔（毎秒10件）・再試行は common/external_api.py の sec_get（[[EXTERNAL-API-CLIENT-UNIFY-1]]）
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from common.external_api import sec_get  # noqa: E402
from common.sec_data.submissions import get_submissions  # noqa: E402
from common.sec_data.utils import quarter_label  # noqa: E402
from common import event_marks  # noqa: E402

# 提出の遅れ: 次の報告期（最新の提出の対象期末＋3か月）の法定の提出期限を過ぎても提出が無ければ、
# 期限を過ぎてからの平日の数を遅れの日数として、毎回アラートを出す（提出が見つかれば止まる）。
# 期限は提出者の区分のうち最も遅いもの（大規模な早期提出会社は10-Q 40日・10-K 60日）に合わせ、
# 決算の前に誤ったアラートを出さない側にする（FINDINGS.md 2026-10-16・2026-10-19）。
QUARTER_DEADLINE_DAYS = 45   # 10-Q: 期末から45日
ANNUAL_DEADLINE_DAYS  = 90   # 10-K: 会計年度末から90日
# 52/53週の会計年度では、期末がsubmissionsのfiscalYearEnd（月日）から数日ずれる
FISCAL_YEAR_END_TOLERANCE_DAYS = 15

# ── Atom RSS パース用正規表現 ─────────────────────────────────
# EDGAR Atom フィードの実際のタグ構造:
#   <filing-type>10-Q</filing-type>  (※ form-type ではない)
#   <accession-number>0001321655-26-000028</accession-number>
#   <filing-date>2026-05-05</filing-date>
#   period-of-report は含まれない → submissions API で補完
_ENTRY_RE = re.compile(r'<entry\b[^>]*>(.*?)</entry>', re.DOTALL | re.IGNORECASE)
_ACCN_RE  = re.compile(r'<accession-number>\s*([0-9\-]+)\s*</accession-number>', re.IGNORECASE)
_DATE_RE  = re.compile(r'<filing-date>\s*(\d{4}-\d{2}-\d{2})\s*</filing-date>', re.IGNORECASE)
_FORM_RE  = re.compile(r'<filing-type>\s*(10-[QK])\s*</filing-type>', re.IGNORECASE)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# RSS 取得・パース
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _fetch_rss_form(cik: str, form_type: str) -> tuple:
    """EDGAR Atom RSS から指定フォームタイプの最新エントリを1件返す。

    戻り値は (取れたか, エントリ)。取得の失敗（タイムアウト・HTTPエラー）は (False, None)、
    取れたがエントリが無い（その種類の提出が無い）は (True, None)。
    """
    url = (
        "https://www.sec.gov/cgi-bin/browse-edgar"
        f"?action=getcompany&CIK={cik}&type={form_type}"
        "&dateb=&owner=include&count=10&search_text=&output=atom"   # SEC が受け付けるのは 10・20…（5 は HTTP 400）
    )
    try:
        r = sec_get(url, "TAIL RSS")
        r.raise_for_status()
        xml = r.text
    except Exception as e:
        print(f"  RSS 取得エラー ({form_type}): {e}")
        return False, None

    for m in _ENTRY_RE.finditer(xml):
        entry = m.group(1)
        fm = _FORM_RE.search(entry)
        if not fm:
            continue
        am = _ACCN_RE.search(entry)
        dm = _DATE_RE.search(entry)
        if am and dm:
            return True, {
                "accn":  am.group(1).strip(),
                "filed": dm.group(1),
                "form":  fm.group(1).upper(),
            }
    return True, None


def get_filing_period(cik: str, accn: str) -> Optional[str]:
    """submissions API で特定 accn の reportDate (period end) を取得。

    週次キャッシュ（submissions.json）は参照せず、その場で取る（SEC-SUBMISSIONS-DUAL-FETCH-1、
    2026-09-19: 新規提出の直後は週次の保存に入っていない）。取得は common/sec_data/submissions.py の
    1か所で、同じ実行の中では銘柄ごとに1回（[[EVENT-RISK-UNMODELED-1]]、2026-12-16）。
    """
    data = get_submissions(cik, "TAIL RSS")
    if not data:
        return None
    recent = data.get("filings", {}).get("recent", {})
    accns  = recent.get("accessionNumber", [])
    dates  = recent.get("reportDate", [])
    for i, a in enumerate(accns):
        if a == accn:
            return dates[i] if i < len(dates) else None
    return None


def get_fiscal_year_end(cik: str) -> Optional[str]:
    """submissions API の fiscalYearEnd（会計年度末の月日、"MMDD"）。取れなければNone。

    次の報告期が10-Kか10-Qかを決めるのに使う。get_filing_period()と同じAPIで、提出の期限を
    過ぎた銘柄だけが呼ぶ（毎回の実行で全銘柄を呼ばない）。
    """
    data = get_submissions(cik, "TAIL RSS")
    fye = (data or {}).get("fiscalYearEnd")
    return fye if fye and len(fye) == 4 and fye.isdigit() else None


def _add_months(d: date, months: int) -> date:
    """月を足す。月末の日（06-30・09-30等）は月末のまま（09-30の3か月後は12-31）。"""
    y, m = divmod(d.month - 1 + months, 12)
    y += d.year
    m += 1
    last = calendar.monthrange(y, m)[1]
    if d.day == calendar.monthrange(d.year, d.month)[1]:
        return date(y, m, last)
    return date(y, m, min(d.day, last))


def _is_fiscal_year_end(period_end: date, fiscal_year_end: str) -> bool:
    mm, dd = int(fiscal_year_end[:2]), int(fiscal_year_end[2:])
    for y in (period_end.year - 1, period_end.year, period_end.year + 1):
        fy_end = date(y, mm, min(dd, calendar.monthrange(y, mm)[1]))
        if abs((period_end - fy_end).days) <= FISCAL_YEAR_END_TOLERANCE_DAYS:
            return True
    return False


def _roll_to_weekday(d: date) -> date:
    """期限が土日に当たれば次の月曜にする（米国の祝日は見ない）。"""
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def next_period_end(last_period: date) -> date:
    """次の報告期の期末（最新の提出の対象期末＋3か月）。"""
    return _add_months(last_period, 3)


def filing_due(period_end: date, fiscal_year_end: Optional[str]) -> tuple:
    """(書類の種類, 提出期限)。会計年度末に当たる期は10-K。会計年度末が分からなければ、期限の遅い10-Kとみなす。"""
    if fiscal_year_end is None or _is_fiscal_year_end(period_end, fiscal_year_end):
        return "10-K", _roll_to_weekday(period_end + timedelta(days=ANNUAL_DEADLINE_DAYS))
    return "10-Q", _roll_to_weekday(period_end + timedelta(days=QUARTER_DEADLINE_DAYS))


def weekdays_overdue(due: date, today: date) -> int:
    """期限の翌日から今日までの平日の数（期限の当日以前は0）。"""
    n, d = 0, due + timedelta(days=1)
    while d <= today:
        if d.weekday() < 5:
            n += 1
        d += timedelta(days=1)
    return n


def fetch_rss_latest(cik: str) -> tuple:
    """10-Q と 10-K のうち filed が新しい方と、取れなかったフォームの一覧を返す。

    戻り値は (最新のエントリ or None, 取れなかったフォームのリスト)。
    片方が取れなかった回の「最新」は、もう片方だけの最新で、本当の最新とは限らない
    （10-Qのタイムアウトで古い10-Kが最新に見え、新規提出と誤検知していた。
    [[TAIL-RSS-FALSE-NEW-FILING-1]]）。扱いはprocess_ticker()が決める。
    """
    latest: Optional[Dict[str, str]] = None
    failed: List[str] = []
    for form_type in ("10-Q", "10-K"):
        ok, entry = _fetch_rss_form(cik, form_type)
        if not ok:
            failed.append(form_type)
            continue
        if entry is None:
            continue
        if latest is None or entry["filed"] > latest["filed"]:
            latest = entry
    return latest, failed


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# CIK / ティッカー
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def get_cik_map(tickers: List[str]) -> Dict[str, Optional[str]]:
    """company_tickers.json を1回だけ取得して複数ティッカーを一括変換。"""
    upper = {t.upper() for t in tickers}
    result: Dict[str, Optional[str]] = {t: None for t in upper}
    try:
        r = sec_get("https://www.sec.gov/files/company_tickers.json", "TAIL RSS", expect_json=True)
        r.raise_for_status()
        for entry in r.json().values():
            t = entry.get("ticker", "").upper()
            if t in upper:
                result[t] = str(entry["cik_str"]).zfill(10)
    except Exception as e:
        print(f"  CIK 一括取得エラー: {e}")
    return result


def get_core_tickers() -> List[str]:
    """positions_index.json + thesis ファイルから type=core のティッカー一覧を返す。"""
    try:
        with open(POSITIONS_INDEX, encoding="utf-8") as f:
            idx = json.load(f)
    except Exception as e:
        print(f"positions_index.json 読み込みエラー: {e}")
        return []

    tickers: List[str] = []
    for fname in idx.get("positions", []):
        path = os.path.join(POSITIONS_DIR, fname)
        try:
            with open(path, encoding="utf-8") as f:
                thesis = json.load(f)
            if thesis.get("type") == "core":
                tickers.append(fname.replace("_thesis.json", "").upper())
        except Exception:
            continue
    return tickers


def get_monitored_tickers() -> List[str]:
    """positions_index.json + thesis ファイルから、保有している全ポジション
    のティッカー一覧を返す。

    **2026-08-19方針決定（`[[TAIL-COVERAGE-POLICY-UNDECIDED-1]]`）**:
    RSS監視・四半期レビュー自動生成の対象は全保有ポジションとする。
    core/satelliteの区別はthesis内のポジション重み付けとして残るが、
    監視対象の決定には使わない（保有している以上、決算は見る）。

    `get_core_tickers()`（type=coreのみ）とは異なり、typeを一切見ずに
    positions_index.jsonの全件をそのまま返す。判定は既存のデータソース
    （positions_index.json + thesis.json、ファイルの存在・パース可否の
    確認のみ）を使い、独自の一覧は作らない。
    """
    try:
        with open(POSITIONS_INDEX, encoding="utf-8") as f:
            idx = json.load(f)
    except Exception as e:
        print(f"positions_index.json 読み込みエラー: {e}")
        return []

    tickers: List[str] = []
    for fname in idx.get("positions", []):
        path = os.path.join(POSITIONS_DIR, fname)
        try:
            with open(path, encoding="utf-8") as f:
                json.load(f)  # thesisファイルの存在・パース可否のみ確認（typeは見ない）
            tickers.append(fname.replace("_thesis.json", "").upper())
        except Exception:
            continue
    return tickers


def get_excluded_positions() -> List[tuple]:
    """positions_index.json の全ポジションのうち、get_monitored_tickers()が
    返さなかったもの（＝何らかの理由で監視対象から除外されたポジション）
    を (ticker, type) のリストで返す。

    2026-08-19の方針変更（監視対象を全保有ポジションに拡大）により、
    現時点ではget_monitored_tickers()がpositions_index.jsonの全件を
    そのまま返すため、本関数は通常空リストを返す（thesisファイルの
    パース失敗等、get_monitored_tickers()側で個別にスキップされた
    ポジションがあれば、そのpositions_index上の記載だけがここに
    現れる）。

    判定基準を固定の`type!="core"`比較ではなく**get_monitored_tickers()
    の実際の戻り値との差分**にしたことで、将来get_monitored_tickers()側
    に何らかの除外条件が追加された場合も、本関数を個別に修正しなくても
    自動的にその除外を検出できる（沈黙除外の再発防止をget_monitored_
    tickers()の変更に追随する形で維持する設計）。
    """
    try:
        with open(POSITIONS_INDEX, encoding="utf-8") as f:
            idx = json.load(f)
    except Exception as e:
        print(f"positions_index.json 読み込みエラー: {e}")
        return []

    monitored = set(get_monitored_tickers())
    excluded: List[tuple] = []
    for fname in idx.get("positions", []):
        ticker = fname.replace("_thesis.json", "").upper()
        if ticker in monitored:
            continue
        path = os.path.join(POSITIONS_DIR, fname)
        ptype = None
        try:
            with open(path, encoding="utf-8") as f:
                ptype = json.load(f).get("type")
        except Exception:
            pass
        excluded.append((ticker, ptype))
    return excluded


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 状態・キュー I/O
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def load_state() -> Dict[str, Any]:
    if os.path.exists(RSS_STATE_PATH):
        with open(RSS_STATE_PATH, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_state(state: Dict[str, Any]) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(RSS_STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def load_queue() -> Dict[str, Any]:
    if os.path.exists(REVIEW_QUEUE_PATH):
        with open(REVIEW_QUEUE_PATH, encoding="utf-8") as f:
            return json.load(f)
    return {"queue": []}


def save_queue(queue: Dict[str, Any]) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(REVIEW_QUEUE_PATH, "w", encoding="utf-8") as f:
        json.dump(queue, f, ensure_ascii=False, indent=2)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# ユーティリティ
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def send_discord(message: str) -> bool:
    """Discord に送る。実体は common/notify.py（GitHub Actions の中か --notify のときだけ送る。2026-11-29）。
    この監視の環境変数名は DISCORD_WEBHOOK（ほかは DISCORD_WEB_HOOK）"""
    from common.notify import notify_allowed, post_discord, skip_label
    if not notify_allowed():
        print(f"  Discord スキップ ({skip_label()}): {message[:80]}")
        return False
    if not os.environ.get("DISCORD_WEBHOOK", ""):
        print(f"  Discord スキップ (DISCORD_WEBHOOK 未設定): {message[:80]}")
        return False
    ok = post_discord(message, env_name="DISCORD_WEBHOOK")
    print(f"  Discord {'送信OK' if ok else '失敗'}")
    return ok


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 1銘柄処理
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def classify_filing(latest: Dict[str, str], prev: Dict[str, Any], failed: List[str]) -> str:
    """RSSの最新（latest）を記録済みの提出（prev）と比べ、扱いを返す（[[TAIL-RSS-FALSE-NEW-FILING-1]]）。

      same:       記録済みと同じ書類
      unverified: 10-Q・10-KのどちらかのRSSが取れなかった回（latestが本当の最新とは限らないので判定しない）
      new:        提出日が記録済みより新しい。提出日が同じならaccnの違いで新規とする
      older:      提出日が記録済みより古い（古い書類への戻り。更新も通知もしない）
    記録済みの提出日が無い旧形式のstateは、従来どおりaccnの違いだけで新規とする。
    """
    if latest["accn"] == prev.get("last_accn"):
        return "same"
    if failed:
        return "unverified"
    prev_filed = prev.get("last_filed")
    if not prev_filed:
        return "new"
    if latest["filed"] >= prev_filed:
        return "new"
    return "older"


def process_ticker(
    ticker: str,
    cik: str,
    state: Dict[str, Any],
    queue: Dict[str, Any],
    now_jst: datetime,
    fetch_failures: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """
    RSS で最新提出を確認し、必要に応じてキューへ追加・遅延を記録。
    Returns: Discord 通知用 alert dict のリスト。
    """
    alerts: List[Dict[str, Any]] = []

    latest, failed = fetch_rss_latest(cik)
    if failed and fetch_failures is not None:
        fetch_failures.append(ticker)
    if latest is None:
        print(f"  [{ticker}] RSS 取得失敗 → スキップ")
        return alerts

    prev      = state.get(ticker, {})
    prev_accn = prev.get("last_accn")

    if prev_accn is None and failed:
        # 初回でも、片方のRSSが取れない回の「最新」は記録しない（次の回に記録する）
        print(f"  [{ticker}] 初回記録を見送り（{'・'.join(failed)} のRSSが取れない）")
        return alerts

    # 提出日の無い旧形式のstate: 同じ書類を見ている回に提出日を足す
    if prev_accn is not None and not prev.get("last_filed") and latest["accn"] == prev_accn:
        prev["last_filed"] = latest["filed"]

    kind = classify_filing(latest, prev, failed)

    if prev_accn is None:
        # 初回実行: 現状を記録するだけでキューには追加しない
        period_init = get_filing_period(cik, latest["accn"]) or ""
        print(f"  [{ticker}] 初回記録  accn={latest['accn']}  filed={latest['filed']}  period={period_init}")
        state[ticker] = {
            "last_accn":      latest["accn"],
            "last_filed":     latest["filed"],
            "last_period":    period_init,
            "last_checked":   now_jst.isoformat(),
            "no_filing_days": 0,
        }

    elif kind == "new":
        # 新規提出を検知: RSS に period-of-report がないので submissions API で補完
        period = get_filing_period(cik, latest["accn"]) or ""
        quarter = quarter_label(period) if period else "不明"
        print(f"  [{ticker}] ★ 新規提出: {latest['accn']} ({quarter}) filed={latest['filed']}")

        existing_accns = {item["accn"] for item in queue.get("queue", [])}
        if latest["accn"] not in existing_accns:
            queue.setdefault("queue", []).append({
                "ticker":    ticker,
                "quarter":   quarter,
                "accn":      latest["accn"],
                "filed":     latest["filed"],
                "status":    "pending",
                "queued_at": now_jst.isoformat(),
            })

        state[ticker] = {
            "last_accn":      latest["accn"],
            "last_filed":     latest["filed"],
            "last_period":    period,
            "last_checked":   now_jst.isoformat(),
            "no_filing_days": 0,
        }
        alerts.append({
            "type":    "new_filing",
            "ticker":  ticker,
            "quarter": quarter,
            "accn":    latest["accn"],
            "filed":   latest["filed"],
        })

    else:
        # 変更なし（同じ書類・古い書類への戻り・片方のRSSが取れず判定しない回）— 遅延チェック
        if kind == "older":
            print(f"  [{ticker}] RSSの最新 {latest['accn']} (filed={latest['filed']}) は記録済みの提出"
                  f" (filed={prev.get('last_filed')}) より古い → 更新しない")
        elif kind == "unverified":
            print(f"  [{ticker}] {'・'.join(failed)} のRSSが取れないため、新規提出の判定をしない"
                  f"（RSSの最新 {latest['accn']} filed={latest['filed']}）")
        try:
            last_period = date.fromisoformat(prev.get("last_period") or "")
        except ValueError:
            print(f"  [{ticker}] 記録済みの対象期末が無いため遅延チェックをしない")
            return alerts
        today      = now_jst.date()
        period_end = next_period_end(last_period)
        state[ticker]["last_checked"] = now_jst.isoformat()
        # 10-Qの期限（早い方）までは、10-Kか10-Qかに関係なく遅れではない
        quarter_due = _roll_to_weekday(period_end + timedelta(days=QUARTER_DEADLINE_DAYS))
        if today <= quarter_due:
            state[ticker]["no_filing_days"] = 0
            print(f"  [{ticker}] 変更なし (次の期末={period_end}、10-Qの期限={quarter_due}の前、遅れ0日)")
            return alerts
        form, due = filing_due(period_end, get_fiscal_year_end(cik))
        no_filing_days = weekdays_overdue(due, today)
        state[ticker]["no_filing_days"] = no_filing_days
        if no_filing_days >= 1:
            print(f"  [{ticker}] ⚠ 提出遅延アラート {form} 期末={period_end} 期限={due} 平日{no_filing_days}日超過")
            alerts.append({
                "type":           "overdue",
                "ticker":         ticker,
                "form":           form,
                "period_end":     period_end.isoformat(),
                "due":            due.isoformat(),
                "no_filing_days": no_filing_days,
            })
        else:
            print(f"  [{ticker}] 変更なし (次の期末={period_end}、{form}の期限={due})")

    return alerts


def report_fetch_failures(tickers: List[str], failed: List[str], now_jst: datetime, all_holdings: bool) -> None:
    """RSS の取得の失敗を見えるようにする（2026-12-16。全銘柄が失敗しても success のまま、11月中旬から気づかなかった）。

    - 全銘柄の実行の結果を RSS_FETCH_STATUS に残す。System Health の [F] が読み、失敗の銘柄があれば ⚠️ にする
    - 全銘柄が失敗した実行は、ワークフローの最後の段（--assert-fetched）がこの記録を読んで失敗にする
      （ここで終了コードを立てると、後ろの段と commit が飛ぶ）
    """
    if all_holdings:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(RSS_FETCH_STATUS_PATH, "w", encoding="utf-8") as f:
            json.dump({"checked_at": now_jst.isoformat(), "tickers": len(tickers), "failed": failed},
                      f, ensure_ascii=False, indent=2)
    if not failed:
        return
    print(f"\n⚠ RSS の取得に失敗した銘柄: {len(failed)}/{len(tickers)}（{'・'.join(failed)}）")


def assert_fetched() -> int:
    """直近の全銘柄の実行で、全銘柄の取得が失敗していれば 1（記録が読めないときも 1）。"""
    try:
        with open(RSS_FETCH_STATUS_PATH, encoding="utf-8") as f:
            status = json.load(f)
        total, failed = int(status["tickers"]), status["failed"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"::error::RSS の取得の記録が読めない: {type(e).__name__}: {e}")
        return 1
    if total and len(failed) >= total:
        print(f"::error::RSS の取得が全銘柄（{total}）で失敗した（Run RSS monitor の段のログを読む）")
        return 1
    return 0


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# エントリーポイント
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def format_alert(alert: Dict[str, Any]) -> str:
    """Discordの本文。遅れのアラートは期限と遅れの日数を入れる（毎日同じ文面にしない）。"""
    if alert["type"] == "new_filing":
        return (
            f"📊 **{alert['ticker']}** の **{alert['quarter']}** 決算 ({alert['accn']}) が提出されました。"
            f"\nレビュー生成を開始します。  提出日: {alert['filed']}"
        )
    return (
        f"⚠️ **{alert['ticker']}** の {alert['form']}（対象期末 {alert['period_end']}）の提出が遅れています"
        f"（期限 {alert['due']}、平日で{alert['no_filing_days']}日超過）"
    )


def _fetch_document(url: str) -> Optional[str]:
    try:
        r = sec_get(url, "TAIL 出来事の印")
        r.raise_for_status()
        return r.text
    except Exception as e:
        print(f"  8-K の本文の取得エラー: {e}")
        return None


def update_event_marks(tickers: List[str], cik_map: Dict[str, Optional[str]], today: date) -> None:
    """保有銘柄の出来事の印を作り直し（common/event_marks.py）、新しい印の出来事を1通にまとめて通知する。
    送れた出来事には通知の日を残すので、同じ出来事は二度送らない。印は判定に使わない参考表示。"""
    results: Dict[str, Dict[str, Any]] = {}
    pending: Dict[str, List[Dict[str, Any]]] = {}
    for ticker in tickers:
        cik = cik_map.get(ticker)
        data = get_submissions(cik, "TAIL RSS") if cik else None
        if not data:
            print(f"  [{ticker}] submissions が取れない → 印は前のまま")
            continue
        results[ticker] = event_marks.update_ticker(
            ticker, cik, data.get("filings", {}).get("recent", {}), today=today, fetch_document=_fetch_document)
        marked = sum(1 for e in results[ticker]["events"] if e["marked"])
        print(f"  [{ticker}] 出来事 {len(results[ticker]['events'])}件（印 {marked}件）")
        notices = event_marks.pending_notices(results[ticker], today)
        if notices:
            pending[ticker] = notices
    if pending and send_discord(event_marks.notice_message(pending)):
        for ticker, notices in pending.items():
            for e in notices:
                e["notified_at"] = today.isoformat()
            event_marks.save(results[ticker])


def main() -> None:
    from common.notify import consume_notify_flag
    consume_notify_flag()      # --notify（手元の実行でも Discord に送る）。付けなければ GitHub Actions の中だけ送る
    parser = argparse.ArgumentParser(
        description="TANUKI TAIL — EDGAR RSS Monitor"
    )
    parser.add_argument(
        "--ticker", nargs="+",
        help="対象ティッカー（省略時は positions_index.json の全保有ポジションを自動取得）",
    )
    parser.add_argument("--assert-fetched", action="store_true",
                        help="監視はせず、直近の全銘柄の実行で取得が全部失敗していれば終了コード1（ワークフローの最後の段）")
    args = parser.parse_args()
    if args.assert_fetched:
        sys.exit(assert_fetched())

    now_jst = datetime.now(JST)
    print(f"TANUKI TAIL EDGAR RSS Monitor — {now_jst.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print("=" * 60)

    if args.ticker:
        tickers = [t.upper() for t in args.ticker]
    else:
        tickers = get_monitored_tickers()
        excluded = get_excluded_positions()
        for ex_ticker, ex_type in excluded:
            print(f"[SKIP] {ex_ticker}: type={ex_type} のため RSS監視対象外")
        print(f"監視対象: {len(tickers)}銘柄（全保有ポジション）")
    if not tickers:
        print("対象ティッカーなし → 終了")
        sys.exit(0)
    print(f"対象: {tickers}")

    # CIK 一括取得
    print("\n── CIK 取得 ──")
    cik_map = get_cik_map(tickers)
    for t, cik in cik_map.items():
        print(f"  {t}: {cik or '失敗'}")

    # 状態・キュー読み込み
    state = load_state()
    queue = load_queue()
    all_alerts: List[Dict[str, Any]] = []

    # RSS チェック
    print("\n── RSS チェック ──")
    fetch_failures: List[str] = []
    for ticker in tickers:
        cik = cik_map.get(ticker)
        if not cik:
            print(f"  [{ticker}] CIK 不明 → スキップ")
            fetch_failures.append(ticker)
            continue
        alerts = process_ticker(ticker, cik, state, queue, now_jst, fetch_failures)
        all_alerts.extend(alerts)
    report_fetch_failures(tickers, fetch_failures, now_jst, all_holdings=not args.ticker)

    # 保存
    save_state(state)
    save_queue(queue)
    print(f"\n✓ rss_state.json, review_queue.json 保存")

    # Discord 通知
    for alert in all_alerts:
        send_discord(format_alert(alert))

    # 出来事の印（参考表示。失敗しても RSS の監視の結果は変えない）
    print("\n── 出来事の印 ──")
    try:
        update_event_marks(tickers, cik_map, now_jst.date())
    except Exception as e:  # noqa: BLE001
        print(f"  出来事の印の更新に失敗: {type(e).__name__}: {e}")

    # サマリ
    new_pending = [a for a in all_alerts if a["type"] == "new_filing"]
    print(f"\n{'━' * 60}")
    print(f"完了: 新規pending {len(new_pending)} 件")
    for a in new_pending:
        print(f"  NEW_PENDING: {a['ticker']} {a['quarter']} {a['accn']}")


if __name__ == "__main__":
    main()
