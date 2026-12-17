#!/usr/bin/env python3
"""
TANUKI TAIL — sec_ctrl_fetcher.py  (SEC-CTRL-1)

10-Q の Part I Item 4「Controls and Procedures」を取得し、
内部統制の有効性・マテリアル・ウィークネス有無を評価して保存する。

出力:
    docs/portfolio/tail/data/ctrl/{TICKER}/{QUARTER}.json  (期別履歴)
    docs/portfolio/tail/data/ctrl/{TICKER}/latest.json     (最新版エイリアス)
使用方法:
    python src/tail/sec_ctrl_fetcher.py           # tail ポジション全銘柄
    python src/tail/sec_ctrl_fetcher.py SOUN PLTR  # 個別指定
"""

import os
import json
import time
import sys
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Optional, List, Tuple, Dict, Any


# ── パス設定 ──────────────────────────────────────────────────
script_dir = os.path.dirname(os.path.abspath(__file__))
repo_root  = os.path.abspath(os.path.join(script_dir, "..", ".."))

if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from common.sec_data import tickers as _tickers_mod  # noqa: E402
from common.external_api import ExternalApiError, grok_messages, grok_text  # noqa: E402
from common.sec_data.submissions import recent_filings  # noqa: E402
from common.filing_text import store as _filing_store  # noqa: E402
from common.risk_marks import assess_controls  # noqa: E402

DATA_DIR     = os.path.join(repo_root, "docs", "portfolio", "tail", "data")
CTRL_DIR     = os.path.join(DATA_DIR, "ctrl")
POS_IDX_PATH = os.path.join(DATA_DIR, "positions_index.json")

JST = ZoneInfo("Asia/Tokyo")

EDGAR_BASE = "https://www.sec.gov"

# ── Grok API ──────────────────────────────────────────────────
XAI_API_KEY = os.getenv("XAI_API_KEY", "")
# [[GROK-MODEL-PRICE-1]]: grok-4.3（grok-3-mini/grok-3は自動でgrok-4.3へ、grok-2-1212は廃止済み）。宛先・再試行は common/external_api.py
GROK_MODEL = "grok-4.3"

# ── シグナル検出（有効性・弱点の判定は common/risk_marks.py::assess_controls の1か所。ここは Item 4・9A の節を渡すだけ） ──


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# Grok 翻訳
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _translate_excerpt(text: str, item_description: str) -> Optional[str]:
    """SEC filing抜粋を Grok で日本語訳する（[[TAIL-SEC-ITEMS-1]]、
    2026-09-13に旧`_translate_item4()`を項目非依存へ汎用化。
    `item_description`に翻訳対象セクションの説明文を渡す）。

    Args:
        timeout: Grok API呼び出しのタイムアウト秒数（デフォルト60秒）。
            MD&A（Item7）は抜粋が長く応答生成に時間がかかりやすく、
            STEP2-Bパイロットで60秒では複数回タイムアウトする実例を
            確認したため、呼び出し元（sec_items_fetcher.py）はmda項目
            のみ120秒を指定する。

    失敗時は None を返す。"""
    if not XAI_API_KEY:
        return None
    prompt = (
        f"以下はSECの{item_description}の英文です。"
        "重要な内容を中心に、正確かつ簡潔な日本語に翻訳してください。"
        "翻訳文のみを出力し、説明や前置きは不要です。\n\n"
        f"{text}"
    )
    # 呼び出し（宛先・タイムアウト〈1つの設定〉・再試行・ログ）は common/external_api.py（[[EXTERNAL-API-CLIENT-UNIFY-1]]）
    try:
        return grok_text([{"role": "user", "content": prompt}], GROK_MODEL, f"TAIL 訳 {item_description}", api_key=XAI_API_KEY,
                         temperature=0, max_tokens=1500).strip()
    except ExternalApiError as e:
        print(f"  [Grok/{GROK_MODEL}] 翻訳失敗: {e}")
    return None


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# EDGAR ユーティリティ
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _get_recent_filings(cik: str, form: str = "10-Q", count: int = 1,
                         after_date: Optional[str] = None) -> List[Dict[str, Any]]:
    """指定formのfilingを新しい順に取る。submissions の読みは common/sec_data/submissions.py の1か所
    （[[EVENT-RISK-UNMODELED-1]]、2026-12-16）。after_date 指定時は report_date がその日より後のものだけ。"""
    return recent_filings(cik, form, count, after_date, "TAIL EDGAR")


def _report_date_to_quarter(report_date: str) -> str:
    try:
        dt = datetime.strptime(report_date, "%Y-%m-%d")
        q  = (dt.month - 1) // 3 + 1
        return f"{dt.year}Q{q}"
    except Exception:
        return report_date


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 解析
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _analyze_ctrl_text(item4_text: str) -> Dict[str, Any]:
    """Item 4（10-K は Item 9A）の文から有効性・弱点を判定する（判定は assess_controls）。"""
    return assess_controls(item4_text)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# メイン取得
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

# fetch_ctrl()の戻り値: 保存済みと同じ10-Q（四半期・提出日が同じ）なので取得も保存もしない
UNCHANGED = "unchanged"


def _stored_latest(ticker: str) -> Optional[Dict[str, Any]]:
    """ctrl/{TICKER}/latest.json（無い・読めなければNone）。"""
    path = os.path.join(CTRL_DIR, ticker.upper(), "latest.json")
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def fetch_ctrl(ticker: str, cik: str):
    """最新の10-QのItem 4（10-Kのほうが新しければ10-KのItem 9A）を取得して評価する。
    戻り値: 保存する内容のdict / 保存済みと同じ書類ならUNCHANGED / 取得できなければNone（失敗）。"""
    print(f"\n[{ticker}] CIK={cik}")
    quarterly = _get_recent_filings(cik, form="10-Q", count=1)
    annual    = _get_recent_filings(cik, form="10-K", count=1)
    if not quarterly and not annual:
        print(f"  [{ticker}] 10-Q・10-K 未発見")
        return None

    # 年次の後、次の10-Qまでは 10-K の Item 9A が最新の内部統制の開示（[[EVENT-RISK-UNMODELED-1]]、2026-12-16）
    is_annual = bool(annual) and (not quarterly or annual[0]["filing_date"] > quarterly[0]["filing_date"])
    form    = "10-K" if is_annual else "10-Q"
    filing  = (annual if is_annual else quarterly)[0]
    accn    = filing["accession"]
    report  = filing["report_date"]
    filed   = filing["filing_date"]

    # 保存済みと同じ10-Qなら、本文の読み・Grokの翻訳・書き込みをしない（毎週fetched_atだけが変わるcommitを作らない）
    stored = _stored_latest(ticker)
    if (stored and stored.get("quarter") == _report_date_to_quarter(report)
            and stored.get("filing_date") == filed):
        print(f"  [{ticker}] 変更なし（保存済みと同じ{form}: {stored.get('quarter')} 提出 {filed}）")
        return UNCHANGED

    # 本文は common/filing_text の保存から読む（無ければその1か所が取って保存する。自分では取らない）
    record = _filing_store.get_or_fetch(ticker, cik, filing, form)
    if not record:
        return None
    item_name  = "Item 9A" if is_annual else "Item 4"
    section    = (record.get("sections") or {}).get("controls") or {}
    item4_text = section.get("text") or ""
    print(f"  [{ticker}] {item_name} 抽出: {len(item4_text)}文字")
    if not item4_text:
        print(f"  [{ticker}] {item_name} が見つからない（{form}）")
        return None

    analysis   = _analyze_ctrl_text(item4_text)
    quarter    = _report_date_to_quarter(report)

    eff_label = {True: "effective", False: "not_effective", None: "unknown"}
    print(f"  [{ticker}] 有効性: {eff_label[analysis['effective']]}, "
          f"MW={len(analysis['material_weaknesses'])}, "
          f"SD={len(analysis['significant_deficiencies'])}")

    excerpt = item4_text[:2000]
    print(f"  [{ticker}] Grok翻訳中...")
    excerpt_ja = _translate_excerpt(excerpt, f"{form} の {item_name}「Controls and Procedures」")
    if excerpt_ja:
        print(f"  [{ticker}] 翻訳完了 ({len(excerpt_ja)}文字)")
    else:
        print(f"  [{ticker}] 翻訳スキップ（API未設定 or 失敗）")

    return {
        "ticker":                 ticker.upper(),
        "quarter":                quarter,
        "filing_date":            filed,
        "report_date":            report,
        "effective":              analysis["effective"],
        "material_weaknesses":    analysis["material_weaknesses"],
        "significant_deficiencies": analysis["significant_deficiencies"],
        "item4_excerpt":          excerpt,
        "item4_excerpt_ja":       excerpt_ja,
        "fetched_at":             datetime.now(JST).isoformat(),
        **({"form": "10-K"} if is_annual else {}),     # 10-K の Item 9A から作ったときだけ（画面の見出し）
    }


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# CIK ロード / ポジション取得
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# CIK取得は[[TICKER-LOADING-UNIFICATION-1]]（2026-09-05）でcommon.sec_data.
# tickers.get_cik()に統合済み（旧load_cik_map()を削除、呼び出し元で
# ティッカーごとにget_cik()を呼ぶ形に変更）。


def load_tail_tickers() -> List[str]:
    """positions_index.json（`{"positions": ["PLTR_thesis.json", …]}`）から全ティッカーを取得。
    edgar_rss_monitor.get_monitored_tickers()と同じ読み方（[[TAIL-CTRL-WEEKLY-NOOP-POSITIONS-INDEX-1]]: 以前はdictを
    そのまま回し、キーの"positions"だけをティッカー`POSITIONS`として読んでいた）。"""
    if not os.path.exists(POS_IDX_PATH):
        return []
    with open(POS_IDX_PATH, encoding="utf-8") as f:
        data = json.load(f)
    tickers: List[str] = []
    for fname in (data.get("positions") or []) if isinstance(data, dict) else []:
        t = str(fname).replace("_thesis.json", "").upper().strip()
        if t and t not in tickers:
            tickers.append(t)
    return tickers


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# エントリポイント
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def main():
    args = sys.argv[1:]
    if args:
        tickers = [t.upper() for t in args]
    else:
        tickers = load_tail_tickers()
        if not tickers:
            print("positions_index.json が見つからないか空です")
            sys.exit(1)

    os.makedirs(CTRL_DIR, exist_ok=True)

    # 成功 = 取得して書いた（written）＋保存済みと同じ10-Qなので書かなかった（unchanged）。失敗 = CIK未登録・取得の失敗・例外
    written, unchanged, ng = 0, 0, 0
    for ticker in tickers:
        cik = _tickers_mod.get_cik(ticker)
        if not cik:
            print(f"[{ticker}] CIK 未登録 — スキップ")
            ng += 1
            continue

        try:
            result = fetch_ctrl(ticker, cik)
            if result is None:
                ng += 1
                continue
            if result == UNCHANGED:
                unchanged += 1
                continue
            quarter    = result["quarter"]
            ticker_dir = os.path.join(CTRL_DIR, ticker)
            os.makedirs(ticker_dir, exist_ok=True)
            period_path = os.path.join(ticker_dir, f"{quarter}.json")
            latest_path = os.path.join(ticker_dir, "latest.json")
            index_path  = os.path.join(ticker_dir, "index.json")
            for path in (period_path, latest_path):
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(result, f, ensure_ascii=False, indent=2)
            # index.json: quarters リストをマージ・ソートして更新
            existing_quarters: List[str] = []
            if os.path.exists(index_path):
                try:
                    with open(index_path, encoding="utf-8") as f:
                        existing_quarters = json.load(f).get("quarters", [])
                except Exception:
                    existing_quarters = []
            merged = sorted(set(existing_quarters) | {quarter}, reverse=True)
            with open(index_path, "w", encoding="utf-8") as f:
                json.dump({"quarters": merged}, f, ensure_ascii=False, indent=2)
            print(f"  [{ticker}] 保存: {period_path}")
            print(f"  [{ticker}] 保存: {latest_path}")
            print(f"  [{ticker}] index.json: {merged}")
            written += 1
        except Exception as e:
            print(f"  [{ticker}] エラー: {e}")
            ng += 1

        time.sleep(0.5)

    print(f"\n完了: {written + unchanged} 成功（更新 {written} / 変更なし {unchanged}） / {ng} 失敗")
    # 1銘柄も成功しなかった実行は失敗にする（以前は0銘柄の処理でも終了コード0で、実行がsuccessのまま何もしていなかった）。
    # 全銘柄が「変更なし」の週は成功
    if written + unchanged == 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
