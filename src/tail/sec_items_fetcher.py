#!/usr/bin/env python3
"""
TANUKI TAIL — sec_items_fetcher.py  ([[TAIL-SEC-ITEMS-1]]、2026-09-13新設)

10-K の Item 1A（Risk Factors）・Item 3（Legal Proceedings）・
Item 7（MD&A）を年次基準として取得し、直近10-Kのreport_date以降に
提出された10-Qの期中更新分（Part II Item 1A・Part II Item 1・
Part I Item 2）もあわせて取得・保存する。

既存`sec_ctrl_fetcher.py`（Item4専用）の構造（EDGAR取得・HTML除去・
Grok翻訳・{period}.json/latest.json/index.json保存）を踏襲し、
EDGAR取得・HTML除去・Grok翻訳ユーティリティは同モジュールから再利用する
（重複実装を避けるため、`_get_recent_filings()`をform引数化した版・
`_translate_excerpt()`を項目非依存化した版として`sec_ctrl_fetcher.py`
側に汎用化済み）。

Item1A/3/7はItem4と異なり、目次(TOC)・本文中の相互参照によるItemマーカー
誤検知が実データ調査（STEP1、PLTR/SOFI/CELHの実filing）で多数確認された
ため、以下2点の追加フィルタを組み込んでいる:
  - TOC誤検知除外: 「Item番号+タイトル直後に裸のページ番号、その直後に
    次Itemマーカー」というパターンを検知し候補から除外する
  - 10-Q側Part II境界の限定: risk_factors・legal_proceedingsは
    `PART II`マーカー以降のみを検索範囲にすることで、Part Iの同一
    Item番号（例: 10-QのItem 1=Financial Statements(Part I) vs
    Legal Proceedings(Part II)）との衝突を回避する

本文の取得と節の切り出しは common/filing_text/（保存）の1か所（[[STONKS-DEFICIT-REALITY-EPIC-1]] ③、
2026-12-17）。ここは保存を読み、保存に無い書類だけを同じ取得で足して、画面の抜粋・訳を作る
（以前は3項目が同じ書類を3回取っていた）。

出力:
    docs/portfolio/tail/data/{item_key}/{TICKER}/{FY}FY.json   (10-K由来、年次)
    docs/portfolio/tail/data/{item_key}/{TICKER}/{YYYY}Q{N}.json (10-Q由来、四半期)
    docs/portfolio/tail/data/{item_key}/{TICKER}/latest.json   (最新版エイリアス)
    docs/portfolio/tail/data/{item_key}/{TICKER}/index.json    (period一覧)
    item_key ∈ {risk_factors, legal_proceedings, mda}

使用方法:
    python src/tail/sec_items_fetcher.py           # tail ポジション全銘柄
    python src/tail/sec_items_fetcher.py SOUN PLTR  # 個別指定
"""

import os
import json
import re
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Optional, List, Dict, Any, Tuple

# ── パス設定 ──────────────────────────────────────────────────
script_dir = os.path.dirname(os.path.abspath(__file__))
repo_root  = os.path.abspath(os.path.join(script_dir, "..", ".."))

if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from common.sec_data import tickers as _tickers_mod  # noqa: E402
from common.filing_text import store as _filing_store  # noqa: E402
from common.filing_text.extract import (  # noqa: E402,F401  テストと呼び出し側はこの名前で使う
    SECTION_PATTERNS, _PART2_RE, _fw, _looks_like_toc_entry, _normalize_ws_view, extract_item_section,
)

# sec_ctrl_fetcher.py側の既存ユーティリティを再利用する（重複実装を避ける。
# [[TAIL-SEC-ITEMS-1]]対応で_get_recent_filings()・_translate_excerpt()
# として汎用化済み）
if script_dir not in sys.path:
    sys.path.insert(0, script_dir)
import sec_ctrl_fetcher as _ctrl  # noqa: E402

DATA_DIR     = _ctrl.DATA_DIR
POS_IDX_PATH = _ctrl.POS_IDX_PATH
JST          = _ctrl.JST
EDGAR_BASE   = _ctrl.EDGAR_BASE
load_tail_tickers = _ctrl.load_tail_tickers

_get_recent_filings = _ctrl._get_recent_filings
_translate_excerpt  = _ctrl._translate_excerpt


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 項目定義テーブル（画面向けの欄。10-K・10-Q の境界の正規表現は common/filing_text/extract.py）
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

ITEM_CONFIGS: Dict[str, Dict[str, Any]] = {
    "risk_factors": {
        **SECTION_PATTERNS["risk_factors"],
        "label_ja": "Item 1A「Risk Factors」",
        "no_change_re": re.compile(
            r"(?i)no\s+material\s+changes?\s+(?:to|from|in)\s+(?:our\s+|the\s+)?risk\s+factors"
        ),
        "translate_desc_annual":    "10-K の Item 1A「Risk Factors」",
        "translate_desc_quarterly": "10-Q Part II Item 1A「Risk Factors」の期中更新",
    },
    "legal_proceedings": {
        **SECTION_PATTERNS["legal_proceedings"],
        "label_ja": "Item 3「Legal Proceedings」",
        "no_change_re": None,  # Item3は「変更なし」という枠組み自体が該当しない（STEP1確認済み）
        "translate_desc_annual":    "10-K の Item 3「Legal Proceedings」",
        "translate_desc_quarterly": "10-Q Part II Item 1「Legal Proceedings」の期中更新",
    },
    "mda": {
        **SECTION_PATTERNS["mda"],
        "label_ja": "Item 7「MD&A」",
        "no_change_re": None,
        "translate_desc_annual":    "10-K の Item 7「Management's Discussion and Analysis」",
        "translate_desc_quarterly": "10-Q Part I Item 2「Management's Discussion and Analysis」の期中更新",
        # [[TAIL-SEC-ITEMS-1]] STEP2-Bパイロットで、MD&Aは抜粋が長く応答生成に時間がかかり、60秒では
        # 複数回タイムアウトした（PLTR 2四半期分）。2026-10-24から訳のタイムアウトは項目によらず
        # common/external_api.py の1つの設定（Grok 120秒、この実例に合わせた最大値）
    },
}

ITEM_KEYS = list(ITEM_CONFIGS.keys())


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 「変更なし」検知
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def detect_no_change(text: str, no_change_re: Optional[re.Pattern]) -> Optional[bool]:
    """「重要な変更なし」文言を検知する（正規表現のみ、STEP2確定方針）。

    Returns:
        True  = 「変更なし」文言を検知
        False = 文言を検知しなかった（実際に変更があったか、単に文言を
                使わない開示方式〈PLTR型〉かは区別できない。呼び出し側で
                changed=Trueまたは"unknown"扱いとして明示する）
        None  = この項目には「変更なし」の枠組み自体が適用されない
                （no_change_re未設定、例: legal_proceedings・mda）
    """
    if no_change_re is None:
        return None
    return bool(no_change_re.search(text))


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# ユーティリティ
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _report_date_to_fy(report_date: str) -> str:
    try:
        dt = datetime.strptime(report_date, "%Y-%m-%d")
        return f"{dt.year}FY"
    except Exception:
        return f"{report_date}FY"


def _report_date_to_quarter(report_date: str) -> str:
    try:
        dt = datetime.strptime(report_date, "%Y-%m-%d")
        q  = (dt.month - 1) // 3 + 1
        return f"{dt.year}Q{q}"
    except Exception:
        return report_date


# fetch_annual()・fetch_quarterly_updates()が返す「保存済みと同じ書類」の印（[[TAIL-DETAIL-SEC-ITEMS-PATH-MISMATCH-1]]、
# 2026-10-08）。sec_ctrl_fetcher.pyのUNCHANGEDと同じ考え方で、同じ期間・同じ提出日の書類は本文の取得・Grokの翻訳・
# セグメント別見通しのAI抽出・書き込みをしない（毎週fetched_atだけが変わるcommitと、無駄なGrokの呼び出しを作らない）。
UNCHANGED_KEY = "_unchanged"


def _stored_period(ticker: str, item_key: str, period: str) -> Optional[Dict[str, Any]]:
    """{item_key}/{TICKER}/{period}.json（無い・読めなければNone）。"""
    path = os.path.join(DATA_DIR, item_key, ticker.upper(), f"{period}.json")
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _unchanged_marker(ticker: str, item_key: str, period: str, report: str, filed: str) -> Optional[Dict[str, Any]]:
    """保存済みの同じ期間のファイルと提出日が同じなら「変更なし」の印を返す（違えばNone）。"""
    stored = _stored_period(ticker, item_key, period)
    if not stored or stored.get("filing_date") != filed:
        return None
    print(f"  [{ticker}/{item_key}] 変更なし（保存済みと同じ書類: {period} 提出 {filed}）")
    return {"ticker": ticker.upper(), "item_key": item_key, "period": period,
            "report_date": report, "filing_date": filed, UNCHANGED_KEY: True}


def _section_text(ticker: str, cik: str, item_key: str, filing: Dict[str, Any], form: str) -> Optional[str]:
    """保存（common/filing_text）の節から、画面の抜粋の元の文字列を返す。保存に無ければその書類を取って保存する。
    書類が取れなければ None、節が見つからなければ ""。

    保存の節は相互参照を飛ばして長めに切っているので、ここでこれまでと同じ規則（次の見出しまで・上限の文字数）を
    もう一度かける（抜粋と「変更なし」の判定を置き換えの前と同じにする）。"""
    record = _filing_store.get_or_fetch(ticker, cik, filing, form)
    if record is None:
        return None
    cfg = ITEM_CONFIGS[item_key]
    prefix = "annual" if form == "10-K" else "quarterly"
    _max_chars = 60000 if item_key == "mda" else 20000
    _, text = extract_item_section(
        record["sections"][item_key]["text"], cfg[f"{prefix}_item_re"], cfg[f"{prefix}_next_res"],
        cfg[f"{prefix}_anchor_re"], max_chars=_max_chars,
    )
    return text


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# メイン取得（10-K基準1件 + 10-Q期中更新分）
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def fetch_annual(ticker: str, cik: str, item_key: str) -> Optional[Dict[str, Any]]:
    """直近10-Kから指定item_keyのセクションを取得する。"""
    cfg = ITEM_CONFIGS[item_key]
    filings = _get_recent_filings(cik, form="10-K", count=1)
    if not filings:
        print(f"  [{ticker}/{item_key}] 10-K 未発見")
        return None

    filing  = filings[0]
    accn    = filing["accession"]
    pdoc    = filing["primary_document"]
    report  = filing["report_date"]
    filed   = filing["filing_date"]

    unchanged = _unchanged_marker(ticker, item_key, _report_date_to_fy(report), report, filed)
    if unchanged:
        return unchanged

    if not pdoc:
        print(f"  [{ticker}/{item_key}] primaryDocument なし ({accn})")
        return None

    section_text = _section_text(ticker, cik, item_key, filing, "10-K")
    if section_text is None:
        return None
    if not section_text:
        print(f"  [{ticker}/{item_key}] 10-K セクション抽出失敗（該当箇所なし）")
        return None
    print(f"  [{ticker}/{item_key}] 10-K 抽出: {len(section_text)}文字 (accn={accn})")

    excerpt = section_text[:2000]
    excerpt_ja = _translate_excerpt(excerpt, cfg["translate_desc_annual"])

    return {
        "ticker":        ticker.upper(),
        "item_key":      item_key,
        "period":        _report_date_to_fy(report),
        "source":        "10-K",
        "filing_date":   filed,
        "report_date":   report,
        "accession":     accn,
        "changed":       None,  # 10-K基準そのものには「変更検知」概念は適用しない
        "excerpt":       excerpt,
        "excerpt_ja":    excerpt_ja,
        "fetched_at":    datetime.now(JST).isoformat(),
    }


def fetch_quarterly_updates(ticker: str, cik: str, item_key: str,
                             after_date: str, count: int = 4) -> List[Dict[str, Any]]:
    """直近10-Kのreport_date以降に提出された10-Qから、指定item_keyの
    期中更新分を取得する。"""
    cfg = ITEM_CONFIGS[item_key]
    filings = _get_recent_filings(cik, form="10-Q", count=count, after_date=after_date)
    if not filings:
        print(f"  [{ticker}/{item_key}] 対象10-Qなし（{after_date}以降）")
        return []

    results: List[Dict[str, Any]] = []
    for filing in filings:
        accn   = filing["accession"]
        pdoc   = filing["primary_document"]
        report = filing["report_date"]
        filed  = filing["filing_date"]
        unchanged = _unchanged_marker(ticker, item_key, _report_date_to_quarter(report), report, filed)
        if unchanged:
            results.append(unchanged)
            continue
        if not pdoc:
            continue

        section_text = _section_text(ticker, cik, item_key, filing, "10-Q")
        if section_text is None:
            continue
        if not section_text:
            print(f"  [{ticker}/{item_key}] 10-Q({report}) セクション抽出失敗（該当箇所なし）")
            continue
        print(f"  [{ticker}/{item_key}] 10-Q({report}) 抽出: {len(section_text)}文字 (accn={accn})")

        no_change = detect_no_change(section_text, cfg["no_change_re"])
        if no_change is None:
            changed = None  # この項目には変更検知の枠組み自体が適用されない
        elif no_change is True:
            changed = False
        else:
            changed = "unknown"  # 「変更なし」文言を検知できなかった
            # （実際に変更ありか、単に文言を使わない開示方式かは区別不能）

        excerpt = section_text[:2000]
        excerpt_ja = _translate_excerpt(excerpt, cfg["translate_desc_quarterly"])

        results.append({
            "ticker":        ticker.upper(),
            "item_key":      item_key,
            "period":        _report_date_to_quarter(report),
            "source":        "10-Q",
            "filing_date":   filed,
            "report_date":   report,
            "accession":     accn,
            "changed":       changed,
            "excerpt":       excerpt,
            "excerpt_ja":    excerpt_ja,
            "fetched_at":    datetime.now(JST).isoformat(),
        })
        time.sleep(0.3)

    return results


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 保存
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _save_result(result: Dict[str, Any]) -> None:
    """period別ファイル・latest.json・index.jsonへ保存する。

    [[TAIL-SEC-ITEMS-1]] STEP2-Bパイロットで発見・修正: `fetch_quarterly_
    updates()`はEDGARの返却順（新しい順）で複数四半期分をまとめて返す
    ため、単純にループ内で毎回latest.jsonを上書きすると、最後に処理した
    （＝最も古い）期間がlatest.jsonに残ってしまう回帰があった（PLTR/SOFI
    両方で実際に発生: 2026Q2の後に2026Q1を保存した結果latest.jsonが
    2026Q1のままになっていた）。既存latest.jsonの`report_date`と比較し、
    新しい方のみを採用する。
    """
    item_key   = result["item_key"]
    ticker     = result["ticker"]
    period     = result["period"]
    item_dir   = os.path.join(DATA_DIR, item_key, ticker)
    os.makedirs(item_dir, exist_ok=True)

    period_path = os.path.join(item_dir, f"{period}.json")
    latest_path = os.path.join(item_dir, "latest.json")
    index_path  = os.path.join(item_dir, "index.json")

    with open(period_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    should_write_latest = True
    if os.path.exists(latest_path):
        try:
            with open(latest_path, encoding="utf-8") as f:
                existing_latest = json.load(f)
            existing_report_date = existing_latest.get("report_date") or ""
            new_report_date = result.get("report_date") or ""
            if existing_report_date and new_report_date and new_report_date < existing_report_date:
                should_write_latest = False
        except Exception:
            should_write_latest = True
    if should_write_latest:
        with open(latest_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)

    existing_periods: List[str] = []
    if os.path.exists(index_path):
        try:
            with open(index_path, encoding="utf-8") as f:
                existing_periods = json.load(f).get("periods", [])
        except Exception:
            existing_periods = []
    merged = sorted(set(existing_periods) | {period}, reverse=True)
    with open(index_path, "w", encoding="utf-8") as f:
        json.dump({"periods": merged}, f, ensure_ascii=False, indent=2)

    print(f"  [{ticker}/{item_key}] 保存: {period_path}")


def fetch_and_save_all_items(ticker: str, cik: str) -> Dict[str, int]:
    """3項目（risk_factors・legal_proceedings・mda）を全て取得・保存する。
    Returns: {"annual_ok": int, "quarterly_ok": int, "ng": int, "written": int, "unchanged": int}
      annual_ok・quarterly_ok は書いた書類と「変更なし」の書類の合計、written・unchanged はその内訳（書類の数）
    """
    stats = {"annual_ok": 0, "quarterly_ok": 0, "ng": 0, "written": 0, "unchanged": 0}

    def _record(result: Dict[str, Any]) -> None:
        if result.get(UNCHANGED_KEY):
            stats["unchanged"] += 1
        else:
            _save_result(result)
            stats["written"] += 1

    for item_key in ITEM_KEYS:
        annual = fetch_annual(ticker, cik, item_key)
        if annual is None:
            stats["ng"] += 1
            continue
        _record(annual)
        stats["annual_ok"] += 1

        quarterlies = fetch_quarterly_updates(
            ticker, cik, item_key, after_date=annual["report_date"],
        )
        for q in quarterlies:
            _record(q)
            stats["quarterly_ok"] += 1

    return stats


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

    # sec_ctrl_fetcher.main()と同じ数え方（[[TAIL-DETAIL-SEC-ITEMS-PATH-MISMATCH-1]]、2026-10-08）:
    # 成功 = 書いた銘柄（written）＋すべて保存済みと同じ書類だった銘柄（unchanged）。失敗 = CIK未登録・10-Kの取得や抽出の失敗・例外
    written, unchanged, ng = 0, 0, 0
    for ticker in tickers:
        cik = _tickers_mod.get_cik(ticker)
        if not cik:
            print(f"[{ticker}] CIK 未登録 — スキップ")
            ng += 1
            continue

        print(f"\n[{ticker}] CIK={cik}")
        try:
            stats = fetch_and_save_all_items(ticker, cik)
            n_written = stats.get("written", stats["annual_ok"] + stats["quarterly_ok"])
            print(f"  [{ticker}] 完了: annual={stats['annual_ok']} "
                  f"quarterly={stats['quarterly_ok']} ng={stats['ng']} "
                  f"（書いた書類 {n_written} / 変更なし {stats.get('unchanged', 0)}）")
            if stats["ng"] > 0:
                ng += 1
            elif n_written > 0:
                written += 1
            else:
                unchanged += 1
        except Exception as e:
            print(f"  [{ticker}] エラー: {e}")
            ng += 1

        time.sleep(0.5)

    print(f"\n完了: {written + unchanged} 成功（更新 {written} / 変更なし {unchanged}） / {ng} 失敗")
    # 1銘柄も成功しなかった実行は失敗にする。全銘柄が「変更なし」の週は成功
    if written + unchanged == 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
