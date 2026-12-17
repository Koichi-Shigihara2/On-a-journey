#!/usr/bin/env python3
"""
TANUKI TAIL — text_kpi_extractor.py

kpi_proposals/{ticker}_proposal.json の auto_fetchable=false のKPIを
10-Q MD&A + 8-K Exhibit 99.1 のテキスト（common/filing_text の保存から読む）からGrokで抽出する（Layer 3）。

使用方法:
    python src/tail/text_kpi_extractor.py --ticker PLTR
    python src/tail/text_kpi_extractor.py --ticker PLTR SOFI TSLA

出力: docs/portfolio/tail/data/kpi/{ticker}_layer3.json
環境変数:
    XAI_API_KEY  xAI Grok API キー（必須）
"""

import os
import sys
import json
import re
import time
import argparse
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Optional, Dict, Any, List, Tuple

# ── パス設定 ──────────────────────────────────────────────────
script_dir = os.path.dirname(os.path.abspath(__file__))
repo_root  = os.path.abspath(os.path.join(script_dir, "..", ".."))

if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from common.sec_data import tickers as _tickers_mod  # noqa: E402
from common.external_api import ExternalApiError, grok_messages, grok_text  # noqa: E402
from common.filing_text import store as _filing_store  # noqa: E402

DATA_DIR          = os.path.join(repo_root, "docs", "portfolio", "tail", "data")
KPI_DIR           = os.path.join(DATA_DIR, "kpi")
KPI_PROPOSALS_DIR = os.path.join(DATA_DIR, "kpi_proposals")

JST = ZoneInfo("Asia/Tokyo")

XAI_API_KEY = os.getenv("XAI_API_KEY", "")
# [[GROK-MODEL-PRICE-1]]: grok-4.3（grok-3-mini/grok-3は自動でgrok-4.3へ、grok-2-1212は廃止済み）。宛先・再試行は common/external_api.py
GROK_MODEL = "grok-4.3"

EXTRACT_SYSTEM = (
    "あなたは決算資料からKPI数値を抽出する専門家です。"
    "数値が明示されていない場合はnullを返してください。"
    "推測・計算による補完は禁止です。"
    "回答はJSON形式のみで返してください。"
    "回答はすべて日本語で記述してください。"
)

MAX_TEXT_CHARS = 12000
MDA_CHARS = 8000          # 通常の抽出に渡す MD&A の長さ
EX99_CHARS = 6000         # 同じく EX-99.1（以前の「冒頭6000字」）

# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# Grok API
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def call_grok(user_prompt: str, system_prompt: str = "", max_tokens: int = 3000) -> str:
    if not XAI_API_KEY:
        raise RuntimeError("XAI_API_KEY が設定されていません")
    # 呼び出し（再試行・タイムアウト・ログ）は common/external_api.py（[[EXTERNAL-API-CLIENT-UNIFY-1]]）
    try:
        return grok_text(grok_messages(user_prompt, system_prompt), GROK_MODEL, "TAIL KPIの抽出", api_key=XAI_API_KEY,
                         max_tokens=max_tokens, temperature=0.1)
    except ExternalApiError as e:
        raise RuntimeError(f"Grokの呼び出しに失敗: {e}") from e


def extract_json_from_response(text: str) -> Dict[str, Any]:
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    if m:
        return json.loads(m.group(1))
    start = text.find("{")
    end   = text.rfind("}") + 1
    if start >= 0 and end > start:
        return json.loads(text[start:end])
    raise ValueError(f"JSONが見つかりません: {text[:300]}")


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# CIK・Proposal 読み込み
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def load_proposal(ticker: str) -> Optional[Dict[str, Any]]:
    path = os.path.join(KPI_PROPOSALS_DIR, f"{ticker}_proposal.json")
    if not os.path.exists(path):
        print(f"  [WARN] proposal未発見: {path}")
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def get_manual_kpis(proposal: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [k for k in proposal.get("proposed_kpis", []) if not k.get("auto_fetchable")]


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 本文は common/filing_text（保存）から読む（2026-12-18、[[STONKS-DEFICIT-REALITY-EPIC-1]] ③の続き）
#   10-Q の MD&A・8-K の Exhibit 99.1 の取得と節の切り出しは store.latest_text の1か所。
#   ここは切る長さを渡して読むだけ（以前は取得・切り出しの写しが長さの違う版を含め6つあった）。
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def read_text(ticker: str, cik: str, source: str, max_chars: Optional[int] = None) -> Tuple[Optional[str], Optional[str]]:
    """source="10-Q" か "8-K" の最新の本文と呼び名（10-Q は四半期、8-K は提出日）。max_chars=None は全文。"""
    return _filing_store.latest_text(ticker, cik, source, max_chars)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# キーワードアンカー抽出（[[TAIL-XBRL-SEGMENT-FETCHER-
# NONDIMENSIONED-GAP-1]] Step5、2026-08-21⑨新設）
#
# 「冒頭N文字」方式では、開示が文書の後方（例: SOFIのNCO/NIMは10-Q本文の
# 35,772文字目・102,602文字目付近）にある場合に取りこぼす。下の関数は
# 全文（切り詰めなし）からキーワードを手がかりに該当箇所だけを切り出す。
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def extract_by_keyword_anchor(
    full_text: str,
    keyword_candidates: List[str],
    window: int = 1500,
) -> Optional[str]:
    """
    全文（切り詰め前）に対し優先順位付きキーワード候補を順に試し、
    最初にヒットした候補の前後（window文字）を切り出して返す。

    「候補リストの先頭から順に試し、最初にヒットしたものを採用」する
    設計であり、「テキスト中で最も早く出現する語」を採用するのでは
    ない——候補の順序自体が定義の確からしさの優先度を表す。例えば
    SOFIのNCOでは、8-Kの"would have been"を含む一過性除外後の調整値
    ではなく、10-Qの正式な比率表現（"annualized ratio of net
    charge-offs..."）を候補の先頭に置くことで、より曖昧な表現を
    誤って拾わないようにする。

    候補がいずれも見つからない場合はNoneを返す（Grokへは渡さず、
    「未発見」のまま扱う。空文字列を渡して誤抽出を誘発しない）。
    """
    for kw in keyword_candidates:
        m = re.search(re.escape(kw), full_text, re.IGNORECASE)
        if m:
            start = max(0, m.start() - window)
            end   = min(len(full_text), m.end() + window)
            return full_text[start:end]
    return None


# KPI名 → キーワードアンカー抽出の設定（優先順位付きフレーズ・検索
# 対象ドキュメント）。「冒頭N文字」方式で見つからなかったKPIのみ、このテーブルに登録があれば
# 追加のフォールバック抽出を試みる（extract_layer3()参照）。
# 登録の無いKPI・ティッカーには一切影響しない。
KEYWORD_ANCHOR_CANDIDATES: Dict[str, Dict[str, Any]] = {
    "正味貸倒率（NCO）": {
        "phrases": [
            "annualized ratio of net charge-offs to average loans outstanding",
            "ratio of net charge-offs",
        ],
        # 8-Kの調整後仮定値（"would have been approximately 3.7%"）を
        # 誤って拾わないよう、10-Q本文の正式な比率表現のみを対象とする
        # （tail_kpi_map.jsonのxbrl_member="sofi:PersonalLoansMember"は
        # この10-Q表と対応している）。
        "sources": ["10-Q"],
    },
    "純金利マージン（NIM）": {
        "phrases": ["net interest margin"],
        # NIMは10-Q・8-Kとも同一値（5.98%）のため両方を対象にしてよい。
        "sources": ["10-Q", "8-K"],
    },
}


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# Grokプロンプト構築
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def build_extract_prompt(
    ticker: str,
    quarter: str,
    kpis: List[Dict[str, Any]],
    filing_text: str,
) -> str:
    kpi_list = json.dumps(
        [{"name": k["name"], "extraction_hint": k.get("extraction_hint", "")} for k in kpis],
        ensure_ascii=False, indent=2
    )
    return f"""## 抽出対象KPI（extraction_hint付き）
{kpi_list}

## 決算資料テキスト（{ticker} {quarter}）
{filing_text}

## 出力形式（JSONのみ、説明文不要）:
{{
  "extracted_kpis": [
    {{
      "name": "NDR（ネット・ダラー・リテンション）",
      "value": "150%",
      "value_numeric": 150,
      "unit": "%",
      "source_text": "抽出元の原文（50文字以内）",
      "confidence": "high",
      "quarter": "{quarter}"
    }}
  ],
  "not_found": ["見つからなかったKPI名"]
}}

ルール:
- 数値が明示されている場合のみ value を記入（推測・計算禁止）
- 見つからない場合は not_found に名前を入れる
- confidence: high=原文に明記 / medium=文脈から判断 / low=推測要素あり"""


def _try_keyword_anchor_fallback(
    ticker: str,
    cik: str,
    quarter: str,
    not_found_kpis: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """
    通常抽出（冒頭N文字方式）でnot_foundとなったKPIのうち、
    KEYWORD_ANCHOR_CANDIDATESに登録があるものだけを対象に、全文
    キーワードアンカー抽出→追加のGrok呼び出しで再挑戦する。

    登録の無いKPI・ティッカーでは`targets`が空になり、通常の
    extract_layer3()フローには一切影響しない（extracted_kpis/
    not_foundとも空のdictを返す）。
    """
    targets = [k for k in not_found_kpis if k["name"] in KEYWORD_ANCHOR_CANDIDATES]
    if not targets:
        return {}

    full_texts: Dict[str, Optional[str]] = {}

    snippets: Dict[str, str] = {}
    for k in targets:
        name = k["name"]
        spec = KEYWORD_ANCHOR_CANDIDATES[name]
        for source in spec["sources"]:
            if source not in full_texts:
                full_texts[source] = read_text(ticker, cik, source)[0]
            text = full_texts[source]
            if not text:
                continue
            snippet = extract_by_keyword_anchor(text, spec["phrases"])
            if snippet:
                snippets[name] = f"[{source}より抜粋]\n{snippet}"
                break  # 最初に見つかったsourceを採用（sources順=優先度）

    if not snippets:
        return {}

    kpi_subset = [k for k in targets if k["name"] in snippets]
    combined_snippets = "\n\n".join(
        f"### {name}\n{txt}" for name, txt in snippets.items()
    )
    prompt = build_extract_prompt(ticker, quarter, kpi_subset, combined_snippets)
    print(f"\n  ── Grok キーワードアンカー抽出フォローアップ ({ticker}) ──")
    raw = call_grok(user_prompt=prompt, system_prompt=EXTRACT_SYSTEM, max_tokens=1000)
    return extract_json_from_response(raw)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 1銘柄の Layer 3 生成
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def extract_layer3(ticker: str, dry_run: bool = False) -> Optional[str]:
    ticker = ticker.upper()
    print(f"\n{'─' * 60}")
    print(f"  {ticker} Layer 3 テキスト抽出")
    print(f"{'─' * 60}")

    cik = _tickers_mod.get_cik(ticker)
    if not cik:
        print(f"  [ERROR] {ticker} の CIK が見つかりません")
        return None

    proposal   = load_proposal(ticker)
    manual_kpis = get_manual_kpis(proposal) if proposal else []

    if not manual_kpis:
        print(f"  [SKIP] {ticker} に auto_fetchable=false のKPIがありません")
        return None

    print(f"  抽出対象KPI: {len(manual_kpis)} 件")
    for k in manual_kpis:
        print(f"    - {k['name']} (hint: {k.get('extraction_hint', '—')})")

    # 本文は保存から読む（無ければ common/filing_text が取って保存する）
    mda_text, quarter = read_text(ticker, cik, "10-Q", MDA_CHARS)
    if not mda_text:
        print(f"  [ERROR] 10-Q MD&A テキスト取得失敗")
        return None

    ex99_text, _filed = read_text(ticker, cik, "8-K", EX99_CHARS)

    # テキスト結合（最大MAX_TEXT_CHARS）
    combined = mda_text
    if ex99_text:
        remaining = MAX_TEXT_CHARS - len(combined)
        if remaining > 500:
            combined += f"\n\n--- 決算プレスリリース (8-K EX-99.1) ---\n{ex99_text[:remaining]}"

    if dry_run:
        print(f"\n=== [DRY-RUN] 取得テキスト（先頭500文字） ===")
        print(combined[:500])
        print(f"...\n=== DRY-RUN 完了（Grok呼び出しなし） ===")
        return None

    # Grok で KPI 抽出
    prompt = build_extract_prompt(ticker, quarter or "不明", manual_kpis, combined)
    print(f"\n  ── Grok KPI 抽出 ({ticker} {quarter}) ──")
    raw = call_grok(user_prompt=prompt, system_prompt=EXTRACT_SYSTEM, max_tokens=2000)
    result = extract_json_from_response(raw)

    extracted   = result.get("extracted_kpis", [])
    not_found   = result.get("not_found", [])

    print(f"  抽出結果: {len(extracted)} 件取得 / {len(not_found)} 件未発見")
    for e in extracted:
        print(f"    ✓ [{e.get('confidence','?')}] {e.get('name','?')}: {e.get('value','?')}")
    for nf in not_found:
        print(f"    ✗ 未発見: {nf}")

    # キーワードアンカー抽出フォールバック（[[TAIL-XBRL-SEGMENT-FETCHER-
    # NONDIMENSIONED-GAP-1]] Step5）。KEYWORD_ANCHOR_CANDIDATESに登録の
    # 無いKPI・ティッカーではtargetsが空になり、以降の処理に一切影響
    # しない（extracted/not_foundとも変化しない）。
    if not_found:
        still_missing_kpis = [k for k in manual_kpis if k["name"] in not_found]
        followup = _try_keyword_anchor_fallback(
            ticker, cik, quarter or "不明", still_missing_kpis
        )
        f_extracted = followup.get("extracted_kpis", [])
        if f_extracted:
            print(f"  [キーワードアンカー] 追加取得: {len(f_extracted)} 件")
            for e in f_extracted:
                print(f"    ✓ [{e.get('confidence','?')}] {e.get('name','?')}: {e.get('value','?')}")
            f_names = {e.get("name") for e in f_extracted if e.get("name")}
            extracted = extracted + f_extracted
            not_found = [n for n in not_found if n not in f_names]

    kpis_map: Dict[str, Any] = {}
    for e in extracted:
        name = e.get("name", "")
        if name:
            kpis_map[name] = {
                "value":       e.get("value"),
                "value_numeric": e.get("value_numeric"),
                "unit":        e.get("unit", ""),
                "source_text": e.get("source_text", ""),
                "confidence":  e.get("confidence", "medium"),
                "quarter":     e.get("quarter", quarter),
            }

    os.makedirs(KPI_DIR, exist_ok=True)
    now_jst   = datetime.now(JST)
    out_path  = os.path.join(KPI_DIR, f"{ticker}_layer3.json")
    layer3_complete = len(not_found) == 0

    output = {
        "ticker":          ticker,
        "fetched_at":      now_jst.isoformat(),
        "quarter":         quarter,
        "layer3_complete": layer3_complete,
        "not_found":       not_found,
        "kpis":            kpis_map,
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"  ✓ layer3.json 保存: {out_path}")
    return out_path


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# エントリーポイント
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def main() -> None:
    parser = argparse.ArgumentParser(description="TANUKI TAIL — Layer 3 テキストKPI抽出")
    parser.add_argument("--ticker", nargs="+", required=True, help="対象ティッカー（複数指定可）")
    parser.add_argument("--dry-run", action="store_true", help="Grok呼び出しをスキップ")
    args = parser.parse_args()

    now_jst = datetime.now(JST)
    print(f"TANUKI TAIL Layer 3 テキスト抽出 — {now_jst.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print("=" * 60)

    results: Dict[str, bool] = {}
    for t in args.ticker:
        try:
            path = extract_layer3(t, dry_run=args.dry_run)
            results[t.upper()] = path is not None or args.dry_run
        except Exception as e:
            print(f"  [ERROR] {t}: {e}")
            results[t.upper()] = False

    print(f"\n{'━' * 60}")
    for t, ok in results.items():
        print(f"  {'OK' if ok else 'NG'}: {t}")


if __name__ == "__main__":
    main()
