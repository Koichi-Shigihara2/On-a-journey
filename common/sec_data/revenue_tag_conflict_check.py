"""
common/sec_data/revenue_tag_conflict_check.py
責務: MERGE_ALL_TAGS_FIELDS対象（revenue/selling_and_marketing/
depreciation_and_amortization）の候補XBRLタグ間で、同一会計年度に
値が大きく食い違う「タグ競合」を検知する（読み取り専用・自動修正なし）。

ARCH-DATA-1残課題③: SEC-REV-FINTECH-1（SOFI）・BUG-REV-SPAC-1（IONQ）は
複数候補タグが静かに1つに一本化され、「競合が発生した事実」自体が
失われることが発見を遅らせた根本原因だった
（BACKLOG_DONE.md参照: SOFI=RevenueFromContractWithCustomer($0.62B) vs
RevenuesNetOfInterestExpense($3.61B)、IONQ=Revenues($1,235M) vs
RevenueFromContractWithCustomerExcludingAssessedTax($11.1M)）。

[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7e（2026-12-23）: parser.py の廃止に伴い Layer3 の側で作り直した。
company_facts.json（update.py Step1で既に取得済み・ネットワーク再取得なし）の年次（10-K・FY・約1年）を、
Layer3 の候補タグ（layer3_builder.load_concept_definitions）と年度ラベルの1か所（fiscal_label.py）だけで読む。
全103銘柄で旧版（parser経由）と突き合わせ、旧の検知1,212件のうち1,192件（98.4%）が一致、実例のSOFI・IONQは新旧とも検知した
（docs/architecture/PARSER_LAYER3_STAGE7E_STEP0.md §1.1）。

正誤判定（どの候補タグが正しいか）は行わない。SOFI/IONQの実例が示す
通り判断には業種知識（銀行の収益表示・SPAC上場企業の資金調達）が
必要なため、人間が ticker_overrides.py への登録可否を判断する既存フローに委ねる。
"""

import sys
from datetime import date

from . import fiscal_label
from .fetcher import load_company_facts
from .tickers import get_tanuki_tickers

# 検査する項目（旧 parser.MERGE_ALL_TAGS_FIELDS と同じ3つ）
CHECKED_FIELDS = ("revenue", "selling_and_marketing", "depreciation_and_amortization")

# タグ競合とみなす閾値: 同一会計年度で最大値/最小値の比が2.0倍以上。
# CHECK-21 Revenue段差型急変（common/screening/dcf_validity_checker.py::
# check_c_data_jump()）が採用する2.0倍/0.5倍の閾値を踏襲し、既存の
# 異常検知基準との一貫性を保つ。実例のSOFI(5.8倍)・IONQ(111倍)双方に
# 対して十分な余裕を持って検知できる水準。
CONFLICT_RATIO_THRESHOLD = 2.0

# 微小値のノイズを除外する下限（$1M未満の候補は比較対象外）
MIN_VALUE_FOR_COMPARISON = 1_000_000


def _annual_by_end(us_gaap: dict, tag: str) -> dict:
    """タグの年次（10-K・FY・340〜380日）の値を {期末: 値} で返す。同じ期末は最後に申告されたもの"""
    out: dict = {}
    for e in us_gaap.get(tag, {}).get("units", {}).get("USD", []):
        if e.get("form") not in ("10-K", "10-K/A") or e.get("fp") != "FY":
            continue
        try:
            days = (date.fromisoformat(e["end"]) - date.fromisoformat(e["start"])).days
        except (KeyError, ValueError):
            continue
        if not 340 <= days <= 380:
            continue
        if e["end"] not in out or e.get("filed", "") >= out[e["end"]][0]:
            out[e["end"]] = (e.get("filed", ""), e["val"])
    return {end: fv[1] for end, fv in out.items()}


def _candidate_values_by_year(us_gaap: dict, tags: list, ctx) -> dict:
    """1項目分の全候補タグについて、{会計年度: {タグ名: 値}} を作る（年度ラベルは fiscal_label の1か所）"""
    by_year: dict = {}
    for tag in tags:
        for end, val in _annual_by_end(us_gaap, tag).items():
            by_year.setdefault(fiscal_label.annual_label(ctx, end), {})[tag] = val
    return by_year


def _adopted_values(ticker: str) -> dict:
    """Layer3 が実際に採っている年次の値 {(項目, 会計年度): 値}。作れなければ空"""
    from .layer3_builder import build_ticker_store
    from .layer3_files import annual_entries
    try:
        store = build_ticker_store(ticker)
    except Exception:  # noqa: BLE001  採用値は表示のための補足。作れなくても検知は止めない
        return {}
    if not store:
        return {}
    facts = load_company_facts(ticker)
    us_gaap = (facts or {}).get("facts", {}).get("us-gaap", {})
    ctx = fiscal_label.detect_context(us_gaap)
    out = {}
    for f in CHECKED_FIELDS:
        for e in annual_entries(store, f):
            if e.get("val") is not None:
                out[(f, fiscal_label.annual_label(ctx, e["end"]))] = e["val"]
    return out


def check_revenue_tag_conflict(ticker: str, data_dir: str | None = None) -> dict:
    """
    company_facts.jsonを再読込し、CHECKED_FIELDSの候補タグ間で同一年度の値が
    閾値以上乖離していないか検査する。

    Returns:
    {
      "ticker": str,
      "status": "OK" | "WARN",
      "conflicts": [
        {
          "field": str,                  # "revenue" 等
          "fiscal_year": int,
          "candidates": {tag_name: val, ...},  # 競合した全候補タグと値
          "adopted_tag": str | None,     # Layer3が実際に採っている値と一致する候補タグ名
          "adopted_value": float | None,
          "max_ratio": float,            # 最大値/最小値
        },
        ...
      ],
    }
    """
    from .layer3_builder import load_concept_definitions

    ticker = ticker.upper()
    raw_data = load_company_facts(ticker, data_dir=data_dir)
    if raw_data is None:
        return {"ticker": ticker, "status": "OK", "conflicts": [], "note": "company_facts.json not found"}

    us_gaap = raw_data.get("facts", {}).get("us-gaap", {})
    if not us_gaap:
        return {"ticker": ticker, "status": "OK", "conflicts": []}

    ctx = fiscal_label.detect_context(us_gaap)
    defs = load_concept_definitions()["fields"]

    conflicts = []
    for field_name in CHECKED_FIELDS:
        tags = list(defs.get(field_name, {}).get("candidates", []))
        if not tags:
            continue
        for yr, tag_values in _candidate_values_by_year(us_gaap, tags, ctx).items():
            if len(tag_values) < 2:
                continue  # 候補が1つしかなければ競合しようがない
            comparable = {t: v for t, v in tag_values.items() if abs(v) >= MIN_VALUE_FOR_COMPARISON}
            if len(comparable) < 2:
                continue
            abs_vals = [abs(v) for v in comparable.values()]
            max_v, min_v = max(abs_vals), min(abs_vals)
            if min_v <= 0:
                continue
            ratio = max_v / min_v
            if ratio < CONFLICT_RATIO_THRESHOLD:
                continue
            conflicts.append({
                "field": field_name,
                "fiscal_year": yr,
                "candidates": comparable,
                "adopted_tag": None,
                "adopted_value": None,
                "max_ratio": round(ratio, 2),
            })

    if conflicts:
        adopted = _adopted_values(ticker)
        for c in conflicts:
            v = adopted.get((c["field"], c["fiscal_year"]))
            if v is not None:
                c["adopted_value"] = v
                c["adopted_tag"] = next((t for t, tv in c["candidates"].items() if tv == v), None)

    status = "WARN" if conflicts else "OK"
    return {"ticker": ticker, "status": status, "conflicts": conflicts}


def _format_conflict(c: dict) -> str:
    cand_str = ", ".join(f"{tag}=${v/1e6:,.1f}M" for tag, v in c["candidates"].items())
    if c["adopted_tag"] is not None:
        adopted_str = f"{c['adopted_tag']}=${c['adopted_value']/1e6:,.1f}M"
    elif c["adopted_value"] is not None:
        adopted_str = f"${c['adopted_value']/1e6:,.1f}M（どの候補タグとも一致しない: 補完・差し替えの値）"
    else:
        adopted_str = "不明（Layer3 にこの年の値なし）"
    return (
        f"  [WARN {c['field']} FY{c['fiscal_year']}] 候補タグ競合 (乖離{c['max_ratio']:.1f}倍): "
        f"{cand_str} → 採用値: {adopted_str}"
    )


def main():
    args = sys.argv[1:]
    tickers = args if args else get_tanuki_tickers()
    if not tickers:
        print("対象銘柄が見つかりません。config/cik_lookup.csv を確認してください。")
        sys.exit(1)

    print("=== Revenue系タグ競合チェック ===")
    print(f"対象: {len(tickers)}銘柄 / 閾値: {CONFLICT_RATIO_THRESHOLD}倍")
    print()

    warn_count = 0
    for ticker in tickers:
        result = check_revenue_tag_conflict(ticker)
        if result["status"] == "WARN":
            warn_count += 1
            print(f"⚠️  {ticker}")
            for c in result["conflicts"]:
                print(_format_conflict(c))

    print()
    print(f"合計: {warn_count}/{len(tickers)}銘柄でタグ競合の疑いを検知")


if __name__ == "__main__":
    main()
