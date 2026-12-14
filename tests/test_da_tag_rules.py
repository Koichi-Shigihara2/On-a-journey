"""[[DA-TAG-SELECTION-RULES-1]]: D&A のタグの選び方の規則1〜3（common/sec_data/layer3_builder.py）。
docs/architecture/DA_TAG_SELECTION_STEP0.md。値の数は合成データで、実データは手元の company_facts（ONDS・WDC・SMTC・TSLA）で確かめる。"""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.sec_data import layer3_builder as L  # noqa: E402

PAIR = L.PARTIAL_SUM_FIELDS["depreciation_and_amortization"]


# ── 規則1 ──
def test_rule1_total_within_5pct_of_a_part_and_below_90pct_of_sum_is_partial():
    # ONDS 2026-09-30: DDA 2.578M・減価償却 2.6M（0.9%）・無形資産の償却 33.1M
    assert L._total_tag_is_partial(2_578_000, 2_600_000, 33_100_000)
    assert L._total_tag_is_partial(934_000, 900_000, 18_700_000)           # 3.7%


def test_rule1_keeps_old_tight_match_and_leaves_real_totals_alone():
    assert L._total_tag_is_partial(1000.0, 1004.0, 50.0)                    # 従来の 0.5% 以内
    assert not L._total_tag_is_partial(1050.0, 1000.0, 50.0)                # 合計が和に一致（本物）
    assert not L._total_tag_is_partial(1000.0, 1030.0, 50.0)                # 部分に3%で近いが和の90%以上（旧の許容の外）→ 替えない
    assert not L._total_tag_is_partial(500.0, 1000.0, 900.0)                # どの部分にも5%以内でない


# ── 規則2・3 ──
def e(end, val, tag, annual=False, days=91, **kw):
    d = {"end": end, "val": val, "source_tag": tag, "is_annual": annual, "is_ytd": False, "period_days": 365 if annual else days}
    d.update(kw)
    return d


def test_rule3_drops_quarter_longer_than_105_days_only():
    m = [e("2026-01-02", 92, "DepreciationAndAmortization"), e("2026-04-03", 188, "DepreciationDepletionAndAmortization", days=181),
         e("2026-07-03", 375, "DepreciationDepletionAndAmortization", annual=True), e("2026-10-02", 104, "DepreciationDepletionAndAmortization")]
    out = L._apply_partial_sum_period_rules(m, PAIR)
    assert [x["end"] for x in out] == ["2026-01-02", "2026-07-03", "2026-10-02"]
    assert L._apply_partial_sum_period_rules([e("2026-01-02", 5, "DepreciationAndAmortization", days=55)], PAIR)   # 短期スタブは残す


def test_rule2_partial_only_period_below_half_of_a_total_neighbor_is_dropped():
    m = [e("2026-04-26", 9161, "DepreciationDepletionAndAmortization"), e("2026-10-25", 339, "AmortizationOfIntangibleAssets")]
    assert [x["end"] for x in L._apply_partial_sum_period_rules(m, PAIR)] == ["2026-04-26"]


def test_rule2_keeps_company_that_reports_only_one_line_and_close_values():
    only = [e("2026-03-31", 100, "Depreciation"), e("2026-06-30", 105, "Depreciation"), e("2026-09-30", 98, "Depreciation")]
    assert len(L._apply_partial_sum_period_rules(only, PAIR)) == 3          # 隣も部分のタグ
    near = [e("2026-03-31", 100, "DepreciationAndAmortization"), e("2026-06-30", 60, "Depreciation")]
    assert len(L._apply_partial_sum_period_rules(near, PAIR)) == 2          # 半分以上
    ann = [e("2025-12-31", 40, "Depreciation", annual=True), e("2024-12-31", 100, "DepreciationAndAmortization", annual=True)]
    assert [x["end"] for x in L._apply_partial_sum_period_rules(ann, PAIR)] == ["2024-12-31"]                    # 年次も同じ


def test_rule2_does_not_use_a_neighbor_of_the_other_kind():
    m = [e("2025-12-31", 400, "DepreciationAndAmortization", annual=True), e("2026-03-31", 90, "Depreciation")]
    assert len(L._apply_partial_sum_period_rules(m, PAIR)) == 2             # 年次は四半期の隣ではない


# ── 実データ（手元の company_facts）──
@pytest.fixture(scope="module")
def stores():
    out = {}
    for t in ("ONDS", "WDC", "SMTC", "TSLA"):
        if not (ROOT / "common" / "sec_data" / "data" / t / "company_facts.json").exists():
            pytest.skip(f"{t} の company_facts が無い")
        out[t] = L.build_ticker_store(t)
    return out


def _da(store):
    return {(x["end"], bool(x.get("is_annual"))): x for x in L.get_field_entries(store, "depreciation_and_amortization") if not x.get("is_ytd")}


def _cumulative_dda(ticker, end):
    """company_facts の DepreciationDepletionAndAmortization の、期末が end の累計（いちばん長い期間の値）"""
    cf = json.loads((ROOT / "common" / "sec_data" / "data" / ticker / "company_facts.json").read_text(encoding="utf-8"))
    rows = cf["facts"]["us-gaap"]["DepreciationDepletionAndAmortization"]["units"]["USD"]
    return min((r for r in rows if r["end"] == end), key=lambda r: r["start"])["val"]


def test_real_onds_uses_the_sum_after_rule1(stores):
    d = _da(stores["ONDS"])
    for end, lo in (("2026-06-30", 19e6), ("2026-09-30", 35e6)):
        x = d[(end, False)]
        assert x["source_tag"] == "Depreciation+AmortizationOfIntangibleAssets" and x["val"] > lo


def test_real_wdc_and_smtc_have_no_wrong_quarter_after_rules(stores):
    assert ("2026-04-03", False) not in _da(stores["WDC"])                   # 規則3（2四半期分の累計の差）
    assert _da(stores["WDC"])[("2026-10-02", False)]["val"] == 104_000_000    # 正しい最新期は残る
    # SMTC の 2026-10-25 のQ3は「9か月累計 − 6か月累計」（無形資産の償却だけの単独の値は使わない）。
    # 期待値は company_facts から作る（IONQ のときと同じ方針。TEST-STALE-IONQ-STINVEST-1）
    x = _da(stores["SMTC"])[("2026-10-25", False)]
    assert x["source_tag"] == "DepreciationDepletionAndAmortization"
    assert x["val"] == _cumulative_dda("SMTC", "2026-10-25") - _cumulative_dda("SMTC", "2026-07-26")


def test_real_one_line_reporter_is_unchanged(stores):
    x = _da(stores["TSLA"])[("2026-09-30", False)]
    assert x["source_tag"] == "Depreciation" and x["val"] > 1e9
