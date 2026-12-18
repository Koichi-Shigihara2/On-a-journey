"""[[LAYER3-DA-PARTIAL-CONCEPT-MRVL-1]]: D&A の規則4・5・範囲（common/sec_data/layer3_builder.py の _apply_da_scope_rules）。
docs/architecture/LAYER3_DA_PARTIAL_STEP0.md「決定（2026-12-19）」。値の数は合成データで、実データは手元の company_facts で
原本（10-K のキャッシュフロー計算書の D&A の行）と照らす。"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.sec_data import layer3_builder as L  # noqa: E402

PAIR = L.PARTIAL_SUM_FIELDS["depreciation_and_amortization"]
DA, DDA, ACC, OTH = "DepreciationAndAmortization", "DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet", "OtherDepreciationAndAmortization"
DEP, AMO = PAIR


def ent(end, val, tag, annual=True):
    return {"end": end, "val": val, "first_val": val, "first_filed": "2026-01-01", "source_tag": tag, "is_annual": annual, "is_ytd": False,
            "period_days": 365 if annual else 91}


def run(ticker, **series):
    used = list(series)
    return L._apply_da_scope_rules(ticker, [list(v) for v in series.values()], used, PAIR)


def vals(res, tag):
    per, used = res
    return {(e["end"], e["is_annual"]): e["val"] for e in per[used.index(tag)]} if tag in used else {}


# ── 規則4 ──
def test_rule4_other_plus_amortization_when_amortization_is_larger():
    res = run("XXX", **{OTH: [ent("2026-01-31", 348.6, OTH)], AMO: [ent("2026-01-31", 942.0, AMO)]})
    assert vals(res, DEP + "+" + AMO) == {} and vals(res, OTH + "+" + AMO) == {("2026-01-31", True): pytest.approx(1290.6)}
    assert OTH not in res[1]                                    # Other は単独では採らない
    assert res[0][res[1].index(OTH + "+" + AMO)][0]["partial_sum"] is True


def test_rule4_skipped_when_amortization_is_not_larger_than_other_estc():
    res = run("XXX", **{OTH: [ent("2026-04-30", 12.3, OTH)], AMO: [ent("2026-04-30", 9.2, AMO)]})
    assert OTH + "+" + AMO not in res[1]


def test_rule4_total_tag_equal_to_other_is_partial_mrvl_fy23():
    sa = [ent("2023-01-28", 304.9, DA)]
    res = run("XXX", **{DA: sa, OTH: [ent("2023-01-28", 304.9, OTH)], AMO: [ent("2023-01-28", 1087.4, AMO)]})
    assert vals(res, DA) == {}                                  # 合計のタグ（Other だけ）は外れ、和になる
    e = res[0][res[1].index(OTH + "+" + AMO)][0]
    assert e["val"] == pytest.approx(1392.3) and e["total_tag_was_partial"] == DA


def test_rule4_keeps_the_real_total_larger_than_the_sum_adbe():
    res = run("XXX", **{DDA: [ent("2025-11-28", 818.0, DDA)], OTH: [ent("2025-11-28", 236.0, OTH)], AMO: [ent("2025-11-28", 310.0, AMO)]})
    assert vals(res, DDA) == {("2025-11-28", True): 818.0}      # 合計のタグは落とさない（和 546 は優先順位で負ける）


def test_rule4_larger_sum_wins_over_depreciation_plus_amortization():
    per, used = L._add_partial_sum_series([[ent("2026-01-31", 221.7, DEP)], [ent("2026-01-31", 942.0, AMO)]], [DEP, AMO], PAIR)
    per, used = L._apply_da_scope_rules("XXX", per + [[ent("2026-01-31", 348.6, OTH)]], used + [OTH], PAIR)
    assert vals((per, used), DEP + "+" + AMO) == {}
    assert vals((per, used), OTH + "+" + AMO)[("2026-01-31", True)] == pytest.approx(1290.6)


# ── 規則5 ──
def test_rule5_larger_nested_total_is_adopted_over_the_smaller_part_fico():
    res = run("XXX", **{DA: [ent("2026-09-30", 10.6, DA)], DDA: [ent("2026-09-30", 16.7, DDA)]})
    assert vals(res, DA) == {} and vals(res, DDA) == {("2026-09-30", True): 16.7}


def test_rule5_reversed_nesting_is_not_adopted_and_marked():
    res = run("XXX", **{DA: [ent("2026-09-30", 100.0, DA)], DDA: [ent("2026-09-30", 60.0, DDA)]})
    assert vals(res, DA) == {("2026-09-30", True): 100.0} and vals(res, DDA) == {}
    assert res[0][res[1].index(DA)][0]["total_tag_conflict"] == DDA


def test_rule5_equal_values_change_nothing():
    res = run("XXX", **{DA: [ent("2026-09-30", 10.0, DA)], DDA: [ent("2026-09-30", 10.0, DDA)]})
    assert vals(res, DA) and vals(res, DDA)


def test_scope_accretion_row_only_for_registered_tickers():
    series = {DDA: [ent("2025-12-31", 1986.0, DDA)], ACC: [ent("2025-12-31", 2950.0, ACC)]}
    reg = run("VST", **series)
    assert vals(reg, ACC) == {("2025-12-31", True): 2950.0} and vals(reg, DDA) == {} and reg[1][0] == ACC
    unreg = run("XXX", **series)
    assert ACC not in unreg[1] and vals(unreg, DDA) == {("2025-12-31", True): 1986.0}
    assert unreg[0][unreg[1].index(DDA)][0]["total_tag_conflict"] == ACC


def test_quarterly_keys_are_independent_of_annual_keys():
    res = run("XXX", **{DA: [ent("2026-03-31", 2.0, DA, annual=False), ent("2026-12-31", 10.0, DA)],
                        DDA: [ent("2026-12-31", 12.0, DDA)]})
    assert vals(res, DA) == {("2026-03-31", False): 2.0} and vals(res, DDA) == {("2026-12-31", True): 12.0}


# ── 実データ（手元の company_facts）: 原本の CF の行と一致 ──
M = 1_000_000


def _annual(ticker, end):
    p = ROOT / "common" / "sec_data" / "data" / ticker / "company_facts.json"
    if not p.exists():
        pytest.skip(f"{ticker} の company_facts が無い")
    store = L.build_ticker_store(ticker)
    got = [x for x in L.get_field_entries(store, "depreciation_and_amortization") if x.get("is_annual") and x["end"] == end]
    assert got, (ticker, end)
    return got[0]["val"]


@pytest.mark.parametrize("ticker,end,orig_m", [
    ("MRVL", "2024-02-03", 1397.7), ("MRVL", "2025-02-01", 1356.9), ("MRVL", "2026-01-31", 1290.6),   # 原本 10-K 2026: 348.6＋942.0 ほか
    ("MRVL", "2023-01-28", 1392.3),                                                                  # 304.9＋1,087.4
    ("FICO", "2026-09-30", 16.718), ("JOBY", "2023-12-31", 30.493), ("HWM", "2019-12-31", 536.0),
    ("ELF", "2018-12-31", 17.861), ("SOUN", "2025-12-31", 34.130), ("VST", "2019-12-31", 1876.0),
])
def test_real_annual_da_matches_the_original_cash_flow_line(ticker, end, orig_m):
    assert _annual(ticker, end) == pytest.approx(orig_m * M, rel=0.002)


def test_real_estc_unchanged_original_equals_layer3():
    assert _annual("ESTC", "2020-04-30") == pytest.approx(12.859 * M, rel=0.005)          # 原本 12,859K。Other＋償却にしない


def test_real_msci_unchanged():
    assert _annual("MSCI", "2025-12-31") == pytest.approx((23.4 + 169.5) * M, rel=0.002)  # 規則1の和（減価償却＋無形資産の償却）のまま
