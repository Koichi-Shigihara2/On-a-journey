"""PARSER-LAYER3 段7e（parser.py の削除）で Layer3 の側に足したテスト（docs/architecture/PARSER_LAYER3_STAGE7E_STEP0.md §3）

parser のテストが見ていて Layer3 に検査が無かった3つ:
  1. SPAC・殻の年の判定（basis_mix.shell_year_ends。parser の _resolve_bs_entity_mixing の代わり）
  2. タグ競合の検知（revenue_tag_conflict_check。parser 経由から Layer3 の側に作り直した）
  3. 年次の粗利の補完で売上・原価の片方が欠ける場合と複数年
"""
import logging

from common.sec_data import revenue_tag_conflict_check as rc
from common.sec_data.basis_mix import shell_year_ends
from common.sec_data.layer3_builder import _backfill_gross_profit, build_ticker_store


# ---- 1. SPAC・殻の年 ----

def _ni(end, first_val, val):
    return {"end": end, "val": val, "first_val": first_val, "is_annual": True, "is_ytd": False}


def _store(entries):
    return {"fields": {"net_income": {"category": "flow", "entries": entries}}}


def test_shell_year_is_an_annual_net_income_whose_first_value_is_under_a_tenth_of_the_latest():
    s = _store([_ni("2020-12-31", -3.0, -64.0), _ni("2021-12-31", -50.0, -60.0), _ni("2022-12-31", 10.0, 10.0)])
    assert shell_year_ends(s) == {"2020-12-31"}


def test_shell_year_is_empty_without_a_store_or_when_the_value_never_changed():
    assert shell_year_ends(None) == set()
    assert shell_year_ends(_store([_ni("2020-12-31", 5.0, 5.0)])) == set()


def test_shell_years_of_the_real_spac_tickers_are_exactly_the_four_known_years():
    """2026-12-19 の測定で101銘柄の当たりは ASTS 2020・SOUN 2021・VRT 2018・VRT 2019 の4年だけ。通常の銘柄は空"""
    logging.disable(logging.CRITICAL)
    try:
        got = {t: sorted(shell_year_ends(build_ticker_store(t))) for t in ("ASTS", "SOUN", "VRT", "AAPL")}
    finally:
        logging.disable(logging.NOTSET)
    assert got == {"ASTS": ["2020-12-31"], "SOUN": ["2021-12-31"], "VRT": ["2018-12-31", "2019-12-31"], "AAPL": []}


# ---- 2. タグ競合の検知 ----

def _facts(tag_values):
    """{タグ: {期末年: 値}} から、12月決算・10-K・FY の company_facts を作る"""
    gaap = {}
    for tag, years in tag_values.items():
        gaap[tag] = {"units": {"USD": [
            {"start": f"{y}-01-01", "end": f"{y}-12-31", "val": v, "form": "10-K", "fp": "FY", "fy": y, "filed": f"{y + 1}-02-20", "accn": f"a{y}"}
            for y, v in years.items()]}}
    return {"facts": {"us-gaap": gaap}}


def _check(monkeypatch, tag_values):
    monkeypatch.setattr(rc, "load_company_facts", lambda t, data_dir=None: _facts(tag_values))
    monkeypatch.setattr(rc, "_adopted_values", lambda t: {})
    return rc.check_revenue_tag_conflict("ZZZ")


def test_tag_conflict_is_detected_when_two_revenue_tags_differ_by_two_times_or_more(monkeypatch):
    r = _check(monkeypatch, {"RevenueFromContractWithCustomerExcludingAssessedTax": {2023: 130e6, 2024: 140e6},
                             "RevenuesNetOfInterestExpense": {2023: 1100e6, 2024: 150e6}})
    assert r["status"] == "WARN"
    assert [(c["field"], c["fiscal_year"]) for c in r["conflicts"]] == [("revenue", 2023)]   # 2024 は1.07倍で出ない
    assert r["conflicts"][0]["max_ratio"] == 8.46


def test_tag_conflict_ignores_values_under_one_million_and_single_tags(monkeypatch):
    assert _check(monkeypatch, {"Revenues": {2023: 100e6}})["status"] == "OK"
    r = _check(monkeypatch, {"Revenues": {2023: 100e6}, "RevenueFromContractWithCustomerExcludingAssessedTax": {2023: 0.5e6}})
    assert r["status"] == "OK"


def test_tag_conflict_is_detected_for_the_real_sofi_and_ionq_cases():
    """BUG-REV-SPAC-1（IONQ 2022: Revenues 1,235M と営業収益 11.1M）・SEC-REV-FINTECH-1（SOFI の売上の2タグ）"""
    logging.disable(logging.CRITICAL)
    try:
        ionq = rc.check_revenue_tag_conflict("IONQ")
        sofi = rc.check_revenue_tag_conflict("SOFI")
    finally:
        logging.disable(logging.NOTSET)
    assert ("revenue", 2022) in {(c["field"], c["fiscal_year"]) for c in ionq["conflicts"]}
    assert max(c["max_ratio"] for c in ionq["conflicts"] if c["field"] == "revenue") > 100
    assert {"revenue"} <= {c["field"] for c in sofi["conflicts"]} and sofi["status"] == "WARN"


# ---- 3. 年次の粗利の補完（欠ける場合・複数年）----

def _e(end, val, accn="a1"):
    return {"end": end, "val": val, "accn": accn, "is_annual": True, "is_ytd": False, "form": "10-K", "filed": "2026-02-01", "fp": "FY",
            "fy": 2025, "start": "2025-01-01", "period_days": 365}


def _run(rev, cogs):
    f = {"revenue": {"entries": list(rev)}, "cost_of_revenue": {"entries": list(cogs)}, "gross_profit": {"entries": []}}
    _backfill_gross_profit(f)
    return f["gross_profit"]["entries"]


def test_annual_gross_profit_is_skipped_when_revenue_or_cost_of_revenue_is_missing_for_the_year():
    assert _run([], [_e("2025-12-31", 600.0)]) == []
    assert _run([_e("2025-12-31", 1000.0)], []) == []
    # 別の年にしか値が無い
    assert _run([_e("2024-12-31", 1000.0)], [_e("2025-12-31", 600.0)]) == []


def test_annual_gross_profit_handles_each_year_independently():
    es = _run([_e("2024-12-31", 900.0), _e("2025-12-31", 1000.0)], [_e("2024-12-31", 500.0), _e("2025-12-31", 600.0)])
    assert {e["end"]: e["val"] for e in es} == {"2024-12-31": 400.0, "2025-12-31": 400.0}


def test_annual_gross_profit_does_nothing_when_the_fields_are_absent():
    f = {}
    _backfill_gross_profit(f)
    assert f == {}
