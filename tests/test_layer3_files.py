"""年次・四半期のファイルの書き手 layer3_files.py（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7c、2026-12-20）と、
CHECK-29 の移し先 bs_identity.py、CHECK-31（ファイルの再現）のテスト。SEC・実データは使わない（合成のストア）。"""
import json
import os

from common.sec_data import bs_identity as bi
from common.sec_data import layer3_files as lf
from common.sec_data import report_consistency_check as rcc
from common.sec_data.bs_lines import NO_BS_LINE_MARK
from common.sec_data.fiscal_label import FiscalContext, FiscalLabels


def _e(end, val, annual=True, first_val=None, accn="A1", tag="T", **kw):
    d = {"end": end, "val": val, "first_val": val if first_val is None else first_val, "is_annual": annual, "is_ytd": False,
         "accn": accn, "filed": "2026-02-01", "source_tag": tag}
    d.update(kw)
    return d


def _store(**fields):
    out = {}
    for name, ents in fields.items():
        cat = "stock" if name in ("total_assets", "total_liabilities", "stockholders_equity", "short_term_debt", "long_term_debt",
                                  "cash_and_equivalents", "minority_interest") else "flow"
        out[name] = {"category": cat, "entries": ents}
    return {"fields": out}


def test_annual_value_is_val_only_for_the_latest_10k_and_first_val_for_older_years():
    st = _store(revenue=[_e("2023-12-31", 120.0, first_val=100.0, accn="OLD"), _e("2024-12-31", 220.0, first_val=200.0, accn="LATEST")])
    old = lf.build_record("T", st, "2023-12-31", 2023, True, basis_accn="LATEST")
    new = lf.build_record("T", st, "2024-12-31", 2024, True, basis_accn="LATEST")
    assert old["pl"]["revenue"] == 100.0          # 最新の10-Kに載らない年は最初の申告の値
    assert new["pl"]["revenue"] == 220.0          # 最新の10-Kの年は val
    q = lf.build_record("T", _store(revenue=[_e("2024-03-31", 55.0, annual=False, first_val=50.0)]), "2024-03-31", "2024Q1", False)
    assert q["pl"]["revenue"] == 55.0             # 四半期は val（その期を最後に申告した値）


def test_zero_is_written_only_when_confirmed():
    st = _store(
        revenue=[_e("2024-12-31", 10.0)],
        short_term_debt=[_e("2024-12-31", 0.0, source_tag="bs_lines", mark=NO_BS_LINE_MARK)],     # 貸借対照表に行なし（確認済み）
        long_term_debt=[_e("2024-12-31", 0.0, source_tag="bs_lines")],                              # bs_lines の足した 0（行なし以外）
        minority_interest=[_e("2024-12-31", 0.0, source_tag="MinorityInterest")],                    # 原本のタグが 0 を申告
        cash_and_equivalents=[_e("2024-12-31", 0.0, source_tag="X", derived=True)],                  # 逆算の 0
    )
    r = lf.build_record("T", st, "2024-12-31", 2024, True)
    assert r["bs"]["short_term_debt"] == 0.0 and r["bs"]["minority_interest"] == 0.0
    assert "long_term_debt" not in r["bs"] and "cash_and_equivalents" not in r["bs"]


def test_negative_nonneg_field_becomes_missing_with_a_mark():
    st = _store(revenue=[_e("2024-12-31", -5.0)], net_income=[_e("2024-12-31", 3.0)])
    r = lf.build_record("T", st, "2024-12-31", 2024, True)
    assert "revenue" not in r["pl"] and r["replace_marks"]["revenue"] == "nonneg_layer3_negative"


def test_gross_profit_identity_breaks_both_or_neither():
    ok = _store(revenue=[_e("2024-12-31", 100.0)], cost_of_revenue=[_e("2024-12-31", 60.0)], gross_profit=[_e("2024-12-31", 40.0)])
    bad = _store(revenue=[_e("2024-12-31", 100.0)], cost_of_revenue=[_e("2024-12-31", 60.0)], gross_profit=[_e("2024-12-31", 10.0)])
    assert lf.build_record("T", ok, "2024-12-31", 2024, True)["pl"]["gross_profit"] == 40.0
    r = lf.build_record("T", bad, "2024-12-31", 2024, True)
    assert "gross_profit" not in r["pl"] and "cost_of_revenue" not in r["pl"] and r["pl"]["revenue"] == 100.0


def test_capex_and_fcf_are_not_written_for_quarters_but_fcf_is_for_years():
    ents = {"operating_cash_flow": [_e("2024-12-31", 100.0)], "capital_expenditure": [_e("2024-12-31", 30.0)]}
    a = lf.build_record("T", _store(**ents), "2024-12-31", 2024, True)
    assert a["cf"]["capital_expenditure"] == 30.0 and a["cf"]["free_cash_flow"] == 70.0
    qents = {k: [dict(v[0], is_annual=False)] for k, v in ents.items()}
    q = lf.build_record("T", _store(**qents), "2024-12-31", "2024Q4", False)
    assert "capital_expenditure" not in q["cf"] and "free_cash_flow" not in q["cf"] and q["cf"]["operating_cash_flow"] == 100.0


def test_fill_missing_override_fills_a_cell_with_a_citation():
    ov = {"T": {"2024": {"fields": {"rpo": {"value": 9.0, "source_accn": "S", "source_filed": "2025-02-01", "fill_missing": True}}}}}
    r = lf.build_record("T", _store(revenue=[_e("2024-12-31", 1.0)]), "2024-12-31", 2024, True, overrides=ov)
    assert r["other"]["rpo"] == 9.0 and r["replace_marks"]["rpo"] == "fact_override"
    assert r["other_provenance"]["rpo"] == {"accn": "S", "filed": "2025-02-01", "is_own_data": False, "override_applied": True}


def test_annual_years_uses_annual_flow_ends_only_and_picks_the_fuller_end_per_label():
    st = _store(
        revenue=[_e("2024-12-31", 1.0), _e("2023-12-31", 1.0)],
        net_income=[_e("2024-12-31", 1.0), _e("2024-06-30", 1.0, annual=False)],              # 四半期の期末は年次の候補にならない
        total_assets=[_e("2024-12-31", 1.0), _e("2024-06-30", 1.0, annual=False), _e("2022-12-31", 1.0)],   # 貸借対照表だけの期末も候補にならない
    )
    labels = FiscalLabels(FiscalContext(12, 12, 31, []), {})
    assert lf.annual_years(st, labels) == {2024: "2024-12-31", 2023: "2023-12-31"}


def test_record_key_order_follows_the_old_files():
    r = lf.ordered({"replace_marks": {}, "cf": {"buyback": 1, "operating_cash_flow": 2}, "ticker": "T", "bs": {}, "period": "2024", "form": "10-K"})
    assert list(r) == ["ticker", "period", "form", "bs", "cf", "replace_marks"] and list(r["cf"]) == ["operating_cash_flow", "buyback"]


def test_writer_is_one_place_and_parser_does_not_write():
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    parser = open(os.path.join(here, "common", "sec_data", "parser.py"), encoding="utf-8").read()
    assert "def save_parsed_data" not in parser and "def parse_and_save" not in parser
    assert not os.path.exists(os.path.join(here, "common", "sec_data", "fixed_registry.json"))
    update = open(os.path.join(here, "common", "sec_data", "update.py"), encoding="utf-8").read()
    assert "write_files(ticker, data_dir)" in update and "parse_and_save" not in update


# ─── CHECK-31: ファイルは Layer3 から同じ値で作り直せる ───
def _put(tmp_path, kind, key, rec):
    d = tmp_path / "T"
    d.mkdir(exist_ok=True)
    (d / f"{kind}_{key}.json").write_text(json.dumps(rec), encoding="utf-8")


def test_check31_reports_a_file_that_differs_from_the_rebuilt_value(tmp_path, monkeypatch):
    monkeypatch.setattr(rcc, "SEC_DATA_DIR", str(tmp_path))
    built = {"annual": {"2024": {"bs": {"total_assets": 10.0}, "pl": {"revenue": 5.0}}}, "quarterly": {}}
    _put(tmp_path, "annual", "2024", {"bs": {"total_assets": 10.0}, "pl": {"revenue": 5.0}})
    assert rcc._check_files_reproducible("T", built) == []
    _put(tmp_path, "annual", "2024", {"bs": {"total_assets": 10.0}, "pl": {"revenue": 6.0}})
    ng = rcc._check_files_reproducible("T", built)
    assert len(ng) == 1 and "NG-31" in ng[0] and "pl.revenue" in ng[0]
    (tmp_path / "T" / "annual_2024.json").unlink()
    assert "無い" in rcc._check_files_reproducible("T", built)[0]


def test_check31_ignores_old_files_that_are_not_rebuilt(tmp_path, monkeypatch):
    monkeypatch.setattr(rcc, "SEC_DATA_DIR", str(tmp_path))
    _put(tmp_path, "quarterly", "2009Q3", {"bs": {"total_assets": 1.0}})           # 保持期間より古い四半期（7d で消す）
    assert rcc._check_files_reproducible("T", {"annual": {}, "quarterly": {}}) == []


# ─── CHECK-29（bs_identity.py）: 本体一致・拡張形で解消・未解消 ───
def _gaap(**tags):
    return {t: {"units": {"USD": rows}} for t, rows in tags.items()}


def _row(val, accn="A1", end="2024-12-31", form="10-K", filed="2025-02-01"):
    return {"val": val, "accn": accn, "end": end, "form": form, "filed": filed}


def _rec(ta, tl, se, accn="A1"):
    return {"2024": {"bs": {"total_assets": ta, "total_liabilities": tl, "stockholders_equity": se},
                     "bs_provenance": {"total_assets": {"accn": accn}}}}


def test_identity_base_match_is_not_recorded():
    us = _gaap(Assets=[_row(100.0)])
    assert bi._check_bs_identity_violations("T", {"annual": _rec(100.0, 60.0, 40.0)}, us) == []


def test_identity_resolved_by_the_allowlisted_nci_tag():
    us = _gaap(Assets=[_row(1_000_000_000.0)], MinorityInterest=[_row(100_000_000.0)])
    v = bi._check_bs_identity_violations("T", {"annual": _rec(1_000_000_000.0, 600_000_000.0, 300_000_000.0)}, us)
    assert len(v) == 1 and v[0]["resolved_by_extension"] is True and v[0]["extra_components"] == {"MinorityInterest": 100_000_000.0}


def test_identity_unresolved_is_reported_as_unresolved():
    us = _gaap(Assets=[_row(1_000_000_000.0)])
    v = bi._check_bs_identity_violations("T", {"annual": _rec(1_000_000_000.0, 600_000_000.0, 200_000_000.0)}, us)
    assert len(v) == 1 and v[0]["resolved_by_extension"] is False


def test_identity_annual_values_come_from_the_10k_in_company_facts():
    us = _gaap(Assets=[_row(100.0, "A1", "2024-12-31"), _row(90.0, "Q1", "2024-09-30", form="10-Q")],
               Liabilities=[_row(60.0, "A1", "2024-12-31")], StockholdersEquity=[_row(40.0, "A1", "2024-12-31")])
    labels = FiscalLabels(FiscalContext(12, 12, 31, []), {})
    got = bi.annual_bs_from_facts(us, labels)
    assert got == {"2024": {"bs": {"total_assets": 100.0, "total_liabilities": 60.0, "stockholders_equity": 40.0},
                            "bs_provenance": {"total_assets": {"accn": "A1"}}}}
    no_liab = _gaap(Assets=[_row(100.0)], StockholdersEquity=[_row(40.0)])
    assert bi.annual_bs_from_facts(no_liab, labels) == {}                    # 負債合計の無い年は恒等式が自明なので対象外


# ─── 7c-2: 公開前に分かった誤りのセルの印（値は変えない）と b2 の fact_overrides ───
def test_7c2_known_error_ledger_marks_the_cell_without_changing_the_value():
    from common.sec_data import val_guard as vg
    ids = [k for k, v in vg.KNOWN_ERRORS_ANNUAL.items() if v == vg.C72_ID]
    assert len(ids) == 37 and vg.C72_ID == "PARSER-LAYER3-7C2-1"
    assert vg.annual_known_error("KO", "2013-12-31", "short_term_debt") == vg.C72_ID
    assert vg.annual_known_error("JNJ", "2017-12-31", "short_term_debt") is None        # 丸めの12セルは対象外
    st = _store(short_term_debt=[_e("2013-12-31", 1.0e9)], revenue=[_e("2013-12-31", 2.0e9)])
    r = lf.build_record("KO", st, "2013-12-31", 2013, True)
    assert r["bs"]["short_term_debt"] == 1.0e9 and r["known_error_marks"] == {"short_term_debt": "known_error:PARSER-LAYER3-7C2-1"}


def test_7c2_cost_of_revenue_overrides_are_registered_with_a_citation():
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    d = json.load(open(os.path.join(here, "common", "sec_data", "fact_overrides.json"), encoding="utf-8"))
    for tk, accn, val in (("CDNS", "0000813672-26-000016", 722249000), ("INTU", "0000896878-25-000035", 3692000000)):
        o = d[tk]["2025"]
        f = o["fields"]["cost_of_revenue"]
        assert f["value"] == val and f["source_accn"] == accn and f["fill_missing"] is True and accn in o["reason"]
    r = lf.build_record("CDNS", _store(revenue=[_e("2025-12-31", 5.3e9)]), "2025-12-31", 2025, True)
    assert r["pl"]["cost_of_revenue"] == 722249000 and r["replace_marks"]["cost_of_revenue"] == "fact_override"


def test_7c2_csgp_amd_overrides_are_registered_with_a_citation():
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    d = json.load(open(os.path.join(here, "common", "sec_data", "fact_overrides.json"), encoding="utf-8"))
    for tk, yr, fld, accn, val in (("CSGP", "2019", "long_term_debt", "0001057352-20-000036", 0),
                                   ("AMD", "2022", "depreciation_and_amortization", "0000002488-23-000047", 4174000000)):
        o = d[tk][yr]
        f = o["fields"][fld]
        assert f["value"] == val and f["source_accn"] == accn and accn in o["reason"]
    from common.sec_data import val_guard as vg
    assert vg.annual_known_error("CSGP", "2019-12-31", "long_term_debt") is None
