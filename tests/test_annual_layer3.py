"""年次の「定義の違い」のセルを Layer3 の val に置き換える（common/sec_data/annual_layer3.py、PARSER-LAYER3-SINGLE-SOURCE-1 段3）"""
from common.sec_data import annual_layer3 as al


def _entry(end, val, first=None, annual=True, **kw):
    return {"end": end, "val": val, "first_val": val if first is None else first, "is_annual": annual, "is_ytd": False,
            "accn": "0000000000-26-000001", "filed": "2026-02-01", **kw}


def _store(**fields):
    return {"fields": {f: {"category": "stock" if f in ("total_assets", "stockholders_equity", "short_term_debt") else "flow", "entries": es}
                       for f, es in fields.items()}}


def _record():
    return {"period": "2024", "bs": {"total_assets": 5000.0, "stockholders_equity": 800.0, "short_term_debt": 70.0},
            "pl": {"revenue": 1000.0, "net_income": 100.0, "gross_profit": 400.0, "operating_income": 150.0},
            "cf": {"operating_cash_flow": 200.0, "capital_expenditure": 30.0, "depreciation_and_amortization": 17.0,
                   "free_cash_flow": 170.0}}


def _base():
    return dict(
        total_assets=[_entry("2024-12-31", 5000.0, annual=False)], stockholders_equity=[_entry("2024-12-31", 800.0, annual=False)],
        short_term_debt=[_entry("2024-12-31", 70.0, annual=False)],
        revenue=[_entry("2024-12-31", 1000.0)], net_income=[_entry("2024-12-31", 100.0)],
        gross_profit=[_entry("2024-12-31", 400.0)], operating_income=[_entry("2024-12-31", 150.0)],
        operating_cash_flow=[_entry("2024-12-31", 200.0)])


def test_definition_difference_is_replaced_and_marked_and_fcf_rebuilt():
    s = _base()
    s["depreciation_and_amortization"] = [_entry("2024-12-31", 181.0)]          # val も first_val も parser と違う（定義の違い）
    s["capital_expenditure"] = [_entry("2024-12-31", 49.0)]
    r = _record()
    ch = al.replace_record(r, _store(**s))
    assert {c[0] for c in ch} == {"cf.depreciation_and_amortization", "cf.capital_expenditure"}
    assert r["cf"]["depreciation_and_amortization"] == 181.0 and r["cf"]["capital_expenditure"] == 49.0
    assert r["replace_marks"]["depreciation_and_amortization"] == al.ANNUAL_MARK
    assert r["cf_provenance"]["capital_expenditure"]["source"] == "layer3_val"
    assert r["cf"]["free_cash_flow"] == 200.0 - 49.0                                # fcf.py の式で作り直す


def test_revision_rounding_zero_frozen_and_split_fields_are_left_alone():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 700.0, first=1000.0)]                    # 改訂（parser は原本と同じ）→段4・5
    s["net_income"] = [_entry("2024-12-31", 1_000_100_000.0)]                       # 丸め（相対差 1e-4）
    s["short_term_debt"] = [_entry("2024-12-31", 0.0, annual=False)]                # Layer3 が 0（0 で埋めない）
    s["stockholders_equity"] = [_entry("2024-12-31", 123.0, annual=False)]          # 凍結した項目
    s["eps_diluted"] = [_entry("2024-12-31", 9.0)]
    r = _record()
    r["pl"]["eps_diluted"] = 3.0
    r["pl"]["net_income"] = 1_000_000_000.0
    ch = al.replace_record(r, _store(**s), frozen={"stockholders_equity"})
    assert ch == [] and "replace_marks" not in r
    assert r["pl"]["revenue"] == 1000.0 and r["bs"]["short_term_debt"] == 70.0 and r["bs"]["stockholders_equity"] == 800.0
    assert r["pl"]["eps_diluted"] == 3.0


def test_year_without_layer3_period_is_not_touched():
    r = _record()
    r["period"] = "2014"
    assert al.replace_record(r, _store(revenue=[_entry("2024-12-31", 1.0)])) == []


def test_spac_year_equity_replaced_by_the_operating_company_value():
    s = _base()
    s["stockholders_equity"] = [_entry("2024-12-31", -166.0, annual=False)]
    r = _record()
    r["bs"]["stockholders_equity"] = 5.0                                            # 合併前の SPAC の値
    al.replace_record(r, _store(**s))
    assert r["bs"]["stockholders_equity"] == -166.0


def test_gross_profit_identity_is_kept_when_revenue_and_cogs_are_replaced():
    """売上・売上原価だけ置き換えて 売上−原価＝粗利 が崩れる（rcc WARN-46）なら、Layer3 の組が整合していれば粗利も置き換え、していなければ取り消す"""
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 450.0)]                                # Layer3 の3つは整合（1100−650＝450）
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    ch = al.replace_record(r, _store(**s))
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1100.0, 650.0, 450.0)
    assert {"pl.revenue", "pl.cost_of_revenue", "pl.gross_profit"} <= {c[0] for c in ch}
    s["gross_profit"] = [_entry("2024-12-31", 999.0)]                                # Layer3 が不整合なら置き換えない
    r2 = _record()
    r2["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r2, _store(**s))
    assert (r2["pl"]["revenue"], r2["pl"]["cost_of_revenue"], r2["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)


def test_frozen_gross_profit_is_not_touched_by_the_identity_guard():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 450.0)]
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r, _store(**s), frozen={"gross_profit"})
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)   # 凍結した粗利は動かさず、売上・原価を取り消す


# ───────── 段4（2026-12-19、案B）: 改訂のセルは最新の 10-K の申告の年だけ置き換える ─────────
LATEST, OLDER = "0000000000-26-000009", "0000000000-25-000002"


def _rev_entry(end, val, first, accn, **kw):
    return _entry(end, val, first=first, accn=accn, form="10-K", filed="2026-03-01" if accn == LATEST else "2025-03-01", **kw)


def test_latest_annual_accn_is_the_newest_10k_among_annual_entries():
    from common.sec_data import basis_mix
    s = _store(revenue=[_rev_entry("2024-12-31", 700.0, 1000.0, LATEST), _rev_entry("2022-12-31", 500.0, 600.0, OLDER)],
               net_income=[_entry("2023-12-31", 1.0, form="10-Q", accn="0000000000-26-000099", filed="2026-05-01")])
    assert basis_mix.latest_annual_accn(s) == LATEST            # 10-K だけ。10-Q の新しい申告は数えない
    assert basis_mix.latest_annual_accn({"fields": {}}) is None and basis_mix.latest_annual_accn(None) is None


def test_revision_cell_is_replaced_only_when_val_comes_from_the_latest_10k():
    s = _base()
    s["revenue"] = [_rev_entry("2024-12-31", 700.0, 1000.0, LATEST)]                # 改訂（parser＝first_val）、最新の 10-K の年
    r = _record()
    assert al.replace_record(r, _store(**s)) == [] and r["pl"]["revenue"] == 1000.0          # basis_accn 無し＝段3のまま
    ch = al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert r["pl"]["revenue"] == 700.0 and r["replace_marks"]["revenue"] == al.REVISION_MARK and ("pl.revenue", 1000.0, 700.0) in ch
    assert r["pl_provenance"]["revenue"]["accn"] == LATEST
    s["revenue"] = [_rev_entry("2024-12-31", 700.0, 1000.0, OLDER)]                 # 古い申告から来る年は原本のまま
    r2 = _record()
    assert al.replace_record(r2, _store(**s), basis_accn=LATEST) == [] and r2["pl"]["revenue"] == 1000.0


def test_revision_applies_only_to_pl_shares_cf_and_keeps_guards():
    s = _base()
    s["total_assets"] = [_rev_entry("2024-12-31", 4000.0, 5000.0, LATEST, is_annual=False)]  # BS は段6
    s["net_income"] = [_rev_entry("2024-12-31", 0.0, 100.0, LATEST)]                # val が 0 は置き換えない
    s["revenue"] = [_rev_entry("2024-12-31", -5.0, 1000.0, LATEST)]                 # 非負の項目が負になる置き換えはしない
    r = _record()
    assert al.replace_record(r, _store(**s), basis_accn=LATEST) == []
    assert r["bs"]["total_assets"] == 5000.0 and r["pl"]["net_income"] == 100.0
    r["pl"]["operating_income"] = 150.0
    s["operating_income"] = [_rev_entry("2024-12-31", 120.0, 150.0, LATEST)]
    assert al.replace_record(r, _store(**s), basis_accn=LATEST, frozen={"operating_income"}) == []   # 凍結


def test_revision_keeps_gross_profit_identity():
    s = _base()
    s["revenue"] = [_rev_entry("2024-12-31", 1100.0, 1000.0, LATEST)]
    s["cost_of_revenue"] = [_rev_entry("2024-12-31", 650.0, 600.0, LATEST)]
    s["gross_profit"] = [_rev_entry("2024-12-31", 450.0, 400.0, LATEST)]
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1100.0, 650.0, 450.0)
    s["gross_profit"] = [_rev_entry("2024-12-31", 999.0, 400.0, LATEST)]            # Layer3 が不整合なら取り消す
    r2 = _record()
    r2["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r2, _store(**s), basis_accn=LATEST)
    assert (r2["pl"]["revenue"], r2["pl"]["cost_of_revenue"], r2["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)


def test_revision_of_eps_and_shares_uses_the_stage_2b_split_marks(monkeypatch):
    s = _base()
    s["eps_diluted"] = [_rev_entry("2024-12-31", 1.2, 12.0, LATEST)]                # 10 分の 1（分割の調整）
    s["shares_diluted"] = [_rev_entry("2024-12-31", 100.0, 10.0, LATEST)]
    r = _record()
    r["pl"]["eps_diluted"] = 12.0
    r["shares"] = {"shares_diluted": 10.0}
    monkeypatch.setattr(al, "_splits", lambda t: [])                                 # 登録の分割なし
    al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    assert r["pl"]["eps_diluted"] == 1.2 and r["shares"]["shares_diluted"] == 100.0
    assert r["replace_marks"]["eps_diluted"] == f"{al.REVISION_MARK}+recast_no_registered_split"     # 段2b と同じ印
    assert r["replace_marks"]["shares_diluted"] == f"{al.REVISION_MARK}+recast_no_registered_split"
    r2 = _record()
    r2["pl"]["eps_diluted"] = 3.0                                                    # 定義の違い（first_val とも違う）の EPS は置き換えない
    s["eps_diluted"] = [_entry("2024-12-31", 1.2)]
    assert al.replace_record(r2, _store(**s), basis_accn=LATEST, ticker="ZZZ") == [] and r2["pl"]["eps_diluted"] == 3.0


def test_spac_year_cells_get_the_known_error_mark_and_values_are_unchanged():
    from common.sec_data import val_guard as vg
    assert set(vg.KNOWN_ERRORS_ANNUAL.values()) == {"PARSER-LAYER3-SPAC-YEAR-1"}
    s = _base()
    s["net_income"] = [_rev_entry("2024-12-31", -79_540_000.0, 100.0, OLDER)]       # 合併後の val（古い申告）。first_val は SPAC の値
    r = _record()
    monkey = {("ZZZ", "2024-12-31", "net_income"): vg.SPAC_YEAR_ID}
    orig = dict(vg.KNOWN_ERRORS_ANNUAL)
    vg.KNOWN_ERRORS_ANNUAL.update(monkey)
    try:
        al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    finally:
        vg.KNOWN_ERRORS_ANNUAL.clear()
        vg.KNOWN_ERRORS_ANNUAL.update(orig)
    assert r["pl"]["net_income"] == 100.0 and r["known_error_marks"] == {"net_income": "known_error:PARSER-LAYER3-SPAC-YEAR-1"}
    assert vg.annual_known_error("soun", "2021-12-31", "net_income") == vg.SPAC_YEAR_ID and vg.annual_known_error("AAPL", "2021-12-31", "net_income") is None


def test_stage5_cf_revision_replaces_ocf_sbc_buyback_but_not_capex_or_da():
    s = _base()
    s["operating_cash_flow"] = [_rev_entry("2024-12-31", 150.0, 200.0, LATEST)]
    s["stock_based_compensation"] = [_rev_entry("2024-12-31", 40.0, 50.0, LATEST)]
    s["buyback"] = [_rev_entry("2024-12-31", 7.0, 9.0, LATEST)]
    s["capital_expenditure"] = [_rev_entry("2024-12-31", 20.0, 30.0, LATEST)]            # 改訂でも触らない（段3と cf_lines の規則）
    s["depreciation_and_amortization"] = [_rev_entry("2024-12-31", 12.0, 17.0, LATEST)]
    r = _record()
    r["cf"].update({"stock_based_compensation": 50.0, "buyback": 9.0})
    ch = al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert {c[0] for c in ch} == {"cf.operating_cash_flow", "cf.stock_based_compensation", "cf.buyback"}
    assert r["cf"]["capital_expenditure"] == 30.0 and r["cf"]["depreciation_and_amortization"] == 17.0
    assert r["replace_marks"]["operating_cash_flow"] == al.REVISION_MARK
    assert r["cf"]["free_cash_flow"] == 150.0 - 30.0                                       # FCF は fcf.py の式で作り直す


def test_rolled_back_gross_profit_cells_keep_the_parser_provenance():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 999.0)]                                 # Layer3 が不整合→取り消し
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    r["pl_provenance"] = {"cost_of_revenue": {"accn": "A", "fy_tag": 2018, "accn_aligned": True}}
    assert al.replace_record(r, _store(**s)) == []
    assert r["pl"]["cost_of_revenue"] == 600.0 and r["pl_provenance"]["cost_of_revenue"] == {"accn": "A", "fy_tag": 2018, "accn_aligned": True}
    assert "replace_marks" not in r
