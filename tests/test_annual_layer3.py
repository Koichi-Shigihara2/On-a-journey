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
