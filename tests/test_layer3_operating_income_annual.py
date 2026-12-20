"""段7b: 年次の営業利益の逆算（GP法・pretax法）が layer3_builder の1か所にある。"""
from common.sec_data.layer3_builder import _backfill_operating_income_annual


def _e(end, val, **kw):
    d = {"end": end, "start": f"{int(end[:4]) - 1}{end[4:]}", "fp": "FY", "fy": int(end[:4]), "form": "10-K", "filed": f"{int(end[:4]) + 1}-02-10",
         "period_days": 365, "is_ytd": False, "is_annual": True, "val": val, "accn": f"A{end}", "first_val": val, "first_filed": f"{int(end[:4]) + 1}-02-10"}
    d.update(kw)
    return d


def _fields(**f):
    return {k: {"entries": v} for k, v in f.items()}


def _fy(tag_vals):
    """{tag: {end: val}} → us-gaap の形（10-K・fp=FY）"""
    return {t: {"units": {"USD": [{"fp": "FY", "form": "10-K", "end": e, "val": v, "filed": "2026-02-01"} for e, v in d.items()]}} for t, d in tag_vals.items()}


def test_gp_method_with_restructuring():
    f = _fields(operating_income=[], revenue=[_e("2025-12-31", 100.0)], gross_profit=[_e("2025-12-31", 60.0)],
                research_and_development=[_e("2025-12-31", 20.0)], selling_general_and_administrative=[_e("2025-12-31", 10.0)])
    _backfill_operating_income_annual(f, _fy({"RestructuringCharges": {"2025-12-31": 3.0}}))
    (e,) = f["operating_income"]["entries"]
    assert e["val"] == 60 - 20 - 10 - 3 and e["backfill_source"] == "reconstructed_gp" and e["is_annual"] and e["first_val"] == e["val"]


def test_standard_value_is_never_overwritten():
    f = _fields(operating_income=[_e("2025-12-31", 99.0)], revenue=[_e("2025-12-31", 100.0)], gross_profit=[_e("2025-12-31", 60.0)],
                research_and_development=[_e("2025-12-31", 20.0)], selling_general_and_administrative=[_e("2025-12-31", 10.0)])
    _backfill_operating_income_annual(f, {})
    assert [x["val"] for x in f["operating_income"]["entries"]] == [99.0]


def test_pretax_method_only_when_gp_method_is_unavailable_and_guarded_by_net_income():
    base = dict(operating_income=[], revenue=[_e("2025-12-31", 100.0)])
    us = _fy({"IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": {"2025-12-31": 40.0},
              "NonoperatingIncomeExpense": {"2025-12-31": -5.0}})
    f = _fields(**base, net_income=[_e("2025-12-31", 20.0)])
    _backfill_operating_income_annual(f, us)
    (e,) = f["operating_income"]["entries"]
    assert e["val"] == 45.0 and e["backfill_source"] == "reconstructed_pretax"
    g = _fields(**base, net_income=[_e("2025-12-31", 50.0)])      # 営業利益が純利益を下回る＝非事業性項目の分類ミス → 採らない
    _backfill_operating_income_annual(g, us)
    assert g["operating_income"]["entries"] == []


def test_gp_input_guard_falls_through_to_pretax():
    f = _fields(operating_income=[], revenue=[_e("2025-12-31", 100.0)], gross_profit=[_e("2025-12-31", 150.0)],
                research_and_development=[_e("2025-12-31", 1.0)], selling_general_and_administrative=[_e("2025-12-31", 1.0)])
    us = _fy({"IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": {"2025-12-31": 30.0}})
    _backfill_operating_income_annual(f, us)
    (e,) = f["operating_income"]["entries"]
    assert e["backfill_source"] == "reconstructed_pretax" and e["backfill_detail"]["cross_check"] == "rejected_by_integrity_guard"


def test_pretax_method_first_val_is_not_the_revenue_first_val():
    # 段7c: pretax 法の first_val は売上の first_val ではなく、逆算した営業利益そのもの（売上の改訂前の値を借りない）
    us = _fy({"IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": {"2025-12-31": 40.0},
              "NonoperatingIncomeExpense": {"2025-12-31": -5.0}})
    f = _fields(operating_income=[], revenue=[_e("2025-12-31", 100.0, first_val=90.0)], net_income=[_e("2025-12-31", 20.0)])
    _backfill_operating_income_annual(f, us)
    (e,) = f["operating_income"]["entries"]
    assert e["val"] == 45.0 and e["first_val"] == 45.0

