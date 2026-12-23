"""段7f: 四半期の営業利益の pretax 法（年次と同じ規則）・純利益との比べを売上−売上原価−OperatingExpensesで確かめる・Q4の逆算。"""
from common.sec_data.layer3_builder import (
    _backfill_operating_income_annual,
    _backfill_operating_income_fourth_quarter,
    _backfill_operating_income_quarterly_pretax,
    _oi_find_quarter_value,
)

PRETAX = "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"


def _q(end, start, val, fp="Q1", **kw):
    d = {"end": end, "start": start, "fp": fp, "fy": int(end[:4]), "form": "10-Q", "filed": "2026-05-01", "period_days": 90,
         "is_ytd": False, "is_annual": False, "val": val, "accn": f"A{end}", "first_val": val, "first_filed": "2026-05-01"}
    d.update(kw)
    return d


def _fields(**f):
    return {k: {"entries": v} for k, v in f.items()}


def _usgaap(tag_rows):
    """{tag: [(start, end, val)]} → us-gaap の形（10-Q）"""
    return {t: {"units": {"USD": [{"form": "10-Q", "start": s, "end": e, "val": v, "filed": "2026-05-01"} for s, e, v in rows]}}
            for t, rows in tag_rows.items()}


def test_quarterly_pretax_method_fills_missing_quarter_like_annual():
    f = _fields(operating_income=[], revenue=[_q("2026-03-31", "2026-01-01", 10.0)], net_income=[_q("2026-03-31", "2026-01-01", -90.0)])
    us = _usgaap({PRETAX: [("2026-01-01", "2026-03-31", -100.0)], "NonoperatingIncomeExpense": [("2026-01-01", "2026-03-31", -20.0)]})
    _backfill_operating_income_quarterly_pretax(f, us)
    (e,) = f["operating_income"]["entries"]
    assert e["val"] == -80.0 and e["backfill_source"] == "reconstructed_pretax" and e["backfilled"] and not e["is_annual"] and e["first_val"] == -80.0


def test_quarterly_standard_value_is_never_overwritten():
    f = _fields(operating_income=[_q("2026-03-31", "2026-01-01", -75.0)], revenue=[_q("2026-03-31", "2026-01-01", 10.0)])
    us = _usgaap({PRETAX: [("2026-01-01", "2026-03-31", -100.0)], "NonoperatingIncomeExpense": [("2026-01-01", "2026-03-31", -20.0)]})
    _backfill_operating_income_quarterly_pretax(f, us)
    assert [e["val"] for e in f["operating_income"]["entries"]] == [-75.0]


def test_quarterly_uses_ytd_difference_when_no_three_month_filing():
    # Q2 の 10-Q は6か月の累計だけ（3か月の行が無い）→ 6か月 − 3か月（Q1）
    us = _usgaap({PRETAX: [("2026-01-01", "2026-03-31", -100.0), ("2026-01-01", "2026-06-30", -250.0)]})
    assert _oi_find_quarter_value(us, (PRETAX,), "2026-04-01", "2026-06-30") == -150.0
    assert _oi_find_quarter_value(us, (PRETAX,), "2026-01-01", "2026-03-31") == -100.0
    assert _oi_find_quarter_value(us, (PRETAX,), "2026-07-01", "2026-09-30") is None


def test_quarterly_net_income_guard_rejects_unless_opex_route_confirms():
    # 営業利益（−80）が純利益（−60）を下回る＝分類ミスの印 → 採らない。OperatingExpenses が無い（確かめられない）銘柄
    base = dict(operating_income=[], revenue=[_q("2026-03-31", "2026-01-01", 10.0)], net_income=[_q("2026-03-31", "2026-01-01", -60.0)])
    rows = {PRETAX: [("2026-01-01", "2026-03-31", -100.0)], "NonoperatingIncomeExpense": [("2026-01-01", "2026-03-31", -20.0)]}
    f = _fields(**base)
    _backfill_operating_income_quarterly_pretax(f, _usgaap(rows))
    assert f["operating_income"]["entries"] == []
    # 売上 10 − OperatingExpenses 90 = −80 と一致すれば通す（純利益が非支配持分の按分後で営業利益を上回る ASTS 型）
    g = _fields(**base)
    _backfill_operating_income_quarterly_pretax(g, _usgaap({**rows, "OperatingExpenses": [("2026-01-01", "2026-03-31", 90.0)]}))
    assert [e["val"] for e in g["operating_income"]["entries"]] == [-80.0]
    # 一致しなければ通さない
    h = _fields(**base)
    _backfill_operating_income_quarterly_pretax(h, _usgaap({**rows, "OperatingExpenses": [("2026-01-01", "2026-03-31", 40.0)]}))
    assert h["operating_income"]["entries"] == []


def test_annual_guard_also_passes_with_opex_route():
    e = {"end": "2025-12-31", "start": "2025-01-01", "fp": "FY", "fy": 2025, "form": "10-K", "filed": "2026-02-10", "period_days": 365,
         "is_ytd": False, "is_annual": True, "accn": "A", "first_val": 0, "first_filed": "2026-02-10"}
    fy = lambda rows: {t: {"units": {"USD": [{"fp": "FY", "form": "10-K", "end": "2025-12-31", "val": v, "filed": "2026-02-01"}]}} for t, v in rows.items()}
    f = _fields(operating_income=[], revenue=[{**e, "val": 10.0}], net_income=[{**e, "val": -60.0}])
    _backfill_operating_income_annual(f, fy({PRETAX: -100.0, "NonoperatingIncomeExpense": -20.0, "OperatingExpenses": 90.0}))
    assert [x["val"] for x in f["operating_income"]["entries"]] == [-80.0]
    g = _fields(operating_income=[], revenue=[{**e, "val": 10.0}], net_income=[{**e, "val": -60.0}])
    _backfill_operating_income_annual(g, fy({PRETAX: -100.0, "NonoperatingIncomeExpense": -20.0}))
    assert g["operating_income"]["entries"] == []


def test_q4_implied_added_only_for_backfilled_years():
    ann = {"end": "2025-12-31", "start": "2025-01-01", "fp": "FY", "fy": 2025, "form": "10-K", "filed": "2026-02-10", "period_days": 365,
           "is_ytd": False, "is_annual": True, "val": -400.0, "accn": "A", "first_val": -400.0, "first_filed": "2026-02-10", "backfilled": True,
           "backfill_source": "reconstructed_pretax"}
    qs = [_q("2025-03-31", "2025-01-01", -90.0, "Q1", backfilled=True), _q("2025-06-30", "2025-04-01", -100.0, "Q2", backfilled=True),
          _q("2025-09-30", "2025-07-01", -110.0, "Q3", backfilled=True)]
    f = _fields(operating_income=[ann] + qs)
    _backfill_operating_income_fourth_quarter(f)
    q4 = [e for e in f["operating_income"]["entries"] if e["end"] == "2025-12-31" and not e["is_annual"]]
    assert len(q4) == 1 and q4[0]["val"] == -100.0
    # 逆算で作った値が無い銘柄（標準タグだけ）には何もしない
    g = _fields(operating_income=[{**ann, "backfilled": False}] + [{**q, "backfilled": False} for q in qs])
    _backfill_operating_income_fourth_quarter(g)
    assert not [e for e in g["operating_income"]["entries"] if e["end"] == "2025-12-31" and not e["is_annual"]]


def test_year_is_all_or_nothing_when_a_quarter_stays_missing():
    # 年次の期間の中で Q1 が採れない（純利益との比べで外れ、確かめもできない）年は、採れた Q2 も入れない（飛び飛びの値はTTMを作れない）
    ann = {"end": "2025-12-31", "start": "2025-01-01", "fp": "FY", "fy": 2025, "form": "10-K", "filed": "2026-02-10", "period_days": 365,
           "is_ytd": False, "is_annual": True, "val": 1.0, "accn": "A", "first_val": 1.0, "first_filed": "2026-02-10"}
    f = _fields(operating_income=[], revenue=[ann, _q("2025-03-31", "2025-01-01", 10.0), _q("2025-06-30", "2025-04-01", 10.0, "Q2")],
                net_income=[_q("2025-03-31", "2025-01-01", -60.0), _q("2025-06-30", "2025-04-01", -500.0, "Q2")])
    us = _usgaap({PRETAX: [("2025-01-01", "2025-03-31", -100.0), ("2025-04-01", "2025-06-30", -100.0)],
                  "NonoperatingIncomeExpense": [("2025-01-01", "2025-03-31", -20.0), ("2025-04-01", "2025-06-30", -20.0)]})
    _backfill_operating_income_quarterly_pretax(f, us)
    assert f["operating_income"]["entries"] == []
    # 年次の期間が無い（最新の年）は飛び飛びでも採る
    g = _fields(operating_income=[], revenue=[_q("2025-03-31", "2025-01-01", 10.0), _q("2025-06-30", "2025-04-01", 10.0, "Q2")],
                net_income=[_q("2025-03-31", "2025-01-01", -60.0), _q("2025-06-30", "2025-04-01", -500.0, "Q2")])
    _backfill_operating_income_quarterly_pretax(g, us)
    assert [e["end"] for e in g["operating_income"]["entries"]] == ["2025-06-30"]
