"""EPS ANALYZER の Q4 の逆算が使う q4_implied.q4_from_facts（DUPLICATE-RULES-ZERO-EPIC-1 段4b）"""
from common.sec_data.q4_implied import q4_from_facts


def _f(start, end, val, form, filed):
    return {"start": start, "end": end, "val": val, "form": form, "filed": filed, "fp": "FY" if form.startswith("10-K") else "Q3"}


# AVAV FY2026 の のれん減損の形: 9か月累計は後の 10-Q/A で訂正、年次（10-K）は訂正後と同じ
AVAV = [
    _f("2025-05-01", "2026-01-31", 151_306_000, "10-Q", "2026-03-11"),
    _f("2025-05-01", "2026-01-31", 240_708_000, "10-Q/A", "2026-06-22"),
    _f("2025-05-01", "2026-04-30", 240_708_000, "10-K", "2026-06-29"),
]


def test_restated_ytd_before_10k_is_used():
    v = q4_from_facts((AVAV, "2026-04-30", 240_708_000),
                      [(AVAV, "2025-05-01", "2026-01-31", 151_306_000)], "GoodwillImpairmentLoss")
    assert v == 0          # 最初に見つかる累計（151,306,000）を引くと 89,402,000 の二重計上になる


def test_old_period_outside_layer3_retention():
    raw = [_f("2009-01-01", "2009-12-31", 100, "10-K", "2010-02-01")]
    qs = [_f(s, e, 20, "10-Q", e) for s, e in
          (("2009-01-01", "2009-03-31"), ("2009-04-01", "2009-06-30"), ("2009-07-01", "2009-09-30"))]
    v = q4_from_facts((raw, "2009-12-31", 100), [(qs, q["start"], q["end"], 20) for q in qs], "net_income")
    assert v == 40


def test_falls_back_to_given_values_without_filings():
    v = q4_from_facts(([], "2025-12-31", 100), [([], "2025-01-01", "2025-09-30", 70)], "net_income")
    assert v == 30
