"""Layer3 の年次の粗利の逆算（layer3_builder._backfill_gross_profit の年次、PARSER-LAYER3-SINGLE-SOURCE-1 段6）"""
from common.sec_data.layer3_builder import _backfill_gross_profit


def _e(end, val, accn="a1", annual=True):
    return {"end": end, "val": val, "accn": accn, "is_annual": annual, "is_ytd": False, "form": "10-K", "filed": "2026-02-01", "fp": "FY", "fy": 2025,
            "start": "2025-01-01", "period_days": 365}


def _run(rev, cogs, gp=()):
    f = {"revenue": {"entries": list(rev)}, "cost_of_revenue": {"entries": list(cogs)}, "gross_profit": {"entries": list(gp)}}
    _backfill_gross_profit(f)
    return f["gross_profit"]["entries"]


def test_annual_gross_profit_is_revenue_minus_cost_of_revenue_from_the_same_filing():
    es = _run([_e("2025-12-31", 1000.0)], [_e("2025-12-31", 600.0)])
    assert len(es) == 1 and es[0]["val"] == 400.0 and es[0]["is_annual"] and es[0]["backfilled"]


def test_annual_gross_profit_is_not_made_from_different_filings_or_implausible_inputs():
    assert _run([_e("2025-12-31", 1000.0, "a1")], [_e("2025-12-31", 600.0, "a2")]) == []     # 申告が違う
    assert _run([_e("2025-12-31", 0.0)], [_e("2025-12-31", 600.0)]) == []                   # 売上が0（ETN の型）
    assert _run([_e("2025-12-31", 500.0)], [_e("2025-12-31", 600.0)]) == []                 # 原価が売上を超える
    assert _run([_e("2025-12-31", 1000.0)], [_e("2025-12-31", -5.0)]) == []                 # 原価が負


def test_existing_annual_gross_profit_is_not_overwritten():
    es = _run([_e("2025-12-31", 1000.0)], [_e("2025-12-31", 600.0)], [_e("2025-12-31", 123.0)])
    assert [e["val"] for e in es] == [123.0]
