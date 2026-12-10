"""ttm_by_end: 期末ごとのTTM。欠けた四半期をまたぐ窓は欠け（DUPLICATE-RULES-ZERO-EPIC-1 規則4）。"""
from common.sec_data.ttm_calculator import ttm_by_end


def _q(start, end, val):
    return {"start": start, "end": end, "val": val}


QS = [
    _q("2023-01-01", "2023-03-31", 1), _q("2023-04-01", "2023-06-30", 2),
    _q("2023-07-01", "2023-09-30", 3), _q("2023-10-01", "2023-12-31", 4),
    _q("2024-01-01", "2024-03-31", 5),
]


def test_contiguous_windows_are_summed():
    assert ttm_by_end(QS) == {"2023-12-31": 10, "2024-03-31": 14}


def test_window_across_missing_quarter_is_absent():
    qs = [q for q in QS if q["end"] != "2023-09-30"]
    assert ttm_by_end(qs) == {}


def test_fewer_than_four_quarters():
    assert ttm_by_end(QS[:3]) == {}


def test_prior_year_is_found_by_end_date_not_position():
    from common.sec_data.ttm_calculator import ttm_prior_year
    ttm = {"2023-12-31": 10, "2024-03-31": 14, "2024-12-31": 30}
    assert ttm_prior_year(ttm) == {"2024-12-31": 10}
