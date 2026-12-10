"""profitability.ttm_series は共通の ttm_windows を使う（DUPLICATE-RULES-ZERO-EPIC-1 最後の束の続き）。"""
from common.profitability import QuarterPoints, ttm_series


def test_contiguous_four_quarters_are_summed():
    q = QuarterPoints({"2025-03-31": 1, "2025-06-30": 2, "2025-09-30": 3, "2025-12-31": 4},
                      {"2025-03-31": "2025-01-01", "2025-06-30": "2025-04-01", "2025-09-30": "2025-07-01", "2025-12-31": "2025-10-01"})
    assert ttm_series(q) == {"2025-12-31": 10}


def test_missing_quarter_gives_no_window():
    q = QuarterPoints({"2025-03-31": 1, "2025-06-30": 2, "2025-12-31": 4, "2026-03-31": 5})
    assert ttm_series(q) == {}


def test_plain_dict_still_works_with_assumed_start():
    assert ttm_series({"2025-03-31": 1, "2025-06-30": 2, "2025-09-30": 3, "2025-12-31": 4}) == {"2025-12-31": 10}
