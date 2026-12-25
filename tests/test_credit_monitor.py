"""金利画面の区画「金利とクレジット」（src/market/rates/credit_monitor.py）の計算: 週次へのまとめ・段の条件・4週の待ち・格付け間の差・落ち着き始め"""
import os
import sys
from datetime import date, datetime, timedelta, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
from src.market.rates import credit_monitor as cm  # noqa: E402


def _daily(values, start="2020-01-03"):
    """金曜日ごとに1つの観測（週次の値をそのまま並べる）"""
    d0 = date.fromisoformat(start)
    return [{"as_of": (d0 + timedelta(weeks=i)).isoformat(), "value": v} for i, v in enumerate(values)]


def _series(hy, **over):
    s = {k: [] for k in cm.SERIES}
    s[cm.HY] = _daily(hy)
    s.update(over)
    return s


NOW = datetime(2026, 12, 25, tzinfo=timezone.utc)


def test_weekly_keeps_last_value_of_week_and_skips_none():
    recs = [{"as_of": "2026-12-14", "value": 3.0}, {"as_of": "2026-12-16", "value": None},
            {"as_of": "2026-12-18", "value": 3.2}, {"as_of": "2026-12-21", "value": 3.4}]
    assert cm.weekly(recs, start="2026-01-01") == [("2026-12-18", 3.2), ("2026-12-25", 3.4)]


def test_flat_spread_is_normal():
    out = cm.build(_series([3.0] * 80), None, NOW)
    assert out["stage"]["key"] == "normal"
    assert out["hits"] == []


def test_four_week_jump_is_caution():
    v = [3.0] * 76 + [3.2, 3.3, 3.4, 3.6]
    st, hits = cm.raw_stage(v, len(v) - 1)
    assert st == "caution"
    assert any("4週" in h["rule"] for h in hits)


def test_thirteen_week_widening_is_alert():
    v = [3.0] * 67 + [3.0 + 0.1 * i for i in range(1, 14)]   # 13週で +1.3
    assert cm.raw_stage(v, len(v) - 1)[0] == "alert"


def test_level_above_six_is_alert_and_above_eight_is_crisis():
    assert cm.raw_stage([6.5] * 70, 69)[0] == "alert"
    assert cm.raw_stage([8.5] * 70, 69)[0] == "crisis"


def test_ratio_to_52_week_low_alone_is_not_alert():
    """低い水準での小さな上昇（2.6→3.3 は 1.27 倍・+0.7）は注意どまり（52週の最低の1.25倍は警戒から外した）"""
    v = [2.6] * 60 + [2.6 + 0.7 * i / 20 for i in range(1, 21)]
    assert cm.raw_stage(v, len(v) - 1)[0] == "caution"


def test_stage_is_held_for_four_weeks_after_conditions_end():
    v = [3.0] * 67 + [3.0 + 0.1 * i for i in range(1, 14)] + [4.3] * 20
    raw, shown = cm.stage_series(v)
    first_off = next(i for i in range(80, len(v)) if raw[i] != "alert")
    assert all(shown[j] == "alert" for j in range(first_off, first_off + cm.HOLD_WEEKS - 1))
    assert shown[first_off + cm.HOLD_WEEKS - 1] != "alert"


def test_easing_after_peak_above_five_and_a_half():
    v = [3.0] * 60 + [7.0] * 5 + [5.0] * 5
    out = cm.build(_series(v), None, NOW)
    assert out["easing"] is True


def test_low_quality_led_when_ccc_widens_three_times_bb():
    n = 80
    ccc = [9.0] * (n - 13) + [9.0 + 0.25 * i for i in range(1, 14)]   # +3.25
    bb = [2.0] * (n - 13) + [2.0 + 0.05 * i for i in range(1, 14)]    # +0.65
    s = _series([3.0] * n, BAMLH0A3HYC=_daily(ccc), BAMLH0A1HYBB=_daily(bb))
    out = cm.build(s, None, NOW)
    assert out["gap"]["low_quality_led"] is True
    assert out["gap"]["value"] == pytest.approx(ccc[-1] - bb[-1])
    assert out["low_quality_led"] is True


def test_missing_rating_series_leave_empty_rows():
    out = cm.build(_series([3.0] * 80), None, NOW)
    assert [r["value"] for r in out["ratings"]] == [None] * len(cm.RATINGS)
    assert out["gap"]["value"] is None


def test_too_short_history_stops():
    with pytest.raises(SystemExit):
        cm.build(_series([3.0] * 30), None, NOW)
