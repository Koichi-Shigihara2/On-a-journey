"""upside（理論株価の乖離率）のしきい値の1か所（pipeline.py の UPSIDE_BANDS・UPSIDE_GATES）の境目と使われ方
（[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則7、2026-11-30）。境目の向き（30・10・0・−20）を固定する。"""
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from _tanuki_pipeline_stub import load_stubbed_pipeline  # noqa: E402

pl = load_stubbed_pipeline()


def test_band_boundaries():
    key = lambda u: pl.upside_band(u)["key"]
    assert pl.upside_band(None) is None
    assert key(30.0001) == "strong" and key(30) == "good"       # 30は含まない
    assert key(10) == "good" and key(9.9999) == "slight"        # 10は含む
    assert key(0) == "slight" and key(-0.0001) == "fair"        # 0は含む（positive）
    assert key(-20) == "fair" and key(-20.0001) == "rich"       # -20は含む（割高は < -20）


def test_positive_and_rich_helpers():
    assert pl.upside_is_positive(0) and pl.upside_is_positive(5) and not pl.upside_is_positive(-0.1)
    assert not pl.upside_is_positive(None)
    assert pl.upside_is_rich(-20.5) and not pl.upside_is_rich(-20) and not pl.upside_is_rich(None)


def test_timing_points_come_from_the_table():
    calc = pl.TanukiValuationPipeline._calc_timing
    pts = {k: p for k, _lo, _inc, p, _l, _c in pl.UPSIDE_BANDS}
    assert pts == {"strong": 40, "good": 25, "slight": 10, "fair": 0, "rich": 0}
    if calc:
        assert calc(31, 80, None) == 40 and calc(10, 80, None) == 25 and calc(0, 80, None) == 10 and calc(-5, 80, None) == 0


def test_gates_table():
    assert pl.UPSIDE_GATES == {"buy_min": 20, "trim_premium": -30, "reverse_dcf_premium": -50, "iv_min": 0}
