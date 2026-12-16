import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "value", "tanuki_valuation"))
import fcf_swing  # noqa: E402


def _doc(base, s=0.0, method="avg_5yr", growth=0.1, mark=None):
    d = {"components": {"fcf_base_used": base}, "fcf_base": {"base_fcf": base, "method": method}, "phase1_growth_original": growth,
         "growth_sanity": {"growth_blend_s": s, "rev_cagr_3yr": 0.05, "rev_cagr_5yr": None}}
    if mark is not None:
        d["fcf_swing"] = mark
    return d


def test_no_previous_output():
    assert fcf_swing.build(None, _doc(100.0), "d") is None


def test_base_swing_threshold_both_directions():
    assert fcf_swing.build(_doc(100.0), _doc(129.0), "d") is None
    assert fcf_swing.build(_doc(100.0), _doc(130.0), "d")["base"]["after"] == 130.0
    assert fcf_swing.build(_doc(100.0), _doc(70.0), "d")["base"]["before"] == 100.0
    assert "base" in fcf_swing.build(_doc(-100.0), _doc(50.0), "d")


def test_stage_change():
    m = fcf_swing.build(_doc(100.0), _doc(100.0, s=1.0, growth=0.8), "d")["cagr_max"]
    assert (m["stage_before"], m["stage_after"], m["after"]) == ("median", "decay", 0.8)


def test_mark_carried_until_value_moves_again():
    first = fcf_swing.build(_doc(100.0), _doc(200.0), "d1")
    assert fcf_swing.build(_doc(200.0, mark=first), _doc(200.0), "d2") == first
    assert fcf_swing.build(_doc(200.0, mark=first), _doc(210.0), "d3") is None


def test_cagr_max_move_without_stage_change():
    # DELL の 12-15 の想定（s は前後とも 0）。基準 5.16B→7.99B・CAGR_max 15%→50%
    m = fcf_swing.build(_doc(5.1642e9, growth=0.15), _doc(7.99e9, growth=0.50), "d")
    assert m["base"]["after"] == 7.99e9
    assert (m["cagr_max"]["before"], m["cagr_max"]["after"], m["cagr_max"]["stage_after"]) == (0.15, 0.50, "median")
    assert "cagr_max" in fcf_swing.build(_doc(100.0, growth=0.15), _doc(100.0, growth=0.35), "d")
    assert fcf_swing.build(_doc(100.0, growth=0.15), _doc(100.0, growth=0.34), "d") is None


def test_reads_the_base_the_valuation_used():
    # ORCL 2026-12-16 の形: fcf_base.base_fcf は変わらず、外れ値の除外の後の基準が下がった
    prev, cur = _doc(5.39e9), _doc(5.39e9)
    prev["components"]["fcf_base_used"], cur["components"]["fcf_base_used"] = 6.19e9, 4.0e9
    m = fcf_swing.build(prev, cur, "d")["base"]
    assert (m["before"], m["after"]) == (6.19e9, 4.0e9)
