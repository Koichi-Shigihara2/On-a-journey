"""
tests/test_iv_move.py

[[TANUKI-FCF-BASE-SWING-1]] 理論株価が大きく動いた印と内訳（iv_move.py）の、入り口と持ち越しの規則。
内訳は本番の pipeline を通した形で test_iv_move_pipeline.py が確かめる（CHAT_RULES 事例49）。
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src", "value", "tanuki_valuation"))
import iv_move  # noqa: E402


def _doc(iv, mark=None, applied=None):
    d = {"intrinsic_value_per_share": iv, "method_change_applied": applied}
    if mark is not None:
        d["iv_move"] = mark
    return d


def test_no_previous_output():
    assert iv_move.build(None, _doc(100.0), "d") is None


def test_threshold_both_directions():
    assert iv_move.build(_doc(100.0), _doc(129.0), "d") is None
    assert iv_move.build(_doc(100.0), _doc(130.0), "d")["after"] == 130.0
    assert iv_move.build(_doc(100.0), _doc(70.0), "d")["ratio"] == -0.3
    assert iv_move.build(_doc(-10.0), _doc(5.0), "d")["before"] == -10.0


def test_move_without_inputs_has_no_parts():
    m = iv_move.build(_doc(100.0, applied=["A"]), _doc(200.0, applied=["A", "B"]), "d")
    assert (m["parts"], m["other"], m["method_changed"]) == (None, None, True)


def test_mark_carried_until_value_moves_again():
    first = iv_move.build(_doc(100.0), _doc(200.0), "d1")
    assert iv_move.build(_doc(200.0, mark=first), _doc(200.0), "d2") == first
    assert iv_move.build(_doc(200.0, mark=first), _doc(210.0), "d3") is None
