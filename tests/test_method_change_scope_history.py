"""method_change_scope.load_snapshot: HypeCore の月次は最新の月だけでなく全期間を比べる（DUPLICATE-RULES-ZERO-EPIC-1）。"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import method_change_scope as mcs  # noqa: E402


def _write(root, rows):
    d = os.path.join(root, "hypecore")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "AAA_poc.json"), "w", encoding="utf-8") as f:
        json.dump({"monthly": rows}, f)


def test_past_month_change_is_in_scope(tmp_path):
    before, after = str(tmp_path / "b"), str(tmp_path / "a")
    _write(before, [{"date": "2024-01", "fundamental_score": 1.0}, {"date": "2024-02", "fundamental_score": 2.0}])
    _write(after, [{"date": "2024-01", "fundamental_score": 1.5}, {"date": "2024-02", "fundamental_score": 2.0}])
    scope = mcs.build_scope(mcs.load_snapshot(before), mcs.load_snapshot(after))
    assert [s["ticker"] for s in scope] == ["AAA"]
    assert scope[0]["fields"] == ["hype.2024-01.fundamental_score"]


def test_latest_month_keeps_old_field_name(tmp_path):
    before, after = str(tmp_path / "b"), str(tmp_path / "a")
    _write(before, [{"date": "2024-01", "fundamental_score": 1.0}, {"date": "2024-02", "fundamental_score": 2.0}])
    _write(after, [{"date": "2024-01", "fundamental_score": 1.0}, {"date": "2024-02", "fundamental_score": 3.0}])
    scope = mcs.build_scope(mcs.load_snapshot(before), mcs.load_snapshot(after))
    assert scope[0]["fields"] == ["hype.fundamental_score"]


def test_eps_ttm_windows_are_compared(tmp_path):
    def w(root, rows):
        d = os.path.join(root, "eps", "AAA")
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, "ttm.json"), "w", encoding="utf-8") as f:
            json.dump({"ttm": rows}, f)
    before, after = str(tmp_path / "b"), str(tmp_path / "a")
    w(before, [{"period": "TTM A to B", "net_income": 1.0, "eps": 2.0}, {"period": "TTM C to D", "net_income": 3.0, "eps": 4.0}])
    w(after, [{"period": "TTM A to B", "net_income": 1.0, "eps": 2.0}])   # 窓が消えた
    scope = mcs.build_scope(mcs.load_snapshot(before), mcs.load_snapshot(after))
    assert scope[0]["fields"] == ["eps.ttm.TTM C to D.eps", "eps.ttm.TTM C to D.net_income"]


def test_rotce_history_and_profitability_are_compared(tmp_path):
    def w(root, hist, margins):
        d = os.path.join(root, "rotce")
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, "AAA.json"), "w", encoding="utf-8") as f:
            json.dump({"history": hist}, f)
        d = os.path.join(root, "profitability")
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, "profitability.json"), "w", encoding="utf-8") as f:
            json.dump({"tickers": {"BBB": {"as_of": root, "breakeven": {"margins": margins, "r2": 0.1}}}}, f)
    before, after = str(tmp_path / "b"), str(tmp_path / "a")
    w(before, [{"end": "2021-06-30", "rotce_ttm": 1.0}, {"end": "2021-09-30", "rotce_ttm": 2.0}], [1, 2])
    w(after, [{"end": "2021-09-30", "rotce_ttm": 2.0}], [1, 3])      # 過去の期の窓が消え、BBB の回帰の基準が変わる。as_of は比べない
    scope = {s["ticker"]: s["fields"] for s in mcs.build_scope(mcs.load_snapshot(before), mcs.load_snapshot(after))}
    assert scope == {"AAA": ["rotce.hist.2021-06-30.end", "rotce.hist.2021-06-30.rotce_ttm"], "BBB": ["profit.breakeven.margins"]}
