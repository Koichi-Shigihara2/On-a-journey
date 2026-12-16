"""
tests/test_iv_move_pipeline.py

[[TANUKI-FCF-BASE-SWING-1]] の印と内訳を、本番の経路（calculate_pt → pipeline._save_result が前回の latest.json と比べる）で
確かめる。内訳の合計が理論株価の差と一致すること（CHAT_RULES 事例49）。
"""

import copy
import json
import os
import sys

_TV_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation"))
for p in (_TV_DIR, os.path.dirname(__file__)):
    if p not in sys.path:
        sys.path.insert(0, p)

import core_calculator  # noqa: E402
import maturity_config  # noqa: E402
from test_pipeline_logic import _make_pipe, _write_stonks_json, pipeline  # noqa: E402
from test_policy_a_floor_end_to_end import _financials, _rd  # noqa: E402


def _save_twice(monkeypatch, tmp_path, ticker, setups):
    """setups の2つの状態で、同じ銘柄を順に計算して保存し、書いた latest.json を返す"""
    monkeypatch.setattr(pipeline, "check_growth_sanity",
                        lambda *a, **k: {"rev_cagr_3yr": 0.10, "rev_cagr_5yr": 0.10, "growth_blend_s": 0.0})
    monkeypatch.setattr(pipeline, "calc_fundamental_growth", lambda *a, **k: {})
    pipe = _make_pipe(tmp_path)
    pipe.output_dir = str(tmp_path / "out")
    _write_stonks_json(tmp_path, {})
    latest = os.path.join(pipe.output_dir, ticker, "latest.json")
    docs = []
    for setup in setups:
        financials = _financials(400e6, 500e6, [300e6, 350e6, 400e6, 450e6, 500e6])
        financials["eps_data"] = {"ticker": ticker}
        calc = core_calculator.KoichiValuationCalculator()
        setup(calc, financials)
        v = calc.calculate_pt(financials)
        assert "error" not in v, v.get("error")
        pipe._save_result(ticker, json.loads(json.dumps(v, default=str)), financials)
        with open(latest, encoding="utf-8") as f:
            docs.append(json.load(f))
    return docs


def _check_sum(docs):
    """全部の段の合計が理論株価の差と一致し、印の上位3段＋その他も一致する"""
    prev, cur = docs
    diff = cur["intrinsic_value_per_share"] - prev["intrinsic_value_per_share"]
    a, b = pipeline._iv_move._state(prev), pipeline._iv_move._state(cur)
    assert a is not None and b is not None
    parts = pipeline._iv_move._breakdown(a, b)
    assert abs(sum(p["value"] for p in parts) - diff) <= 0.01
    move = cur["iv_move"]
    assert (move["before"], move["after"]) == (prev["intrinsic_value_per_share"], cur["intrinsic_value_per_share"])
    assert abs(sum(p["value"] for p in move["parts"]) + move["other"] - diff) <= 1e-9
    assert len(move["parts"]) <= 3
    return {p["key"]: p["value"] for p in move["parts"]}


def test_same_inputs_have_no_mark(monkeypatch, tmp_path):
    nothing = lambda calc, f: None
    docs = _save_twice(monkeypatch, tmp_path, "MOVET", [nothing, nothing])
    assert docs[1]["iv_move"] is None


def test_base_change_is_the_main_part(monkeypatch, tmp_path):
    def rd(amount):
        def setup(calc, f):
            monkeypatch.setattr(core_calculator, "capitalize_rd", lambda ticker, sec_data_dir: _rd(amount))
            calc.sec_data_dir = str(tmp_path)
        return setup

    docs = _save_twice(monkeypatch, tmp_path, "MOVET", [rd(300e6), rd(0.0)])
    parts = _check_sum(docs)
    assert max(parts, key=lambda k: abs(parts[k])) == "base"
    assert docs[1]["iv_move"]["parts"][0]["detail"] == "0.60B→0.30B"


def test_phase2_cap_is_shown_as_its_own_part(monkeypatch, tmp_path):
    def cap(value):
        def setup(calc, f):
            maturity_config.reload_config()
            cfg = copy.deepcopy(maturity_config._MATURITY_CONFIG)
            cfg["CAPT"] = {"type": "three_stage", "phase1": {"years": 4, "growth": None},
                           "phase2": {"years": 4, "growth": 0.5}, "terminal_growth": 0.03}
            cfg["_sector_caps"]["Technology"] = value
            monkeypatch.setattr(maturity_config, "_MATURITY_CONFIG", cfg)
        return setup

    docs = _save_twice(monkeypatch, tmp_path, "CAPT", [cap(None), cap(0.1)])
    assert docs[1]["maturity_profile"]["phase2"]["growth_configured"] == 0.5
    parts = _check_sum(docs)
    assert list(parts) == ["phase2_cap"] and parts["phase2_cap"] < 0
