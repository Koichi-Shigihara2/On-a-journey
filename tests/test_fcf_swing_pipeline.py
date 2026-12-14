"""
tests/test_fcf_swing_pipeline.py

[[TANUKI-FCF-BASE-SWING-1]] の印の通し: 同じ入力で2回保存したら印は付かない。
pipeline が fcf_swing.build に渡す「今回の値」に phase1_growth_original が無いと、
今の伸びが CAGR_max から落ちて、毎回偽の「CAGR_max が下がった」印が付く（2026-12-14 の公開で9銘柄）。
"""

import json
import os
import sys

_TV_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation"))
for p in (_TV_DIR, os.path.dirname(__file__)):
    if p not in sys.path:
        sys.path.insert(0, p)

import core_calculator  # noqa: E402
from _tanuki_pipeline_stub import load_growth_sanity_with_stub_xlrd  # noqa: E402
from test_pipeline_logic import _make_pipe, _write_stonks_json, pipeline  # noqa: E402
from test_policy_a_floor_end_to_end import _financials  # noqa: E402


def test_second_run_with_same_inputs_has_no_swing_mark(monkeypatch, tmp_path):
    # 3年・5年CAGR（10%）より、元の成長率（下の calculate_pt の値）が20ポイント以上大きい状態を作る
    monkeypatch.setattr(pipeline, "check_growth_sanity",
                        lambda *a, **k: {"rev_cagr_3yr": 0.10, "rev_cagr_5yr": 0.10, "growth_blend_s": 0.0})
    # pipeline は growth_sanity を差し替えて読み込んでいるので、印の計算は本物を使う
    monkeypatch.setattr(pipeline._fcf_swing, "cagr_trigger_max", load_growth_sanity_with_stub_xlrd().cagr_trigger_max)
    monkeypatch.setattr(pipeline, "calc_fundamental_growth", lambda *a, **k: {})
    calc = core_calculator.KoichiValuationCalculator()
    financials = _financials(400e6, 500e6, [300e6, 350e6, 400e6, 450e6, 500e6])
    v = calc.calculate_pt(financials)
    assert "error" not in v, v.get("error")
    v.setdefault("growth", {})["rate"] = 0.45
    pipe = _make_pipe(tmp_path)
    pipe.output_dir = str(tmp_path / "out")
    _write_stonks_json(tmp_path, {})
    latest = os.path.join(pipe.output_dir, "SWINGT", "latest.json")
    docs = []
    for _ in range(2):
        pipe._save_result("SWINGT", json.loads(json.dumps(v, default=str)), financials)
        with open(latest, encoding="utf-8") as f:
            docs.append(json.load(f))
    assert docs[1]["phase1_growth_original"] - 0.10 >= 0.20   # 前提: 元の成長率が CAGR_max を決めている
    assert docs[1]["fcf_swing"] is None
