"""
tests/test_phase2_cap.py

[[PHASE2-CAP-NOT-APPLIED-1]]: Phase2 の成長率の上限は、公開の理論株価を含むすべての経路で同じ値になる。
以前は core_calculator の最初の DCF（v0・内訳）にだけ掛かり、理論株価・感応度・逆算・シナリオは設定の値のままだった。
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
from test_policy_a_floor_end_to_end import _financials  # noqa: E402

SAME = ("intrinsic_value_per_share", "intrinsic_value_beta", "intrinsic_value_rf", "upside_percent", "v0",
        "dcf_components", "sensitivity", "reverse_growth", "scenario_valuations", "future_values")


def _value(monkeypatch, configured):
    """三段の銘柄 CAPT（Technology、上限15%）を、Phase2 の設定値 configured で計算する"""
    maturity_config.reload_config()
    cfg = copy.deepcopy(maturity_config._MATURITY_CONFIG)
    cfg["CAPT"] = {"type": "three_stage", "phase1": {"years": 4, "growth": None},
                   "phase2": {"years": 4, "growth": configured}, "terminal_growth": 0.03}
    cfg["_sector_caps"]["Technology"] = 0.15
    monkeypatch.setattr(maturity_config, "_MATURITY_CONFIG", cfg)
    f = _financials(400e6, 500e6, [300e6, 350e6, 400e6, 450e6, 500e6])
    f["eps_data"] = {"ticker": "CAPT"}
    v = core_calculator.KoichiValuationCalculator().calculate_pt(f)
    assert "error" not in v, v.get("error")
    return json.loads(json.dumps(v, default=str))


def test_cap_applies_to_every_published_value(monkeypatch):
    capped, plain = _value(monkeypatch, 0.20), _value(monkeypatch, 0.15)
    assert capped["maturity_profile"]["phase2"] == {"years": 4, "growth": 0.15, "growth_configured": 0.20}
    assert "growth_configured" not in plain["maturity_profile"]["phase2"]
    for k in SAME:
        assert capped[k] == plain[k], k

    iv = capped["intrinsic_value_per_share"]
    matrix = capped["sensitivity"]["matrix"]
    assert abs(matrix[1][1] - iv) <= 0.01                     # 感応度の中央
    assert capped["reverse_growth"]["status"] == "ok"

    # 内訳（年ごとの FCF）を10%で割り引き直すと、公開の理論株価になる
    dc, c = capped["dcf_components"], capped["components"]
    detail = dc["phase1_detail"] + dc["phase2_detail"]
    assert {round(x["growth_rate"], 6) for x in dc["phase2_detail"]} == {0.15}
    pv = sum(x["fcf"] / 1.1 ** t for t, x in enumerate(detail, 1))
    tv = dc["terminal_fcf"] / (0.1 - c["terminal_growth_used"]) / 1.1 ** len(detail)
    rebuilt = (pv + tv + c["rpo_pv"] + c["growth_option_pv"]) / c["diluted_shares"] + capped["bs_adjustment"]["net_cash_per_share"]
    assert abs(rebuilt - iv) <= max(0.01, abs(iv) * 1e-4)


def test_cap_is_chosen_by_sector(monkeypatch):
    maturity_config.reload_config()
    assert maturity_config.phase2_cap("CAPT", None) is None
    assert maturity_config.phase2_cap("CAPT", "Technology") == maturity_config._MATURITY_CONFIG["_sector_caps"]["Technology"]
