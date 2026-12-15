"""市場が織り込んだ成長率の逆算（[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]] 6-2、common/reverse_growth.py）。表示だけ"""
import dataclasses
import os
import sys

from common import reverse_growth as rg

_TV_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation"))
if _TV_DIR not in sys.path:
    sys.path.insert(0, _TV_DIR)


def test_solve_finds_growth_matching_price():
    iv = lambda g: 100.0 * (1.0 + g) ** 5            # 成長率について単調増加
    r = rg.solve(iv, 161.051)                        # 100×1.1^5
    assert r["status"] == rg.OK and abs(r["reverse_g"] - 0.10) < 1e-6


def test_solve_unsolved_reasons():
    iv = lambda g: 100.0 * (1.0 + g)
    assert rg.solve(iv, None)["status"] == rg.UNSOLVED
    assert "低い" in rg.solve(iv, 1.0)["reason"]      # 成長率 −30% の理論株価 70 より低い
    assert "高い" in rg.solve(iv, 1000.0)["reason"]
    assert "効かない" in rg.solve(lambda g: 50.0, 50.0)["reason"]
    assert rg.solve(lambda g: None, 50.0)["status"] == rg.UNSOLVED


def test_context_gaps_and_blank_with_reason():
    c = rg.context(65.4, 0.50, 0.714, {"status": rg.OK, "reverse_g": 0.0517, "reason": None})
    assert c["gap_tanuki_pt"] == 44.8 and c["gap_analyst_pt"] == 66.2
    assert "逆算した成長率 5.2%" in rg.report_line(c) and "+65%" in rg.report_line(c)
    blank = rg.context(None, 0.1, None, {"status": rg.UNSOLVED, "reverse_g": None, "reason": "株価が取れていない"})
    assert blank["gap_tanuki_pt"] is None
    line = rg.report_line(blank)
    assert "空欄（株価が取れていない）" in line and "β込みWACCの上昇余地は空欄" in line


def test_reverse_growth_in_calculate_pt_matches_full_recompute(monkeypatch):
    """calculate_pt の reverse_growth（感度分析の式）が、成長率だけ替えてメインの計算を回し直した値（tools/sim の hook）と同じ"""
    import core_calculator as cc
    from test_core_calculator_v0_note import _minimal_financials  # type: ignore[import]
    fin = _minimal_financials()
    base = cc.KoichiValuationCalculator().calculate_pt(fin)
    r = base["reverse_growth"]
    price = fin["current_price"]
    assert r["status"] == rg.OK, r
    orig = cc.determine_growth_rate
    monkeypatch.setattr(cc, "determine_growth_rate",
                        lambda *a, **k: dataclasses.replace(orig(*a, **k), rate=r["reverse_g"]))
    again = cc.KoichiValuationCalculator().calculate_pt(_minimal_financials())
    assert abs(again["intrinsic_value_per_share"] / price - 1.0) < 1e-3


# ── EXPECTATIONS-INVESTING-EPIC-1 ①（2026-12-15）: (b) FCF の水準の倍率・(c) 年数 ────────────────
def test_consensus_growth_clamps_and_blank():
    est = lambda v: {"revenue_growth": {"+1y": v}}
    assert rg.consensus_growth("X", est(0.30)) == {"raw": 0.30, "used": 0.30, "clamped": False, "reason": None}
    assert rg.consensus_growth("X", est(1.032))["used"] == rg.CONSENSUS_G_MAX and rg.consensus_growth("X", est(1.032))["clamped"]
    assert rg.consensus_growth("X", est(-0.5))["used"] == rg.CONSENSUS_G_MIN
    no = rg.consensus_growth("X", {})
    assert no["used"] is None and "取れない" in no["reason"]


def test_solve_fcf_multiple_and_reasons():
    iv = lambda m: 10.0 + 40.0 * m                      # 基準のFCFの倍率について単調増加（10 は正味現金など）
    r = rg.solve_fcf_multiple(iv, 90.0, 1.0)
    assert r["status"] == rg.OK and abs(r["value"] - 2.0) < 1e-6
    assert "ゼロでも" in rg.solve_fcf_multiple(iv, 5.0, 1.0)["reason"]
    assert "届かない" in rg.solve_fcf_multiple(iv, 1e9, 1.0)["reason"]
    assert "0以下" in rg.solve_fcf_multiple(iv, 90.0, -1.0)["reason"]
    assert rg.solve_fcf_multiple(iv, None, 1.0)["status"] == rg.UNSOLVED


def test_solve_years_smallest_n_zero_and_unreachable():
    iv = lambda n: 100.0 * 1.1 ** n
    assert rg.solve_years(iv, 161.0)["value"] == 5       # 1.1^5=1.6105 以上になる最小の年数
    assert rg.solve_years(iv, 50.0)["value"] == 0        # 成長なしでも足りる
    r = rg.solve_years(iv, 1e9)
    assert r["status"] == rg.UNSOLVED and r["value"] is None and "40年" in r["reason"]


def test_solve_expectations_without_consensus_is_unsolved_with_reason():
    out = rg.solve_expectations(lambda g, n, m: 1.0, 50.0, 10, 1.0, {"used": None, "raw": None, "reason": "コンセンサスの売上成長が取れない"})
    for k in ("fcf_multiple", "years_needed"):
        assert out[k]["status"] == rg.UNSOLVED and "取れない" in out[k]["reason"]


def test_context_and_report_line_carry_b_c():
    rev = {"status": rg.OK, "reverse_g": 0.1, "reason": None, "consensus_growth": 0.2, "consensus_growth_raw": 0.2,
           "fcf_multiple": {"status": rg.OK, "value": 1.5, "reason": None}, "years_needed": {"status": rg.UNSOLVED, "value": None, "reason": "成長が40年続いても届かない"}}
    c = rg.context(10.0, 0.15, None, rev)
    assert c["fcf_multiple"]["value"] == 1.5 and c["years_needed"]["value"] is None
    line = rg.report_line(c)
    assert "1.50 倍" in line and "年数は空欄（成長が40年続いても届かない）" in line
    assert rg.context(None, None, None, None)["fcf_multiple"]["status"] == rg.UNSOLVED   # 逆算していない


def test_calculate_pt_b_c_use_same_formula_and_do_not_move_main(monkeypatch):
    """(b)(c) は感度分析と同じ式。コンセンサスを差し替えても理論株価は動かず、(b) の倍率で株価と合う"""
    import core_calculator as cc
    from test_core_calculator_v0_note import _minimal_financials  # type: ignore[import]
    monkeypatch.setattr(rg, "consensus_growth", lambda t, e=None: {"raw": 0.2, "used": 0.2, "clamped": False, "reason": None})
    base = cc.KoichiValuationCalculator().calculate_pt(_minimal_financials())
    r = base["reverse_growth"]
    assert r["consensus_growth"] == 0.2
    monkeypatch.setattr(rg, "consensus_growth", lambda t, e=None: {"raw": None, "used": None, "clamped": False, "reason": "コンセンサスの売上成長が取れない"})
    nocons = cc.KoichiValuationCalculator().calculate_pt(_minimal_financials())
    assert nocons["intrinsic_value_per_share"] == base["intrinsic_value_per_share"]
    assert nocons["reverse_growth"]["reverse_g"] == r["reverse_g"]                  # (a) は変わらない
    assert nocons["reverse_growth"]["fcf_multiple"]["status"] == rg.UNSOLVED


# ── GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1（2026-12-16）: CHECK-INV-3 の規則 implied_growth ────────────────
def _implied_rule():
    import inventory_layers as il  # type: ignore[import]  scripts/inventory
    return next(r for r in il.LAYERS["tanuki"]["RULES"] if r["id"] == "implied_growth")


def _scripts_inventory_on_path():
    d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts", "inventory")
    if d not in sys.path:
        sys.path.insert(0, d)


def test_implied_growth_rule_detects_the_four_old_shapes():
    """今回まとめた4つの形（定義・Python のインライン2つ・JS のインライン）を、検出式が拾う。実績の5年 CAGR は拾わない"""
    import re
    _scripts_inventory_on_path()
    rule = _implied_rule()
    hit = lambda line: any(re.search(p, line) for p in rule["patterns"])
    assert hit("    def _calc_required_growth(valuation: dict, tv_g: float = 0.03,")
    assert hit("        return (required_fcf5 / fcf_base) ** 0.2 - 1")
    assert hit("                _gap_rg   = (_gap_term / _gap_fcf) ** (1 / 5) - 1 if _gap_fcf > 0 else None")
    assert hit("        const _reqGr = _fcfCur > 0 && _fcfTerm > 0 ? (Math.pow(_fcfTerm / _fcfCur, 1/5) - 1) * 100 : null;")
    assert hit("def solve(iv_at, price, lo=G_LO):")           # 正しい逆算の定義（残す1か所）
    assert not hit("    rev_cagr_5yr = (rev_end / rev_start) ** (1 / 5) - 1")   # 実績の年平均成長は別の量


def test_implied_growth_has_one_site_in_saved_inventory():
    """保存した一覧で、逆DCFの規則に当たるファイルは common/reverse_growth.py の1つだけ（二重が戻ったら CHECK-INV-3 が NG にする）"""
    import json
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "docs", "architecture", "output_inventory", "tanuki_layer.json")
    with open(path, encoding="utf-8") as f:
        rules = {r["id"]: r for r in json.load(f)["rules"]}
    assert rules["implied_growth"]["files"] == ["common/reverse_growth.py"]
    assert not rules["implied_growth"]["duplicated"]
