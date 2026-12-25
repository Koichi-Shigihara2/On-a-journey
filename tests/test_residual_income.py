"""
tests/test_residual_income.py

calculator/residual_income.py（[[RESIDUAL-INCOME-MODEL-1]]、金融〈融資の会社〉のメインの理論株価）の単体テスト。
[[TANUKI-FIN-2]] の FCFE（calculator/fcfe.py）は残余利益に置き換えた。対象の判定のテストは FCFE から引き継いだ。
"""

import os
import sys

_PIPELINE_DIR = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation")
)
if _PIPELINE_DIR not in sys.path:
    sys.path.insert(0, _PIPELINE_DIR)

import pytest  # noqa: E402

from calculator import residual_income as ri  # noqa: E402
from calculator.residual_income import is_financial_institution_ticker, calculate_residual_income  # noqa: E402


class TestIsFinancialInstitutionTicker:
    """FCFEの対象は業種のマスター（config/sector_master.json）の financial が true で保険でない銘柄
    （[[SECTOR-MASTER-ADOPT-1]] 段3。以前の config/financial_institution_config.json は廃止）。
    マスターは monkeypatch で差し替え、実ファイルに依存しない"""

    @staticmethod
    def _master(monkeypatch, entries):
        from common import sector_master as sm
        monkeypatch.setattr(sm, "master_entry", lambda t, path=sm.MASTER_PATH: entries.get((t or "").upper()))

    def test_financial_true_returns_true(self, monkeypatch):
        self._master(monkeypatch, {"SOFI": {"industry": "Credit Services", "financial": {"value": True}}})
        assert is_financial_institution_ticker("SOFI") is True

    def test_financial_false_returns_false(self, monkeypatch):
        self._master(monkeypatch, {"V": {"industry": "Credit Services", "financial": {"value": False}}})
        assert is_financial_institution_ticker("V") is False

    def test_case_insensitive_match(self, monkeypatch):
        self._master(monkeypatch, {"SOFI": {"industry": "Credit Services", "financial": {"value": True}}})
        assert is_financial_institution_ticker("sofi") is True

    def test_insurance_is_excluded(self, monkeypatch):
        self._master(monkeypatch, {"ALL": {"industry": "Insurance - Property & Casualty", "financial": {"value": True}}})
        assert is_financial_institution_ticker("ALL") is False

    def test_not_in_master_follows_sector_only(self, monkeypatch):
        """マスターに無い銘柄（登録の直後）は sector だけの判定。この関数は sector を持たないので False"""
        self._master(monkeypatch, {})
        assert is_financial_institution_ticker("ZZZZ") is False

    def test_real_master_includes_sofi_not_v_msci(self):
        """実際のマスターで SOFI だけが対象（[[TANUKI-FIN-2]]の対象は変わらない。V・MSCIはSIC 7389で金融でない）"""
        assert is_financial_institution_ticker("SOFI") is True
        for t in ("AAPL", "V", "MSCI"):
            assert is_financial_institution_ticker(t) is False



class TestResidualIncomeFormula:
    def test_rotce_equals_ke_gives_book_value(self):
        """ROTCE = Ke なら残余利益は0で、価値 = 有形株主資本"""
        r = calculate_residual_income(tce=1000.0, shares=100.0, ke=0.10, rotce_now=0.10, target_low=0.10, target_high=0.10)
        assert r["available"] and r["intrinsic_value_per_share"] == pytest.approx(10.0)

    def test_one_year_residual_income_by_hand(self):
        pv = ri.present_value_of_residual_income(1000.0, [0.20], 0.10)
        assert pv == pytest.approx((0.20 - 0.10) * 1000.0 / 1.10)

    def test_second_year_uses_grown_tce(self):
        pv = ri.present_value_of_residual_income(1000.0, [0.20, 0.20], 0.10)
        assert pv == pytest.approx(100.0 / 1.10 + (0.10 * 1200.0) / 1.10 ** 2)

    def test_r2_goal_is_midpoint_of_now_and_target_low_and_cut_off(self):
        path = ri.rotce_path_r2(0.08, 0.20)
        assert len(path) == ri.R2_YEARS and path[-1] == pytest.approx(0.14)
        assert path[0] == pytest.approx(0.08 + (0.14 - 0.08) / 5)

    def test_r2_without_target_stays_flat(self):
        assert ri.rotce_path_r2(0.08, None) == [pytest.approx(0.08)] * ri.R2_YEARS

    def test_r1_ramps_holds_and_fades_to_ke(self):
        path = ri.rotce_path_r1(0.08, 0.20, 0.10)
        assert len(path) == ri.R1_FADE_END
        assert path[ri.R1_RAMP_YEARS - 1] == pytest.approx(0.20) and path[ri.R1_HOLD_YEARS - 1] == pytest.approx(0.20)
        assert path[-1] == pytest.approx(0.10)

    def test_scenarios_follow_company_targets(self):
        r = calculate_residual_income(tce=9.66e9, shares=1.358e9, ke=0.10, rotce_now=0.0834, target_low=0.20, target_high=0.30)
        assert set(r["scenarios"]) == {"R1_low", "R1_high"}
        assert r["scenarios"]["R1_high"]["intrinsic_value_per_share"] > r["scenarios"]["R1_low"]["intrinsic_value_per_share"] > r["intrinsic_value_per_share"]

    def test_sofi_like_inputs_do_not_become_unavailable_when_growth_exceeds_roe(self):
        """FCFE は成長率 > ROE で計算不能だった。残余利益は成長率を使わず、値が出る"""
        r = calculate_residual_income(tce=9.66e9, shares=1.358e9, ke=0.10, rotce_now=0.0834, target_low=0.20, target_high=0.30)
        assert r["available"] and r["intrinsic_value_per_share"] > 0

    @pytest.mark.parametrize("kw,reason", [
        (dict(tce=-1.0, shares=10.0, ke=0.1, rotce_now=0.1), "tce_nonpositive"),
        (dict(tce=1.0, shares=0, ke=0.1, rotce_now=0.1), "diluted_shares_unavailable"),
        (dict(tce=1.0, shares=10.0, ke=None, rotce_now=0.1), "cost_of_equity_invalid"),
    ])
    def test_unavailable_reasons(self, kw, reason):
        r = calculate_residual_income(**kw)
        assert r["available"] is False and r["reason"] == reason


class TestLoadRotceInputs:
    def test_reads_rotce_json(self, tmp_path):
        import json
        (tmp_path / "ZZ.json").write_text(json.dumps({
            "current": {"tce": 100.0, "rotce_ttm": 0.08, "quarter_end": "2026-09-30", "rotce_ttm_basis": "avg5"},
            "company_reported": {"long_term_target": {"low": 0.2, "high": 0.3, "source": "s"}, "guidance": {"value": 0.08, "period": "FY2026"}},
        }), encoding="utf-8")
        d = ri.load_rotce_inputs("ZZ", rotce_dir=str(tmp_path))
        assert d["tce"] == 100.0 and d["target_low"] == 0.2 and d["guidance_value"] == 0.08

    def test_missing_or_nonpositive_tce_is_none(self, tmp_path):
        import json
        assert ri.load_rotce_inputs("NOPE", rotce_dir=str(tmp_path)) is None
        (tmp_path / "ZZ.json").write_text(json.dumps({"current": {"tce": -5.0, "rotce_ttm": 0.1}}), encoding="utf-8")
        assert ri.load_rotce_inputs("ZZ", rotce_dir=str(tmp_path)) is None


class TestAttachToValuation:
    """併記の形（2026-12-25 Koichi）: メインの理論株価・上昇余地・判定は DCF のまま。結果は rotce_valuation だけに置く"""

    def _pipeline_module(self):
        import pipeline as P
        return P

    def _inputs(self):
        return {"tce": 9.66e9, "rotce_ttm": 0.0834, "target_low": 0.2, "target_high": 0.3, "tce_quarter_end": "2026-09-30",
                "target_source": "s", "guidance_value": 0.08, "guidance_period": "FY2026", "rotce_ttm_basis": "avg5"}

    def test_rotce_valuation_attached_main_values_untouched(self, monkeypatch):
        P = self._pipeline_module()
        monkeypatch.setattr(P, "is_financial_institution_ticker", lambda t: True)
        monkeypatch.setattr(P, "load_rotce_inputs", lambda t: self._inputs())
        val = {"components": {"financial": True, "diluted_shares": 1.358e9, "current_price": 13.36},
               "wacc": {"market_return": 0.10}, "intrinsic_value_per_share": 30.03, "upside_percent": 124.8}
        out = P.TanukiValuationPipeline._attach_rotce_valuation(object(), "SOFI", val)
        assert out["intrinsic_value_per_share"] == 30.03 and out["upside_percent"] == 124.8
        assert "main_iv_method" not in out and "fcf_dcf_reference" not in out and "residual_income" not in out
        rv = out["rotce_valuation"]
        assert rv["available"] and rv["deviation_percent"] == pytest.approx((rv["intrinsic_value_per_share"] / 13.36 - 1) * 100, abs=0.1)
        assert set(rv["scenarios"]) == {"R1_low", "R1_high"}

    def test_non_financial_is_untouched(self):
        P = self._pipeline_module()
        val = {"components": {"financial": False}, "intrinsic_value_per_share": 5.0}
        assert P.TanukiValuationPipeline._attach_rotce_valuation(object(), "AAPL", dict(val)) == val

    def test_unavailable_inputs_are_recorded_without_touching_main(self, monkeypatch):
        P = self._pipeline_module()
        monkeypatch.setattr(P, "is_financial_institution_ticker", lambda t: True)
        monkeypatch.setattr(P, "load_rotce_inputs", lambda t: None)
        val = {"components": {"financial": True}, "wacc": {"market_return": 0.1}, "intrinsic_value_per_share": 30.03}
        out = P.TanukiValuationPipeline._attach_rotce_valuation(object(), "SOFI", val)
        assert out["intrinsic_value_per_share"] == 30.03 and out["rotce_valuation"] == {"available": False, "reason": "rotce_unavailable"}


class TestJudgementDoesNotReadRotceValuation:
    """判定・SCORE・Discord の通知は ROTCE ベースの評価（rotce_valuation）を読まない"""

    def test_financial_stays_undetermined_regardless_of_rotce_valuation(self):
        import pipeline as P
        assert P.undetermined_reason(False, 30.03, True) == "financial_fcf_na"

    def test_score_source_does_not_mention_rotce_valuation(self):
        import inspect
        import pipeline as P
        import score_watcher
        assert "rotce_valuation" not in inspect.getsource(P.TanukiValuationPipeline._compute_tanuki_score)
        assert "rotce_valuation" not in inspect.getsource(P.undetermined_reason)
        assert "rotce_valuation" not in inspect.getsource(score_watcher)

    def test_compute_score_ignores_rotce_valuation(self):
        """valuation に rotce_valuation があってもなくても、スコアの計算結果は同じ（読んでいない）"""
        import copy
        import inspect
        import pipeline as P
        src = inspect.getsource(P.TanukiValuationPipeline._compute_tanuki_score)
        assert "residual_income" not in src and "fcf_dcf_reference" not in src
