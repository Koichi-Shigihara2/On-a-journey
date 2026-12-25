"""セグメントの成長率の規則と上書きの台帳（[[SEGMENT-GROWTH-RULE-1]]、2026-12-25）。規則は common/segment_growth.py の1か所。"""
import json
import os
import sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "value", "tanuki_valuation"))

from common import segment_growth as sg  # noqa: E402


def _revs(*growths, base=100.0):
    out = [base]
    for g in growths:
        out.append(out[-1] * (1 + g))
    return out


class TestRule:
    def test_actual_only_when_few_analysts(self):
        r = sg.rule_value(_revs(0.10, 0.12), 0.50, 4)          # 人数4 → 予想を使わない
        assert r["method"] == "actual" and abs(r["value"] - 0.11) < 1e-3

    def test_average_with_analysts(self):
        r = sg.rule_value(_revs(0.10, 0.10), 0.05, 20)
        assert r["method"] == "actual+analyst" and abs(r["value"] - 0.075) < 1e-3

    def test_extreme_year_uses_cagr3_and_cap(self):
        r = sg.rule_value(_revs(0.10, 0.10, 3.0), None, None)   # 直近が+300%
        assert r["actual_basis"] == "cagr3" and r["value"] == sg.CAP

    def test_floor(self):
        r = sg.rule_value(_revs(-0.5, -0.5), None, None)
        assert r["value"] == sg.FLOOR

    def test_no_revenue_no_rule(self):
        assert sg.rule_value([100.0], 0.1, 10) is None


class TestOverrides:
    def _row(self, **kw):
        base = {"ticker": "XX", "growth": 0.1, "reason": "理由", "by": "Koichi", "date": "2026-12-25", "review_by": "2027-06-30"}
        return {**base, **kw}

    def test_empty_reason_is_rejected(self):
        ng, _ = sg.validate_overrides([self._row(reason="  ")], date(2026, 12, 25))
        assert any("理由" in m for m in ng)

    def test_expired_is_warn_only(self):
        ng, warn = sg.validate_overrides([self._row(review_by="2026-01-01")], date(2026, 12, 25))
        assert not ng and any("期限切れ" in m for m in warn)

    def test_duplicate_and_bad_growth(self):
        ng, _ = sg.validate_overrides([self._row(), self._row(growth="x")], date(2026, 12, 25))
        assert any("2つ" in m for m in ng) and any("数でない" in m for m in ng)

    def test_empty_reason_is_not_used(self, tmp_path):
        p = tmp_path / "o.json"
        p.write_text(json.dumps({"overrides": [self._row(reason=""), self._row(ticker="YY")]}), encoding="utf-8")
        acc = sg.accepted_overrides(str(p))
        assert "XX" not in acc and "YY" in acc

    def test_committed_ledger_is_valid(self):
        ng, _warn = sg.validate_overrides(sg.load_overrides())
        assert ng == []
        tickers = {e["ticker"] for e in sg.load_overrides()}
        assert {"MU", "CEG"} <= tickers


class TestEffective:
    def test_override_wins_rule_otherwise(self, tmp_path):
        d = tmp_path / "common" / "sec_data" / "data" / "ZZ"
        d.mkdir(parents=True)
        for yr, rev in ((2023, 100e6), (2024, 110e6), (2025, 121e6)):
            (d / f"annual_{yr}.json").write_text(json.dumps({"pl": {"revenue": rev}}), encoding="utf-8")
        e = sg.effective("ZZ", root=str(tmp_path), overrides={})
        assert e["source"] == "rule" and abs(e["value"] - 0.10) < 1e-3
        e2 = sg.effective("ZZ", root=str(tmp_path), overrides={"ZZ": {"growth": 0.3, "reason": "r"}})
        assert e2["source"] == "override" and e2["value"] == 0.3
        assert sg.effective("NONE", root=str(tmp_path), overrides={}) is None


class TestSegmentConfigReader:
    def test_weighted_growth_comes_from_the_rule_not_config_sum(self):
        import segment_config as sc
        sc.reload_config()
        r = sc.get_segment_growth("MU")
        assert r["source"] == "segment_override" and abs(r["weighted_growth"] - 0.10) < 1e-9
        r = sc.get_segment_growth("ADBE")
        assert r["source"] == "segment_rule"
        assert r["growth_rule"]["rule"]["value"] == r["weighted_growth"]
