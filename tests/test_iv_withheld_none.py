"""
tests/test_iv_withheld_none.py
理論株価が None のときの読み手の扱い（ANNUAL-BASIS-GENERATION-1 案1 の後続、2026-12-26）

  a. TAIL の四半期レビュー（プロンプト）・DCF の橋渡し（シナリオファイル）: None を 0 に置き換えず、「理論株価なし（理由つき）」として渡す
  b. System Health の必須フィールド欠損: 意図して出していない銘柄（basis_recast_pending）は数えない。本当の欠けは今までどおり
  c. 理由の注の点の数: 新しい基準でそろう実際の数（APP は TTM の点 1・年次 1）
"""
import json
import os
import sys

import pytest

REPO = os.path.normpath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, REPO)
_PIPELINE_DIR = os.path.join(REPO, "src", "value", "tanuki_valuation")
if _PIPELINE_DIR not in sys.path:
    sys.path.insert(0, _PIPELINE_DIR)

from common import iv_withheld  # noqa: E402
from common import system_health as sh  # noqa: E402
from src.tail import quarterly_review_generator as qrg  # noqa: E402
from src.tail import tail_dcf_bridge as bridge  # noqa: E402
import data_fetcher as _df  # noqa: E402

LABEL = "理論株価を出さない（組み替えの後の基準でそろうFCFの点が3点に足りない。点が増えれば戻る）"


def _latest(iv=100.0, up=10.0, score="HOLD", price=90.0, pending=False):
    d = {"intrinsic_value_per_share": iv, "upside_percent": up, "tanuki_score": score,
         "components": {"current_price": price}}
    if pending:
        d["basis_recast_pending"] = {"label": LABEL, "recast_filed": "2025-08-06"}
    return d


class TestWithheldReason:
    def test_label_when_pending(self):
        assert iv_withheld.withheld_reason(_latest(iv=None, up=None, pending=True)) == LABEL

    def test_none_without_mark(self):
        assert iv_withheld.withheld_reason(_latest(iv=None, up=None)) is None
        assert iv_withheld.withheld_reason(None) is None
        assert iv_withheld.withheld_reason({"basis_recast_pending": None}) is None
        assert iv_withheld.withheld_reason({"basis_recast_pending": {"label": ""}}) is None


class TestQuarterlyReviewPrompt:
    def _write(self, tmp_path, monkeypatch, data):
        d = tmp_path / "APP"
        d.mkdir()
        (d / "latest.json").write_text(json.dumps(data), encoding="utf-8")
        monkeypatch.setattr(qrg, "TANUKI_DATA_DIR", str(tmp_path))

    def test_none_is_not_zero(self, tmp_path, monkeypatch):
        self._write(tmp_path, monkeypatch, _latest(iv=None, up=None, score="WATCH", pending=True))
        v = qrg.load_tanuki_valuation("APP")
        assert v["intrinsic_value"] is None and v["deviation_rate"] is None
        assert v["iv_withheld_reason"] == LABEL
        text = qrg.valuation_iv_lines(v)
        assert "$0" not in text and "0.0%" not in text
        assert "なし" in text and LABEL in text

    def test_missing_without_mark_says_data_missing(self, tmp_path, monkeypatch):
        self._write(tmp_path, monkeypatch, _latest(iv=None, up=None, score="WATCH"))
        text = qrg.valuation_iv_lines(qrg.load_tanuki_valuation("APP"))
        assert "データの欠け" in text and "$0" not in text

    def test_normal_unchanged(self, tmp_path, monkeypatch):
        self._write(tmp_path, monkeypatch, _latest(iv=123.456, up=-12.34))
        v = qrg.load_tanuki_valuation("APP")
        assert v["intrinsic_value"] == 123.46 and v["deviation_rate"] == -12.3
        assert qrg.valuation_iv_lines(v) == "理論株価（WACC Rm=10%）: $123.46\n乖離率（upside）: -12.3%\n"

    def test_zero_is_kept_as_a_value(self, tmp_path, monkeypatch):
        """0 そのものの理論株価・乖離率は None と区別して、そのまま出す"""
        self._write(tmp_path, monkeypatch, _latest(iv=0.0, up=0.0))
        v = qrg.load_tanuki_valuation("APP")
        assert v["intrinsic_value"] == 0.0 and v["deviation_rate"] == 0.0

    def test_full_prompt_builds_with_none(self, tmp_path, monkeypatch):
        """プロンプト全体の組み立てが None で落ちず、「$0」が入らない"""
        self._write(tmp_path, monkeypatch, _latest(iv=None, up=None, score="WATCH", pending=True))
        v = qrg.load_tanuki_valuation("APP")
        text = qrg.build_stage1_prompt({}, "", None, v, "APP", "2026Q3", entry_price=100.0)
        assert "## 理論株価との乖離" in text and LABEL in text
        assert "理論株価（WACC Rm=10%）: $" not in text and "$0" not in text


class TestBridge:
    def _run(self, tmp_path, monkeypatch, valuation):
        monkeypatch.setattr(bridge, "SCENARIO_DIR", str(tmp_path))
        monkeypatch.setattr(bridge, "_load_latest_valuation", lambda t: valuation)
        sc = {"revenue_growth_y1": 0.2, "revenue_growth_y2": 0.15, "revenue_growth_y3": 0.1,
              "terminal_growth": 0.03, "operating_margin_terminal": 0.3}
        review = {"quarter": "2026Q3", "stage2": {"scenarios": {"bear": dict(sc), "base": dict(sc), "bull": dict(sc)}}}
        monkeypatch.setattr(bridge, "_load_latest_review", lambda t: review)
        monkeypatch.setattr(bridge, "_load_thesis", lambda t: {})
        monkeypatch.setattr(bridge, "_load_layer2_kpi", lambda t: None)
        monkeypatch.setattr(bridge, "_load_layer1_financials", lambda t: {})
        assert bridge.generate_scenario_files("APP") is True
        return json.loads((tmp_path / "APP" / "base.json").read_text(encoding="utf-8"))

    def test_none_iv_is_withheld_not_zero(self, tmp_path, monkeypatch):
        out = self._run(tmp_path, monkeypatch, _latest(iv=None, up=None, score="WATCH", pending=True))
        assert out["base_intrinsic_value"] is None
        assert out["intrinsic_value_withheld"] == LABEL
        assert not out["future_values"]          # 起点が無いので将来理論価格は出さない（0 の並びにしない）
        assert out["current_price"] == 90.0

    def test_none_iv_without_mark(self, tmp_path, monkeypatch):
        out = self._run(tmp_path, monkeypatch, _latest(iv=None, up=None, score="WATCH"))
        assert out["base_intrinsic_value"] is None and "データの欠け" in out["intrinsic_value_withheld"]

    def test_normal_iv_unchanged(self, tmp_path, monkeypatch):
        out = self._run(tmp_path, monkeypatch, _latest(iv=100.0))
        assert out["base_intrinsic_value"] == 100.0 and out["intrinsic_value_withheld"] is None
        assert out["future_values"] and all(v > 0 for v in out["future_values"].values())


class TestSystemHealthCheckC:
    def _run(self, tmp_path, monkeypatch, docs):
        for t, d in docs.items():
            (tmp_path / t).mkdir()
            (tmp_path / t / "latest.json").write_text(json.dumps(d), encoding="utf-8")
        monkeypatch.setattr(sh, "_TANUKI_DATA", str(tmp_path))
        _text, ok, detail = sh.check_c_latest(sorted(docs))
        return ok, detail

    def test_withheld_not_counted(self, tmp_path, monkeypatch):
        ok, detail = self._run(tmp_path, monkeypatch, {
            "AAA": _latest(), "APP": _latest(iv=None, up=None, score="WATCH", pending=True)})
        assert ok and "欠損0件" in detail

    def test_real_missing_still_detected(self, tmp_path, monkeypatch):
        ok, detail = self._run(tmp_path, monkeypatch, {
            "AAA": _latest(), "BBB": _latest(iv=None, up=None, score="WATCH"),          # 印なしで上昇余地が無い
            "CCC": _latest(price=None, iv=None, up=None, pending=True),                   # 印があっても株価が無い
            "DDD": _latest(score=None, iv=None, up=None, pending=True)})                  # 印があっても判定が無い
        assert not ok and "欠損3件" in detail
        for t in ("BBB", "CCC", "DDD"):
            assert t in detail

    def test_upside_missing_with_value_still_detected(self, tmp_path, monkeypatch):
        ok, detail = self._run(tmp_path, monkeypatch, {"AAA": _latest(up=None)})
        assert not ok and "AAA" in detail

    def test_real_hon_and_app_not_counted_when_present(self):
        """リポジトリの今の latest.json で、印のある銘柄は欠損の一覧に出ない"""
        base = os.path.join(REPO, "docs", "value-monitor", "tanuki_valuation", "data")
        for t in ("HON", "APP"):
            p = os.path.join(base, t, "latest.json")
            if not os.path.exists(p):
                continue
            d = json.load(open(p, encoding="utf-8"))
            if d.get("basis_recast_pending"):
                _text, _ok, detail = sh.check_c_latest([t])
                assert t not in detail


class TestWithholdNote:
    def test_note_uses_actual_point_counts(self):
        s = _df.TanukiDataFetcher._withhold_note_text("2025-08-06", 1, 1)
        assert "TTMの点で1点" in s and "年次で1点" in s and "0点" not in s

    def test_summary_points_used_is_best_current_route(self):
        class R:
            dropped_fcf_ends = ["2025-09-30"]
        g = {"recast_filed": "2025-08-06"}
        note = {"fcf_basis": "withheld", "fcf_points": 1, "ttm_points_current": 2}
        assert _df.TanukiDataFetcher._basis_generation_summary(g, note, R(), [])["fcf_points_used"] == 2
        note = {"fcf_basis": "withheld", "fcf_points": 1, "ttm_points_current": 1}
        assert _df.TanukiDataFetcher._basis_generation_summary(g, note, R(), [])["fcf_points_used"] == 1
        note = {"fcf_basis": "withheld", "fcf_points": 0, "ttm_points_current": 0}
        assert _df.TanukiDataFetcher._basis_generation_summary(g, note, R(), [])["fcf_points_used"] == 0
