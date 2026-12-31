"""前提を確かめてから使う値の注意の印（common/sec_data/premise_marks.py、2026-12-26）。

3つの条件（R&D資本化の足し戻し ÷ 基準 ≥ 50%／投資CFの貸出の増加 ÷ 直近の年次FCF ≥ 25%／理論株価 ÷ 株価 ≥ 3倍）。
印は表示だけで値は変えない。銘柄名の例外は無い。
"""
import os
import json

from common.sec_data import premise_marks as pm


def _rd(adj, applied=True):
    return {"applied": applied, "rd_adjustment": adj, "rd_current": 1_000_000_000, "rd_revenue_ratio": 0.5}


class TestRdMark:
    def test_at_threshold(self):
        assert pm.rd_mark(_rd(500), 1000)["share"] == 0.5

    def test_below_threshold(self):
        assert pm.rd_mark(_rd(499), 1000) is None

    def test_not_applied_or_negative_or_no_base(self):
        assert pm.rd_mark(_rd(900, applied=False), 1000) is None
        assert pm.rd_mark(_rd(-900), 1000) is None
        assert pm.rd_mark(_rd(900), 0) is None
        assert pm.rd_mark(None, 1000) is None

    def test_text_has_numbers(self):
        m = pm.rd_mark(_rd(572_000_000), 814_000_000)
        assert "572" in m["text"] and "814" in m["text"] and "70%" in m["text"] and "値は変えていません" in m["text"]


class TestMultipleMark:
    def test_at_threshold(self):
        assert pm.multiple_mark(30.0, 10.0)["multiple"] == 3.0

    def test_below(self):
        assert pm.multiple_mark(29.99, 10.0) is None

    def test_none_or_nonpositive(self):
        assert pm.multiple_mark(None, 10) is None
        assert pm.multiple_mark(-5, 10) is None
        assert pm.multiple_mark(30, 0) is None

    def test_wording_is_not_an_error_claim(self):
        t = pm.multiple_mark(133.08, 14.13)["text"]
        assert "誤りではありません" in t and "確かめてから使って" in t and "9.4倍" in t


def _cf(tmp, ticker, lines, form="10-K", filed="2026-02-01"):
    d = tmp / ticker / "cf_lines"
    d.mkdir(parents=True)
    (d / "a.json").write_text(json.dumps({"accn": "a", "filed": filed, "form": form, "lines": lines}), encoding="utf-8")


P = "2025-01-01~2025-12-31"


class TestLoanMark:
    def test_net_increase_meli_like(self, tmp_path):
        _cf(tmp_path, "XX", [{"concept": "meli:IncreaseDecreaseInPrincipalLoansReceivableNet", "values": {P: 6_659_000_000.0}}])
        m = pm.loan_mark("XX", [{"year": 2025, "fcf": 10_773_000_000}], str(tmp_path))
        assert m and round(m["share"], 2) == 0.62 and "6,659" in m["text"]

    def test_net_of_repayments_and_sales(self, tmp_path):
        _cf(tmp_path, "XX", [
            {"concept": "us-gaap:PaymentsToAcquireLoansHeldForInvestment", "values": {P: 6_755.0}},
            {"concept": "us-gaap:ProceedsFromSaleOfLoansHeldForInvestment", "values": {P: 2_210.0}},
            {"concept": "us-gaap:ProceedsFromPrincipalRepaymentsOnLoansAndLeasesHeldForInvestment", "values": {P: 4_253.0}},
        ])
        r = pm.loan_net_increase("XX", str(tmp_path))
        assert r[0] == 292.0

    def test_below_threshold_and_related_party_excluded(self, tmp_path):
        _cf(tmp_path, "XX", [
            {"concept": "us-gaap:PaymentsToAcquireLoansReceivable", "values": {P: 20.0}},
            {"concept": "us-gaap:PaymentsToFundLongtermLoansToRelatedParties", "values": {P: 9_000.0}},
        ])
        assert pm.loan_mark("XX", [{"year": 2025, "fcf": 100.0}], str(tmp_path)) is None   # 20/100=20% < 25%（関連当事者は除く）

    def test_at_threshold(self, tmp_path):
        _cf(tmp_path, "XX", [{"concept": "us-gaap:PaymentsToAcquireLoansReceivable", "values": {P: 25.0}}])
        assert pm.loan_mark("XX", [{"year": 2025, "fcf": 100.0}], str(tmp_path))["share"] == 0.25

    def test_no_file_or_negative_fcf_or_other_year(self, tmp_path):
        assert pm.loan_mark("NONE", [{"year": 2025, "fcf": 100.0}], str(tmp_path)) is None
        _cf(tmp_path, "XX", [{"concept": "us-gaap:PaymentsToAcquireLoansReceivable", "values": {P: 90.0}}])
        assert pm.loan_mark("XX", [{"year": 2025, "fcf": -100.0}], str(tmp_path)) is None
        assert pm.loan_mark("XX", [{"year": 2022, "fcf": 100.0}], str(tmp_path)) is None   # 年度が合わない
        assert pm.loan_mark("XX", [], str(tmp_path)) is None


class TestBuild:
    def _val(self, iv=100.0, price=10.0, adj=0, base=1000):
        return {"intrinsic_value_per_share": iv, "components": {"current_price": price, "fcf_base_used": base},
                "rd_capitalization": _rd(adj)}

    def test_no_marks(self):
        assert pm.build("ZZ", self._val(iv=20.0, adj=100), [], "nodir") == []

    def test_multiple_marks_in_order(self, tmp_path):
        _cf(tmp_path, "XX", [{"concept": "us-gaap:PaymentsToAcquireLoansReceivable", "values": {P: 900.0}}])
        ms = pm.build("XX", self._val(iv=100.0, adj=600), [{"year": 2025, "fcf": 1000.0}], str(tmp_path))
        assert [m["kind"] for m in ms] == ["rd_capitalization", "loan_in_investing", "iv_multiple"]

    def test_withheld_iv_has_no_marks(self):
        v = self._val(adj=900)
        v["intrinsic_value_per_share"] = None
        assert pm.build("ZZ", v, [], "nodir") == []

    def test_no_ticker_exception(self):
        import inspect
        src = inspect.getsource(pm)
        for t in ("FIG", "MELI", "JOBY", "SMCI"):
            assert f'"{t}"' not in src and f"'{t}'" not in src


class TestStockHtmlKindHeads:
    """stock.html の印の枠: 3つの kind すべてに見出しがあり、使うキーが glossary.json にある（2026-12-27）。"""

    def _html(self):
        import pathlib
        root = pathlib.Path(__file__).resolve().parent.parent
        return (root / "docs/value-monitor/tanuki_valuation/stock.html").read_text(encoding="utf-8"), \
            json.loads((root / "docs/common/glossary.json").read_text(encoding="utf-8"))

    def test_every_kind_has_head_and_glossary_key(self):
        import re
        html, gl = self._html()
        block = re.search(r"const PREMISE_KIND_HEAD = \{(.*?)\};", html, re.S).group(1)
        heads = dict(re.findall(r"(\w+):\s*\{ label: '[^']+', key: '(\w+)' \}", block))
        assert set(heads) == {"rd_capitalization", "loan_in_investing", "iv_multiple", "custody_excluded",
                              "custody_mixed_row", "custody_pair_unsplit", "custody_balance_clue", "custody_insurance", "custody_unverified"}
        for key in list(heads.values()) + ["premise_fcf_base"]:
            assert key in gl and gl[key]
        assert 'data-info="premise_fcf_base"' in html


def test_header_does_not_say_unchanged_when_values_were_deducted():
    """預り金・貸出を除いた銘柄では、見出しで「値は変えていません」と言い切らない"""
    root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
    html = open(os.path.join(root, "docs", "value-monitor", "tanuki_valuation", "stock.html"), encoding="utf-8").read()
    assert "m.kind === 'custody_excluded') ? `「${d.premise_marks.find(m => m.kind === 'custody_excluded').label" in html
    assert "のほかは、値を変えていません` : '値は変えていません'" in html
    assert "${m.label || h.label}" in html
