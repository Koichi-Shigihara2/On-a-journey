"""預り金・貸出を FCF の点から除く規則（common/sec_data/custody_money.py、[[TANUKI-FCF-CUSTODY-MONEY-1]]）。

決まり: 貸出と預り金は除く（両方あれば大きいほう）。他の項目を束ねた行・残高の手がかり・保険準備金は印だけ。
取得や判定に失敗した点は引かず、印を付ける。銘柄名の分岐は無い。
"""
import inspect
import json

from common.sec_data import custody_money as cm

FY24, FY25 = "2024-01-01~2024-12-31", "2025-01-01~2025-12-31"
Y25, Y26 = "2025-01-01~2025-09-30", "2026-01-01~2026-09-30"


def _line(label, values, concept="x:IncreaseDecreaseInSomething"):
    return {"concept": concept, "labels": [label], "values": values}


def _rec(tmp, sub, accn, lines, periods, filed="2026-02-01", balances=None):
    d = tmp / "XX" / sub
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{accn}.json").write_text(json.dumps({"accn": accn, "filed": filed, "form": "10-K", "status": "ok",
                                                "periods": periods, "lines": lines, "balances": balances or {}}),
                                    encoding="utf-8")


class TestClassify:
    def test_custody_rows(self):
        for label in ("Funds payable to clients", "Customer card funding", "Settlement payable",
                      "Funds payable to customers", "Amounts payable due to credit and debit card transactions"):
            assert cm.classify(_line(label, {})) == "custody", label

    def test_mixed_row_is_mark_only(self):
        assert cm.classify(_line("Deferred merchant bookings and other current liabilities", {})) == "mixed"

    def test_not_custody(self):
        for label in ("Accounts payable", "Deferred revenue", "Unearned gift card revenue", "Advances from customers",
                      "Accrued expenses and other current liabilities"):
            assert cm.classify(_line(label, {})) is None, label

    def test_consideration_payable_to_customer_is_excluded(self):
        assert cm.classify(_line("Due to customer", {}, "x:IncreaseDecreaseInContractWithCustomerPayable")) is None

    def test_insurance_and_asset_side(self):
        assert cm.classify(_line("Insurance reserves", {})) == "insurance"
        assert cm.classify(_line("Funds receivable from payment partners", {})) == "custody_asset"


class TestValueAt:
    def test_annual_and_ttm(self):
        p = {FY25: 100.0, Y25: 30.0, Y26: 50.0}
        assert cm.value_at(p, "2025-12-31") == (100.0, "ok")
        assert cm.value_at(p, "2026-09-30") == (120.0, "ok")

    def test_no_row_and_incomplete(self):
        assert cm.value_at({FY25: None, Y25: None, Y26: None}, "2026-09-30") == (0.0, "none")
        assert cm.value_at({FY25: 100.0, Y25: None, Y26: 50.0}, "2026-09-30") == (None, "unverified")
        assert cm.value_at({FY25: 100.0}, "2026-09-30") == (None, "unverified")

    def test_larger_of_two_only(self):
        assert cm.combine(100, 80) == 100 and cm.combine(-10, -30) == -30 and cm.combine(100, -30) == 70


class TestApply:
    def _setup(self, tmp, label="Funds payable to customers"):
        line = _line(label, {FY24: 10.0, FY25: 40.0})
        _rec(tmp, "cf_op", "a", [line], [FY24, FY25])
        _rec(tmp, "cf_lines", "a", [{"concept": "us-gaap:PaymentsToAcquireLoansReceivable", "values": {FY25: 60.0}},
                                    {"concept": "us-gaap:NetCashProvidedByUsedInInvestingActivities",
                                     "values": {FY24: -1.0, FY25: -61.0}}], [FY24, FY25])

    def test_deducts_larger_and_marks(self, tmp_path):
        self._setup(tmp_path)
        out, info = cm.apply("XX", [200.0], ["2025-12-31"], data_dir=str(tmp_path))
        assert out == [140.0] and info["points"][0]["deducted"] == 60.0
        assert [m["kind"] for m in cm.marks(info)] == ["custody_excluded"]

    def test_annual_year_point(self, tmp_path):
        self._setup(tmp_path)
        out, _ = cm.apply("XX", [200.0], [2025], data_dir=str(tmp_path))
        assert out == [140.0]

    def test_mixed_row_not_deducted(self, tmp_path):
        _rec(tmp_path, "cf_op", "a", [_line("Merchant bookings and other current liabilities", {FY25: 40.0})], [FY25])
        out, info = cm.apply("XX", [200.0], ["2025-12-31"], data_dir=str(tmp_path))
        assert out == [200.0]
        m = cm.marks(info)[0]
        assert m["kind"] == "custody_mixed_row" and "預り金以外も含む" in m["text"] and "高めに出ている可能性" in m["text"]

    def test_fetch_failure_is_marked_not_ignored(self, tmp_path):
        _rec(tmp_path, "cf_lines", "a", [], [FY25])   # 投資CFは取れたが営業CFの行が取れていない
        out, info = cm.apply("XX", [200.0], ["2025-12-31"], data_dir=str(tmp_path))
        assert out == [200.0] and [m["kind"] for m in cm.marks(info)] == ["custody_unverified"]

    def test_financial_company_is_exempt(self, tmp_path):
        self._setup(tmp_path)
        assert cm.apply("XX", [200.0], ["2025-12-31"], exempt=True, data_dir=str(tmp_path)) == ([200.0], None)

    def test_balance_clue_and_insurance_are_mark_only(self, tmp_path):
        _rec(tmp_path, "cf_op", "a", [_line("Insurance reserves", {FY25: 5.0})], [FY25],
             balances={"MerchantPayablesCurrent": {"2024-12-31": 10.0, "2025-12-31": 30.0}})
        out, info = cm.apply("XX", [200.0], ["2025-12-31"], data_dir=str(tmp_path))
        assert out == [200.0]
        assert [m["kind"] for m in cm.marks(info)] == ["custody_balance_clue", "custody_insurance"]



class TestPairedAsset:
    """対の未収金（資産側）: 分かれていれば差し引き、束ねられたら預り金を引かず貸出だけ引く"""
    LIAB, ASSET = "Funds payable to customers", "Credit card receivables and other means of payments"
    TAG = "x:IncreaseDecreaseInFundsReceivableFromCustomers"

    def _write(self, tmp, bundled_label="Receivables", bundled_tag=None, loan=True):
        _rec(tmp, "cf_op", "a", [_line(self.LIAB, {FY24: 40.0, Y25: 30.0}),
                                 _line(self.ASSET, {FY24: 25.0, Y25: 10.0}, self.TAG)], [FY24, Y25], "2025-11-01")
        _rec(tmp, "cf_op", "b", [_line(self.LIAB, {FY24: 40.0, FY25: 100.0})], [FY24, FY25], "2026-02-01")
        _rec(tmp, "cf_op", "c", [_line(self.LIAB, {Y25: 30.0, Y26: 80.0}),
                                 _line(bundled_label, {Y25: 12.0, Y26: 50.0}, bundled_tag or self.TAG)],
             [Y25, Y26], "2026-11-01")
        rows = [_line("Changes in loans receivable, net", {FY24: 1.0, FY25: 2.0, Y25: 1.0, Y26: 60.0},
                      "x:PaymentsForProceedsFromLoansReceivable")] if loan else []
        for accn in "abc":
            _rec(tmp, "cf_lines", accn, rows, [FY24, FY25, Y25, Y26])

    def test_asset_names(self):
        assert cm.classify(_line(self.ASSET, {})) == "custody_asset"
        assert cm.classify(_line("Credit cards receivables and other means of payments", {})) == "custody_asset"
        assert cm.classify(_line("Receivables", {}, self.TAG)) is None
        assert cm.classify(_line("Accounts receivable", {}, "us-gaap:IncreaseDecreaseInAccountsReceivable")) is None

    def test_separated_value_wins_and_bundled_period_is_unsplit(self, tmp_path):
        self._write(tmp_path)
        per = cm.custody_periods(cm.load_records("XX", str(tmp_path)))
        assert per["custody"][FY24] == 15.0 and per["custody"][Y25] == 20.0   # 分かれている申告の値
        assert per["unsplit"] == {FY25, Y26}

    def test_line_disappeared_is_unsplit(self, tmp_path):
        self._write(tmp_path, bundled_tag="us-gaap:IncreaseDecreaseInAccountsReceivable")
        assert cm.custody_periods(cm.load_records("XX", str(tmp_path)))["unsplit"] == {FY25, Y26}

    def test_unsplit_point_deducts_loan_only(self, tmp_path):
        self._write(tmp_path)
        out, info = cm.apply("XX", [500.0], ["2026-09-30"], data_dir=str(tmp_path))
        p = info["points"][0]
        assert p["unsplit"] and p["custody"] is None and p["deducted"] == p["loan"] == 61.0 and out == [439.0]
        m = [m for m in cm.marks(info) if m["kind"] == "custody_pair_unsplit"][0]
        assert "対になる未収金を分けられないため除いていません" in m["text"] and "高め" not in m["text"]

    def test_unsplit_without_loan_says_it_may_be_high(self, tmp_path):
        self._write(tmp_path, loan=False)
        out, info = cm.apply("XX", [500.0], ["2026-09-30"], data_dir=str(tmp_path))
        assert out == [500.0]
        assert "高めに出ている可能性" in [m for m in cm.marks(info) if m["kind"] == "custody_pair_unsplit"][0]["text"]


class TestMarkText:
    """印の文は、実際に引いた種類だけを書く"""

    @staticmethod
    def _marks(*points):
        base = {"loan": None, "custody": None, "mixed": None, "insurance": None, "balance_delta": None,
                "unverified": [], "unsplit": False}
        pts = [{**base, **p, "deducted": cm.combine(p.get("loan") or 0, p.get("custody") or 0)} for p in points]
        return {m["kind"]: m for m in cm.marks({"points": pts, "missing_filings": [], "no_records": False})}

    def test_smaller_kind_is_not_listed(self):
        m = self._marks({"loan": 60e6, "custody": 30e6})["custody_excluded"]
        assert "預り金" not in m["text"] and "直近の点は貸出の増加 $60M" in m["text"] and "大きいほう" not in m["text"]
        assert m["label"] == "貸出を除く"

    def test_custody_only(self):
        m = self._marks({"loan": 10e6, "custody": 30e6})["custody_excluded"]
        assert "貸出" not in m["text"] and "直近の点は預り金の増加 $30M" in m["text"] and m["label"] == "預り金を除く"

    def test_latest_unsplit_reads_consistently(self):
        ms = self._marks({"loan": 60e6, "unsplit": True}, {"loan": 10e6, "custody": 30e6}, {"loan": 40e6})
        m = ms["custody_excluded"]
        assert "直近の点は貸出の増加 $60M" in m["text"] and "両方ある点は大きいほうだけ" in m["text"]
        assert m["label"] == "預り金・貸出を除く"
        assert ms["custody_pair_unsplit"]["text"].startswith("直近の点を含む1点では、預り金は")

    def test_opposite_signs_use_both(self):
        m = self._marks({"loan": 100e6, "custody": -30e6})["custody_excluded"]
        assert "直近の点は貸出の増加と預り金の増加 $70M" in m["text"]


def test_no_ticker_exception():
    src = inspect.getsource(cm)
    for t in ("MELI", "PAYS", "FLYW", "BKNG", "APLD", "DASH", "UBER", "CART", "SOFI"):
        assert f'"{t}"' not in src and f"'{t}'" not in src
