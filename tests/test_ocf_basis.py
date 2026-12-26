"""営業キャッシュフローの基準（総額か継続事業か）と、組み替えの世代がそろわない点の欠け（[[BASIS-GENERATION-TTM-1]]、2026-12-25）。

規則は common/sec_data/ocf_basis.py の1か所: 同じ申告・同じ期間に投資CFの非継続事業の行が別にあれば継続事業の営業CF、無ければ総額。
"""
from common.sec_data import ocf_basis as ob
from common.sec_data.ttm_calculator import RECAST_PENDING_MARK, mark_basis_mix


def _f(accn, start, end, val, form="10-Q"):
    return {"accn": accn, "start": start, "end": end, "val": val, "form": form, "filed": "2026-01-01", "fy": 2025, "fp": "Q1"}


def _facts(total=(), con=(), disc_inv=()):
    g = {ob.TOTAL_TAG: {"units": {"USD": list(total)}}}
    if con:
        g[ob.CONTINUING_TAG] = {"units": {"USD": list(con)}}
    if disc_inv:
        g[ob.DISC_INVESTING_TAGS[0]] = {"units": {"USD": list(disc_inv)}}
    return {"facts": {"us-gaap": g}}


class TestOcfBasisOfPeriod:
    def test_disc_investing_line_with_continuing_uses_continuing(self):
        assert ob.ocf_basis_of_period(True, 5112.0, 6097.0) == ob.BASIS_CONTINUING

    def test_disc_investing_line_without_continuing_is_marked(self):
        assert ob.ocf_basis_of_period(True, None, 6097.0) == ob.BASIS_CONTINUING_MISSING

    def test_no_line_keeps_total(self):
        assert ob.ocf_basis_of_period(False, None, 100.0) == ob.BASIS_TOTAL
        assert ob.ocf_basis_of_period(False, 101.0, 100.0) == ob.BASIS_TOTAL   # 2%以内は丸め

    def test_continuing_differs_without_line_is_unaligned(self):
        assert ob.ocf_basis_of_period(False, 80.0, 100.0) == ob.BASIS_TOTAL_UNALIGNED


class TestDerivedFacts:
    def test_continuing_value_only_where_the_same_filing_has_the_line(self):
        a = ("A1", "2025-01-01", "2025-12-31")
        b = ("A2", "2024-01-01", "2024-12-31")
        cf = _facts(total=[_f(*a, 6408, "10-K"), _f(*b, 6097, "10-K")],
                    con=[_f(*a, 6075, "10-K"), _f(*b, 5112, "10-K")],
                    disc_inv=[_f(*a, -269, "10-K")])   # A1 の申告だけ投資CFに非継続事業の行がある
        out = ob.with_derived_ocf_basis(cf)
        derived = {f["accn"]: f for f in out["facts"]["us-gaap"][ob.DERIVED_TAG]["units"]["USD"]}
        assert derived["A1"]["val"] == 6075 and derived["A1"]["ocf_basis"] == ob.BASIS_CONTINUING
        assert derived["A2"]["val"] == 6097 and derived["A2"]["ocf_basis"] == ob.BASIS_TOTAL_UNALIGNED
        # 元の company_facts は変えない
        assert ob.DERIVED_TAG not in cf["facts"]["us-gaap"]

    def test_one_derived_fact_per_total_fact_and_no_total_means_no_derived(self):
        cf = _facts(total=[_f("A1", "2025-01-01", "2025-03-31", 10), _f("A2", "2025-01-01", "2025-06-30", 25)])
        out = ob.with_derived_ocf_basis(cf)
        assert len(out["facts"]["us-gaap"][ob.DERIVED_TAG]["units"]["USD"]) == 2
        none = {"facts": {"us-gaap": {}}}
        assert ob.with_derived_ocf_basis(none) is none

    def test_marks_summary(self):
        a = ("A1", "2025-01-01", "2025-12-31")
        cf = _facts(total=[_f(*a, 6408, "10-K")], con=[_f(*a, 6075, "10-K")], disc_inv=[_f(*a, -269, "10-K")])
        assert ob.basis_marks(cf) == {ob.BASIS_CONTINUING: ["2025-12-31"]}

    def test_candidate_is_the_derived_concept_only(self):
        from common.sec_data.tag_definitions import TAG_CANDIDATES
        assert TAG_CANDIDATES["OPERATING_CASH_FLOW"] == (ob.DERIVED_TAG,)


class TestRecastPending:
    def _series(self):
        flow = {k: {"val": 1.0, "quarters_used": 4, "missing": 0}
                for k in ("revenue", "operating_income", "capital_expenditure", "operating_cash_flow", "net_income")}
        flow["FCF"] = {"val": 1.0}
        return [{"ttm_end": "2026-09-30", "flow": dict(flow)}, {"ttm_end": "2025-09-30", "flow": dict(flow)}]

    def test_mixed_point_values_are_missing_and_marked(self):
        s = mark_basis_mix(self._series(), {"mixed_ttm_ends": ["2026-09-30"]})
        p = s[0]
        assert p["basis_mixed"] and p[RECAST_PENDING_MARK]
        for k in ("revenue", "operating_income", "capital_expenditure", "operating_cash_flow"):
            assert p["flow"][k]["val"] is None and p["flow"][k][RECAST_PENDING_MARK]
        assert "FCF" not in p["flow"]
        assert p["flow"]["net_income"]["val"] == 1.0   # 決定の対象外

    def test_other_points_and_no_mix_are_unchanged(self):
        s = mark_basis_mix(self._series(), {"mixed_ttm_ends": ["2026-09-30"]})
        assert s[1]["flow"]["revenue"]["val"] == 1.0 and "basis_mixed" not in s[1]
        t = mark_basis_mix(self._series(), None)
        assert t[0]["flow"]["revenue"]["val"] == 1.0 and "basis_mixed" not in t[0]


class TestContinuingOnlyPeriods:
    """総額のタグが無く継続事業のタグだけを持つ期（RCAT の FY2024 以降）は、継続事業の値で派生を足す（2026-12-26）。
    足さないと営業CFが空欄になり、年次・TTM のFCFが欠ける"""

    def test_continuing_only_period_gets_a_derived_value(self):
        cf = {"facts": {"us-gaap": {ob.CONTINUING_TAG: {"units": {"USD": [_f("A1", "2025-01-01", "2025-12-31", -95781000, "10-K")]}}}}}
        out = ob.with_derived_ocf_basis(cf)
        d = out["facts"]["us-gaap"][ob.DERIVED_TAG]["units"]["USD"]
        assert len(d) == 1 and d[0]["val"] == -95781000 and d[0]["ocf_basis"] == ob.BASIS_CONTINUING_ONLY
        assert ob.basis_marks(cf) == {ob.BASIS_CONTINUING_ONLY: ["2025-12-31"]}

    def test_period_with_a_total_fact_is_not_duplicated(self):
        a = ("A1", "2025-01-01", "2025-12-31")
        cf = _facts(total=[_f(*a, 6408, "10-K")], con=[_f(*a, 6075, "10-K")])
        d = ob.with_derived_ocf_basis(cf)["facts"]["us-gaap"][ob.DERIVED_TAG]["units"]["USD"]
        assert len(d) == 1 and d[0]["val"] == 6408

    def test_neither_tag_means_no_derived(self):
        none = {"facts": {"us-gaap": {}}}
        assert ob.with_derived_ocf_basis(none) is none and ob.basis_marks(none) == {}
