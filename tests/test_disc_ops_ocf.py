"""営業CFに売却・分社の事業を含む点の印（common/sec_data/disc_ops_ocf.py、[[ANNUAL-BASIS-GENERATION-1]] 案B、2026-12-26）。

規則は1か所: 非継続事業の純損益があり同じ申告に非継続事業のキャッシュフローの行が無い期を、計算に使う点の窓と日数で按分して測り、
1点でも 5% 以上なら印。値（理論株価・判定・スコア）は変えない。
"""
from common.sec_data import disc_ops_ocf as d


def _f(start, end, val, form="10-K", accn="A1", filed="2026-01-01"):
    return {"start": start, "end": end, "val": val, "form": form, "accn": accn, "filed": filed}


def _facts(ni=(), disc_rev=(), rev=(), ocf=(), disc_cf=()):
    g = {}
    if ni:
        g[d.NI_TAGS[0]] = {"units": {"USD": list(ni)}}
    if disc_rev:
        g[d.DISC_REVENUE_TAGS[0]] = {"units": {"USD": list(disc_rev)}}
    if rev:
        g["Revenues"] = {"units": {"USD": list(rev)}}
    if ocf:
        g[d.OCF_TAG] = {"units": {"USD": list(ocf)}}
    if disc_cf:
        g[d.DISC_CF_TAGS[0]] = {"units": {"USD": list(disc_cf)}}
    return {"facts": {"us-gaap": g}}


Y = ("2025-01-01", "2025-12-31")


def test_flagged_when_disc_revenue_share_is_5pct_or_more():
    cf = _facts(ni=[_f(*Y, -10)], disc_rev=[_f(*Y, 100)], rev=[_f(*Y, 900)])
    r = d.measure(cf, "X", ["2025-12-31"])
    assert r["flagged_points"] == ["2025-12-31"]
    assert r["points"][0]["basis"] == "revenue" and abs(r["points"][0]["share"] - 0.10) < 0.005


def test_not_flagged_below_threshold():
    cf = _facts(ni=[_f(*Y, -1)], disc_rev=[_f(*Y, 20)], rev=[_f(*Y, 980)])
    assert d.measure(cf, "X", ["2025-12-31"]) is None


def test_period_not_overlapping_the_window_is_ignored():
    cf = _facts(ni=[_f("2021-01-01", "2021-10-29", 765)], disc_rev=[_f("2021-01-01", "2021-10-29", 9000)],
                rev=[_f("2021-01-01", "2021-12-31", 10000), _f("2022-01-01", "2022-12-31", 10000)])
    assert d.measure(cf, "X", ["2022-10-28"]) is None       # 窓 (2021-10-28, 2022-10-28] は分社の翌日から始まる
    assert d.measure(cf, "X", ["2021-12-31"]) is not None


def test_period_with_disc_cash_flow_row_is_excluded():
    # 同じ申告に非継続事業の営業CF・投資CFの行がある期は、営業CFが継続事業の値なので対象外
    cf = _facts(ni=[_f(*Y, -10, accn="A9")], disc_rev=[_f(*Y, 100, accn="A9")], rev=[_f(*Y, 900)],
                disc_cf=[_f(*Y, -3, accn="A9")])
    assert d.measure(cf, "X", ["2025-12-31"]) is None


def test_superseded_annual_zero_hides_older_quarterly_values():
    # 組み替えで 0 に直された年（最新の10-K）の古い10-Qの累計を拾わない（APLD の FY2024・FY2025）
    cf = _facts(ni=[_f(*Y, 0, accn="A2", filed="2026-07-01"),
                    _f("2025-01-01", "2025-09-30", -72, form="10-Q", accn="A1", filed="2025-10-30")],
                rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
    assert d.disc_periods(cf, "X") == []


def test_active_end_is_the_first_quarter_where_the_ytd_value_equals_the_annual_value():
    cf = _facts(ni=[_f(*Y, -10, accn="A2"), _f("2025-01-01", "2025-06-30", -4, form="10-Q", accn="Q2"),
                    _f("2025-01-01", "2025-09-30", -10, form="10-Q", accn="Q3")])
    assert d.disc_periods(cf, "X")[0]["active_end"] == "2025-09-30"


def test_falls_back_to_net_income_over_ocf_when_revenue_is_unknown():
    cf = _facts(ni=[_f(*Y, -20)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
    r = d.measure(cf, "X", ["2025-12-31"])
    assert r["points"][0]["basis"] == "net_income" and abs(r["points"][0]["share"] - 0.20) < 0.005


def test_gain_on_disposal_net_of_tax_is_removed_from_net_income_in_the_fallback():
    def cf(gain):
        c = _facts(ni=[_f(*Y, 800)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
        c["facts"]["us-gaap"][d.GAIN_NET_TAG] = {"units": {"USD": [_f(*Y, gain)]}}
        return c
    assert d.measure(cf(799), "X", ["2025-12-31"]) is None                 # 800-799=1 → 1%
    r = d.measure(cf(790), "X", ["2025-12-31"])                            # 800-790=10 → 10%
    assert r["points"][0]["basis"] == "net_income" and abs(r["points"][0]["share"] - 0.10) < 0.005


def test_year_dates_resolve_to_the_fiscal_year_end():
    cf = _facts(ni=[_f(*Y, -10)], disc_rev=[_f(*Y, 100)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 50)])
    r = d.measure(cf, "X", ["2025"])
    assert r["flagged_points"] == ["2025-12-31"]


def test_text_revenue_config_is_used_when_the_tag_is_missing(monkeypatch):
    monkeypatch.setattr(d, "_text_revenue", lambda t: {Y: {"revenue": 100, "source": "10-K 注記"}})
    cf = _facts(ni=[_f(*Y, -10)], rev=[_f(*Y, 900)])
    r = d.measure(cf, "X", ["2025-12-31"])
    assert r["points"][0]["basis"] == "revenue" and r["points"][0]["periods"][0]["revenue_source"] == "10-K 注記"
