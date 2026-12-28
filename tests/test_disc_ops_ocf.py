"""営業CFに売却・分社の事業を含む点の判定（common/sec_data/disc_ops_ocf.py、[[ANNUAL-BASIS-GENERATION-1]] 案1、2026-12-28）。

規則は1か所: 非継続事業の純損益があり同じ申告に非継続事業のキャッシュフローの行が無い期を、計算に使う点の窓と日数で按分して測り、
5% 以上の点は FCF の計算から外して印を出す。
"""
import json

import pytest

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
    r = d.measure(cf, ["2025-12-31"])
    assert list(r) == ["2025-12-31"]
    assert r["2025-12-31"]["basis"] == "revenue" and abs(r["2025-12-31"]["share"] - 0.10) < 0.005


def test_not_flagged_below_threshold():
    cf = _facts(ni=[_f(*Y, -1)], disc_rev=[_f(*Y, 20)], rev=[_f(*Y, 980)])
    assert d.measure(cf, ["2025-12-31"]) == {}


def test_period_not_overlapping_the_window_is_ignored():
    cf = _facts(ni=[_f("2021-01-01", "2021-10-29", 765)], disc_rev=[_f("2021-01-01", "2021-10-29", 9000)],
                rev=[_f("2021-01-01", "2021-12-31", 10000), _f("2022-01-01", "2022-12-31", 10000)])
    assert d.measure(cf, ["2022-10-28"]) == {}       # 窓 (2021-10-28, 2022-10-28] は分社の翌日から始まる
    assert d.measure(cf, ["2021-12-31"]) != {}


def test_period_with_disc_cash_flow_row_is_excluded():
    # 同じ申告に非継続事業の営業CF・投資CFの行がある期は、営業CFが継続事業の値なので対象外
    cf = _facts(ni=[_f(*Y, -10, accn="A9")], disc_rev=[_f(*Y, 100, accn="A9")], rev=[_f(*Y, 900)],
                disc_cf=[_f(*Y, -3, accn="A9")])
    assert d.measure(cf, ["2025-12-31"]) == {}


def test_superseded_annual_zero_hides_older_quarterly_values():
    # 組み替えで 0 に直された年（最新の10-K）の古い10-Qの累計を拾わない（APLD の FY2024・FY2025）
    cf = _facts(ni=[_f(*Y, 0, accn="A2", filed="2026-07-01"),
                    _f("2025-01-01", "2025-09-30", -72, form="10-Q", accn="A1", filed="2025-10-30")],
                rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
    assert d.disc_periods(cf) == []


def test_active_end_is_the_first_quarter_where_the_ytd_value_equals_the_annual_value():
    cf = _facts(ni=[_f(*Y, -10, accn="A2"), _f("2025-01-01", "2025-06-30", -4, form="10-Q", accn="Q2"),
                    _f("2025-01-01", "2025-09-30", -10, form="10-Q", accn="Q3")])
    assert d.disc_periods(cf)[0]["active_end"] == "2025-09-30"


def test_falls_back_to_net_income_over_ocf_when_revenue_is_unknown():
    cf = _facts(ni=[_f(*Y, -20)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
    r = d.measure(cf, ["2025-12-31"])
    assert r["2025-12-31"]["basis"] == "net_income" and abs(r["2025-12-31"]["share"] - 0.20) < 0.005


def test_gain_on_disposal_net_of_tax_is_removed_from_net_income_in_the_fallback():
    def cf(gain):
        c = _facts(ni=[_f(*Y, 800)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 100)])
        c["facts"]["us-gaap"][d.GAIN_NET_TAG] = {"units": {"USD": [_f(*Y, gain)]}}
        return c
    assert d.measure(cf(799), ["2025-12-31"]) == {}                 # 800-799=1 → 1%
    r = d.measure(cf(790), ["2025-12-31"])                            # 800-790=10 → 10%
    assert r["2025-12-31"]["basis"] == "net_income" and abs(r["2025-12-31"]["share"] - 0.10) < 0.005


def test_year_dates_resolve_to_the_fiscal_year_end():
    cf = _facts(ni=[_f(*Y, -10)], disc_rev=[_f(*Y, 100)], rev=[_f(*Y, 900)], ocf=[_f(*Y, 50)])
    r = d.measure(cf, ["2025"])
    assert r["2025"]["date"] == "2025-12-31"      # 渡した値（年）で引け、明細の日付は期末


def _restated(first, latest):
    return [_f(*Y, first, accn="A0", filed="2026-01-01"), _f(*Y, latest, accn="A1", filed="2027-01-01")]


def test_revenue_restated_downward_is_the_discontinued_revenue():
    cf = _facts(ni=[_f(*Y, -1)], rev=_restated(1000, 600), ocf=[_f(*Y, 1000)])
    p = d.measure(cf, ["2025-12-31"])["2025-12-31"]
    assert p["basis"] == "revenue" and abs(p["share"] - 0.40) < 0.005


def test_xbrl_disc_revenue_wins_over_the_restatement_difference():
    cf = _facts(ni=[_f(*Y, -1)], disc_rev=[_f(*Y, 200)], rev=_restated(1000, 600))
    assert abs(d.measure(cf, ["2025-12-31"])["2025-12-31"]["share"] - 200 / 800) < 0.005


def test_revenue_restated_upward_is_not_used():
    cf = _facts(ni=[_f(*Y, -1)], rev=_restated(600, 1000), ocf=[_f(*Y, 1000)])
    assert d.disc_periods(cf)[0]["revenue"] is None
    assert d.measure(cf, ["2025-12-31"]) == {}      # 純損益÷営業CF 0.1%


def test_restatement_without_a_discontinued_period_is_ignored():
    assert d.measure(_facts(rev=_restated(1000, 600)), ["2025-12-31"]) == {}


def test_summary_marks_the_points_as_excluded():
    cf = _facts(ni=[_f(*Y, -10)], disc_rev=[_f(*Y, 100)], rev=[_f(*Y, 900)])
    s = d.summary(list(d.measure(cf, ["2025-12-31"]).values()))
    assert s["excluded"] is True and s["flagged_points"] == ["2025-12-31"] and s["threshold"] == d.THRESHOLD
    assert d.summary([]) is None


# ── 実データ（過去の年度の値。2026-12-28 に確かめた期待値）──
def _real(ticker):
    p = d.DATA / ticker / "company_facts.json"
    if not p.exists():
        pytest.skip(f"{ticker} の company_facts が無い")
    return json.loads(p.read_text(encoding="utf-8"))


@pytest.mark.parametrize("ticker,date,share", [
    ("APP", "2023-12-31", 0.439), ("APP", "2024-12-31", 0.315),
    ("WDC", "2023-06-30", 0.492), ("WDC", "2024-06-28", 0.514),
    ("SNPS", "2022-10-31", 0.092), ("SNPS", "2023-10-31", 0.090),
    ("JNJ", "2022-01-02", 0.160), ("JNJ", "2023-01-01", 0.157),
])
def test_real_annual_shares(ticker, date, share):
    cf = _real(ticker)
    # 期の割合（非継続事業の売上 ÷（連結＋非継続））
    p = next(p for p in d.disc_periods(cf) if p["end"] == date)
    cont = p["continuing_revenue"]
    if cont is None:        # XBRL の非継続事業の売上の期（JNJ）は、連結は最新の申告の値
        cont = {(f["start"], f["end"]): f["val"] for f in d._latest(d._facts(cf["facts"]["us-gaap"], d.REVENUE_TAGS[1:2])).values()}[(p["start"], p["end"])]
    assert abs(p["revenue"] / (cont + p["revenue"]) - share) < 0.0006
    # その年の点も対象（点の窓は365日なので、52週の年度は前年度の1日が入り、わずかに小さくなる。WDC FY2023 は 49.0%）
    assert abs(d.measure(cf, [date])[date]["share"] - share) < 0.003


@pytest.mark.parametrize("ticker", ["AMD", "AVGO", "MELI"])
def test_real_tickers_keep_all_points(ticker):
    p = d.DATA.parent / "ttm" / f"{ticker}_ttm_series.json"
    ends = [s["ttm_end"] for s in json.loads(p.read_text(encoding="utf-8"))["series"][:5]]
    assert d.measure(_real(ticker), ends + ["2022", "2023", "2024", "2025"]) == {}


def test_no_hand_written_revenue_config():
    assert not (d.ROOT / "config" / "disc_ops_revenue_text.json").exists()


@pytest.mark.parametrize("year", ["2024", 2024])
def test_annual_years_are_excluded_whatever_their_type(year):
    import sys
    sys.path.insert(0, str(d.ROOT / "src" / "value" / "tanuki_valuation"))      # test_basis_generation.py と同じ読み方
    from data_fetcher import _without_disc_years
    assert _without_disc_years([(year, 1.0), (2025, 2.0)], {"2024": {}}) == [(2025, 2.0)]
