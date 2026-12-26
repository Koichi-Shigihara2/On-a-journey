"""
tests/test_basis_generation.py

年次の売上・FCF の点の基準の世代をそろえる（[[ANNUAL-BASIS-GENERATION-1]] 案1、2026-12-26）:
- common/sec_data/basis_generation.py の規則（組み替えの日 R・年次の売上の置き換えと除外・FCF の点の除外・年次 FCF の新基準）
- TTMReader が R より前の申告から来る点を外す
- 実データの GE・APP・WDC・NVT・RCAT・APLD・HON・HWM の振る舞いと、組み替えのない銘柄が変わらないこと
- 理論株価を出さない（FCF の点が足りない）ときの理由の表示

実行方法:
    venv/Scripts/python.exe -m pytest tests/test_basis_generation.py -v
"""

import json
import os
import sys
from datetime import date, timedelta

import pytest

_PIPELINE_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation"))
if _PIPELINE_DIR not in sys.path:
    sys.path.insert(0, _PIPELINE_DIR)
sys.path.insert(0, os.path.normpath(os.path.join(os.path.dirname(__file__), "..")))

import data_fetcher as _df  # noqa: E402
import pipeline as _pl  # noqa: E402
from common.sec_data import basis_generation as bg  # noqa: E402

REPO = os.path.normpath(os.path.join(os.path.dirname(__file__), ".."))


def _q(end, val, filed, first_val=None, first_filed=None, **kw):
    e = {"end": end, "val": val, "filed": filed, "form": "10-Q", "is_annual": False, "is_ytd": False,
         "first_val": val if first_val is None else first_val, "first_filed": first_filed or filed}
    e.update(kw)
    return e


def _a(year, val, filed, first_val=None, first_filed=None):
    return {"end": f"{year}-12-31", "val": val, "filed": filed, "form": "10-K", "is_annual": True, "is_ytd": False,
            "first_val": val if first_val is None else first_val, "first_filed": first_filed or filed}


def _info(recast="2025-02-03", rev=None, ocf=None, capex=None, quarters=None):
    return {"recast_filed": recast,
            "annual": {"Revenue": rev or {}, "OCF": ocf or {}, "CapEx": capex or {}},
            "quarters": quarters or {"Revenue": [], "OCF": [], "CapEx": []}}


class TestRecastDate:
    def test_quarterly_trigger_chain_start(self):
        """四半期のきっかけ（前年同期の組み替え）から、同じ項目の組み替えた申告を CHAIN_GAP_DAYS 以内でさかのぼる"""
        rev = [
            _q("2024-03-31", 100, "2025-05-01", 200, "2024-05-01"),
            _q("2024-06-30", 110, "2025-08-01", 220, "2024-08-01"),
            _q("2025-03-31", 120, "2025-05-01"),
            _q("2025-06-30", 130, "2025-08-01"),
        ]
        assert bg.recast_date({"Revenue": rev}) == "2025-05-01"

    def test_annual_only_restatement_type(self):
        """NVT 型: 四半期のきっかけが無く、年次の売上だけが組み替わった（20%以上）→ その申告から"""
        rev = [_a(2021, 100, "2025-02-18", 200, "2022-02-18"), _a(2022, 150, "2025-02-18", 300, "2023-02-18")]
        assert bg.recast_date({"Revenue": rev}) == "2025-02-18"

    def test_none_without_restatement(self):
        rev = [_a(2021, 100, "2022-02-18"), _a(2022, 110, "2023-02-18", 105, "2023-02-18"),
               _q("2023-03-31", 30, "2023-05-01")]
        assert bg.recast_date({"Revenue": rev}) is None

    def test_small_restatement_is_ignored(self):
        rev = [_a(2021, 100, "2025-02-18", 90, "2022-02-18")]   # 11%
        assert bg.recast_date({"Revenue": rev}) is None


class TestAnnualRevenueSeries:
    def test_replaces_with_after_recast_value_and_drops_before(self):
        info = _info(rev={2021: {"val": 56.0, "filed": "2024-02-02"}, 2022: {"val": 29.0, "filed": "2025-02-03"},
                          2023: {"val": 35.0, "filed": "2026-01-29"}})
        vals, dropped, kept = bg.annual_revenue_series(info, [(2020, 75.0), (2021, 74.0), (2022, 76.0), (2023, 67.0)])
        assert dropped == [2020, 2021]      # 2020 は Layer3 に無い・2021 は R より前の申告
        assert kept == [2022, 2023]
        assert vals == [29.0, 35.0]         # 今の値（古い annual の値 76.0・67.0 でない）

    def test_without_recast_nothing_changes(self):
        vals, dropped, kept = bg.annual_revenue_series(None, [(2020, 1.0), (2021, 2.0)])
        assert vals == [1.0, 2.0] and dropped == [] and kept == [2020, 2021]


class TestTtmPoint:
    def _quarters(self, filed_by_end):
        return [{"end": e, "filed": f} for e, f in sorted(filed_by_end.items())]

    def test_point_with_quarter_filed_before_recast_is_old(self):
        fb = {"2025-03-31": "2025-05-01", "2025-06-30": "2025-08-01", "2025-09-30": "2025-11-01", "2025-12-31": "2026-02-01",
              "2026-03-31": "2026-05-01"}
        q = self._quarters(fb)
        info = _info(recast="2025-08-01", quarters={"Revenue": q, "OCF": q, "CapEx": q})
        assert bg.ttm_point_is_old(info, "2025-12-31") is True      # 4四半期のうち 2025-03-31 は R より前の申告
        assert bg.ttm_point_is_old(info, "2026-03-31") is False     # 2025-06-30 以降の4四半期は R 以降
        assert bg.ttm_point_is_old(None, "2025-12-31") is False

    def test_any_of_revenue_ocf_capex_makes_it_old(self):
        new = self._quarters({f"2025-{m:02d}-28": "2025-12-01" for m in (3, 6, 9, 12)})
        old = self._quarters({"2025-03-28": "2025-01-01", "2025-06-28": "2025-12-01", "2025-09-28": "2025-12-01",
                              "2025-12-28": "2025-12-01"})
        info = _info(recast="2025-06-01", quarters={"Revenue": new, "OCF": new, "CapEx": old})
        assert bg.ttm_point_is_old(info, "2025-12-28") is True


class TestAnnualFcfCurrent:
    def test_only_years_with_ocf_and_capex_after_recast(self):
        info = _info(ocf={2023: {"val": 100.0, "filed": "2026-01-29"}, 2024: {"val": 90.0, "filed": "2026-01-29"},
                          2022: {"val": 80.0, "filed": "2024-02-01"}},
                     capex={2023: {"val": -10.0, "filed": "2026-01-29"}, 2024: {"val": 5.0, "filed": "2025-02-03"},
                            2022: {"val": 8.0, "filed": "2026-01-29"}})
        out = bg.annual_fcf_current(info, [2024, 2023, 2022, 2021])
        # 2024: ocf・capex とも R(2025-02-03) 以降 / 2023: 同 / 2022: ocf が R より前 / 2021: 値なし。FCF＝OCF−|CapEx|（fcf.free_cash_flow）
        assert out == [(2024, 85.0), (2023, 90.0)]


def _pt(days_ago, fcf):
    full = {"val": 0.0, "quarters_used": 4, "missing": 0}
    end = (date.today() - timedelta(days=days_ago)).isoformat()
    return {"ttm_end": end, "flow": {"operating_cash_flow": dict(full), "capital_expenditure": dict(full), "FCF": {"val": fcf}}}


class TestTtmReaderFilter:
    def _reader(self, series, generation):
        r = _df.TTMReader(ticker="TEST", repo_root_path=None, generation=generation)
        r._series = series
        return r

    def test_drops_old_points_and_records_ends(self):
        series = [_pt(90 + 365 * i, 100.0 - 10 * i) for i in range(5)]
        ends = [s["ttm_end"] for s in series]
        old_ends = set(ends[3:])
        gen = {"recast_filed": "x"}
        import common.sec_data.basis_generation as m
        orig = m.ttm_point_is_old
        m.ttm_point_is_old = lambda info, end: end in old_ends
        try:
            r = self._reader(series, gen)
            vals, dates = r._filtered_fcf()
        finally:
            m.ttm_point_is_old = orig
        assert vals == [100.0, 90.0, 80.0] and dates == ends[:3]
        assert r.dropped_fcf_ends == ends[3:]

    def test_without_generation_nothing_dropped(self):
        series = [_pt(90 + 365 * i, 100.0 - 10 * i) for i in range(5)]
        r = self._reader(series, None)
        vals, _dates = r._filtered_fcf()
        assert len(vals) == 5 and r.dropped_fcf_ends == []


class TestPendingLabel:
    def test_withheld_reason_is_shown_not_the_default(self):
        d = {"intrinsic_value_per_share": 12.3, "upside_percent": 5.0}
        bm = {"mixed": True, "pending_label": bg.WITHHOLD_LABEL, "recast_filed": "2025-08-06", "latest_end": "2026-09-30",
              "note": "FCFの点が足りない"}
        _pl.mask_iv_for_pending(d, bm)
        assert d["intrinsic_value_per_share"] is None and d["upside_percent"] is None
        assert d["basis_recast_pending"]["label"] == bg.WITHHOLD_LABEL
        assert d["basis_recast_pending"]["note"] == "FCFの点が足りない"

    def test_default_label_for_mixed_quarters(self):
        d = {"intrinsic_value_per_share": 1.0}
        _pl.mask_iv_for_pending(d, {"mixed": True, "recast_filed": "x", "latest_end": "y", "note": "n"})
        assert d["basis_recast_pending"]["label"] == _pl.BASIS_RECAST_PENDING_LABEL

    def test_screen_shows_generation_and_detail(self):
        html = open(os.path.join(REPO, "docs", "value-monitor", "tanuki_valuation", "stock.html"), encoding="utf-8").read()
        assert "d.basis_generation" in html and "d.basis_mix.detail" in html


# ---------------- 実データ（コミット済みの Layer3・TTM）----------------

def _annual_year_values(t):
    d = os.path.join(REPO, "common", "sec_data", "data", t)
    out = []
    for fn in sorted(os.listdir(d)):
        if fn.startswith("annual_") and fn.endswith(".json") and fn[7:11].isdigit():
            rev = (json.load(open(os.path.join(d, fn), encoding="utf-8")).get("pl") or {}).get("revenue")
            if rev and rev > 0:
                out.append((int(fn[7:11]), float(rev)))
    return out


def _ttm_ends(t, n=5):
    p = os.path.join(REPO, "common", "sec_data", "ttm", f"{t}_ttm_series.json")
    return [s["ttm_end"] for s in json.load(open(p, encoding="utf-8"))["series"][:n]]


@pytest.fixture(scope="module")
def gen():
    return {t: bg.load(t) for t in ("GE", "APP", "WDC", "NVT", "RCAT", "APLD", "HON", "HWM", "AAPL", "MSFT", "KO")}


class TestRealTickers:
    def test_ge_pre_spin_years_dropped_and_values_replaced(self, gen):
        info = gen["GE"]
        vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values("GE"))
        assert 2021 in dropped and 2012 in dropped and {2023, 2024, 2025} <= set(kept)
        assert max(vals) < 60e9            # 分社前（2022年以前の 70〜150B 台）の売上が残らない
        old = [e for e in _ttm_ends("GE") if bg.ttm_point_is_old(info, e)]
        assert "2022-09-30" in old and "2023-09-30" in old

    def test_app_most_ttm_points_are_old(self, gen):
        info = gen["APP"]
        _vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values("APP"))
        assert 2022 in dropped and {2024, 2025} <= set(kept)
        old = [e for e in _ttm_ends("APP") if bg.ttm_point_is_old(info, e)]
        assert len(old) >= 3

    def test_wdc_has_enough_current_annual_fcf(self, gen):
        info = gen["WDC"]
        _vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values("WDC"))
        assert 2022 in dropped and 2025 in kept
        assert len(bg.annual_fcf_current(info, [y for y, _ in _annual_year_values("WDC")][::-1])) >= 3

    def test_nvt_annual_only_type(self, gen):
        info = gen["NVT"]
        assert info is not None
        _vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values("NVT"))
        assert 2021 in dropped and 2025 in kept

    def test_rcat_apld(self, gen):
        for t, old_year in (("RCAT", 2022), ("APLD", 2023)):
            info = gen[t]
            assert info is not None
            _vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values(t))
            assert old_year in dropped and kept, t

    def test_apld_recast_date_is_in_the_past(self, gen):
        """APLD の組み替えの日・きっかけの申告日（2026-10-07 の 10-Q）は今日より前（未来ではない）"""
        assert gen["APLD"]["recast_filed"] <= date.today().isoformat()
        assert gen["APLD"]["recast_filed"] == "2025-10-09"

    def test_hon_all_points_old(self, gen):
        """HON は basis_mix の混在のまま（理論株価なし）。世代の側でも売上・FCF の点はすべて旧ベース"""
        info = gen["HON"]
        assert info is not None
        assert all(bg.ttm_point_is_old(info, e) for e in _ttm_ends("HON"))

    def test_hwm_recast_is_old_and_does_not_touch_recent_years(self, gen):
        info = gen["HWM"]
        assert info is not None and info["recast_filed"] < "2022-01-01"
        _vals, dropped, kept = bg.annual_revenue_series(info, _annual_year_values("HWM"))
        assert max(dropped) <= 2018 and {2022, 2023, 2024, 2025} <= set(kept)
        assert not [e for e in _ttm_ends("HWM") if bg.ttm_point_is_old(info, e)]

    @pytest.mark.parametrize("t", ["AAPL", "MSFT", "KO"])
    def test_no_recast_tickers_are_unchanged(self, gen, t):
        assert gen[t] is None
        yv = _annual_year_values(t)
        vals, dropped, kept = bg.annual_revenue_series(gen[t], yv)
        assert vals == [v for _y, v in yv] and dropped == [] and kept == [y for y, _v in yv]
