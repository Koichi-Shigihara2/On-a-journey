"""
tests/test_retention_and_fcf_points.py

[[LAYER3-RETENTION-PERIOD-1]]（2026-10-14、Koichi了承）:
- Layer3・normalizedの保持期間は四半期7年・年次8年（TTMの6点目の4四半期に届く最低限6.75年＋提出の遅れの余裕）
- TTMは6点まで作るが（RICE用4点＋FCF用5点の余裕）、FCFの平均・方式・外れ値・CAGRには
  直近の5点（4四半期がそろう点）だけを使う。「5年平均」の名前・年次の経路（5年）・FCFのCAGR（5点）と揃える

実行方法:
    venv/Scripts/python.exe -m pytest tests/test_retention_and_fcf_points.py -v
"""

import os
import sys
from datetime import date, timedelta

_PIPELINE_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "src", "value", "tanuki_valuation"))
if _PIPELINE_DIR not in sys.path:
    sys.path.insert(0, _PIPELINE_DIR)

import data_fetcher as _df  # noqa: E402
from common.sec_data import quarterly as qmod  # noqa: E402
from common.sec_data import ttm_calculator as tc  # noqa: E402


def _rel(days_ago: int) -> str:
    return (date.today() - timedelta(days=days_ago)).isoformat()


def _point(days_ago: int, fcf: float) -> dict:
    full = {"val": 0.0, "quarters_used": 4, "missing": 0}
    return {"ttm_end": _rel(days_ago), "flow": {"operating_cash_flow": dict(full), "capital_expenditure": dict(full),
                                               "FCF": {"val": fcf}}}


def _reader(series):
    r = _df.TTMReader(ticker="TEST", repo_root_path=None)
    r._series = series
    return r


_SIX = [_point(90 + 365 * i, 100.0 - 10 * i) for i in range(6)]  # 100, 90, 80, 70, 60, 50（新しい順）


class TestRetentionPeriod:
    def test_quarterly_7_years_annual_14_years(self):
        # 年数は retention.py で読み手（TTM6点・ROE平均10年・確認済みの0の遡り13年）から導く（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段0・段6）。年次は8→11→14年
        assert qmod._QUARTERLY_YEARS == 7
        assert qmod._ANNUAL_YEARS == 14

    def test_annual_years_cover_the_longest_bounded_reader_and_the_zero_lookup(self):
        from common.sec_data import retention
        assert retention.ANNUAL_YEARS >= retention.ROE_AVG_YEARS + 1
        assert retention.ANNUAL_YEARS >= retention.ZERO_LOOKUP_YEARS + 1

    def test_zero_lookup_years_cover_every_confirmed_zero_in_the_saved_annual_files(self):
        """確認済みの0を遡る読み手（reader._lookup_last_confirmed_zero_year、年数に上限が無い）が探す最も古い年が、保持期間に収まる"""
        import glob, json, os
        from common.sec_data import retention
        data = os.path.join(os.path.dirname(qmod.__file__), "data")
        worst = 0
        for d in glob.glob(os.path.join(data, "*")):
            recs = [json.load(open(p, encoding="utf-8")) for p in sorted(glob.glob(os.path.join(d, "annual_*.json")), reverse=True)]
            if not recs:
                continue
            latest = int(recs[0]["period"])
            for f in ("short_term_investments", "long_term_debt", "short_term_debt"):
                if (recs[0].get("bs") or {}).get(f) is not None:
                    continue
                for r in recs[1:]:
                    v = (r.get("bs") or {}).get(f)
                    if v is not None:
                        if v == 0:
                            worst = max(worst, latest - int(r["period"]))
                        break
        assert worst <= retention.ZERO_LOOKUP_YEARS, worst

    def test_no_saved_annual_file_is_older_than_the_retention(self):
        import glob, os
        from common.sec_data import retention
        data = os.path.join(os.path.dirname(qmod.__file__), "data")
        for d in glob.glob(os.path.join(data, "*")):
            ys = [int(os.path.basename(p)[7:11]) for p in glob.glob(os.path.join(d, "annual_*.json"))]
            if ys:
                assert min(ys) >= max(ys) - retention.ANNUAL_YEARS + 1, d

    def test_layer3_files_skips_years_older_than_the_retention(self, tmp_path, monkeypatch):
        from common.sec_data import layer3_files as lf, retention
        from common.sec_data.fiscal_label import FiscalContext, FiscalLabels
        ends = {y: f"{y}-12-31" for y in (2025, 2025 - retention.ANNUAL_YEARS + 1, 2025 - retention.ANNUAL_YEARS)}
        entries = [{"end": e, "val": 1.0, "first_val": 1.0, "is_annual": True, "is_ytd": False, "accn": "a", "filed": e,
                    "source_tag": "T"} for e in ends.values()]
        store = {"fields": {f: {"category": "flow", "entries": entries} for f in ("revenue", "net_income", "operating_cash_flow", "stock_based_compensation")}}
        labels = FiscalLabels(FiscalContext(12, 12, 31, []), {})
        monkeypatch.setattr(lf, "_splits", lambda t: [])
        n = lf.write_ticker("ZZZ", str(tmp_path), store=store, labels=labels)
        names = sorted(f.name for f in (tmp_path / "ZZZ").iterdir())
        assert names == [f"annual_{2025 - retention.ANNUAL_YEARS + 1}.json", "annual_2025.json"] and n["annual"] == 2

    def test_year_end_balance_sheet_values_keep_the_annual_retention_only_for_the_layer3_annual_store(self):
        old = _rel(365 * 10)
        def e(form):
            return {"end": old, "start": "", "val": 1, "form": form, "fp": "FY", "fy": int(old[:4]), "filed": old, "accn": "x-" + form}
        assert {x["end"] for x in qmod._process_entries([e("10-K")])} == set()          # 保存する Layer3（normalized・ttm）は四半期の保持期間
        qmod.STOCK_ANNUAL_RETENTION = True
        try:
            assert {x["end"] for x in qmod._process_entries([e("10-K")])} == {old}      # 年次の置き換え用は決算期末の値を年次の保持期間まで
            assert {x["end"] for x in qmod._process_entries([e("10-Q")])} == set()      # 10-Q の値は四半期のまま
        finally:
            qmod.STOCK_ANNUAL_RETENTION = False

    def test_process_entries_keeps_6_5_year_old_quarter(self):
        def q(end):
            s = (date.fromisoformat(end) - timedelta(days=90)).isoformat()
            return {"end": end, "start": s, "val": 1, "form": "10-Q", "fp": "Q2", "fy": int(end[:4]),
                    "filed": end, "accn": "x-" + end}
        ends = {e["end"] for e in qmod._process_entries([q(_rel(int(365 * 6.5))), q(_rel(int(365 * 7.5)))])}
        assert _rel(int(365 * 6.5)) in ends
        assert _rel(int(365 * 7.5)) not in ends

    def test_ttm_keeps_six_points(self):
        assert tc.FCF_AVG_POINTS == 5
        import inspect
        assert inspect.signature(tc.calc_ttm_series).parameters["n_periods"].default == 6


class TestFcfFivePoints:
    def test_fcf_series_uses_latest_five_complete_points(self):
        r = _reader(list(_SIX))
        assert r.get_fcf_series() == [100.0, 90.0, 80.0, 70.0, 60.0]
        assert r.get_fcf_dates() == [p["ttm_end"] for p in _SIX[:5]]
        assert r.get_periods() == 5

    def test_sixth_point_is_not_in_average(self):
        vals = _reader(list(_SIX)).get_fcf_series()
        assert 50.0 not in vals
        assert sum(vals) / len(vals) == 80.0

    def test_incomplete_point_is_skipped_before_taking_five(self):
        # 2点目が4四半期そろわない場合は飛ばし、そろう点から5点を取る（6点目が入る）
        series = list(_SIX)
        series[1] = dict(series[1], flow=dict(series[1]["flow"], capital_expenditure={"val": 0.0, "quarters_used": 2}))
        r = _reader(series)
        assert r.get_fcf_series() == [100.0, 80.0, 70.0, 60.0, 50.0]
        assert r.get_periods() == 5

    def test_fewer_than_five_points_are_all_used(self):
        r = _reader(list(_SIX[:4]))
        assert r.get_fcf_series() == [100.0, 90.0, 80.0, 70.0]
        assert r.get_periods() == 4
