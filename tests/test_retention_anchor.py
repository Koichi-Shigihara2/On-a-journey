"""保持期間の起点（[[LAYER3-RETENTION-ANCHOR-1]]、2026-12-27）。

起点 = その銘柄の company_facts の 10-K・10-Q の報告期末のうち最新の日（銘柄ごとに1つ。dei と提出日より後の期末は使わない）。
日付（今日）が進んでも、同じ company_facts から同じ値ができる。新しい決算が入ったときだけ範囲が動く。
"""
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys

import pytest

from common.sec_data import retention
from common.sec_data.quarterly import _process_entries, build_raw_table
from common.sec_data.retention import RetentionAnchorError, anchor_scope, cutoffs, retention_anchor

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _row(end, form="10-Q", filed=None, start=None):
    f = filed or (dt.date.fromisoformat(end) + dt.timedelta(days=30)).isoformat()
    return {"start": start or (dt.date.fromisoformat(end) - dt.timedelta(days=89)).isoformat(), "end": end, "val": 100.0,
            "form": form, "fp": "Q1", "fy": int(end[:4]), "filed": f, "accn": f"acc-{end}"}


def _cf(rows, extra=None):
    facts = {"us-gaap": {"Revenues": {"units": {"USD": rows}}}}
    facts.update(extra or {})
    return {"facts": facts}


class TestAnchorRule:
    def test_latest_10k_10q_period_end(self):
        assert retention_anchor(_cf([_row("2026-03-31"), _row("2026-06-30"), _row("2025-12-31", "10-K")])) == "2026-06-30"

    def test_one_anchor_per_ticker_not_per_tag(self):
        """止まったタグの古い値ではなく、銘柄の中で一番新しい期末"""
        cf = _cf([_row("2022-03-31")])
        cf["facts"]["us-gaap"]["Other"] = {"units": {"USD": [_row("2026-09-30")]}}
        assert retention_anchor(cf) == "2026-09-30"

    def test_cover_date_dei_is_not_used(self):
        cf = _cf([_row("2026-09-30")], extra={"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [_row("2026-10-23", "10-Q")]}}}})
        assert retention_anchor(cf) == "2026-09-30"

    def test_period_end_after_filing_date_is_not_used(self):
        assert retention_anchor(_cf([_row("2026-09-30"), _row("2030-12-31", "10-K", filed="2026-11-01")])) == "2026-09-30"

    def test_other_forms_are_not_used(self):
        assert retention_anchor(_cf([_row("2026-03-31"), _row("2026-09-30", "8-K")])) == "2026-03-31"

    def test_10k_amendment_counts_as_10k(self):
        assert retention_anchor(_cf([_row("2026-03-31"), _row("2026-06-30", "10-K/A")])) == "2026-06-30"

    def test_no_filing_is_an_error_not_today(self):
        with pytest.raises(RetentionAnchorError):
            retention_anchor(_cf([_row("2026-09-30", "8-K")]))
        with pytest.raises(RetentionAnchorError):
            retention_anchor({})

    def test_years_are_unchanged_and_cutoffs_count_from_anchor(self):
        assert (retention.QUARTERLY_YEARS, retention.ANNUAL_YEARS) == (7, 14)
        q, a = cutoffs("2026-09-30", 7, 14)
        assert q == (dt.date(2026, 9, 30) - dt.timedelta(days=7 * 365)).isoformat()
        assert a == (dt.date(2026, 9, 30) - dt.timedelta(days=14 * 365)).isoformat()


@pytest.mark.no_default_anchor
class TestNoSilentFallbackToToday:
    def test_process_entries_without_anchor_is_an_error(self):
        with pytest.raises(RetentionAnchorError):
            _process_entries([_row("2026-03-31")])

    def test_build_raw_table_without_filings_is_an_error(self):
        with pytest.raises(RetentionAnchorError):
            build_raw_table("ZZZ", _cf([_row("2026-03-31", "8-K")]))

    def test_unbounded_selection_needs_no_anchor(self):
        """earliest_filed_by_period は期間で切らない（100年）ので、起点が要らない"""
        assert len(_process_entries([_row("2001-03-31")], 100, 100)) == 1


def _quarters(first_year, last_end):
    out, y, m = [], first_year, 3
    while True:
        end = dt.date(y, m, 1) + dt.timedelta(days=31)  # 暫定。月末に直す
        end = (dt.date(y + (m // 12), (m % 12) + 1, 1) - dt.timedelta(days=1))
        if end.isoformat() > last_end:
            return out
        out.append(_row(end.isoformat()))
        m += 3
        if m > 12:
            m, y = 3, y + 1


def _oldest_quarter_end(cf):
    fields = build_raw_table("TEST", cf)["fields"]["Revenue"]
    return min(e["end"] for e in fields if not e.get("is_annual"))


class TestRangeMovesOnlyWithNewFilings:
    def test_range_is_counted_from_the_latest_period_end(self):
        cf = _cf(_quarters(2014, "2026-09-30"))
        oldest = _oldest_quarter_end(cf)
        cut = cutoffs("2026-09-30", retention.QUARTERLY_YEARS, retention.ANNUAL_YEARS)[0]
        assert oldest >= cut and dt.date.fromisoformat(oldest) - dt.timedelta(days=100) < dt.date.fromisoformat(cut)

    def test_new_quarter_moves_the_range_one_quarter(self):
        before = _oldest_quarter_end(_cf(_quarters(2014, "2026-09-30")))
        after = _oldest_quarter_end(_cf(_quarters(2014, "2026-12-31")))
        assert after > before and (dt.date.fromisoformat(after) - dt.date.fromisoformat(before)).days in range(88, 93)

    def test_same_facts_same_result(self):
        cf = _cf(_quarters(2014, "2026-09-30"))
        assert build_raw_table("TEST", cf)["fields"] == build_raw_table("TEST", cf)["fields"]


_PROBE = r"""
import datetime, hashlib, json, sys
class _FakeDate(datetime.date):
    @classmethod
    def today(cls):
        return cls.fromisoformat(sys.argv[1])
datetime.date = _FakeDate          # 以後の `from datetime import date` は偽の今日を見る
sys.path.insert(0, sys.argv[3])
from common.sec_data.layer3_builder import build_ticker_store
from common.sec_data.quarterly import build_raw_table
from common.sec_data.fetcher import load_company_facts
t = sys.argv[2]
assert datetime.date.today().isoformat() == sys.argv[1]
raw = build_raw_table(t, load_company_facts(t)); raw.pop("generated_at", None)
st = build_ticker_store(t); st.pop("generated_at", None)
print(hashlib.sha256(json.dumps([raw, st], sort_keys=True, default=str).encode()).hexdigest())
"""


class TestDateIndependence:
    """日付を進めても同じ company_facts から同じ値ができる（別プロセス。同じプロセスだとキャッシュで差が出ない）"""

    DATES = ["2026-12-27", "2027-03-31", "2027-04-01", "2027-06-30", "2027-07-01", "2027-12-31", "2028-01-01"]

    @pytest.mark.parametrize("ticker", ["AAPL"])
    def test_real_ticker_same_output_for_every_date(self, ticker):
        if not os.path.exists(os.path.join(REPO, "common", "sec_data", "data", ticker, "company_facts.json")):
            pytest.skip("company_facts.json が無い")
        env = dict(os.environ, PYTHONUTF8="1")
        hashes = {}
        for d in self.DATES:
            r = subprocess.run([sys.executable, "-c", _PROBE, d, ticker, REPO], capture_output=True, text=True, env=env, cwd=REPO)
            assert r.returncode == 0, r.stderr[-800:]
            hashes[d] = r.stdout.strip().splitlines()[-1]
        assert len(set(hashes.values())) == 1, hashes
