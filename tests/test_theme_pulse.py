"""THEME Pulse（src/market/theme/theme_pulse.py）の計算: 週足・テーマになった回・状態・売上の四半期・広がり・候補の記録"""
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
from src.market.theme import theme_pulse as tp  # noqa: E402


def _weeks(n, start=date(2024, 1, 5)):
    return [start + timedelta(weeks=i) for i in range(n)]


def _weekly(prices, start=date(2024, 1, 5)):
    return {d.isocalendar()[:2]: (d.isoformat(), p) for d, p in zip(_weeks(len(prices), start), prices)}


def _bench(n):
    return _weekly([100 * (1.001 ** i) for i in range(n)])


def test_weekly_closes_takes_last_day_of_iso_week_and_skips_missing():
    rows = [{"date": "2026-12-21", "close": 10.0}, {"date": "2026-12-24", "close": 11.0}, {"date": "2026-12-23", "close": None},
            {"date": "2026-12-28", "close": 12.0}]
    w = tp.weekly_closes(rows)
    assert w[(2026, 52)] == ("2026-12-24", 11.0)
    assert w[date(2026, 12, 28).isocalendar()[:2]] == ("2026-12-28", 12.0)


def _theme_members(n, start_up, common=True):
    """start_up 週目から、仲間がそろって市場より強くなる（週+1%＋共通の揺れ）"""
    import math
    out = {}
    for k in range(4):
        p, ps = 100.0, []
        for i in range(n):
            wob = 0.02 * math.sin(i * 1.3) if common else 0.02 * math.sin(i * (1.3 + k))
            drift = 0.01 if i >= start_up else 0.0
            p *= 1 + 0.001 + drift + wob
            ps.append(p)
        out[f"T{k}"] = _weekly(ps)
    return out


def test_theme_forms_after_13_strong_weeks_with_comovement():
    n = 120
    bench = _bench(n)
    weeks = sorted(bench)
    g = tp.group_series(_theme_members(n, 40), bench, weeks)
    eps = tp.episodes(g)
    assert len(eps) == 1
    e = eps[0]
    assert e["formed"] - e["start"] == tp.FORM_WEEKS - 1
    st = tp.state_at(g, eps, n - 1)
    assert st["key"] in ("fit", "late")
    assert st["key"] == "late"   # 半年で市場+50%を超える上げ（週+1%）なので「上がった後」


def test_no_theme_without_comovement():
    n = 120
    bench = _bench(n)
    g = tp.group_series(_theme_members(n, 40, common=False), bench, sorted(bench))
    # そろって動かない（揺れが別々）なら、強くてもテーマにならない
    assert all(c is None or c < tp.CORR_MIN for c in g["C1"][60:]) or not tp.episodes(g)


def test_too_few_members_returns_none():
    n = 60
    bench = _bench(n)
    m = _theme_members(n, 10)
    assert tp.group_series({"A": m["T0"], "B": m["T1"]}, bench, sorted(bench)) is None


def test_quarterly_revenue_derives_q4_from_annual():
    units = [
        {"start": "2025-01-01", "end": "2025-03-31", "val": 10, "filed": "2025-05-01"},
        {"start": "2025-04-01", "end": "2025-06-30", "val": 20, "filed": "2025-08-01"},
        {"start": "2025-07-01", "end": "2025-09-30", "val": 30, "filed": "2025-11-01"},
        {"start": "2025-01-01", "end": "2025-12-31", "val": 100, "filed": "2026-02-01"},
        {"start": "2025-01-01", "end": "2025-06-30", "val": 30, "filed": "2025-08-01"},   # 半年の行は使わない
    ]
    q = tp.quarterly_revenue(units)
    assert q == {"2025Q1": 10, "2025Q2": 20, "2025Q3": 30, "2025Q4": 40}


def test_quarterly_revenue_uses_latest_filing_for_same_period():
    units = [{"start": "2025-01-01", "end": "2025-03-31", "val": 10, "filed": "2025-05-01"},
             {"start": "2025-01-01", "end": "2025-03-31", "val": 12, "filed": "2026-05-01"}]
    assert tp.quarterly_revenue(units)["2025Q1"] == 12


def test_revenue_summary_ttm_growth_and_fast_quarters():
    rev = {"A": {f"{y}Q{q}": (100 if y == 2025 else 70) for y in (2025, 2026) for q in (1, 2, 3, 4)}}
    rev["A"].update({f"2026Q{q}": 100 for q in (1, 2, 3, 4)})
    rev["A"].update({f"2025Q{q}": 70 for q in (1, 2, 3, 4)})
    s = tp.revenue_summary(rev, ["A", "B"])
    assert s["ttm"] == 400
    assert abs(s["growth"] - (400 / 280 - 1)) < 1e-9
    assert s["fast_quarters"] == 4
    assert s["missing"] == ["B"]


def test_spread_needs_two_completed_quarters_up_1_5x():
    ser = {"2025Q1": 10, "2025Q2": 10, "2025Q3": 10, "2025Q4": 10, "2026Q1": 12, "2026Q2": 30, "2026Q3": 40, "2026Q4": 5}
    sp = tp.spread_judgment(ser, date(2026, 12, 24))
    assert sp["on"] is True    # 済んだ直近2四半期（Q2 30件・Q3 40件）がどちらも前年の1.5倍以上・20件以上。途中の Q4 は見ない
    assert sp["last"] == "2026Q3" and sp["partial"] == 5
    ser2 = dict(ser, **{"2026Q2": 14})   # Q2 が20件未満なら広がりなし
    assert tp.spread_judgment(ser2, date(2026, 12, 24))["on"] is False


def test_update_log_replaces_same_week_and_keeps_old():
    c = [{"id": "x", "kind": "theme", "name": "X", "weeks": 3, "ex13": 0.12, "signals": ["a"], "extra": 1}]
    log = tp.update_log({"entries": [{"week": "2026-12-17", "candidates": []}]}, "2026-12-24", c)
    log = tp.update_log(log, "2026-12-24", c)
    assert [e["week"] for e in log["entries"]] == ["2026-12-17", "2026-12-24"]
    assert "extra" not in log["entries"][1]["candidates"][0]


def test_ledger_is_valid_and_fetcher_adds_theme_tickers_to_daily_only():
    led = json.load(open(os.path.join(REPO, "config", "theme_ledger.json"), encoding="utf-8"))
    ids = [t["id"] for t in led["themes"]]
    assert len(ids) == len(set(ids))
    for t in led["themes"]:
        assert t["name"] and t["tickers"] and t["terms"]
        for e in t.get("events", []):
            date.fromisoformat(e["date"])
            assert e["source"].startswith("https://")
    for t, d in led["listed"].items():
        if not t.startswith("_"):
            date.fromisoformat(d)
            assert any(t in th_["tickers"] for th_ in led["themes"]), t
    from common.market_data import fetcher
    th = fetcher.get_theme_tickers()
    assert "RGTI" in th and "OKLO" in th
    src = open(os.path.join(REPO, "common", "market_data", "fetcher.py"), encoding="utf-8").read()
    assert "get_daily_symbol_universe()" in src
    assert "fetch_weekly_attributes(symbols_arg)" in src   # 属性は今までどおり（テーマの仲間は入れない）


def test_workflow_runs_theme_pulse_and_commits_data():
    y = open(os.path.join(REPO, ".github", "workflows", "Market_Data_Weekly_Update.yml"), encoding="utf-8").read()
    assert "python src/market/theme/theme_pulse.py" in y
    assert "git add docs/market-monitor/theme/data/" in y
    assert y.index("theme_pulse.py") < y.index("Commit and push changes")


def test_published_json_shape():
    d = json.load(open(os.path.join(REPO, "docs", "market-monitor", "theme", "data", "theme.json"), encoding="utf-8"))
    assert d["themes"] and "candidates" in d and d["timeline"]["rows"]
    for t in d["themes"]:
        assert t["state"]["key"] in ("fit", "late", "bud", "faded", "none", "na")


def test_drop_before_listing_removes_spac_shell_weeks():
    wk = {"A": {(2022, 1): ("2022-01-07", 10.0), (2022, 2): ("2022-01-14", 10.0), (2022, 3): ("2022-01-21", 14.0)},
          "B": {(2022, 1): ("2022-01-07", 5.0)}}
    out = tp.drop_before_listing(wk, {"_about": "x", "A": "2022-01-12", "Z": "2022-01-01"})
    assert list(out["A"]) == [(2022, 2), (2022, 3)]
    assert out["B"] == wk["B"] and "Z" not in out
    assert list(wk["A"]) == [(2022, 1), (2022, 2), (2022, 3)]   # 元は変えない
