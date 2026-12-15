"""[[MACRO-OUTLOOK-1]] 金利画面の⑥ 物価と雇用の見通し（src/market/rates/macro_outlook.py）: 回帰の欠けた行・止める規則・利下げ条件・利上げ局面でない場合・今日のシナリオ"""
import json
import os
import sys
from datetime import datetime, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
from common.macro_data import reader  # noqa: E402
from src.market.rates import macro_outlook as mo  # noqa: E402
from src.market.rates.rate_turn import add_months, month_range  # noqa: E402


# ── 回帰 ───────────────────────────────────────────────
def test_fit_reversion_exact_and_skips_missing_rows():
    """level(m+1) − level(m) = −0.1·driver(m) の世界。欠けた月（None・NaN）があっても同じ係数"""
    months = month_range("1990-01", "1995-12")
    level, x = {}, 3.0
    for m in months:
        level[m] = x
        x = x - 0.1 * (x - 2)
    driver = {m: v - 2 for m, v in level.items()}
    want = mo.fit_reversion(level, driver, 1, start="1990-01")
    assert want == pytest.approx(-0.1)
    level2 = dict(level)
    del level2["1992-05"]                       # 2025-10 の失業率のような欠け
    level2["1993-03"] = float("nan")
    assert mo.fit_reversion(level2, driver, 1, start="1990-01") == pytest.approx(-0.1)


def test_reversion_path_starts_from_last_value():
    months = month_range("1990-01", "1999-12")
    level = {m: 2 + (0.5 if i % 24 < 12 else -0.5) for i, m in enumerate(months)}
    driver = {m: v - 2 for m, v in level.items()}
    out = mo.reversion_path(level, driver, "1999-12", horizon=3)
    assert set(out["path"]) == {"2000-01", "2000-02", "2000-03"}
    for h, m in enumerate(("2000-01", "2000-02", "2000-03"), 1):
        assert out["path"][m] == pytest.approx(level["1999-12"] + out["coefs"][h] * driver["1999-12"])


# ── 止める規則 ─────────────────────────────────────────────
def test_stop_rule_on_synthetic_path():
    """物価 3.0% で一定、その後 2.5% へ下がる。FF 4.0%・しきい値 1.4 → 実質金利が足りる会合まで上げ、6か月変化 ≦ 0.1 で止まる"""
    p = {m: 3.0 for m in month_range("2026-01", "2027-03")}
    p.update({m: 2.5 for m in month_range("2027-04", "2029-12")})
    sim = mo.simulate(p, 4.0, 4.25, "2026-12", 3, 1.4, "2029-12")
    # 2027-03: p(01)=3.0 → rr 1.0 < 1.4 → 上げる。2027-06: p(04)=2.5 → rr 1.75 ≧ 1.4、6か月変化 −0.5 → 止める
    assert sim["hikes"] == ["2027-03"]
    assert sim["peak_upper"] == pytest.approx(4.5)
    assert sim["stop"]["month"] == "2027-06"


def test_stop_rule_needs_inflation_not_rising():
    """実質金利は足りても、物価の6か月変化が +0.1 を超える間は止めない"""
    months = month_range("2026-01", "2029-12")
    p = {m: 1.0 + 0.05 * i for i, m in enumerate(months)}       # 月 +0.05 → 6か月で +0.3
    sim = mo.simulate(p, 5.0, 5.25, "2026-12", 3, 1.0, "2027-12")
    assert sim["stop"] is None and sim["count"] == 4


def test_cut_month_condition():
    months = month_range("2027-01", "2028-12")
    p = {m: 3.0 for m in month_range("2026-01", "2027-06")}
    p.update({m: 2.4 for m in month_range("2027-07", "2028-12")})
    ff = {m: 4.5 for m in months}
    # 2027-09: p(07)=2.4 → 4.5−2.4=2.1 ≧ 2、p(07)−p(01)=−0.6 < 0
    assert mo.cut_month(ff, p, months)["month"] == "2027-09"
    assert mo.cut_month({m: 4.3 for m in months}, p, months) is None


def test_hike_effect_shape():
    assert mo.hike_effect(-1) == 0
    assert mo.hike_effect(6) == pytest.approx(0.25 * -0.025 * 0.5)
    assert mo.hike_effect(24) == pytest.approx(0.25 * -0.035)


# ── 利上げ局面かどうか ──────────────────────────────────────
def _rec(pairs):
    return [{"as_of": d, "value": v} for d, v in pairs]


def test_no_hiking_stance_when_last_change_is_cut():
    ch = mo.target_changes(_rec([("2025-01-01", 4.5), ("2025-09-18", 4.25), ("2025-12-11", 3.75)]))
    assert mo.hiking_cycle(ch, "2026-03-01") is None


def test_hiking_cycle_pace_and_staleness():
    ch = mo.target_changes(_rec([("2025-01-01", 3.75), ("2026-09-17", 4.0), ("2026-12-10", 4.25)]))
    c = mo.hiking_cycle(ch, "2026-12-15")
    assert c["pace"] == 3 and c["last_month"] == "2026-12" and len(c["hikes"]) == 2
    one = mo.hiking_cycle(mo.target_changes(_rec([("2026-01-01", 3.75), ("2026-12-10", 4.0)])), "2026-12-15")
    assert one["pace"] == mo.DEFAULT_PACE
    assert mo.hiking_cycle(ch, "2028-06-01") is None              # 18か月動かなければ局面ではない


def test_history_changes_lists_only_differences():
    e = [{"date": "2026-12-15", "hiking": True, "hikes": {"low": 1, "mid": 2, "high": 4}, "cut_month": {"low": None, "mid": "2028-12", "high": "2027-12"}},
         {"date": "2026-12-16", "hiking": True, "hikes": {"low": 1, "mid": 2, "high": 4}, "cut_month": {"low": None, "mid": "2028-12", "high": "2027-12"}},
         {"date": "2027-01-10", "hiking": True, "hikes": {"low": 1, "mid": 1, "high": 4}, "cut_month": {"low": None, "mid": "2028-09", "high": "2027-12"}}]
    ch = mo.history_changes(e)
    assert [(x["kind"], x["scenario"], x["from"], x["to"]) for x in ch] == [("hikes", "mid", 2, 1), ("cut_month", "mid", "2028-12", "2028-09")]
    h = mo.update_history({"entries": e[:1]}, {**e[0], "hikes": {"low": 0, "mid": 0, "high": 0}})
    assert len(h["entries"]) == 1 and h["entries"][0]["hikes"]["mid"] == 0


# ── 保存した系列での今日のシナリオ（2026-12-15 の設計の参照値。後の改定で動く分の幅を持たせる） ──
@pytest.fixture(scope="module")
def stored():
    return {k: reader.get_series(k) for k in mo.SERIES}


def test_build_today_matches_reference(stored):
    out = mo.build(stored, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    json.dumps(out, allow_nan=False)
    assert out["hiking"] is True
    sc = {x["key"]: x for x in out["scenarios"]}
    for key, n, peak in (("low", 1, 4.50), ("mid", 2, 4.75), ("high", 4, 5.25)):
        assert abs(sc[key]["count"] - n) <= 1, key
        assert sc[key]["peak_upper"] == pytest.approx(peak, abs=0.25 + 1e-9), key
    assert sc["mid"]["core_pce"]["2027-10"] == pytest.approx(2.95, abs=0.05)
    assert sc["mid"]["core_pce"]["2028-10"] == pytest.approx(2.64, abs=0.05)
    assert sc["mid"]["cut"] and "2028-06" <= sc["mid"]["cut"]["month"] <= "2029-06"
    r = out["unemployment"]["risk"]
    assert r["all"]["m12"]["rate"] == pytest.approx(23, abs=3)
    assert r["type"]["m12"]["rate"] == pytest.approx(8, abs=4)
    assert len(out["pce_chart"]["months"]) == len(out["pce_chart"]["forecast"]) == len(out["pce_chart"]["band"])


def test_build_without_hiking_stance(stored):
    s = dict(stored)
    s["DFEDTARU"] = stored["DFEDTARU"] + [{"as_of": "2026-12-14", "value": 4.0}]     # 架空の利下げ
    out = mo.build(s, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    assert out["hiking"] is False
    assert [x["key"] for x in out["scenarios"]] == ["hold"]
    assert mo.history_entry(out)["hikes"] == {}
