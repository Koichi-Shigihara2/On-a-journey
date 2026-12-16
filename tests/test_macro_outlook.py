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
    tl = out["timeline"]
    mid = dict(zip(tl["months"], sc["mid"]["series"]["core_pce"]))
    assert mid["2027-10"] == pytest.approx(2.95, abs=0.05)
    assert mid["2028-10"] == pytest.approx(2.64, abs=0.05)
    assert sc["mid"]["cut"] and "2028-06" <= sc["mid"]["cut"]["month"] <= "2029-06"
    r = out["unemployment"]["risk"]
    assert r["all"]["m12"]["rate"] == pytest.approx(23, abs=3)
    assert r["type"]["m12"]["rate"] == pytest.approx(8, abs=4)
    rows = {r["year"]: r for r in sc["mid"]["table"]}
    assert set(rows) == {2027, 2028, 2029}
    assert rows[2029]["unemp"] == pytest.approx(4.43, abs=0.1)
    assert rows[2028]["real_rate"] == pytest.approx(2.01, abs=0.1)


def test_timeline_schema(stored):
    """1本の月の軸（36か月前〜36か月先）に、シナリオごとの4本と、帯・SEP・出来事の月がそろう"""
    out = mo.build(stored, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    tl = out["timeline"]
    n = len(tl["months"])
    assert tl["months"][0] == "2023-12" and tl["months"][-1] == "2029-12" and n == 73
    assert tl["today"] == "2026-12" and tl["actual_end"] == {"core_pce": "2026-10", "unemp": "2026-11", "ff": "2026-12"}
    assert len(tl["natural"]) == len(tl["bands"]["core_pce"]) == len(tl["bands"]["unemp"]) == n
    for x in out["scenarios"]:
        assert set(x["series"]) == {"ff_upper", "core_pce", "unemp", "real_rate"}
        assert all(len(v) == n for v in x["series"].values())
        # 予想の部分は最後の月まで埋まっている
        assert all(v[-1] is not None for v in x["series"].values())
        assert set(x["events"]) == {"last_hike", "stop", "pce_turn", "cut"}
        assert [r["month"] for r in x["table"]] == ["2027-12", "2028-12", "2029-12"]
    for k in ("core_pce", "unemp", "ff"):
        assert tl["sep"][k] and all(tl["months"][0] <= p["month"] <= tl["months"][-1] for p in tl["sep"][k])
    i = tl["months"].index("2027-11")              # 失業率は 2026-11 から12か月先 → 幅 1.0
    assert tl["bands"]["unemp"][i] == pytest.approx(1.0)
    assert tl["bands"]["unemp"][tl["months"].index("2026-11")] is None


def test_real_rate_is_ff_minus_lagged_pce(stored):
    out = mo.build(stored, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    tl = out["timeline"]
    for x in out["scenarios"]:
        S = x["series"]
        for k in range(30, len(tl["months"])):
            m = tl["months"][k]
            if m <= tl["today"]:
                continue
            ff = out["inputs"]["ff_effective"]["value"] + mo.STEP * sum(1 for h in x["hikes"] if h <= m)
            assert S["real_rate"][k] == pytest.approx(ff - S["core_pce"][k - 2], abs=2e-3), (x["key"], m)


# ── 失業率の道筋 ─────────────────────────────────────────────
def test_unemployment_path_moves_against_gap_sign():
    """失業率が自然失業率より低い（gap<0）なら予想は上がり、高い（gap>0）なら下がる"""
    months = month_range("1990-01", "2009-12")
    nat = 5.0
    u, x = {}, 6.0
    for i, m in enumerate(months):
        u[m] = x
        x = x - 0.05 * (x - nat) + (0.6 if i % 60 == 0 else 0.0) - (0.6 if i % 60 == 30 else 0.0)
    for last, val in (("2009-12", 4.0), ("2009-11", 6.5)):
        uu = dict(u)
        uu[last] = val
        gap = {m: v - nat for m, v in uu.items()}
        path = mo.reversion_path(uu, gap, last, horizon=24)["path"]
        assert all(c < 0 for c in mo.reversion_path(uu, gap, last, horizon=24)["coefs"].values())
        for m, v in path.items():
            assert (v - val) * gap[last] <= 1e-12, (last, m)


def test_unemployment_hike_effect_is_nonnegative_ramp():
    assert mo.u_hike_effect(-1) == 0
    assert mo.u_hike_effect(0) == 0
    assert mo.u_hike_effect(6) == pytest.approx(0.025)
    assert mo.u_hike_effect(12) == pytest.approx(0.05) == mo.u_hike_effect(30)
    u = {m: 4.0 for m in month_range("2026-01", "2029-12")}
    adj = mo.adjusted(u, ["2027-03", "2027-06"], mo.u_hike_effect, after="2026-11")
    assert all(adj[m] >= u[m] for m in u)
    assert adj["2026-11"] == 4.0 and adj["2028-12"] == pytest.approx(4.1)


def test_scenario_unemployment_rises_with_more_hikes(stored):
    out = mo.build(stored, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    sc = {x["key"]: x["series"]["unemp"] for x in out["scenarios"]}
    for a, b, c in zip(sc["low"], sc["mid"], sc["high"]):
        if a is not None:
            assert a <= b + 1e-9 <= c + 2e-9


def test_build_without_hiking_stance(stored):
    s = dict(stored)
    # 架空の利下げを最新の値にする（保存した系列は毎日延びるので、その日より後の実データは除く）
    s["DFEDTARU"] = [x for x in stored["DFEDTARU"] if x["as_of"] < "2026-12-14"] + [{"as_of": "2026-12-14", "value": 4.0}]
    out = mo.build(s, datetime(2026, 12, 15, 6, tzinfo=timezone.utc))
    assert out["hiking"] is False
    assert [x["key"] for x in out["scenarios"]] == ["hold"]
    assert mo.history_entry(out)["hikes"] == {}
