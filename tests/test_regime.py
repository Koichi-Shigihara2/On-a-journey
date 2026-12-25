"""相場の局面（src/market/regime/regime.py）の計算: 月次へのまとめ・発表の遅れ・型の決まり・2か月の確認・12本の点灯・履歴のつなぎ"""
import json
import os
import sys
from datetime import datetime, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
from src.market.regime import regime as rg  # noqa: E402

NOW = datetime(2026, 12, 25, tzinfo=timezone.utc)


def _months(start, n):
    out, k = [], start
    for _ in range(n):
        out.append(k)
        k = rg.ago(k, -1)
    return out


def _flat(start, n, v):
    return {k: float(v) for k in _months(start, n)}


def _base(n=40, start=(2023, 1)):
    """S&P500 は毎月1%ずつ上がる・鉱工業生産は前年比+3%・2年債は横ばい＝業績相場になる材料"""
    ms = _months(start, n)
    raw = {s: {} for s in rg.FRED_SERIES + rg.SYMBOLS}
    raw["^GSPC"] = {k: 100 * 1.01 ** i for i, k in enumerate(ms)}
    ip_ms = _months(rg.ago(start, 24), n + 24)
    raw["INDPRO"] = {k: 100 * 1.03 ** (i / 12) for i, k in enumerate(ip_ms)}
    raw["DGS2"] = _flat(start, n, 4.0)
    return raw, ms


def test_month_last_keeps_last_observation_and_skips_none():
    rows = [("2026-11-03", 1.0), ("2026-11-28", 2.0), ("2026-11-29", None), ("2026-12-01", 3.0)]
    assert rg.month_last(rows) == {(2026, 11): 2.0, (2026, 12): 3.0}


def test_ago_and_lag_cross_years():
    assert rg.ago((2026, 2), 3) == (2025, 11)
    assert rg.ago((2026, 11), -2) == (2027, 1)
    assert rg.lag({(2026, 11): 5.0}, 1) == {(2026, 12): 5.0}


def test_confirm_switches_after_two_months():
    raws = [((2026, i), t) for i, t in enumerate(["a", "a", "b", "a", "b", "b", "b"], start=1)]
    assert rg.confirm(raws) == ["a", "a", "a", "a", "a", "b", "b"]


@pytest.mark.parametrize("price_up,ip,dr,acc_drop,expect", [
    (True, 3.0, 0.0, False, "gyoseki"),        # 上げ × 業績が強い
    (True, 0.5, 0.0, False, "kinyu"),          # 上げ × 業績が弱い
    (False, 3.0, 0.0, False, "gyaku_kinyu"),   # 下げ × 業績が強いまま
    (False, 0.5, 0.5, False, "gyaku_kinyu"),   # 下げ × 2年債が+0.3より上がった
    (False, 0.5, 0.0, False, "gyaku_gyoseki"),  # 下げ × 業績が弱く、利上げ側でもない
])
def test_raw_type_rules(price_up, ip, dr, acc_drop, expect):
    k = (2026, 6)
    ms = _months((2025, 1), 18)
    spx = {m: 100.0 for m in ms}
    spx[k] = 110.0 if price_up else 90.0
    # 鉱工業生産: 1か月前（2026-05）の前年比が ip%、その6か月前（2025-11）の前年比は ip%（加速0）
    ipm = {}
    for m in _months((2024, 1), 30):
        ipm[m] = 100.0
    ipm[(2026, 5)] = 100.0 * (1 + ip / 100)
    ipm[(2025, 11)] = 100.0 * (1 + ip / 100)
    ipm[(2024, 11)] = 100.0
    r2 = {(2025, 12): 4.0, k: 4.0 + dr}
    t, axes = rg.raw_type(spx, ipm, r2, k)
    assert t == expect
    assert axes["ip_month"] == "2026-05"


def test_build_gyoseki_with_broad_subtype_and_history_merge():
    raw, ms = _base()
    raw["RSP"] = {k: 100 * 1.012 ** i for i, k in enumerate(ms)}
    raw["SPY"] = {k: 100 * 1.01 ** i for i, k in enumerate(ms)}
    static = {"months": ["2023-08", "2023-09", "2023-10", "2023-11"], "type": ["kinyu"] * 4,
              "spx": [1.0] * 4, "risk": [None] * 4}
    out = rg.build(raw, NOW, static=static, last_close="2026-04-15")
    assert out["type"]["key"] == "gyoseki"
    assert out["type"]["subtype"]["key"] == "broad"
    h = out["history"]
    first_live = h["source"].index("live")
    assert h["months"][:first_live] == ["2023-08", "2023-09"]   # 固定のファイルは、計算した最初の月の前まで
    assert h["months"][first_live] == "2023-10"
    assert out["in_progress"] is True
    assert out["risk"]["share"] is None and out["risk"]["level"] is None   # 12本の材料が無い


def test_subtype_only_for_rising_types():
    raw, ms = _base()
    raw["^GSPC"] = {k: 100 * (1.01 ** i if i < 30 else 1.01 ** 30 * 0.9 ** (i - 29)) for i, k in enumerate(ms)}
    raw["RSP"] = {k: 100.0 for k in ms}
    raw["SPY"] = {k: 100.0 for k in ms}
    out = rg.build(raw, NOW, static={"months": [], "type": [], "spx": [], "risk": []})
    assert out["type"]["key"] == "gyaku_kinyu"
    assert out["type"]["subtype"] is None


def test_risk_share_counts_only_available_and_needs_six():
    raw, ms = _base()
    k = ms[-1]
    raw["^SOX"] = {m: 100.0 for m in ms}
    raw["^SOX"][k] = 80.0                 # 半導体÷S&P が3か月で −8% 未満 → 点灯
    raw["XLY"] = {m: 100.0 for m in ms}
    raw["XLP"] = {m: 100.0 for m in ms}
    raw["HG=F"] = {m: 4.0 for m in ms}
    raw["GC=F"] = {m: 2000.0 for m in ms}
    raw["STLFSI4"] = {m: -0.5 for m in ms}
    raw["DGS1"] = {m: 4.0 for m in ms}
    raw["DTB3"] = {m: 4.0 for m in ms}
    out5 = rg.build(raw, NOW, static={"months": [], "type": [], "spx": [], "risk": []})
    assert out5["risk"]["available"] == 5 and out5["risk"]["share"] is None   # 6本に届かなければ判定しない
    raw["CCSA"] = {m: 1.9e6 for m in ms}
    out = rg.build(raw, NOW, static={"months": [], "type": [], "spx": [], "risk": []})
    rk = out["risk"]
    assert rk["available"] == 6
    assert rk["lit"] == 1
    assert rk["share"] == pytest.approx(1 / 6, abs=1e-3)
    assert rk["level"] == "normal"


def test_crisis_reading_depends_on_type():
    raw, ms = _base()
    raw["^VIX"] = {m: 15.0 for m in ms}
    raw["^VIX"][ms[-1]] = 35.0
    out = rg.build(raw, NOW, static={"months": [], "type": [], "spx": [], "risk": []})
    assert out["marks"]["crisis"]["on"] is True
    assert "急な下げが増える" in out["marks"]["crisis"]["reading"]


def test_too_short_history_stops():
    raw, _ = _base(n=11)
    with pytest.raises(SystemExit):
        rg.build(raw, NOW, static={"months": [], "type": [], "spx": [], "risk": []})


def test_static_history_file_is_contiguous_and_valid():
    with open(rg.STATIC_PATH, encoding="utf-8") as fh:
        st = json.load(fh)
    ms = st["months"]
    assert ms[0] == "1988-10"
    assert len(ms) == len(st["type"]) == len(st["spx"]) == len(st["risk"])
    for a, b in zip(ms, ms[1:]):
        y, m = int(a[:4]), int(a[5:])
        assert b == f"{y + (m == 12)}-{(m % 12) + 1:02d}"
    assert set(st["type"]) <= set(rg.TYPES)


def test_twelve_indicators_with_five_survived():
    inds = rg.risk_indicators({k: {} for k in rg.FRED_SERIES + rg.SYMBOLS})
    assert len(inds) == 12
    assert sum(1 for i in inds if i["survived"]) == 5
    assert all(i["lift_first"] >= 1.5 for i in inds)   # 前半で 1.5倍以上だったものだけを選んだ
