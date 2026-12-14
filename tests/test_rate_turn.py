"""[[RATE-TURN-SCREEN-1]] 金利画面（src/market/rates/rate_turn.py）の計算: 使う月のずれ・欠けた月・転換の検出・計器と段階・台帳・検証の数え方"""
import json
import os
import sys
from datetime import datetime, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
from common.macro_data import reader  # noqa: E402
from src.market.rates import rate_turn as rt  # noqa: E402


def _flat(start, end, value):
    return {m: value for m in rt.month_range(start, end)}


def _data(**over):
    """物価2%・失業率4%・自然失業率4%・2年債=FF金利 の、何も動かない世界"""
    months = rt.month_range("2000-01", "2010-12")
    d = {
        "PCEPILFE": {m: 100 * 1.02 ** (i / 12) for i, m in enumerate(months)},
        "UNRATE": _flat("2000-01", "2010-12", 4.0), "NROU": _flat("2000-01", "2010-12", 4.0),
        "GS2": _flat("2000-01", "2010-12", 3.0), "FEDFUNDS": _flat("2000-01", "2010-12", 3.0),
    }
    d.update(over)
    return d


def test_add_months_crosses_year():
    assert rt.add_months("2026-01", -2) == "2025-11"
    assert rt.add_months("2026-12", 1) == "2027-01"


def test_steady_state_has_no_movement():
    m = rt.metrics(_data(), "2008-06")
    assert m["p"] == pytest.approx(2.0)
    for k in ("dp", "du", "gap", "dR", "spr", "sahm"):
        assert m[k] == pytest.approx(0.0, abs=1e-9), k


def test_metrics_do_not_use_unpublished_months():
    """判断月 2008-06 は、失業率・金利は5月まで、コアPCEは4月まで。それより後を変えても結果は同じ"""
    base = rt.metrics(_data(), "2008-06")
    d = _data()
    d["PCEPILFE"]["2008-05"] = 999.0
    for s in ("UNRATE", "GS2", "FEDFUNDS"):
        d[s]["2008-06"] = 99.0
    assert rt.metrics(d, "2008-06") == base
    d["UNRATE"]["2008-05"] = 5.0
    assert rt.metrics(d, "2008-06")["u"] == pytest.approx(13 / 3)


def test_unemployment_average_with_missing_month():
    ur = {"2025-09": 4.4, "2025-11": 4.6}      # 2025-10 は公表されなかった
    assert rt.unemployment_3m(ur, "2025-12") == pytest.approx(4.5)
    assert rt.unemployment_3m({"2025-11": 4.6}, "2025-12") is None


def test_natural_rate_carries_quarter():
    assert rt.natural_rate({"2026-10": 4.39}, "2026-12") == 4.39
    assert rt.natural_rate({"2026-10": 4.39}, "2027-01") is None


def test_judgement_month_steps_back_until_inputs_are_published():
    d = {"PCEPILFE": {"2026-10": 1.0, "2026-09": 1.0}, **{s: {"2026-10": 1.0, "2026-11": 1.0} for s in ("UNRATE", "GS2", "FEDFUNDS")}}
    assert rt.judgement_month(d, "2026-12") == "2026-12"
    del d["UNRATE"]["2026-11"]     # 雇用統計の発表前
    assert rt.judgement_month(d, "2026-12") == "2026-11"
    assert rt.judgement_month({s: {} for s in d}, "2026-12") is None


def test_detect_turns_ignores_same_direction_moves():
    target = {"1989-05": 9.75, "1989-06": 9.5, "1989-07": 9.25, "1989-08": 9.25, "1989-09": 9.5, "1989-10": 9.75}
    assert rt.detect_turns(target) == [{"month": "1989-06", "dir": rt.CUT}, {"month": "1989-09", "dir": rt.HIKE}]
    turns = rt.detect_turns(target)
    assert rt.stance_at(turns, "1989-05") == rt.HIKE
    assert rt.stance_at(turns, "1989-08") == rt.CUT


def _m(dR, spr):
    return {"dR": dR, "spr": spr}


@pytest.mark.parametrize("d,dR,spr,sep,expected", [
    (rt.CUT, 0.65, 0.80, 0.475, "hold"),      # 2026-12 の形
    (rt.CUT, -0.30, 0.10, 0.0, "sign"),
    (rt.CUT, -0.30, -0.30, 0.0, "near"),
    (rt.HIKE, 0.30, 0.30, 0.2, "near"),
    (rt.CUT, -0.25, -0.25, -0.125, "hold"),   # 境目ちょうどは点かない
    (rt.CUT, 0.0, 0.0, -0.025, "hold"),       # SEP の丸めの差（4.1 と 4.125）では点かない
    (rt.CUT, -0.30, None, 0.0, "unknown"),    # 欠けがあれば、足りない点灯を「兆し」と言い切らない
    (rt.CUT, -0.30, None, -0.5, "near"),
])
def test_stage(d, dR, spr, sep, expected):
    assert rt.stage(rt.gauges(d, _m(dR, spr), sep)) == expected


def test_vector_words():
    assert rt.vector_words(0.18, -0.20)["text"] == "物価↑・失業率↓＝利上げ側"
    assert rt.vector_words(-0.3, 0.3)["side"] == "利下げ側"
    assert rt.vector_words(0.05, -0.05)["side"] == "動きなし"
    assert rt.vector_words(None, 0.3)["side"] == "判定しない"


def test_ledger_distance_and_state():
    ledger = {"entries": [
        {"meeting": "2026-10-28", "conditions": []},
        {"meeting": "2026-12-09", "conditions": [
            {"indicator": "unemployment", "op": "<=", "threshold": 4.2},
            {"indicator": "core_pce_yoy", "op": "<=", "threshold": 2.5},
            {"indicator": "no_such", "op": "<=", "threshold": 1.0}]}]}
    latest = {"unemployment": {"month": "2026-11", "value": 4.0}, "core_pce_yoy": {"month": "2026-10", "value": 3.26}}
    out = rt.evaluate_ledger(ledger, latest)
    assert [e["meeting"] for e in out] == ["2026-12-09", "2026-10-28"]
    a, b, c = out[0]["conditions"]
    assert (a["distance"], a["met"]) == (-0.2, True)
    assert (b["distance"], b["met"]) == (0.76, False)
    assert (c["distance"], c["met"]) == (None, None)


def test_backtest_counts_only_resolved_months():
    """12か月先の結果がまだ出ていない月は数えない。当たりは翌月から12か月以内の逆向きの転換だけ"""
    d = {k: _flat("1985-01", "1992-12", v) for k, v in (("UNRATE", 4.0), ("NROU", 4.0), ("GS2", 3.0), ("FEDFUNDS", 3.0))}
    d["PCEPILFE"] = {m: 100 * 1.02 ** (i / 12) for i, m in enumerate(rt.month_range("1985-01", "1992-12"))}
    turns = [{"month": "1989-06", "dir": rt.CUT}, {"month": "1991-06", "dir": rt.HIKE}]
    s = rt.backtest(d, turns, "1992-06")["signals"]
    assert s["base"]["months"] == len(rt.month_range("1989-06", "1991-06"))
    assert s["base"]["hits"] == 12        # 1990-06〜1991-05
    assert s["none"] == s["base"]
    assert s["both"] == {"months": 0, "hits": 0, "rate": None}


# ── 保存した系列での確認（2026-12-14 の設計の参照値。2026-12 より後の発表で系列が延びても同じ月なら概ね同じ） ──
REFERENCE_TURNS = ["1989-06C", "1994-02H", "1995-07C", "1997-03H", "1998-09C", "1999-06H", "2001-01C", "2004-06H",
                   "2007-09C", "2015-12H", "2019-08C", "2022-03H", "2024-09C", "2026-09H"]


@pytest.fixture(scope="module")
def stored():
    return {k: reader.get_series(k) for k in rt.SERIES}


def test_turns_from_stored_series(stored):
    target = {**rt.to_months(stored["DFEDTAR"]), **rt.to_months(stored["DFEDTARU"])}
    got = [t["month"] + ("H" if t["dir"] == rt.HIKE else "C") for t in rt.detect_turns(target)]
    assert got[:len(REFERENCE_TURNS)] == REFERENCE_TURNS


def test_reference_values_2026_12(stored):
    """許容幅は、後の改定（コアPCE・失業率の季節調整・NROU）で少し動くぶん"""
    d = {k: rt.to_months(stored[k]) for k in rt.SERIES}
    m = rt.metrics(d, "2026-12")
    for k, want in (("p", 3.26), ("dp", 0.18), ("u", 4.10), ("du", -0.20), ("ustar", 4.39), ("dR", 0.65), ("spr", 0.80)):
        assert m[k] == pytest.approx(want, abs=0.25), k


def test_build_output_is_json_and_complete(stored):
    with open(rt.LEDGER_PATH, encoding="utf-8") as f:
        ledger = json.load(f)
    out = rt.build(stored, ledger, ["2026-12-09", "2027-01-27"], datetime(2026, 12, 14, 12, tzinfo=timezone.utc))
    json.dumps(out, allow_nan=False)
    assert out["judgement_month"] == "2026-12"
    assert out["stance"] == {"dir": rt.HIKE, "since": "2026-09", "next_dir": rt.CUT}
    assert out["meetings_ahead"] == ["2027-01-27"]
    h = out["history"]
    assert {len(v) for v in h.values()} == {len(h["months"])}
    assert h["months"][0] == rt.HISTORY_START and h["core_pce"][0] is not None
