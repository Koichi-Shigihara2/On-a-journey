"""大きく動いた日の事後分析の起動の判定と材料（postmortem_materials.py、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③）。
外部への取得はしない（取得の関数を差し替える）。"""
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "src", "market", "market_pulse"))

import postmortem_materials as pm  # noqa: E402
from common import system_health as sh  # noqa: E402
from common.market_data import calendar_universe as cu  # noqa: E402

DAY = "2026-10-30"
PREV = "2026-10-29"


def _series(last_move, n=62, anchor=DAY):
    """前日比が +1% と -1% を交互に繰り返し（標準偏差は約1%）、最後の日だけ last_move の日足。"""
    days = cu.nyse_trading_days_ending(anchor, n)
    out, v = {}, 100.0
    for i, d in enumerate(days):
        if i:
            v *= 1 + (last_move if d == anchor else (0.01 if i % 2 else -0.01))
        out[d] = {"date": d, "close": v, "open": v}
    return out


@pytest.mark.parametrize("move, fired", [(0.019, False), (0.021, True), (-0.021, True)])
def test_trigger_uses_std_of_previous_60_days_without_the_day(move, fired):
    s = _series(move)
    t = pm.trigger(DAY, closes=lambda sym, d, n: s)
    assert t["fired"] is fired and t["window"] == 60
    assert t["spx"]["std_pct"] == pytest.approx(1.008, abs=0.005)   # その日（±2%）を含まない


def test_trigger_fires_on_either_index():
    calm, big = _series(0.0), _series(0.05)
    t = pm.trigger(DAY, closes=lambda sym, d, n: big if sym == "^IXIC" else calm)
    assert t["fired"] and abs(t["spx"]["sigma"]) < 2 <= abs(t["ndq"]["sigma"])


def test_trigger_is_none_without_the_day_or_enough_history():
    s = _series(0.03)
    del s[DAY]
    assert pm.trigger(DAY, closes=lambda *a: s) is None
    assert pm.trigger(DAY, closes=lambda *a: _series(0.03, n=40)) is None


def test_material_m_splits_gap_and_intraday(monkeypatch):
    s = {PREV: {"close": 100.0}, DAY: {"close": 98.0, "open": 99.9}}
    monkeypatch.setattr(pm, "_closes", lambda *a: s)
    bars = {"t": ["09:30", "10:00", "10:25", "15:55"], "o": [99.0, 99.0, 98.4, 98.2], "c": [99.0, 98.4, 98.5, 98.0]}
    missing = []
    items = pm.material_m(DAY, PREV, {"^GSPC": bars}, missing)
    spx = {i["item"].split("（")[0]: i for i in items if i["index"] == "S&P500"}
    assert spx["ギャップ"]["share_pct"] == 50 and spx["ギャップ"]["open_source"] == "5分足"
    assert spx["日中"]["share_pct"] == 50
    assert spx["最初の1時間"]["pct"] == -0.5
    assert spx["変化が最大の30分"]["time_et"] == "10:00"
    ndq = [i for i in items if i["index"] == "NASDAQ"]   # 5分足が無ければ日足の始値、時間帯の項目は無い
    assert [i["item"].split("（")[0] for i in ndq] == ["前日比", "ギャップ", "日中"] and ndq[1]["open_source"] == "日足"
    assert any("NASDAQの5分足が無く" in m["reason"] for m in missing)


def _earn(at):
    return [{"at": datetime.fromisoformat(at), "eps_estimate": 1.0, "eps_actual": 1.1, "surprise_pct": 10.0}]


def test_material_e_window_times_and_fetch_count():
    calls, missing = {}, []
    rows = {"AAA": _earn("2026-10-29T16:00:00-04:00"),    # 前日の引け後 → 入る
            "BBB": _earn("2026-10-30T16:00:00-04:00"),    # 当日の引け後 → 入らない
            "CCC": _earn("2026-10-30T07:00:00-04:00")}

    def earnings(t):
        if t == "DDD":
            raise RuntimeError("x")
        return rows.get(t, [])

    econ = [{"date_et": DAY, "title": "消費者物価指数（CPI）"}, {"date_et": DAY, "title": "ミシガン大学消費者信頼感"}]
    fed = [{"date_et": PREV, "time_et": "10:00", "kind": "FRB要人の講演", "title": "昼の講演"},   # 前日の引け前
           {"date_et": DAY, "time_et": "14:00", "kind": "FOMC", "title": "声明"}]
    tickers = ["AAA", "BBB", "CCC", "DDD"] + [f"T{i}" for i in range(20)]
    items = pm.material_e(DAY, PREV, tickers, missing, calls, earnings=earnings,
                          econ=lambda a, b: econ, fed=lambda a, b: fed)
    got = {(i.get("ticker") or i["title"]): i["time_et"] for i in items}
    assert got == {"消費者物価指数（CPI）": "08:30", "ミシガン大学消費者信頼感": None, "声明": "14:00", "AAA": "16:00", "CCC": "07:00"}
    assert [i["id"] for i in items] == ["E1", "E2", "E3", "E4", "E5"]
    assert sum(calls.values()) == 12                       # 決算10（上位10銘柄だけ）・FRED1・FRB1
    assert any("DDD" in m["reason"] for m in missing)


def test_release_time_table_has_sources_and_matches_calendar_names():
    import market_calendar as mc
    doc = json.load(open(pm.RELEASE_TIMES_PATH, encoding="utf-8"))
    for rid, v in {**doc["releases"], **doc["date_only"]}.items():
        assert mc.ECON_RELEASES[int(rid)] == v["name"]
    assert all(v["source"].startswith("https://") for v in doc["releases"].values())
    assert set(map(int, doc["releases"])) | set(map(int, doc["date_only"])) == set(mc.ECON_RELEASES)


def test_material_h_takes_prev_close_to_close(tmp_path):
    def item(i, ts):
        return {"id": i, "published_utc": ts, "source": "s", "title": i}

    (tmp_path / "2026-11-04.json").write_text(json.dumps({"items": [
        item("before", "2026-11-04T20:59:00Z"), item("after", "2026-11-04T21:01:00Z")]}), encoding="utf-8")
    (tmp_path / "2026-11-05.json").write_text(json.dumps({"items": [
        item("in", "2026-11-05T15:00:00Z"), item("late", "2026-11-05T21:30:00Z")]}), encoding="utf-8")
    missing = []
    got = pm.material_h("2026-11-05", "2026-11-04", missing, data_dir=str(tmp_path))
    assert [x["id"] for x in got] == ["after", "in"] and missing == []
    missing = []
    assert pm.material_h(DAY, PREV, missing, data_dir=str(tmp_path)) == [] and "2026-11-01から" in missing[0]["reason"]


def test_run_nightly_builds_only_on_triggered_days(tmp_path, monkeypatch):
    now = datetime(2026, 10, 30, 21, 30, tzinfo=timezone.utc)
    built = []
    monkeypatch.setattr(pm, "build", lambda d: built.append(d) or {"date_et": d, "missing": [], "calls": {"fred": 1}})
    monkeypatch.setattr(pm, "trigger", lambda d: {"fired": False, "spx": {"sigma": 0.1}, "ndq": {"sigma": 0.2}})
    assert "起動しない" in pm.run_nightly(now, out_dir=str(tmp_path)) and built == []
    monkeypatch.setattr(pm, "trigger", lambda d: {"fired": True})
    assert "材料を作った" in pm.run_nightly(now, out_dir=str(tmp_path))
    assert "作成済み" in pm.run_nightly(now, out_dir=str(tmp_path)) and built == [DAY]


def test_nightly_call_does_not_stop_the_run():
    t = open(os.path.join(REPO, "src", "market", "market_pulse", "collect_and_send.py"), encoding="utf-8").read()
    i = t.index("_pm.run_nightly(")
    assert t.index("_is.update(") < i and "except Exception" in t[i:i + 300]


def test_committed_materials_are_consistent():
    """保存した材料: IDが一意で、④に渡すキーがそろう。"""
    names = sorted(n for n in os.listdir(pm.MATERIALS_DIR) if n.endswith(".json"))
    assert names
    for n in names:
        doc = json.load(open(os.path.join(pm.MATERIALS_DIR, n), encoding="utf-8"))
        ids = [x["id"] for k in ("M", "X", "C", "E", "H") for x in doc[k]]
        assert len(ids) == len(set(ids)), n
        assert doc["date_et"] + ".json" == n and doc["trigger"]["fired"] and sum(doc["calls"].values()) <= 12


# ── System Health [S]（材料の読み手） ──
def _doc(d):
    return {k: [] for k in ("M", "X", "C", "E", "H", "missing")} | {"date_et": d, "trigger": {"fired": True}}


def test_check_s_warns_when_a_triggered_day_has_no_file(tmp_path):
    now = datetime(2026, 12, 18, 2, 0, tzinfo=timezone.utc)   # 引けた直近の取引日は 12-17
    fired = lambda d: {"fired": d == "2026-12-17"}  # noqa: E731
    r = sh._check_s(data_dir=str(tmp_path), now=now, trigger=fired)
    assert not r["ok"] and "2026-12-17" in r["detail"]
    (tmp_path / "2026-12-17.json").write_text(json.dumps(_doc("2026-12-17")), encoding="utf-8")
    assert sh._check_s(data_dir=str(tmp_path), now=now, trigger=fired)["ok"]


def test_check_s_ignores_days_before_the_start_and_reports_broken_files(tmp_path):
    now = datetime(2026, 12, 16, 2, 0, tzinfo=timezone.utc)
    assert sh._check_s(data_dir=str(tmp_path), now=now, trigger=lambda d: {"fired": True})["ok"]
    (tmp_path / "2026-12-10.json").write_text("{}", encoding="utf-8")
    r = sh._check_s(data_dir=str(tmp_path), now=now, trigger=lambda d: {"fired": False})
    assert not r["ok"] and "2026-12-10" in r["detail"]
