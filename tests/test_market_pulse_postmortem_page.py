"""大きく動いた日のページの付け足し（postmortem_page.py、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ⑤）。日足は差し替える。"""
import json
import os
import sys
from datetime import datetime, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "src", "market", "market_pulse"))

import postmortem_page as pp  # noqa: E402

DAY = "2026-10-30"   # 翌取引日 11-02、5取引日後 11-06
M = {"date_et": DAY, "trigger": {"fired": True, "spx": {"pct": -2.0, "sigma": -3.1}, "ndq": {"pct": -3.0, "sigma": -3.0}}}
CLOSES = {"2026-10-29": 100.0, DAY: 98.0, "2026-11-02": 99.0, "2026-11-06": 96.0}


@pytest.fixture(autouse=True)
def bars(monkeypatch):
    monkeypatch.setattr(pp.pm, "_closes", lambda symbol, end, n=70: {d: {"close": v} for d, v in CLOSES.items() if d <= end})


def _at(day, hour=22):
    return datetime.fromisoformat(f"{day}T{hour:02d}:00:00+00:00")


def _read(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def test_follow_days_are_added_once_the_close_has_passed(tmp_path):
    path = tmp_path / f"{DAY}.json"
    assert pp.update_day(M, _at(DAY), str(tmp_path), ["AAA"]) is True
    assert _read(path)["follow"] == {} and _read(path)["holdings"]["rows"] == [{"ticker": "AAA", "pct": -2.0}]
    assert pp.update_day(M, _at("2026-11-02", 15), str(tmp_path), ["BBB"]) is False      # 引け前
    pp.update_day(M, _at("2026-11-02"), str(tmp_path), ["BBB"])
    doc = _read(path)
    t1 = doc["follow"]["t1"]
    assert t1["date"] == "2026-11-02" and t1["indexes"][0]["pct"] == 1.02
    assert t1["indexes"][0]["retrace_pct"] == 51          # -2.0% の日に +1.02% 戻した
    assert [r["ticker"] for r in doc["holdings"]["rows"]] == ["AAA"]                     # 保有は作り直さない
    pp.update_day(M, _at("2026-11-06"), str(tmp_path), [])
    assert _read(path)["follow"]["t5"]["indexes"][0]["retrace_pct"] == -102             # 同じ向きに進んだ
    assert pp.update_day(M, _at("2026-11-09"), str(tmp_path), []) is False


def test_banner_only_for_five_trading_days(tmp_path):
    assert pp.index_doc([M], _at("2026-11-06"), str(tmp_path))["banner"]["date_et"] == DAY
    assert pp.index_doc([M], _at("2026-11-09"), str(tmp_path))["banner"] is None
    assert pp.index_doc([], _at(DAY), str(tmp_path)) == {"days": [], "banner": None}


def test_banner_has_no_model_text(tmp_path):
    (tmp_path / f"{DAY}.json").write_text(json.dumps({"hypotheses": [{"confidence": "中", "summary": "a\nb"}]}), encoding="utf-8")
    text = pp.index_doc([M], _at(DAY), str(tmp_path))["banner"]["text"]
    assert text == "大きく動いた日 10-30: S&P500 −2.00%（−3.1σ）・NASDAQ −3.00%（−3.0σ）｜AI の仮説あり（確からしさ 中）"


def test_holdings_come_from_watch_tickers(tmp_path, monkeypatch):
    monkeypatch.setattr(pp.sr, "watch_tickers", lambda root: {"held": ["HELD"], "tail": ["TAIL"], "all": ["HELD", "TAIL"]})
    pp.update_day(M, _at(DAY), str(tmp_path))
    assert [r["ticker"] for r in _read(tmp_path / f"{DAY}.json")["holdings"]["rows"]] == ["HELD"]


def test_wiring_and_page_reads_only():
    c = open(os.path.join(REPO, "src", "market", "market_pulse", "collect_and_send.py"), encoding="utf-8").read()
    i = c.index("_pp.run_nightly(")
    assert c.index("_ph.run_nightly(") < i and "except Exception" in c[i:i + 300]
    base = os.path.join(REPO, "docs", "market-monitor", "market-pulse")
    top = open(os.path.join(base, "index.html"), encoding="utf-8").read()
    assert "./data/postmortem/index.json" in top and "postmortem.html?date=" in top
    page = open(os.path.join(base, "postmortem.html"), encoding="utf-8").read()
    for part in ("./data/materials/", "./data/hypotheses/", "./data/postmortem/", "AI の仮説（参考）", "site-nav.js"):
        assert part in page
    assert "postmortem" not in open(os.path.join(REPO, "docs", "common", "site-nav.js"), encoding="utf-8").read()
