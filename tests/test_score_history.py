"""[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則11（2026-11-29）: スコア推移は Python が書き、画面は読むだけ。

- 基準変更の線（basis が入った最初の日）より前は、当時に記録された値だけ（週次の行）。記録の無い日は点を出さない・補間しない
- 線から後は STEP-RULES-1 の値。一度書いた日は書き直さない
- 画面（index.html）は過去日のスコアを計算しない（lerp の折れ線を持たない）・05_score_history.json を読む
"""
import importlib.util
import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location("main05_hist_test", ROOT / "src" / "market" / "macro_pulse" / "05_main.py")
main05 = importlib.util.module_from_spec(spec)
sys.modules["main05_hist_test"] = main05
spec.loader.exec_module(main05)

BASIS = main05.STEP_RULES_BASIS


def _weekly(rows):
    return pd.DataFrame(rows, columns=["analysis_date", "score", "basis"])


def test_before_the_line_only_recorded_values_and_no_interpolation(monkeypatch):
    monkeypatch.setattr(main05, "_compute_current_score", lambda ev, d, prev_phase=None: {"score": 40})
    w = _weekly([("2026-11-07", "27", ""), ("2026-11-21", "33", ""), ("2026-11-28", "37", BASIS)])
    doc = main05.build_score_history(w, None, date(2026, 11, 28))
    assert doc["basis_start"] == "2026-11-28"
    assert [(p["date"], p["score"], p["source"]) for p in doc["points"]] == [
        ("2026-11-07", 27, "recorded"), ("2026-11-21", 33, "recorded"), ("2026-11-28", 37, "step_rules")]   # 11-14 などの記録の無い日は点が無い


def test_after_the_line_computed_once_and_not_rewritten(monkeypatch):
    calls = []

    def fake(ev, d, prev_phase=None):
        calls.append(d)
        return {"score": 40 + d.day}
    monkeypatch.setattr(main05, "_compute_current_score", fake)
    w = _weekly([("2026-11-21", "33", ""), ("2026-11-28", "37", BASIS)])
    doc1 = main05.build_score_history(w, None, date(2026, 11, 30))
    pts = {p["date"]: p for p in doc1["points"]}
    assert pts["2026-11-28"]["score"] == 37 and pts["2026-11-29"]["score"] == 69 and pts["2026-11-30"]["score"] == 70   # 週次の行がある日はその値
    assert calls == [date(2026, 11, 29), date(2026, 11, 30)]
    calls.clear()
    monkeypatch.setattr(main05, "_compute_current_score", lambda ev, d, prev_phase=None: {"score": 1})   # 後から計算が変わっても
    doc2 = main05.build_score_history(w, None, date(2026, 12, 1), existing=doc1)
    p2 = {p["date"]: p for p in doc2["points"]}
    assert p2["2026-11-29"]["score"] == 69 and p2["2026-11-30"]["score"] == 70 and p2["2026-12-01"]["score"] == 1   # 書いた日は残る


def test_days_without_a_score_are_skipped(monkeypatch):
    monkeypatch.setattr(main05, "_compute_current_score", lambda ev, d, prev_phase=None: {"score": None})
    w = _weekly([("2026-11-28", "37", BASIS)])
    doc = main05.build_score_history(w, None, date(2026, 11, 30))
    assert [p["date"] for p in doc["points"]] == ["2026-11-28"]


def test_published_json_matches_the_weekly_records():
    data = ROOT / "docs" / "market-monitor" / "macro-pulse" / "data"
    doc = json.loads((data / "05_score_history.json").read_text(encoding="utf-8"))
    w = pd.read_csv(data / "05_weekly_analysis.csv", dtype=str).fillna("")
    recorded = {p["date"]: p for p in doc["points"] if p["source"] == "recorded"}
    for _, r in w.iterrows():
        if not r["basis"] and r["analysis_date"] < doc["basis_start"]:
            assert recorded[r["analysis_date"]]["score"] == int(float(r["score"]))     # 記録のとおり（作り直していない）
    assert all(d < doc["basis_start"] for d in recorded)
    assert all(p["date"] >= doc["basis_start"] for p in doc["points"] if p["source"] == "step_rules")


def test_screen_reads_the_history_and_has_no_past_score_calculation():
    html = (ROOT / "docs" / "market-monitor" / "macro-pulse" / "index.html").read_text(encoding="utf-8")
    assert "data/05_score_history.json" in html
    assert "function calcSignal" not in html and "function lerp" not in html and "latestActualAsOf" not in html   # 過去日の折れ線を持たない
    assert "function scoreRecordAsOf" in html
