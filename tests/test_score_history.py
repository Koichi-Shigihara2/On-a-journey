"""[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則11（2026-11-29）: スコア推移は Python が書き、画面は読むだけ。

- 基準変更の線（basis が入った最初の日）より前は、当時に記録された値だけ（週次の行）。記録の無い日は点を出さない・補間しない
- 線から後は STEP-RULES-1 の値。一度書いた日は書き直さない
- 画面（index.html）は過去日のスコアを計算しない（lerp の折れ線を持たない）・05_score_history.json を読む
"""
import importlib.util
import json
import sys
from datetime import date, timedelta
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
    assert "function scoreDetailAsOf" in html and "SCORE_RECOMPUTED" in html


# ───────── 再計算の参考値（線）・現在の8指標（カード）。画面は計算せず読むだけ ─────────
def _event(ind, d, v, known=None, rev=None, rev_at=None, upd="2026-11-01 00:00:00"):
    r = {c: "" for c in main05.EVENTS_COLUMNS}
    r.update(indicator=ind, release_date=d, actual=str(v), updated_at=upd)
    if known:
        r["known_at"] = known
    if rev is not None:
        r["revised_actual"], r["revised_at"] = str(rev), rev_at
    return r


def _synthetic_events():
    rows = []
    for k in range(12):                         # 全部の指標に、月ごとの行（改定値・known_at・読めない行・同じ日の複数行を混ぜる）
        d = f"2026-{(k % 9) + 1:02d}-{(k % 27) + 1:02d}"
        rows += [
            _event("Yield Curve 10Y-2Y", d, 0.1 * k - 0.3, known=d + "T12:00:00Z"),
            _event("HY Spread", d, 3 + 0.2 * k, rev=3.1 + 0.2 * k, rev_at="2026-10-01T00:00:00Z"),
            _event("Philadelphia Fed Manufacturing", d, 10 - 3 * k),
            _event("Chicago Fed National Activity", d, -0.1 * k),
            _event("Initial Claims 4W MA", d, 200000 + 5000 * k),
            _event("Building Permits", d, 1500 - 20 * k),
            _event("Michigan Consumer Sentiment", d, 90 - 2 * k),
            _event("Sahm Rule Recession Indicator", d, 0.05 * k),
        ]
    rows.append(_event("HY Spread", "2026-09-30", "x"))                                   # 読めない値は読み飛ばす
    rows.append(_event("HY Spread", "2026-10-02", 9.9, rev="bad", rev_at="2026-10-03T00:00:00Z"))   # 改定値が読めない行は、改定が有効な日には使わない
    return pd.DataFrame(rows, columns=main05.EVENTS_COLUMNS).fillna("")


def _reference_score(events, target):
    """索引を使わない素朴な実装（行を全部見る）。score_from_index と同じ結果になるはずの基準"""
    cutoff = main05._known_cutoff_utc(target)
    tms = main05._to_ms(pd.Timestamp(target).to_pydatetime().replace(hour=23, minute=59, second=59, microsecond=999999))
    inds = {}
    for _, r in events.iterrows():
        ind, a, ds = r["indicator"], str(r["actual"]).strip(), str(r["release_date"]).strip()
        if not ind or not a or not ds:
            continue
        ku = main05._parse_known_at_utc(r["known_at"]) or main05._parse_updated_at_utc(r["updated_at"])
        if ku is not None and ku > cutoff:
            continue
        try:
            v = float(a)
            rs, ra = str(r["revised_actual"]).strip(), main05._parse_known_at_utc(r["revised_at"])
            if rs and ra is not None and ra <= cutoff:
                v = float(rs)
            dm = main05._to_ms(pd.Timestamp(ds).to_pydatetime())
            if dm > tms:
                continue
        except (ValueError, TypeError):
            continue
        inds.setdefault(ind, []).append((dm, v, ds))
    for k in inds:
        inds[k].sort(key=lambda x: x[0])
    return inds


def test_index_score_equals_the_plain_calculation_on_every_day():
    ev = _synthetic_events()
    idx = main05.build_score_index(ev)
    d = date(2026, 1, 1)
    while d <= date(2026, 12, 31):
        got = main05.score_from_index(idx, d)
        plain = _reference_score(ev, d)
        for name, key in main05.SCORE_INDICATOR_KEYS:
            arr = plain.get(name, [])
            info = got["indicators"][key]
            assert info["value"] == (arr[-1][1] if arr else None), (d, key)
            assert info["date"] == (arr[-1][2] if arr else None), (d, key)
            last3 = arr[-3:]
            ch = [last3[i][1] - last3[i - 1][1] for i in range(1, len(last3))]
            tr = 0 if len(last3) < 2 else (1 if sum(ch) / len(ch) > 0 else -1 if sum(ch) / len(ch) < 0 else 0)
            assert info["trend"] == tr, (d, key)
        assert main05._compute_current_score(ev, d) == got                        # 1日だけの呼び出しも同じ
        d += timedelta(days=1)


def test_recomputed_series_is_every_day_with_a_score_and_never_looks_ahead():
    ev = _synthetic_events()
    series = main05.build_recomputed_series(ev, date(2026, 12, 31))
    days = [d for d, _ in series]
    assert days == sorted(set(days)) and days[-1] == "2026-12-31"
    assert all(isinstance(s, int) for _, s in series)
    assert all(main05._compute_current_score(ev, date.fromisoformat(d))["score"] == s for d, s in series[::17])
    # 最初の行より前の日・重みが足りない日は点が無い
    assert main05.build_recomputed_series(ev.iloc[0:0], date(2026, 12, 31)) == []


def test_current_block_is_what_the_screen_cards_show():
    ev = _synthetic_events()
    idx = main05.build_score_index(ev)
    cur = main05.build_current_block(idx, date(2026, 11, 30))
    assert [i["key"] for i in cur["indicators"]] == [k for _, k in main05.SCORE_INDICATOR_KEYS]
    assert cur["weight_total"] == sum(main05.SCORE_WEIGHTS.values()) and cur["score"] is not None
    for i in cur["indicators"]:
        assert i["weight"] == main05.SCORE_WEIGHTS[i["key"]] and i["signal"] in ("bull", "neutral", "caution", "bear")
        assert i["score"] == main05._step_score(i["key"], i["value"], i["trend"])
    assert main05.build_current_block(idx, date(1990, 1, 1))["score"] is None            # 使える指標が無ければ点を出さない


def test_published_json_has_line_dots_and_current():
    data = ROOT / "docs" / "market-monitor" / "macro-pulse" / "data"
    doc = json.loads((data / "05_score_history.json").read_text(encoding="utf-8"))
    assert doc["recomputed_basis"] == BASIS and len(doc["recomputed"]) > 5000                     # 全期間の線
    assert doc["points"] and all(p["source"] in ("recorded", "step_rules") for p in doc["points"])   # 点（記録）は別のキー
    assert [i["key"] for i in doc["current"]["indicators"]] == [k for _, k in main05.SCORE_INDICATOR_KEYS]


def test_screen_has_no_score_calculation_left():
    html = (ROOT / "docs" / "market-monitor" / "macro-pulse" / "index.html").read_text(encoding="utf-8")
    assert "computeCurrentScore" not in html and "computeScoreAsOf" not in html and "SCORE_MIN_WEIGHT" not in html
    assert "function buildScoreCards" in html and "SCORE_CURRENT" in html
    assert "今の基準で再計算した参考値（線）" in html and "当時の判定の記録（点）" in html           # 凡例
