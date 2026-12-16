"""事後分析の仮説（postmortem_hypotheses.py、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ④）。Grok と Discord は差し替える。"""
import json
import os
import sys
from datetime import datetime, timezone

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "src", "market", "market_pulse"))

import postmortem_hypotheses as ph  # noqa: E402

DAY = "2026-12-10"


def _materials(gap=-0.7, top=-1.0, top_at="10:00", e=None, h=None):
    m = []
    for name in ("S&P500", "NASDAQ"):
        m += [{"id": f"M{len(m) + 1}", "index": name, "item": "ギャップ（前日終値→寄り付き）", "pct": gap},
              {"id": f"M{len(m) + 2}", "index": name, "item": "変化が最大の30分", "pct": top, "time_et": top_at}]
    return {"date_et": DAY, "prev_date_et": "2026-12-09", "missing": [],
            "trigger": {"fired": True, "spx": {"pct": -2.9, "sigma": -2.3}, "ndq": {"pct": -3.0, "sigma": -1.7}},
            "M": m, "X": [{"id": "X1", "name": "VIX"}], "C": [{"id": "C1", "ticker": "NVDA"}],
            "E": [{"id": "E1", "kind": "経済指標", "date_et": DAY, "time_et": "08:30", "title": "CPI"},
                  {"id": "E2", "kind": "FOMC", "date_et": DAY, "time_et": "10:00", "title": "声明"}] if e is None else e,
            "H": [{"id": "h-a", "time_et": "12-10 10:05", "title": "a"},
                  {"id": "h-b", "time_et": "12-10 12:52", "title": "b"}] if h is None else h}


def _hyp(evidence, confidence="中", counter=None):
    return {"summary": "s", "evidence_ids": evidence, "counter": counter or [], "confidence": confidence}


def test_drops_unknown_ids_including_counter_and_no_cause_side():
    kept, dropped = ph.postprocess(_materials(), {"hypotheses": [
        _hyp(["h-zz"]), _hyp(["h-a"], counter=[{"point": "p", "ids": ["X9"]}]), _hyp(["C1", "M1"]), _hyp(["C1", "X1"])]})
    assert [k["evidence_ids"] for k in kept] == [["C1", "X1"]]           # X は原因の側
    assert [d["dropped_reason"].split(":")[0] for d in dropped] == ["材料に無い ID", "材料に無い ID", "根拠に原因の側（H・E・X）の ID が無い"]


def test_marks_events_outside_the_concentrated_window():
    kept, _ = ph.postprocess(_materials(), {"hypotheses": [_hyp(["E1", "E2"])]})   # 30分 10:00 → 9:30〜11:00
    assert kept[0]["time_mismatch"] == ["E1"]


def test_gap_day_uses_prev_close_to_open_window():
    m = _materials(gap=-1.2, top=-0.4, e=[{"id": "E1", "date_et": "2026-12-09", "time_et": "16:00"},
                                          {"id": "E2", "date_et": DAY, "time_et": "08:30"},
                                          {"id": "E3", "date_et": DAY, "time_et": "14:00"}])
    kept, _ = ph.postprocess(m, {"hypotheses": [_hyp(["E1", "E2", "E3"])]})
    assert kept[0]["time_mismatch"] == ["E3"]


@pytest.mark.parametrize("evidence, expected", [
    (["E2", "h-a"], "高"),          # 時刻の合う原因の側が2件
    (["E2", "h-b"], "中"),          # h-b（12:52）は時間帯の外
    (["E2", "X1"], "中"),           # X は時刻を持たないので数えない
    (["E1", "h-a"], "中"),
])
def test_high_needs_two_timed_causes(evidence, expected):
    kept, _ = ph.postprocess(_materials(), {"hypotheses": [_hyp(evidence, "高")]})
    assert kept[0]["confidence"] == expected
    assert ("confidence_lowered" in kept[0]) is (expected == "中")


def test_without_five_minute_bars_time_is_not_judged():
    m = _materials()
    m["M"] = [x for x in m["M"] if not x["item"].startswith("変化が最大")]
    kept, _ = ph.postprocess(m, {"hypotheses": [_hyp(["E1", "h-a"], "高")]})
    assert "time_mismatch" not in kept[0] and kept[0]["confidence"] == "中"


def test_describe_reads_the_material_not_the_model():
    m = _materials()
    m["C"] = [{"id": "C1", "kind": "銘柄", "ticker": "NVDA", "contribution_pt": -0.315},
              {"id": "C2", "kind": "銘柄", "ticker": "INTC", "contribution_pt": -0.203},
              {"id": "C3", "kind": "セクター", "sector": "Technology", "contribution_pt": -1.609}]
    m["X"] = [{"id": "X1", "name": "米10年債利回り", "unit": "bp", "day_change": -6.0}]
    assert ph.describe(m, "C2") == "INTC -0.20pt（銘柄の寄与の大きさ 2位）"
    assert ph.describe(m, "C3") == "Technologyセクター -1.61pt"
    assert ph.describe(m, "X1") == "米10年債利回り -6.00bp"
    assert ph.describe(m, "M1") == "S&P500 ギャップ -0.70%"
    assert ph.describe(m, "zz") == "（材料に無い）"


def test_no_headline_and_no_event_does_not_call():
    def ask(_text):
        raise AssertionError("呼んではいけない")

    doc = ph.generate(_materials(e=[], h=[]), ask)
    assert doc["called"] is False and doc["insufficient"] and doc["reason"].startswith("材料不足")
    assert "材料不足" in ph.message(_materials(e=[], h=[]), doc)


def test_payload_has_only_materials():
    m = dict(_materials(), calls={"fred": 1}, contribution_check={"sum_pt": 1})
    assert set(json.loads(ph.payload(m))) == {"date_et", "trigger", "M", "X", "C", "E", "H", "missing"}


def _answer(*hyps):
    return lambda _text: (json.dumps({"insufficient": False, "hypotheses": list(hyps)}, ensure_ascii=False), {"total_tokens": 1})


def test_run_nightly_saves_then_sends_one_line_once(tmp_path):
    md, hd = tmp_path / "m", tmp_path / "h"
    md.mkdir()
    (md / f"{DAY}.json").write_text(json.dumps(_materials()), encoding="utf-8")
    now = datetime(2026, 12, 10, 21, 30, tzinfo=timezone.utc)
    sent = []
    kw = {"out_dir": str(hd), "materials_dir": str(md), "post": lambda t: sent.append(t) or True}
    r = ph.run_nightly(now, ask=_answer(_hyp(["E1", "h-a"], "高"), _hyp(["C1"])), **kw)
    saved = json.load(open(hd / f"{DAY}.json", encoding="utf-8"))
    assert "仮説 1件（捨てた 1件" in r and len(saved["dropped"]) == 1
    assert len(sent) == 1 and "\n" not in sent[0]
    assert [e["text"] for e in saved["hypotheses"][0]["evidence"]] == ["CPI 12-10 08:30", "〈a〉"]
    for part in ("S&P500 -2.90%（-2.3σ）", "AI の仮説（参考）確からしさ中・時刻が合わない根拠あり", "根拠 E1: CPI 12-10 08:30／h-a: 〈a〉"):
        assert part in sent[0]
    assert "作成済み" in ph.run_nightly(now, ask=_answer(), **kw) and len(sent) == 1


def test_run_nightly_reports_failure_and_leaves_no_file(tmp_path):
    md, hd = tmp_path / "m", tmp_path / "h"
    md.mkdir()
    (md / f"{DAY}.json").write_text(json.dumps(_materials()), encoding="utf-8")
    now = datetime(2026, 12, 10, 21, 30, tzinfo=timezone.utc)
    sent = []

    def ask(_text):
        raise RuntimeError("x")

    with pytest.raises(RuntimeError):
        ph.run_nightly(now, out_dir=str(hd), materials_dir=str(md), post=lambda t: sent.append(t) or True, ask=ask)
    assert "仮説を作れなかった" in sent[0] and not (hd / f"{DAY}.json").exists()
    assert "材料なし" in ph.run_nightly(now, out_dir=str(hd), materials_dir=str(tmp_path / "none"), post=sent.append, ask=ask)


def test_nightly_wiring():
    t = open(os.path.join(REPO, "src", "market", "market_pulse", "collect_and_send.py"), encoding="utf-8").read()
    i = t.index("_ph.run_nightly(")
    assert t.index("_pm.run_nightly(") < i and "except Exception" in t[i:i + 300]
    wf = open(os.path.join(REPO, ".github", "workflows", "Market_Pulse_Update.yml"), encoding="utf-8").read()
    assert "DISCORD_WEB_HOOK: ${{ secrets.DISCORD_WEB_HOOK }}" in wf and "XAI_API_KEY" in wf
