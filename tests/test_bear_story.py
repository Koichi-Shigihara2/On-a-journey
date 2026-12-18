"""弱気の筋書き（common/ai_reference/bear_story_build.py、[[EXPECTATIONS-INVESTING-EPIC-1]] ③ 案B、2026-12-18）。Grok は呼ばない（呼び出しは差し替える）。"""
import datetime as dt
import json
import subprocess

from common import risk_marks as rm
from common.ai_reference import bear_story_build as bs
from common.filing_text import store
from common.system_health import _check_v

REPO = store.REPO_ROOT
_T = "{} could adversely affect our business, financial condition and results of operations if it were to occur."


def _rec(period, form, names, accn, report, filed, mda=""):
    risk = "\n".join(_T.format(n) for n in names) + "\n" + "padding text " * 1000
    return {"ticker": "TEST", "form": form, "period": period, "accession": accn, "filing_date": filed, "report_date": report, "extractor_version": store.EXTRACTOR_VERSION,
            "sections": {"mda": {"status": "ok", "text": mda}, "risk_factors": {"status": "ok", "text": risk, "chars": len(risk)}}}


def _setup(tmp_path, with_new=True):
    data, ev = tmp_path / "data", tmp_path / "events"
    ev.mkdir()
    a = ["Our reliance on a limited number of customers", "Our dependence on key personnel"]
    store._save(_rec("2025FY", "10-K", a, "0001-25-000001", "2025-12-31", "2026-02-20"), str(data))
    store._save(_rec("2026FY", "10-K", a + (["Our pending acquisition of a large competitor"] if with_new else []), "0001-26-000001", "2026-12-31", "2027-02-20",
                     mda="Our cash and cash equivalents were $207.6 million as of December 31, 2026. We have a credit facility."), str(data))
    (ev / "TEST.json").write_text(json.dumps({"events": [{"date": "2026-11-05", "code": "2.05", "label": "撤退・人員削減の費用", "marked": True}]}), encoding="utf-8")
    return str(data), str(ev), str(tmp_path / "out")


def _material(tmp_path):
    data, ev, _ = _setup(tmp_path)
    return bs.material("TEST", data, ev, dt.date(2027, 3, 1))


def test_material_has_ids_new_headings_liquidity_and_events(tmp_path):
    m = _material(tmp_path)
    assert m["docs"]["risk_factors"] == "10-K 2026FY" and m["docs"]["prior"] == "10-K 2025FY"
    assert [x["id"] for x in m["N"]] == ["N1"] and "pending acquisition" in m["N"][0]["t"]
    assert all("pending acquisition" not in x["t"] for x in m["R"])                    # 新しい見出しは N に置き、R から外す
    assert m["L"][0]["id"] == "L1" and "$207.6 million" in m["L"][0]["t"] and m["E"][0]["id"] == "E1"
    assert bs.material("TEST", str(tmp_path / "none"), None) is None                   # 節が取れた書類が無ければ作らない


def test_postprocess_drops_unsupported_points_and_marks_speculation(tmp_path):
    m = _material(tmp_path)
    ok = {"title": "買収の統合", "why": "買収の目的が達成できない可能性があり、N1 の見出しが新しく加わったことが分かる。", "evidence_ids": ["N1"], "weight": "大",
          "mitigating": [{"point": "現金は207.6百万ドル", "ids": ["L1"]}]}
    out = {"insufficient": False, "reason": "", "bear_points": [
        ok,
        {"title": "根拠なし", "why": "x", "evidence_ids": []},
        {"title": "知らない ID", "why": "x", "evidence_ids": ["R99"]},
        {"title": "材料に無い数値", "why": "売上が48%減る", "evidence_ids": ["R1"]},
        {"title": "確かな点", "why": "人員削減の費用が出た。", "evidence_ids": ["E1"], "no_mitigation_reason": "L と R を見たが無い",
         "mitigating": [{"point": "x", "ids": ["L77"]}]},
    ]}
    res = bs.postprocess(out, m)
    assert [p["title"] for p in res["points"]] == ["買収の統合", "確かな点"]
    assert [d["reason"].split(":")[0] for d in res["dropped"]] == ["根拠の ID が無い", "材料に無い ID", "材料に無い数値"] and "48" in res["dropped"][2]["reason"]
    first, second = res["points"]
    assert first["id_in_why"] and not second["id_in_why"] and "N1" not in first["why"]       # why の「N1」は消して、消したことを印に残す
    assert first["speculative"] and not second["speculative"]                          # 「可能性がある」は推測の印
    assert first["evidence"][0]["text"] == m["N"][0]["t"] and first["evidence"][0]["kind"] == "new_risk_factor_heading"   # 画面は原文
    assert first["mitigating"][0]["evidence"][0]["id"] == "L1" and first["no_mitigation_reason"] == ""
    assert second["mitigating"] == [] and second["no_mitigation_reason"] and res["dropped_mitigating"] == 1       # 材料に無い ID の緩和は捨てる
    assert bs.postprocess({"foo": 1}, m)["points"] == [] and bs.postprocess("x", m)["dropped"]


def test_ids_and_marked_are_stripped_from_the_sentence_and_the_sentence_stays():
    assert bs.strip_ids("R3でAIの問題が悪化を招くと明記されている。R1の技術変化への対応失敗と連動する。") == ("AIの問題が悪化を招くと明記されている。技術変化への対応失敗と連動する。", True)
    assert bs.strip_ids("N1とN2が前年書類にない新規リスクとして追加されており、予算の削減が収益に影響する。")[0] == "前年書類にない新規リスクとして追加されており、予算の削減が収益に影響する。"
    assert bs.strip_ids("E1で2026年1月20日に監査法人の交代がmarked trueで開示されている。")[0] == "2026年1月20日に監査法人の交代が開示されている。"
    assert bs.strip_ids("売上は減る。R29、R28、R27にその記述がある。") == ("売上は減る。", True)          # ID を述べるだけだった文は捨てる
    assert bs.strip_ids("買収が難しい（N1）可能性がある。") == ("買収が難しい可能性がある。", True)
    assert bs.strip_ids("ID の無い文。") == ("ID の無い文。", False)
    assert bs.clean_why("K1とR3がこれを直接示す。") == ""


def test_rebuild_only_when_the_latest_periodic_filing_changes(tmp_path):
    data, ev, out = _setup(tmp_path)
    calls = []

    def fake(m):
        calls.append(m["ticker"])
        return {"insufficient": False, "reason": "", "bear_points": [{"title": "t", "why": "w", "evidence_ids": ["N1"], "weight": "中",
                                                                      "no_mitigation_reason": "探した"}]}, {"prompt_tokens": 10, "completion_tokens": 5}

    s = bs.update_all(["TEST"], out, data, call=fake, event_dir=ev)
    assert s["TEST"].startswith("作成") and calls == ["TEST"]
    saved = bs.load("TEST", out)
    assert saved["basis"]["accession"] == "0001-26-000001" and saved["points"][0]["evidence"][0]["id"] == "N1" and "参考" in saved["label"]
    assert bs.update_all(["TEST"], out, data, call=fake, event_dir=ev)["TEST"] == "変更なし" and calls == ["TEST"]        # 同じ書類なら呼ばない
    store._save(_rec("2027Q1", "10-Q", ["A new heading"], "0001-27-000001", "2027-03-31", "2027-05-01"), data)             # 新しい 10-Q
    assert bs.stale("TEST", out, data)
    assert bs.update_all(["TEST"], out, data, call=fake, event_dir=ev, max_calls=0)["TEST"].startswith("上限")
    def boom(m):
        raise RuntimeError("down")
    assert bs.update_all(["TEST"], out, data, call=boom, event_dir=ev)["TEST"].startswith("失敗") and bs.load("TEST", out) == saved      # 失敗しても前のファイルを残す


def test_health_check_v_follows_the_latest_filing(tmp_path):
    data, ev, out = _setup(tmp_path)
    assert "のファイルが無い" in _check_v(out, data, ["TEST"])["detail"]
    bs.update_all(["TEST"], out, data, call=lambda m: ({"bear_points": [{"title": "t", "why": "w", "evidence_ids": ["N1"]}]}, {}), event_dir=ev)
    ok = _check_v(out, data, ["TEST"])
    assert ok["ok"] and "点1" in ok["detail"]
    store._save(_rec("2027Q1", "10-Q", ["A new heading"], "0001-27-000001", "2027-03-31", "2027-05-01"), data)
    stale = _check_v(out, data, ["TEST"])
    assert not stale["ok"] and "2027Q1" in stale["detail"]


def test_ai_reference_is_not_read_by_judgement_code():
    """読むのは画面と System Health だけ。判定・理論株価・funda・stage・RICE のコードは読まない。"""
    out = subprocess.run(["git", "grep", "-l", "ai_reference", "--", "src", "common", "docs/*.html", "docs/*.js", "scripts/*.py", ".github"],
                         cwd=REPO, capture_output=True, text=True, encoding="utf-8").stdout.split()
    allowed = {"common/system_health.py", ".github/workflows/TANUKI_TAIL_RSS_Monitor.yml"}
    assert {p for p in out if not p.startswith(("common/ai_reference/", "scripts/inventory/", "common/ai_usage/"))} <= allowed, out


def test_prompt_version_2_tells_the_model_not_to_write_ids_or_field_names():
    assert bs.PROMPT_VERSION == 2 and "ID（R1・K2・E3 など）" in bs.SYSTEM and "marked" in bs.SYSTEM
    m = {"ticker": "T", "docs": {"risk_factors": "10-K 2026FY"}, "R": [{"id": "R1", "t": "a"}], "N": [], "K": [], "P": [], "E": [], "L": []}
    leak = bs.postprocess({"bear_points": [{"title": "x", "why": "R1に書かれた state が重い。", "evidence_ids": ["R1"]}]}, m)["points"][0]
    assert leak["id_in_why"] and "R1" not in leak["why"] and leak["field_name_left"]
