"""リスクの印（common/risk_marks.py、[[STONKS-DEFICIT-REALITY-EPIC-1]] ④ のデータの側、2026-12-17）。

作った本文だけで確かめる（ネットワークは使わない）。
"""
import subprocess

from common import risk_marks as rm
from common.filing_text import store
from common.system_health import _check_u

REPO = store.REPO_ROOT


def _rec(period="2026Q3", mda="", risk="", accn="0001-26-000001", form="10-Q", report="2026-09-30", filed="2026-11-01"):
    return {"ticker": "TEST", "form": form, "period": period, "accession": accn, "filing_date": filed, "report_date": report,
            "sections": {"mda": {"status": "ok", "text": mda}, "risk_factors": {"status": "ok", "text": risk}}}


def _state(record, kind):
    return {m["kind"]: m for m in rm.marks_for_record(record)}.get(kind)


def test_going_concern_doubt_alleviated_hypothetical_and_unclear():
    doubt = _rec(mda="These financial results raise substantial doubt about our ability to continue as a going concern.")
    assert _state(doubt, "going_concern")["state"] == "doubt" and _state(doubt, "going_concern")["marked"]
    not_alleviated = _rec(mda="There is substantial doubt that the funding plans will succeed and the conditions have not been alleviated.")
    assert _state(not_alleviated, "going_concern")["state"] == "doubt"
    relieved = _rec(mda="Management concluded that substantial doubt existed. Management has concluded that substantial doubt about the "
                        "Company s ability to continue as a going concern no longer exists.")
    assert _state(relieved, "going_concern")["state"] == "alleviated" and not _state(relieved, "going_concern")["marked"]
    # リスク要因の定型（仮定の文）は印にしない。ただの「going concern」（財務諸表の作成の前提）も印にしない
    hypothetical = _rec(risk="If we cannot raise funds, our auditor may express substantial doubt about our ability to continue as a going concern.",
                        mda="The statements were prepared assuming that we will continue as a going concern.")
    assert _state(hypothetical, "going_concern") is None
    unclear = _rec(mda="The Company evaluated substantial doubt for the period.")
    assert _state(unclear, "going_concern")["state"] == "unclear" and not _state(unclear, "going_concern")["marked"]


def test_material_weakness_identified_remediated_and_definitions_are_not_marks():
    identified = _rec(risk="We have identified material weaknesses in our internal control over financial reporting.")
    assert _state(identified, "material_weakness")["state"] == "identified"
    remediating = _rec(mda="We invest in our control environment to remediate the existing material weaknesses.")
    assert _state(remediating, "material_weakness")["state"] == "identified"
    remediated = _rec(risk="The material weakness identified in 2024 has been remediated as of December 31, 2025.")
    assert _state(remediated, "material_weakness")["state"] == "remediated" and not _state(remediated, "material_weakness")["marked"]
    nothing = _rec(risk="A material weakness is a deficiency in internal control. We cannot assure you that there will not be material weaknesses "
                        "in the future. This assessment will need to include disclosure of any material weaknesses identified by management.")
    assert _state(nothing, "material_weakness") is None


def test_atm_needs_a_program_or_a_sale_not_a_bare_word():
    program = _rec(mda="In September 2026, we entered into an Equity Distribution Agreement under which we may sell up to 35 million shares of "
                       "our Class A common stock through an ATM Program.")
    m = _state(program, "atm")
    assert m["state"] == "program" and "ATM Program" in m["evidence"][0] and "amounts_in_text" not in m
    assert _state(_rec(risk="We may in the future use at-the-market offerings."), "atm") is None
    assert _state(_rec(mda="We execute sales agreements to transfer ownership of the tools to the equipment lender."), "atm") is None


def test_evidence_is_original_text_and_clipped_around_the_phrase():
    long = "Filler words. " * 5 + "x" * 600 + " we entered into a Sales Agreement to sell shares of common stock at-the-market. " + "y" * 600
    m = _state(_rec(mda=long), "atm")
    assert len(m["evidence"][0]) <= rm.EVIDENCE_CHARS + 2 and "at-the-market" in m["evidence"][0]
    page = _rec(mda="We have identified a material weakness. 34 Table of Contents In 2026 we entered into a Sales Agreement for shares of common stock.")
    assert all("Table of Contents" not in e for mk in rm.marks_for_record(page) for e in mk["evidence"])


def test_build_reads_only_stored_periodic_filings_and_writes_only_when_changed(tmp_path):
    data, out = tmp_path / "data", tmp_path / "out"
    for r in (_rec("2026Q3", risk="We have identified material weaknesses in our internal control.", accn="0001-26-000003"),
              _rec("2026Q2", mda="Nothing here.", accn="0001-26-000002", report="2026-06-30", filed="2026-08-01"),
              _rec("2026DEF14A", risk="We have identified material weaknesses.", accn="0001-26-000009", form="DEF 14A", report="", filed="2026-04-01")):
        store._save({**r, "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    new = rm.update_ticker("TEST", str(data), str(out))
    assert new["latest_period"] == "2026Q3" and new["periods_read"] == ["2026Q3", "2026Q2"]       # DEF 14A は読まない
    assert new["latest"] == {"going_concern": "none", "material_weakness": "identified", "atm": "none"}
    assert [m["period"] for m in new["marks"]] == ["2026Q3"]
    path = rm.path_for("TEST", str(out))
    before = (path, __import__("os").stat(path).st_mtime_ns)
    rm.update_ticker("TEST", str(data), str(out))
    assert __import__("os").stat(path).st_mtime_ns == before[1]                                      # 同じ内容なら書き直さない
    assert rm.update_ticker("NONE", str(data), str(out))["periods_read"] == [] and rm.load("NONE", str(out)) is None


def test_health_check_u_warns_for_missing_or_stale_marks(tmp_path):
    data, out = tmp_path / "data", tmp_path / "out"
    store._save({**_rec("2026Q3", risk="We have identified material weaknesses.", accn="0001-26-000003"),
                 "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    assert "印のファイルが無い" in _check_u(str(out), str(data), ["TEST"])["detail"]
    rm.update_ticker("TEST", str(data), str(out))
    ok = _check_u(str(out), str(data), ["TEST"])
    assert ok["ok"] and "TEST:material_weakness" in ok["detail"]
    store._save({**_rec("2026Q4", accn="0001-26-000004", report="2026-12-31", filed="2027-02-01"),
                 "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    stale = _check_u(str(out), str(data), ["TEST"])
    assert not stale["ok"] and "TEST の印は 2026Q3 まで" in stale["detail"]


def test_risk_marks_are_not_read_by_judgement_code():
    """印を読むのは System Health と（これから作る）画面だけ。判定・理論株価・funda・stage のコードは読まない。
    8-K の出来事（人員削減・再編の 2.05）は event_marks の領分で、ここでは印にしない（二重にしない）。"""
    out = subprocess.run(["git", "grep", "-l", "risk_marks", "--", "src", "common", "docs/*.html", "docs/*.js", "scripts/*.py"],
                         cwd=REPO, capture_output=True, text=True, encoding="utf-8").stdout.split()
    allowed = {
        "common/risk_marks.py",                # 書き手
        "common/sec_data/fetcher.py",          # 週1の書き手の呼び出し
        "common/system_health.py",             # 本番の読み手 [U]
        "src/tail/sec_ctrl_fetcher.py",        # TAIL の ctrl が内部統制の判定 assess_controls を呼ぶ（TAIL の表示用。判定・理論株価には入れない）
    }
    assert set(out) - {p for p in out if p.startswith("scripts/inventory/")} <= allowed, out
    with open(f"{REPO}/common/risk_marks.py", encoding="utf-8") as f:
        src = f.read()
    assert "import event_marks" not in src and "from common.event_marks" not in src
    assert set(rm.KINDS) == {"going_concern", "material_weakness", "atm"}


def test_sec_data_update_commits_the_marks():
    with open(f"{REPO}/.github/workflows/SEC_Data_Update.yml", encoding="utf-8") as f:
        assert "docs/common/risk_marks/" in f.read()


def test_ctrl_and_risk_marks_share_one_control_judgement():
    """内部統制の検出式は risk_marks.py の1か所。TAIL の ctrl は assess_controls を呼ぶだけ（出力は前後で同じ）。"""
    import re
    from src.tail import sec_ctrl_fetcher as scf
    text = ("Our disclosure controls were not effective as of September 30, 2026 because of a material weakness. "
            "We also noted a significant deficiency.")
    assert scf._analyze_ctrl_text(text) == rm.assess_controls(text)
    got = rm.assess_controls(text)
    assert got["effective"] is False and len(got["material_weaknesses"]) == 1 and len(got["significant_deficiencies"]) == 1
    assert rm.assess_controls("Our disclosure controls were effective as of June 30.")["effective"] is True
    assert rm.assess_controls("Nothing about controls.")["effective"] is None
    with open(f"{REPO}/src/tail/sec_ctrl_fetcher.py", encoding="utf-8") as f:
        src = f.read()
    assert not re.search(r"re\.compile\([^)]*(?:weakness|effective)", src) and "assess_controls" in src
