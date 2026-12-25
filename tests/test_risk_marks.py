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
        "common/ai_reference/bear_story_build.py",   # 弱気の筋書きの材料（AI の参考表示。判定には入れない。tests/test_bear_story.py）
        "src/tail/sec_ctrl_fetcher.py",        # TAIL の ctrl が内部統制の判定 assess_controls を呼ぶ（TAIL の表示用。判定・理論株価には入れない）
        "src/market/rates/credit_single.py",          # 金利画面の個別企業の信用の弱り（表示用。確定の印を読むだけで、判定・理論株価には入れない。CREDIT_MONITOR_STEP0）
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


# ── DEF 14A（委任状）の印: 関連当事者の取引・親族・議決権の集中（2026-12-18） ──

def _proxy(text, accn="0001-26-000009", filed="2026-04-01"):
    return {"ticker": "TEST", "form": "DEF 14A", "period": "2026DEF14A", "accession": accn, "filing_date": filed, "report_date": "",
            "sections": {"proxy": {"status": "ok", "chars": len(text), "text": text}}}


def _pm(text, kind):
    return next((m for m in rm.marks_for_proxy(_proxy(text)) if m["kind"] == kind), None)


def test_related_party_reads_only_the_related_person_section_and_skips_pay_and_thresholds():
    body = ("Summary\nRecord revenue of $63.9 billion and free cash flow of $26.9 billion. The CEO received a salary of $1,000,000.\n"
            "Certain Relationships and Related Person Transactions\n"
            "Our policy covers any transaction in which the amount involved exceeds $120,000. "
            "We paid $1.3 million to Acme Aviation LLC, owned by our CEO, for use of an aircraft in 2025. "
            "Our CEO received an annual base salary of $500,000.\nOther Matters\nWe paid $9 million to Elsewhere Inc. for services.")
    m = _pm(body, "related_party")
    assert m["state"] == "disclosed" and m["count"] == 1 and "Acme Aviation" in m["evidence"][0]
    assert "63.9 billion" not in str(m) and "Elsewhere" not in str(m)             # 節の外・報酬・業績の文は拾わない
    none = _pm("Certain Relationships and Related Person Transactions\nSince January 1, 2025 there were no transactions in which we were a participant.", "related_party")
    assert none["state"] == "none_stated" and none["marked"] is False and none["evidence"] == []


def test_family_marks_a_relative_working_for_the_company_but_not_the_no_family_statement_or_definitions():
    yes = _pm("Employment. Michael Doe, the brother of Jane Doe, our Chief Development Officer, has been employed by us since 2023.", "family")
    assert yes["state"] == "disclosed" and "brother" in yes["evidence"][0]
    assert _pm("There are no family relationships between any of our directors or executive officers.", "family") is None
    assert _pm("Immediate family member means any child, stepchild, parent, brother or sister of a director, employed or not.", "family") is None


def test_voting_control_controlled_concentrated_and_dual_class_and_ignores_quorum_and_other_holders():
    assert _pm("We are a controlled company within the meaning of Nasdaq rules.", "voting_control")["state"] == "controlled"
    assert _pm("We could become a controlled company in the future. We are not a controlled company.", "voting_control") is None
    assert _pm("Class B common stock is entitled to ten votes per share and Class A to one vote per share.", "voting_control")["state"] == "dual_class"
    conc = _pm("The Founders beneficially own shares representing 49.9% of the total voting power of our capital stock.", "voting_control")
    assert conc["state"] == "concentrated" and conc["top_voting_pct"] == 49.9
    assert _pm("A quorum requires holders of 51% of the voting power. Holders of 60% of the votes are required to approve.", "voting_control") is None
    assert _pm("Mr. Smith owns shares representing 49% of the voting power of FMR LLC.", "voting_control") is None      # 別の会社の議決権


def test_proxy_marks_are_in_the_file_and_health_check_u_follows_the_newest_proxy(tmp_path):
    data, out = tmp_path / "data", tmp_path / "out"
    store._save({**_rec("2026Q3", accn="0001-26-000003"), "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    store._save({**_proxy("We are a controlled company within the meaning of Nasdaq rules."), "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    new = rm.update_ticker("TEST", str(data), str(out))
    assert new["rule_version"] == rm.RULE_VERSION and new["proxy"]["latest"] == {"related_party": "none", "family": "none", "voting_control": "controlled"}
    assert [m["kind"] for m in new["proxy"]["marks"]] == ["voting_control"]
    ok = _check_u(str(out), str(data), ["TEST"])
    assert ok["ok"] and "voting_control=controlled" in ok["detail"]
    store._save({**_proxy("Nothing.", accn="0001-27-000001", filed="2027-04-01"), "period": "2027DEF14A", "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    stale = _check_u(str(out), str(data), ["TEST"])
    assert not stale["ok"] and "DEF 14A 2026DEF14A まで" in stale["detail"]


_T = "{} could adversely affect our business, financial condition and results of operations if it were to occur."


def _risk(*names):
    return "\n".join(_T.format(n) for n in names) + "\n"


def _rf(period, form, names, accn):
    year = 2000 + int(accn.split("-")[1])
    r = _rec(period, risk=_risk(*names) + "padding text " * 1000, form=form, accn=accn, report=f"{year}-12-31", filed=f"{year + 1}-02-20")
    r["sections"]["risk_factors"]["chars"] = len(r["sections"]["risk_factors"]["text"])
    return r


def test_risk_titles_and_changes_new_and_removed_against_the_previous_same_form():
    a = ["Our reliance on a limited number of customers", "Our exposure to supply chain disruption in Asia", "Our dependence on key personnel"]
    prior = _rf("2025Q4", "10-K", a, "0001-25-000001")
    cur = _rf("2026Q4", "10-K", a[:2] + ["Our pending acquisition of a large competitor"], "0001-26-000001")
    ch = rm.risk_factor_changes(cur, prior)
    assert ch["new_count"] == 1 and "pending acquisition" in ch["new"][0] and ch["removed_count"] == 1 and "key personnel" in ch["removed"][0]
    assert ch["titles"] == 3 and ch["vs_period"] == "2025Q4"
    assert rm.risk_factor_changes(cur, None) is None                                      # 前の書類が無ければ比べない
    short = _rec("2026Q4", risk=_risk(*a), form="10-K")                                   # 節が短い（取れていない）ときは比べない
    short["sections"]["risk_factors"]["chars"] = len(short["sections"]["risk_factors"]["text"])
    assert rm.risk_factor_changes(short, prior) is None
    reworded = _rf("2026Q4", "10-K", [a[0].replace("a limited number", "a small number") , a[1], a[2]], "0001-26-000002")
    assert rm.risk_factor_changes(reworded, prior)["new_count"] == 0                      # 言い回しの小さな違いは新しい見出しにしない


def test_liquidity_sentences_need_a_word_and_a_number():
    mda = ("Overview text without anything. Liquidity and Capital Resources " + "filler. " * 400 +
           "Our cash and cash equivalents were $207.6 million as of September 30, 2026. We have a credit facility. "
           "The convertible notes of $300.0 million mature in 2029. Refer to Item 7 for the credit facility of $50 million.")
    out = rm.liquidity_sentences(_rec(mda=mda))
    assert out["count"] == 2 and "$207.6 million" in out["sentences"][0] and all(any(c.isdigit() for c in s) for s in out["sentences"])
    assert rm.liquidity_sentences({**_rec(), "sections": {"mda": {"status": "missing", "text": ""}}}) is None


def test_evidence_prefers_the_sentence_that_states_the_weakness():
    long_unrelated = "We expect our general and administrative expenses to increase as we remediate the material weakness and grow " + "word " * 40 + "."
    stated = "Management identified a material weakness in internal control over financial reporting."
    m = _state(_rec(mda=long_unrelated + " " + stated), "material_weakness")
    assert m["evidence"][0].startswith("Management identified a material weakness")


def test_build_has_changes_and_liquidity_and_judgement_code_does_not_read_them(tmp_path):
    data, out = tmp_path / "data", tmp_path / "out"
    a = ["Our reliance on a limited number of customers", "Our dependence on key personnel"]
    for r in (_rf("2025Q4", "10-K", a, "0001-25-000001"), _rf("2026Q4", "10-K", a + ["Our pending acquisition of a large competitor"], "0001-26-000001")):
        store._save({**r, "extractor_version": store.EXTRACTOR_VERSION}, str(data))
    res = rm.update_ticker("TEST", str(data), str(out))
    assert res["risk_factor_changes"]["10-K"]["new_count"] == 1 and "10-Q" not in res["risk_factor_changes"]
    assert res["rule_version"] == rm.RULE_VERSION


def test_a_heading_found_in_the_other_filing_text_is_not_new():
    a = ["Our reliance on a limited number of customers", "Our dependence on key personnel"]
    prior = _rf("2025Q4", "10-K", a, "0001-25-000001")
    # 前の書類では、同じ文が見出しとして取れない形（短く切れた行）で本文に入っている
    broken = _T.format(a[1]).replace(" and results", "\nand results")
    prior["sections"]["risk_factors"]["text"] = _risk(a[0]) + broken.replace("\n", " ") + "\n" + "padding text " * 1000 + _T.format(a[1])
    cur = _rf("2026Q4", "10-K", a + ["Our pending acquisition of a large competitor"], "0001-26-000001")
    ch = rm.risk_factor_changes(cur, prior)
    assert ch["new_count"] == 1 and "pending acquisition" in ch["new"][0]
    gone = _rf("2026Q4", "10-K", ["Our reliance on a limited number of customers"], "0001-26-000002")
    prior["sections"]["risk_factors"]["text"] = prior["sections"]["risk_factors"]["text"] + "\n" + _T.format("Our brand new risk about tariffs")
    assert rm.risk_factor_changes(gone, prior)["removed_count"] >= 1
