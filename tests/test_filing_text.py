"""開示の本文の保存（common/filing_text、[[STONKS-DEFICIT-REALITY-EPIC-1]] ③、2026-12-17）。

作った値だけで確かめる（ネットワークは使わない）。
"""
import json

from common.filing_text import store
from common.filing_text.extract import SECTION_PATTERNS, extract_item_section
from common.system_health import _check_t

_BODY = "Management s Discussion and Analysis of Financial Condition. The following discussion " + "x " * 150


def _10k(extra=""):
    return ("Item 1A. Risk Factors\n" + "risk " * 100 + "\nItem 1B. Unresolved Staff Comments\nNone.\n"
            "Item 3. Legal Proceedings\nLegal Proceedings text " + "y " * 1500 + "\nItem 4. Mine Safety\n"
            "Item 7. " + _BODY + " included in Part II, Item 8. of this report. See Item 7A. below.\n"
            "Liquidity and Capital Resources " + extra + "\nItem 7A. Quantitative disclosures\n")


def _10q():
    return ("Item 2. " + _BODY + "\nItem 3. Quantitative disclosures\nPART II - OTHER INFORMATION\n"
            "Item 1. Legal Proceedings\nNone.\nItem 1A. Risk Factors\nNo material changes.\nItem 2. Unregistered Sales\n")


def _row(form, accn, report, filed):
    return {"form": form, "accession": accn, "report_date": report, "filing_date": filed, "primary_document": "d.htm", "items": ""}


def _recent(rows):
    keys = {"form": "form", "accession": "accessionNumber", "report_date": "reportDate", "filing_date": "filingDate",
            "primary_document": "primaryDocument", "items": "items"}
    return {sec: [r[k] for r in rows] for k, sec in keys.items()}


def _quarters(n):
    """新しい順の n 本の 10-Q。"""
    return [_row("10-Q", f"0001-26-{i:06d}", f"{2026 - i // 4}-{[12, 9, 6, 3][i % 4]:02d}-28", f"{2027 - i // 4}-{12 - i % 4:02d}-01")
            for i in range(n)]


def test_cross_reference_does_not_cut_the_section_by_default():
    cfg = SECTION_PATTERNS["mda"]
    args = (_10k("cash"), cfg["annual_item_re"], cfg["annual_next_res"], cfg["annual_anchor_re"])
    _, old = extract_item_section(*args, max_chars=100_000, skip_cross_refs=False)       # 直す前の規則
    _, new = extract_item_section(*args, max_chars=100_000)                              # 既定＝見出しの Item だけを境目にする
    assert "Liquidity and Capital Resources" not in old          # 「Part II, Item 8.」の手前で切れる（直す前の規則）
    assert "Liquidity and Capital Resources cash" in new and "Quantitative" not in new
    assert new.startswith(old)
    # 保存の節に同じ規則をもう一度かけても、同じ節になる（TAIL の抜粋は保存の節から作る）
    _, again = extract_item_section(new, *args[1:], max_chars=100_000)
    assert again == new


def test_sync_fetches_only_new_filings_and_keeps_two_sections(tmp_path):
    rows = [_row("10-K", "0001-26-000001", "2025-12-31", "2026-02-20"), _row("DEF 14A", "0001-26-000002", "2026-06-01", "2026-04-10"),
            _row("10-K/A", "0001-26-000003", "2025-12-31", "2026-03-01"), _row("8-K", "0001-26-000004", "", "2026-03-02")]
    calls = []

    def fetch(url):
        calls.append(url)
        return _10k()

    assert store.sync("TEST", "1", _recent(rows), str(tmp_path), fetch)["fetched"] == 2     # /A と 8-K は対象外
    assert store.sync("TEST", "1", _recent(rows), str(tmp_path), fetch) == {"fetched": 0, "stored": 2, "failed": 0, "removed": 0}
    assert len(calls) == 2
    annual = store.load("TEST", "0001-26-000001", str(tmp_path))
    assert set(annual["sections"]) == {"mda", "risk_factors", "legal_proceedings", "controls"} and annual["period"] == "2025FY"
    assert annual["sections"]["legal_proceedings"]["chars"] == store.LEGAL_CHARS
    proxy = store.load("TEST", "0001-26-000002", str(tmp_path))
    assert proxy["period"] == "2026DEF14A" and set(proxy["sections"]) == {"proxy"}


def test_failed_fetch_writes_nothing_and_missing_section_is_kept_as_missing(tmp_path):
    rows = [_row("10-Q", "0001-26-000005", "2026-06-30", "2026-08-01")]
    assert store.sync("TEST", "1", _recent(rows), str(tmp_path), lambda url: None)["failed"] == 1
    assert store.stored("TEST", str(tmp_path)) == {}
    store.sync("TEST", "1", _recent(rows), str(tmp_path), lambda url: "no headings here")
    record = store.load("TEST", "0001-26-000005", str(tmp_path))
    assert {s["status"] for s in record["sections"].values()} == {"missing"}
    assert {s["text"] for s in record["sections"].values()} == {""}


def test_retention_keeps_latest_eight_periodic_filings(tmp_path):
    rows = _quarters(10)
    for row in reversed(rows):
        store.get_or_fetch("TEST", "1", row, "10-Q", str(tmp_path), lambda url: _10k())
    assert store.prune("TEST", str(tmp_path)) == 2
    assert set(store.stored("TEST", str(tmp_path))) == {r["accession"] for r in rows[:store.KEEP_PERIODIC]}


def test_health_check_warns_when_latest_report_is_not_stored(tmp_path):
    data, sec = tmp_path / "data", tmp_path / "sec"
    (sec / "TEST").mkdir(parents=True)
    store.sync("TEST", "1", _recent([_row("10-Q", "0001-26-000005", "2026-06-30", "2026-08-01")]), str(data), lambda url: _10q())

    def submissions(*dates):
        (sec / "TEST" / "submissions.json").write_text(
            json.dumps({"accn_to_reportdate": {str(i): d for i, d in enumerate(dates)}}), encoding="utf-8")
        return _check_t(str(data), str(sec), ["TEST"])

    assert submissions("2026-03-31", "2026-06-30")["ok"]
    stale = submissions("2026-09-30")
    assert not stale["ok"] and "TEST の 2026-09-30 期の書類が保存に無い" in stale["detail"]
    assert "保存が無い" in _check_t(str(data), str(sec), ["NONE"])["detail"]


def test_workflows_commit_the_store():
    for name in ("SEC_Data_Update.yml", "TANUKI_TAIL_SEC_Items.yml", "TANUKI_TAIL_SEC_Ctrl.yml", "TANUKI_TAIL_RSS_Monitor.yml"):
        with open(f"{store.REPO_ROOT}/.github/workflows/{name}", encoding="utf-8") as f:
            assert "git add common/filing_text/data/" in f.read()


def test_controls_section_skips_table_of_contents_and_reads_item_9a_for_10k():
    from common.filing_text.extract import extract_controls
    toc = "Item 4.\nControls and Procedures\n37\nPART II OTHER INFORMATION\nItem 1.\nLegal Proceedings\n38\nItem 1A.\nRisk Factors\n38\n"
    body = ("filler " * 300 + "\nITEM 4. CONTROLS AND PROCEDURES\nOur disclosure controls and procedures were effective as of June 30, 2026. "
            + "more " * 200 + "\nITEM 5. OTHER INFORMATION\nNone.\n")
    text = extract_controls(toc + body, "10-Q")
    assert text.startswith("ITEM 4. CONTROLS AND PROCEDURES") and "were effective" in text and len(text) <= store.CONTROLS_CHARS
    assert extract_controls("nothing here", "10-Q") == ""                         # 見出しが無ければ空（本文の先頭で代えない）
    k = "Item 9A. Controls and Procedures. We concluded controls were not effective. " + "x " * 200 + "Item 9B. Other Information"
    assert extract_controls("see Item 9A. Controls and Procedures here. " + k, "10-K").startswith("Item 9A. Controls and Procedures. We concluded")
    record = store.build_sections("10-Q", toc + body)
    assert record["controls"]["status"] == "ok" and record["controls"]["text"] == text


def test_press_release_8k_is_kept_only_for_held_tickers_and_pruned_to_eight():
    """8-K の Item 2.02 の Exhibit 99 は保有銘柄だけ・直近8本（8四半期）。Item 2.02 でない 8-K は対象外。"""
    from common.filing_text import store
    forms, items, accns, fdates = [], [], [], []
    for i in range(12):
        forms.append("8-K"); items.append("2.02,9.01" if i % 2 == 0 else "5.02"); accns.append(f"0000000000-26-{i:06d}"); fdates.append(f"2026-{12 - i:02d}-01")
    recent = {"form": forms, "items": items, "accessionNumber": accns, "filingDate": fdates, "reportDate": [""] * 12, "primaryDocument": ["x.htm"] * 12}
    assert store.wanted_filings(recent) == []                                   # 保有でない銘柄には取らない
    rows = store.wanted_filings(recent, press=True)
    assert [r["accession"] for r in rows] == accns[0::2]                         # 2.02 の6本だけ（8本に満たない）
    assert store.is_earnings_8k({"form": "8-K", "items": "2.02,9.01"}) and not store.is_earnings_8k({"form": "8-K", "items": "12.02"})


def test_press_release_without_ex99_is_stored_as_missing_and_not_refetched(tmp_path):
    from common.filing_text import store
    filing = {"accession": "0000000000-26-000001", "primary_document": "x.htm", "report_date": "", "filing_date": "2026-08-05", "items": "2.02"}
    calls = []
    rec = store.get_or_fetch("TST", "1", filing, "8-K", str(tmp_path), fetch=lambda u: calls.append(u), fetch_index=lambda u: "<html>no exhibits</html>")
    assert rec["sections"]["press"]["status"] == "missing" and calls == []
    assert store.load("TST", filing["accession"], str(tmp_path))                 # 次の回は保存から（取りに行かない）
    # 提出の一覧ページが取れないときは何も書かない
    other = dict(filing, accession="0000000000-26-000002")
    assert store.get_or_fetch("TST", "1", other, "8-K", str(tmp_path), fetch_index=lambda u: None) is None
    assert not store.load("TST", other["accession"], str(tmp_path))


def test_section_does_not_start_at_a_cross_reference_in_an_earlier_item():
    """Item 1 の本文中の「Refer to Item 1A. Risk Factors」「titled Item 1A. Risk Factors」を節の開始にしない（2026-12-18、10-K 13本で節の頭が Item 1 の途中だった）。"""
    cfg = SECTION_PATTERNS["risk_factors"]
    doc = ("Item 1. Business\nSee the section titled Item 1A. Risk Factors in this report. Human Capital\nOur employees " + "z " * 80 + "\n"
           "Refer to Item 1A. Risk Factors\nfor a discussion. Included in Part I, Item 1A. Risk Factors of this report.\n"
           "Item 1A. Risk Factors\nThe real section starts here. " + "risk " * 100 + "\nItem 1B. Unresolved Staff Comments\nNone.\n")
    args = (doc, cfg["annual_item_re"], cfg["annual_next_res"], cfg["annual_anchor_re"])
    _, new = extract_item_section(*args, max_chars=100_000)
    assert new.startswith("Item 1A. Risk Factors\nThe real section starts here.") and "Human Capital" not in new
    _, old = extract_item_section(*args, max_chars=100_000, skip_cross_refs=False)       # 直す前の規則は Item 1 の途中から始まる
    assert "Human Capital" in old
