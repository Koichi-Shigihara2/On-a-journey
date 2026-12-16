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


def test_cross_reference_does_not_cut_the_stored_section_but_old_rule_is_unchanged():
    cfg = SECTION_PATTERNS["mda"]
    args = (_10k("cash"), cfg["annual_item_re"], cfg["annual_next_res"], cfg["annual_anchor_re"])
    _, old = extract_item_section(*args, max_chars=100_000)
    _, new = extract_item_section(*args, max_chars=100_000, skip_cross_refs=True)
    assert "Liquidity and Capital Resources" not in old          # 「Part II, Item 8.」の手前で切れる（TAIL の抜粋の規則）
    assert "Liquidity and Capital Resources cash" in new and "Quantitative" not in new
    assert new.startswith(old)
    # 保存の節に今の規則をもう一度かけると、全文から切ったものと同じになる
    _, again = extract_item_section(new, *args[1:], max_chars=100_000)
    assert again == old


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
    assert set(annual["sections"]) == {"mda", "risk_factors", "legal_proceedings"} and annual["period"] == "2025FY"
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
    for name in ("SEC_Data_Update.yml", "TANUKI_TAIL_SEC_Items.yml"):
        with open(f"{store.REPO_ROOT}/.github/workflows/{name}", encoding="utf-8") as f:
            assert "git add common/filing_text/data/" in f.read()
