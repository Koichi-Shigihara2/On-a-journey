"""[[EVENT-RISK-UNMODELED-1]] 案A（2026-12-16）: 提出の一覧から出来事の印を作る common/event_marks.py。

印は参考表示だけで、判定・理論株価・funda・stage には入れない（最後のテストで固定）。
"""
import datetime as dt
import os
import subprocess

from common import event_marks as em
from common.sec_data import submissions

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TODAY = dt.date(2026, 12, 16)


def _recent(*rows):
    cols = ("form", "filingDate", "items", "accessionNumber", "primaryDocument")
    return {c: [r[i] for r in rows] for i, c in enumerate(cols)}


def _r(form, date, items="", accn=None, doc="d.htm"):
    return (form, date, items, accn or f"0001-26-{date.replace('-', '')}", doc)


def test_marked_events_and_ignored_items():
    recent = _recent(
        _r("NT 10-Q", "2026-12-04"),
        _r("8-K", "2026-12-01", "4.01,9.01"),
        _r("8-K", "2026-11-01", "4.02,2.05,1.03,3.01"),
        _r("8-K", "2026-10-01", "2.02,9.01"),      # 印にしない項目は一覧にも出さない
        _r("10-Q", "2026-09-01"),
        _r("NT 10-K", "2025-12-01"),               # 1年より前
    )
    events = em.events_from_recent(recent, "1045810", TODAY)
    assert sorted(e["code"] for e in events) == ["1.03", "2.05", "3.01", "4.01", "4.02", "NT 10-Q"]
    assert all(e["marked"] for e in events)
    assert events[0]["code"] == "NT 10-Q"
    assert events[0]["url"] == "https://www.sec.gov/Archives/edgar/data/1045810/000126" + "20261204/d.htm"


def test_502_is_listed_and_marked_only_when_body_matches(tmp_path):
    recent = _recent(_r("8-K", "2026-12-10", "5.02", "a-1"), _r("8-K", "2026-12-09", "5.02", "a-2"))
    docs = {"a-1": "<p>Item 5.02. Mr. Huang resigned as President and Chief Executive Officer.</p> SIGNATURE",
            "a-2": "<p>Item 5.02. The Board elected a new director.</p> SIGNATURE"}
    calls = []

    def fetch(url):
        calls.append(url)
        return docs["a-1" if "/a1/" in url else "a-2"]

    # 本文を読まない回（週1の全銘柄）は、5.02 は一覧に出るが印なし
    first = em.update_ticker("NVDA", "1045810", recent, today=TODAY, out_dir=str(tmp_path))
    assert [e["marked"] for e in first["events"]] == [False, False]
    # 本文を読む回（保有）
    second = em.update_ticker("NVDA", "1045810", recent, today=TODAY, out_dir=str(tmp_path), fetch_document=fetch)
    assert [e["marked"] for e in second["events"]] == [True, False]
    assert second["events"][0]["label"] == em.OFFICER_LABEL_HIT
    assert len(calls) == 2
    # 読んだ提出はもう読まない。本文を読まない回の作り直しでも印が残る
    third = em.update_ticker("NVDA", "1045810", recent, today=TODAY, out_dir=str(tmp_path), fetch_document=fetch)
    fourth = em.update_ticker("NVDA", "1045810", recent, today=TODAY + dt.timedelta(days=1), out_dir=str(tmp_path))
    assert len(calls) == 2
    assert third["events"] == fourth["events"] == second["events"]
    assert fourth["updated_at"] == TODAY.isoformat()      # 出来事が同じなら書き直さない


def test_502_body_fetch_failure_is_retried(tmp_path):
    recent = _recent(_r("8-K", "2026-12-10", "5.02", "a-1"))
    out = em.update_ticker("X", "1", recent, today=TODAY, out_dir=str(tmp_path), fetch_document=lambda u: None)
    assert "officer_checked" not in out["events"][0]
    out = em.update_ticker("X", "1", recent, today=TODAY, out_dir=str(tmp_path),
                           fetch_document=lambda u: "5.02 the Chief Financial Officer will step down.")
    assert out["events"][0]["marked"] is True


def test_officer_rule():
    assert em.officer_change("Item 5.02 the Board reinstated Jen-Hsun Huang as President and Chief Executive Officer.")
    assert em.officer_change("5.02 Ms. Kress was appointed interim Chief Executive Officer.")
    assert not em.officer_change("5.02 The Company's General Counsel resigned.")
    assert not em.officer_change("5.02 A director resigned. SIGNATURE /s/ Chief Executive Officer")


def test_notices_are_new_marked_and_sent_once():
    data = {"events": [
        {"date": "2026-12-28", "code": "4.01", "marked": True, "label": "監査法人の交代", "url": "u1"},
        {"date": "2026-12-28", "code": "5.02", "marked": False, "label": "役員", "url": "u2"},
        {"date": "2026-12-28", "code": "2.05", "marked": True, "label": "削減", "url": "u3", "notified_at": "2026-12-28"},
        {"date": "2026-12-18", "code": "4.02", "marked": True, "label": "訂正", "url": "u4"},   # 古いものは送らない
    ]}
    pending = em.pending_notices(data, dt.date(2026, 12, 29))
    assert [e["url"] for e in pending] == ["u1"]
    text = em.notice_message({"ONDS": pending})
    assert "ONDS" in text and "監査法人の交代" in text and "u1" in text
    long = em.notice_message({"A": [{"date": "d", "label": "x" * 200, "url": "u"}] * 30})
    assert len(long) <= 2000 and "ほか" in long


def test_events_filed_before_publication_are_never_notified():
    """公開の初回に、公開前の提出（NVDA 2026-12-09 等）を通知しない。"""
    data = {"events": [{"date": d, "marked": True, "label": "x", "url": d} for d in ("2026-12-09", "2026-12-15", "2026-12-16")]}
    assert [e["date"] for e in em.pending_notices(data, TODAY)] == ["2026-12-16"]


def test_rss_monitor_notifies_once(tmp_path, monkeypatch):
    import src.tail.edgar_rss_monitor as erm
    sent = []
    monkeypatch.setattr(em, "OUT_DIR", str(tmp_path))
    monkeypatch.setattr(erm, "get_submissions", lambda cik, label="": {
        "filings": {"recent": _recent(_r("8-K", "2026-12-16", "4.01"))}})
    monkeypatch.setattr(erm, "send_discord", lambda m: sent.append(m) or True)
    for _ in range(2):
        erm.update_event_marks(["ONDS"], {"ONDS": "1"}, TODAY)
    assert len(sent) == 1
    assert em.load("ONDS", str(tmp_path))["events"][0]["notified_at"] == TODAY.isoformat()


def test_submissions_are_fetched_once_per_cik(monkeypatch):
    calls = []

    class R:
        def raise_for_status(self):
            pass

        def json(self):
            return {"filings": {"recent": {"form": ["10-Q", "10-K", "10-Q"], "accessionNumber": ["a", "b", "c"],
                                          "filingDate": ["2026-11-01", "2026-03-01", "2025-11-01"],
                                          "reportDate": ["2026-09-30", "2025-12-31", "2025-09-30"],
                                          "primaryDocument": ["a.htm", "b.htm", "c.htm"]}}}

    monkeypatch.setattr(submissions, "_CACHE", {})
    monkeypatch.setattr(submissions, "sec_get", lambda url, label="", **k: calls.append(url) or R())
    q = submissions.recent_filings("0000000001", "10-q", count=5, after_date="2025-12-31")
    k = submissions.recent_filings("1", "10-K")
    assert [f["accession"] for f in q] == ["a"]
    assert (k[0]["primary_document"], k[0]["filing_date"]) == ("b.htm", "2026-03-01")
    assert calls == ["https://data.sec.gov/submissions/CIK0000000001.json"]


def test_ctrl_reads_item9a_when_10k_is_newer(monkeypatch):
    import src.tail.sec_ctrl_fetcher as scf

    def filings(cik, form="10-Q", count=1, after_date=None):
        filed = {"10-Q": "2025-11-01", "10-K": "2026-02-20"}[form]
        return [{"accession": "0-1", "filing_date": filed, "report_date": "2025-12-31", "primary_document": "k.htm"}]

    class R:
        text = ("<p>See Item 9A. Controls and Procedures for details.</p>" + "<p>filler</p>" * 50 +
                "<p>Item 9A. Controls and Procedures. Our disclosure controls and procedures were not effective "
                "due to a material weakness.</p>" + "<p>x</p>" * 100 + "<p>Item 9B. Other Information</p>")

    monkeypatch.setattr(scf, "_get_recent_filings", filings)
    from common.filing_text import store
    from common.filing_text.extract import extract_item9a_ctrl, strip_html
    # 本文は common/filing_text の保存から読む（ctrl は自分で取らない）。保存の中身は取得した本文から作る
    monkeypatch.setattr(scf._filing_store, "get_or_fetch", lambda ticker, cik, filing, form, *a, **k: {
        "sections": store.build_sections(form, strip_html(R.text))})
    monkeypatch.setattr(scf, "_stored_latest", lambda t: None)
    monkeypatch.setattr(scf, "_translate_excerpt", lambda *a, **k: None)
    out = scf.fetch_ctrl("X", "1")
    assert out["form"] == "10-K" and out["effective"] is False
    assert out["item4_excerpt"].startswith("Item 9A. Controls and Procedures. Our disclosure")
    assert extract_item9a_ctrl("Item 4. Controls and Procedures") == ""
    assert not hasattr(scf, "_edgar_get") and not hasattr(scf, "_extract_item9a_ctrl")      # 自分で本文を取る写しは無い


def test_event_marks_are_not_read_by_judgement_code():
    """印を読むのは画面3つと TAIL の RSS Monitor だけ。判定・理論株価・funda・stage のコードは読まない。"""
    out = subprocess.run(["git", "grep", "-l", "event_marks", "--", "src", "common", "docs/*.html", "docs/*.js", "scripts/*.py"],
                         cwd=REPO, capture_output=True, text=True, encoding="utf-8").stdout.split()
    allowed = {
        "common/event_marks.py",                       # 書き手
        "common/ai_reference/bear_story_build.py",     # 弱気の筋書きの材料（AI の参考表示。判定には入れない。tests/test_bear_story.py）
        "common/sec_data/fetcher.py",                  # 週1の書き手の呼び出し
        "src/tail/edgar_rss_monitor.py",               # 毎日の書き手の呼び出しと通知
        "docs/portfolio/tail/index.html",
        "docs/portfolio/tail/detail.html",
        "docs/value-monitor/tanuki_valuation/stock.html",
        "src/market/rates/credit_single.py",          # 金利画面の個別企業の信用の弱り（表示用。確定の印を読むだけで、判定・理論株価には入れない。CREDIT_MONITOR_STEP0）
    }
    assert set(out) - {p for p in out if p.startswith("scripts/inventory/")} <= allowed, out
