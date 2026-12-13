"""[[INSTANCE-GAP-ANY-AGE-1]]（2026-12-12）: companyfacts に無い提出を instance から足す条件（報告期が保持期間の内・提出の新しさに依らない）、
表紙だけの行は「入っている」に数えない、Q4 の逆算のタグの別名、TTM の窓が最新の四半期に届くかの共通の判定。SEC は呼ばない"""
import datetime as dt

from common.sec_data import instance_reader as ir
from common.sec_data import q4_implied as q4
from common.sec_data import ttm_calculator as tc

TODAY = dt.date(2026, 12, 12)
_XML = b"""<?xml version="1.0"?>
<xbrl xmlns="http://www.xbrl.org/2003/instance" xmlns:us-gaap="http://fasb.org/us-gaap/2026" xmlns:dei="http://xbrl.sec.gov/dei/2026">
 <context id="p"><entity><identifier scheme="s">0000088941</identifier></entity><period><startDate>2026-04-27</startDate><endDate>2026-07-26</endDate></period></context>
 <us-gaap:Revenues contextRef="p" unitRef="usd" decimals="-3">341871000</us-gaap:Revenues>
 <dei:DocumentType contextRef="p">10-Q</dei:DocumentType>
 <dei:DocumentFiscalPeriodFocus contextRef="p">Q2</dei:DocumentFiscalPeriodFocus>
 <dei:DocumentFiscalYearFocus contextRef="p">2027</dei:DocumentFiscalYearFocus>
</xbrl>"""


def _cf(accns, source=None):
    rows = [{"end": "2026-10-25", "val": 1, "accn": a, "form": "10-Q", "filed": "2026-11-24"} for a in accns]
    if source:
        for r in rows:
            r["source"] = source
    return {"facts": {"us-gaap": {"Revenues": {"units": {"USD": rows}}}}}


def _sub(rows):
    return {"form": ["10-Q"] * len(rows), "accessionNumber": [r[0] for r in rows], "filingDate": [r[1] for r in rows],
            "reportDate": [r[2] for r in rows]}


def test_older_filing_than_latest_in_companyfacts_is_read(tmp_path):
    # SMTC 型: 後の提出（11-24）が先に companyfacts に入り、前の提出（8-26）の穴が残る
    cf = _cf(["NEW"])
    sub = _sub([("NEW", "2026-11-24", "2026-10-25"), ("OLD", "2026-08-26", "2026-07-26")])
    out = ir.augment_company_facts(88941, cf, sub, str(tmp_path), today=TODAY, fetch=lambda c, a: _XML, cover=False)
    assert out["gap"] == ["OLD"]
    assert any(r["accn"] == "OLD" and r["val"] == 341871000 and r["form"] == "10-Q" for r in cf["facts"]["us-gaap"]["Revenues"]["units"]["USD"])


def test_report_period_outside_retention_window_is_not_read(tmp_path):
    sub = _sub([("OLD", "2016-09-02", "2016-06-30")])
    calls = []
    out = ir.augment_company_facts(88941, _cf([]), sub, str(tmp_path), today=TODAY, fetch=lambda c, a: calls.append(a) or _XML, cover=False)
    assert out["gap"] == [] and calls == []


def test_cover_only_row_does_not_count_as_present():
    # 種類株の表紙の1行（source=instance_classes）だけが足された提出は、本体が companyfacts に入っていない
    assert ir.companyfacts_accns(_cf(["A"], source="instance_classes")) == set()
    assert ir.companyfacts_accns(_cf(["A"], source="instance")) == {"A"}
    assert ir.companyfacts_accns(_cf(["A"])) == {"A"}


def test_no_instance_is_cached_and_does_not_stop_the_others(tmp_path):
    sub = _sub([("NOINST", "2021-08-17", "2021-04-30"), ("OK", "2026-08-26", "2026-07-26")])
    calls = []

    def fake(cik, accn):
        calls.append(accn)
        if accn == "NOINST":
            raise ir.InstanceNotFound("no instance")
        return _XML
    cf = _cf([])
    out = ir.augment_company_facts(88941, cf, sub, str(tmp_path), today=dt.date(2026, 12, 12), fetch=fake, cover=False)
    assert out["gap"] == ["OK"]                                              # 先の提出が失敗でも後ろを読む
    calls.clear()
    ir.augment_company_facts(88941, _cf([]), sub, str(tmp_path), today=TODAY, fetch=fake, cover=False)
    assert calls == []                                                       # instance の無い提出も、読めた提出も、次からは SEC を呼ばない


def test_transient_failure_is_not_cached(tmp_path):
    sub = _sub([("A", "2026-08-26", "2026-07-26")])
    state = {"n": 0}

    def flaky(cik, accn):
        state["n"] += 1
        if state["n"] == 1:
            raise ConnectionError("down")
        return _XML
    assert ir.augment_company_facts(88941, _cf([]), sub, str(tmp_path), today=TODAY, fetch=flaky, cover=False)["gap"] == []
    assert ir.augment_company_facts(88941, _cf([]), sub, str(tmp_path), today=TODAY, fetch=flaky, cover=False)["gap"] == ["A"]   # 次の実行で取り直す


def test_augment_local_from_submissions_payload(tmp_path):
    cf = _cf(["NEW"])
    out = ir.augment_local_company_facts(88941, cf, {"NEW": "2026-10-25", "OLD": "2026-07-26"}, {"NEW": "2026-11-24", "OLD": "2026-08-26"},
                                         str(tmp_path), today=TODAY, fetch=lambda c, a: _XML)
    assert out["gap"] == ["OLD"] and out["cover"] == []                      # 表紙は companyfacts を取り直す回だけ


def test_q4_tag_synonyms_allow_revenue_only():
    rev = {"Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"}
    assert q4.tags_compatible("Revenue", rev)
    assert q4.tags_compatible("Revenue", {"Revenues@retag:X", "Revenues"})      # 再タグの印（@retag:）は外して見る
    assert not q4.tags_compatible("Revenue", rev | {"OtherRevenueTag"})      # 組の外のタグが混ざる
    assert not q4.tags_compatible("DA", {"DepreciationDepletionAndAmortization", "Depreciation"})   # 別の定義が混ざる項目は許さない
    assert q4.tags_compatible("DA", {"Depreciation"})


def _e(end, start, val, tag, annual=False):
    return {"end": end, "start": start, "val": val, "source_tag": tag, "is_annual": annual, "filed": "2026-01-01", "accn": "x"}


def test_q4_implied_crosses_revenue_synonym_tags():
    annual = [_e("2025-12-31", "2025-01-01", 1000.0, "Revenues", True)]
    qs = [_e("2025-03-31", "2025-01-01", 100.0, "Revenues"), _e("2025-06-30", "2025-04-01", 200.0, "RevenueFromContractWithCustomerExcludingAssessedTax"),
          _e("2025-09-30", "2025-07-01", 300.0, "RevenueFromContractWithCustomerExcludingAssessedTax")]
    out = q4.build_q4_implied_entries(annual, qs, "revenue")
    assert len(out) == 1 and out[0]["val"] == 400.0
    qs2 = [dict(qs[0], source_tag="OtherRevenueTag")] + qs[1:]
    assert q4.build_q4_implied_entries(annual, qs2, "revenue") == []


def test_window_reaches_anchor_is_shared():
    assert tc.window_reaches_anchor("2026-08-31", "2026-08-31")
    assert tc.window_reaches_anchor("2026-08-25", "2026-08-31")
    assert not tc.window_reaches_anchor("2025-02-28", "2026-08-31")           # APLD の古い窓
    assert tc.latest_ttm_reaching({"2025-02-28": 221.0}, "2026-08-31") is None
    assert tc.latest_ttm_reaching({"2025-02-28": 221.0, "2026-08-31": 872.0}, "2026-08-31") == ("2026-08-31", 872.0)
    assert tc.latest_ttm_reaching({}, "2026-08-31") is None and tc.latest_ttm_reaching({"2026-08-31": 1.0}, None) is None
