"""XBRL の instance を読む部品（common/sec_data/instance_reader.py）。SEC は呼ばない（合成の XML）。
[[SEC-JOINT-FILING-PARENT-FACTS-1]]（合同の提出の親会社の事実）・[[SEC-COVER-MULTI-CLASS-STALE-1]] 案②（種類株の表紙）"""
import datetime as dt

from common.sec_data import instance_reader as ir

_XML = b"""<?xml version="1.0"?>
<xbrl xmlns="http://www.xbrl.org/2003/instance" xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
 xmlns:us-gaap="http://fasb.org/us-gaap/2026" xmlns:dei="http://xbrl.sec.gov/dei/2026">
 <context id="p"><entity><identifier scheme="s">0001868275</identifier></entity><period><startDate>2026-07-01</startDate><endDate>2026-09-30</endDate></period></context>
 <context id="sub"><entity><identifier scheme="s">0001868275</identifier><segment>
   <xbrldi:explicitMember dimension="dei:LegalEntityAxis">ceg:GenMember</xbrldi:explicitMember></segment></entity>
   <period><startDate>2026-07-01</startDate><endDate>2026-09-30</endDate></period></context>
 <context id="a"><entity><identifier scheme="s">0001868275</identifier><segment>
   <xbrldi:explicitMember dimension="dei:ClassOfStockAxis">us-gaap:CommonClassAMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-10-31</instant></period></context>
 <context id="b"><entity><identifier scheme="s">0001868275</identifier><segment>
   <xbrldi:explicitMember dimension="dei:ClassOfStockAxis">us-gaap:CommonClassBMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-10-31</instant></period></context>
 <context id="ab"><entity><identifier scheme="s">0001868275</identifier><segment>
   <xbrldi:explicitMember dimension="dei:ClassOfStockAxis">zeta:AAndBMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-10-31</instant></period></context>
 <context id="other"><entity><identifier scheme="s">0001168165</identifier></entity><period><startDate>2026-07-01</startDate><endDate>2026-09-30</endDate></period></context>
 <us-gaap:Revenues contextRef="p" unitRef="usd" decimals="-6">9550000000</us-gaap:Revenues>
 <us-gaap:Revenues contextRef="sub" unitRef="usd" decimals="-6">7000000000</us-gaap:Revenues>
 <us-gaap:Revenues contextRef="other" unitRef="usd" decimals="-6">1</us-gaap:Revenues>
 <dei:EntityCommonStockSharesOutstanding contextRef="a" unitRef="shares">300</dei:EntityCommonStockSharesOutstanding>
 <dei:EntityCommonStockSharesOutstanding contextRef="b" unitRef="shares">20</dei:EntityCommonStockSharesOutstanding>
 <dei:EntityCommonStockSharesOutstanding contextRef="ab" unitRef="shares">320</dei:EntityCommonStockSharesOutstanding>
 <dei:DocumentFiscalPeriodFocus contextRef="p">Q3</dei:DocumentFiscalPeriodFocus>
 <dei:DocumentFiscalYearFocus contextRef="p">2026</dei:DocumentFiscalYearFocus>
</xbrl>"""


def test_entity_facts_takes_only_the_cik_without_dimensions():
    inst = ir.parse_instance(_XML)
    rows = ir.entity_facts(inst, "1868275")
    assert [(r["tag"], r["val"], r["start"], r["end"], r["unit"]) for r in rows] == [
        ("Revenues", 9550000000, "2026-07-01", "2026-09-30", "USD")]           # 子会社の次元つき・別の CIK は入らない


def test_cover_by_class_sums_classes_and_drops_combined_member():
    c = ir.cover_by_class(ir.parse_instance(_XML), 1868275)
    assert c["date"] == "2026-10-31" and c["total"] == 320 and len(c["classes"]) == 2     # A＋B（合計の member は二重に数えない）


_UNITS_XML = b"""<?xml version="1.0"?>
<xbrl xmlns="http://www.xbrl.org/2003/instance" xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
 xmlns:us-gaap="http://fasb.org/us-gaap/2026" xmlns:dei="http://xbrl.sec.gov/dei/2026">
 <context id="a"><entity><identifier scheme="s">0001866581</identifier><segment>
   <xbrldi:explicitMember dimension="dei:ClassOfStockAxis">us-gaap:CommonClassAMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-11-01</instant></period></context>
 <context id="u1"><entity><identifier scheme="s">0001866581</identifier><segment>
   <xbrldi:explicitMember dimension="srt:OwnershipAxis">x:ParentMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-09-30</instant></period></context>
 <context id="u2"><entity><identifier scheme="s">0001866581</identifier><segment>
   <xbrldi:explicitMember dimension="srt:OwnershipAxis">x:ContinuingMembersMember</xbrldi:explicitMember></segment></entity>
   <period><instant>2026-09-30</instant></period></context>
 <dei:EntityCommonStockSharesOutstanding contextRef="a" unitRef="shares">300</dei:EntityCommonStockSharesOutstanding>
 <us-gaap:CommonUnitOutstanding contextRef="u1" unitRef="shares">137951000</us-gaap:CommonUnitOutstanding>
 <us-gaap:CommonUnitOutstanding contextRef="u2" unitRef="shares">39818000</us-gaap:CommonUnitOutstanding>
</xbrl>"""


def test_cover_by_class_reads_opco_units_by_ownership_axis():
    c = ir.cover_by_class(ir.parse_instance(_UNITS_XML), 1866581)
    assert c["units_date"] == "2026-09-30" and sorted(c["units"].values()) == [39818000, 137951000]
    assert ir.cover_by_class(ir.parse_instance(_XML), 1868275)["units"] == {}                  # 持分単位の無い銘柄は空


def test_instance_name_prefers_htm_xml():
    items = [{"name": "x_cal.xml"}, {"name": "x_htm.xml"}, {"name": "x.xsd"}]
    assert ir.instance_name(items) == "x_htm.xml"
    assert ir.instance_name([{"name": "x_lab.xml"}]) is None


def _cf(accns):
    return {"facts": {"us-gaap": {"Revenues": {"units": {"USD": [
        {"end": "2026-06-30", "val": 1, "accn": a, "form": "10-Q", "filed": "2026-08-06"} for a in accns]}}}}}


def test_missing_accns_and_merge_do_not_duplicate():
    sub = {"form": ["10-Q", "8-K", "10-Q"], "accessionNumber": ["N", "E", "O"], "filingDate": ["2026-11-09", "2026-11-09", "2026-08-06"],
           "reportDate": ["2026-09-30", "", "2026-06-30"]}
    cf = _cf(["O"])
    assert [m["accn"] for m in ir.missing_accns(sub, cf)] == ["N"]
    rows = ir.entity_facts(ir.parse_instance(_XML), 1868275)
    assert ir.merge_entity_facts(cf, rows, accn="N", form="10-Q", filed="2026-11-09", fy=2026, fp="Q3") == 1
    assert ir.merge_entity_facts(cf, rows, accn="N", form="10-Q", filed="2026-11-09", fy=2026, fp="Q3") == 0   # 入ったら足さない
    assert [m["accn"] for m in ir.missing_accns(sub, cf)] == []


def test_augment_adds_gap_and_class_cover_and_caches(tmp_path):
    sub = {"form": ["10-Q", "10-Q"], "accessionNumber": ["N", "O"], "filingDate": ["2026-11-09", "2026-08-06"], "reportDate": ["", ""]}
    cf = _cf(["O"])
    calls = []

    def fake(cik, accn):
        calls.append(accn)
        return _XML
    out = ir.augment_company_facts(1868275, cf, sub, str(tmp_path), today=dt.date(2026, 12, 11), fetch=fake)
    assert out["gap"] == ["N"] and out["cover"] == ["N", "O"] or set(out["cover"]) >= {"N"}
    rev = cf["facts"]["us-gaap"]["Revenues"]["units"]["USD"]
    assert any(r["accn"] == "N" and r["val"] == 9550000000 and r["fp"] == "Q3" for r in rev)
    cov = cf["facts"]["dei"][ir.COVER_TAG]["units"]["shares"]
    assert {r["val"] for r in cov} == {320}
    n = len(calls)
    cf2 = _cf(["O"])
    ir.augment_company_facts(1868275, cf2, sub, str(tmp_path), today=dt.date(2026, 12, 11), fetch=fake)
    assert len(calls) == n                                               # 2回目は SEC（instance）を読まない
    assert any(r["accn"] == "N" for r in cf2["facts"]["us-gaap"]["Revenues"]["units"]["USD"])


def test_recent_filing_is_not_treated_as_a_gap(tmp_path):
    sub = {"form": ["10-Q"], "accessionNumber": ["N"], "filingDate": ["2026-12-09"], "reportDate": [""]}
    out = ir.augment_company_facts(1868275, _cf(["O"]), sub, str(tmp_path), today=dt.date(2026, 12, 11), fetch=lambda c, a: _XML)
    assert out["gap"] == []                                                # 提出から7日たっていない
