"""段7b 決定2: RPO は本物の2タグだけ。代用（契約負債・繰延収益）は使わない。AMZN の本文だけの開示は fill_missing の引用つき上書き。"""
import json
import os

from common.sec_data import layer3_files as lf
from common.sec_data.layer3_builder import load_concept_definitions
from common.sec_data.parser import SECParser
from common.sec_data.tag_definitions import TAG_CANDIDATES


def test_rpo_candidates_are_only_the_two_real_tags_everywhere():
    want = ["RevenueRemainingPerformanceObligation", "RemainingPerformanceObligation"]
    assert list(TAG_CANDIDATES["RPO"]) == want
    assert SECParser.XBRL_MAPPING["rpo"] == want
    assert load_concept_definitions()["fields"]["rpo"]["candidates"] == want


def test_fill_missing_override_fills_a_missing_cell_with_citation(monkeypatch):
    ov = {"AMZN": {"2025": {"reason": "r", "fields": {"rpo": {"value": 244e9, "source_accn": "A", "source_filed": "2026-02-06", "fill_missing": True}}}}}
    rec = {"period": "2025", "bs": {}, "pl": {}, "cf": {}, "shares": {}, "other": {}}
    marks = {}
    lf._apply_overrides(rec, "AMZN", 2025, ov, marks)
    assert rec["other"]["rpo"] == 244e9
    assert rec["other_provenance"]["rpo"]["accn"] == "A" and marks["rpo"] == "fact_override"


def test_override_without_fill_missing_still_skips_a_missing_cell(monkeypatch):
    ov = {"MPWR": {"2025": {"reason": "r", "fields": {"buyback": {"value": 1.0, "source_accn": "A", "source_filed": "x"}}}}}
    rec = {"period": "2025", "bs": {}, "pl": {}, "cf": {}, "shares": {}, "other": {}}
    lf._apply_overrides(rec, "MPWR", 2025, ov, {})
    assert rec["cf"] == {}


def test_amzn_rpo_override_is_registered_with_a_quote():
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    d = json.load(open(os.path.join(here, "common", "sec_data", "fact_overrides.json"), encoding="utf-8"))
    o = d["AMZN"]["2025"]
    assert o["fields"]["rpo"]["fill_missing"] is True and o["fields"]["rpo"]["value"] == 244e9
    assert "approximately $ 244 billion" in o["reason"] and o["fields"]["rpo"]["source_accn"] == "0001018724-26-000004"
