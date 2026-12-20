"""段7b: parser と Layer3 のタグの候補が tag_definitions の1か所（LONG_TERM_DEBT・CASH_AND_EQUIVALENTS）。"""
from common.sec_data.layer3_builder import load_concept_definitions
from common.sec_data.parser import SECParser
from common.sec_data.tag_definitions import TAG_CANDIDATES


def test_long_term_debt_candidates_are_one_list():
    want = list(TAG_CANDIDATES["LONG_TERM_DEBT"])
    assert SECParser.XBRL_MAPPING["long_term_debt"] == want
    assert load_concept_definitions()["fields"]["long_term_debt"]["candidates"] == want


def test_long_term_debt_has_notes_and_loans_before_senior_notes():
    c = TAG_CANDIDATES["LONG_TERM_DEBT"]
    assert c.index("LongTermNotesAndLoans") < c.index("SeniorNotes")   # ORCL の10-Qの貸借対照表の行
    assert c[0] == "LongTermDebtNoncurrent"                              # 二重計上防止の先頭固定

