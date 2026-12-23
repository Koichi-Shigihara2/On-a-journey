"""
tests/test_tangible_equity_tags.py

[[ROTCE-PTBV-1]]（2026-10-10）: 有形普通株主資本（TCE）の控除項目
（のれん・のれんを除く無形資産・優先株・非支配持分）の取り込み。

- のれんを除く無形資産は、期末日ごとにIntangibleAssetsNetExcludingGoodwill（EXCL）を優先し、
  無い期末日だけFiniteLived＋IndefiniteLived（有限＋無期限）を使う。EXCLと内訳は足さない
- IntangibleAssetsNetIncludingGoodwill（INCL）しか無い銘柄（ASTS型）はNone
- EXCLが同じaccnの有限＋無期限より小さい期末日（PEP型、EXCLが合計ではない）は有限＋無期限
- Layer2（parser.py）とLayer3（layer3_builder.py）で同じ値になる
- この項目だけの年度・四半期のファイルは作らない

実行方法:
    python -m pytest tests/test_tangible_equity_tags.py -v
"""

from common.sec_data import layer3_builder as lb
from common.sec_data.tag_definitions import (
    INTANGIBLE_EXCL_TAG, INTANGIBLE_FINITE_TAG, INTANGIBLE_INDEFINITE_TAG,
    INTANGIBLE_INCL_GOODWILL_TAG, INTANGIBLE_RESOLVED_DERIVED, INTANGIBLE_SUM_DERIVED,
    derive_intangible_resolved_facts, with_derived_intangibles,
)

ACCN = "0000000000-25-000001"


def _inst(end, val, accn=ACCN, form="10-K", fy=2025, fp="FY"):
    """instant fact（start_dateを持たない）"""
    return {"end": end, "val": val, "accn": accn, "fy": fy, "fp": fp, "form": form,
            "filed": end + "T00:00:00"}


def _facts(**tags):
    return {"facts": {"us-gaap": {t: {"units": {"USD": es}} for t, es in tags.items()}}}


def _resolved_by_end(company_facts):
    us_gaap = with_derived_intangibles(company_facts)["facts"]["us-gaap"]
    facts = (us_gaap.get(INTANGIBLE_RESOLVED_DERIVED) or {}).get("units", {}).get("USD", [])
    return {f["end"]: (f["val"], f["source_tags"]) for f in facts}


def _layer3_by_end(company_facts):
    """layer3_builder.pyの抽出（sec_concept_definitions.jsonの定義）でのintangible_assets_excl_goodwill"""
    field_def = lb.load_concept_definitions()["fields"]["intangible_assets_excl_goodwill"]
    cf = with_derived_intangibles(company_facts)
    entries, _ = lb.extract_field_raw_entries(cf, field_def, "intangible_assets_excl_goodwill", "TEST")
    return {e["end"]: e["val"] for e in entries}


END = "2025-12-31"


class TestIntangiblePriority:

    def test_only_one_breakdown_tag_is_used_alone(self):
        cf = _facts(**{INTANGIBLE_INDEFINITE_TAG: [_inst(END, 400)]})
        assert _resolved_by_end(cf)[END] == (400, INTANGIBLE_INDEFINITE_TAG)

    def test_priority_is_per_period_end(self):
        # EXCLがある期末日はEXCL、無い期末日は内訳（期末日ごとに優先順位を解決する）
        q3 = "2025-09-30"
        facts = derive_intangible_resolved_facts({
            INTANGIBLE_EXCL_TAG: {"units": {"USD": [_inst(END, 1_000)]}},
            INTANGIBLE_FINITE_TAG: {"units": {"USD": [
                _inst(END, 700), _inst(q3, 650, accn="0000000000-25-000002", form="10-Q", fp="Q3"),
            ]}},
        })
        by_end = {f["end"]: (f["val"], f["source_tags"]) for f in facts}
        assert by_end == {END: (1_000, INTANGIBLE_EXCL_TAG), q3: (650, INTANGIBLE_FINITE_TAG)}

    def test_original_company_facts_not_modified(self):
        cf = _facts(**{INTANGIBLE_FINITE_TAG: [_inst(END, 600)]})
        with_derived_intangibles(cf)
        assert set(cf["facts"]["us-gaap"]) == {INTANGIBLE_FINITE_TAG}


class TestLayer2PeriodData:

    def test_layer3_fields_defined_as_stock(self):
        fields = lb.load_concept_definitions()["fields"]
        for name in ("goodwill", "intangible_assets_excl_goodwill", "preferred_stock", "minority_interest"):
            assert fields[name]["category"] == "stock"
        assert fields["intangible_assets_excl_goodwill"]["candidates"] == [INTANGIBLE_RESOLVED_DERIVED]
