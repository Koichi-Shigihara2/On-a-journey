"""fiscal_label.py（年度ラベルの規則の1か所）のテスト。PARSER-LAYER3 段7a。"""
from common.sec_data import fiscal_label as fl
from common.sec_data import utils
from common.sec_data import annual_layer3, quarterly_bs
from common.sec_data.parser import SECParser


def _us_gaap(rows):
    return {"NetIncomeLoss": {"units": {"USD": rows}}}


def _row(form, fp, fy, start, end, val=1.0):
    return {"form": form, "fp": fp, "fy": fy, "start": start, "end": end, "val": val, "accn": "a", "filed": end}


def test_utils_reexports_the_same_functions():
    for name in ("determine_fiscal_year", "detect_fiscal_end_month", "detect_fiscal_anchor_date", "detect_fiscal_anchor_clusters"):
        assert getattr(utils, name) is getattr(fl, name)


def test_parser_uses_the_single_revenue_list_and_has_no_own_label_rules():
    assert SECParser.XBRL_MAPPING["revenue"] == list(fl.REVENUE_TAGS)
    for name in ("_own_override_is_safe", "_is_boundary_collision", "_fiscal_anchors_far_apart"):
        assert not hasattr(SECParser, name)


def test_annual_label_follows_the_anchor_window():
    us = _us_gaap([_row("10-K", "FY", 2023, "2023-01-01", "2023-12-31"), _row("10-K", "FY", 2024, "2024-01-01", "2024-12-31")])
    ctx = fl.detect_context(us, ["NetIncomeLoss"])
    assert ctx.fiscal_end_month == 12
    assert fl.annual_label(ctx, "2024-12-31") == 2024
    assert fl.annual_label(ctx, "2025-01-02") == 2024   # 52/53週の翌年またぎ


def test_quarterly_period_ends_takes_latest_end_per_fy_fp():
    us = _us_gaap([
        _row("10-Q", "Q1", 2024, "2024-01-01", "2024-03-31"),
        _row("10-Q", "Q1", 2024, "2023-01-01", "2023-03-31"),   # 前年同期の再掲
        _row("10-Q", "Q2", 2024, "2024-04-01", "2024-06-30"),
        _row("10-K", "FY", 2024, "2024-01-01", "2024-12-31"),
    ])
    assert fl.quarterly_period_ends(us, ["NetIncomeLoss"]) == {"2024Q1": "2024-03-31", "2024Q2": "2024-06-30"}


def test_labels_narrow_the_resolved_end():
    ctx = fl.FiscalContext(12, 12, 31, [])
    labels = fl.FiscalLabels(ctx, {"2024Q1": "2024-03-31"})
    assert labels.annual_matches(2024, "2024-12-31") and not labels.annual_matches(2023, "2024-12-31")
    assert labels.quarter_matches("2024Q1", "2024-03-31") and not labels.quarter_matches("2024Q1", "2023-03-31")
    store = {"fields": {"total_assets": {"entries": [
        {"end": "2024-03-31", "val": 100.0, "fp": "Q1", "form": "10-Q", "is_annual": False, "is_ytd": False},
        {"end": "2023-03-31", "val": 100.0, "fp": "Q1", "form": "10-Q", "is_annual": False, "is_ytd": False},
    ]}}}
    rec = {"period": "2024Q1", "bs": {"total_assets": 100.0}}
    # 値が両方の期末に合うとき、ラベルがあれば四半期のキーの期末だけが残る
    got = quarterly_bs.resolve_period_end(rec, store, labels)
    assert got != "2023-03-31"


def test_annual_fy_tag_ends_keeps_the_filers_own_fy_year():
    # 小売の1月決算: fy=2012 の10-K の期末が 2013-01-31（determine_fiscal_year は 2013 とするが、本人の fy タグの年を年度のキーに採る）
    us = _us_gaap([_row("10-K", "FY", 2012, "2012-02-01", "2013-01-31"), _row("10-Q", "Q1", 2013, "2013-02-01", "2013-05-03")])
    ends = fl.annual_fy_tag_ends(us, ["NetIncomeLoss"])
    assert ends == {2012: {"2013-01-31"}}
    labels = fl.FiscalLabels(fl.FiscalContext(1, 1, 31, []), {}, ends)
    assert labels.annual_matches(2012, "2013-01-31") and labels.annual_matches(2013, "2013-01-31")
    assert not labels.annual_matches(2011, "2013-01-31")


def test_quarter_matches_tolerates_a_few_days_of_52_53_week_drift():
    labels = fl.FiscalLabels(fl.FiscalContext(4, 4, 30, []), {"2021Q3": "2021-01-31"})
    assert labels.quarter_matches("2021Q3", "2021-01-30")
    assert not labels.quarter_matches("2021Q3", "2020-10-31")
    assert not labels.quarter_matches("2021Q4", "2021-01-31")
