"""Moat Score の粗利率は売上の重みの1つの読み方（pipeline.moat_gross_margin、PARSER-LAYER3-SINGLE-SOURCE-1 段6）"""
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from _tanuki_pipeline_stub import load_stubbed_pipeline  # noqa: E402

_pipeline = load_stubbed_pipeline()
moat_gross_margin = _pipeline.moat_gross_margin


def _a(end, val):
    return {"end": end, "val": val, "is_annual": True}


def _q(end, val):
    return {"end": end, "val": val, "is_annual": False}


def test_annual_margin_is_total_gross_profit_over_total_revenue_not_a_simple_average():
    # JOBY の型: 売上の小さい年（1,032）の粗利率 80.6% が、売上の大きい年（53,425）と同じ重みで入らない
    gp = [_a("2023-12-31", 832), _a("2024-12-31", 69), _a("2025-12-31", 24097)]
    rev = [_a("2023-12-31", 1032), _a("2024-12-31", 136), _a("2025-12-31", 53425)]
    assert abs(moat_gross_margin(gp, rev) - (832 + 69 + 24097) / (1032 + 136 + 53425)) < 1e-12
    assert moat_gross_margin(gp, rev) < 0.5                      # 単純平均なら 0.588


def test_quarterly_fallback_uses_the_same_revenue_weighted_scale():
    """年次の粗利が無い銘柄の12四半期の合算と、同じ数字が3年度の合計で出る（4四半期＝1年度）"""
    qs = [(f"{y}-{m}", 100.0 * (y - 2022) + 10 * i, 400.0 * (y - 2022) + 40 * i)
          for y in (2023, 2024, 2025) for i, m in enumerate(("03-31", "06-30", "09-30", "12-31"))]
    gp_q = [_q(e, g) for e, g, _ in qs]
    rev_q = [_q(e, r) for e, _, r in qs]
    annual_gp, annual_rev = [], []
    for y in (2023, 2024, 2025):
        yy = [x for x in qs if x[0].startswith(str(y))]
        annual_gp.append(_a(f"{y}-12-31", sum(g for _, g, _ in yy)))
        annual_rev.append(_a(f"{y}-12-31", sum(r for _, _, r in yy)))
    from_quarters = moat_gross_margin(gp_q, rev_q)               # 年次が無い → 12四半期
    from_years = moat_gross_margin(annual_gp + gp_q, annual_rev + rev_q)
    assert from_quarters is not None and abs(from_quarters - from_years) < 1e-12


def test_unmatched_annual_falls_back_and_nothing_gives_none():
    gp = [_a("2020-12-31", 10), _q("2025-03-31", 30), _q("2025-06-30", 40)]
    rev = [_a("2025-12-31", 1000), _q("2025-03-31", 100), _q("2025-06-30", 100)]
    assert moat_gross_margin(gp, rev) == 70 / 200               # 年次の粗利が直近年と合わない → 四半期
    assert moat_gross_margin([], rev) is None
