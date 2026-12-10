"""βの範囲・決め方（規則8）と FCF の平均（規則9）は1か所（[[DUPLICATE-RULES-ZERO-EPIC-1]]、2026-12-10）。

値は変えない整理: resolve_beta は、整理の前に data_fetcher._determine_beta が持っていた優先順位2〜4と同じ答えを返す。
βの範囲の数字は wacc.py だけ。FCF の平均（fcf_avg）は data_fetcher の1行。
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(__file__))
from _tanuki_pipeline_stub import load_stubbed_pipeline  # noqa: E402,F401  （pipeline の import 経路を先に作る）

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TANUKI = os.path.join(REPO, "src", "value", "tanuki_valuation")


def _old_priority_2_to_4(yf_beta, sector, table, default):
    """整理の前の _determine_beta の優先順位2〜4（そのまま写した、期待値の側）"""
    if yf_beta is not None and 0.1 <= yf_beta <= 3.0:
        return float(yf_beta), "yfinance"
    sector_beta = table.get(sector)
    if sector_beta:
        return float(sector_beta), "sector"
    return float(default), "default"


def test_resolve_beta_matches_the_old_priority_order():
    sys.path.insert(0, TANUKI)
    from calculator import wacc
    grid_yf = [None, -1.0, 0.0, 0.05, 0.1, 0.3, 1.0, 2.5, 3.0, 3.01, 9.9]
    grid_sector = [None, "", "Technology", "Utilities", "Real Estate", "Basic Materials", "Unknown Sector"]
    n = 0
    for yf in grid_yf:
        for sec in grid_sector:
            assert wacc.resolve_beta(yf, sec) == _old_priority_2_to_4(yf, sec, wacc.SECTOR_DEFAULT_BETA, wacc.get_default_beta(None)), (yf, sec)
            n += 1
    assert n == len(grid_yf) * len(grid_sector)


def test_beta_range_numbers_live_only_in_wacc():
    sys.path.insert(0, TANUKI)
    from calculator import wacc
    assert (wacc.BETA_FLOOR, wacc.BETA_CAP, wacc.YF_BETA_MIN, wacc.YF_BETA_MAX) == (0.3, 2.5, 0.1, 3.0)
    import beta_fetcher
    assert beta_fetcher.BETA_FLOOR is wacc.BETA_FLOOR and beta_fetcher.BETA_CAP is wacc.BETA_CAP
    hits = []
    for root in ("src", "common"):
        for dp, _dn, fns in os.walk(os.path.join(REPO, root)):
            for fn in fns:
                if fn.endswith(".py"):
                    t = open(os.path.join(dp, fn), encoding="utf-8", errors="ignore").read()
                    if re.search(r"^\s*(?:BETA_FLOOR|BETA_CAP|YF_BETA_MIN|YF_BETA_MAX)\s*=", t, re.M) or re.search(r"\b0\.1\s*<=\s*\w*beta\w*\s*<=\s*3\.0", t):
                        hits.append(os.path.relpath(os.path.join(dp, fn), REPO).replace("\\", "/"))
    assert hits == ["src/value/tanuki_valuation/calculator/wacc.py"], hits


def test_fcf_avg_is_one_line_in_data_fetcher():
    t = open(os.path.join(TANUKI, "data_fetcher.py"), encoding="utf-8").read()
    assert len(re.findall(r"\bfcf_avg\s*=\s*float\(\s*mean\(", t)) == 1
    assert "get_fcf_5yr_avg" not in t
    r = open(os.path.join(REPO, "common", "sec_data", "reader.py"), encoding="utf-8").read() if os.path.exists(os.path.join(REPO, "common", "sec_data", "reader.py")) else ""
    assert "def get_fcf_5yr_avg" not in r
