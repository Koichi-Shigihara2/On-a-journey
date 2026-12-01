"""セクター別デフォルトβの表は calculator/wacc.py の1つだけ（[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則8、2026-12-02）。
data_fetcher.py の `_determine_beta`（override も yfinance も無いときのフォールバック）も、新規銘柄の登録の経路
（common/registration）も、同じ表を読む。"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(__file__))
from _tanuki_pipeline_stub import load_stubbed_pipeline  # noqa: E402,F401  （pipeline の import 経路を先に作る）

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_data_fetcher_reads_the_wacc_table():
    sys.path.insert(0, os.path.join(REPO, "src", "value", "tanuki_valuation"))
    from calculator import wacc
    src = open(os.path.join(REPO, "src", "value", "tanuki_valuation", "data_fetcher.py"), encoding="utf-8").read()
    assert "from calculator.wacc import SECTOR_DEFAULT_BETA, get_default_beta" in src
    assert not re.search(r"^SECTOR_DEFAULT_BETA\s*=", src, re.M)        # 別の表を持たない
    assert wacc.SECTOR_DEFAULT_BETA["Industrials"] == 1.05 and wacc.get_default_beta(None) == 1.0


def test_no_other_sector_beta_table_in_the_repo():
    hits = []
    for root in ("src", "common", "scripts", "config"):
        for dp, _dn, fns in os.walk(os.path.join(REPO, root)):
            for fn in fns:
                if fn.endswith(".py"):
                    t = open(os.path.join(dp, fn), encoding="utf-8", errors="ignore").read()
                    if re.search(r"^\s*SECTOR_DEFAULT_BETA\s*(?::[^=\n]+)?=\s*\{", t, re.M):
                        hits.append(os.path.relpath(os.path.join(dp, fn), REPO).replace("\\", "/"))
    assert hits == ["src/value/tanuki_valuation/calculator/wacc.py"], hits


def test_registration_does_not_carry_its_own_sector_beta():
    # 新規銘柄の登録（common/registration）は β を beta_config.json の override に書く（beta_fetcher の取得値）だけで、セクターの表を持たない
    for dp, _dn, fns in os.walk(os.path.join(REPO, "common", "registration")):
        for fn in fns:
            if fn.endswith(".py"):
                t = open(os.path.join(dp, fn), encoding="utf-8", errors="ignore").read()
                assert "SECTOR_DEFAULT_BETA" not in t and "default_beta" not in t.lower(), fn
