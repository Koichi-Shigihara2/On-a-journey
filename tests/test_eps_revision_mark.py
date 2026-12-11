"""[[EPS-REVISION-OUTLOOK-MARK-1]]: 印の判定は common/eps_revision_mark.py の1か所・表示だけ・画面は読むだけ。"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common import eps_revision_mark as em  # noqa: E402
from src.universe import fear_regime as fr  # noqa: E402

DATA = ROOT / "docs/value-monitor/tanuki_valuation/data"


def est(cur, ago, up=0, dn=0):
    return {"eps_trend": {"0q": {"current": cur, "ago_30d": ago}}, "eps_revisions": {"0q": {"up_30d": up, "down_30d": dn}}}


def test_rule_b_boundaries():
    assert em.evaluate(est(0.95, 1.0))["marked"]                # ちょうど −5%
    assert not em.evaluate(est(0.951, 1.0))["marked"]
    assert em.evaluate(est(0.98, 1.0, 1, 4))["marked"]          # −2% かつ 正味 −3
    assert not em.evaluate(est(0.981, 1.0, 1, 4))["marked"]
    assert not em.evaluate(est(0.98, 1.0, 2, 4))["marked"]      # 正味 −2
    r = em.evaluate(est(1.1, 1.0, 9, 1))
    assert not r["marked"] and r["up_30d"] == 9 and r["down_30d"] == 1 and r["eps_change_pct"] == 10.0
    assert em.evaluate(None) is None and em.evaluate({}) is None and em.evaluate(est(None, 1.0)) is None


def test_fear_regime_uses_the_same_function():
    for e in (est(0.9, 1.0), est(1.0, 1.0), est(0.98, 1.0, 0, 5)):
        assert fr.eps_mark({"estimates": e}) == em.evaluate(e)
    assert fr.rules_text()["eps_mark"] == em.RULE_TEXT
    src = (ROOT / "src/universe/fear_regime.py").read_text(encoding="utf-8")
    assert "EPS_DROP_MAX" not in src and "NET_REV_MAX" not in src      # 数字は共通の1か所だけ


def test_saved_marks_have_the_documented_shape():
    """latest.json の印は表示だけの1キー（None＝確認できない）。値の中身は規則の関数が作る"""
    n = 0
    for p in DATA.iterdir():
        f = p / "latest.json"
        if f.exists():
            d = json.loads(f.read_text(encoding="utf-8"))
            m = d.get("eps_revision_mark")
            if m:
                n += 1
                assert set(m) >= {"marked", "eps_change_pct", "net_revisions", "up_30d", "down_30d"} and isinstance(m["marked"], bool)
    assert n > 50


def test_pipeline_only_adds_the_key_after_guidance_gap():
    src = (ROOT / "src/value/tanuki_valuation/pipeline.py").read_text(encoding="utf-8")
    assert 'extra["eps_revision_mark"] = _build_eps_mark(ticker)' in src
    assert src.count("EPS_DROP_MAX") == 0


def test_screens_hold_no_rule_numbers_and_only_read():
    stock = (ROOT / "docs/value-monitor/tanuki_valuation/stock.html").read_text(encoding="utf-8")
    score = (ROOT / "docs/value-monitor/tanuki_score/index.html").read_text(encoding="utf-8")
    block = stock[stock.index('id="eps-revision-row"') - 200:stock.index('id="eps-revision-row"', stock.index('id="eps-revision-row"') + 10) + 600]
    for code in (block, score[score.index("function epsMarkHtml"):score.index("function pct(")]):
        assert "marked" in code
        assert not re.search(r"(<=|>=)\s*-?0?\.0[25]\b|<=\s*-3\b", code)
    assert "eps_revision_mark" in stock and "tk?.eps_revision_mark" in score
