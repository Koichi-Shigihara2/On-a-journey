"""[[FEAR-REGIME-CANDIDATE-SCREEN-1]] 案1: 局面の判定・候補・記録・規則が1か所であること・判定の語を使わないこと。"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.universe import fear_regime as fr  # noqa: E402

PAGE = ROOT / "docs/value-monitor/universe_screen/index.html"
MP = ROOT / "docs/market-monitor/market-pulse/index.html"


def S(*vals):   # 平日だけの F&G の系列（2026-12-07〜 の月曜から）
    days = ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"]
    return dict(zip(days, vals))


# ── 局面: 25以下が2営業日で出す・30超が3営業日でしまう ──
def test_one_low_day_does_not_turn_on():
    assert not fr.fear_state(S(28.8, 24.1))["on"]            # 12-11 の今日: 25以下は1日目


def test_two_low_days_turn_on_and_boundary_is_inclusive():
    st = fr.fear_state(S(30, 25.0, 25.0))
    assert st["on"] and st["since"] == "2026-12-09"
    assert not fr.fear_state(S(25.1, 25.1, 25.1))["on"]


def test_off_needs_three_consecutive_days_above_30():
    assert fr.fear_state(S(20, 20, 31, 31))["on"]              # 2日では しまわない
    assert not fr.fear_state(S(20, 20, 31, 31, 31))["on"]
    assert fr.fear_state(S(20, 20, 31, 31, 28, 31, 31))["on"]   # 途中で30以下に戻ると数え直し
    assert fr.fear_state(S(20, 20, 31, 31, 28))["on"]


def test_in_between_values_keep_previous_state_and_strong_mark():
    assert not fr.fear_state(S(40, 28, 27))["on"]
    st = fr.fear_state(S(19, 19, 27))
    assert st["on"] and not st["strong"]
    assert fr.fear_state(S(19, 19))["strong"]


def test_weekend_rows_are_not_counted(tmp_path):
    p = tmp_path / "m.json"
    p.write_text(json.dumps([{"date": "2026-11-20T06:00:00+09:00", "fear_greed": {"score": 18.6}},
                             {"date": "2026-11-21T06:00:00+09:00", "fear_greed": {"score": 9.6}},        # 土曜
                             {"date": "2026-11-22T06:00:00+09:00", "fear_greed": {"score": 9.6}}]),     # 日曜
                 encoding="utf-8")
    assert list(fr.fg_series(p)) == ["2026-11-20"]


# ── EPS の改定の印（規則B） ──
def _attr(cur, ago, up, dn):
    return {"estimates": {"eps_trend": {"0q": {"current": cur, "ago_30d": ago}}, "eps_revisions": {"0q": {"up_30d": up, "down_30d": dn}}}}


def test_eps_mark_rule_b():
    assert fr.eps_mark(_attr(0.94, 1.0, 0, 0))["marked"]                 # −6%
    assert not fr.eps_mark(_attr(0.96, 1.0, 5, 5))["marked"]             # −4%・正味0
    assert fr.eps_mark(_attr(0.97, 1.0, 1, 5))["marked"]                 # −3%かつ正味 −4
    assert not fr.eps_mark(_attr(0.995, 1.0, 0, 9))["marked"]            # 正味は悪いが −0.5%
    assert fr.eps_mark({}) is None and fr.eps_mark(_attr(None, 1.0, 0, 0)) is None


# ── 浅い段の昇格の候補: 欠けは除外せず「判定できない」 ──
def _row(t, per, g, fcf, dil, status="ok", missing=None):
    return {"ticker": t, "status": status, "per_own_pctl": per, "revenue_growth_pct": g, "fcf_yield_pct": fcf,
            "dilution_annual_pct": dil, "missing": missing or {}}


def test_shallow_candidates_split_pass_fail_unknown():
    rows = [_row("OK", 5, 20, 3, 0), _row("FAILPER", 50, 20, 3, 0), _row("NOFCF", 5, 20, None, 0, missing={"fcf_yield_pct": {"kind": "unavailable", "text": "x"}}),
            _row("FAILANDMISS", 50, 20, None, 0), _row("DEEP", 5, 20, 3, 0), _row("BAD", 5, 20, 3, 0, status="failed")]
    ok, unk = fr.shallow_candidates(rows, exclude={"DEEP"})
    assert [c["ticker"] for c in ok] == ["OK"]
    assert [c["ticker"] for c in unk] == ["NOFCF"] and unk[0]["unknown"][0]["metric"] == "fcf_yield_pct"


# ── 記録: 週ごとの1行・局面のあいだの候補を1回ずつ ──
def _payload(d, fg, on, deep=("AAA",), shallow=("BBB",)):
    return {"as_of": d, "state": {"fg": fg, "on": on, "since": d if on else None},
            "deep": [{"ticker": t, "eps_mark": {"marked": t == "AAA"}} for t in deep], "shallow": [{"ticker": t} for t in shallow]}


def test_log_has_week_rows_and_one_judgment_per_week_ticker_source():
    px = lambda sym, d: 100.0 if sym != "^GSPC" else 5000.0   # noqa: E731
    log = fr.update_log({}, _payload("2026-12-07", 20.0, True), px)
    log = fr.update_log(log, _payload("2026-12-08", 15.0, True), px)       # 同じ週・同じ銘柄 → 判断は増えない・週の行はより恐怖の強い日
    assert len(log["judgments"]) == 2 and len(log["weeks"]) == 1 and log["weeks"][0]["fg"] == 15.0
    j = log["judgments"][0]
    assert set(j) >= {"date", "ticker", "direction", "reason", "entry_price", "spx_price", "fg", "source"}
    assert j["direction"] == "long_candidate" and "EPS 改定の印あり" in j["reason"] and j["spx_price"] == 5000.0
    log = fr.update_log(log, _payload("2026-12-09", 31.0, False), px)       # 局面が終わっても、その週の局面の行は残す
    assert log["weeks"][0]["on"] is True
    log = fr.update_log(log, _payload("2026-12-14", 31.0, False), px)       # 次の週・局面外 → 週の行だけ、判断は増えない
    assert len(log["weeks"]) == 2 and len(log["judgments"]) == 2
    log = fr.update_log(log, _payload("2026-12-15", 20.0, True), px)       # 次の週に局面 → 判断を足す
    assert len(log["judgments"]) == 4


# ── 規則は定数の1か所。画面は読むだけ・判定の語を使わない ──
def test_rules_text_is_built_from_the_constants():
    r = fr.rules_text()
    assert str(fr.FG_ON_MAX) in r["regime"] and str(fr.FG_OFF_MIN) in r["regime"]
    assert str(fr.DEEP_FUNDA_MIN) in "".join(r["deep"]) and "10" in "".join(r["shallow"])


def test_screens_hold_no_rule_numbers_and_no_verdict_words():
    page = PAGE.read_text(encoding="utf-8")
    fear_js = page[page.index("恐怖の局面（規則は"):page.index("fetch('data/shallow_summary.json")]
    mp = MP.read_text(encoding="utf-8")
    mp_line = mp[mp.index("恐怖の局面の案内"):mp.index("\ninit();")]
    for code in (fear_js, mp_line):
        assert not re.search(r"(<=|>=|<|>)\s*(25|30|70|0\.9|10)\b", code), code[:200]
        for w in ("BUY", "SELL", "TRIM", "WATCH", "HOLD"):
            assert w not in code
    assert "検証中の候補" not in fear_js          # 注記の文章は JSON（NOTICE）から読む
    assert "検証中の候補（過去の検証は3局面だけ。高ベータに偏る）" in fr.NOTICE


def test_output_files_have_no_verdict_words_and_carry_the_notice():
    src = (ROOT / "src/universe/fear_regime.py").read_text(encoding="utf-8")
    assert "tanuki_score" not in src
    p = ROOT / "docs/value-monitor/universe_screen/data/fear_regime.json"
    d = json.loads(p.read_text(encoding="utf-8"))
    assert d["notice"] == fr.NOTICE and d["rules"] == fr.rules_text()
    txt = json.dumps(d, ensure_ascii=False)
    for w in ("BUY", "SELL", "TRIM", "WATCH"):
        assert w not in txt
    log = json.loads((ROOT / "docs/value-monitor/universe_screen/data/fear_regime_log.json").read_text(encoding="utf-8"))
    assert log["weeks"] and "HUMAN-JUDGMENT-LOG-1" in log["_description"]


def test_workflow_runs_it_with_continue_on_error():
    y = (ROOT / ".github/workflows/TANUKI_Score_Update.yml").read_text(encoding="utf-8")
    i = y.index("python src/universe/fear_regime.py")
    step = y[y.rfind("- name:", 0, i):i]
    assert "continue-on-error: true" in step
    assert "fear_regime.json" in y and "fear_regime_log.json" in y
