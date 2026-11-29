"""MACRO PULSE: 8指標のカードとヘルスバーの判定が同じ段の定義から作られることの確認（2026-10-04 指示書M-5 STEP 5、
[[MACRO-PULSE-CARD-HEALTHBAR-MISMATCH-1]]）

- 画面が読む data/05_signal_steps.json が common/step_rules.py の表（MACRO_SIGNAL_STEPS）・ティッカーの境目と同じであること
  （画面は表の写しを持たない。規則12・13）
- 実ブラウザ（Playwright）で、8指標それぞれの値と直近3点の向きを動かし、実際に描かれたカードの文言（拡張・中立・注意・後退シグナル）と
  ヘルスバーの判定（BULL・NEUTRAL・CAUTION・BEAR）が全ての値で一致すること。Playwright・chromium が無い環境では飛ばす
"""
import importlib.util
import json
import pathlib
import socket
import subprocess
import sys
import time
import urllib.request

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
HTML = ROOT / "docs" / "market-monitor" / "macro-pulse" / "index.html"
_spec = importlib.util.spec_from_file_location("main05_steps", ROOT / "src" / "market" / "macro_pulse" / "05_main.py")
main05 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(main05)

# (段のキー, events.csvの指標名, カードの名前, ヘルスバーの名前, 走査の範囲)
INDS = [
    ("yc", "Yield Curve 10Y-2Y", "YC 10Y-2Y", "YC 10Y-2Y", (-1.5, 2.0)),
    ("hy", "HY Spread", "HY Spread", "HY Spread", (2.0, 12.0)),
    ("philly", "Philadelphia Fed Manufacturing", "Philly Fed Mfg", "Philly Fed Mfg", (-30.0, 30.0)),
    ("cfnai", "Chicago Fed National Activity", "CFNAI MA3", "CFNAI MA3", (-3.0, 1.0)),
    ("sahm", "Sahm Rule Recession Indicator", "Sahm Rule", "Sahm Rule", (0.0, 1.5)),
    ("claims", "Initial Claims 4W MA", "Initial Claims", "Initial Claims 4WMA", (180000.0, 400000.0)),
    ("cbcc", "Michigan Consumer Sentiment", "Michigan Sent.", "Michigan Sentiment", (50.0, 110.0)),
    ("cbcc2", "Building Permits", "Building Permits", "Building Permits", (500.0, 2200.0)),
]
CARD_TO_BAR = {"拡張": "BULL", "中立": "NEUTRAL", "注意": "CAUTION", "後退シグナル": "BEAR"}


STEPS_JSON = HTML.parent / "data" / "05_signal_steps.json"


def test_screen_reads_the_steps_json_and_has_no_copy():
    html = HTML.read_text(encoding="utf-8")
    assert "data/05_signal_steps.json" in html and "const SIGNAL_STEPS = {" not in html     # 写しを持たない
    assert "yc<-0.2" not in html.replace(" ", "")                                            # ティッカーの境目も直書きしない（規則13）


def test_published_json_is_the_python_table():
    from common import step_rules
    assert json.loads(STEPS_JSON.read_text(encoding="utf-8")) == json.loads(json.dumps(step_rules.signal_steps_payload()))
    assert main05.SIGNAL_STEPS is step_rules.MACRO_SIGNAL_STEPS


def _values(key, lo, hi):
    xs = {lo + (hi - lo) * i / 60 for i in range(61)}
    for t in main05.SIGNAL_STEPS[key]["tiers"]:
        span = (hi - lo) / 1000
        xs |= {t["x"] - span, t["x"], t["x"] + span}
    return sorted(xs)


@pytest.fixture(scope="module")
def page():
    pw = pytest.importorskip("playwright.sync_api")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    srv = subprocess.Popen([sys.executable, "-m", "http.server", str(port), "--directory", str(ROOT / "docs")],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = f"http://127.0.0.1:{port}/market-monitor/macro-pulse/index.html"
    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(url, timeout=1)
                break
            except Exception:
                time.sleep(0.2)
        with pw.sync_playwright() as p:
            try:
                browser = p.chromium.launch()
            except Exception as e:  # chromium が無い環境
                pytest.skip(f"chromium を起動できない: {e}")
            pg = browser.new_context(timezone_id="Asia/Tokyo").new_page()
            pg.goto(url)
            pg.wait_for_function("typeof IND_INDEX!=='undefined' && Object.keys(IND_INDEX).length>5 && typeof renderL2==='function'",
                                 timeout=60000)
            yield pg
            browser.close()
    finally:
        srv.terminate()


def test_card_and_healthbar_agree_for_all_values(page):
    if "data/05_signal_steps.json" not in HTML.read_text(encoding="utf-8"):
        pytest.fail("index.html が 05_signal_steps.json を読んでいない（カードとヘルスバーが別の閾値で判定している）")
    # カードは Python が書く current を読む（規則11）。Python の判定（_step_score・_step_signal）を current に入れて描画し、
    # 画面が計算するヘルスバー（同じ値・同じ向きを IND_INDEX に入れる）と同じ段になることを確かめる
    cases = [(key, ind, card, bar, v, {str(t_): [main05._step_score(key, v, t_), main05._step_signal(key, v, t_)[1]] for t_ in (-1, 0, 1)})
             for key, ind, card, bar, (lo, hi) in INDS for v in _values(key, lo, hi)]
    res = page.evaluate("""(cases) => {
      const out = [];
      const day = 86400000, now = Date.now();
      for (const [key, ind, card, bar, v, py] of cases) {
        for (const trend of [-1, 0, 1]) {
          const step = Math.max(Math.abs(v) * 0.01, 0.001);
          const vals = [v - 2 * trend * step, v - trend * step, v];
          const saved = IND_INDEX[ind];
          IND_INDEX[ind] = vals.map((x, i) => ({dateMs: now - (3 - i) * day, actual: x, updatedMs: 0, rev: null, revMs: null}));
          const cur = SCORE_CURRENT.indicators.find(i => i.key === key);
          const savedCur = Object.assign({}, cur);
          Object.assign(cur, {value: v, trend: trend, score: py[trend][0], signal: py[trend][1]});
          renderPhaseGauge(); renderL2();
          const c = [...document.querySelectorAll('#pg-signals .pg-sig')].find(e => e.querySelector('.pg-sig-name').textContent.trim() === card);
          const b = [...document.querySelectorAll('#l2Grid .l2-row')].find(e => e.querySelector('.l2-name').textContent.trim() === bar);
          out.push([key, v, trend, c ? c.querySelector('.pg-sig-badge').textContent.trim() : null,
                    b && b.querySelector('.l2-meta') ? b.querySelector('.l2-meta').textContent.trim() : null]);
          IND_INDEX[ind] = saved;
          Object.assign(cur, savedCur);
        }
      }
      return out;
    }""", cases)
    mismatch = [r for r in res if CARD_TO_BAR.get(r[3]) != r[4]]
    by_key = {}
    for k, v, tr, c, b in mismatch:
        by_key.setdefault(k, []).append((round(v, 4), tr, c, b))
    assert not mismatch, {k: (len(xs), xs[:4]) for k, xs in by_key.items()}
    assert len(res) == len(cases) * 3


def test_threshold_basis_tooltip_texts():
    """2026-10-04: 閾値のパーセンタイル化は採用せず、出典の有無を tooltip に出す（M-4 調査）。"""
    html = HTML.read_text(encoding="utf-8")
    assert "閾値の根拠: ${THRESH_BASIS[sg.name]" in html
    body = html.split("const THRESH_BASIS = {", 1)[1].split("};", 1)[0]
    basis = json.loads("{" + body.strip().rstrip(",") + "}")
    assert set(basis) == {"YC 10Y-2Y", "HY Spread", "Building Permits", "Philly Fed Mfg", "CFNAI MA3", "Initial Claims",
                          "Michigan Sent.", "Sahm Rule"}
    for name in ("HY Spread", "Building Permits", "Initial Claims", "Michigan Sent."):
        assert "閾値の公的な根拠は無い（M-4 調査）" in basis[name]
    assert "最良の段は中立（拡張の段なし）" in basis["Michigan Sent."]
    assert "シカゴ連銀" in basis["CFNAI MA3"] and "Sahm" in basis["Sahm Rule"]
    assert "フィラデルフィア連銀" in basis["Philly Fed Mfg"] and "逆イールド" in basis["YC 10Y-2Y"]
