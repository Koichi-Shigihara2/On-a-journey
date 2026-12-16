"""恐怖の局面の表示の実ブラウザ確認（[[FEAR-REGIME-CANDIDATE-SCREEN-1]]、2026-12-11新設。手動実行のみ）

浅い段の一覧ページの「恐怖の局面」と Market Pulse の1行を、Playwright で次の2通りに確かめる:
  A. 今日のデータ（data/fear_regime.json そのまま）
  B. 局面あり（state.on を true にした JSON をブラウザの通信に差し込む。ファイルは変えない）
期待値は JSON から独立に数える（行数・件数・文言は JSON の値）。画面は規則を持たない（JSON を読むだけ）ことも、局面の有無で表示が変わることで確かめる。
使い方: python browser_checks/check_fear_regime.py [--shots DIR]
"""
import argparse
import copy
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
PORT = 8765
BASE = f"http://localhost:{PORT}"
PAGE = f"{BASE}/value-monitor/universe_screen/index.html"
MP = f"{BASE}/market-monitor/market-pulse/index.html"
JSON_PATH = DOCS / "value-monitor/universe_screen/data/fear_regime.json"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shots", default=str(ROOT / "browser_checks" / "_shots"))
    a = ap.parse_args()
    shots = Path(a.shots)
    shots.mkdir(parents=True, exist_ok=True)
    data = json.loads(JSON_PATH.read_text(encoding="utf-8"))
    srv = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "local_site.py"), str(PORT), str(DOCS)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    results, errors = [], []
    try:
        for _ in range(30):
            try:
                urllib.request.urlopen(PAGE, timeout=1)
                break
            except Exception:
                time.sleep(0.3)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            br = p.chromium.launch()

            def check(name, ok, detail=""):
                results.append((name, bool(ok), detail))

            def run(label, payload):
                pg = br.new_page(viewport={"width": 1400, "height": 1000})
                pg.on("console", lambda m: errors.append(f"{label}: {m.text}") if m.type == "error" and "favicon" not in m.text else None)
                pg.on("pageerror", lambda e: errors.append(f"{label}: pageerror {e}"))
                if payload is not None:
                    pg.route("**/fear_regime.json*", lambda r: r.fulfill(status=200, content_type="application/json", body=json.dumps(payload)))
                pg.goto(PAGE)
                pg.wait_for_selector("#fear", state="visible", timeout=8000)
                pg.wait_for_selector("#ft-deep tr", state="attached", timeout=8000)
                pj = payload or data
                st = pj["state"]
                check(f"{label} 注記が JSON の文言", pg.inner_text("#fear-notice") == pj["notice"], pg.inner_text("#fear-notice"))
                check(f"{label} 注記に「検証中の候補」「3局面」「高ベータ」", all(w in pg.inner_text("#fear-notice") for w in ("検証中の候補", "3局面", "高ベータ")))
                check(f"{label} 状態の文言", ("恐怖の局面" in pg.inner_text("#fear-state")) == st["on"] and (str(st["fg"]) in pg.inner_text("#fear-state")),
                      pg.inner_text("#fear-state"))
                check(f"{label} 候補の欄の開閉（局面ありなら開く）", pg.evaluate("document.getElementById('fear-body').open") == st["on"])
                # 行数は JSON と一致（ヘッダの1行を除く）。表が閉じていても DOM の行は数えられる
                n_deep = pg.evaluate("document.querySelectorAll('#ft-deep tr').length - 1")
                n_sh = pg.evaluate("document.querySelectorAll('#ft-shallow tr').length - 1")
                n_unk = pg.evaluate("document.querySelectorAll('#ft-unk tr').length - 1")
                check(f"{label} 深い段の行数＝JSON", n_deep == max(len(pj["deep"]), 1) if not pj["deep"] else n_deep == len(pj["deep"]), f"{n_deep} vs {len(pj['deep'])}")
                check(f"{label} 浅い段の行数＝JSON", n_sh == len(pj["shallow"]), f"{n_sh} vs {len(pj['shallow'])}")
                check(f"{label} 判定できないの行数＝JSON", n_unk == len(pj["shallow_unknown"]), f"{n_unk} vs {len(pj['shallow_unknown'])}")
                body = pg.inner_text("#fear")
                check(f"{label} 判定の語（BUY 等）が無い", not any(w in body for w in ("BUY", "SELL", "TRIM", "WATCH")))
                check(f"{label} 規則は JSON の文章（局面の文言が出る）", pj["rules"]["regime"] in pg.inner_text("#fear-rules-body") or pg.evaluate("document.getElementById('fear-rules-body').textContent").find(pj["rules"]["regime"]) >= 0)
                if pj["deep"]:
                    first = pj["deep"][0]["ticker"]
                    check(f"{label} 深い段の先頭の銘柄", first in pg.evaluate("document.getElementById('ft-deep').textContent"))
                pg.evaluate("document.getElementById('fear-body').open = true")
                pg.screenshot(path=str(shots / f"fear_{label}.png"), full_page=False)
                pg.close()
                mp = br.new_page(viewport={"width": 1400, "height": 900})
                mp.on("pageerror", lambda e: errors.append(f"{label} MP: pageerror {e}"))
                if payload is not None:
                    mp.route("**/fear_regime.json*", lambda r: r.fulfill(status=200, content_type="application/json", body=json.dumps(payload)))
                mp.goto(MP)
                mp.wait_for_timeout(2500)
                vis = mp.evaluate("getComputedStyle(document.getElementById('fearLine')).display") != "none"
                check(f"{label} Market Pulse の1行は局面ありのときだけ", vis == st["on"], f"visible={vis}")
                if st["on"]:
                    href = mp.get_attribute("#fearLine a", "href")
                    check(f"{label} Market Pulse の1行がページへ案内", href == "../../value-monitor/universe_screen/", str(href))
                    txt = mp.inner_text("#fearLine")
                    check(f"{label} 1行に件数", str(len(pj['deep'])) in txt and str(len(pj['shallow'])) in txt, txt)
                    mp.screenshot(path=str(shots / f"fear_{label}_marketpulse.png"), clip={"x": 0, "y": 0, "width": 1400, "height": 260})
                mp.close()

            run("A_today", None)
            on = copy.deepcopy(data)
            on["state"].update(on=True, since="2026-12-10", strong=False)
            run("B_regime_on", on)
            br.close()
    finally:
        srv.terminate()
    bad = [r for r in results if not r[1]]
    for name, ok, detail in results:
        print(("OK  " if ok else "NG  ") + name + (f"  [{detail}]" if (detail and not ok) else ""))
    print(f"\n{len(results) - len(bad)}/{len(results)} OK、コンソールエラー {len(errors)}件")
    for e in errors[:10]:
        print("  ", e)
    return 1 if (bad or errors) else 0


if __name__ == "__main__":
    sys.exit(main())
