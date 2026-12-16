"""EPS 予想の改定の印の実ブラウザ確認（[[EPS-REVISION-OUTLOOK-MARK-1]]、2026-12-11新設。手動実行のみ）

TANUKI SCORE の表の「EPS改定」列・BUY の分類カードの印と、TANUKI VALUATION の個別画面（stock.html）の行を、
latest.json の `eps_revision_mark`（判定は common/eps_revision_mark.py の1か所）と突き合わせる。画面は読むだけであることを、
latest.json を差し替えて（ファイルは変えない）印が画面に出る／消えることでも確かめる。
使い方: python browser_checks/check_eps_revision_mark.py
"""
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
PORT = 8766
SCORE = f"http://localhost:{PORT}/value-monitor/tanuki_score/index.html"
STOCK = f"http://localhost:{PORT}/value-monitor/tanuki_valuation/stock.html?ticker="
DATA = DOCS / "value-monitor/tanuki_valuation/data"


def main():
    lat = {p.name: json.loads((p / "latest.json").read_text(encoding="utf-8")) for p in DATA.iterdir() if (p / "latest.json").exists()}
    marked = sorted(t for t, d in lat.items() if (d.get("eps_revision_mark") or {}).get("marked"))
    nomark = sorted(t for t, d in lat.items() if d.get("eps_revision_mark") and not d["eps_revision_mark"]["marked"])
    none = sorted(t for t, d in lat.items() if d.get("eps_revision_mark") is None)
    buys = sorted(t for t, d in lat.items() if d.get("tanuki_score") == "BUY")
    srv = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "local_site.py"), str(PORT), str(DOCS)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    res, errors = [], []
    try:
        for _ in range(30):
            try:
                urllib.request.urlopen(SCORE, timeout=1)
                break
            except Exception:
                time.sleep(0.3)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            br = p.chromium.launch()
            pg = br.new_page(viewport={"width": 1700, "height": 1100})
            pg.on("pageerror", lambda e: errors.append(f"pageerror {e}"))
            pg.on("console", lambda m: errors.append(m.text) if m.type == "error" and "Failed to load resource" not in m.text else None)
            pg.goto(SCORE, wait_until="networkidle")
            pg.wait_for_timeout(2500)
            cells = pg.evaluate("""() => { const out = {}; const th = [...document.querySelectorAll('th')]; 
              for (const t of th) { if (t.innerText.trim() !== 'EPS改定') continue; const tbl = t.closest('table'); const idx = [...t.parentElement.children].indexOf(t);
                for (const r of tbl.querySelectorAll('tbody tr')) { const tds = r.querySelectorAll('td'); const k = r.innerText.trim().split(/\\s+/)[0]; if (tds[idx]) out[k] = tds[idx].innerText.trim(); } }
              return out; }""")
            res.append(("TANUKI SCORE の表に「EPS改定」列", len(cells) > 0))
            res.append(("印あり（悪化）の銘柄が JSON と一致", sorted(t for t, v in cells.items() if v == "悪化") == [t for t in marked if t in cells], str(sorted(t for t, v in cells.items() if v == "悪化"))))
            res.append(("印なしは「なし」・確認できないは「—」", all(cells.get(t) == "なし" for t in nomark if t in cells) and all(cells.get(t) == "—" for t in none if t in cells)))
            chips = pg.evaluate("""() => [...document.querySelectorAll('.cat-card')].filter(c => c.innerText.includes('BUY')).flatMap(c => [...c.querySelectorAll('.cat-chip')].map(ch => [ch.querySelector('.ckr').innerText, ch.innerText.includes('EPS見通し悪化')]))""")
            chip_marked = sorted({t for t, f in chips if f})
            res.append(("BUY の分類カードの印が JSON と一致", chip_marked == sorted(t for t in buys if t in marked), f"{chip_marked} vs BUY∩印={[t for t in buys if t in marked]}"))
            pg.screenshot(path=str(ROOT / "browser_checks" / "_eps_score.png"), full_page=False)
            # 画面は読むだけ: BUY の1銘柄の印を差し替えると画面に出る
            t0 = next((t for t in buys if t not in marked and lat[t].get("eps_revision_mark")), None)
            if t0:
                alt = json.loads(json.dumps(lat[t0])); alt["eps_revision_mark"]["marked"] = True
                pg2 = br.new_page(viewport={"width": 1700, "height": 1100})
                pg2.route(f"**/tanuki_valuation/data/{t0}/latest.json*", lambda r: r.fulfill(status=200, content_type="application/json", body=json.dumps(alt)))
                pg2.goto(SCORE, wait_until="networkidle"); pg2.wait_for_timeout(2500)
                f = pg2.evaluate("""(t) => [...document.querySelectorAll('.cat-chip')].some(ch => ch.querySelector('.ckr').innerText === t && ch.innerText.includes('EPS見通し悪化'))""", t0)
                res.append((f"{t0} の印を差し替えると BUY カードに出る（画面は読むだけ）", f))
                pg2.close()
            for t, want in (("INTU", "見通し悪化の印"), ("NVDA", "印なし")):
                if t not in lat:
                    continue
                sp = br.new_page(viewport={"width": 1300, "height": 900})
                sp.on("pageerror", lambda e: errors.append(f"stock pageerror {e}"))
                sp.goto(STOCK + t, wait_until="networkidle"); sp.wait_for_selector("#eps-revision-row", timeout=8000)
                txt = sp.inner_text("#eps-revision-row")
                m = lat[t]["eps_revision_mark"]
                res.append((f"stock.html {t}: 「{want}」と数字が JSON と一致", want in txt and f"{m['eps_change_pct']}%" in txt and f"上方{m['up_30d']}件" in txt, txt[:90]))
                res.append((f"stock.html {t}: 判定の語（BUY 等）を足していない", "BUY" not in txt))
                if t == "INTU":
                    sp.screenshot(path=str(ROOT / "browser_checks" / "_eps_stock.png"), clip={"x": 0, "y": 0, "width": 1300, "height": 900})
                sp.close()
            if none:
                sp = br.new_page(); sp.goto(STOCK + none[0], wait_until="networkidle"); sp.wait_for_selector("#eps-revision-row", timeout=8000)
                res.append((f"stock.html {none[0]}（記録なし）: 「確認できない」", "確認できない" in sp.inner_text("#eps-revision-row")))
            br.close()
    finally:
        srv.terminate()
    bad = [r for r in res if not r[1]]
    for r in res:
        print(("OK  " if r[1] else "NG  ") + r[0] + (f"  [{r[2]}]" if len(r) > 2 and not r[1] else ""))
    print(f"\n{len(res) - len(bad)}/{len(res)} OK、コンソールエラー {len(errors)}件 {errors[:3]}")
    print(f"（印あり {len(marked)}・印なし {len(nomark)}・確認できない {len(none)}・BUY {len(buys)}）")
    return 1 if (bad or errors) else 0


if __name__ == "__main__":
    sys.exit(main())
