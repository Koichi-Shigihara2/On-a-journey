"""大きく動いた日のページの付け足しのデータ（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ⑤、2026-12-16）。

画面（docs/market-monitor/market-pulse/postmortem.html）は読むだけで、ここで作る値と、材料（③）・仮説（④）をそのまま出す。
- data/postmortem/{date_et}.json: その日の保有の銘柄の変化率（作るときに1回だけ。保有は sector_rotation.watch_tickers() の held =
  作る時点の保有）と、T+1・T+5 の事実（指数の戻り・米10年債利回り・11業種のETF。その日の終値からの変化）。Grok は呼ばない。
- data/postmortem/index.json: 起動した日の一覧（新しい順）と、Market Pulse のトップに出す1行 banner（最新の起動日から
  5取引日のあいだだけ。それ以外は null）。
書くのはこのファイルだけ。夜の Market Pulse の回（collect_and_send.py、仮説の後）が run_nightly() を呼ぶ。過去の日は
`python src/market/market_pulse/postmortem_page.py --date 2026-10-30 ...`。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

_HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(_HERE)))
for _p in (REPO_ROOT, _HERE):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import postmortem_hypotheses as ph  # noqa: E402
import postmortem_materials as pm  # noqa: E402
import sector_rotation as sr  # noqa: E402
from common.market_data import calendar_universe as cu  # noqa: E402

PAGE_DIR = os.path.join(os.path.dirname(pm.MATERIALS_DIR), "postmortem")
FOLLOW_DAYS = (1, 5)
BANNER_DAYS = 5   # 最新の起動日からこの取引日数のあいだ、トップに1行を出す（T+5 の書き足しと同じ長さ）


def _pct(symbol: str, base: str, target: str) -> Optional[float]:
    """base の終値から target の終値への変化率（%）。どちらかの日足が無ければ None。"""
    s = pm._closes(symbol, target, 15)
    if base not in s or target not in s:
        return None
    return round((s[target]["close"] / s[base]["close"] - 1) * 100, 2)


def held_changes(date_et: str, tickers: List[str]) -> Dict[str, Any]:
    prev = cu.nyse_trading_days_ending(date_et, 2)[0]
    rows = [{"ticker": t, "pct": _pct(t, prev, date_et)} for t in tickers]
    return {"rows": sorted([r for r in rows if r["pct"] is not None], key=lambda r: (r["pct"], r["ticker"])),
            "missing": [r["ticker"] for r in rows if r["pct"] is None]}


def follow(date_et: str, n: int, day_pct: Dict[str, float], now: datetime) -> Optional[Dict[str, Any]]:
    """date_et の n 取引日後の事実。まだ引けていない・指数の日足が無いときは None（次の回で書く）。
    retrace_pct は、当日の動きのうち打ち消した割合（正 = 逆向きに戻した）。"""
    target = cu.nyse_trading_days_add(date_et, n).isoformat()
    close = cu.nyse_close_utc(target)
    if close is None or close > now:
        return None
    out: Dict[str, Any] = {"date": target, "indexes": [], "sectors": []}
    for key, sym, name in pm.INDEXES:
        v = _pct(sym, date_et, target)
        if v is None:
            return None
        day = day_pct.get(key)
        out["indexes"].append({"name": name, "pct": v, "retrace_pct": None if not day else round(-v / day * 100)})
    t = pm._closes("^TNX", target, 15)
    out["tnx_bp"] = round((t[target]["close"] - t[date_et]["close"]) * 100, 1) if date_et in t and target in t else None
    for etf in sr.SECTORS:
        out["sectors"].append({"etf": etf, "name": sr.SECTOR_JA[etf], "pct": _pct(etf, date_et, target)})
    out["sectors"].sort(key=lambda x: (x["pct"] is None, -(x["pct"] or 0), x["etf"]))
    return out


def _load(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def _write(path: str, doc: Dict[str, Any]) -> bool:
    """中身が変わるときだけ書く。"""
    if _load(path) == doc:
        return False
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    return True


def fired_days(materials_dir: str = pm.MATERIALS_DIR) -> List[Dict[str, Any]]:
    """起動した日の材料（新しい順）。"""
    names = sorted((n for n in (os.listdir(materials_dir) if os.path.isdir(materials_dir) else [])
                    if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", n)), reverse=True)
    docs = [_load(os.path.join(materials_dir, n)) for n in names]
    return [d for d in docs if d and d["trigger"]["fired"]]


def update_day(m: Dict[str, Any], now: datetime, page_dir: str = PAGE_DIR, tickers: Optional[List[str]] = None) -> bool:
    """1日分。保有は最初に作るときだけ、T+n はまだ無いものだけを足す。書いたら True。"""
    date_et = m["date_et"]
    path = os.path.join(page_dir, f"{date_et}.json")
    doc = _load(path)
    if doc is None:
        held = sr.watch_tickers(REPO_ROOT)["held"] if tickers is None else tickers
        doc = {"date_et": date_et, "holdings_listed_on": now.astimezone(pm.ET).strftime("%Y-%m-%d"),
               "holdings": held_changes(date_et, held), "follow": {}}
    else:
        doc = json.loads(json.dumps(doc))
    day_pct = {key: m["trigger"][key]["pct"] for key, _s, _n in pm.INDEXES}
    for n in FOLLOW_DAYS:
        if f"t{n}" not in doc["follow"]:
            f = follow(date_et, n, day_pct, now)
            if f:
                doc["follow"][f"t{n}"] = f
    return _write(path, doc)


def banner_text(m: Dict[str, Any], h: Optional[Dict[str, Any]]) -> str:
    """トップの1行。指数の動きと、仮説があるかと確からしさだけ（Grok の文は別ページだけに出す）。"""
    moves = "・".join(f"{name} {m['trigger'][key]['pct']:+.2f}%（{m['trigger'][key]['sigma']:+.1f}σ）".replace("-", "−")
                     for key, _sym, name in pm.INDEXES)
    text = f"大きく動いた日 {m['date_et'][5:]}: {moves}"
    if h and h["hypotheses"]:
        text += f"｜AI の仮説あり（確からしさ {h['hypotheses'][0]['confidence']}）"
    return text


def index_doc(days: List[Dict[str, Any]], now: datetime, hypotheses_dir: str = ph.HYPOTHESES_DIR) -> Dict[str, Any]:
    rows = []
    for m in days:
        h = _load(ph.path_for(m["date_et"], hypotheses_dir))
        rows.append({"date_et": m["date_et"], "trigger": {k: m["trigger"][k] for k in ("spx", "ndq")}, "has_hypotheses": h is not None})
    banner = None
    latest_closed = cu.nyse_latest_closed_day(now)
    if days and latest_closed and latest_closed <= cu.nyse_trading_days_add(days[0]["date_et"], BANNER_DAYS).isoformat():
        m = days[0]
        h = _load(ph.path_for(m["date_et"], hypotheses_dir))
        banner = {"date_et": m["date_et"], "text": banner_text(m, h)}
    return {"days": rows, "banner": banner}


def run_nightly(now: Optional[datetime] = None, page_dir: str = PAGE_DIR, materials_dir: str = pm.MATERIALS_DIR,
                hypotheses_dir: str = ph.HYPOTHESES_DIR, tickers: Optional[List[str]] = None) -> str:
    now = now or datetime.now(timezone.utc)
    days = fired_days(materials_dir)
    written = [m["date_et"] for m in days if update_day(m, now, page_dir, tickers)]
    _write(os.path.join(page_dir, "index.json"), index_doc(days, now, hypotheses_dir))
    return f"起動日 {len(days)}日・書いた {written}"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--date", nargs="+", help="この日だけを書き足す（ET、YYYY-MM-DD）。省くと夜の回と同じ（全部の起動日）")
    a = ap.parse_args(argv)
    now = datetime.now(timezone.utc)
    if not a.date:
        print(f"[INFO] 事後分析のページ: {run_nightly(now)}")
        return 0
    days = fired_days()
    for m in days:
        if m["date_et"] in a.date:
            print(f"[INFO] {m['date_et']}: {'書いた' if update_day(m, now) else '変化なし'}")
    _write(os.path.join(PAGE_DIR, "index.json"), index_doc(days, now))
    return 0


if __name__ == "__main__":
    sys.exit(main())
