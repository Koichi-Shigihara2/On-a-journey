#!/usr/bin/env python3
"""Koichi の見立ての記録（[[HUMAN-JUDGMENT-LOG-1]] 案2: 記録だけ先に始める。評価と画面は 2027-01 上旬）。

形は恐怖の局面の記録（docs/value-monitor/universe_screen/data/fear_regime_log.json の judgments）と同じ:
date・week・ticker・source・direction・reason・entry_price・spx_price・fg。source は "human:koichi"、
過去の見立てを後から足すときは "human:koichi:retro"（記録の元が記憶のため分ける）。

- 向きは3つだけ: long（買い）・sell（売り）・avoid（見送り）
- Koichi が言うのは1行（銘柄・向き・理由）。日付が無ければ今日。入りの株価・S&P500・F&G・その日のシステムの判定は
  ここが自動で埋め、行に固定する（後から現在の値で書き換えない）
- 入りの値は「その日以前で最後の確定した終値」。週末・休日の見立ては直前の営業日の値になり、price_date に日付を残す
- 行は足すだけ（上書きしない。見立てを変えたら行を足す。同じ日・銘柄・出どころ・向きの完全な重複だけ足さない）
- 数え方: 同じ銘柄で最初に数えた行から30日以内の行は counts_in_eval=false（行は残す）。評価はこの印の行だけを数える。
  記録を足すたびに全行で付け直す（過去の見立てを後から足しても順序が合う）
- 外部の取得はしない（市場データ・score_history は手元のファイルを読む）

使い方:
  python tools/judgment_log.py add TSLA long "短期の底打ち" [--date 2026-11-06] [--retro]
  python tools/judgment_log.py list
"""
import argparse
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from src.universe.fear_regime import _price_on_or_before, fg_series, iso_week  # noqa: E402

LOG_PATH = REPO / "docs" / "value-monitor" / "judgment_log" / "data" / "judgment_log.json"
SCORE_HISTORY = REPO / "docs" / "value-monitor" / "tanuki_valuation" / "data" / "{t}" / "score_history.json"
DIRECTIONS = ("long", "sell", "avoid")
SOURCE = "human:koichi"
SOURCE_RETRO = "human:koichi:retro"
COUNT_WINDOW_DAYS = 30      # 同じ銘柄で最初に数えた行からこの日数以内は数えない
BENCH = "^GSPC"

DESCRIPTION = ("Koichi の見立ての記録（tools/judgment_log.py が書く。HUMAN-JUDGMENT-LOG-1 案2）。形は fear_regime_log.json の judgments と同じ。"
               "direction は long（買い）・sell（売り）・avoid（見送り）。entry_price・spx_price・fg・system は記録した日の時点の値を行に固定。"
               "counts_in_eval=false は同じ銘柄で最初に数えた行から30日以内の行（評価では数えない）。評価と画面は 2027-01 上旬に作る")


def _days(a: str, b: str) -> int:
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def load(path: Path = LOG_PATH) -> dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"_schema_version": "1.0", "_description": DESCRIPTION, "judgments": []}


def save(log: dict, path: Path = LOG_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    log["_description"] = DESCRIPTION
    path.write_text(json.dumps(log, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def mark_counts(judgments: list) -> None:
    """同じ銘柄で最初に数えた行から30日以内の行は数えない（日付順・同じ日は記録順）"""
    counted_dates: dict = {}
    for j in sorted(judgments, key=lambda r: (r["date"], r.get("recorded_at", ""))):
        firsts = counted_dates.setdefault(j["ticker"], [])
        if any(0 <= _days(f, j["date"]) <= COUNT_WINDOW_DAYS for f in firsts):
            j["counts_in_eval"] = False
        else:
            j["counts_in_eval"] = True
            firsts.append(j["date"])


def system_on(ticker: str, d: str, history_path: Path = None) -> dict | None:
    """その日以前で最後のシステムの判定（score_history.json）。記録が無ければ None（登録前の銘柄など）"""
    p = history_path or Path(str(SCORE_HISTORY).format(t=ticker))
    if not p.exists():
        return None
    rows = [r for r in json.loads(p.read_text(encoding="utf-8")) if r.get("date") and r["date"] <= d]
    if not rows:
        return None
    r = max(rows, key=lambda x: x["date"])
    return {"date": r["date"], "tanuki_score": r.get("tanuki_score"), "funda_score": r.get("funda_score")}


def _price_date(sym: str, d: str):
    p = REPO / "common" / "market_data" / "daily" / f"{sym}.json"
    if not p.exists():
        return None
    rows = [r["date"] for r in json.loads(p.read_text(encoding="utf-8"))["records"]
            if isinstance(r.get("close"), (int, float)) and r["close"] > 0 and not r.get("_no_yahoo_bar") and r["date"] <= d]
    return max(rows) if rows else None


def add(ticker: str, direction: str, reason: str, d: str = None, retro: bool = False, log: dict = None,
        price_fn=_price_on_or_before, fg_map: dict = None, system_fn=system_on, now: str = None) -> dict:
    """1行を足す。重複（日付・銘柄・出どころ・向きが同じ）なら足さず None"""
    if direction not in DIRECTIONS:
        raise ValueError(f"direction は {DIRECTIONS} のどれか: {direction}")
    ticker = ticker.upper()
    d = d or date.today().isoformat()
    date.fromisoformat(d)
    log = log if log is not None else load()
    src = SOURCE_RETRO if retro else SOURCE
    judg = log.setdefault("judgments", [])
    if any(j["date"] == d and j["ticker"] == ticker and j["source"] == src and j["direction"] == direction for j in judg):
        return None
    fgs = fg_map if fg_map is not None else fg_series()
    fg_d = max((k for k in fgs if k <= d), default=None)
    row = {"date": d, "week": iso_week(d), "ticker": ticker, "source": src, "direction": direction, "reason": reason,
           "entry_price": price_fn(ticker, d), "price_date": _price_date(ticker, d) if price_fn is _price_on_or_before else None,
           "spx_price": price_fn(BENCH, d), "fg": fgs.get(fg_d), "fg_date": fg_d, "system": system_fn(ticker, d),
           "recorded_at": now or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    judg.append(row)
    mark_counts(judg)
    return row


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("add")
    a.add_argument("ticker")
    a.add_argument("direction", choices=DIRECTIONS)
    a.add_argument("reason")
    a.add_argument("--date")
    a.add_argument("--retro", action="store_true")
    sub.add_parser("list")
    args = ap.parse_args(argv)
    log = load()
    if args.cmd == "add":
        row = add(args.ticker, args.direction, args.reason, args.date, args.retro, log)
        if row is None:
            print("同じ行があるので足しません")
            return 0
        save(log)
        print(json.dumps(row, ensure_ascii=False))
    else:
        for j in sorted(log["judgments"], key=lambda r: r["date"]):
            s = j.get("system") or {}
            print(f"{j['date']} {j['ticker']:6s} {j['direction']:5s} {j['source']:18s} 入り{j['entry_price']} S&P{j['spx_price']} "
                  f"F&G{j['fg']} 判定{s.get('tanuki_score')}/{s.get('funda_score')} 数える={j['counts_in_eval']} {j['reason']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
