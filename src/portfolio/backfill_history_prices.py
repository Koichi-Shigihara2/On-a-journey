#!/usr/bin/env python3
"""history.json の過去分の株価・評価額・損益・ドル円を、daily の確定した終値で直す
（[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]、2026-12-11）。

- 既定は --dry-run（前後の表を出すだけ。ファイルは変えない）。`--apply` で書く。2回目以降は同じ結果（冪等）。
- 各スナップショット D の株価は「D の前日以前の最新の確定の終値」（スナップショットは米国の引けの前に取る）。
- 直すのは positions[T].price/value/price_date、total_equity/assets/pnl（USD・JPY）、total_pnl_pct、usdjpy。
  現金・取得額（cost）・保有株数は行にある値のまま。brokers の内訳は銘柄別の保有が行に無いので直さない。
- 株価（または保有銘柄の1つ）が取れない日は合計を null にする（0 で評価しない）。
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.portfolio.price_source import confirmed_close, day_before, stale_days, usdjpy_close  # noqa: E402

HIST = Path("docs/portfolio/data/history.json")
NOTE = ("2026-12-11: 株価・評価額・損益・ドル円を common/market_data/daily の確定した終値で直した"
        "（[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]）。それまでは HypeCore の週1回の株価（最長22日同じ値）と"
        "ドル円の既定値で計算していた。brokers の内訳・現金・取得額・保有株数は直していない。"
        "株価が取れない日の合計は null（画面は飛ばして描く）")


def fix_snapshot(s: dict, base_dir=None) -> dict:
    d = s["date"]
    as_of = day_before(d)
    out = dict(s)
    fx = usdjpy_close(as_of, base_dir)
    usdjpy, usdjpy_date = fx if fx else (None, None)
    pos = {}
    equity = cost = 0.0
    dates, missing = [], []
    for t, p in s.get("positions", {}).items():
        q = dict(p)
        c = confirmed_close(t, as_of, base_dir)
        if c:
            q["price"], q["price_date"] = c
            q["value"] = p["shares"] * c[0]
            equity += q["value"]
            dates.append(c[1])
        else:
            q["price"], q["price_date"], q["value"] = None, None, None
            missing.append(t)
        cost += p.get("cost", 0)
        pos[t] = q
    cash = s.get("total_cash_usd", 0.0)
    oldest = min(dates) if dates else None
    if missing:
        equity = assets = pnl = pct = None
    else:
        assets, pnl = equity + cash, equity - cost
        pct = pnl / cost * 100 if cost else 0

    def j(v):
        return v * usdjpy if (usdjpy is not None and v is not None) else None

    out.update({
        "usdjpy": usdjpy, "usdjpy_date": usdjpy_date, "price_date": oldest,
        "stale_days": stale_days(oldest, d), "price_missing": sorted(missing),
        "total_assets_usd": assets, "total_assets_jpy": j(assets),
        "total_equity_usd": equity, "total_equity_jpy": j(equity),
        "total_cash_jpy": j(cash),
        "total_pnl_usd": pnl, "total_pnl_jpy": j(pnl), "total_pnl_pct": pct,
        "positions": pos,
    })
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="書き込む（省略時は dry-run）")
    ap.add_argument("--table", type=int, default=12, help="前後の表に出す行数（日付を等間隔に）")
    a = ap.parse_args(argv)
    h = json.loads(HIST.read_text(encoding="utf-8"))
    old = h["snapshots"]
    new = [fix_snapshot(s) for s in old]
    n_null = sum(1 for s in new if s["total_assets_usd"] is None)
    changed = sum(1 for o, n in zip(old, new) if (o.get("total_equity_usd") or 0) and n["total_equity_usd"] is not None
                  and abs(n["total_equity_usd"] / o["total_equity_usd"] - 1) > 0.01)
    print(f"スナップショット {len(old)} 件 / 株式評価額が ±1% を超えて変わる {changed} 件 / 合計が null になる {n_null} 件")
    print("日付       | 株式評価額 前 → 後 (USD)        | 評価損益% 前 → 後 | ドル円 前 → 後")
    step = max(1, len(old) // a.table)
    idx = sorted(set(list(range(0, len(old), step)) + [len(old) - 1]))
    f = lambda v, w=0: "null" if v is None else f"{v:,.{w}f}"
    for i in idx:
        o, n = old[i], new[i]
        print(f"{o['date']} | {f(o.get('total_equity_usd')):>10} → {f(n['total_equity_usd']):>10} | "
              f"{f(o.get('total_pnl_pct'),1):>6} → {f(n['total_pnl_pct'],1):>6} | {o.get('usdjpy')} → {n['usdjpy']}")
    if not a.apply:
        print("(dry-run。書くには --apply)")
        return 0
    h["snapshots"] = new
    notes = h.setdefault("notes", [])
    if NOTE not in notes:
        notes.append(NOTE)
    HIST.write_text(json.dumps(h, ensure_ascii=False, indent=2), encoding="utf-8")
    print("history.json を書いた")
    return 0


if __name__ == "__main__":
    sys.exit(main())
