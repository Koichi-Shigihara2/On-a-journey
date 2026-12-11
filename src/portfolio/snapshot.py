#!/usr/bin/env python3
"""
ポートフォリオ日次スナップショット生成
毎日JST 22:30実行
"""
import json, os, sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

# python src/portfolio/snapshot.py で動かすと sys.path[0] が src/portfolio になり common が読めない。先頭でリポジトリの根を足す
# （[[MACRODATA-FRED-IMPORT-PATH-1]] と同じ。tests/test_workflow_script_imports.py が検査する）
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

JST = timezone(timedelta(hours=9))

def _nested_get(d, *keys):
    """ネストした辞書を安全に辿る。
    キーが存在しても値がNoneの場合、dict.get(key, default)のdefaultは効かず
    None.get(...)でAttributeErrorになるため、各段でdict判定してから辿る。"""
    cur = d
    for k in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(k)
    return cur

def main():
    # portfolio.jsonを読み込む
    pf_path = Path("docs/portfolio/data/portfolio.json")
    if not pf_path.exists():
        print("portfolio.json not found")
        return

    with open(pf_path, encoding="utf-8") as f:
        pf = json.load(f)

    date_str = datetime.now(JST).strftime("%Y-%m-%d")
    # 株価・ドル円は common/market_data/daily の確定した終値だけ（暫定の足は使わない。取れなければ None）
    # [[PORTFOLIO-PRICE-WEEKLY-STALE-1]]。150.0 などの既定値では埋めない
    from src.portfolio.price_source import confirmed_close, day_before, stale_days, usdjpy_close
    # スナップショットは JST 22:30＝米国の引けの前。その日の米国の終値はまだ無いので、前日以前の最新の確定の終値を使う
    as_of = day_before(date_str)
    fx = usdjpy_close(as_of)
    usdjpy, usdjpy_date = (fx if fx else (None, None))

    tickers = {t for b in pf.get("brokers", {}).values() for t in b.get("positions", {})}
    prices, price_dates = {}, {}
    for t in tickers:
        c = confirmed_close(t, as_of)
        if c:
            prices[t], price_dates[t] = c

    # ブローカー別・銘柄別に集計
    total_equity_usd = 0.0
    total_cash_usd   = 0.0
    total_cost_usd   = 0.0
    positions_snap   = {}
    broker_snap      = {}

    brokers = pf.get("brokers", {})
    for broker, bdata in brokers.items():
        cash = float(bdata.get("cash", 0))
        total_cash_usd += cash
        b_equity = 0.0
        b_cost   = 0.0

        for ticker, pos in bdata.get("positions", {}).items():
            shares   = float(pos.get("shares", 0))
            avg_cost = float(pos.get("avg_cost", 0))
            price    = prices.get(ticker)      # 取れなければ None（0 で評価しない）

            cost  = shares * avg_cost
            value = shares * price if price is not None else 0.0

            total_equity_usd += value
            total_cost_usd   += cost
            b_equity += value
            b_cost   += cost

            # 銘柄別集計（全ブローカー合算）
            if ticker not in positions_snap:
                positions_snap[ticker] = {
                    "shares": 0, "cost": 0, "value": 0, "price": price,
                    "price_date": price_dates.get(ticker),
                }
            positions_snap[ticker]["shares"] += shares
            positions_snap[ticker]["cost"]   += cost
            positions_snap[ticker]["value"]  += value

        broker_snap[broker] = {
            "cash_usd":   cash,
            "equity_usd": b_equity,
            "cost_usd":   b_cost,
            "pnl_usd":    b_equity - b_cost,
        }

    total_assets_usd = total_equity_usd + total_cash_usd
    total_pnl_usd    = total_equity_usd - total_cost_usd
    total_pnl_pct    = (total_pnl_usd / total_cost_usd * 100) if total_cost_usd else 0

    missing = sorted(t for t in positions_snap if positions_snap[t]["price"] is None)
    if missing:
        # 株価の取れない銘柄がある日は、合計を出さない（0 で評価した低い値を線に載せない）。画面は null の日を飛ばす
        total_assets_usd = total_equity_usd = total_pnl_usd = total_pnl_pct = None
        for t in missing:
            positions_snap[t]["value"] = None

    def _jpy(v):
        return v * usdjpy if (usdjpy is not None and v is not None) else None

    dates = [d for d in price_dates.values() if d]
    oldest = min(dates) if dates else None
    snapshot = {
        "date":             date_str,
        "usdjpy":           usdjpy,
        "usdjpy_date":      usdjpy_date,
        "price_date":       oldest,                          # 最も古い銘柄の株価の日付
        "stale_days":       stale_days(oldest, date_str),
        "price_missing":    missing,
        "total_assets_usd": total_assets_usd,
        "total_assets_jpy": _jpy(total_assets_usd),
        "total_equity_usd": total_equity_usd,
        "total_equity_jpy": _jpy(total_equity_usd),
        "total_cash_usd":   total_cash_usd,
        "total_cash_jpy":   _jpy(total_cash_usd),
        "total_pnl_usd":    total_pnl_usd,
        "total_pnl_jpy":    _jpy(total_pnl_usd),
        "total_pnl_pct":    total_pnl_pct,
        "brokers":          broker_snap,
        "positions":        positions_snap,
    }

    # history.jsonに追記
    hist_path = Path("docs/portfolio/data/history.json")
    if hist_path.exists():
        with open(hist_path, encoding="utf-8") as f:
            history = json.load(f)
    else:
        history = {"snapshots": []}

    # 同日のスナップショットがあれば上書き
    snaps = history.get("snapshots", [])
    snaps = [s for s in snaps if s.get("date") != date_str]
    snaps.append(snapshot)
    snaps.sort(key=lambda x: x["date"])
    history["snapshots"] = snaps

    with open(hist_path, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)

    print(f"スナップショット保存: {date_str}")
    jpy_txt = f"¥{_jpy(total_assets_usd):,.0f}" if _jpy(total_assets_usd) is not None else "取得できず"
    usd_txt = f"${total_assets_usd:,.0f}" if total_assets_usd is not None else "取得できず"
    print(f"  総資産: {usd_txt} / {jpy_txt}（株価の日付 {oldest}・ドル円 {usdjpy_date}）")
    if total_assets_usd is not None:
        print(f"  株式: ${total_equity_usd:,.0f} / キャッシュ: ${total_cash_usd:,.0f}")
        print(f"  評価損益: ${total_pnl_usd:,.0f} ({total_pnl_pct:+.1f}%)")
    if missing:
        print(f"  株価が取れない銘柄（合計は null）: {missing}")

if __name__ == "__main__":
    main()
