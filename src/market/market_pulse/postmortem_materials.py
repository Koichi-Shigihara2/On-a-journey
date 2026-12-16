"""大きく動いた日の事後分析の起動の判定と材料づくり（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③、2026-12-16）。

起動の判定と材料の組み立てはこのファイルの1か所。決定と取り方は docs/architecture/MARKETPULSE_POSTMORTEM_STEP0.md。

- 起動: S&P500 か NASDAQ の前日比の絶対値が、その日を含まない直前60取引日（NYSE）の前日比の標本標準偏差の2倍以上。
- 夜の Market Pulse の回（collect_and_send.py、5分足の保存の後）が run_nightly() を呼ぶ。引けを過ぎた直近の取引日が起動した日で、
  ファイルがまだ無いときだけ作る。過去の日は `python src/market/market_pulse/postmortem_materials.py --date 2026-09-21`
  （起動していない日も作る。作り直す）。
- 出力: docs/market-monitor/market-pulse/data/materials/{date_et}.json。材料は M（指数の動き）・X（ほかの資産）・
  C（寄与度）・E（予定と決算）・H（見出し）。各項目に ID。欠けは missing に理由つきで書き、0や推測で埋めない。
- 取得は起動した日（と --date）だけ: Yahoo の earnings_dates（寄与の上位10銘柄）・FRED releases/dates・FRB calendar.json。
  最大12回で、有料のものは無い。
- 読み手: System Health の [S]（⑤の画面・④はまだ無い）。
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

_HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(_HERE)))
for _p in (REPO_ROOT, _HERE):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from common.market_data import calendar_universe as cu  # noqa: E402
from common.market_data import reader  # noqa: E402

ET = ZoneInfo("America/New_York")
_DATA_DIR = os.path.join(REPO_ROOT, "docs", "market-monitor", "market-pulse", "data")
MATERIALS_DIR = os.path.join(_DATA_DIR, "materials")
INTRADAY_DIR = os.path.join(_DATA_DIR, "intraday")
HEADLINES_DIR = os.path.join(_DATA_DIR, "headlines")
RELEASE_TIMES_PATH = os.path.join(REPO_ROOT, "config", "econ_release_times.json")

TRIGGER_SIGMA = 2.0
WINDOW = 60
TOP_N = 10
HEADLINES_STORE_START = "2026-11-01"   # 見出しの積み足し（①）の開始。これより前の日は配信に残っていた分だけ
INDEXES = [("spx", "^GSPC", "S&P500"), ("ndq", "^IXIC", "NASDAQ")]
# X の資産（記号, 名前, 単位）。^TNX は利回りなので差を bp で、ほかは変化率（%）
ASSETS = [("^TNX", "米10年債利回り", "bp"), ("DX-Y.NYB", "ドル指数", "%"), ("CL=F", "WTI原油", "%"), ("GC=F", "金", "%"),
          ("HYG", "ハイイールド債ETF（HYG）", "%"), ("^VIX", "VIX", "%"), ("ES=F", "S&P500先物", "%"), ("NQ=F", "NASDAQ100先物", "%")]
# 取引所の終値がある資産は、夜間・日中の境目に日足の終値を使う（^VIX の5分足の16:00の値は、終値〈16:15〉と大きくずれる）。
# ほか（先物・ドル指数）は日足の区切りが違うので、5分足の16:00の値を使う（前日比と「夜間＋日中」は一致しない）
CASH_CLOSE = {"^TNX", "HYG", "^VIX"}


def _closes(symbol: str, date_et: str, days: int) -> Dict[str, Dict[str, Any]]:
    """date_et までの日足（終値のある行だけ）{日付: 行}。"""
    return {r["date"]: r for r in reader.get_price_series_as_of(symbol, date_et, days=days)
            if not r.get("_gap") and r.get("close")}


def _prev_session(date_et: str) -> str:
    return cu.nyse_trading_days_ending(date_et, 2)[0]


def _change(series: Dict[str, Dict[str, Any]], date_et: str, prev: str) -> Optional[float]:
    if date_et not in series or prev not in series:
        return None
    return series[date_et]["close"] / series[prev]["close"] - 1


def trigger(date_et: str, closes: Callable[[str, str, int], Dict[str, Dict[str, Any]]] = _closes) -> Optional[Dict[str, Any]]:
    """起動の判定。どちらかの指数の当日か直前60回の前日比が揃わなければ None（判定できない）。"""
    out: Dict[str, Any] = {"window": WINDOW, "threshold_sigma": TRIGGER_SIGMA}
    fired = False
    for key, sym, _name in INDEXES:
        s = closes(sym, date_et, WINDOW + 12)
        days = sorted(d for d in s if d <= date_et and cu.is_nyse_trading_day(d))
        if len(days) < WINDOW + 2 or days[-1] != date_et or days[-2] != _prev_session(date_et):
            return None
        rets = [s[days[i]]["close"] / s[days[i - 1]]["close"] - 1 for i in range(1, len(days))]
        std = statistics.stdev(rets[-WINDOW - 1:-1])
        today = rets[-1]
        sigma = today / std
        out[key] = {"pct": round(today * 100, 2), "sigma": round(sigma, 2), "std_pct": round(std * 100, 3)}
        fired = fired or abs(sigma) >= TRIGGER_SIGMA
    out["fired"] = fired
    return out


# ── 5分足 ──
def _intraday(date_et: str, data_dir: str) -> Dict[str, Any]:
    try:
        with open(os.path.join(data_dir, f"{date_et}.json"), encoding="utf-8") as f:
            return json.load(f).get("tickers") or {}
    except FileNotFoundError:
        return {}


def _open_930(bars: Optional[Dict[str, list]]) -> Optional[float]:
    """09:30以降の最初の足の始値。"""
    for t, o in zip((bars or {}).get("t", []), (bars or {}).get("o", [])):
        if "09:30" <= t < "16:00" and o is not None:
            return o
    return None


def _value_before(bars: Optional[Dict[str, list]], hhmm: str) -> Optional[float]:
    """hhmm より前に始まった最後の足の終値（= hhmm の時点の値）。"""
    v = None
    for t, c in zip((bars or {}).get("t", []), (bars or {}).get("c", [])):
        if t < hhmm and c is not None:
            v = c
    return v


def _regular_close(bars: Optional[Dict[str, list]]) -> Optional[float]:
    return _value_before(bars, "16:00")


def _half_hour_moves(bars: Dict[str, list], prev_close: float) -> List[tuple]:
    """通常の時間帯を30分ごとに区切った変化（前日終値に対する割合）。[(区切りの始まり, 変化)]"""
    out, last = [], _open_930(bars)
    if last is None:
        return out
    start = 9 * 60 + 30
    while start < 16 * 60:
        end = start + 30
        hhmm = f"{start // 60:02d}:{start % 60:02d}"
        limit = f"{end // 60:02d}:{end % 60:02d}"
        v = _value_before(bars, limit)
        if v is not None:
            out.append((hhmm, (v - last) / prev_close))
            last = v
        start = end
    return out


def _share(part: float, total: float) -> Optional[int]:
    return None if not total else round(part / total * 100)


def material_m(date_et: str, prev: str, intraday: Dict[str, Any], missing: List[dict]) -> List[dict]:
    items: List[dict] = []
    for key, sym, name in INDEXES:
        s = _closes(sym, date_et, 10)
        if date_et not in s or prev not in s:
            missing.append({"material": "M", "reason": f"{name}の日足が無い"})
            continue
        p, c = s[prev]["close"], s[date_et]["close"]
        total = (c - p) / p
        bars = intraday.get(sym)
        o = _open_930(bars)
        source = "5分足"
        if o is None:
            o, source = s[date_et].get("open"), "日足"
            missing.append({"material": "M", "reason": f"{name}の5分足が無く、始値は日足（指数の始値は前日の終値に近い日がある）。時間帯の項目は無い"})
        base = {"index": name}

        def add(item: str, value: float, **extra):
            items.append({**base, "item": item, "pct": round(value * 100, 2), "share_pct": _share(value, total), **extra})

        items.append({**base, "item": "前日比", "pct": round(total * 100, 2), "close": round(c, 2), "prev_close": round(p, 2)})
        if o is None:
            missing.append({"material": "M", "reason": f"{name}の始値が無い"})
            continue
        add("ギャップ（前日終値→寄り付き）", (o - p) / p, open_source=source)
        add("日中（寄り付き→引け）", (c - o) / p)
        if source == "5分足":
            h1 = _value_before(bars, "10:30")
            if h1 is not None:
                add("最初の1時間（9:30→10:30）", (h1 - o) / p)
            moves = _half_hour_moves(bars, p)
            if moves:
                when, v = max(moves, key=lambda m: abs(m[1]))
                add("変化が最大の30分", v, time_et=when)
    return [{"id": f"M{i}", **x} for i, x in enumerate(items, 1)]


def _diff(a: Optional[float], b: Optional[float], unit: str) -> Optional[float]:
    """b から a への変化。unit が bp なら差×100（利回りの%の差）、それ以外は変化率（%）。"""
    if a is None or not b:
        return None
    return round((a - b) * 100, 1) if unit == "bp" else round((a / b - 1) * 100, 2)


def material_x(date_et: str, prev: str, intraday: Dict[str, Any], prev_intraday: Dict[str, Any],
               missing: List[dict]) -> List[dict]:
    items: List[dict] = []
    for sym, name, unit in ASSETS:
        item: Dict[str, Any] = {"symbol": sym, "name": name, "unit": unit}
        s = _closes(sym, date_et, 10)
        if date_et in s and prev in s:
            item["day_change"] = _diff(s[date_et]["close"], s[prev]["close"], unit)
            item["value"] = round(s[date_et]["close"], 4)
            if s[date_et].get("_provisional"):
                item["provisional"] = True
        bars = intraday.get(sym)
        o = _open_930(bars)
        if sym in CASH_CLOSE:
            c = (s.get(date_et) or {}).get("close") if o is not None else None
            pc = (s.get(prev) or {}).get("close")
        else:
            c, pc = _regular_close(bars), _regular_close(prev_intraday.get(sym))
        overnight, day = _diff(o, pc, unit), _diff(c, o, unit)
        if overnight is not None:
            item["overnight"] = overnight   # 前の取引日の引け（先物・ドルは16:00） → 当日の9:30
        if day is not None:
            item["intraday"] = day          # 当日の9:30 → 引け（先物・ドルは16:00）
        gaps = [k for k, ok in (("前日比", "day_change" in item), ("夜間", overnight is not None), ("日中", day is not None)) if not ok]
        if gaps:
            missing.append({"material": "X", "reason": f"{name}の{'・'.join(gaps)}が無い"})
        if len(item) > 3:
            items.append(item)
    return [{"id": f"X{i}", **x} for i, x in enumerate(items, 1)]


def material_c(date_et: str, prev: str, index_pct: Optional[float], missing: List[dict], *,
               constituents: Optional[List[str]] = None) -> Dict[str, Any]:
    """S&P500の寄与度。重みは発行済み株数（attributes の shares_outstanding、1時点）×前日の終値。"""
    tickers = constituents if constituents is not None else cu.sp500_constituents(max_age_days=10 ** 6)   # 取得せず控えを読む
    rows, lost = [], []
    for t in tickers:
        a = reader.get_attributes(t) or {}
        s = _closes(t, date_et, 5)
        r = _change(s, date_et, prev)
        shares = a.get("shares_outstanding")
        if r is None or not shares:
            lost.append(t)
            continue
        rows.append((t, r, shares * s[prev]["close"], a.get("sector") or "不明"))
    total = sum(x[2] for x in rows)
    if not total:
        missing.append({"material": "C", "reason": "構成銘柄の日足・株数が無い"})
        return {"items": [], "check": None}
    contrib = [(t, r, cap / total, cap / total * r * 100, sec) for t, r, cap, sec in rows]
    items: List[dict] = [{"kind": "銘柄", "ticker": t, "contribution_pt": round(pt, 3), "pct": round(r * 100, 2),
                          "weight_pct": round(w * 100, 2), "sector": sec}
                         for t, r, w, pt, sec in sorted(contrib, key=lambda x: (-abs(x[3]), x[0]))[:TOP_N]]
    sectors: Dict[str, float] = {}
    for _t, _r, _w, pt, sec in contrib:
        sectors[sec] = sectors.get(sec, 0.0) + pt
    items += [{"kind": "セクター", "sector": sec, "contribution_pt": round(v, 3)}
              for sec, v in sorted(sectors.items(), key=lambda kv: (-abs(kv[1]), kv[0]))]
    summed = sum(x[3] for x in contrib)
    check = {"sum_pt": round(summed, 3), "index_pct": index_pct, "names": len(rows), "missing_tickers": sorted(lost),
             "diff_pt": None if index_pct is None else round(summed - index_pct, 3),
             "shares_as_of": "取得の時点の株数（過去の日は近似）"}
    if lost:
        missing.append({"material": "C", "reason": f"{len(lost)}銘柄の日足か株数が無い: {', '.join(sorted(lost)[:8])}"})
    return {"items": [{"id": f"C{i}", **x} for i, x in enumerate(items, 1)], "check": check}


# ── E. 予定と決算 ──
def _default_earnings(ticker: str) -> List[Dict[str, Any]]:
    """Yahoo の earnings_dates（発表の日時〈tz付き〉・予想・実績・差%）。取れないのは例外。"""
    import pandas as pd
    import yfinance as yf
    df = yf.Ticker(ticker).earnings_dates
    if df is None or df.empty:
        raise RuntimeError("earnings_dates が空")

    def num(v):
        return None if v is None or pd.isna(v) else round(float(v), 4)

    return [{"at": ts.to_pydatetime(), "eps_estimate": num(r.get("EPS Estimate")), "eps_actual": num(r.get("Reported EPS")),
             "surprise_pct": num(r.get("Surprise(%)"))} for ts, r in df.iterrows()]


def load_release_times(path: str = RELEASE_TIMES_PATH) -> Dict[str, str]:
    """{指標の表示名: "HH:MM"（ET）}。表に無い指標は日付だけ。"""
    with open(path, encoding="utf-8") as f:
        return {v["name"]: v["time_et"] for v in json.load(f)["releases"].values()}


def material_e(date_et: str, prev: str, tickers: List[str], missing: List[dict], calls: Dict[str, int], *,
               earnings: Callable[[str], List[dict]] = _default_earnings,
               econ: Optional[Callable[[date, date], List[dict]]] = None,
               fed: Optional[Callable[[date, date], List[dict]]] = None,
               release_times: Optional[Dict[str, str]] = None) -> List[dict]:
    """前の取引日の引けから当日の引けまでの予定。時刻の無い経済指標は当日の日付のもの。"""
    import market_calendar as mc
    econ = econ or mc.econ_events
    fed = fed or mc.fed_events
    times = load_release_times() if release_times is None else release_times
    start, end = cu.nyse_close_utc(prev), cu.nyse_close_utc(date_et)
    d = date.fromisoformat(date_et)
    items: List[dict] = []
    calls["fred"] = 1
    try:
        for e in econ(d, d):
            items.append({"kind": "経済指標", "title": e["title"], "date_et": e["date_et"], "time_et": times.get(e["title"])})
    except Exception as ex:
        missing.append({"material": "E", "reason": f"経済指標の取得に失敗（{type(ex).__name__}）"})
    calls["frb"] = 1
    try:
        for e in sorted(fed(date.fromisoformat(prev), d), key=lambda x: (x["date_et"], x["time_et"] or "")):
            if e["time_et"]:
                at = datetime.fromisoformat(f"{e['date_et']}T{e['time_et']}").replace(tzinfo=ET)
                if not start <= at <= end:
                    continue
            elif e["date_et"] != date_et:
                continue
            items.append({"kind": e["kind"], "title": e["title"], "date_et": e["date_et"], "time_et": e["time_et"]})
    except Exception as ex:
        missing.append({"material": "E", "reason": f"FRBの予定の取得に失敗（{type(ex).__name__}）"})
    failed = []
    for t in tickers[:TOP_N]:
        calls["yahoo_earnings"] = calls.get("yahoo_earnings", 0) + 1
        try:
            rows = earnings(t)
        except Exception as ex:
            failed.append(f"{t}（{type(ex).__name__}）")
            continue
        for r in rows:
            if start <= r["at"] < end:   # 前日の引け後〜当日の引け前の発表（当日の引け後は当日の動きに入らない）
                at = r["at"].astimezone(ET)
                items.append({"kind": "決算", "title": f"{t} 決算発表", "ticker": t, "date_et": at.strftime("%Y-%m-%d"),
                              "time_et": at.strftime("%H:%M"), "eps_estimate": r["eps_estimate"],
                              "eps_actual": r["eps_actual"], "surprise_pct": r["surprise_pct"]})
    if failed:
        missing.append({"material": "E", "reason": f"決算の日時の取得に失敗: {', '.join(failed)}"})
    return [{"id": f"E{i}", **x} for i, x in enumerate(items, 1)]


# ── H. 見出し ──
def material_h(date_et: str, prev: str, missing: List[dict], *, data_dir: str = HEADLINES_DIR) -> List[dict]:
    """前の取引日の引けから当日の引けまでの時刻の見出しすべて。ID は保存のときのまま。"""
    start, end = cu.nyse_close_utc(prev), cu.nyse_close_utc(date_et)
    d, last = date.fromisoformat(prev), date.fromisoformat(date_et)
    found: Dict[str, tuple] = {}   # 同じ記事が2日のファイルにあれば早い時刻の方
    while d <= last:
        try:
            with open(os.path.join(data_dir, f"{d.isoformat()}.json"), encoding="utf-8") as f:
                rows = json.load(f).get("items") or []
        except FileNotFoundError:
            rows = []
        for i in rows:
            try:
                at = datetime.fromisoformat((i.get("published_utc") or "").replace("Z", "+00:00"))
            except ValueError:
                continue
            if start < at <= end and (i["id"] not in found or at < found[i["id"]][0]):
                found[i["id"]] = (at, {"id": i["id"], "time_et": at.astimezone(ET).strftime("%m-%d %H:%M"),
                                       "source": i.get("source"), "title": i.get("title")})
        d += timedelta(days=1)
    if prev < HEADLINES_STORE_START:
        missing.append({"material": "H", "reason": f"見出しの保存は{HEADLINES_STORE_START}から。それより前は配信に残っていた分だけ"
                        if found else f"見出しの保存は{HEADLINES_STORE_START}から"})
    elif not found:
        missing.append({"material": "H", "reason": "見出しが無い"})
    return [x for _at, x in sorted(found.values(), key=lambda p: (p[0], p[1]["id"]))]


def build(date_et: str, *, intraday_dir: str = INTRADAY_DIR, headlines_dir: str = HEADLINES_DIR,
          constituents: Optional[List[str]] = None, **e_sources) -> Dict[str, Any]:
    """1日分の材料。date_et が NYSE の取引日でない・引けていない・指数の日足が無いのは例外。"""
    close = cu.nyse_close_utc(date_et)
    if close is None:
        raise ValueError(f"{date_et} はNYSEの取引日でない")
    if close > datetime.now(timezone.utc):
        raise ValueError(f"{date_et} はまだ引けていない")
    trig = trigger(date_et)
    if trig is None:
        raise ValueError(f"{date_et} の指数の日足が揃わず、起動を判定できない")
    prev = _prev_session(date_et)
    missing: List[dict] = []
    calls: Dict[str, int] = {}
    intraday, prev_intraday = _intraday(date_et, intraday_dir), _intraday(prev, intraday_dir)
    m = material_m(date_et, prev, intraday, missing)
    x = material_x(date_et, prev, intraday, prev_intraday, missing)
    c = material_c(date_et, prev, trig["spx"]["pct"], missing, constituents=constituents)
    top = [i["ticker"] for i in c["items"] if i["kind"] == "銘柄"]
    e = material_e(date_et, prev, top, missing, calls, **e_sources)
    h = material_h(date_et, prev, missing, data_dir=headlines_dir)
    return {"date_et": date_et, "prev_date_et": prev, "trigger": trig, "M": m, "X": x, "C": c["items"],
            "contribution_check": c["check"], "E": e, "H": h, "missing": missing, "calls": calls}


def path_for(date_et: str, out_dir: str = MATERIALS_DIR) -> str:
    return os.path.join(out_dir, f"{date_et}.json")


def write(doc: Dict[str, Any], out_dir: str = MATERIALS_DIR) -> str:
    os.makedirs(out_dir, exist_ok=True)
    p = path_for(doc["date_et"], out_dir)
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    return p


def run_nightly(now: Optional[datetime] = None, out_dir: str = MATERIALS_DIR) -> str:
    """夜の回。引けを過ぎた直近の取引日が起動した日で、ファイルが無ければ作る。何をしたかの1行を返す。"""
    date_et = cu.nyse_latest_closed_day(now or datetime.now(timezone.utc))
    if date_et is None:
        return "直近の取引日なし"
    if os.path.exists(path_for(date_et, out_dir)):
        return f"{date_et}: 作成済み"
    trig = trigger(date_et)
    if trig is None:
        raise ValueError(f"{date_et} の指数の日足が揃わず、起動を判定できない")
    if not trig["fired"]:
        return f"{date_et}: 起動しない（S&P500 {trig['spx']['sigma']:+.1f}σ・NASDAQ {trig['ndq']['sigma']:+.1f}σ）"
    doc = build(date_et)
    write(doc, out_dir)
    return f"{date_et}: 材料を作った（欠け {len(doc['missing'])}件・取得 {sum(doc['calls'].values())}回）"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--date", nargs="+", help="作る日（ET、YYYY-MM-DD）。起動していない日も作り直す。省くと夜の回と同じ")
    ap.add_argument("--out-dir", default=MATERIALS_DIR)
    a = ap.parse_args(argv)
    if not a.date:
        print(f"[INFO] 事後分析の材料: {run_nightly(out_dir=a.out_dir)}")
        return 0
    for d in a.date:
        doc = build(d)
        write(doc, a.out_dir)
        t = doc["trigger"]
        print(f"[INFO] {d}: 起動{'する' if t['fired'] else 'しない'}・M{len(doc['M'])} X{len(doc['X'])} C{len(doc['C'])} "
              f"E{len(doc['E'])} H{len(doc['H'])}・取得 {sum(doc['calls'].values())}回")
        for m in doc["missing"]:
            print(f"  欠け {m['material']}: {m['reason']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
