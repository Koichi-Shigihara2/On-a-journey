"""金利画面（docs/market-monitor/rates/）のデータを作る: 利上げ・利下げの転換が近いかを3つの計器で段階にする（[[RATE-TURN-SCREEN-1]]）。

FRED は呼ばない。common/macro_data/series/ に保存した系列を reader.py 経由で読み、OUT_PATH に1ファイル書くだけ。
日付の予測は出さない（検証では、点灯から転換までの長さが数か月〜3年とばらついた）。

判断月 t で使う値は、その月に公表済みのものだけ:
  p   コアPCE前年比（t-2 月）
  u   失業率の3か月平均（t-3〜t-1 月。欠けた月〈2025-10〉は除いた平均、2か月未満なら None）
  u*  自然失業率 NROU（四半期の値をその四半期の各月に使う）
  R   テイラー則の目安の金利 = 2 + p + 0.5(p-2) + 2(u*-u)。dR はその6か月変化
  spr 2年債 − 実効FF金利（t-1 月の月平均）
計器は「いまの姿勢と逆向き d（+1=利上げ, -1=利下げ）」について点灯を見る:
  ベクトル d*dR > 0.25 ／ 市場 d*spr > 0.25 ／ 当局 d*(SEPの翌年末FF中央値 − 目標の中値) > 0.125
段階: 点灯0=hold（現状維持）・1=sign（兆し）・2以上=near（転換が近い）

使い方: python src/market/rates/rate_turn.py
"""
from __future__ import annotations

import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.json_io import atomic_write_json  # noqa: E402
from common.macro_data import fomc_calendar, reader  # noqa: E402

OUT_PATH = os.path.join(_REPO_ROOT, "docs", "market-monitor", "rates", "data", "rate_turn.json")
LEDGER_PATH = os.path.join(_REPO_ROOT, "config", "fomc_stance_ledger.json")
JST = timezone(timedelta(hours=9))

HIKE, CUT = 1, -1
TH_VECTOR = 0.25
TH_MARKET = 0.25
TH_SEP = 0.125      # 利上げ1回（0.25%）の半分。SEPは小数1桁に丸めて公表されるので、4.125 と 4.1 の差のような丸めの差で点灯させない
TH_SAHM = 0.3
TH_FLAT = 0.1       # これ以下の6か月変化は「横ばい」と書く（言葉だけ。点灯には使わない）
PCE_TARGET = 2.0
HISTORY_START = "1985-01"
PATH_START = "2021-01"
TURNS_START = "1989-06"     # これより前の1980年代の細かい往復は転換に数えない
STANCE_BEFORE_START = HIKE  # 1989-06 の利下げの前は利上げ局面（1988〜89年）
HORIZON = 12                # 検証: 点灯から何か月以内の転換を当たりとするか

MonthMap = Dict[str, float]


# ── 月の計算 ─────────────────────────────────────────────
def add_months(m: str, k: int) -> str:
    y, n = int(m[:4]), int(m[5:7]) - 1 + k
    return f"{y + n // 12}-{n % 12 + 1:02d}"


def month_range(start: str, end: str) -> List[str]:
    out = []
    while start <= end:
        out.append(start)
        start = add_months(start, 1)
    return out


def to_months(records: List[Dict[str, Any]]) -> MonthMap:
    """観測値の列を 'YYYY-MM' → 値 に（日次の系列は月の最後の値）"""
    return {r["as_of"][:7]: r["value"] for r in sorted(records, key=lambda r: r["as_of"]) if r.get("value") is not None}


# ── 判断月の値 ────────────────────────────────────────────
def yoy(idx: MonthMap, m: str) -> Optional[float]:
    a, b = idx.get(m), idx.get(add_months(m, -12))
    return (a / b - 1) * 100 if a is not None and b else None


def natural_rate(nrou: MonthMap, m: str) -> Optional[float]:
    """四半期の系列（1・4・7・10月）を、その四半期の各月に使う"""
    return nrou.get(f"{m[:4]}-{(int(m[5:7]) - 1) // 3 * 3 + 1:02d}")


def unemployment_3m(ur: MonthMap, t: str) -> Optional[float]:
    v = [ur[m] for m in (add_months(t, -k) for k in (1, 2, 3)) if m in ur]
    return sum(v) / len(v) if len(v) >= 2 else None


def _diff(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return a - b if a is not None and b is not None else None


def taylor(p: Optional[float], u: Optional[float], ustar: Optional[float]) -> Optional[float]:
    if p is None or u is None or ustar is None:
        return None
    return 2 + p + 0.5 * (p - PCE_TARGET) + 2 * (ustar - u)


def metrics(d: Dict[str, MonthMap], t: str) -> Dict[str, Optional[float]]:
    """判断月 t の値（t に公表済みのデータだけ）"""
    def level(m: str) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        # 直前の月までの失業率（UNRATE は翌月の第1金曜）が無ければ None になる
        u = unemployment_3m(d["UNRATE"], m)
        return yoy(d["PCEPILFE"], add_months(m, -2)), u, natural_rate(d["NROU"], m)

    p, u, us = level(t)
    p6, u6, us6 = level(add_months(t, -6))
    prev = add_months(t, -1)
    trail = [unemployment_3m(d["UNRATE"], add_months(t, -k)) for k in range(13)]
    known = [x for x in trail if x is not None]
    r = taylor(p, u, us)
    return {
        "p": p, "dp": _diff(p, p6), "u": u, "du": _diff(u, u6), "ustar": us, "gap": _diff(u, us),
        "dR": _diff(r, taylor(p6, u6, us6)),
        "spr": _diff(d["GS2"].get(prev), d["FEDFUNDS"].get(prev)),
        "sahm": u - min(known) if u is not None and known else None,
    }


def judgement_month(d: Dict[str, MonthMap], today: str) -> Optional[str]:
    """材料（コアPCE t-2、失業率・2年債・FF金利 t-1）がそろった最新の月。今月を上限に、最大6か月さかのぼる"""
    for k in range(7):
        t = add_months(today, -k)
        prev = add_months(t, -1)
        if (all(prev in d[s] for s in ("UNRATE", "GS2", "FEDFUNDS")) and add_months(t, -2) in d["PCEPILFE"]):
            return t
    return None


# ── 政策金利の向き ─────────────────────────────────────────
def detect_turns(target: MonthMap, start: str = TURNS_START, initial: int = STANCE_BEFORE_START) -> List[Dict[str, Any]]:
    """政策金利の目標（月末値）の動く向きが変わった月の一覧"""
    out: List[Dict[str, Any]] = []
    stance, prev = initial, target.get(add_months(start, -1))
    for m in sorted(x for x in target if x >= start):
        if prev is not None and target[m] != prev:
            way = HIKE if target[m] > prev else CUT
            if way != stance:
                out.append({"month": m, "dir": way})
                stance = way
        prev = target[m]
    return out


def stance_at(turns: List[Dict[str, Any]], m: str) -> int:
    past = [x["dir"] for x in turns if x["month"] <= m]
    return past[-1] if past else STANCE_BEFORE_START


# ── 計器と段階 ────────────────────────────────────────────
def _lit(d: int, value: Optional[float], threshold: float) -> Optional[bool]:
    return None if value is None else d * value > threshold


def gauges(d: int, m: Dict[str, Optional[float]], sep_diff: Optional[float]) -> Dict[str, Dict[str, Any]]:
    return {
        "vector": {"value": m["dR"], "threshold": TH_VECTOR, "lit": _lit(d, m["dR"], TH_VECTOR)},
        "market": {"value": m["spr"], "threshold": TH_MARKET, "lit": _lit(d, m["spr"], TH_MARKET)},
        "sep": {"value": sep_diff, "threshold": TH_SEP, "lit": _lit(d, sep_diff, TH_SEP)},
    }


def sahm_lit(d: int, value: Optional[float]) -> bool:
    """利下げ側だけ。平均の端数（0.2999999…）で境目を外さないよう丸めてから比べる"""
    return d == CUT and value is not None and round(value, 6) >= TH_SAHM


def stage(g: Dict[str, Dict[str, Any]]) -> str:
    """2本以上の点灯は、欠けた計器があっても near。点灯が足りないときに欠けがあれば判定しない（unknown）"""
    lit = sum(1 for x in g.values() if x["lit"])
    if lit >= 2:
        return "near"
    if any(x["lit"] is None for x in g.values()):
        return "unknown"
    return "sign" if lit == 1 else "hold"


def vector_words(dp: Optional[float], du: Optional[float]) -> Dict[str, str]:
    def arrow(x: Optional[float]) -> str:
        return "?" if x is None else "↑" if x > TH_FLAT else "↓" if x < -TH_FLAT else "→"
    a, b = arrow(dp), arrow(du)
    side = {
        ("↑", "↓"): "利上げ側", ("↑", "→"): "やや利上げ側", ("→", "↓"): "やや利上げ側",
        ("↓", "↑"): "利下げ側", ("↓", "→"): "やや利下げ側", ("→", "↑"): "やや利下げ側",
        ("↑", "↑"): "板ばさみ（物価は利上げ、雇用は利下げを求める）",
        ("↓", "↓"): "綱引き（物価は利下げ、雇用は利上げを求める）",
        ("→", "→"): "動きなし",
    }.get((a, b), "判定しない")
    return {"price": a, "jobs": b, "side": side, "text": f"物価{a}・失業率{b}＝{side}"}


# ── 検証（過去の転換） ───────────────────────────────────────
def backtest(d: Dict[str, MonthMap], turns: List[Dict[str, Any]], last: str) -> Dict[str, Any]:
    """市場とベクトルの2計器の成績。当局（SEP）は過去の回が手元に無いので入らない。

    数え方: TURNS_START から、その後12か月の結果が出そろった月まで。月 m の姿勢（m の月末）と逆向きの点灯について、
    翌月から12か月以内に逆向きの転換があれば当たり。"""
    end = add_months(last, -HORIZON)
    tally: Dict[str, List[int]] = {k: [0, 0] for k in ("base", "none", "one", "both", "vector", "market", "sahm")}
    for m in month_range(TURNS_START, end):
        way = -stance_at(turns, m)
        x = metrics(d, m)
        v, k = _lit(way, x["dR"], TH_VECTOR), _lit(way, x["spr"], TH_MARKET)
        if v is None or k is None:
            continue
        hit = any(t["dir"] == way and m < t["month"] <= add_months(m, HORIZON) for t in turns)
        flags = {"base": True, "none": not v and not k, "one": v != k, "both": v and k, "vector": v, "market": k,
                 "sahm": sahm_lit(way, x["sahm"])}
        for name, on in flags.items():
            tally[name][0] += int(on)
            tally[name][1] += int(on and hit)

    def led(way: Optional[int], lo: int, hi: int) -> Dict[str, int]:
        c = {"turns": 0, "vector": 0, "market": 0, "both": 0}
        for t in turns:
            if way is not None and t["dir"] != way:
                continue
            c["turns"] += 1
            on = {"vector": False, "market": False, "both": False}
            for j in range(lo, hi + 1):
                x = metrics(d, add_months(t["month"], -j))
                v, k = bool(_lit(t["dir"], x["dR"], TH_VECTOR)), bool(_lit(t["dir"], x["spr"], TH_MARKET))
                on["vector"] |= v
                on["market"] |= k
                on["both"] |= v and k
            for name, flag in on.items():
                c[name] += int(flag)
        return c

    return {
        "start": TURNS_START, "end": end,
        "signals": {k: {"months": n, "hits": h, "rate": round(100 * h / n) if n else None} for k, (n, h) in tally.items()},
        "lead_3_6": {"all": led(None, 3, 6), "hike": led(HIKE, 3, 6), "cut": led(CUT, 3, 6)},
        "lead_1_3": {"all": led(None, 1, 3), "hike": led(HIKE, 1, 3), "cut": led(CUT, 1, 3)},
    }


# ── 当局の見通し（SEP）と声明の台帳 ──────────────────────────────
def sep_block(s: Dict[str, List[Dict[str, Any]]], t: str, target_mid: Optional[float]) -> Dict[str, Any]:
    year = int(t[:4])
    cols = {"ff": "FEDTARMD", "unemployment": "UNRATEMD", "core_pce": "JCXFEMD", "pce": "PCECTPIMD"}
    by = {k: {int(r["as_of"][:4]): r["value"] for r in s[v]} for k, v in cols.items()}
    years = sorted(y for y in by["ff"] if y >= year)
    nxt = by["ff"].get(year + 1)
    ff_lr, ur_lr = s["FEDTARMDLR"], s["UNRATEMDLR"]
    return {
        "meeting": ff_lr[-1]["as_of"] if ff_lr else None,
        "rows": [{"year": y, **{k: by[k].get(y) for k in cols}} for y in years],
        "longer_run": {"ff": ff_lr[-1]["value"] if ff_lr else None, "unemployment": ur_lr[-1]["value"] if ur_lr else None},
        "next_year": year + 1, "next_year_ff": nxt, "diff": _diff(nxt, target_mid),
    }


OPS = {"<=": lambda a, b: a <= b, "<": lambda a, b: a < b, ">=": lambda a, b: a >= b, ">": lambda a, b: a > b}


def evaluate_ledger(ledger: Dict[str, Any], latest: Dict[str, Optional[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    """台帳の会合ごとの条件に、最新値・境目までの距離・満たしているかを付ける（新しい会合から）"""
    out = []
    for e in sorted(ledger.get("entries") or [], key=lambda x: x.get("meeting", ""), reverse=True):
        conds = []
        for c in e.get("conditions") or []:
            now = latest.get(c.get("indicator"))
            ok = now is not None and now.get("value") is not None and c.get("op") in OPS and c.get("threshold") is not None
            # 公表値は小数1桁なので、境目の比較も丸めてから（4.2000001 を 4.2 超えとしない）
            v = round(now["value"], 2) if ok else None
            conds.append({**c, "latest": v, "latest_month": now.get("month") if ok else None,
                          "distance": round(v - c["threshold"], 2) if ok else None,
                          "met": OPS[c["op"]](v, c["threshold"]) if ok else None})
        out.append({**e, "conditions": conds})
    return out


# ── 出力 ───────────────────────────────────────────────
SERIES = ("PCEPILFE", "CPIAUCSL", "CPILFESL", "UNRATE", "NROU", "GS2", "DGS2", "FEDFUNDS", "DFEDTAR", "DFEDTARU", "DFEDTARL",
          "FEDTARMD", "UNRATEMD", "PCECTPIMD", "JCXFEMD", "FEDTARMDLR", "UNRATEMDLR")


def _r(x: Any, n: int = 3) -> Any:
    if isinstance(x, float):
        return round(x, n)
    if isinstance(x, dict):
        return {k: _r(v, n) for k, v in x.items()}
    if isinstance(x, list):
        return [_r(v, n) for v in x]
    return x


def _latest(m: MonthMap, f=None) -> Optional[Dict[str, Any]]:
    for k in sorted(m, reverse=True):
        v = f(m, k) if f else m[k]
        if v is not None:
            return {"month": k, "value": v}
    return None


def build(s: Dict[str, List[Dict[str, Any]]], ledger: Dict[str, Any], meetings: List[str], now: datetime) -> Dict[str, Any]:
    d = {k: to_months(s[k]) for k in SERIES}
    target = {**d["DFEDTAR"], **d["DFEDTARU"]}      # 2008-12-16 からはレンジの上限
    today = now.astimezone(timezone.utc).date().isoformat()
    t = judgement_month(d, today[:7])
    if t is None or not s["DFEDTARU"] or not s["DFEDTARL"]:
        raise SystemExit("金利画面: 判断月の材料（PCEPILFE・UNRATE・GS2・FEDFUNDS・DFEDTARU/L）がそろわない")
    turns = detect_turns(target)
    stance = stance_at(turns, today[:7])
    way = -stance
    upper, lower = s["DFEDTARU"][-1], s["DFEDTARL"][-1]
    mid = (upper["value"] + lower["value"]) / 2
    m = metrics(d, t)
    sep = sep_block(s, t, mid)
    g = gauges(way, m, sep["diff"])
    dgs2 = s["DGS2"][-1] if s["DGS2"] else None

    latest = {
        "unemployment": _latest(d["UNRATE"]),
        "core_pce_yoy": _latest(d["PCEPILFE"], yoy),
        "cpi_yoy": _latest(d["CPIAUCSL"], yoy),
        "core_cpi_yoy": _latest(d["CPILFESL"], yoy),
    }
    turn_months = {x["month"]: x["dir"] for x in turns}
    path = []
    for q in month_range(PATH_START, t):
        if int(q[5:7]) % 3 and q != t and q not in turn_months:
            continue
        x = metrics(d, q)
        if x["gap"] is not None and x["p"] is not None:
            path.append({"month": q, "gap": x["gap"], "p": x["p"], "u": x["u"], "ustar": x["ustar"], "turn": turn_months.get(q)})
    months = month_range(HISTORY_START, today[:7])
    history = {
        "months": months,
        "core_pce": [yoy(d["PCEPILFE"], x) for x in months], "cpi": [yoy(d["CPIAUCSL"], x) for x in months],
        "core_cpi": [yoy(d["CPILFESL"], x) for x in months],
        "unemployment": [d["UNRATE"].get(x) for x in months], "natural": [natural_rate(d["NROU"], x) for x in months],
        "target": [target.get(x) for x in months], "gs2": [d["GS2"].get(x) for x in months],
    }
    changes = [{"month": x, **{k: metrics(d, x)[k] for k in ("dp", "du", "dR")}} for x in month_range(add_months(t, -23), t)]
    return _r({
        "generated_at": now.astimezone(JST).isoformat(timespec="seconds"),
        "judgement_month": t, "complete_for_current_month": t == today[:7],
        "stance": {"dir": stance, "since": turns[-1]["month"] if turns else None, "next_dir": way},
        "policy": {"upper": upper["value"], "lower": lower["value"], "mid": mid, "as_of": upper["as_of"]},
        "metrics": {**m, "words": vector_words(m["dp"], m["du"])},
        "market_daily": {"dgs2": dgs2["value"], "as_of": dgs2["as_of"], "vs_mid": dgs2["value"] - mid} if dgs2 else None,
        "gauges": g, "lit_count": sum(1 for x in g.values() if x["lit"]), "stage": stage(g),
        "sahm": {"value": m["sahm"], "threshold": TH_SAHM,
                 "lit": sahm_lit(way, m["sahm"]), "applies": way == CUT},
        "latest": latest, "sep": sep,
        "meetings_ahead": [x for x in meetings if x >= today][:8],
        "ledger": evaluate_ledger(ledger, latest),
        "turns": turns, "path": path, "history": history, "changes": changes,
        "backtest": backtest(d, turns, t),
    })


def main() -> None:
    s = {k: reader.get_series(k) for k in SERIES}
    try:
        with open(LEDGER_PATH, encoding="utf-8") as f:
            ledger = json.load(f)
    except FileNotFoundError:
        ledger = {}
    out = build(s, ledger, fomc_calendar.load_cache().get("meetings") or [], datetime.now(timezone.utc))
    atomic_write_json(OUT_PATH, out, indent=None)
    print(f"金利画面: 判断月 {out['judgement_month']}・姿勢 {'利上げ' if out['stance']['dir'] == HIKE else '利下げ'}"
          f"（{out['stance']['since']}〜）・点灯 {out['lit_count']}本・段階 {out['stage']}")


if __name__ == "__main__":
    main()
