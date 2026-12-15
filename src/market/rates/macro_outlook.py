"""金利画面の「物価と雇用の見通し」（docs/market-monitor/rates/ の⑥）のデータを作る（[[MACRO-OUTLOOK-1]]）。

FRED は呼ばない。common/macro_data/series/ に保存した系列を reader.py 経由で読み、OUT_PATH と HISTORY_PATH に書くだけ。
市場の予想（先物・2年債）は、Koichiさんの判断で使わない。過去の FRB の動き方と足もとの指標だけから出す。

判断月 t（今月）で使う値は、公表済みのものだけ:
  p   コアPCE前年比。最新の月 mp（ふつう t-2）
  u   失業率。最新の月 mu（ふつう t-1）。2025-10 は政府閉鎖で欠けている → 回帰では欠けた行を落とす
  gap 失業率 − 自然失業率（NROU、四半期の値をその四半期の各月に使う）
  ff  実効FF金利（DFF の月平均。いまの値は DFF の最新の日）

1. コアPCEの道筋（目標回帰）: h=1..36 ごとに、切片なしの最小二乗 (p(m+h)−p(m)) = b_h·(p(m)−2)。1986-04 から、答えが出ている月すべて。
   予測 p̂(mp+h) = p + b_h·(p−2)。幅は過去の検証の誤差（RMSE）: 1年 ±0.53・2年 ±0.82・3年 ±0.89
2. 失業率の道筋（自然率回帰）: 同じ形で (u(m+h)−u(m)) = c_h·gap(m)。シナリオごとに FRB/US の利上げの効き目を足す
   （+100bp で +0.2pt → 1回 0.25% で +0.05pt、利上げの k か月後に 0.05·min(k,12)/12）。
   幅は過去の検証の誤差（RMSE、コロナ期を除く）: 1年 ±1.0・2年 ±1.75・3年 ±2.2。景気後退は当てられない
3. 失業率が上がる危険: 1987-01 から（24か月先まで答えのある月）、12・24か月以内に失業率が 0.5pt 以上上がった月の割合。
   全部の月と、いまと同じ型（gap<0・6か月変化≦0・T10Y3M>0 のそれぞれの真偽がいまと同じ月）で数える。見張り3つ
4. 利上げはあと何回: 過去の利上げの止まり方「実質金利 = 実効FF − 公表済みのコアPCE ≧ しきい値、かつコアPCEの6か月変化 ≦ +0.1 の最初の会合で止める」。
   しきい値は中立の実質金利（SEP の長期の政策金利 − 2）に −0.3・+0.1・+0.6 を足した3つ（低・中心・高）。
   いまが利上げ局面（最後の目標の変更が利上げで、12か月以内）のときだけ。ペースは直近2回の利上げの間隔（1回だけなら3か月）、1回 0.25%
5. 利上げをしたときの物価: FRB/US（2018 Fed Notes）の弾性値。+100bp で コアPCE は1年後に −0.025pt、1年〜3年は −0.035pt
6. 利下げの条件に届く月: 翌月から36か月先までで、(その道筋の FF) − p̂(m−2) ≧ 2 かつ p̂(m−2) − p̂(m−8) < 0 の最初の月
7. 一体の見通し（timeline）: 36か月前から36か月先まで、シナリオごとに FF上限・コアPCE・失業率・実質金利（FF − p̂(m−2)）を1本の月の軸で。
   年末（12月）の表と、出来事の月（最後の利上げ・止まる会合・物価の上昇が止まる月・利下げ条件に届く月）
8. 毎日の判定（残りの回数・利下げ条件の月）を HISTORY_PATH に積み、画面で「判定の変化」を出す

使い方: python src/market/rates/macro_outlook.py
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
from common.macro_data import reader  # noqa: E402
from src.market.rates.rate_turn import add_months, month_range, natural_rate, to_months, yoy  # noqa: E402

DATA_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "rates", "data")
OUT_PATH = os.path.join(DATA_DIR, "macro_outlook.json")
HISTORY_PATH = os.path.join(DATA_DIR, "macro_outlook_history.json")
JST = timezone(timedelta(hours=9))

PCE_TARGET = 2.0
HORIZON = 36                    # 道筋の長さ（か月）
FIT_START = "1986-04"           # 回帰に使う最初の月
RISK_START = "1987-01"          # 失業率の危険を数える最初の月
RMSE = {12: 0.53, 24: 0.82, 36: 0.89}   # 目標回帰の誤差（過去の検証の値。画面の幅）
RMSE_U = {12: 1.0, 24: 1.75, 36: 2.2}   # 失業率の自然率回帰の誤差（コロナ期を除く過去の検証）
U_WATCH = 4.4                   # 失業率がこれを越えたら「後退型」の見張り（画面の横線）
FRBUS_U = 0.2                   # FRB/US: FF +100bp で失業率 +0.2pt（12か月かけて効く）
RISE = 0.5                      # 失業率がこれ以上上がったら「上がった」
STEP = 0.25                     # 1回の利上げの幅
DP6_STOP = 0.1                  # 止める条件: コアPCEの6か月変化がこれ以下
SCENARIOS = (("low", -0.3), ("mid", 0.1), ("high", 0.6))   # 止める実質金利 = 中立の実質金利 + これ
CUT_REAL = 2.0                  # 利下げの条件: 実質金利 ≧ 2
DEFAULT_PACE = 3                # 利上げが1回だけのときの間隔（か月）
STALE_HIKE_MONTHS = 12          # 最後の利上げからこれより長く空いたら、利上げ局面とみなさない
# FRB/US（Fed Notes 2018）: FF +100bp で コアPCE は1年後 −0.025pt、1〜3年後 −0.035pt、失業率 +0.2pt
FRBUS_PCE_1Y = -0.025
FRBUS_PCE_LATER = -0.035
FRBUS_SOURCE = "FRB/US（Fed Notes, 2018）: 政策金利 +1% で、コアPCEは1年後に −0.025pt、1〜3年後に −0.035pt、失業率は1年かけて +0.2pt"
WATCH = {"curve": 0.0, "u6": 0.2, "credit6": 0.3}
HISTORY_KEEP = 400              # 判定の履歴に残す日数

MonthMap = Dict[str, float]
SERIES = ("PCEPILFE", "UNRATE", "NROU", "DFF", "DFEDTAR", "DFEDTARU", "T10Y3M", "BAA10Y",
          "JCXFEMD", "UNRATEMD", "FEDTARMD", "FEDTARMDLR")


# ── 系列の形 ─────────────────────────────────────────────
def monthly_mean(records: List[Dict[str, Any]]) -> MonthMap:
    """日次の系列を 'YYYY-MM' → 月平均 に（値の無い日は除く）"""
    acc: Dict[str, List[float]] = {}
    for r in records:
        if r.get("value") is not None:
            acc.setdefault(r["as_of"][:7], []).append(r["value"])
    return {m: sum(v) / len(v) for m, v in acc.items()}


def yoy_map(idx: MonthMap) -> MonthMap:
    out = {}
    for m in idx:
        v = yoy(idx, m)
        if v is not None:
            out[m] = v
    return out


def gap_map(ur: MonthMap, nrou: MonthMap) -> MonthMap:
    out = {}
    for m, u in ur.items():
        n = natural_rate(nrou, m)
        if n is not None:
            out[m] = u - n
    return out


# ── 1・2. 目標への回帰 ───────────────────────────────────────
def fit_reversion(level: MonthMap, driver: MonthMap, h: int, start: str = FIT_START) -> Optional[float]:
    """切片なしの OLS: (level(m+h) − level(m)) = coef·driver(m)。どれかが欠けた行（None・NaN）は落とす"""
    sxy = sxx = 0.0
    for m in sorted(x for x in level if x >= start):
        a, b, x = level.get(m), level.get(add_months(m, h)), driver.get(m)
        if a is None or b is None or x is None or a != a or b != b or x != x:
            continue
        sxy += x * (b - a)
        sxx += x * x
    return sxy / sxx if sxx else None


def reversion_path(level: MonthMap, driver: MonthMap, last: str, horizon: int = HORIZON) -> Dict[str, Any]:
    """last の値から h か月先を予測。係数と予測の道筋"""
    coefs, path = {}, {}
    x0, y0 = driver[last], level[last]
    for h in range(1, horizon + 1):
        c = fit_reversion(level, driver, h)
        coefs[h] = c
        if c is not None:
            path[add_months(last, h)] = y0 + c * x0
    return {"coefs": coefs, "path": path}


def joined(actual: MonthMap, forecast: MonthMap, last: str) -> MonthMap:
    """last までは実績、その後は予測"""
    return {**{m: v for m, v in actual.items() if m <= last}, **{m: v for m, v in forecast.items() if m > last}}


# ── 3. 失業率が上がる危険 ─────────────────────────────────────
def state_of(u: MonthMap, gap: MonthMap, curve: MonthMap, m: str) -> Optional[Tuple[bool, bool, bool]]:
    g, c, a, b = gap.get(m), curve.get(m), u.get(m), u.get(add_months(m, -6))
    if g is None or c is None or a is None or b is None:
        return None
    return (g < 0, a - b <= 0, c > 0)


def risk_table(u: MonthMap, gap: MonthMap, curve: MonthMap, now: str, start: str = RISK_START) -> Dict[str, Any]:
    last = max(u)
    cur = state_of(u, gap, curve, now)
    tally = {"all": {12: [0, 0], 24: [0, 0]}, "type": {12: [0, 0], 24: [0, 0]}}
    for m in month_range(start, add_months(last, -24)):
        if m not in u:
            continue
        st = state_of(u, gap, curve, m)
        for h in (12, 24):
            ahead = [u[x] for x in (add_months(m, k) for k in range(1, h + 1)) if x in u]
            if not ahead:
                continue
            hit = max(ahead) - u[m] >= RISE - 1e-9
            for key, on in (("all", True), ("type", st is not None and st == cur)):
                if on:
                    tally[key][h][0] += 1
                    tally[key][h][1] += int(hit)

    def pack(t):
        return {f"m{h}": {"months": n, "hits": k, "rate": round(100 * k / n) if n else None} for h, (n, k) in t.items()}

    return {"state": {"gap_negative": cur[0], "u_not_rising": cur[1], "curve_positive": cur[2]} if cur else None,
            "all": pack(tally["all"]), "type": pack(tally["type"]), "start": start, "end": add_months(last, -24)}


def watch_lights(u: MonthMap, curve: MonthMap, credit: MonthMap, m: str) -> Dict[str, Dict[str, Any]]:
    def diff6(x: MonthMap) -> Optional[float]:
        a, b = x.get(m), x.get(add_months(m, -6))
        return a - b if a is not None and b is not None else None

    c, du, dc = curve.get(m), diff6(u), diff6(credit)
    return {
        "curve": {"value": c, "threshold": WATCH["curve"], "lit": None if c is None else c < WATCH["curve"]},
        "u6": {"value": du, "threshold": WATCH["u6"], "lit": None if du is None else round(du, 6) >= WATCH["u6"]},
        "credit6": {"value": dc, "threshold": WATCH["credit6"], "lit": None if dc is None else dc > WATCH["credit6"]},
    }


# ── 4. 利上げの局面と、あと何回 ──────────────────────────────────
def target_changes(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """政策金利の目標（日次）が変わった日の一覧"""
    out, prev = [], None
    for r in sorted((r for r in records if r.get("value") is not None), key=lambda r: r["as_of"]):
        if prev is not None and r["value"] != prev:
            out.append({"date": r["as_of"], "from": prev, "to": r["value"], "dir": 1 if r["value"] > prev else -1})
        prev = r["value"]
    return out


def hiking_cycle(changes: List[Dict[str, Any]], today: str) -> Optional[Dict[str, Any]]:
    """最後の変更が利上げで、STALE_HIKE_MONTHS 以内なら、その局面の利上げ（最後の利下げの後）と間隔"""
    if not changes or changes[-1]["dir"] < 0:
        return None
    last = changes[-1]
    if add_months(last["date"][:7], STALE_HIKE_MONTHS) < today[:7]:
        return None
    hikes = []
    for c in reversed(changes):
        if c["dir"] < 0:
            break
        hikes.append(c)
    hikes.reverse()
    if len(hikes) >= 2:
        days = (date.fromisoformat(hikes[-1]["date"]) - date.fromisoformat(hikes[-2]["date"])).days
        pace = min(6, max(1, round(days / 30.44)))
    else:
        pace = DEFAULT_PACE
    return {"hikes": [{"date": h["date"], "to": h["to"]} for h in hikes], "pace": pace,
            "last_month": last["date"][:7], "upper": last["to"]}


def hike_effect(k: int) -> float:
    """利上げ1回（0.25%）から k か月後のコアPCEへの効果（pt）"""
    if k < 0:
        return 0.0
    per100 = FRBUS_PCE_1Y * k / 12 if k < 12 else FRBUS_PCE_LATER
    return STEP * per100


def u_hike_effect(k: int) -> float:
    """利上げ1回（0.25%）から k か月後の失業率への効果（pt、0 以上）。12か月かけて +0.05pt"""
    if k < 0:
        return 0.0
    return STEP * FRBUS_U * min(k, 12) / 12


def adjusted(p: MonthMap, hikes: List[str], effect=None, after: Optional[str] = None) -> MonthMap:
    """道筋に、利上げの効き目を足す（after より後の月だけ。実績は動かさない）"""
    effect = effect or hike_effect
    out = dict(p)
    for h in hikes:
        for m in out:
            if m >= h and (after is None or m > after):
                out[m] += effect(_months_between(h, m))
    return out


def band_width(rmse: Dict[int, float], h: int) -> Optional[float]:
    """h か月先の誤差の幅（12・24・36 の間は直線でつなぎ、36 より先は 36 の値）"""
    if h <= 0:
        return None
    if h <= 12:
        return rmse[12] * h / 12
    if h <= 24:
        return rmse[12] + (rmse[24] - rmse[12]) * (h - 12) / 12
    if h <= 36:
        return rmse[24] + (rmse[36] - rmse[24]) * (h - 24) / 12
    return rmse[36]


def pce_turn(p: MonthMap, after: str, months: List[str]) -> Optional[str]:
    """after より後で、コアPCEの6か月変化が初めてマイナスになる月（物価の上昇が止まる）"""
    for m in months:
        a, b = p.get(m), p.get(add_months(m, -6))
        if m > after and a is not None and b is not None and a - b < 0:
            return m
    return None


def _months_between(a: str, b: str) -> int:
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def simulate(p: MonthMap, ff_now: float, upper_now: float, last_hike: str, pace: int, thr: float,
             horizon_end: str) -> Dict[str, Any]:
    """会合ごとに、公表済みのコアPCE（m−2）で止める条件を見て、満たさなければ 0.25% 上げる"""
    hikes: List[str] = []
    m = add_months(last_hike, pace)
    stop = None
    while m <= horizon_end:
        q = add_months(m, -2)
        a, b = p.get(q), p.get(add_months(q, -6))
        if a is None or b is None:
            break
        rr = ff_now + STEP * len(hikes) - a
        if rr >= thr - 1e-9 and a - b <= DP6_STOP + 1e-9:
            stop = {"month": m, "real_rate": rr, "dp6": a - b}
            break
        hikes.append(m)
        m = add_months(m, pace)
    return {"hikes": hikes, "count": len(hikes), "last": hikes[-1] if hikes else None,
            "peak_upper": upper_now + STEP * len(hikes), "stop": stop}


def ff_path(ff_now: float, hikes: List[str], months: List[str]) -> Dict[str, float]:
    return {m: ff_now + STEP * sum(1 for h in hikes if h <= m) for m in months}


def cut_month(ff: Dict[str, float], p: MonthMap, months: List[str]) -> Optional[Dict[str, Any]]:
    """(FF) − p(m−2) ≧ 2 かつ p(m−2) − p(m−8) < 0 の最初の月"""
    for m in months:
        a, b = p.get(add_months(m, -2)), p.get(add_months(m, -8))
        if a is None or b is None or m not in ff:
            continue
        if ff[m] - a >= CUT_REAL - 1e-9 and a - b < 0:
            return {"month": m, "ff": ff[m], "p": a, "real_rate": ff[m] - a}
    return None


# ── 7. 判定の履歴 ──────────────────────────────────────────────
def update_history(hist: Dict[str, Any], entry: Dict[str, Any]) -> Dict[str, Any]:
    rows = [r for r in hist.get("entries") or [] if r.get("date") != entry["date"]]
    rows.append(entry)
    rows.sort(key=lambda r: r["date"])
    return {"entries": rows[-HISTORY_KEEP:]}


def history_changes(entries: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """前の日と判定が変わった日（新しい順）"""
    out = []
    for a, b in zip(entries, entries[1:]):
        for key in ("hikes", "cut_month"):
            for sc in ("low", "mid", "high"):
                x, y = (a.get(key) or {}).get(sc), (b.get(key) or {}).get(sc)
                if x != y:
                    out.append({"date": b["date"], "kind": key, "scenario": sc, "from": x, "to": y})
        if a.get("hiking") != b.get("hiking"):
            out.append({"date": b["date"], "kind": "hiking", "scenario": None, "from": a.get("hiking"), "to": b.get("hiking")})
    return sorted(out, key=lambda r: r["date"], reverse=True)


# ── 出力 ───────────────────────────────────────────────
def _r(x: Any, n: int = 3) -> Any:
    if isinstance(x, float):
        return round(x, n)
    if isinstance(x, dict):
        return {k: _r(v, n) for k, v in x.items()}
    if isinstance(x, list):
        return [_r(v, n) for v in x]
    return x


def _sep(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """SEP の年末の中央値。FRED の観測日の年がその年（年末 = その年の12月）"""
    return [{"year": int(r["as_of"][:4]), "month": f"{r['as_of'][:4]}-12", "value": r["value"]} for r in records if r.get("value") is not None]


def _timeline_scenario(key: str, thr: Optional[float], sim: Dict[str, Any], p_hat: MonthMap, u_hat: MonthMap,
                       ctx: Dict[str, Any]) -> Dict[str, Any]:
    """1つのシナリオの、FF上限・コアPCE・失業率・実質金利の月ごとの道筋と、出来事の月・年末の表"""
    t, mu, tl, fut = ctx["t"], ctx["mu"], ctx["tl"], ctx["months"]
    p_adj = adjusted(p_hat, sim["hikes"])
    u_adj = adjusted(u_hat, sim["hikes"], u_hike_effect, after=mu)
    ff_f = ff_path(ctx["ff_now"], sim["hikes"], fut)
    up_f = ff_path(ctx["upper_now"], sim["hikes"], fut)
    ff_eff = {**{m: v for m, v in ctx["ffm"].items() if m < t}, t: ctx["ff_now"], **ff_f}
    upper = {**{m: v for m, v in ctx["upper_hist"].items() if m <= t}, **up_f}
    rr = {}
    for m in tl:
        q = p_adj.get(add_months(m, -2))
        if m in ff_eff and q is not None:
            rr[m] = ff_eff[m] - q
    cut = cut_month(ff_f, p_adj, fut)
    events = {"last_hike": sim["last"], "stop": (sim["stop"] or {}).get("month"),
              "pce_turn": pce_turn(p_adj, ctx["mp"], fut), "cut": (cut or {}).get("month")}
    table = [{"year": int(m[:4]), "month": m, "ff_upper": upper.get(m), "real_rate": rr.get(m),
              "core_pce": p_adj.get(m), "unemp": u_adj.get(m)} for m in ctx["year_ends"]]
    return {"key": key, "threshold": thr, **sim, "cut": cut, "events": events, "table": table,
            "series": {"ff_upper": [upper.get(m) for m in tl], "core_pce": [p_adj.get(m) for m in tl],
                       "unemp": [u_adj.get(m) for m in tl], "real_rate": [rr.get(m) for m in tl]}}


def build(s: Dict[str, List[Dict[str, Any]]], now: datetime) -> Dict[str, Any]:
    today = now.astimezone(JST).date().isoformat()
    t = today[:7]
    pce = yoy_map(to_months(s["PCEPILFE"]))
    u = to_months(s["UNRATE"])
    nrou = to_months(s["NROU"])
    gap = gap_map(u, nrou)
    ffm = monthly_mean(s["DFF"])
    curve = monthly_mean(s["T10Y3M"])
    credit = monthly_mean(s["BAA10Y"])
    if not pce or not u or not s["DFF"] or not s["FEDTARMDLR"]:
        raise SystemExit("見通し: 材料（PCEPILFE・UNRATE・DFF・FEDTARMDLR）がそろわない")
    mp, mu = max(pce), max(u)
    p0 = pce[mp]
    end = add_months(t, HORIZON)

    # 1・2. 道筋（判断月の36か月先まで届くように、最新の月から数える）
    pp = reversion_path(pce, {m: v - PCE_TARGET for m, v in pce.items()}, mp, max(HORIZON, _months_between(mp, end)))
    p_hat = joined(pce, pp["path"], mp)
    up = reversion_path(u, gap, mu, max(HORIZON, _months_between(mu, end))) if mu in gap else {"coefs": {}, "path": {}}
    u_hat = joined(u, up["path"], mu)

    # 3. 失業率の危険
    risk = risk_table(u, gap, curve, mu)
    lights = watch_lights(u, curve, credit, mu)

    # 4〜7. 利上げ・物価・失業率・利下げ条件を、シナリオごとに1本の月の軸で
    ff_now = s["DFF"][-1]["value"]
    target = s["DFEDTAR"] + s["DFEDTARU"]
    changes = target_changes(target)
    cycle = hiking_cycle(changes, today)
    neutral = s["FEDTARMDLR"][-1]["value"] - PCE_TARGET
    months = month_range(add_months(t, 1), end)
    tl = month_range(add_months(t, -HORIZON), end)
    upper_now = s["DFEDTARU"][-1]["value"]
    upper_hist = {**{m: v + 0.25 for m, v in to_months(s["DFEDTAR"]).items()}, **to_months(s["DFEDTARU"])}
    year_ends = [f"{int(t[:4]) + k}-12" for k in (1, 2, 3)]
    ctx = {"t": t, "mp": mp, "mu": mu, "tl": tl, "months": months, "ff_now": ff_now, "upper_now": upper_now,
           "ffm": ffm, "upper_hist": upper_hist, "year_ends": year_ends}
    scen = []
    if cycle:
        for key, add in SCENARIOS:
            thr = neutral + add
            sim = simulate(p_hat, ff_now, upper_now, cycle["last_month"], cycle["pace"], thr, end)
            scen.append(_timeline_scenario(key, thr, sim, p_hat, u_hat, ctx))
    else:
        sim = {"hikes": [], "count": 0, "last": None, "peak_upper": upper_now, "stop": None}
        scen.append(_timeline_scenario("hold", None, sim, p_hat, u_hat, ctx))

    def sep(code: str) -> List[Dict[str, Any]]:
        return [x for x in _sep(s[code]) if tl[0] <= x["month"] <= tl[-1]]

    timeline = {
        "months": tl, "today": t, "actual_end": {"core_pce": mp, "unemp": mu, "ff": t},
        "natural": [natural_rate(nrou, m) for m in tl],
        "bands": {"core_pce": [band_width(RMSE, _months_between(mp, m)) for m in tl],
                  "unemp": [band_width(RMSE_U, _months_between(mu, m)) for m in tl]},
        "rmse": {"core_pce": RMSE, "unemp": RMSE_U},
        "sep": {"core_pce": sep("JCXFEMD"), "unemp": sep("UNRATEMD"), "ff": sep("FEDTARMD")},
        "lines": {"pce_target": PCE_TARGET, "cut_real": CUT_REAL, "u_watch": U_WATCH},
        "year_ends": year_ends,
    }
    return _r({
        "generated_at": now.astimezone(JST).isoformat(timespec="seconds"), "today": today, "month": t,
        "inputs": {"core_pce": {"month": mp, "value": p0}, "unemployment": {"month": mu, "value": u[mu]},
                   "natural": natural_rate(nrou, mu), "gap": gap.get(mu), "ff_effective": {"date": s["DFF"][-1]["as_of"], "value": ff_now},
                   "target_upper": {"date": s["DFEDTARU"][-1]["as_of"], "value": upper_now},
                   "sep_longer_run_ff": {"date": s["FEDTARMDLR"][-1]["as_of"], "value": s["FEDTARMDLR"][-1]["value"]},
                   "neutral_real": neutral},
        "cycle": cycle, "hiking": cycle is not None, "scenarios": scen, "months": months,
        "timeline": timeline,
        "unemployment": {"risk": risk, "lights": lights},
        "notes": {"frbus": FRBUS_SOURCE, "cut_lag": "条件がそろってから実際の利下げまで、過去は0〜14か月",
                  "insurance": "2019年のような「予防的な利下げ」（物価が落ち着く前の利下げ）は、この条件ではとらえない",
                  "u_band": "誤差の目安（過去の平均的な外れ幅、景気後退は当てられない）"},
        "params": {"dp6_stop": DP6_STOP, "cut_real": CUT_REAL, "step": STEP, "rise": RISE, "u_watch": U_WATCH},
    })


def history_entry(out: Dict[str, Any]) -> Dict[str, Any]:
    sc = [x for x in out["scenarios"] if x["key"] != "hold"]
    return {"date": out["today"], "hiking": out["hiking"],
            "hikes": {x["key"]: x["count"] for x in sc},
            "cut_month": {x["key"]: (x["cut"] or {}).get("month") for x in out["scenarios"]}}


def main() -> None:
    s = {k: reader.get_series(k) for k in SERIES}
    out = build(s, datetime.now(timezone.utc))
    try:
        with open(HISTORY_PATH, encoding="utf-8") as f:
            hist = json.load(f)
    except FileNotFoundError:
        hist = {}
    hist = update_history(hist, history_entry(out))
    out["changes"] = history_changes(hist["entries"])
    out["history_days"] = len(hist["entries"])
    atomic_write_json(HISTORY_PATH, hist, indent=None)
    atomic_write_json(OUT_PATH, out, indent=None)
    mid = next((x for x in out["scenarios"] if x["key"] in ("mid", "hold")), None)
    print(f"見通し: {out['month']}・利上げ局面 {out['hiking']}・中心 あと{mid['count']}回"
          f"・利下げ条件 {(mid['cut'] or {}).get('month') or 'なし'}")


if __name__ == "__main__":
    main()
