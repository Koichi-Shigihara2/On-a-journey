"""金利画面の区画「金利とクレジット」のデータを作る: 社債の上乗せ金利（スプレッド）の水準と広がる速さで、株の下げの危険度を4段にする。

FRED は呼ばない。common/macro_data/series/ に保存した系列を reader.py 経由で、HYG の日足を common/market_data/reader.py
経由で読み、OUT_PATH に1ファイル書くだけ。設計と検証は docs/architecture/CREDIT_MONITOR_STEP0.md（1997〜2026年、週次）。

この区画は「先回り」ではなく「危険度の確認」の計器: 広がりの合図の後、13週以内に S&P500 が10%以上下げた割合は
平常の約2.5倍だったが、株が高値圏のうちにクレジットだけが広がり始めた合図は当たらなかった（検証）。

週次（各週の最後の観測）で、HY スプレッド（BAMLH0A0HYM2）について:
  危機   水準 > 8
  警戒   13週の変化 ≥ +1.0、または 水準 > 6
  注意   4週の変化 ≥ +0.5、または 52週の最低から +0.5 以上
  平常   上のどれにも当たらない
段を下げるのは、条件が外れて4週続いてから（直近4週の最も高い段を出す）。
設計書の案にあった「52週の最低の1.25倍以上」は警戒から外した: 低い水準では小さな動きで当たり、警戒にいる週が4割に
増えて、その後の下げの割合が平常との差を失った（警戒 13.5%・平常 6.7%。外すと 15.9%）。52週の最低からの上昇は注意の
「+0.5 以上」で見る。
落ち着き始め（参考）: 26週の最高が 5.5 超で、そこから 25% 以上縮んだ。
低い格付けから（添え書き）: CCC の13週の広がりが BB の3倍以上（段は変えない。格付け別は直近3年しか無く未検証）。

使い方: python src/market/rates/credit_monitor.py
"""
from __future__ import annotations

import os
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.json_io import atomic_write_json  # noqa: E402
from common.macro_data import reader  # noqa: E402
from common.market_data import reader as market_reader  # noqa: E402

OUT_PATH = os.path.join(_REPO_ROOT, "docs", "market-monitor", "rates", "data", "credit.json")
JST = timezone(timedelta(hours=9))

HY = "BAMLH0A0HYM2"
RATINGS = [  # 表の並び（上ほど格付けが高い）
    ("BAMLC0A0CM", "投資適格の全体"),
    ("BAMLC0A4CBBB", "BBB（投資適格の下の端）"),
    ("BAMLH0A1HYBB", "BB"),
    ("BAMLH0A2HYB", "B"),
    ("BAMLH0A3HYC", "CCC以下"),
]
LONG = [("BAA10Y", "Baa − 10年債"), ("AAA10Y", "Aaa − 10年債")]
SERIES = [HY] + [k for k, _ in RATINGS] + [k for k, _ in LONG]
ETF = "HYG"

TH_CRISIS = 8.0
TH_LEVEL_ALERT = 6.0
TH_D13_ALERT = 1.0
TH_D4_CAUTION = 0.5
TH_FROM_LOW_CAUTION = 0.5
HOLD_WEEKS = 4
EASE_PEAK = 5.5
EASE_SHRINK = 0.25
LOW_QUALITY_MULT = 3.0
HISTORY_START = "1997-01-01"

STAGES = ["normal", "caution", "alert", "crisis"]
STAGE_INFO = {
    "normal": {"name": "平常", "cls": "good"},
    "caution": {"name": "注意", "cls": "mid"},
    "alert": {"name": "警戒", "cls": "bad-line"},
    "crisis": {"name": "危機", "cls": "bad"},
}

# 検証の結果（1998〜2026年、合図は26週あけて1回と数える。13週以内に S&P500 が -10% 以上下げた割合）。
# 過去の事実なので固定。数字の出どころは /mnt/project-files/credit-backtest/ の bt1〜bt3（設計書 CREDIT_MONITOR_STEP0.md）
BACKTEST = {
    "period": "1998〜2026年（週次）",
    "base": 13,
    "rows": [
        # share=その段にいた週の割合、hit=その後13週以内に S&P500 が -10% 以上下げた割合（%）
        {"stage": "crisis", "share": 13, "hit": 34},
        {"stage": "alert", "share": 23, "hit": 16},
        {"stage": "caution", "share": 30, "hit": 10},
        {"stage": "normal", "share": 34, "hit": 7},
    ],
    "first_fire": {"rule": "13週で +1.0 以上（初めて点いた時点、26週あけて数える）", "hit": 33, "count": 15},
    "early": {"rule": "株は高値圏のまま、HY が52週の最低から +0.4", "hit": 0, "count": 14},
    "ease": {"rule": "26週の最高が5.5%超で、そこから25%以上縮んだ", "up26": 7, "count": 9, "miss": "2002-03・2022-08"},
}


def _r(x: Any, n: int = 3) -> Any:
    if isinstance(x, float):
        return round(x, n)
    if isinstance(x, dict):
        return {k: _r(v, n) for k, v in x.items()}
    if isinstance(x, list):
        return [_r(v, n) for v in x]
    return x


def _week_end(d: str) -> str:
    """その日を含む週の金曜日（YYYY-MM-DD）。"""
    x = date.fromisoformat(d[:10])
    return (x + timedelta(days=(4 - x.weekday()) % 7)).isoformat()


def weekly(records: List[Dict[str, Any]], start: str = HISTORY_START) -> List[Tuple[str, float]]:
    """観測を週ごとの最後の値にまとめる（週＝金曜日まで）。値の無い観測は除く。"""
    out: Dict[str, float] = {}
    for r in records:
        v, d = r.get("value"), r.get("as_of")
        if v is None or not d or d < start:
            continue
        out[_week_end(d)] = float(v)
    return sorted(out.items())


def _back(values: List[float], i: int, k: int) -> Optional[float]:
    return values[i - k] if i - k >= 0 else None


def raw_stage(values: List[float], i: int) -> Tuple[str, List[Dict[str, Any]]]:
    """i 週目の段（下げる時の4週の待ちを入れる前）と、当たった条件。"""
    v = values[i]
    lo52 = min(values[max(0, i - 51): i + 1])
    v4, v13 = _back(values, i, 4), _back(values, i, 13)
    d4 = v - v4 if v4 is not None else None
    d13 = v - v13 if v13 is not None else None
    hits: List[Dict[str, Any]] = []
    if v > TH_CRISIS:
        hits.append({"stage": "crisis", "rule": f"水準が {TH_CRISIS:g}% 超", "value": v})
    if d13 is not None and d13 >= TH_D13_ALERT:
        hits.append({"stage": "alert", "rule": f"13週で +{TH_D13_ALERT:g} 以上", "value": d13})
    if v > TH_LEVEL_ALERT:
        hits.append({"stage": "alert", "rule": f"水準が {TH_LEVEL_ALERT:g}% 超", "value": v})
    if d4 is not None and d4 >= TH_D4_CAUTION:
        hits.append({"stage": "caution", "rule": f"4週で +{TH_D4_CAUTION:g} 以上", "value": d4})
    if v - lo52 >= TH_FROM_LOW_CAUTION:
        hits.append({"stage": "caution", "rule": f"52週の最低から +{TH_FROM_LOW_CAUTION:g} 以上", "value": v - lo52})
    top = max((STAGES.index(h["stage"]) for h in hits), default=0)
    return STAGES[top], hits


def stage_series(values: List[float]) -> Tuple[List[str], List[str]]:
    """週ごとの段（raw）と、4週の待ちを入れた表示の段。"""
    raw = [raw_stage(values, i)[0] for i in range(len(values))]
    shown = [STAGES[max(STAGES.index(s) for s in raw[max(0, i - HOLD_WEEKS + 1): i + 1])] for i in range(len(raw))]
    return raw, shown


def percentile_rank(values: List[float], v: float) -> Optional[float]:
    """v が values の中で下から何%目か（0〜100）。"""
    if not values:
        return None
    return 100.0 * sum(1 for x in values if x <= v) / len(values)


def _change(w: List[Tuple[str, float]], k: int) -> Optional[float]:
    return w[-1][1] - w[-1 - k][1] if len(w) > k else None


def ratings_block(s: Dict[str, List[Dict[str, Any]]]) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    rows = []
    wk: Dict[str, List[Tuple[str, float]]] = {}
    for sid, name in RATINGS:
        w = weekly(s.get(sid) or [], start="1900-01-01")
        wk[sid] = w
        if not w:
            rows.append({"id": sid, "name": name, "value": None})
            continue
        vals = [x[1] for x in w]
        rows.append({"id": sid, "name": name, "value": vals[-1], "as_of": (s[sid][-1] or {}).get("as_of"),
                     "d13": _change(w, 13), "since": w[0][0], "weeks": len(w),
                     "pct": percentile_rank(vals, vals[-1]), "min": min(vals), "max": max(vals)})
    gap: Dict[str, Any] = {"value": None}
    ccc, bb = dict(wk.get("BAMLH0A3HYC") or []), dict(wk.get("BAMLH0A1HYBB") or [])
    common = sorted(set(ccc) & set(bb))
    if common:
        g = [(d, ccc[d] - bb[d]) for d in common]
        gv = [x[1] for x in g]
        d_ccc, d_bb = _change(wk["BAMLH0A3HYC"], 13), _change(wk["BAMLH0A1HYBB"], 13)
        gap = {"value": gv[-1], "d13": _change(g, 13), "min": min(gv), "min_at": g[gv.index(min(gv))][0],
               "max": max(gv), "max_at": g[gv.index(max(gv))][0], "since": common[0],
               "d13_ccc": d_ccc, "d13_bb": d_bb,
               "low_quality_led": bool(d_ccc is not None and d_bb is not None and d_ccc > 0
                                       and d_ccc >= LOW_QUALITY_MULT * max(d_bb, 0.0)),
               "history": {"weeks": common, **{sid: [dict(wk[sid]).get(d) for d in common] for sid, _ in RATINGS}}}
    return rows, gap


def etf_block() -> Optional[Dict[str, Any]]:
    """HYG の前日比と4週の変化。HY スプレッドの変化との相関は週次で約 -0.8〜-0.9（2007〜）。FRED より1日早く動きが見える。"""
    rows = market_reader.get_price_series(ETF, days=30)
    rows = [r for r in rows if r.get("close") is not None]
    if len(rows) < 2:
        return None
    last, prev = rows[-1], rows[-2]
    four = rows[-21] if len(rows) >= 21 else rows[0]
    return {"symbol": ETF, "date": last.get("date"), "close": last["close"],
            "chg1d": (last["close"] / prev["close"] - 1) * 100,
            "chg4w": (last["close"] / four["close"] - 1) * 100}


def build(s: Dict[str, List[Dict[str, Any]]], etf: Optional[Dict[str, Any]], now: datetime) -> Dict[str, Any]:
    w = weekly(s.get(HY) or [])
    if len(w) < 60:
        raise SystemExit("金利とクレジット: HY スプレッド（BAMLH0A0HYM2）の週次が60週に足りない")
    weeks, values = [x[0] for x in w], [x[1] for x in w]
    raw, shown = stage_series(values)
    i = len(values) - 1
    cur_raw, hits = raw_stage(values, i)
    cur = shown[i]
    since = i
    while since > 0 and shown[since - 1] == cur:
        since -= 1
    lo52 = min(values[max(0, i - 51): i + 1])
    lo52_at = weeks[max(0, i - 51) + values[max(0, i - 51): i + 1].index(lo52)]
    max26 = max(values[max(0, i - 25): i + 1])
    easing = max26 > EASE_PEAK and values[i] <= max26 * (1 - EASE_SHRINK)
    holding = cur != cur_raw      # 条件は外れたが、4週の待ちで段を残している
    ratings, gap = ratings_block(s)
    long_rows = []
    for sid, name in LONG:
        lw = weekly(s.get(sid) or [], start="1900-01-01")
        if lw:
            long_rows.append({"id": sid, "name": name, "value": lw[-1][1], "d13": _change(lw, 13),
                              "as_of": s[sid][-1].get("as_of"), "pct": percentile_rank([x[1] for x in lw], lw[-1][1]),
                              "since": lw[0][0]})
    return _r({
        "generated_at": now.astimezone(JST).isoformat(timespec="seconds"),
        "as_of": s[HY][-1].get("as_of"),
        "stage": {"key": cur, **STAGE_INFO[cur], "since": weeks[since], "raw": cur_raw, "holding": holding},
        "hits": hits, "easing": easing, "low_quality_led": gap.get("low_quality_led", False),
        "hy": {"value": values[i], "d4": _change(w, 4), "d13": _change(w, 13), "lo52": lo52, "lo52_at": lo52_at,
               "pct": percentile_rank(values, values[i]), "since": weeks[0]},
        "ratings": ratings, "gap": gap, "long": long_rows, "etf": etf,
        "rules": {"crisis": TH_CRISIS, "level_alert": TH_LEVEL_ALERT, "d13_alert": TH_D13_ALERT,
                  "d4_caution": TH_D4_CAUTION, "from_low_caution": TH_FROM_LOW_CAUTION,
                  "hold_weeks": HOLD_WEEKS},
        "history": {"weeks": weeks, "hy": values, "stage": shown},
        "backtest": BACKTEST,
    })


def main() -> None:
    s = {k: reader.get_series(k) for k in SERIES}
    try:
        etf = etf_block()
    except Exception as e:  # 日足が読めなくても区画は出す（ETF の行だけ空）
        print(f"金利とクレジット: {ETF} の日足を読めない（{type(e).__name__}: {e}）。ETF の行は空にする")
        etf = None
    out = build(s, etf, datetime.now(timezone.utc))
    atomic_write_json(OUT_PATH, out, indent=None)
    print(f"金利とクレジット: {out['as_of']}・HY {out['hy']['value']:.2f}%・13週 {out['hy']['d13']:+.2f}・段 {out['stage']['name']}"
          f"（{out['stage']['since']}〜）・格付け別 {sum(1 for r in out['ratings'] if r.get('value') is not None)}/{len(RATINGS)} 系列")


if __name__ == "__main__":
    main()
