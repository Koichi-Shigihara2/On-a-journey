"""相場の局面の画面（docs/market-monitor/regime/）のデータを作る: 今の型（金融相場・業績相場・逆金融相場・逆業績相場）と、
急な下げの起きやすさ（12本の計器の点灯の割合）。

FRED・Yahoo は呼ばない。common/macro_data/series/ と common/market_data/daily/ に保存した系列を reader 経由で読み、
OUT_PATH に1ファイル書くだけ。月次で計算する（その月の最後の観測。今月は途中の値で「月の途中」と出す）。

設計と検証（2026-12-25、1988〜2026年の月次。スクリプトと結果は /mnt/project-files/regime-backtest/）:
- 型の判定: S&P500 が10か月平均より上か × 鉱工業生産の前年比（1か月遅れ）が1%未満か × 2年債の6か月変化。
  上げ×弱い＝金融相場、上げ×強い＝業績相場、下げ×（2年債が+0.3より上がった か 業績が強いまま）＝逆金融相場、
  下げ×業績が崩れる＝逆業績相場。2か月続いたら切り替える。判定は高値から中央値3〜4か月遅れる（予告には使わない）。
- 細分: 均等加重（RSP）÷時価総額加重（SPY）の6か月。上なら広がり型、下なら集中型。集中型は6か月内の−10%の下げが1.5〜3倍。
- 印: 過熱（12か月+25% か 10か月平均より12%上）は何も分けなかったので色を付けない。危機（VIX>30 か Baa−10年債が
  3か月で+0.5）は型で意味が逆（業績相場なら急な下げが増え、逆業績相場なら底の近く）。
- 検証の数字は日足の月末値で計算し直したもの（2026-12-25。最初の研究は週足で、月の区切りが数日ずれていた）。
- 急な下げの起きやすさ: 53本を試し、前半（1988〜2007）で選んだ12本の点灯の割合。3.5割以上で、後半（2008〜2026）の
  6か月内に−10%の下げが来た割合は26%（平時16%）。6か月先の中央値は下がらないので、売りの合図ではない。

使い方: python src/market/regime/regime.py
"""
from __future__ import annotations

import json
import os
import statistics
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.json_io import atomic_write_json  # noqa: E402
from common.macro_data import reader  # noqa: E402
from common.market_data import reader as market_reader  # noqa: E402

DATA_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "regime", "data")
OUT_PATH = os.path.join(DATA_DIR, "regime.json")
STATIC_PATH = os.path.join(DATA_DIR, "regime_backtest_history.json")
JST = timezone(timedelta(hours=9))

Month = Tuple[int, int]
MSeries = Dict[Month, float]

FRED_SERIES = ["INDPRO", "DGS2", "DGS1", "DTB3", "BAA10Y", "STLFSI4", "DRTSCILM", "CCSA", "TEMPHELPS",
               "AWHMAN", "PAYEMS", "JTSJOL", "NEWORDER"]
SYMBOLS = ["^GSPC", "^VIX", "RSP", "SPY", "^SOX", "XLY", "XLP", "HG=F", "GC=F"]
DAILY_DAYS = 2000   # 2021-01 からの日足を全部（約8年分の枠）

# 型の判定の決まり（検証で1回で決めた値。ずらした検証はまだ）
MA_MONTHS = 10
IP_WEAK = 1.0          # 鉱工業生産の前年比（%）がこれ未満なら業績が弱い
RATE_UP = 0.3          # 2年債の6か月変化がこれより大きければ利上げ側
ACC_BREAK = -1.5       # 業績が強いまま下げるとき、前年比の6か月変化がこれ以下なら業績が崩れた
CONFIRM = 2            # 2か月続いたら切り替える

TYPES = {
    "kinyu": {"name": "金融相場", "cls": "good", "phase": "不況 → 回復初期", "price": "大幅上昇", "lead": "グロース株・ハイテク株"},
    "gyoseki": {"name": "業績相場", "cls": "good", "phase": "回復 → 拡大", "price": "上昇継続", "lead": "景気敏感株（シクリカル株）"},
    "gyaku_kinyu": {"name": "逆金融相場", "cls": "mid", "phase": "好況後半", "price": "下落・停滞", "lead": "ディフェンシブ株"},
    "gyaku_gyoseki": {"name": "逆業績相場", "cls": "bad", "phase": "景気後退", "price": "下落", "lead": "現金・債券など"},
}

RISK_HIGH = 0.35       # 12本のうちこの割合以上が点いたら「急な下げが起きやすい」
RISK_MIN_AVAILABLE = 6

# 検証の結果（過去の事実なので固定。出どころは /mnt/project-files/regime-backtest/ の results_raw.txt・results_research.txt）
BACKTEST = {
    "type_next_month": {   # 判定した月の翌月の値動き（年率%、2000〜2026年）
        "period": "2000〜2026年（判定の翌月）",
        "rows": [
            {"type": "kinyu", "months": 94, "spx": 14, "tech": 9, "growth": 4, "defensive": -3, "bond": -11, "fit": "合う"},
            {"type": "gyoseki", "months": 149, "spx": 6, "tech": -1, "growth": -1, "defensive": 6, "bond": -3, "fit": "半分（景気敏感株が主役と出ない）"},
            {"type": "gyaku_kinyu", "months": 41, "spx": -3, "tech": 7, "growth": -5, "defensive": 0, "bond": 0, "fit": "半分（下げは小さく、ディフェンシブ・債券の優位は出ない）"},
            {"type": "gyaku_gyoseki", "months": 39, "spx": 6, "tech": 4, "growth": 6, "defensive": -3, "bond": -17, "fit": "合わない（判定した時には底が近い）"},
        ],
    },
    "subtype": [   # 6か月内に−10%の下げが来た割合（%）、2003〜2026年
        {"type": "gyoseki", "broad": 11, "narrow": 16},
        {"type": "kinyu", "broad": 3, "narrow": 11},
    ],
    "crisis": [    # 6か月先の S&P500 の中央値（%）と 6か月内−10%（%）
        {"type": "gyoseki", "median6": 8.4, "dd10": 18, "reading": "急な下げが増える（業績相場の全体は11%）"},
        {"type": "gyaku_gyoseki", "median6": 18.8, "dd10": 31, "reading": "底の近く"},
    ],
    "risk": {      # 12本の点灯割合ごとの、6か月内に−10%の下げが来た割合（%）
        "tried": 53, "selected": 12, "survived": 5,
        "bands": [
            {"band": "0割", "first": 3, "second": 15, "median6_second": 5.0},
            {"band": "2割未満", "first": 2, "second": 16, "median6_second": 6.5},
            {"band": "2〜3.5割", "first": 15, "second": 5, "median6_second": 9.4},
            {"band": "3.5割以上", "first": 74, "second": 26, "median6_second": 8.9},
        ],
        "base_first": 17, "base_second": 16,
    },
    "lag_months_median": "3〜4",
}


# ── 月次へのまとめ ──────────────────────────────────────

def _month(d: str) -> Month:
    return int(d[:4]), int(d[5:7])


def ago(k: Month, n: int) -> Month:
    y, m = k[0], k[1] - n
    while m <= 0:
        m += 12
        y -= 1
    while m > 12:
        m -= 12
        y += 1
    return y, m


def month_last(rows: List[Tuple[str, Optional[float]]]) -> MSeries:
    """（日付, 値）の並びを、月ごとの最後の観測にまとめる。値の無い観測は除く。"""
    out: MSeries = {}
    for d, v in sorted(rows):
        if v is not None and d:
            out[_month(d)] = float(v)
    return out


def lag(m: MSeries, n: int) -> MSeries:
    """観測の月を n か月後ろへずらす（発表の遅れ。例: 雇用統計の11月分は12月に分かる）。"""
    return {ago(k, -n): v for k, v in m.items()}


def ffill(m: MSeries, months: List[Month]) -> MSeries:
    out: MSeries = {}
    last = None
    for k in months:
        if k in m:
            last = m[k]
        if last is not None:
            out[k] = last
    return out


def chg(m: MSeries, k: Month, n: int, pct: bool = False) -> Optional[float]:
    a, b = m.get(k), m.get(ago(k, n))
    if a is None or b is None:
        return None
    return (a / b - 1) * 100 if pct else a - b


def rel(a: MSeries, b: MSeries, k: Month, n: int) -> Optional[float]:
    x, y = chg(a, k, n, True), chg(b, k, n, True)
    return None if x is None or y is None else x - y


# ── 型の判定 ────────────────────────────────────────────

def ma(m: MSeries, k: Month, n: int = MA_MONTHS) -> Optional[float]:
    v = [m.get(ago(k, i)) for i in range(n)]
    return None if any(x is None for x in v) else statistics.mean(v)  # type: ignore[arg-type]


def ip_yoy(ip: MSeries, k: Month) -> Optional[float]:
    return chg(ip, k, 12, True)


def raw_type(spx: MSeries, ip: MSeries, r2: MSeries, k: Month) -> Optional[Tuple[str, Dict[str, Any]]]:
    """その月の型（2か月の確認の前）と、決めた軸の値。業績は1か月遅れで分かるので1か月前の値を使う。"""
    m10 = ma(spx, k)
    kk = ago(k, 1)
    y, y6 = ip_yoy(ip, kk), ip_yoy(ip, ago(kk, 6))
    dr = chg(r2, k, 6)
    if m10 is None or y is None or y6 is None or dr is None or k not in spx:
        return None
    acc = y - y6
    up = spx[k] > m10
    weak = y < IP_WEAK
    if up:
        t = "kinyu" if weak else "gyoseki"
    else:
        t = "gyaku_kinyu" if (dr > RATE_UP or (not weak and acc > ACC_BREAK)) else "gyaku_gyoseki"
    return t, {"spx": spx[k], "ma10": m10, "price_up": up, "ip_month": f"{kk[0]}-{kk[1]:02d}", "ip_yoy": y,
               "ip_acc6": acc, "dgs2_chg6": dr, "ip_weak": weak, "rate_up": dr > RATE_UP}


def confirm(raws: List[Tuple[Month, str]]) -> List[str]:
    """2か月続いたら切り替える（1か月だけの変化は前の型のまま）。"""
    out: List[str] = []
    cur: Optional[str] = None
    pend: Optional[str] = None
    for _k, r in raws:
        if cur is None:
            cur = r
        elif r != cur:
            if pend == r:
                cur, pend = r, None
            else:
                pend = r
        else:
            pend = None
        out.append(cur)
    return out


# ── 急な下げの起きやすさ（12本） ─────────────────────────

def risk_indicators(d: Dict[str, MSeries]) -> List[Dict[str, Any]]:
    """前半（1988〜2007）で選んだ12本。基準は先行研究・慣例の値で先に決め、調整していない。
    survived＝後半（2008〜2026）でも効いた5本（日足の月末値で計算し直した値）。value(k) は表示する値、on(k) は点灯。"""
    def ratio_chg(a: str, b: str, k: Month, n: int) -> Optional[float]:
        x, y = d[a].get(k), d[b].get(k)
        x0, y0 = d[a].get(ago(k, n)), d[b].get(ago(k, n))
        if None in (x, y, x0, y0):
            return None
        return ((x / y) / (x0 / y0) - 1) * 100  # type: ignore[operator]

    def esf(k: Month) -> Optional[float]:
        a, b, c = d["DGS2"].get(k), d["DGS1"].get(k), d["DTB3"].get(k)
        return None if None in (a, b, c) else (2 * a - b) - c  # type: ignore[operator]

    def mk(key, name, group, survived, value: Callable[[Month], Optional[float]], test: Callable[[float], bool],
           rule, unit, lift_first, lift_second):
        return {"key": key, "name": name, "group": group, "survived": survived, "value": value, "test": test,
                "rule": rule, "unit": unit, "lift_first": lift_first, "lift_second": lift_second}

    return [
        mk("ccsa", "失業保険の継続受給者", "景気", True, lambda k: chg(d["CCSA"], k, 6, True), lambda x: x > 10,
           "6か月で+10%超", "%", 3.0, 2.2),
        mk("awhman", "製造業の週労働時間", "景気", True, lambda k: chg(d["AWHMAN"], k, 6), lambda x: x <= -0.5,
           "6か月で−0.5時間以下", "時間", 3.2, 1.7),
        mk("payems", "雇用の増え方", "景気", True, lambda k: chg(d["PAYEMS"], k, 3), lambda x: x < 150,
           "3か月で+15万人未満", "千人", 2.4, 2.0),
        mk("xly_xlp", "一般消費株 ÷ 生活必需品株", "値動き", True, lambda k: rel(d["XLY"], d["XLP"], k, 3),
           lambda x: x < -5, "3か月で−5%未満", "%", 1.5, 2.0),
        mk("copper_gold", "銅 ÷ 金", "値動き", True, lambda k: ratio_chg("HG=F", "GC=F", k, 3), lambda x: x < -10,
           "3か月で−10%未満", "%", 1.5, 1.5),
        mk("sox_spx", "半導体株 ÷ S&P500", "値動き", False, lambda k: rel(d["^SOX"], d["^GSPC"], k, 3),
           lambda x: x < -8, "3か月で−8%未満", "%", 1.7, 1.3),
        mk("stlfsi", "金融ストレス指数（セントルイス連銀）", "金融", False, lambda k: d["STLFSI4"].get(k),
           lambda x: x > 0, "0超（平均より緊張）", "", 2.1, 1.4),
        mk("sloos", "銀行の貸出態度（引き締めの超過）", "金融", False, lambda k: d["DRTSCILM"].get(k),
           lambda x: x > 20, "20超", "%", 3.2, 1.4),
        mk("esf", "近い先の金利差（1年先の1年金利−3か月）", "金融", False, esf, lambda x: x < 0,
           "0未満（利下げを織り込む）", "%", 2.3, 0.4),
        mk("temphelps", "派遣雇用", "景気", False, lambda k: chg(d["TEMPHELPS"], k, 6, True), lambda x: x < -3,
           "6か月で−3%未満", "%", 4.3, 1.3),
        mk("jtsjol", "求人数", "景気", False, lambda k: chg(d["JTSJOL"], k, 12, True), lambda x: x < -15,
           "前年比−15%未満", "%", 5.3, 1.0),
        mk("neworder", "設備投資の受注（航空機を除くコア）", "景気", False, lambda k: chg(d["NEWORDER"], k, 12, True),
           lambda x: x < 0, "前年比マイナス", "%", 2.6, 0.7),
    ]


def risk_at(inds: List[Dict[str, Any]], k: Month) -> Tuple[Optional[float], List[Dict[str, Any]]]:
    rows = []
    for it in inds:
        v = it["value"](k)
        rows.append({"key": it["key"], "on": None if v is None else bool(it["test"](v)), "value": v})
    avail = [r for r in rows if r["on"] is not None]
    if len(avail) < RISK_MIN_AVAILABLE:
        return None, rows
    return sum(1 for r in avail if r["on"]) / len(avail), rows


# ── 入力の読み込み ──────────────────────────────────────

def load_inputs() -> Dict[str, MSeries]:
    d: Dict[str, MSeries] = {}
    for sid in FRED_SERIES:
        d[sid] = month_last([(r.get("as_of"), r.get("value")) for r in reader.get_series(sid)])
    for sym in SYMBOLS:
        rows = market_reader.get_price_series(sym, days=DAILY_DAYS)
        d[sym] = month_last([(r.get("date"), r.get("close")) for r in rows if not r.get("_gap")])
    return d


def prepare(raw: Dict[str, MSeries]) -> Tuple[Dict[str, MSeries], List[Month]]:
    """発表の遅れを入れる（検証と同じ）。月の並びは S&P500 の終値のある月。"""
    months = sorted(raw["^GSPC"])
    d = dict(raw)
    for sid, n in [("TEMPHELPS", 1), ("AWHMAN", 1), ("PAYEMS", 1), ("JTSJOL", 2), ("NEWORDER", 2)]:
        d[sid] = lag(raw[sid], n)
    d["DRTSCILM"] = ffill(lag(raw["DRTSCILM"], 2), months)   # 四半期の調査。2か月遅れで分かり、次まで同じ値
    return d, months


# ── まとめ ────────────────────────────────────────────

def _r(x: Any, n: int = 3) -> Any:
    if isinstance(x, float):
        return round(x, n)
    if isinstance(x, dict):
        return {k: _r(v, n) for k, v in x.items()}
    if isinstance(x, list):
        return [_r(v, n) for v in x]
    return x


def _ym(k: Month) -> str:
    return f"{k[0]}-{k[1]:02d}"


def load_static(path: str = STATIC_PATH) -> Dict[str, Any]:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {"months": [], "type": [], "spx": [], "risk": []}


def build(raw: Dict[str, MSeries], now: datetime, static: Optional[Dict[str, Any]] = None,
          last_close: Optional[str] = None) -> Dict[str, Any]:
    d, months = prepare(raw)
    spx = d["^GSPC"]
    raws: List[Tuple[Month, str]] = []
    axes: Dict[Month, Dict[str, Any]] = {}
    for k in months:
        r = raw_type(spx, d["INDPRO"], d["DGS2"], k)
        if r is not None:
            raws.append((k, r[0]))
            axes[k] = r[1]
    if len(raws) < 3:
        raise SystemExit("相場の局面: 型の判定に必要な月が足りない（S&P500 の10か月・鉱工業生産の19か月・2年債の6か月）")
    types = confirm(raws)
    tmonths = [k for k, _ in raws]
    k = tmonths[-1]
    cur = types[-1]
    i = len(types) - 1
    while i > 0 and types[i - 1] == cur:
        i -= 1
    since = tmonths[i]
    pending = raws[-1][1] if raws[-1][1] != cur else None

    # 細分（金融相場・業績相場のときだけ）
    br = rel(d["RSP"], d["SPY"], k, 6)
    subtype = None
    if cur in ("kinyu", "gyoseki") and br is not None:
        subtype = {"key": "broad" if br > 0 else "narrow", "name": "広がり型" if br > 0 else "集中型", "value": br}

    # 印
    m10 = ma(spx, k)
    y12 = chg(spx, k, 12, True)
    hot = bool((y12 is not None and y12 > 25) or (m10 and spx[k] / m10 > 1.12))
    vix = d["^VIX"].get(k)
    baa3 = chg(d["BAA10Y"], k, 3)
    crisis = bool((vix is not None and vix > 30) or (baa3 is not None and baa3 > 0.5))
    reading = {"gyoseki": "急な下げが増える（業績相場で点くと、6か月内に−10%の下げが18%。業績相場の全体は11%）",
               "gyaku_gyoseki": "底の近く（逆業績相場で点くと、6か月先の中央値 +18.8%）"}.get(cur, "型によって意味が変わる")

    # 急な下げの起きやすさ
    inds = risk_indicators(d)
    share, rows = risk_at(inds, k)
    ind_out = []
    for it, r in zip(inds, rows):
        ind_out.append({"key": it["key"], "name": it["name"], "group": it["group"], "survived": it["survived"],
                        "rule": it["rule"], "unit": it["unit"], "value": r["value"], "on": r["on"],
                        "lift_first": it["lift_first"], "lift_second": it["lift_second"]})
    level = None if share is None else ("high" if share >= RISK_HIGH else "normal")

    # 底の参考: 高値から−10%以下で、VIX が40を超えた後に下がり始めた
    vprev = d["^VIX"].get(ago(k, 1))
    hi12 = max(v for kk, v in spx.items() if ago(k, 11) <= kk <= k)
    dd12 = spx[k] / hi12 - 1
    bottom_ref = bool(dd12 <= -0.10 and vix is not None and vprev is not None and max(vprev, vix) > 40 and vix < vprev)

    # 履歴: 検証の固定ファイル（1988〜）に、ここで計算した月を後ろからつなぐ
    st = static if static is not None else load_static()
    live = {_ym(m): (types[j], risk_at(inds, m)[0]) for j, m in enumerate(tmonths)}
    first_live = _ym(tmonths[0])
    hist = {"months": [], "type": [], "spx": [], "risk": [], "source": []}
    for j, m in enumerate(st.get("months", [])):
        if m >= first_live:
            break
        hist["months"].append(m)
        hist["type"].append(st["type"][j])
        hist["spx"].append(st["spx"][j])
        hist["risk"].append(st["risk"][j])
        hist["source"].append("backtest")
    for m in tmonths:
        ym = _ym(m)
        hist["months"].append(ym)
        hist["type"].append(live[ym][0])
        hist["spx"].append(spx[m])
        hist["risk"].append(live[ym][1])
        hist["source"].append("live")

    in_progress = bool(last_close and last_close[:7] == _ym(k) and not _is_month_end(last_close))
    return _r({
        "generated_at": now.astimezone(JST).isoformat(timespec="seconds"),
        "as_of_month": _ym(k), "last_close": last_close, "in_progress": in_progress,
        "type": {"key": cur, **TYPES[cur], "since": _ym(since), "pending": pending,
                 "pending_name": TYPES[pending]["name"] if pending else None, "axes": axes[k],
                 "subtype": subtype, "rules": {"ma_months": MA_MONTHS, "ip_weak": IP_WEAK, "rate_up": RATE_UP,
                                               "acc_break": ACC_BREAK, "confirm": CONFIRM}},
        "marks": {"hot": {"on": hot, "y12": y12, "vs_ma10": (spx[k] / m10 - 1) * 100 if m10 else None},
                  "crisis": {"on": crisis, "vix": vix, "baa_chg3": baa3, "reading": reading}},
        "risk": {"share": share, "level": level, "threshold": RISK_HIGH,
                 "lit": sum(1 for r in ind_out if r["on"]), "available": sum(1 for r in ind_out if r["on"] is not None),
                 "indicators": ind_out},
        "bottom_ref": {"on": bottom_ref, "dd12": dd12 * 100, "vix": vix, "vix_prev": vprev},
        "history": hist,
        "types": TYPES,
        "backtest": BACKTEST,
    })


def _is_month_end(day: str) -> bool:
    """その日が月の最後の取引日か（翌営業日が翌月）。土日だけ見る簡易版（祝日の月末は月の途中と出る）。"""
    x = datetime.fromisoformat(day[:10])
    nxt = x + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt.month != x.month


def main() -> None:
    raw = load_inputs()
    latest = market_reader.get_latest_price("^GSPC")
    out = build(raw, datetime.now(timezone.utc), last_close=(latest or {}).get("date"))
    atomic_write_json(OUT_PATH, out, indent=None)
    t, rk = out["type"], out["risk"]
    sub = f"・{t['subtype']['name']}" if t.get("subtype") else ""
    share = "—" if rk["share"] is None else f"{rk['lit']}/{rk['available']}本"
    print(f"相場の局面: {out['as_of_month']}{'（月の途中）' if out['in_progress'] else ''} {t['name']}{sub}（{t['since']}〜）"
          f"・急な下げの計器 {share}・過熱 {'あり' if out['marks']['hot']['on'] else 'なし'}"
          f"・危機 {'あり' if out['marks']['crisis']['on'] else 'なし'}")


if __name__ == "__main__":
    main()
