"""金利画面の区画「金利とクレジット」の下の段: 個別企業の信用の弱り（倒産距離と、SEC の届出の確定の印）を作る。

有料の CDS は取らない（2026-12-13 本人の決定）。代わりに、株価と決算の数字から「倒産距離」（簡易 Merton。
Bharath-Shumway 2008 の単純版）を週ごとに出す。倒産距離は「会社の価値が、借金の返済の点までどれだけ離れているか」を
価値の振れ（標準偏差）の何倍かで表したもの。小さいほど危ない。
  E  株の時価総額 = 終値 × 株数（決算の SharesBasic、無ければ SharesDiluted）
  F  返済の点 = 流動負債 + 0.5 × 固定負債（負債 = 総資産 − 純資産）
  σE 株の年率の振れ（直近252営業日の日次の対数変化）。σD = 0.05 + 0.25 σE。σV = E/V σE + F/V σD（V = E + F）
  μ  直近1年の株価の変化（−90%〜+100% に収める）
  倒産距離 = (ln(V/F) + μ − σV²/2) / σV
検証（docs/architecture/CREDIT_MONITOR_STEP0.md、/mnt の作業メモ）: 信用が大きく傷んだ14社のうち11社で事前に 1.5 未満、
健全な大型27社で 1.5 未満だった週は約1.5%。弱っていく型（BA 10週前・OXY 18週前）は先に点き、急な事故（コロナの
クルーズ・INTC）は当日だった。

要注意（印）にする条件（両方）:
  ① 借金が意味のある大きさ: F ÷ E ≥ 0.5。検証の事例（点いた11社）は F/E 1.4 以上だった。借金の小さい成長株は、
     株の振れが大きいだけで倒産距離が低く出る（この条件は推測。借金の小さい会社の危うさは「事業継続の疑義」で見る）
  ② 倒産距離 < 1.5、または 26週で 2 以上下がって 2.5 未満
確定の印（SEC の届出。別の仕組みが作った印を読むだけ）:
  docs/common/risk_marks/{T}.json の latest.going_concern == "doubt"（事業継続の疑義）
  docs/common/event_marks/{T}.json の直近1年の 1.03（破産・管財）・2.04（債務の期限の前倒し）・3.01（上場の基準の不適合）・4.02（過去の決算は信頼できない）・
  NT 10-K／NT 10-Q（提出の遅れ）。要注意にするのは事業継続の疑義と 1.03・2.04 だけで、ほかは届出の印として並べる（信用の弱り
  そのものではないため）。2.04 は 2026-12-25 に出来事の印へ足した（週1の SEC_Data_Update の次の回から入る）
判定しない（灰）: 金融（銀行・保険・自社の金融子会社を持つ会社は負債の意味が違う。config/sector_master.json の financial）、
  決算の数字・株価が足りない、株数の最後の提出の後に株式分割があった。

参考表示だけ。保有の有無はこのファイルに書かない（金利画面は鍵なしで見える。保有との突き合わせは PORTFOLIO 側）。

使い方: python src/market/rates/credit_single.py
"""
from __future__ import annotations

import json
import math
import os
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.json_io import atomic_write_json  # noqa: E402
from common.market_data import reader as market_reader  # noqa: E402

OUT_PATH = os.path.join(_REPO_ROOT, "docs", "market-monitor", "rates", "data", "credit_single.json")
NORMALIZED_DIR = os.path.join(_REPO_ROOT, "common", "sec_data", "normalized")
SECTOR_MASTER = os.path.join(_REPO_ROOT, "config", "sector_master.json")
SPLIT_HISTORY = os.path.join(_REPO_ROOT, "config", "split_history.yaml")
RISK_DIR = os.path.join(_REPO_ROOT, "docs", "common", "risk_marks")
EVENT_DIR = os.path.join(_REPO_ROOT, "docs", "common", "event_marks")
JST = timezone(timedelta(hours=9))

VOL_DAYS = 252
PRICE_DAYS = 800          # 1年の振れ＋1年の変化＋26週の比べに足りる長さ
TH_DD = 1.5
TH_DROP = 2.0
TH_DROP_LEVEL = 2.5
TH_LEVERAGE = 0.5
DROP_WEEKS = 26
SHARES_MAX_AGE_DAYS = 400
EVENT_CODES = {"1.03", "2.04", "3.01", "4.02"}
SEVERE_CODES = {"1.03", "2.04"}   # これと事業継続の疑義だけが要注意にする。ほかは届出の印として並べるだけ
LATE_FORMS = {"NT 10-K", "NT 10-Q"}
EVENT_DAYS = 365


def _r(x: Any, n: int = 2) -> Any:
    if x is None or (isinstance(x, float) and not math.isfinite(x)):
        return None
    return round(float(x), n)


def _load(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _week_end(d: date) -> date:
    return d + timedelta(days=(4 - d.weekday()) % 7)


def filed_series(entries: List[Dict[str, Any]]) -> List[Tuple[date, float, str]]:
    """提出日ごとに最新の期末の値（提出日, 値, 期末）を提出日の昇順で。同じ提出日なら期末の新しいほう。"""
    best: Dict[str, Tuple[str, float]] = {}
    for e in entries or []:
        f, end, v = e.get("filed"), e.get("end"), e.get("val")
        if not f or not end or v is None:
            continue
        if f not in best or end > best[f][0]:
            best[f] = (end, float(v))
    return [(date.fromisoformat(f), v, end) for f, (end, v) in sorted(best.items())]


def _asof(series: List[Tuple[date, float, str]], d: date) -> Optional[Tuple[date, float, str]]:
    hit = None
    for row in series:
        if row[0] <= d:
            hit = row
        else:
            break
    return hit


def shares_series(fields: Dict[str, Any]) -> List[Tuple[date, float, str]]:
    """SharesBasic を主に、無い提出日は SharesDiluted で埋める。"""
    basic = {r[0]: r for r in filed_series(fields.get("SharesBasic") or [])}
    for r in filed_series(fields.get("SharesDiluted") or []):
        basic.setdefault(r[0], r)
    return [basic[k] for k in sorted(basic)]


def load_splits(path: str = SPLIT_HISTORY) -> Dict[str, List[date]]:
    """config/split_history.yaml の「銘柄: - date:」だけを読む（yaml の依存を足さない）。"""
    out: Dict[str, List[date]] = {}
    cur = None
    try:
        with open(path, encoding="utf-8") as f:
            lines = f.read().splitlines()
    except OSError:
        return out
    for line in lines:
        s = line.split("#", 1)[0].rstrip()
        if not s.strip():
            continue
        if s.startswith("  ") and not s.startswith("   ") and s.strip().endswith(":"):
            cur = s.strip()[:-1]
            continue
        st = s.strip()
        if cur and st.startswith("- date:"):
            v = st.split(":", 1)[1].strip().strip('"').strip("'")
            try:
                out.setdefault(cur, []).append(date.fromisoformat(v))
            except ValueError:
                pass
    return out


def weekly_dd(prices: List[Tuple[date, float]], assets, equity, current, shares) -> List[Dict[str, Any]]:
    """週ごと（金曜の週の最後の終値）の倒産距離。prices は日付の昇順。"""
    if len(prices) < VOL_DAYS + 2:
        return []
    logs = [math.log(p) for _, p in prices]
    rets = [logs[i] - logs[i - 1] for i in range(1, len(logs))]
    last_of_week: Dict[date, int] = {}
    for i, (d, _) in enumerate(prices):
        last_of_week[_week_end(d)] = i
    out = []
    for wk in sorted(last_of_week):
        i = last_of_week[wk]
        if i < VOL_DAYS:
            continue
        d, p = prices[i]
        win = rets[i - VOL_DAYS:i]
        m = sum(win) / len(win)
        sig_e = math.sqrt(sum((x - m) ** 2 for x in win) / (len(win) - 1)) * math.sqrt(252)
        mu = max(-0.9, min(1.0, p / prices[i - VOL_DAYS][1] - 1))
        a, e, c, s = (_asof(x, d) for x in (assets, equity, current, shares))
        if not a or not e or not s or s[1] <= 0 or sig_e <= 0:
            continue
        if (d - s[0]).days > SHARES_MAX_AGE_DAYS:
            continue
        liab = a[1] - e[1]
        if liab <= 0:
            continue
        cur = c[1] if c and 0 < c[1] <= liab else liab * 0.5
        big_e = p * s[1]
        f = cur + 0.5 * (liab - cur)
        v = big_e + f
        sig_v = big_e / v * sig_e + f / v * (0.05 + 0.25 * sig_e)
        dd = (math.log(v / f) + mu - 0.5 * sig_v ** 2) / sig_v
        out.append({"week": wk.isoformat(), "date": d.isoformat(), "dd": dd, "lev": f / big_e,
                    "vol": sig_e, "shares_filed": s[0].isoformat()})
    return out


def flag(rows: List[Dict[str, Any]]) -> Tuple[bool, List[str], Optional[float]]:
    """最新の週の要注意の判定と理由。26週の変化も返す。"""
    if not rows:
        return False, [], None
    last = rows[-1]
    chg = last["dd"] - rows[-1 - DROP_WEEKS]["dd"] if len(rows) > DROP_WEEKS else None
    reasons = []
    if last["lev"] >= TH_LEVERAGE:
        if last["dd"] < TH_DD:
            reasons.append(f"倒産距離が {TH_DD} 未満")
        if chg is not None and chg <= -TH_DROP and last["dd"] < TH_DROP_LEVEL:
            reasons.append(f"26週で {TH_DROP:g} 以上下がって {TH_DROP_LEVEL} 未満")
    return bool(reasons), reasons, chg


def sec_marks(ticker: str, today: date, risk_dir: str = RISK_DIR, event_dir: str = EVENT_DIR) -> List[Dict[str, Any]]:
    out = []
    rk = _load(os.path.join(risk_dir, f"{ticker}.json")) or {}
    if (rk.get("latest") or {}).get("going_concern") == "doubt":
        out.append({"label": "事業継続の疑義", "date": rk.get("latest_filing_date"), "severe": True})
    ev = _load(os.path.join(event_dir, f"{ticker}.json")) or {}
    since = (today - timedelta(days=EVENT_DAYS)).isoformat()
    for e in ev.get("events") or []:
        if (e.get("date") or "") < since:
            continue
        if e.get("code") in EVENT_CODES or e.get("form") in LATE_FORMS:
            out.append({"label": e.get("label"), "date": e.get("date"), "url": e.get("url"),
                        "severe": e.get("code") in SEVERE_CODES})
    return out


def _prices(ticker: str) -> List[Tuple[date, float]]:
    recs = market_reader.get_price_series(ticker, days=PRICE_DAYS)
    out = []
    for r in recs:
        c = r.get("close")
        if r.get("_gap") or not c or c <= 0:
            continue
        out.append((date.fromisoformat(r["date"]), float(c)))
    return out


def company(ticker: str, store: Dict[str, Any], prices: List[Tuple[date, float]], financial: bool,
            splits: List[date], marks: List[Dict[str, Any]]) -> Dict[str, Any]:
    base: Dict[str, Any] = {"ticker": ticker, "sec": marks}
    if financial:
        return {**base, "status": "gray", "why": "金融（負債の意味が違うので判定しない）"}
    f = store.get("fields") or {}
    assets, equity = filed_series(f.get("Assets")), filed_series(f.get("Equity"))
    current, shares = filed_series(f.get("CurrentLiabilities")), shares_series(f)
    if not assets or not equity or not shares:
        return {**base, "status": "gray", "why": "決算の数字が足りない"}
    if len(prices) < VOL_DAYS + 2:
        return {**base, "status": "gray", "why": "株価の日数が足りない"}
    rows = weekly_dd(prices, assets, equity, current, shares)
    if not rows:
        return {**base, "status": "gray", "why": "計算できない（株数が古い・負債が無い等）"}
    last = rows[-1]
    if any(sp > date.fromisoformat(last["shares_filed"]) for sp in splits):
        return {**base, "status": "gray", "why": "株式分割の後の決算がまだ無い"}
    recent_split = any(sp > date.fromisoformat(rows[max(0, len(rows) - 1 - DROP_WEEKS)]["date"]) for sp in splits)
    on, reasons, chg = flag(rows)
    if recent_split:
        chg = None
        on, reasons, _ = flag(rows[-1:])
    status = "warn" if on or any(m.get("severe") for m in marks) else "ok"
    return {**base, "status": status, "reasons": reasons, "dd": _r(last["dd"]), "chg26": _r(chg),
            "lev": _r(last["lev"])}


def tickers() -> List[str]:
    try:
        names = os.listdir(NORMALIZED_DIR)
    except OSError:
        return []
    return sorted(n[: -len("_quarterly_normalized.json")] for n in names if n.endswith("_quarterly_normalized.json"))


def build(now: datetime) -> Dict[str, Any]:
    sm = (_load(SECTOR_MASTER) or {}).get("tickers") or {}
    splits = load_splits()
    today = now.astimezone(JST).date()
    rows = []
    for t in tickers():
        store = _load(os.path.join(NORMALIZED_DIR, f"{t}_quarterly_normalized.json")) or {}
        fin = bool(((sm.get(t) or {}).get("financial") or {}).get("value"))
        rows.append(company(t, store, [] if fin else _prices(t), fin, splits.get(t, []), sec_marks(t, today)))
    order = {"warn": 0, "ok": 1, "gray": 2}
    rows.sort(key=lambda r: (order[r["status"]], r.get("dd") if r.get("dd") is not None else 99, r["ticker"]))
    counts = {k: sum(1 for r in rows if r["status"] == k) for k in order}
    return {
        "generated_at": now.astimezone(JST).isoformat(timespec="seconds"),
        "rules": {"dd": TH_DD, "drop": TH_DROP, "drop_level": TH_DROP_LEVEL, "drop_weeks": DROP_WEEKS,
                  "leverage": TH_LEVERAGE},
        "counts": counts,
        "companies": rows,
    }


def main() -> None:
    data = build(datetime.now(timezone.utc))
    atomic_write_json(OUT_PATH, data)
    c = data["counts"]
    print(f"credit_single: 要注意 {c['warn']}・問題なし {c['ok']}・判定しない {c['gray']} → {OUT_PATH}")


if __name__ == "__main__":
    main()
