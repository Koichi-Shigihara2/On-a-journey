"""DAILY-BAR-REFRESH-1 の STEP 1 の測定の道具（2026-12-02）。本番の `common/market_data/daily/` には**書かない**（読むだけ）。

米国の日足は、夜の取得（引けの20分後）で保存した high・low・volume が後で Yahoo に直される。引けの後 1・2・3・6・12・24 時間に
直近の営業日の日足を Yahoo から取り直して記録し、保存した値・最終の値との差を出す。

使い方:
  python tools/sim/daily_bar_probe.py plan  [--closes 2026-12-01,2026-12-02]      # 取る時刻の表（UTC・JST）
  python tools/sim/daily_bar_probe.py sample [--out DIR] [--n 120] [--days 4]       # 今の時刻で1回取る（--n 0 で全銘柄）
  python tools/sim/daily_bar_probe.py report [--out DIR] [--closes ...]             # 集計（時間の区分ごとの差）

出力は `--out`（既定 `.sim_out/dbr/`、gitignore）の `obs.jsonl`（1行＝1銘柄・1営業日・1回の取得）だけ。
時間の区分は「その営業日の引け（16:00 ET）からの経過時間」に一番近い 1・2・3・6・12・24 時間。
"""
import glob
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
DAILY = os.path.join(REPO, "common", "market_data", "daily")
HOURS = (1, 2, 3, 6, 12, 24)
FIELDS = ("open", "high", "low", "close", "volume")
DEFAULT_OUT = os.path.join(REPO, ".sim_out", "dbr")


def close_utc(day: str) -> datetime:
    """その日の NYSE の引け（16:00 ET）の UTC。夏時間は 20:00Z、冬は 21:00Z（3月第2日曜〜11月第1日曜）"""
    from zoneinfo import ZoneInfo
    d = datetime.fromisoformat(day)
    return datetime(d.year, d.month, d.day, 16, 0, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)


def symbols(n: int):
    syms = sorted(os.path.basename(p)[:-5] for p in glob.glob(os.path.join(DAILY, "*.json")))
    syms = [s for s in syms if not any(c in s for c in "^=-.")]       # 米国の個別株・ETF（指数・先物・為替を除く）
    if n and n < len(syms):
        random.Random(20251201).shuffle(syms)                           # 毎回同じ標本
        syms = sorted(syms[:n])
    return syms


def cmd_plan(argv):
    closes = _arg(argv, "--closes", "2026-12-01,2026-12-02").split(",")
    jst = timezone(timedelta(hours=9))
    for c in closes:
        cu = close_utc(c)
        print(f"引け {c}: {cu:%Y-%m-%d %H:%M}Z")
        for h in HOURS:
            t = cu + timedelta(hours=h)
            print(f"  +{h:>2}h  {t:%m-%d %H:%M}Z  = {t.astimezone(jst):%m-%d %H:%M} JST")


def cmd_sample(argv):
    import yfinance as yf
    out = _arg(argv, "--out", DEFAULT_OUT)
    n = int(_arg(argv, "--n", "120"))
    days = int(_arg(argv, "--days", "4"))
    os.makedirs(out, exist_ok=True)
    syms = symbols(n)
    now = datetime.now(timezone.utc)
    start = (now - timedelta(days=days + 4)).strftime("%Y-%m-%d")
    rows = 0
    with open(os.path.join(out, "obs.jsonl"), "a", encoding="utf-8") as f:
        for i in range(0, len(syms), 60):
            chunk = syms[i:i + 60]
            df = yf.download(chunk, start=start, auto_adjust=False, group_by="ticker", progress=False, threads=True)
            for s in chunk:
                try:
                    sub = df[s].dropna(how="all")
                except Exception:
                    continue
                for idx, r in sub.tail(days).iterrows():
                    day = str(idx.date())
                    f.write(json.dumps({"at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "sym": s, "day": day,
                                        "hours": round((now - close_utc(day)).total_seconds() / 3600, 2),
                                        **{k: (None if r[k.capitalize()] != r[k.capitalize()] else float(r[k.capitalize()])) for k in FIELDS}},
                                       ensure_ascii=False) + "\n")
                    rows += 1
    print(f"取得 {len(syms)}銘柄・{rows}行 → {os.path.join(out, 'obs.jsonl')}（{now:%Y-%m-%d %H:%MZ}）")


def _saved(sym: str, day: str):
    p = os.path.join(DAILY, f"{sym}.json")
    if not os.path.exists(p):
        return None
    for r in reversed(json.load(open(p, encoding="utf-8")).get("records") or []):
        if r["date"] == day:
            return r
        if r["date"] < day:
            break
    return None


def _bucket(hours: float):
    best = min(HOURS, key=lambda h: abs(h - hours))
    return best if abs(best - hours) <= max(0.5, best * 0.35) else None      # 近くない回は区分に入れない


def _pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else None


def cmd_report(argv):
    out = _arg(argv, "--out", DEFAULT_OUT)
    obs = [json.loads(l) for l in open(os.path.join(out, "obs.jsonl"), encoding="utf-8")]
    final = {}                        # (sym, day) → 一番遅い取得（24時間以上たった回があればそれ）
    for o in obs:
        k = (o["sym"], o["day"])
        if k not in final or o["hours"] > final[k]["hours"]:
            final[k] = o
    lines = ["| 区分(引けから) | 件数 | " + " | ".join(f"{k}: 最終と違う%／中央値%／p90%" for k in ("high", "low", "volume", "close")) + " |", "|---|---|---|---|---|---|"]
    by = {}
    for o in obs:
        b = _bucket(o["hours"])
        if b is None or o["day"] != o["day"]:
            continue
        by.setdefault(b, []).append(o)
    for b in HOURS:
        xs = by.get(b, [])
        cells = []
        for k in ("high", "low", "volume", "close"):
            diffs = []
            for o in xs:
                fin = final[(o["sym"], o["day"])]
                if fin is o or fin["hours"] < 24 or o[k] is None or fin[k] in (None, 0):
                    continue
                diffs.append(abs(o[k] - fin[k]) / abs(fin[k]) * 100)
            cells.append("— " if not diffs else f"{100 * sum(1 for d in diffs if d > 1e-6) / len(diffs):.0f}%／{_pct(diffs, .5):.2f}／{_pct(diffs, .9):.2f}")
        lines.append(f"| +{b}h | {len(xs)} | " + " | ".join(cells) + " |")
    # 保存した値（夜の取得）と最終の差
    sv = {k: [] for k in ("high", "low", "volume", "close")}
    for (s, d), fin in final.items():
        if fin["hours"] < 24:
            continue
        rec = _saved(s, d)
        if not rec:
            continue
        for k in sv:
            if rec.get(k) and fin.get(k):
                sv[k].append(abs(rec[k] - fin[k]) / abs(fin[k]) * 100)
    lines.append("")
    lines.append("保存した値（daily/、夜の取得）と最終（24時間以上たった取得）の差: " + "、".join(
        f"{k} 違う{100 * sum(1 for d in v if d > 1e-6) / len(v):.0f}%・中央値{_pct(v, .5):.2f}%・p90 {_pct(v, .9):.2f}%（n={len(v)}）" for k, v in sv.items() if v))
    print("\n".join(lines))


def _arg(argv, name, default):
    return argv[argv.index(name) + 1] if name in argv else default


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "plan"
    {"plan": cmd_plan, "sample": cmd_sample, "report": cmd_report}[cmd](sys.argv[2:])
