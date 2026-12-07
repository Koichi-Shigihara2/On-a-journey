"""DAILY-BAR-REFRESH-1 の試算の比べ（取り直しの前後で、下流がどれだけ変わるか）。読み取りだけ。

手順（公開のデータに触れない）:
  1. 前: `git stash push -- common/market_data/daily` で日足を戻して `python tools/sim/sim.py chain dbr_before`
  2. 後: 取り直しを当てた日足（`python common/market_data/fetcher.py --layer daily` の後）で `sim.py chain dbr_after`
  3. `python tools/sim/daily_bar_refresh_compare.py [--root .sim_out] [--before dbr_before] [--after dbr_after]`
出力: HypeCore（volume_ratio_20d・vol_surge_6m・hype_phase）の変化・TANUKI の変化（理論株価・判定・HypeCore の段）・Market Pulse の出来高比（git の HEAD と作業ツリーの日足）。
"""
import argparse
import json
import os
import subprocess
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SKIP = ("generated", "calculation_date", "updated_at")
MP_SYMBOLS = ["^NYA", "^GSPC", "^IXIC", "^VIX", "^TNX", "HYG", "LQD", "GLD", "SPY", "QQQ", "TLT", "^DJI", "^RUT"]


def _flat(d, p=""):
    out = {}
    if isinstance(d, dict):
        for k, v in d.items():
            out.update(_flat(v, p + k + "/"))
    elif isinstance(d, list):
        for i, v in enumerate(d):
            out.update(_flat(v, p + str(i) + "/"))
    else:
        out[p] = d
    return out


def _load(path):
    with open(path, encoding="utf-8") as f:
        return {k: v for k, v in _flat(json.load(f)).items() if not any(s in k for s in SKIP)}


def _diffs(a, b):
    return [k for k in set(a) | set(b) if a.get(k) != b.get(k)]


def hypecore(root, before, after):
    kinds, changed, n = {}, set(), 0
    d = os.path.join(root, after, "hypecore")
    for f in sorted(os.listdir(d)):
        if not f.endswith("_poc.json") or not os.path.isfile(os.path.join(root, before, "hypecore", f)):
            continue
        n += 1
        fa, fb = _load(os.path.join(d, f)), _load(os.path.join(root, before, "hypecore", f))
        for k in _diffs(fa, fb):
            changed.add(f[:-9])
            name = k.split("/")[0] + "/" + k.split("/")[-2]
            kinds[name] = kinds.get(name, 0) + 1
    return n, sorted(changed), kinds


def tanuki(root, before, after):
    n, ch = 0, []
    d = os.path.join(root, after, "tanuki2")
    for t in sorted(os.listdir(d)):
        pa, pb = os.path.join(d, t, "latest.json"), os.path.join(root, before, "tanuki2", t, "latest.json")
        if not (os.path.isfile(pa) and os.path.isfile(pb)):
            continue
        n += 1
        diff = _diffs(_load(pa), _load(pb))
        if diff:
            ch.append((t, sorted(diff)[:4]))
    return n, ch


def _records(path, rev=None):
    if rev:
        raw = subprocess.run(["git", "-C", REPO, "show", f"{rev}:{path}"], capture_output=True).stdout.decode("utf-8")
    else:
        with open(os.path.join(REPO, path), encoding="utf-8") as f:
            raw = f.read()
    return json.loads(raw)["records"]


def _ratio(recs):
    r = [x for x in recs if x.get("close") is not None]
    a, b = r[-1].get("volume"), r[-2].get("volume")
    return (a / b) if a and b else None


def market_pulse():
    rows = []
    for s in MP_SYMBOLS:
        p = f"common/market_data/daily/{s}.json"
        try:
            rows.append((s, _ratio(_records(p, "HEAD")), _ratio(_records(p))))
        except Exception as e:  # noqa: BLE001
            rows.append((s, None, f"error {e}"))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=os.path.join(REPO, ".sim_out"))
    ap.add_argument("--before", default="dbr_before")
    ap.add_argument("--after", default="dbr_after")
    a = ap.parse_args()
    n, changed, kinds = hypecore(a.root, a.before, a.after)
    print(f"HypeCore: {n}銘柄中 {len(changed)}銘柄で月次の出来高の欄が変わる {kinds}")
    n2, ch = tanuki(a.root, a.before, a.after)
    print(f"TANUKI（最後の出力 tanuki2）: {n2}銘柄中 変化 {len(ch)}銘柄（日付の欄を除く。理論株価・判定・HypeCoreの段の変化もここに出る）{ch[:5]}")
    print("Market Pulse の前日比出来高比（HEAD → 作業ツリー）:")
    for s, o, nw in market_pulse():
        fmt = lambda v: "なし（出来高0）" if v is None else (f"{v:.3f}" if isinstance(v, float) else str(v))  # noqa: E731
        print(f"  {s}: {fmt(o)} → {fmt(nw)}")


if __name__ == "__main__":
    sys.exit(main())
