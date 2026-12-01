"""規則4（TTM の二重）の読み取りの試算（DUPLICATE-RULES-ZERO-EPIC-1 段4 の STEP 0、2026-12-02）。

HypeCore の `rolling(4).sum()`（Layer3 の四半期系列の直近4行の合計。欠けた四半期を飛ばして合計しうる）と、
`common/sec_data/ttm_calculator.py` の TTM（`common/sec_data/ttm/{T}_ttm_series.json`。4四半期が揃わない期は
`quarters_used`・`missing` に出る）を、全銘柄・全期末で比べる。本番のコード・データは書き換えない（読むだけ）。

使い方: python tools/sim/step0_rule4_ttm_compare.py [--out FILE.json]
"""
import glob
import json
import os
import sys
from datetime import date

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.join(REPO, "src", "value", "hypecore"))

from common.sec_data.layer3_builder import build_ticker_store, get_quarterly_series  # noqa: E402

FIELDS = {"revenue": "revenue", "net_income": "net_income", "operating_cash_flow": "operating_cash_flow"}


def quarters(store, field):
    out = []
    for e in get_quarterly_series(store, field):
        if e.get("val") is not None:
            out.append((e["end"], float(e["val"])))
    return sorted(out)


def rolling4(qs):
    return {qs[i][0]: sum(v for _, v in qs[i - 3:i + 1]) for i in range(3, len(qs))}


def span_days(qs, i):
    return (date.fromisoformat(qs[i][0]) - date.fromisoformat(qs[i - 3][0])).days


def main():
    rows = []
    n_tickers = 0
    for p in sorted(glob.glob(os.path.join(REPO, "common", "sec_data", "ttm", "*_ttm_series.json"))):
        t = os.path.basename(p).split("_ttm_series")[0]
        series = json.load(open(p, encoding="utf-8")).get("series") or []
        store = build_ticker_store(t)
        if not store:
            continue
        n_tickers += 1
        for f_ttm, f_l3 in FIELDS.items():
            qs = quarters(store, f_l3)
            r4 = rolling4(qs)
            idx = {e: i for i, (e, _) in enumerate(qs)}
            for s in series:
                node = (s.get("flow") or {}).get(f_ttm)
                if not node or node.get("val") is None:
                    continue
                end = s["ttm_end"]
                mine = r4.get(end)
                if mine is None:
                    rows.append({"t": t, "f": f_ttm, "end": end, "kind": "no_rolling", "ttm": node["val"]})
                    continue
                span = span_days(qs, idx[end]) if end in idx else None
                gap = span is not None and span > 300      # 直近4行が1年（約273日）を超えて離れている＝欠けた四半期を飛ばした
                rel = abs(mine - node["val"]) / max(abs(node["val"]), 1.0)
                if rel > 1e-9 or gap or node.get("missing"):
                    rows.append({"t": t, "f": f_ttm, "end": end, "kind": "diff" if rel > 1e-9 else "same_value_gap_or_missing",
                                 "rolling": mine, "ttm": node["val"], "rel": rel, "span_days": span,
                                 "quarters_used": node.get("quarters_used"), "missing": node.get("missing")})
    res = {"tickers": n_tickers, "rows": rows}
    out = sys.argv[sys.argv.index("--out") + 1] if "--out" in sys.argv else None
    if out:
        json.dump(res, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    by = {}
    for r in rows:
        by.setdefault(r["kind"], []).append(r)
    print("銘柄", n_tickers, {k: len(v) for k, v in by.items()})
    recent = [r for r in rows if r["end"] >= "2025-12-31"]
    print("直近（2025-12-31以降の期末）", len(recent), sorted({(r["t"]) for r in recent}))
    return res


if __name__ == "__main__":
    main()
