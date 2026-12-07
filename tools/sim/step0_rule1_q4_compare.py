"""規則1（Q4 の逆算）・規則2（提出日の選び方）の読み取りの試算（DUPLICATE-RULES-ZERO-EPIC-1 段4 の STEP 0、2026-12-02）。

EPS ANALYZER は自分で四半期を作る（`extract_key_facts.py` が Q4 を年次−Q1〜Q3 で逆算・提出日の選び方も独自）。
その純利益（`quarterly.json` の `gaap_net_income`）を、Layer3 の四半期系列（`q4_implied.py` の Q4・`first_val` の選び方）の
`net_income` と、全銘柄・全期末で比べる。本番のコード・データは書き換えない（読むだけ）。

使い方: python tools/sim/step0_rule1_q4_compare.py [--out FILE.json] [--since 2023-01-01 | --all]
  --all: 比べる期間を全期間にする（--since を無視。段4a の古い期の分類用）
"""
import glob
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)

from common.sec_data.layer3_builder import build_ticker_store, get_quarterly_series  # noqa: E402


def main():
    since = sys.argv[sys.argv.index("--since") + 1] if "--since" in sys.argv else "2023-01-01"
    if "--all" in sys.argv:
        since = "0000-00-00"
    rows, n_cmp, n_t = [], 0, 0
    for p in sorted(glob.glob(os.path.join(REPO, "docs", "value-monitor", "adjusted_eps_analyzer", "data", "*", "quarterly.json"))):
        t = os.path.basename(os.path.dirname(p))
        store = build_ticker_store(t)
        if not store:
            continue
        n_t += 1
        l3 = {e["end"]: e for e in get_quarterly_series(store, "net_income") if e.get("val") is not None}
        for q in json.load(open(p, encoding="utf-8")).get("quarters") or []:
            end = q.get("period_end")
            if not end or end < since or q.get("gaap_net_income") is None:
                continue
            e = l3.get(end)
            if e is None:
                rows.append({"t": t, "end": end, "kind": "no_layer3_quarter", "eps": q["gaap_net_income"], "quarter": q.get("quarter")})
                continue
            n_cmp += 1
            a, b = float(q["gaap_net_income"]), float(e["val"])
            rel = abs(a - b) / max(abs(b), 1.0)
            if rel > 1e-4:
                rows.append({"t": t, "end": end, "kind": "diff", "eps": a, "layer3": b, "rel": rel, "quarter": q.get("quarter"),
                             "layer3_implied": bool(e.get("is_implied")), "layer3_fp": e.get("fp"),
                             "q4_basis": e.get(("q4_basis")), "first_val": e.get("first_val")})
    out = sys.argv[sys.argv.index("--out") + 1] if "--out" in sys.argv else None
    res = {"tickers": n_t, "compared": n_cmp, "rows": rows}
    if out:
        json.dump(res, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    d = [r for r in rows if r["kind"] == "diff"]
    print("銘柄", n_t, "比べた四半期", n_cmp, "差あり", len(d), "Layer3に無い", sum(1 for r in rows if r["kind"] == "no_layer3_quarter"))
    print("差ありのうち Q4（EPS側 quarter=4）", sum(1 for r in d if r["quarter"] == 4), "／Layer3 が逆算の期", sum(1 for r in d if r["layer3_implied"]))
    return res


if __name__ == "__main__":
    main()
