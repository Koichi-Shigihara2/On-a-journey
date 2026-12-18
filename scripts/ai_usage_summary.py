"""Grok の使用量の記録（common/ai_usage/{YYYY-MM}/{ワークフロー名}.jsonl）の集計。
使い方: python scripts/ai_usage_summary.py [--since 2026-12-18T00:00:00Z] [--label 前方一致]
出力: 呼び出し回数・トークン・費用（USD）の合計と、ワークフローごと・label の先頭の語ごとの内訳。"""
import collections
import glob
import json
import os
import sys

DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "common", "ai_usage")


def load(since="", prefix="", directory=DIR):
    rows = []
    for path in sorted(glob.glob(os.path.join(directory, "*", "*.jsonl"))):
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    r = json.loads(line)
                    if r["ts"] >= since and r["label"].startswith(prefix):
                        rows.append({**r, "workflow": os.path.splitext(os.path.basename(path))[0]})
    return rows


def summarize(rows):
    total = {"calls": len(rows), "prompt": sum(r.get("prompt_tokens") or 0 for r in rows),
             "completion": sum(r.get("completion_tokens") or 0 for r in rows), "cost_usd": round(sum(r.get("cost_usd") or 0 for r in rows), 4)}
    by = collections.defaultdict(lambda: [0, 0.0])
    for r in rows:
        k = r.get("workflow", "") + " / " + (r["label"].split()[0] if r["label"] else "")
        by[k][0] += 1
        by[k][1] += r.get("cost_usd") or 0
    return total, {k: (n, round(c, 4)) for k, (n, c) in sorted(by.items())}


if __name__ == "__main__":
    a = sys.argv[1:]
    since = a[a.index("--since") + 1] if "--since" in a else ""
    prefix = a[a.index("--label") + 1] if "--label" in a else ""
    t, by = summarize(load(since, prefix))
    print(json.dumps(t, ensure_ascii=False))
    for k, v in by.items():
        print(f"  {k}: {v[0]}回 ${v[1]}")
