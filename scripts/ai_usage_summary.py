"""Grok の使用量の記録（common/ai_usage/{YYYY-MM}/{ワークフロー名}.jsonl）の集計。
使い方: python scripts/ai_usage_summary.py [--since 2026-12-18T00:00:00Z] [--label 前方一致]
出力: 呼び出し回数・トークン・費用（USD）の合計と、ワークフローごと・label の先頭の語ごとの内訳。
行の形は2つ: 呼び出しごとの行（2026-12-23 まで。label・prompt_tokens…）と、プロセスごとの合計の行（2026-12-24 から。labels に label ごとの
calls・prompt_tokens・completion_tokens・cost_usd）。どちらも同じ形の行にそろえて数える。"""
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
                    wf = os.path.splitext(os.path.basename(path))[0]
                    for r in expand(json.loads(line)):
                        if r["ts"] >= since and r["label"].startswith(prefix):
                            rows.append({**r, "workflow": wf})
    return rows


def expand(r):
    """プロセスごとの合計の行（labels がある）を label ごとの行にほどく。呼び出しごとの行はそのまま（calls は 1）。"""
    if "labels" not in r:
        return [{**r, "calls": 1}]
    return [{"ts": r["ts"], "label": lb, **v} for lb, v in r["labels"].items()]


def summarize(rows):
    total = {"calls": sum(r.get("calls", 1) for r in rows), "prompt": sum(r.get("prompt_tokens") or 0 for r in rows),
             "completion": sum(r.get("completion_tokens") or 0 for r in rows), "cost_usd": round(sum(r.get("cost_usd") or 0 for r in rows), 4)}
    by = collections.defaultdict(lambda: [0, 0.0])
    for r in rows:
        k = r.get("workflow", "") + " / " + (r["label"].split()[0] if r["label"] else "")
        by[k][0] += r.get("calls", 1)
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
