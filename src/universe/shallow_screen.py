#!/usr/bin/env python3
"""浅い段（広く浅く見る段）のスクリーン（[[UNIVERSE-TWO-TIER-1]]、docs/architecture/UNIVERSE_TWO_TIER_STEP0.md）。

決定（Koichi、2026-12-11）:
- 銘柄ごとのデータをリポジトリに残さない。毎回 SEC の company_facts を取り直し、一時フォルダで共通部品
  （Layer3・TTM・倍率・ROTCE・希薄化）に通し、残すのは画面用の要約1ファイルと構成銘柄の一覧・実行の要約だけ
- 浅い段専用の計算は作らない（倍率=common/multiples.py、ROTCE=common/sec_data/rotce.py、株数の変化=common/dilution.py、
  Layer3=layer3_builder、TTM=ttm_calculator）。ここにあるのは、それらの結果を取り出して並べる処理と、成長率・利益率・FCF
  利回りの割り算だけ（tests/test_shallow_screen.py が検査する）
- 異常値は直さず印を付けて載せる（浅い段にバグ0は適用しない）。取れなかった銘柄は理由つきで一覧に残す
- 深い段（config/cik_lookup.csv の active・provisioning・candidate）は計算しない。実行の前後で深い段の出力のハッシュが
  同じことを確かめて要約に書く

使い方: python src/universe/shallow_screen.py [--tickers A B] [--limit N] [--skip-fingerprint]
"""
import argparse
import contextlib
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

UNIVERSE_PATH = REPO / "config" / "universe_shallow.json"
OUT_DIR = REPO / "docs" / "value-monitor" / "universe_screen" / "data"
SUMMARY_NAME = "shallow_summary.json"
RUN_NAME = "shallow_run.json"
SP500_CACHE = REPO / "common" / "market_data" / "_sp500_constituents_cache.json"
DEEP_STATUSES = ("active", "provisioning", "candidate")

# 失敗・除外の理由コード（画面・要約にそのまま出す）
R_NO_CIK = "cik_not_found"
R_FETCH = "company_facts_fetch_failed"
R_NO_ANNUAL_10K = "no_annual_10k_data"
R_STORE = "layer3_failed"
R_ERROR = "error"


def deep_tickers(path=None) -> set:
    """深い段 = cik_lookup.csv の active・provisioning・candidate（読み方は共通の get_all_rows。csv を直接パースしない）"""
    from common.sec_data.tickers import get_all_rows
    return {r["ticker"].strip().upper() for r in get_all_rows(path) if (r.get("status") or "").strip() in DEEP_STATUSES}


def sp500_list(path=SP500_CACHE) -> list:
    return json.load(open(path, encoding="utf-8"))["tickers"]


def build_universe(sp500: list, deep: set) -> list:
    """構成銘柄の一覧。深い段の銘柄は tier=deep（計算しない）、ほかは tier=shallow。二つは重ならない"""
    rows = []
    for t in sorted(set(x.upper() for x in sp500)):
        rows.append({"ticker": t, "index": "S&P500", "tier": "deep" if t in deep else "shallow"})
    return rows


def deep_fingerprint(tickers, repo=REPO) -> str:
    """深い段の出力（SECの生データ・導出物・倍率・ROTCE・TANUKIの銘柄別の出力）の内容のハッシュ。
    浅い段の実行の前後で同じでなければならない（深い段を読むだけで書かない）"""
    h = hashlib.md5()
    for t in sorted(tickers):
        roots = [repo / "common/sec_data/data" / t, repo / "docs/value-monitor/tanuki_valuation/data" / t,
                 repo / f"common/sec_data/ttm/{t}_ttm_series.json",
                 repo / f"common/sec_data/normalized/{t}_quarterly_normalized.json",
                 repo / f"docs/common/multiples/{t}.json", repo / f"docs/common/sec_data/rotce/{t}.json"]
        for r in roots:
            files = [r] if r.is_file() else sorted(p for p in r.rglob("*") if p.is_file()) if r.is_dir() else []
            for p in files:
                h.update(str(p.relative_to(repo)).encode())
                with open(p, "rb") as f:
                    for chunk in iter(lambda: f.read(1 << 20), b""):
                        h.update(chunk)
    return h.hexdigest()


def _r(v, n=4):
    return None if v is None else round(float(v), n)


def _flow(series, idx, field):
    try:
        v = series[idx]["flow"][field]
        return v.get("val") if isinstance(v, dict) else v
    except (IndexError, KeyError, TypeError):
        return None


def _own_pctl(cur, hist):
    """自分の過去の月末の値の中での現在値の位置（0〜100。低いほど自分の過去より割安）。母数が12未満は None"""
    from common.sec_data.rotce import percentile_of
    hist = [v for v in hist if isinstance(v, (int, float)) and v > 0]
    if cur is None or cur <= 0 or len(hist) < 12:
        return None
    return round(percentile_of(cur, hist), 1)


def compute_row(ticker: str, cik: str, tmp_data: str) -> dict:
    """共通部品に通して1行にする。tmp_data に company_facts.json が置かれている前提"""
    from common import multiples as mu
    from common.dilution import first_report_end, share_count_change
    from common.sec_data import layer3_builder as l3
    from common.sec_data import rotce
    from common.sec_data.split_adjust import load_split_history
    from common.sec_data.ttm_calculator import calc_ttm_series

    row = {"ticker": ticker, "cik": cik, "status": "ok", "flags": []}
    cf = l3.load_company_facts(ticker)
    row["name"] = (cf or {}).get("entityName")
    store = l3.build_ticker_store(ticker)
    if store is None:
        return {**row, "status": "failed", "reason": R_STORE}
    ttm = calc_ttm_series(ticker, store)
    prices = mu._daily_rows(ticker)
    splits = load_split_history().get(ticker, [])
    months = mu.month_ends(mu._daily_rows(mu.CALENDAR_SYMBOL))
    out = mu.compute(ticker, store, prices, months, splits, mu._tce_fn(ticker, store), mu.load_ledger(), [],
                     current=prices[-1]["date"] if prices else None, company_facts=cf)
    cur = out.get("current") or {}
    hist = out.get("months") or []
    row.update(price=_r(cur.get("price")), price_date=cur.get("price_date"), market_cap=_r(cur.get("market_cap"), 0),
               ttm_end=cur.get("ttm_end"), shares_source=cur.get("shares_source"),
               per=_r(cur.get("per")), ev_sales=_r(cur.get("ev_sales")), ev_gross_profit=_r(cur.get("ev_gross_profit")),
               pe_5y_avg_earnings=_r(cur.get("pe_5y_avg_earnings")), p_tbv=_r(cur.get("p_tbv")))
    for k in ("per", "ev_sales", "p_tbv"):
        row[f"{k}_own_pctl"] = _own_pctl(cur.get(k), [m.get(k) for m in hist if m.get("month") != "current"])
    if cur.get("undetermined"):
        row["flags"].append(f"multiples:{cur['undetermined']}")
    if cur.get("shares_note"):
        row["flags"].append(f"shares:{cur['shares_note']}")
    rt = rotce.compute_ticker(ticker, store=store, prices=prices, splits=splits, company_facts=cf)
    rc = rt.get("current") or {}
    pc = rt.get("percentile") or {}
    row.update(rotce_ttm=_r(rc.get("rotce_ttm")), rotce_pctl=_r(pc.get("rotce"), 1), ptbv_pctl=_r(pc.get("ptbv"), 1),
               rotce_signal=pc.get("signal"))
    if rc.get("reason"):
        row["flags"].append(f"rotce:{rc['reason']}")
    # 成長率・利益率・FCF 利回りは割り算だけ（TTM の系列は約1年ずつ遡った点）
    rev0, rev1 = _flow(ttm, 0, "revenue"), _flow(ttm, 1, "revenue")
    row["revenue_ttm"] = _r(rev0, 0)
    row["revenue_growth_pct"] = _r((rev0 / rev1 - 1) * 100, 2) if rev0 and rev1 and rev1 > 0 else None
    oi = _flow(ttm, 0, "operating_income")
    row["op_margin_pct"] = _r(oi / rev0 * 100, 2) if oi is not None and rev0 else None
    fcf = _flow(ttm, 0, "FCF")
    row["fcf_ttm"] = _r(fcf, 0)
    row["fcf_yield_pct"] = _r(fcf / cur["market_cap"] * 100, 2) if fcf is not None and cur.get("market_cap") else None
    # 株数の変化（common/dilution.py）
    try:
        q = [(e["end"], e["val"]) for e in l3.get_quarterly_series(store, "shares_diluted") if e.get("val")]
        sc = share_count_change(q, splits, None, first_report_period_end=first_report_end(ticker, data_dir=tmp_data))
        row["dilution_annual_pct"] = _r(sc["cagr_pct"], 2) if sc else None
        if sc and sc.get("split_suspect"):
            row["flags"].append("dilution:split_suspect")
    except Exception as e:  # noqa: BLE001  異常は直さず印
        row["dilution_annual_pct"] = None
        row["flags"].append(f"dilution:{type(e).__name__}")
    if not prices:
        row["flags"].append("price_missing")
    return row


def _one(fetcher, t: str, cik, tmp_data: str) -> dict:
    """1銘柄: 取得 → 共通部品。失敗しても止めず、理由コードつきの行を返す"""
    if not cik:
        return {"ticker": t, "status": "failed", "reason": R_NO_CIK, "flags": []}
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            raw = fetcher.fetch_company_facts(t, force_refresh=True)
            if not raw:
                return {"ticker": t, "cik": cik, "status": "failed", "reason": R_FETCH, "flags": []}
            if not (raw.get("facts") or {}).get("us-gaap"):
                return {"ticker": t, "cik": cik, "status": "excluded", "reason": R_NO_ANNUAL_10K, "flags": []}
            return compute_row(t, cik, tmp_data)
    except Exception as e:  # noqa: BLE001  1銘柄の失敗で止めない（直さず理由を残す）
        return {"ticker": t, "cik": cik, "status": "failed", "reason": f"{R_ERROR}:{type(e).__name__}:{str(e)[:80]}", "flags": []}


def run(tickers=None, limit=None, fingerprint=True, out_dir=OUT_DIR, universe_path=UNIVERSE_PATH, fetcher_factory=None):
    from common.sec_data import layer3_builder as l3
    deep = deep_tickers()
    uni = build_universe(sp500_list(), deep)
    targets = [u["ticker"] for u in uni if u["tier"] == "shallow"]
    if tickers:
        targets = [t for t in targets if t in {x.upper() for x in tickers}]
    if limit:
        targets = targets[:limit]
    assert not (set(targets) & deep), "浅い段の対象に深い段の銘柄が入っている"
    t0 = time.time()
    fp0 = deep_fingerprint(deep) if fingerprint else None
    tmp = tempfile.mkdtemp(prefix="shallow_")
    tmp_data = os.path.join(tmp, "data")
    os.makedirs(tmp_data)
    old_dir = l3.DATA_DIR
    l3.DATA_DIR = tmp_data           # Layer3 が company_facts を読む場所を一時フォルダにする（リポジトリには書かない）
    rows, failed, requests = [], [], 0
    try:
        if fetcher_factory is None:
            from common.sec_data.fetcher import SECFetcher
            fetcher_factory = SECFetcher
        fetcher = fetcher_factory(data_dir=tmp_data)
        cik_map = _cik_map()
        fetcher.cik_cache.update({t: c for t, c in cik_map.items()})
        for i, t in enumerate(targets, 1):
            cik = cik_map.get(t) or cik_map.get(t.replace(".", "-"))
            row = _one(fetcher, t, cik, tmp_data)
            if row["status"] != "ok":
                failed.append({"ticker": t, "reason": row.get("reason")})
            rows.append(row)
            shutil.rmtree(os.path.join(tmp_data, t), ignore_errors=True)   # 銘柄ごとのデータは残さない
            if i % 25 == 0:
                print(f"  {i}/{len(targets)} 件（{round(time.time() - t0)}秒）", flush=True)
        requests = getattr(fetcher, "request_count", 0)
    finally:
        l3.DATA_DIR = old_dir
        shutil.rmtree(tmp, ignore_errors=True)
    fp1 = deep_fingerprint(deep) if fingerprint else None
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = {"generated_at": now, "index": "S&P500", "n": len(rows),
               "note": "浅い段。判定（BUY 等）は出さない。異常値は直さず flags に印。IV・funda は昇格後の深い段で見る", "rows": rows}
    sp = out_dir / SUMMARY_NAME
    sp.write_text(json.dumps(summary, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    ok = sum(1 for r in rows if r["status"] == "ok")
    runinfo = {"generated_at": now, "elapsed_sec": round(time.time() - t0), "constituents": len(uni),
               "deep_skipped": sum(1 for u in uni if u["tier"] == "deep"), "targets": len(targets), "ok": ok,
               "failed": len(rows) - ok, "failures": failed, "sec_requests": requests,
               "summary_bytes": sp.stat().st_size,
               "deep_fingerprint_before": fp0, "deep_fingerprint_after": fp1,
               "deep_unchanged": (fp0 == fp1) if fingerprint else None}
    (out_dir / RUN_NAME).write_text(json.dumps(runinfo, ensure_ascii=False, indent=1), encoding="utf-8")
    Path(universe_path).write_text(json.dumps({"generated_at": now, "constituents": uni}, ensure_ascii=False, indent=1), encoding="utf-8")
    return runinfo


def _cik_map() -> dict:
    from common.external_api import sec_get
    d = sec_get("https://www.sec.gov/files/company_tickers.json", "浅い段 CIK", expect_json=True).json()
    return {v["ticker"].upper(): str(v["cik_str"]).zfill(10) for v in d.values()}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers", nargs="*")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--skip-fingerprint", action="store_true")
    a = ap.parse_args(argv)
    info = run(a.tickers, a.limit, fingerprint=not a.skip_fingerprint)
    print(json.dumps({k: v for k, v in info.items() if k != "failures"}, ensure_ascii=False, indent=1))
    for f in info["failures"]:
        print("  失敗/除外:", f)
    return 0 if info["deep_unchanged"] in (True, None) else 1


if __name__ == "__main__":
    sys.exit(main())
