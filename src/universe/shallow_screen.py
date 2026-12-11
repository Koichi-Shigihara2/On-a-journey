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
from datetime import datetime, timedelta, timezone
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


def _own_pctl(cur, hist, min_n=12):
    """自分の過去の月末の値の中での現在値の位置（0〜100。低いほど自分の過去より割安）。母数が min_n 未満は None"""
    from common.sec_data.rotce import percentile_of
    hist = [v for v in hist if isinstance(v, (int, float)) and v > 0]
    if cur is None or cur <= 0 or len(hist) < min_n:
        return None
    return round(percentile_of(cur, hist), 1)


# 欠けの理由の種類（画面・要約にそのまま出す）
K_INVALID = "invalid"          # 計算できないのが正しい（TCE が負・赤字など）
K_NA = "na_industry"           # 業種として対象外（銀行・証券・保険の営業利益率・FCF）
K_UNAVAILABLE = "unavailable"  # 取れない（タグが無い・履歴が足りない）
KIND_LABELS = {K_INVALID: "計算できない（定義上）", K_NA: "業種として対象外", K_UNAVAILABLE: "取れない"}
# 銀行・証券・保険（SIC 6000〜6499）は営業利益率・FCF を使わない（common/sector_master.py の金融の SIC 範囲 6000〜6799 のうち、
# 不動産・REIT〔65xx・6798〕を除いたもの。銘柄名は書かない）
NO_OPERATING_METRICS_SIC = (6000, 6499)
MIN_OWN_HISTORY_MONTHS = 12
CF_LINES_MONTHS = 15              # cf_lines を追加で取るときの、申告の提出日の下限（直近15か月＝10-K 1本＋10-Q 3本ほど）
CF_LINES_LIMIT_PER_TICKER = 60    # 1銘柄あたりの要求の上限（1申告3要求）


def _miss(row, metric, kind, code, text):
    row.setdefault("missing", {})[metric] = {"kind": kind, "code": code, "text": text}


def _sic_int(sic):
    try:
        return int(sic) if sic is not None else None
    except (TypeError, ValueError):
        return None


def is_no_operating_metrics(sic) -> bool:
    n = _sic_int(sic)
    return n is not None and NO_OPERATING_METRICS_SIC[0] <= n <= NO_OPERATING_METRICS_SIC[1]


def compute_row(ticker: str, cik: str, tmp_data: str, sic=None, sic_desc=None) -> dict:
    """共通部品に通して1行にする。tmp_data に company_facts.json が置かれている前提。
    欠けた指標は row["missing"][指標] に種類（計算できない・業種として対象外・取れない）と理由を付ける"""
    from common import multiples as mu
    from common.dilution import first_report_end, share_count_change
    from common.sec_data import layer3_builder as l3
    from common.sec_data import rotce
    from common.sec_data.split_adjust import load_split_history
    from common.sec_data.ttm_calculator import calc_ttm_series

    row = {"ticker": ticker, "cik": cik, "status": "ok", "flags": [], "sic": _sic_int(sic), "sic_desc": sic_desc}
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
    undet = cur.get("undetermined")
    for k in ("per", "ev_sales", "p_tbv"):
        hv = [m.get(k) for m in hist if m.get("month") != "current"]
        row[f"{k}_own_pctl"] = _own_pctl(cur.get(k), hv, MIN_OWN_HISTORY_MONTHS)
    if undet:
        row["flags"].append(f"multiples:{undet}")
    if cur.get("shares_note"):
        row["flags"].append(f"shares:{cur['shares_note']}")
    ni, tce = cur.get("ttm_net_income"), cur.get("tce")
    if row["per"] is None:
        if undet:
            _miss(row, "per", K_UNAVAILABLE, undet, "株数または株価が取れない（" + undet + "）")
        elif ni is not None and ni <= 0:
            _miss(row, "per", K_INVALID, "net_income_nonpositive", "赤字（純利益が0以下）のため PER は定義できない")
        else:
            _miss(row, "per", K_UNAVAILABLE, "net_income_missing", "純利益が取れない")
    if row["ev_sales"] is None:
        _miss(row, "ev_sales", K_UNAVAILABLE, undet or "revenue_or_shares_missing", "売上または株数が取れない")
    for k, label in (("per", "PER"), ("ev_sales", "EV/売上"), ("p_tbv", "P/TBV")):
        if row[f"{k}_own_pctl"] is None:
            if row[k] is None:
                _miss(row, f"{k}_own_pctl", K_INVALID if k == "p_tbv" and tce is not None and tce <= 0 else K_UNAVAILABLE,
                      "base_missing", f"{label} が出ないため自分比も出ない")
            elif k in ("per", "ev_sales", "p_tbv"):
                _miss(row, f"{k}_own_pctl", K_UNAVAILABLE, "history_short", f"自分の過去の月が{MIN_OWN_HISTORY_MONTHS}か月未満")
    if row["p_tbv"] is None:
        if tce is not None and tce <= 0:
            _miss(row, "p_tbv", K_INVALID, "tce_nonpositive", "TCE（有形の自己資本）が0以下のため P/TBV は定義できない")
        elif undet:
            _miss(row, "p_tbv", K_UNAVAILABLE, undet, "株数または株価が取れない")
        else:
            _miss(row, "p_tbv", K_UNAVAILABLE, "tce_missing", "TCE の部品（純資産・無形資産）が取れない")
    rt = rotce.compute_ticker(ticker, store=store, prices=prices, splits=splits, company_facts=cf)
    rc = rt.get("current") or {}
    pc = rt.get("percentile") or {}
    row.update(rotce_ttm=_r(rc.get("rotce_ttm")), rotce_pctl=_r(pc.get("rotce"), 1), ptbv_pctl=_r(pc.get("ptbv"), 1),
               rotce_signal=pc.get("signal"))
    if rc.get("reason"):
        row["flags"].append(f"rotce:{rc['reason']}")
    why = rc.get("reason") or pc.get("reason")
    ROTCE_WHY = {
        rotce.R_TCE_NONPOSITIVE: (K_INVALID, "TCE（有形の自己資本）が0以下のため ROTCE は定義できない"),
        rotce.R_ROTCE_NONPOSITIVE: (K_INVALID, "ROTCE が0以下（赤字）"),
        rotce.R_COMPONENT_MISSING: (K_UNAVAILABLE, "TCE の部品（純資産・無形資産）が取れない"),
        rotce.R_EQUITY_MISSING: (K_UNAVAILABLE, "純資産が取れない"),
        rotce.R_INSUFFICIENT_QUARTERS: (K_UNAVAILABLE, "四半期の履歴が足りない（8期未満）"),
        rotce.R_SHARES_MISSING: (K_UNAVAILABLE, "株数が取れない"),
        rotce.R_PRICE_MISSING: (K_UNAVAILABLE, "株価が取れない"),
    }
    for m in ("rotce_ttm", "rotce_pctl"):
        if row[m] is None:
            kind, text = ROTCE_WHY.get(why, (K_UNAVAILABLE, "ROTCE の履歴が取れない"))
            _miss(row, m, kind, why or "rotce_none", text)
    # 成長率・利益率・FCF 利回りは割り算だけ（TTM の系列は約1年ずつ遡った点）
    rev0, rev1 = _flow(ttm, 0, "revenue"), _flow(ttm, 1, "revenue")
    row["revenue_ttm"] = _r(rev0, 0)
    row["revenue_growth_pct"] = _r((rev0 / rev1 - 1) * 100, 2) if rev0 and rev1 and rev1 > 0 else None
    if row["revenue_growth_pct"] is None:
        if rev0 is None or rev1 is None:
            _miss(row, "revenue_growth_pct", K_UNAVAILABLE, "revenue_missing", "売上（TTM または1年前）が取れない")
        else:
            _miss(row, "revenue_growth_pct", K_INVALID, "revenue_nonpositive", "売上が0以下のため成長率は定義できない")
    oi = _flow(ttm, 0, "operating_income")
    row["op_margin_pct"] = _r(oi / rev0 * 100, 2) if oi is not None and rev0 else None
    fcf = _flow(ttm, 0, "FCF")
    row["fcf_ttm"] = _r(fcf, 0)
    row["fcf_yield_pct"] = _r(fcf / cur["market_cap"] * 100, 2) if fcf is not None and cur.get("market_cap") else None
    na = is_no_operating_metrics(sic)
    na_text = f"銀行・証券・保険（SIC {sic}）は営業利益率・FCF を使わない"
    if row["op_margin_pct"] is None:
        if na:
            _miss(row, "op_margin_pct", K_NA, "financial_sic", na_text)
        elif oi is None:
            _miss(row, "op_margin_pct", K_UNAVAILABLE, "operating_income_missing", "営業利益が取れない（タグが無い）")
        else:
            _miss(row, "op_margin_pct", K_UNAVAILABLE, "revenue_missing", "売上が取れない")
    if row["fcf_yield_pct"] is None:
        if na:
            _miss(row, "fcf_yield_pct", K_NA, "financial_sic", na_text)
        elif fcf is None:
            _miss(row, "fcf_yield_pct", K_UNAVAILABLE, "fcf_missing", "営業CF または CapEx のタグが取れない")
        else:
            _miss(row, "fcf_yield_pct", K_UNAVAILABLE, "market_cap_missing", "時価総額が出ない（株数）")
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
    if row["dilution_annual_pct"] is None:
        _miss(row, "dilution_annual_pct", K_UNAVAILABLE, "shares_history_short", "希薄化後株数の四半期の履歴が足りない")
    if not prices:
        row["flags"].append("price_missing")
    return row


class _Counter:
    """cf_lines の追加取得の測定（件数・要求数・秒）"""
    def __init__(self):
        self.tried = self.filled = self.requests = 0
        self.seconds = 0.0


def _make_fetcher(data_dir):
    """SECFetcher に、submissions の SIC（業種）を控える処理だけを足したもの（追加の要求は無い）"""
    from common.sec_data.fetcher import SECFetcher

    class _SicFetcher(SECFetcher):
        sic = None
        sic_desc = None

        def _get(self, url, timeout=0):
            r = super()._get(url, timeout)
            if "/submissions/CIK" in url and "-submissions-" not in url:
                try:
                    j = r.json()
                    if isinstance(j, dict) and "sic" in j:
                        self.sic, self.sic_desc = j.get("sic"), j.get("sicDescription")
                except Exception:  # noqa: BLE001
                    pass
            return r
    return _SicFetcher(data_dir=data_dir)


@contextlib.contextmanager
def _cf_lines_in(tmp_data, from_filed):
    """cf_lines・bs_lines の読み先を一時フォルダにし、取る申告を提出日 from_filed 以降に絞る（共通部品の定数を一時的に替えるだけ）"""
    import functools
    from common.sec_data import bs_lines, cf_lines
    saved = (cf_lines.FROM_FILED, cf_lines.fill_layer3_capex, bs_lines.fill_layer3_bs, bs_lines.prefer_face_debt)
    cf_lines.FROM_FILED = from_filed
    cf_lines.fill_layer3_capex = functools.partial(saved[1], data_dir=tmp_data)
    bs_lines.fill_layer3_bs = functools.partial(saved[2], data_dir=tmp_data)
    bs_lines.prefer_face_debt = functools.partial(saved[3], data_dir=tmp_data)
    try:
        yield
    finally:
        cf_lines.FROM_FILED, cf_lines.fill_layer3_capex, bs_lines.fill_layer3_bs, bs_lines.prefer_face_debt = saved


def _one(fetcher, t: str, cik, tmp_data: str, cf=None) -> dict:
    """1銘柄: 取得 → 共通部品。失敗しても止めず、理由コードつきの行を返す。
    cf = {"counter": _Counter, "from_filed": "YYYY-MM-DD"} を渡すと、FCF が出ない（金融でない）銘柄だけ
    cf_lines（申告のCF計算書の行）を追加で取って計算し直す"""
    if not cik:
        return {"ticker": t, "status": "failed", "reason": R_NO_CIK, "flags": []}
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            fetcher.sic = fetcher.sic_desc = None if hasattr(fetcher, "sic") else None
            raw = fetcher.fetch_company_facts(t, force_refresh=True)
            if not raw:
                return {"ticker": t, "cik": cik, "status": "failed", "reason": R_FETCH, "flags": []}
            if not (raw.get("facts") or {}).get("us-gaap"):
                return {"ticker": t, "cik": cik, "status": "excluded", "reason": R_NO_ANNUAL_10K, "flags": []}
            sic, desc = getattr(fetcher, "sic", None), getattr(fetcher, "sic_desc", None)
            row = compute_row(t, cik, tmp_data, sic, desc)
            if cf and row["status"] == "ok" and row.get("fcf_yield_pct") is None and not is_no_operating_metrics(sic):
                from common.sec_data import cf_lines
                c = cf["counter"]
                c.tried += 1
                t0 = time.time()
                with _cf_lines_in(tmp_data, cf["from_filed"]):
                    budget = cf_lines.Budget(cf.get("limit", 60))
                    cf_lines.fetch_new_filings(t, int(raw.get("cik") or cik), raw, data_dir=tmp_data, budget=budget)
                    row2 = compute_row(t, cik, tmp_data, sic, desc)
                c.requests += budget.used
                c.seconds += time.time() - t0
                if row2.get("fcf_yield_pct") is not None:
                    c.filled += 1
                    row2["flags"].append("fcf:from_cf_lines")
                    row = row2
            return row
    except Exception as e:  # noqa: BLE001  1銘柄の失敗で止めない（直さず理由を残す）
        return {"ticker": t, "cik": cik, "status": "failed", "reason": f"{R_ERROR}:{type(e).__name__}:{str(e)[:80]}", "flags": []}


def missing_counts(rows) -> dict:
    """指標ごと・理由ごとの欠けの件数 {指標: {"種類:コード": 件数}}"""
    out = {}
    for r in rows:
        for m, v in (r.get("missing") or {}).items():
            d = out.setdefault(m, {})
            k = f"{v['kind']}:{v['code']}"
            d[k] = d.get(k, 0) + 1
    return out


def run(tickers=None, limit=None, fingerprint=True, out_dir=OUT_DIR, universe_path=UNIVERSE_PATH, fetcher_factory=None,
        cf_lines_on=False):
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
    counter = _Counter()
    cf = {"counter": counter, "limit": CF_LINES_LIMIT_PER_TICKER,
          "from_filed": (datetime.now(timezone.utc) - timedelta(days=CF_LINES_MONTHS * 31)).strftime("%Y-%m-%d")} if cf_lines_on else None
    try:
        fetcher = (fetcher_factory or _make_fetcher)(data_dir=tmp_data)
        cik_map = _cik_map()
        fetcher.cik_cache.update({t: c for t, c in cik_map.items()})
        for i, t in enumerate(targets, 1):
            cik = cik_map.get(t) or cik_map.get(t.replace(".", "-"))
            row = _one(fetcher, t, cik, tmp_data, cf)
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
    unchanged = (fp0 == fp1) if fingerprint else None
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ok = sum(1 for r in rows if r["status"] == "ok")
    sp = out_dir / SUMMARY_NAME
    if unchanged is not False:       # 深い段の出力が変わっていたら、要約は書かない（公開しない）
        summary = {"generated_at": now, "index": "S&P500", "n": len(rows), "kind_labels": KIND_LABELS,
                   "note": "浅い段。判定（BUY 等）は出さない。異常値は直さず flags に印。IV・funda は昇格後の深い段で見る", "rows": rows}
        sp.write_text(json.dumps(summary, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    runinfo = {"generated_at": now, "elapsed_sec": round(time.time() - t0), "constituents": len(uni),
               "deep_skipped": sum(1 for u in uni if u["tier"] == "deep"), "targets": len(targets), "ok": ok,
               "failed": len(rows) - ok, "failures": failed, "sec_requests": requests,
               "summary_bytes": sp.stat().st_size if sp.exists() else None,
               "missing_counts": missing_counts(rows),
               "cf_lines": ({"tried": counter.tried, "filled": counter.filled, "requests": counter.requests,
                             "seconds": round(counter.seconds), "from_filed": cf["from_filed"]} if cf else None),
               "deep_fingerprint_before": fp0, "deep_fingerprint_after": fp1, "deep_unchanged": unchanged}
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
    ap.add_argument("--cf-lines", action="store_true", help="FCF が出ない銘柄だけ cf_lines（申告のCF計算書の行）を追加で取る")
    ap.add_argument("--out-dir", default=str(OUT_DIR))
    a = ap.parse_args(argv)
    info = run(a.tickers, a.limit, fingerprint=not a.skip_fingerprint, out_dir=a.out_dir, cf_lines_on=a.cf_lines)
    print(json.dumps({k: v for k, v in info.items() if k != "failures"}, ensure_ascii=False, indent=1))
    for f in info["failures"]:
        print("  失敗/除外:", f)
    return 0 if info["deep_unchanged"] in (True, None) else 1


if __name__ == "__main__":
    sys.exit(main())
