"""営業CFに売却・分社した事業（非継続事業）が含まれる FCF の点の判定（[[ANNUAL-BASIS-GENERATION-1]]）。

営業CFは売上と違い、会社が組み替えない場合がある（WDC・APP・JNJ・SNPS）。投資CF・営業CFに非継続事業の行が無い申告では、
営業CFは売却・分社の事業を含む総額のまま。含む分の営業CFは開示されないので値は直せない。含む割合が THRESHOLD 以上の点は
TANUKI VALUATION の FCF の計算から外し（案1、2026-12-28）、外した点と割合を画面と report に出す。

規則（この1か所。印と除外の両方がこのモジュールを使う）:
  1. 非継続事業の純損益があり、同じ申告に非継続事業の営業CF・投資CFの行が無い期（common/sec_data/ocf_basis.py と同じ見方。
     行があれば営業CFは継続事業の値なので対象外）。同じ期は最新の申告の値を採る（組み替えで 0 に直された期は対象外）
  2. FCF の点ごとに、点の窓〔点の日付の365日前〜点の日付〕と重なる非継続事業の期を日数で按分して測る。
     重ならない期は対象にしない（DELL: 窓の始まりが分社の翌日）
  3. 大きさ＝非継続事業の売上 ÷（連結の売上＋非継続事業の売上）。非継続事業の売上は次の順で採る
       (1) XBRL の非継続事業の売上のタグ
       (2) 同じ期の連結売上の「最初の申告の値 − 最新の申告の値」（同じタグで比べ、減っているときだけ。1. の期にだけ使う）
     どちらも無いときだけ、非継続事業の純損益 ÷ 営業CF〔絶対値。売却益・売却損のタグ
     DiscontinuedOperationGainLossOnDisposalOfDiscontinuedOperationNetOfTax が有れば純損益から除く。税引後の値が無ければ除けない〕
  4. THRESHOLD（5%）以上の点が対象
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "common" / "sec_data" / "data"

THRESHOLD = 0.05                       # この割合以上の点は印を出し、計算から外す（2026-12-26・28 Koichi 決定）
WINDOW_DAYS = 365
NI_TAGS = ("IncomeLossFromDiscontinuedOperationsNetOfTax", "IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity")
DISC_CF_TAGS = (   # ocf_basis.DISC_INVESTING_TAGS に営業CFの行を足した、非継続事業のキャッシュフローの行
    "CashProvidedByUsedInOperatingActivitiesDiscontinuedOperations",
    "NetCashProvidedByUsedInOperatingActivitiesDiscontinuedOperations",
    "CashProvidedByUsedInInvestingActivitiesDiscontinuedOperations",
    "NetCashProvidedByUsedInInvestingActivitiesDiscontinuedOperations",
    "CashProvidedByUsedInDiscontinuedOperationsInvestingActivities",
    "CashProvidedByUsedInDiscontinuedOperationsOperatingActivities",
)
DISC_REVENUE_TAGS = ("DisposalGroupIncludingDiscontinuedOperationRevenue", "DiscontinuedOperationRevenueFromDiscontinuedOperationDuringPhaseOutPeriod")
REVENUE_TAGS = ("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet")
OCF_TAG = "NetCashProvidedByUsedInOperatingActivities"
GAIN_NET_TAG = "DiscontinuedOperationGainLossOnDisposalOfDiscontinuedOperationNetOfTax"
FORMS = ("10-K", "10-Q")


def _d(s: str) -> date:
    return date.fromisoformat(s[:10])


def _facts(us_gaap: dict, tags) -> list:
    out = []
    for t in tags:
        out += [e for e in (us_gaap.get(t, {}).get("units", {}).get("USD") or []) if e.get("start") and e.get("form") in FORMS]
    return out


def _latest(facts: list) -> dict:
    """(start, end) ごとに申告日が最新のファクト"""
    out: dict = {}
    for e in facts:
        k = (e["start"], e["end"])
        if k not in out or e["filed"] > out[k]["filed"]:
            out[k] = e
    return out


def _first_tag_latest(us_gaap: dict, tags) -> dict:
    """タグの優先順に期ごとの最新の値（先のタグにある期は後のタグで置き換えない）"""
    out: dict = {}
    for t in tags:
        for k, e in _latest(_facts(us_gaap, (t,))).items():
            out.setdefault(k, e)
    return out


def _overlap(ps: str, pe: str, ws: date, we: date) -> float:
    """期 [ps, pe] と窓 (ws, we] の重なりの割合（期の日数に対する）。重ならなければ 0"""
    a, b = _d(ps), _d(pe)
    days = (b - a).days + 1
    lo, hi = max(a, ws + timedelta(days=1)), min(b, we)
    return max(0, (hi - lo).days + 1) / days if days > 0 else 0.0


def _restated_revenue(us_gaap: dict, period: tuple) -> tuple | None:
    """同じ期の連結売上の最初の申告と最新の申告の差（タグの優先順で、最初に「減った」タグ）。(差, 最新の値, タグ) か None"""
    for t in REVENUE_TAGS:
        fs = sorted((f for f in _facts(us_gaap, (t,)) if (f["start"], f["end"]) == period), key=lambda f: f["filed"])
        if fs and fs[0]["val"] > fs[-1]["val"] > 0:
            return fs[0]["val"] - fs[-1]["val"], fs[-1]["val"], t
    return None


def disc_periods(company_facts: dict) -> list:
    """非継続事業の期のリスト（計算に使う点との重なりは見ない）。営業CF・投資CFの非継続事業の行がある申告の期は含めない"""
    us = ((company_facts or {}).get("facts") or {}).get("us-gaap") or {}
    cf_accn = {e.get("accn") for e in _facts(us, DISC_CF_TAGS)}
    ni_all = {k: e for k, e in _first_tag_latest(us, NI_TAGS).items() if e["end"] >= "2020-01-01"}
    # 年次の期（10-K）に含まれる四半期・累計の期は数えない（年次の最新の値が正。組み替えで 0 に直された年の古い累計を拾わない）
    annual = [k for k, e in ni_all.items() if e["form"] == "10-K" and 340 <= (_d(k[1]) - _d(k[0])).days <= 380]
    ni = {k: e for k, e in ni_all.items()
          if e["val"] and e.get("accn") not in cf_accn
          and not (k not in annual and any(a[0] <= k[0] and k[1] <= a[1] for a in annual))}
    if not ni:
        return []
    disc_rev = _first_tag_latest(us, DISC_REVENUE_TAGS)
    gain = _first_tag_latest(us, (GAIN_NET_TAG,))
    out = []
    for (s, e_), f in sorted(ni.items()):
        rev, src, continuing = None, None, None
        if (s, e_) in disc_rev:
            rev, src = disc_rev[(s, e_)]["val"], "XBRL " + DISC_REVENUE_TAGS[0]
        else:
            r = _restated_revenue(us, (s, e_))
            if r:
                rev, continuing, src = r[0], r[1], "連結売上の最初の申告と最新の申告の差（" + r[2] + "）"
        g = gain.get((s, e_))
        # 活動していた終わり: 同じ年の10-Qの累計の値が年次と同じ（1%以内）になる最初の四半期の末（分離・売却の後は値が動かない）。
        # 無ければ期末。売上・純損益はこの日までの日数で按分する
        same = [k2[1] for k2, f2 in ni_all.items() if k2[0] == s and k2[1] < e_ and f2["form"] == "10-Q"
                and abs(f2["val"] - f["val"]) <= 0.01 * abs(f["val"])]
        active_end = min(same) if same else e_
        out.append({"start": s, "end": e_, "active_end": active_end, "net_income": f["val"], "net_income_ex_gain": f["val"] - (g["val"] if g else 0),
                    "gain_removed": bool(g), "revenue": rev, "revenue_source": src, "continuing_revenue": continuing})
    return out


def _window_sum(by_period: dict, ws: date, we: date, only_annual: bool = True) -> float:
    tot = 0.0
    for (s, e_), f in by_period.items():
        n = (_d(e_) - _d(s)).days
        if only_annual and not 340 <= n <= 380:
            continue
        tot += _overlap(s, e_, ws, we) * f["val"]
    return tot


def measure(company_facts: dict, dates: list) -> dict:
    """点（dates: 期末の ISO 日付か会計年度の年）のうち、非継続事業を THRESHOLD 以上含むもの。{渡した値: 点の明細}"""
    periods = disc_periods(company_facts)
    if not periods or not dates:
        return {}
    us = company_facts["facts"]["us-gaap"]
    rev_all = _first_tag_latest(us, REVENUE_TAGS)
    ocf_all = _latest(_facts(us, (OCF_TAG,)))
    for p in periods:
        if p["continuing_revenue"] is not None:      # (2) で測る期の連結は、差を取ったタグの最新の値
            rev_all[(p["start"], p["end"])] = {"val": p["continuing_revenue"]}
    out: dict = {}
    for key in dates:
        dt = key
        try:
            if len(str(dt)) == 4:      # 年次の点は年（Layer3 の annual_{年}）。その年に終わる会計年度の期末に直す
                ends = [e_ for (s, e_) in ocf_all if e_[:4] == str(dt) and 340 <= (_d(e_) - _d(s)).days <= 380]
                if not ends:
                    continue
                dt = max(ends)
            we = _d(str(dt))
        except Exception:
            continue
        ws = we - timedelta(days=WINDOW_DAYS)
        hit = [(p, _overlap(p["start"], p["active_end"], ws, we)) for p in periods]
        hit = [(p, w) for p, w in hit if w > 0]
        if not hit:
            continue
        cont = _window_sum(rev_all, ws, we)
        with_rev = [(p, w) for p, w in hit if p["revenue"] is not None]
        if with_rev and len(with_rev) == len(hit):
            d_w = sum(p["revenue"] * w for p, w in with_rev)
            share = d_w / (cont + d_w) if cont + d_w > 0 else None
            basis = "revenue"
        else:
            ocf = _window_sum(ocf_all, ws, we)
            d_w = sum(abs(p["net_income_ex_gain"]) * w for p, w in hit)
            share = d_w / abs(ocf) if ocf else None
            basis = "net_income"
        if share is None or share < THRESHOLD:
            continue
        out[key] = {
            "date": str(dt)[:10], "share": None if share is None else round(share, 4), "basis": basis,
            "periods": [{"start": p["start"], "end": p["end"], "active_end": p["active_end"], "weight": round(w, 3), "revenue": p["revenue"],
                         "revenue_source": p["revenue_source"], "net_income": p["net_income"], "gain_removed": p["gain_removed"]}
                        for p, w in hit],
        }
    return out


def summary(points: list) -> dict | None:
    """計算から外した点の一覧（latest.json の ocf_includes_discontinued。画面と report が読む）。無ければ None"""
    if not points:
        return None
    return {
        "threshold": THRESHOLD,
        "excluded": True,
        "flagged_points": [p["date"] for p in points],
        "points": points,
        "note": ("営業CFに売却・分社した事業が含まれる点は、計算から外しています（売上は継続事業だけで、含む分の営業CFは開示されないため）。"
                 "大きさは、非継続事業の売上の割合（売上が無ければ純損益÷営業CF）を日数で按分した目安です。"),
    }


@lru_cache(maxsize=4)
def _company_facts(path: str) -> dict | None:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return None


def load(ticker: str, dates: list) -> dict:
    """measure を、銘柄の company_facts から"""
    p = DATA / ticker / "company_facts.json"
    cf = _company_facts(str(p)) if p.exists() else None
    return measure(cf, dates) if cf else {}
