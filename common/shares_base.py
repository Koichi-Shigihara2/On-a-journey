"""理論株価の分母・時価総額の株数を決める1か所（[[TANUKI-SHARES-SINGLE-SOURCE-1]]、2026-11-13の決定）。

株数 = 加重平均の希薄化後株数 Wd（Layer3・分割換算済み）× (1 + 発行の分 ÷ 同じ期の基本の加重平均 Wb)
  発行の分 = (最新の表紙 c1 − 前の期の表紙 c0) − 加重平均に既に入っている分。買い戻し（c1<c0）は引く。閾値は使わない。
  加重平均に既に入っている分 = (c1−c0) と同じ向きで clip(Wb−c0, 0, c1−c0)（増加）／ clip(Wb−c0, c1−c0, 0)（減少）
  → 発行が無ければ補正は0。表紙と加重平均の差のうち、発行でも希薄化後でもない分（TSLA型）は入らない（c1−c0にだけ基づくため）

読み手は common/multiples.py の部品（docs/common/multiples/{T}.json の current の行）を通してこの株数を読む:
TANUKI の分母（data_fetcher._determine_diluted_shares）・時価総額（multiples.at_price）・STONKS SILO・HypeCore が同じ値。
DILUTION の share_count_change は加重平均の希薄化後株数の系列（同じ Layer3・shares_by_end）で、補正前の Wd を使う（CAGR の端点に表紙の補正を混ぜない）。

種類株（2026-12-24の決定。TANUKI_SHARES_STEP0.md）: 経済的な持ち分のある株（交換できる B・C を含む）は全部分母に入れる。議決権だけの株は入れない。
  加重平均が表紙のクラスの一部だけに合う銘柄（Up-C 型: 1株利益は Class A だけ。ASTS）は、加重平均が含まないクラスの株数（表紙）を足す。含まれないクラスが議決権だけの銘柄（BROS）は、代わりに Class A と1対1で交換できる OpCo の持分単位の数（XBRL の CommonUnitOutstanding から機械的に。config/share_class_economics.json は議決権だけの印と原本の根拠）を足す（shares_basis=weighted_plus_opco_units）
  （shares_basis=weighted_plus_other_classes）。加重平均が全クラスに合う銘柄（PLTR は A＋B に合い、議決権だけの F は入らない。SOUN は A＋B）は足さない。
  分母の株数にクラスを足す場合の前提: 分子（FCF等）は連結で、交換できるクラスの持ち分を含む。
"""
import datetime as dt
import json
import os
from typing import Any, Dict, List, Optional, Tuple

ECONOMICS_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "share_class_economics.json")
COVER_MAX_DAYS = 120            # 表紙の日付が期末から120日以内
COVER_KEY = "EntityCommonStockSharesOutstanding"
SOURCE_PLAIN = "weighted"       # 補正なし（Wd）
SOURCE_ADJUSTED = "weighted_plus_issuance"
SOURCE_OPCO_UNITS = "weighted_plus_opco_units"             # 加重平均に、Class A に交換できる OpCo の持分単位（議決権だけの B・C の代わり）を足した
OPCO_UNITS_MAX_DAYS = 200                                    # 持分単位の数の日付が期末からこれより離れたら足さない
SOURCE_OTHER_CLASSES = "weighted_plus_other_classes"     # 加重平均が一部のクラスだけの銘柄に、含まれないクラスを足した
_FORMS = ("10-Q", "10-K", "10-K/A", "10-Q/A")


def _d(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


def gap_pct(outstanding: Optional[float], shares: Optional[float]) -> Optional[float]:
    """発行済 ÷ 採った株数 − 1（%）。outstanding_gap_pct の式はここだけ（TSLA型: 制限付株・未確定の株など、発行でも希薄化後でもない分の印。表示だけ）"""
    return (outstanding / shares - 1) * 100 if outstanding and shares else None


def corrected_shares(wd: float, wb: float, c0: float, c1: float) -> Dict[str, float]:
    """補正後の株数。純粋な関数（入力は全て同じ単位の株数）。issued は符号つき（買い戻しは負）。
    不変条件: |issued| ≤ |c1−c0|（二重に数えない）"""
    inc = c1 - c0
    if inc >= 0:
        in_avg = min(max(wb - c0, 0.0), inc)        # c0→c1の増加のうち、加重平均が既に含む分
    else:
        in_avg = max(min(wb - c0, 0.0), inc)        # 減少のうち、加重平均が既に含む分
    issued = inc - in_avg
    return {"shares": wd * (1.0 + issued / wb), "issued": issued, "in_average": in_avg, "change": inc}


def _q90(g: dict, key: str, end: str) -> Optional[float]:
    best = None
    for x in (g.get(key) or {}).get("units", {}).get("shares", []):
        if x.get("form") not in ("10-Q", "10-K") or not x.get("start") or x.get("end") != end:
            continue
        if not 80 <= (_d(x["end"]) - _d(x["start"])).days <= 100:
            continue
        if best is None or x.get("filed", "") > best.get("filed", ""):
            best = x
    return best["val"] if best else None


def basic_in_units_of_wd(cf: Dict[str, Any], end: str) -> Optional[float]:
    """同じ期の Wb÷Wd（company_facts の同じ期の四半期の値どうしの比）。LOAR型（基本だけ千株単位）は比で補う"""
    g = ((cf or {}).get("facts") or {}).get("us-gaap") or {}
    wb = _q90(g, "WeightedAverageNumberOfSharesOutstandingBasic", end)
    wd = _q90(g, "WeightedAverageNumberOfDilutedSharesOutstanding", end)
    if not wb or not wd:
        return None
    r = wb / wd
    return r * 1000 if r < 0.01 else r


def cover_series(cf: Dict[str, Any]) -> Dict[str, Optional[float]]:
    """表紙の発行済（dei）。期末（報告日）ごとに最新の申告の値。同じ申告に複数値（種類株）があれば None"""
    arr = (((cf or {}).get("facts") or {}).get("dei") or {}).get(COVER_KEY, {}).get("units", {}).get("shares", [])
    by: Dict[str, list] = {}
    for x in arr:
        if x.get("form") in _FORMS and x.get("end") and x.get("val"):
            by.setdefault(x["end"], []).append(x)
    out: Dict[str, Optional[float]] = {}
    for e, xs in by.items():
        lf = max(x.get("filed", "") for x in xs)
        vals = {x["val"] for x in xs if x.get("filed", "") == lf}
        out[e] = float(vals.pop()) if len(vals) == 1 else None
    return out


PART_RATIO = 0.10               # 加重平均が表紙の合計から10%を超えて離れ、一部のクラスの和には10%以内で合う → 一部のクラスだけの分母（Up-C 型）


def cover_classes(cf: Dict[str, Any]) -> Dict[str, List[float]]:
    """期末（表紙の日付）ごとの、クラスごとの表紙の株数（instance から読んだ行だけ）。無ければ空"""
    arr = (((cf or {}).get("facts") or {}).get("dei") or {}).get(COVER_KEY, {}).get("units", {}).get("shares", [])
    out: Dict[str, List[float]] = {}
    lf: Dict[str, str] = {}
    for x in arr:
        if x.get("classes") and x.get("end") and x.get("filed", "") >= lf.get(x["end"], ""):
            lf[x["end"]] = x.get("filed", "")
            out[x["end"]] = [float(v) for v in x["classes"]]
    return out


def wd_covers_part_of_classes(wd: Optional[float], classes: List[float]) -> bool:
    """加重平均（wd）が、表紙のクラスのうち一部だけの和に合うか（Up-C 型: 1株利益は Class A だけ）。銘柄名は見ない。
    条件: クラスが2つ以上・合計との差が PART_RATIO 超・一部のクラスの和（空でない真部分集合）に PART_RATIO 以内で合う"""
    if not wd or len(classes) < 2:
        return False
    total = sum(classes)
    if abs(total / wd - 1) <= PART_RATIO:
        return False
    n = len(classes)
    for mask in range(1, (1 << n) - 1):
        s = sum(c for i, c in enumerate(classes) if mask >> i & 1)
        if abs(s / wd - 1) <= PART_RATIO:
            return True
    return False


def voting_only_tickers(path: str = ECONOMICS_PATH) -> Dict[str, Any]:
    """加重平均が含まないクラスが議決権だけ（経済的な権利が無い）の銘柄（Up-C 型）→ 根拠（config/share_class_economics.json。数は持たない）"""
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f).get("voting_only_omitted") or {}
    except OSError:
        return {}


def opco_units(cf: Dict[str, Any], wd: Optional[float]) -> Optional[Dict[str, Any]]:
    """非支配持分の OpCo の持分単位（Class A と1対1で交換できる）。XBRL の us-gaap:CommonUnitOutstanding（次元 srt:OwnershipAxis）の行
    （common/sec_data/instance_reader.py が cf に足す。member つき）の最新の日付から:
    合計＝最大の値、親＝加重平均（Class A）に最も近い値、非支配持分＝合計−親。名前は見ない。足りなければ None"""
    arr = (((cf or {}).get("facts") or {}).get("us-gaap") or {}).get("CommonUnitOutstanding", {}).get("units", {}).get("shares", [])
    if not arr or not wd:
        return None
    end = max(x["end"] for x in arr)
    best: Dict[str, Dict[str, Any]] = {}
    for x in arr:
        if x["end"] == end and (x.get("member") not in best or x.get("filed", "") >= best[x["member"]].get("filed", "")):
            best[x["member"]] = x
    vals = [float(x["val"]) for x in best.values()]
    if len(vals) < 3:
        return None
    total = max(vals)
    parent = min((v for v in vals if v != total), key=lambda v: abs(v / wd - 1))
    nci = total - parent
    return {"units": nci, "as_of": end, "parent": parent, "total": total} if nci > 0 else None


def omitted_classes_shares(wd: Optional[float], classes: List[float]) -> Optional[float]:
    """加重平均（wd）が含まないクラスの株数の和（wd_covers_part_of_classes が真のとき）。含むクラス = wd に最も近い和になる、空でない真部分集合。
    偽なら None"""
    if not wd_covers_part_of_classes(wd, classes):
        return None
    n = len(classes)
    best = None
    for mask in range(1, (1 << n) - 1):
        s = sum(c for i, c in enumerate(classes) if mask >> i & 1)
        if best is None or abs(s / wd - 1) < best[0]:
            best = (abs(s / wd - 1), s)
    return sum(classes) - best[1]


def base_shares(wd: Optional[float], period_end: Optional[str], wd_source: Optional[str],
                cf: Optional[Dict[str, Any]], splits: Optional[List[dict]] = None,
                voting_only_omitted: bool = False) -> Dict[str, Any]:
    """分母にする株数と、その印。補正できない時は Wd のまま（shares_note に理由）。

    戻り値: shares / shares_wd / shares_basis(weighted | weighted_plus_issuance | weighted_plus_other_classes | weighted_plus_opco_units) / shares_issued / shares_note /
            cover_shares・cover_date / outstanding_gap_pct（表紙÷採用の株数−1、%。TSLA型の差の印。表示だけ）"""
    out: Dict[str, Any] = {"shares": wd, "shares_wd": wd, "shares_basis": SOURCE_PLAIN, "shares_issued": 0.0,
                           "shares_note": None, "cover_shares": None, "cover_date": None, "outstanding_gap_pct": None}
    if not wd or not period_end:
        out["shares_note"] = "no_shares"
        return out
    ser = cover_series(cf or {})
    ends = sorted(ser)
    latest = ends[-1] if ends else None
    # 表紙の日付が期末の前後120日以内でなければ、古い値（種類株の銘柄で companyfacts に次元つきの表紙が無く、
    # 昔の次元なしの値だけが残る場合。SOUN 2022-03-09・HEI 2015・V 2010）は出さない（SEC-COVER-MULTI-CLASS-STALE-1 案①）
    cover_fresh = bool(latest and ser[latest] and abs((_d(latest) - _d(period_end)).days) <= COVER_MAX_DAYS)
    if cover_fresh:
        out.update(cover_shares=ser[latest], cover_date=latest)
        out["outstanding_gap_pct"] = gap_pct(ser[latest], wd)
    if cover_fresh:
        omitted = omitted_classes_shares(wd, cover_classes(cf).get(latest, []))
        if omitted is not None and voting_only_omitted:               # 含まれないクラスは議決権だけ → 代わりに、交換できる OpCo の持分単位を足す
            u = opco_units(cf or {}, wd)
            if u is None:
                out["shares_note"] = "wd_covers_part_of_classes:opco_units_missing"
                return out
            if abs((_d(u["as_of"]) - _d(period_end)).days) > OPCO_UNITS_MAX_DAYS:
                out["shares_note"] = "wd_covers_part_of_classes:opco_units_stale"
                return out
            out.update(shares=wd + u["units"], shares_basis=SOURCE_OPCO_UNITS)
            out["outstanding_gap_pct"] = gap_pct(ser[latest], out["shares"])
            out["shares_note"] = "wd_covers_part_of_classes:opco_units"
            return out
        if omitted is not None:                                       # 分母は一部のクラスだけ → 含まれないクラスを足す（発行の補正はしない）
            out.update(shares=wd + omitted, shares_basis=SOURCE_OTHER_CLASSES)
            out["outstanding_gap_pct"] = gap_pct(ser[latest], out["shares"])
            out["shares_note"] = "wd_covers_part_of_classes"
            return out
    if wd_source != "quarterly_weighted":
        out["shares_note"] = f"wd_not_quarterly:{wd_source}"          # 年度の平均・Q4が無い銘柄は印だけ（決定3）
        return out
    if not latest:
        out["shares_note"] = "no_cover"
        return out
    c1 = ser[latest]
    if c1 is None:
        out["shares_note"] = "cover_multi_class"
        return out
    if not (0 < (_d(latest) - _d(period_end)).days <= COVER_MAX_DAYS):
        out["shares_note"] = f"cover_not_after_period_end:{latest}"
        return out
    if any(period_end < s.get("split_date", "") for s in (splits or [])):
        out["shares_note"] = "split_after_period_end"
        return out
    prev = [e for e in ends if e < latest and e <= (_d(period_end) + dt.timedelta(days=60)).isoformat()]
    if not prev or ser[prev[-1]] is None:
        out["shares_note"] = "no_previous_cover"
        return out
    c0 = ser[prev[-1]]
    r = basic_in_units_of_wd(cf, period_end)
    if r is None:
        out["shares_note"] = "no_basic_weighted"
        return out
    res = corrected_shares(wd, wd * r, c0, c1)
    out.update(shares=res["shares"], shares_issued=res["issued"],
               shares_basis=SOURCE_ADJUSTED if res["issued"] else SOURCE_PLAIN, previous_cover_shares=c0,
               previous_cover_date=prev[-1])
    out["outstanding_gap_pct"] = gap_pct(c1, out["shares"])
    return out
