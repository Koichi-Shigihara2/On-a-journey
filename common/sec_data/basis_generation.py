"""
common/sec_data/basis_generation.py
年次の売上・FCF の点の「基準の世代」をそろえる（[[ANNUAL-BASIS-GENERATION-1]] 案1、2026-12-26）

basis_mix.py は「最新の4四半期が組み替えの前後で混ざる」ときだけ印を付ける。組み替えの後で最新の4四半期が
そろった銘柄（GE・APP・WDC・NVT・RCAT・APLD など）でも、年次の売上（annual_YYYY.json は最初の申告の値）と
FCF の古い TTM の点・年次の FCF は旧ベースのまま残り、売上の CAGR・FCF の5点平均に旧ベースが混ざる。
この判定を1か所に置き、TANUKI VALUATION の読み手（年次の売上・FCF の点）が同じ結果を使う。

規則（2026-12-26 の決定）:
  ・組み替えの日 R: basis_mix の②きっかけ（四半期）のうち最新の申告から、③の連鎖でさかのぼった最初の提出日
    （basis_mix.detect と同じ式。「今の4四半期が混在しているか」は問わない）。四半期のきっかけが無く、年次の売上だけが
    組み替わった銘柄（NVT 型）は年次の売上の組み替え（MIN_RATIO 以上）の申告から同じ式で出す。組み替えが無ければ None
  ・年次の売上: 各年について、Layer3 の今の値の申告が R 以降ならその値に置き換え、R より前（または年が無い）なら年を外す
  ・FCF の TTM の点: その点の4四半期（売上・営業CF・CapEx）のどれかの申告が R より前なら点を外す
  ・FCF の点が3点（min_fcf_years）に足りないとき: 営業CFと CapEx の年次の値の申告がどちらも R 以降の年だけの年次 FCF
    （fcf.free_cash_flow）を使う。それでも3点に足りなければ理論株価を出さない（HON と同じ扱い）。古い基準の混ざった
    年次の一覧には切り替えない
"""
from __future__ import annotations

from typing import Optional

from . import basis_mix as bm
from .fcf import free_cash_flow

MIN_FCF_POINTS = 3          # core_calculator.min_fcf_years と同じ
CHECK_FIELDS = ("Revenue", "OCF", "CapEx")   # TTM の点の世代を見る項目（FCF とその分母の売上）
NOTE = "年次の売上・FCFの点の基準の世代をそろえた（組み替えの前の申告の年・点を外した）"
WITHHOLD_LABEL = "理論株価を出さない（組み替えの後の基準でそろうFCFの点が3点に足りない。点が増えれば戻る）"

DISC_WITHHOLD_LABEL = "理論株価を出さない（売却・分社した事業を含む点を外すと、FCFの点が3点に足りない。点が増えれば戻る）"

_cache: dict = {}


def recast_date(entries_by_field: dict) -> Optional[str]:
    """組み替えの日 R（上の規則）。無ければ None"""
    rest_by = {f: bm._restatements(es) for f, es in entries_by_field.items()}
    trig: dict = {}
    for f, rows in rest_by.items():
        for _e, filed, trigger in rows:
            if trigger:
                trig.setdefault(filed, []).append(f)
    if trig:
        latest = max(trig)
        anchor = "Revenue" if "Revenue" in trig[latest] else next(f for f in entries_by_field if f in trig[latest])
        return bm._chain_start([filed for _e, filed, _t in rest_by.get(anchor, [])], latest)
    annual = [filed for e, filed, _t in rest_by.get("Revenue", []) if e.get("is_annual")]
    if annual:
        return bm._chain_start(annual, max(annual))
    return None


def _annual_by_year(entries: list) -> dict:
    out = {}
    for e in entries or []:
        if e.get("is_annual") and e.get("val") is not None and e.get("end"):
            out[int(e["end"][:4])] = {"val": float(e["val"]), "filed": e.get("filed") or ""}
    return out


def from_store(store: Optional[dict]) -> Optional[dict]:
    """Layer3（build_ticker_store の戻り値）から世代の情報を作る。組み替えが無ければ None。
    {"recast_filed", "annual": {項目: {年: {val, filed}}}, "quarters": {項目: [{end, filed}]}}"""
    if not store:
        return None
    from .layer3_builder import get_field_entries
    ebf = {f: get_field_entries(store, l3) for f, l3 in bm.FIELDS.items()}
    recast = recast_date(ebf)
    if not recast:
        return None
    return {
        "recast_filed": recast,
        "annual": {f: _annual_by_year(ebf[f]) for f in CHECK_FIELDS},
        "quarters": {f: [{"end": e["end"], "filed": e.get("filed", "")} for e in bm._quarters(ebf[f])] for f in CHECK_FIELDS},
    }


def load(ticker: str) -> Optional[dict]:
    """読み手が使う（Layer3 をその場で作る。同じ実行の中では1回）"""
    t = ticker.upper()
    if t not in _cache:
        from .layer3_builder import build_ticker_store
        _cache[t] = from_store(build_ticker_store(t))
    return _cache[t]


def annual_revenue_series(info: Optional[dict], year_values: list) -> tuple:
    """年次の売上の系列（古い順の (年, 値) の並び）→ (値の並び, 外した年, 残した年)。info が None なら何も変えない"""
    if not info:
        return [float(v) for _y, v in year_values], [], [y for y, _v in year_values]
    recast = info["recast_filed"]
    ann = info["annual"]["Revenue"]
    vals, dropped, kept = [], [], []
    for year, v in year_values:
        cur = ann.get(int(year))
        if cur is None or cur["filed"] < recast:
            dropped.append(year)
            continue
        vals.append(cur["val"])
        kept.append(year)
    return vals, dropped, kept


def ttm_point_is_old(info: Optional[dict], ttm_end: str) -> bool:
    """TTM の点（ttm_end で終わる4四半期）に、組み替えの前の申告から来る四半期があるか"""
    if not info:
        return False
    recast = info["recast_filed"]
    for f in CHECK_FIELDS:
        window = [q for q in info["quarters"][f] if q["end"] <= ttm_end][-4:]
        if any(q["filed"] < recast for q in window):
            return True
    return False


def annual_fcf_current(info: Optional[dict], years: list) -> list:
    """年次の FCF のうち、営業CFと CapEx の年次の値の申告がどちらも R 以降の年だけ。
    years は候補の年（新しい順）。戻り値は [(年, FCF)] 新しい順。FCF は Layer3 の今の値から fcf.free_cash_flow"""
    if not info:
        return []
    recast = info["recast_filed"]
    ocf, capex = info["annual"]["OCF"], info["annual"]["CapEx"]
    out = []
    for y in years:
        o, c = ocf.get(int(y)), capex.get(int(y))
        if o is None or c is None or o["filed"] < recast or c["filed"] < recast:
            continue
        v = free_cash_flow(o["val"], c["val"])
        if v is not None:
            out.append((int(y), v))
    return out
