"""
common/sec_data/ocf_basis.py
営業キャッシュフローの基準（総額か継続事業か）の判定（[[BASIS-GENERATION-TTM-1]]、2026-12-25）

CapEx は申告のCF計算書の投資CFの区分の行（cf_lines.py）から取るので、事業の分離・売却（非継続事業）のある期は
継続事業の値になる。一方、営業CFは総額のタグ NetCashProvidedByUsedInOperatingActivities（継続＋非継続）を採っていたため、
同じ期の中で OCF は総額・CapEx は継続事業となり、FCF（OCF−CapEx）が混ざった（HON の2026年の10-Q）。

規則（ここの1か所。銘柄ごとの設定は持たない。12-19 の da_range_includes_accretion と同じ考え方）:
  - 同じ申告・同じ期間で、投資CFに非継続事業の行（…DiscontinuedOperations のタグ）が別に開示されている
    ＝ 本体の CapEx は継続事業の値 → 営業CFも継続事業のタグ（…ContinuingOperations）の値を使う（basis=continuing）
  - その別の行が無い期は総額のまま（basis=total）。継続事業のタグがあり総額と2%超違うのに投資CFの別の行が無い期は、
    総額のままにして印（basis=total_unaligned。APLD 2021-08・RCAT 2023-04）
  - 別の行があるのに継続事業のタグが無い期は、総額のままにして印（basis=continuing_missing。今は0件）
  - 派生概念 OperatingCashFlowBasisAlignedDerived（us-gaap に実在しない名前）を company_facts のコピーに足す。
    layer3_builder.py・quarterly.py が company_facts を読んだ直後に with_derived_ocf_basis() を呼ぶ（with_derived_net_income と同じ形）
実測（2026-12-25、全110銘柄）: 継続事業のタグを持つ41銘柄のうち、投資CFの別の行がある期は AMD・APLD・HON・NVT の4銘柄。
  その期は10-K・10-Q（四半期の累計を含む）とも、同じ申告に継続事業のタグがそろっていて、総額＝継続＋非継続（営業CF）が成り立つ
"""
from __future__ import annotations

TOTAL_TAG = "NetCashProvidedByUsedInOperatingActivities"
CONTINUING_TAG = "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"
DERIVED_TAG = "OperatingCashFlowBasisAlignedDerived"
# 投資CFの非継続事業の行（別の行として開示されている印）
DISC_INVESTING_TAGS = (
    "CashProvidedByUsedInInvestingActivitiesDiscontinuedOperations",
    "NetCashProvidedByUsedInInvestingActivitiesDiscontinuedOperations",
    "CashProvidedByUsedInDiscontinuedOperationsInvestingActivities",
)
UNALIGNED_TOLERANCE = 0.02

BASIS_CONTINUING = "continuing"
BASIS_TOTAL = "total"
BASIS_TOTAL_UNALIGNED = "total_unaligned"
BASIS_CONTINUING_MISSING = "continuing_missing"
BASIS_CONTINUING_ONLY = "continuing_only"       # 総額のタグが無く、継続事業のタグだけある期


def _key(f: dict) -> tuple:
    return (f.get("accn"), f.get("start"), f.get("end"))


def _facts(us_gaap: dict, tag: str) -> list:
    return [f for f in (((us_gaap.get(tag) or {}).get("units") or {}).get("USD") or [])
            if f.get("start") and f.get("end") and f.get("val") is not None]


def ocf_basis_of_period(disc_investing_line: bool, continuing_val, total_val) -> str:
    """1つの申告の1つの期間の営業CFの基準（判定は1か所）。
    disc_investing_line: 同じ申告・同じ期間に投資CFの非継続事業の行があるか。continuing_val: 同じ申告・期間の継続事業の営業CF（無ければ None）"""
    if disc_investing_line:
        return BASIS_CONTINUING if continuing_val is not None else BASIS_CONTINUING_MISSING
    if continuing_val is not None and total_val is not None:
        if abs(continuing_val - total_val) > UNALIGNED_TOLERANCE * max(abs(total_val), 1.0):
            return BASIS_TOTAL_UNALIGNED
    return BASIS_TOTAL


def aligned_facts(us_gaap: dict) -> tuple[list, list]:
    """(派生ファクトのリスト, [(accn, start, end, basis)] の印つきの期間)。総額のファクトごとに1つ、値は上の規則で選ぶ。
    ファクトは元の写しで val だけが変わりうる（"ocf_basis" の印を付ける）"""
    # 総額のファクトは様式で絞らない（絞ると、10-K・10-Q以外の様式の古い期が派生から落ち、値が変わる。COHR）
    totals = _facts(us_gaap, TOTAL_TAG)
    con = {_key(f): f["val"] for f in _facts(us_gaap, CONTINUING_TAG)}
    disc = set()
    for tag in DISC_INVESTING_TAGS:
        disc |= {_key(f) for f in _facts(us_gaap, tag)}
    out, marks = [], []
    for f in totals:
        k = _key(f)
        basis = ocf_basis_of_period(k in disc, con.get(k), f["val"])
        g = dict(f)
        if basis == BASIS_CONTINUING:
            g["val"] = con[k]
        g["ocf_basis"] = basis
        out.append(g)
        if basis != BASIS_TOTAL:
            marks.append((f.get("accn"), f["start"], f["end"], basis))
    # 総額のタグが無く、継続事業のタグだけを持つ期（RCAT の FY2024 以降）。継続事業の値で派生を足す
    # （足さないと営業CFが空欄になり、TTM・年次のFCFが欠ける。2026-12-26）
    have = {_key(f) for f in totals}
    for f in _facts(us_gaap, CONTINUING_TAG):
        if _key(f) not in have:
            g = dict(f)
            g["ocf_basis"] = BASIS_CONTINUING_ONLY
            out.append(g)
            marks.append((f.get("accn"), f["start"], f["end"], BASIS_CONTINUING_ONLY))
    return out, marks


def with_derived_ocf_basis(company_facts: dict) -> dict:
    """company_facts のコピーに派生概念 OperatingCashFlowBasisAlignedDerived を足す（元は変えない）。
    総額のタグが無い銘柄は何もしない"""
    if not isinstance(company_facts, dict):
        return company_facts
    facts = company_facts.get("facts") or {}
    us_gaap = facts.get("us-gaap") or {}
    if TOTAL_TAG not in us_gaap and CONTINUING_TAG not in us_gaap:
        return company_facts
    derived, _ = aligned_facts(us_gaap)
    new_us_gaap = dict(us_gaap)
    new_us_gaap[DERIVED_TAG] = {
        "label": "Operating cash flow aligned to the capex basis (derived: continuing operations when discontinued investing line exists)",
        "units": {"USD": derived},
    }
    return {**company_facts, "facts": {**facts, "us-gaap": new_us_gaap}}


def basis_marks(company_facts: dict) -> dict:
    """印の要約 {basis: [期末の昇順]}（continuing・total_unaligned・continuing_missing の期末。無ければ空）。Layer3 の出力に載せる"""
    us_gaap = ((company_facts or {}).get("facts") or {}).get("us-gaap") or {}
    if TOTAL_TAG not in us_gaap and CONTINUING_TAG not in us_gaap:
        return {}
    _, marks = aligned_facts(us_gaap)
    out: dict = {}
    for _accn, _s, end, basis in marks:
        out.setdefault(basis, set()).add(end)
    return {b: sorted(v) for b, v in sorted(out.items())}
