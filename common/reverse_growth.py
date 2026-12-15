"""市場が織り込んだ成長率の逆算（[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]] 6-2、2026-11-25。EXPECTATIONS-INVESTING-EPIC-1 の最初の一歩）。

今の株価に、理論株価（メインの計算。割引率 Rm＝10%固定）が一致する phase1 の成長率を、二分法で探す。他の前提（phase1の年数・
ターミナル・基準のFCF・正味現金）は今のまま。理論株価の式は `calculator/sensitivity.py::create_sensitivity_calc_func`
（中央のセルがメインの理論株価と一致する設計）で、`tools/sim` の hook（calculate_pt を成長率だけ替えて回す二分法）と同じ式。

解けない銘柄は status="unsolved" にして理由を書く。逆算した成長率は参考の値で、理論株価・判定には入れない。

EXPECTATIONS-INVESTING-EPIC-1 ①（2026-12-15）: 「今の株価は何を織り込んでいるか」を3つの問いに分ける。式は上と同じ1つ
（`create_sensitivity_calc_func`・割引率 Rm）で、他を今の姿に固定して1つずつ解く。新しい式は作らない。
  (a) reverse_g       phase1 の成長率（毎年）。上の `solve`
  (b) fcf_multiple    phase1 の成長率をコンセンサスの売上成長（+1y。上限60%・下限−20%）に置いたとき、基準のFCFを何倍にすれば株価と合うか
  (c) years_needed    同じ成長率で、phase1 の年数を何年にすれば株価と合うか（0〜40年。届かなければ None と理由）
コンセンサスが取れない銘柄は (b)(c) を unsolved にして理由に「取れない」と書く（除外しない）。
"""
from __future__ import annotations

from typing import Callable, Optional

G_LO = -0.30
G_HI = 2.0
ITERS = 40

OK = "ok"
UNSOLVED = "unsolved"

CONSENSUS_G_MAX = 0.60       # コンセンサスの売上成長の上限・下限（(b)(c) の成長率に使う前に丸める）
CONSENSUS_G_MIN = -0.20
FCF_MULT_MAX = 100.0         # (b) の探す範囲（基準のFCFの倍率）
YEARS_MAX = 40               # (c) の探す範囲（phase1 の年数）


def solve(iv_at: Callable[[float], Optional[float]], price: Optional[float], lo: float = G_LO, hi: float = G_HI,
          iters: int = ITERS) -> dict:
    """iv_at(g) = 成長率 g のときの理論株価（成長率について単調増加）。price に一致する g を返す"""
    if price is None or price <= 0:
        return {"status": UNSOLVED, "reverse_g": None, "reason": "株価が取れていない"}
    try:
        f_lo, f_hi = iv_at(lo), iv_at(hi)
    except Exception as e:  # noqa: BLE001（計算の失敗は理由にして続ける）
        return {"status": UNSOLVED, "reverse_g": None, "reason": f"理論株価の計算に失敗（{str(e)[:40]}）"}
    if f_lo is None or f_hi is None:
        return {"status": UNSOLVED, "reverse_g": None, "reason": "理論株価が計算できない"}
    if f_hi == f_lo:
        return {"status": UNSOLVED, "reverse_g": None, "reason": "成長率が理論株価に効かない設定（phase1の成長率が固定）"}
    if price < f_lo:
        return {"status": UNSOLVED, "reverse_g": None, "reason": f"株価が成長率{lo*100:.0f}%の理論株価より低い（解が範囲の外）"}
    if price > f_hi:
        return {"status": UNSOLVED, "reverse_g": None, "reason": f"株価が成長率{hi*100:.0f}%の理論株価より高い（解が範囲の外）"}
    a, b = lo, hi
    for _ in range(iters):
        mid = (a + b) / 2.0
        fm = iv_at(mid)
        if fm is None:
            return {"status": UNSOLVED, "reverse_g": None, "reason": "理論株価が計算できない"}
        if fm < price:
            a = mid
        else:
            b = mid
    return {"status": OK, "reverse_g": (a + b) / 2.0, "reason": None}


def consensus_growth(ticker: str, estimates: Optional[dict] = None) -> dict:
    """(b)(c) に使う成長率: attributes の estimates の売上成長（次の会計年度＝+1y。common/guidance_gap.py と同じ元）を上限・下限で丸めた値"""
    if estimates is None:
        try:
            from common.market_data.reader import get_attributes
            estimates = (get_attributes(ticker) or {}).get("estimates")
        except Exception:  # noqa: BLE001
            estimates = None
    from common.guidance_gap import NEXT_FY
    raw = ((estimates or {}).get("revenue_growth") or {}).get(NEXT_FY)
    if raw is None:
        return {"raw": None, "used": None, "clamped": False, "reason": "コンセンサスの売上成長が取れない"}
    used = min(CONSENSUS_G_MAX, max(CONSENSUS_G_MIN, float(raw)))
    return {"raw": raw, "used": used, "clamped": used != raw, "reason": None}


def solve_fcf_multiple(iv_at: Callable[[float], Optional[float]], price: Optional[float], base_fcf: Optional[float],
                       lo: float = 0.0, hi: float = FCF_MULT_MAX, iters: int = ITERS) -> dict:
    """iv_at(m) = 基準のFCFを m 倍にしたときの理論株価（m について単調増加）。price に一致する m を返す"""
    if price is None or price <= 0:
        return {"status": UNSOLVED, "value": None, "reason": "株価が取れていない"}
    if base_fcf is None or base_fcf <= 0:
        return {"status": UNSOLVED, "value": None, "reason": "基準のFCFが0以下（倍率が意味を持たない）"}
    try:
        f_lo, f_hi = iv_at(lo), iv_at(hi)
    except Exception as e:  # noqa: BLE001
        return {"status": UNSOLVED, "value": None, "reason": f"理論株価の計算に失敗（{str(e)[:40]}）"}
    if f_lo is None or f_hi is None:
        return {"status": UNSOLVED, "value": None, "reason": "理論株価が計算できない"}
    if price < f_lo:
        return {"status": UNSOLVED, "value": None, "reason": "FCFがゼロでも理論株価（正味現金など）が株価を上回る"}
    if price > f_hi:
        return {"status": UNSOLVED, "value": None, "reason": f"基準のFCFの{hi:.0f}倍でも株価に届かない"}
    a, b = lo, hi
    for _ in range(iters):
        mid = (a + b) / 2.0
        fm = iv_at(mid)
        if fm is None:
            return {"status": UNSOLVED, "value": None, "reason": "理論株価が計算できない"}
        if fm < price:
            a = mid
        else:
            b = mid
    return {"status": OK, "value": (a + b) / 2.0, "reason": None}


def solve_years(iv_at: Callable[[int], Optional[float]], price: Optional[float], max_years: int = YEARS_MAX) -> dict:
    """iv_at(n) = phase1 を n 年にしたときの理論株価。price に届く最小の n（0〜max_years）を返す。
    届かなければ None と理由。0 は「phase1 の成長なし（今のFCFのまま）でも足りる」"""
    if price is None or price <= 0:
        return {"status": UNSOLVED, "value": None, "reason": "株価が取れていない"}
    try:
        vals = [(n, iv_at(n)) for n in range(0, max_years + 1)]
    except Exception as e:  # noqa: BLE001
        return {"status": UNSOLVED, "value": None, "reason": f"理論株価の計算に失敗（{str(e)[:40]}）"}
    if any(v is None for _, v in vals):
        return {"status": UNSOLVED, "value": None, "reason": "理論株価が計算できない"}
    for n, v in vals:
        if v >= price:
            return {"status": OK, "value": n, "reason": None}
    best = max(v for _, v in vals)
    return {"status": UNSOLVED, "value": None, "reason": f"成長が{max_years}年続いても届かない（最大でも株価の{best / price * 100:.0f}%）"}


def solve_expectations(iv_fn: Callable[[float, int, float], Optional[float]], price: Optional[float], base_years: int,
                       base_fcf: Optional[float], consensus: dict) -> dict:
    """(b)(c) をまとめて解く。iv_fn(g, years, fcf_multiple) = 理論株価（core_calculator が感度分析の式から作る）。"""
    g = consensus.get("used")
    base = {"consensus_growth": g, "consensus_growth_raw": consensus.get("raw"), "consensus_growth_clamped": consensus.get("clamped")}
    if g is None:
        no = {"status": UNSOLVED, "value": None, "reason": consensus.get("reason") or "コンセンサスが取れない"}
        return {**base, "fcf_multiple": dict(no), "years_needed": dict(no)}
    return {**base,
            "fcf_multiple": solve_fcf_multiple(lambda m: iv_fn(g, base_years, m), price, base_fcf),
            "years_needed": solve_years(lambda n: iv_fn(g, n, 1.0), price)}


def context(upside_percent_beta: Optional[float], tanuki_growth: Optional[float], analyst_growth: Optional[float],
            rev: Optional[dict]) -> dict:
    """上昇余地の横に出す値: β込みWACCの上昇余地（既存の upside_percent_beta）・逆算した成長率・TANUKIとアナリストとの差（pt）"""
    rev = rev or {}
    out = {"upside_percent_beta": upside_percent_beta, "reverse_g": rev.get("reverse_g"), "tanuki_growth": tanuki_growth,
           "analyst_revenue_growth": analyst_growth, "gap_tanuki_pt": None, "gap_analyst_pt": None,
           "status": rev.get("status") or UNSOLVED, "reason": rev.get("reason") or ("逆算していない" if not rev else None),
           # (b)(c)（EXPECTATIONS-INVESTING-EPIC-1 ①）。解けない・コンセンサスが無いときは status と reason が入る
           "consensus_growth": rev.get("consensus_growth"), "consensus_growth_raw": rev.get("consensus_growth_raw"),
           "consensus_growth_clamped": bool(rev.get("consensus_growth_clamped")),
           "fcf_multiple": rev.get("fcf_multiple") or {"status": UNSOLVED, "value": None, "reason": "逆算していない"},
           "years_needed": rev.get("years_needed") or {"status": UNSOLVED, "value": None, "reason": "逆算していない"}}
    g = rev.get("reverse_g")
    if g is not None:
        if tanuki_growth is not None:
            out["gap_tanuki_pt"] = round((tanuki_growth - g) * 100.0, 1)
        if analyst_growth is not None:
            out["gap_analyst_pt"] = round((analyst_growth - g) * 100.0, 1)
    return out


def _bc_text(c: dict) -> str:
    fm, yn = c.get("fcf_multiple") or {}, c.get("years_needed") or {}
    cg = c.get("consensus_growth")
    head = f"コンセンサスの売上成長 {cg*100:.1f}% なら" if cg is not None else "コンセンサスの売上成長"
    b = f"利益の水準が今の {fm['value']:.2f} 倍" if fm.get("value") is not None else f"利益の水準は空欄（{fm.get('reason') or '解けていない'}）"
    n = f"{yn['value']} 年続く" if yn.get("value") is not None else f"年数は空欄（{yn.get('reason') or '解けていない'}）"
    return f"{head}: {b}／{n}"


def report_line(c: Optional[dict]) -> Optional[str]:
    if not c:
        return None
    beta = c.get("upside_percent_beta")
    b = f"β込みWACCの上昇余地 {beta:+.0f}%" if beta is not None else "β込みWACCの上昇余地は空欄"
    if c.get("reverse_g") is None:
        return f"Upside_Context: {b}／逆算した成長率は空欄（{c.get('reason') or '解けていない'}）／" + _bc_text(c)
    tg = c.get("tanuki_growth")
    ag = c.get("analyst_revenue_growth")
    parts = [f"逆算した成長率 {c['reverse_g']*100:.1f}%"]
    if c.get("gap_tanuki_pt") is not None:
        parts.append(f"TANUKI {tg*100:.1f}%との差 {c['gap_tanuki_pt']:+.1f}pt")
    if c.get("gap_analyst_pt") is not None:
        parts.append(f"アナリストの売上予想 {ag*100:.1f}%との差 {c['gap_analyst_pt']:+.1f}pt")
    return f"Upside_Context: {b}／" + "・".join(parts) + "／" + _bc_text(c)
