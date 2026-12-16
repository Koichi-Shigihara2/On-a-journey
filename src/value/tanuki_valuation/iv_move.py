"""理論株価が前回の公開から大きく動いた印と、段ごとの内訳（[[TANUKI-FCF-BASE-SWING-1]]。仕様は
docs/architecture/TANUKI_FCF_BASE_SWING_STEP0.md §8。2026-12-16 に fcf_swing.py を置き換えた）。

参考表示だけ。理論株価・判定・funda・stage には使わない。判定と内訳の計算はこのファイルの1か所。
読むのは stock.html と score_watcher.py。
  - 入り口: 理論株価が前回の公開から ±30% 以上動いた
  - 内訳: 前の入力を1段ずつ今の値に替えた差（基準 → 成長率 → 年数 → 終端の率 → Phase2 の上限 → RPO →
    ネット負債 → 株数）。出すのは寄与の大きい3段で、残りは「その他」。
    入力は保存した latest.json の値だけ。作り直した値が公開の理論株価と合わないときは、動きだけを出して内訳は出さない
印は、動いた後の理論株価が変わらない間は持ち越す（同じ日の2回目の実行や翌日の実行で消えないように）。
"""
from __future__ import annotations

import math
from typing import Any, Optional

from calculator.dcf import calculate_three_stage_dcf

KEY = "iv_move"
MOVE_RATIO = 0.30      # 理論株価が前回の公開から何割以上動いたら印（±）
TOP_PARTS = 3
_MIN_PART = 0.005      # 1株あたりこれ未満の段は出さない


def _tolerance(iv: float) -> float:
    """作り直した値と公開の理論株価の差の許容（1¢。大きい値は1万分の1）"""
    return max(0.01, abs(iv) * 1e-4)


def _growth(s: dict) -> list[float]:
    """年ごとの成長率。三段は Phase2 の上限を掛けた率で作る"""
    if s["three"] is None:
        return s["g"]
    g1, g2, cap, n1, n2 = s["three"]
    r = calculate_three_stage_dcf(base_fcf=s["base"], phase1_growth_rate=g1,
                                  phase2_growth_rate=g2 if cap is None else min(g2, cap), wacc=s["r"],
                                  phase1_years=n1, phase2_years=n2, terminal_growth=s["gT"])
    return [d["growth_rate"] for d in list(r.phase1_detail) + list(r.phase2_detail)]


def _value(s: dict) -> float:
    fcf, pv, g = s["base"], 0.0, _growth(s)
    for t, rate in enumerate(g, 1):
        fcf *= 1 + rate
        pv += fcf / (1 + s["r"]) ** t
    tv = fcf * (1 + s["gT"]) / (s["r"] - s["gT"])
    return (pv + tv / (1 + s["r"]) ** len(g) + s["rpo"] + s["go"] + s["nc"]) / s["shares"]


def _state(doc: dict) -> Optional[dict]:
    """latest.json の形から式の入力を取り出す。作り直した値が公開の理論株価と合うものだけ返す"""
    c = doc.get("components") or {}
    dc = doc.get("dcf_components") or {}
    iv = doc.get("intrinsic_value_per_share")
    r = (doc.get("wacc") or {}).get("market_return")
    base, shares, gT = c.get("fcf_base_used"), c.get("diluted_shares"), c.get("terminal_growth_used")
    if iv is None or not base or not shares or r is None or gT is None or r <= gT:
        return None
    ncps = (doc.get("bs_adjustment") or {}).get("net_cash_per_share") or 0.0
    s = {"base": base, "gT": gT, "r": r, "shares": shares, "nc": ncps * shares, "iv": iv,
         "rpo": c.get("rpo_pv") or 0.0, "go": c.get("growth_option_pv") or 0.0, "g": None, "three": None}
    fits = lambda x: abs(_value(x) - iv) <= _tolerance(iv)

    mp = doc.get("maturity_profile") or {}
    p1, p2 = mp.get("phase1") or {}, mp.get("phase2") or {}
    if doc.get("dcf_type") == "three_stage" and p2.get("growth") is not None:
        g1 = p1.get("growth") if p1.get("growth") is not None else c.get("high_growth_rate_used")
        configured = p2.get("growth_configured")
        three = (g1, p2["growth"] if configured is None else configured,
                 None if configured is None else p2["growth"], c.get("high_growth_years"), p2.get("years"))
        if None not in (three[0], three[1], three[3], three[4]) and fits({**s, "three": three}):
            return {**s, "three": three}

    detail = dc.get("high_growth_detail") or ((dc.get("phase1_detail") or []) + (dc.get("phase2_detail") or []))
    fcf = [d.get("fcf") for d in detail]
    if not fcf or any(not v for v in fcf):
        return None
    s["g"] = [now / before - 1 for now, before in zip(fcf, [base] + fcf[:-1])]
    return s if fits(s) else None


def _money(v: float) -> str:
    return f"{'-' if v < 0 else ''}{abs(v) / 1e9:.2f}B"


def _breakdown(a: dict, b: dict) -> list[dict]:
    """a → b を、段を1つずつ後の値に替えた差にする（1株あたり）。detail は画面に出す「前→後」"""
    cur = dict(a)
    last = _value(cur)
    parts: list[dict] = []

    def step(key: str, label: str, detail: str, **changes: Any) -> None:
        nonlocal last
        cur.update(changes)
        v = _value(cur)
        parts.append({"key": key, "label": label, "value": v - last, "detail": detail})
        last = v

    ga, gb = _growth(a), _growth(b)
    pct = lambda x: f"{x:.1%}"
    step("base", "FCFの基準", f"{_money(a['base'])}→{_money(b['base'])}", base=b["base"])
    both = a["three"] is not None and b["three"] is not None
    if both:
        (_, _, cap_a, n1_a, n2_a), (g1_b, g2_b, cap_b, n1_b, n2_b) = a["three"], b["three"]
        step("growth", "成長率", f"{pct(ga[0])}→{pct(gb[0])}", three=(g1_b, g2_b, cap_a, n1_a, n2_a))
        step("years", "年数", f"{len(ga)}年→{len(gb)}年", three=(g1_b, g2_b, cap_a, n1_b, n2_b))
    else:
        resized = (gb + [gb[-1]] * len(ga))[:len(ga)]
        step("growth", "成長率", f"{pct(ga[0])}→{pct(gb[0])}", g=resized, three=None)
        step("years", "年数", f"{len(ga)}年→{len(gb)}年", g=gb)
    step("terminal", "終端の率", f"{pct(a['gT'])}→{pct(b['gT'])}", gT=b["gT"])
    if both:
        eff = lambda t: t[1] if t[2] is None else min(t[1], t[2])
        step("phase2_cap", "Phase2の上限", f"{pct(eff(a['three']))}→{pct(eff(b['three']))}",
             three=b["three"])
    step("rpo", "RPO", f"{_money(a['rpo'])}→{_money(b['rpo'])}", rpo=b["rpo"])
    step("net_debt", "ネット負債", f"{_money(-a['nc'])}→{_money(-b['nc'])}", nc=b["nc"])
    step("shares", "株数", f"{a['shares'] / 1e9:.3f}B株→{b['shares'] / 1e9:.3f}B株", shares=b["shares"])
    return parts


def _same(a: Optional[float], b: Optional[float]) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-6)


def build(prev: Optional[dict], cur: dict, date: str) -> Optional[dict]:
    """prev＝書き換える前の latest.json（無ければ None）、cur＝今回書く値。印が無ければ None。"""
    if not isinstance(prev, dict):
        return None
    before, after = prev.get("intrinsic_value_per_share"), cur.get("intrinsic_value_per_share")
    if before is None or after is None:
        return None
    if not before or _same(before, after) or abs(after - before) < MOVE_RATIO * abs(before):
        carried = prev.get(KEY)
        return carried if carried and _same(carried.get("after"), after) else None

    out: dict[str, Any] = {"date": date, "before": before, "after": after,
                           "ratio": (after - before) / abs(before), "parts": None, "other": None}
    a, b = _state(prev), _state(cur)
    if a is not None and b is not None:
        parts = sorted(_breakdown(a, b), key=lambda p: -abs(p["value"]))
        out["parts"] = [p for p in parts[:TOP_PARTS] if abs(p["value"]) >= _MIN_PART]
        out["other"] = (after - before) - sum(p["value"] for p in out["parts"])
    if prev.get("method_change_applied") != cur.get("method_change_applied"):
        out["method_changed"] = True
    return out
