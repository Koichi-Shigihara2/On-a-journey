"""
common/segment_growth.py
セグメントの成長率を機械的に決める規則と、人の上書きの台帳（[[SEGMENT-GROWTH-RULE-1]]、2026-12-25）

決定（docs/architecture/SEGMENT_GROWTH_RULE_STEP0.md「決定（2026-12-25）」）:
  - 規則（案2）: 重み付き成長率 V ＝ 0.5 × 実績の伸び ＋ 0.5 × アナリストの次の会計年度の売上の伸び（+1y。5人未満・無しなら実績だけ）。
    実績の伸び＝直近2年の前年比の平均。1年が極端（0.5 超）か2年の差が大きい（0.3 超）ときは3年CAGR。
    V は下限 −0.10・上限 0.20 で丸める。上限は重み付き平均 V にだけ掛ける（業種ごとの上限は採らない）
  - 上書き: config/segment_growth_overrides.json。1件は {ticker, growth, reason, by, date, review_by}。
    **理由が空の上書きは受け付けない**（使わず、rcc の NG）。**review_by を過ぎたら WARN**（値は使い続ける）。
    上書きの無い銘柄は規則の値をそのまま使う。「見直し待ち」「暫定」は無い
  - 規則はこのファイルの1か所。読み手は segment_config.get_segment_growth（TANUKI VALUATION）で、登録の手順はセグメントの成長率を手で決めない

材料: 実績＝common/sec_data/data/{T}/annual_*.json の売上（Layer3 から作る年次ファイル）。アナリスト＝common/market_data/attributes/{T}.json の
estimates.revenue_growth['+1y']・estimates.revenue_analysts['+1y']。会社の見通し（filing_text）は数値の欄が無く、規則の材料に入れない
"""
from __future__ import annotations

import json
import os
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OVERRIDES_PATH = os.path.join(REPO_ROOT, "config", "segment_growth_overrides.json")

FLOOR = -0.10
CAP = 0.20
ACTUAL_CAP_BEFORE_MIX = 1.0     # 実績を予想と混ぜる前の上限（桁外れの実績が予想を飲み込まない）
MIN_ANALYSTS = 5
EXTREME_G1 = 0.5
EXTREME_GAP = 0.3


def _clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def annual_revenues(ticker: str, root: str = REPO_ROOT) -> List[float]:
    """年次の売上（古い順）。Layer3 から作る common/sec_data/data/{T}/annual_*.json の pl.revenue（正の値だけ）"""
    d = os.path.join(root, "common", "sec_data", "data", ticker)
    if not os.path.isdir(d):
        return []
    years = sorted(int(fn[7:11]) for fn in os.listdir(d)
                   if fn.startswith("annual_") and fn.endswith(".json") and fn[7:11].isdigit())
    out: List[float] = []
    for yr in years:
        try:
            with open(os.path.join(d, f"annual_{yr}.json"), encoding="utf-8") as f:
                rev = (json.load(f).get("pl") or {}).get("revenue")
        except (OSError, ValueError):
            continue
        if rev and rev > 0:
            out.append(float(rev))
    return out


def analyst_growth(ticker: str, root: str = REPO_ROOT) -> Tuple[Optional[float], Optional[int]]:
    """アナリストの次の会計年度の売上の伸び（+1y）と人数。無ければ (None, None)"""
    try:
        with open(os.path.join(root, "common", "market_data", "attributes", f"{ticker}.json"), encoding="utf-8") as f:
            est = (json.load(f) or {}).get("estimates") or {}
    except (OSError, ValueError):
        return None, None
    g = (est.get("revenue_growth") or {}).get("+1y")
    n = (est.get("revenue_analysts") or {}).get("+1y")
    return (float(g) if isinstance(g, (int, float)) else None), (int(n) if isinstance(n, (int, float)) else None)


def actual_growth(revs: List[float]) -> Optional[Dict[str, Any]]:
    """実績の伸び（丸める前）。売上が2年分なければ None。{value, g1, g2, cagr3, basis}"""
    if len(revs) < 2:
        return None
    g1 = revs[-1] / revs[-2] - 1
    g2 = revs[-2] / revs[-3] - 1 if len(revs) >= 3 else None
    c3 = (revs[-1] / revs[-4]) ** (1 / 3) - 1 if len(revs) >= 4 else None
    if g2 is not None and (g1 > EXTREME_G1 or abs(g1 - g2) > EXTREME_GAP) and c3 is not None:
        value, basis = c3, "cagr3"
    elif g2 is not None:
        value, basis = (g1 + g2) / 2, "avg2"
    else:
        value, basis = g1, "g1"
    return {"value": value, "g1": g1, "g2": g2, "cagr3": c3, "basis": basis}


def rule_value(revs: List[float], an1: Optional[float], n_analysts: Optional[int]) -> Optional[Dict[str, Any]]:
    """規則の値（案2）。実績が出せなければ None。{value, actual, analyst, n_analysts, method}"""
    act = actual_growth(revs)
    if act is None:
        return None
    a = _clip(act["value"], FLOOR, ACTUAL_CAP_BEFORE_MIX)
    if an1 is not None and (n_analysts or 0) >= MIN_ANALYSTS:
        v, method = 0.5 * a + 0.5 * an1, "actual+analyst"
    else:
        v, method = a, "actual"
    return {"value": round(_clip(v, FLOOR, CAP), 4), "actual": round(act["value"], 4), "actual_basis": act["basis"],
            "analyst": an1, "n_analysts": n_analysts, "method": method}


# ── 上書きの台帳 ──
def load_overrides(path: Optional[str] = None) -> List[Dict[str, Any]]:
    """台帳の全件（検査前）。ファイルが無ければ空"""
    try:
        with open(path or OVERRIDES_PATH, encoding="utf-8") as f:
            return list((json.load(f) or {}).get("overrides") or [])
    except (OSError, ValueError):
        return []


def validate_overrides(entries: List[Dict[str, Any]], today: Optional[date] = None) -> Tuple[List[str], List[str]]:
    """(NGの文言, 期限切れのWARNの文言)。理由が空・成長率が数でない・銘柄の重複は NG"""
    today = today or date.today()
    ng: List[str] = []
    warn: List[str] = []
    seen = set()
    for e in entries:
        t = str(e.get("ticker") or "")
        if not t:
            ng.append("  [NG-69 セグメント成長率の上書き] ticker が空の行がある")
            continue
        if t in seen:
            ng.append(f"  [NG-69 セグメント成長率の上書き] {t}: 同じ銘柄の行が2つある")
        seen.add(t)
        if not str(e.get("reason") or "").strip():
            ng.append(f"  [NG-69 セグメント成長率の上書き] {t}: 理由（reason）が空。理由が無い上書きは受け付けない（規則の値を使う）")
        if not isinstance(e.get("growth"), (int, float)):
            ng.append(f"  [NG-69 セグメント成長率の上書き] {t}: growth が数でない")
        for k in ("by", "date", "review_by"):
            if not str(e.get(k) or "").strip():
                ng.append(f"  [NG-69 セグメント成長率の上書き] {t}: {k} が空")
        rb = str(e.get("review_by") or "")
        try:
            if rb and date.fromisoformat(rb) < today:
                warn.append(f"  [WARN-69 セグメント成長率の上書きの期限切れ] {t}: review_by={rb} を過ぎた（値は使い続ける。見直して期限を延ばすか台帳から外す）")
        except ValueError:
            ng.append(f"  [NG-69 セグメント成長率の上書き] {t}: review_by が日付でない（{rb}）")
    return ng, warn


def accepted_overrides(path: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """受け付ける上書き（理由が空・成長率が数でない行は除く）。ticker → 行"""
    out: Dict[str, Dict[str, Any]] = {}
    for e in load_overrides(path):
        if str(e.get("reason") or "").strip() and isinstance(e.get("growth"), (int, float)) and e.get("ticker"):
            out[str(e["ticker"])] = e
    return out


def effective(ticker: str, root: str = REPO_ROOT, overrides: Optional[Dict[str, Dict[str, Any]]] = None) -> Optional[Dict[str, Any]]:
    """銘柄の重み付き成長率。{value, source: 'override'|'rule', rule, override}。上書きも規則の材料も無ければ None"""
    ov = (overrides if overrides is not None else accepted_overrides()).get(ticker)
    rule = rule_value(annual_revenues(ticker, root), *analyst_growth(ticker, root))
    if ov is not None:
        return {"value": float(ov["growth"]), "source": "override", "rule": rule, "override": ov}
    if rule is not None:
        return {"value": rule["value"], "source": "rule", "rule": rule, "override": None}
    return None
