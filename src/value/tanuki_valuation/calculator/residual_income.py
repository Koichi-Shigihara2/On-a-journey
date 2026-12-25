"""
TANUKI VALUATION - 残余利益モデル（金融〈融資の会社〉の ROTCE ベースの評価。併記。判定には使わない）

[[RESIDUAL-INCOME-MODEL-1]]（2026-12-26の実装、決定は docs/architecture/RESIDUAL_INCOME_STEP0.md「決定」）。
TANUKI VALUATION は DCF の数字を比べる画面で、ROTCE で比べたほうがよい業態には ROTCE ベースの評価を併記する（2026-12-25 Koichi）。
メインの理論株価・判定・SCORE・通知はこの値を読まない（tests/test_residual_income.py で固定）。
[[TANUKI-FIN-2]]（FCFE の株主資本の DCF）を置き換える。FCFE は成長率が ROE を上回ると計算不能になる（SOFI）ため廃止した。

  価値 = 有形株主資本（TCE） + Σ_t (ROTCE_t − Ke) × TCE_{t−1} / (1+Ke)^t
  TCE_t = TCE_{t−1} × (1 + ROTCE_t)（全部残す仮定。SOFI は無配。増資は含めない）
  1株 = 価値 ÷ 希薄化後株式数

材料（新しい計算は作らない）:
  - TCE・TTM の ROTCE・会社の長期目標・ガイダンス: common/sec_data/rotce.py が書く docs/common/sec_data/rotce/{T}.json
    （current.tce・current.rotce_ttm・company_reported.long_term_target/guidance）
  - 資本コスト Ke: メインの理論株価と同じ Rm（valuation["wacc"]["market_return"]、10%固定・βなし）。
    割引率の規則を1つにする（2026-12-15 の逆算 reverse_g と同じ理由）
  - 株数: components.diluted_shares（メインの理論株価と同じ）
  - 対象: 業種のマスターの financial が true で保険でない銘柄（is_financial_institution_ticker、FCFE と同じ判定を1か所に）

ROTCE の道筋（2つ）:
  R2（メイン）: 今の TTM ROTCE から、会社の長期目標の下限との中間へ 5年で直線で動かし、5年目で打ち切る
                （6年目以降の残余利益は0 = 競争で超過利益が消える）。目標が無いときは今の値のまま。
  R1（参考）  : 5年で会社の長期目標（下限・上限の2本）へ直線で上げ、10年目まで保ち、11〜20年目は Ke へ直線で下げ、
                20年目以降は0。会社の目標が実現する場合のシナリオで、メインの理論株価には使わない。
"""

import json
import os
from typing import Any, Dict, List, Optional

_REPO_ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".."))
ROTCE_DIR = os.path.join(_REPO_ROOT, "docs", "common", "sec_data", "rotce")

R2_YEARS = 5          # R2: ROTCE を動かす年数（5年目で打ち切り）
R1_RAMP_YEARS = 5     # R1: 目標へ上げる年数
R1_HOLD_YEARS = 10    # R1: 目標を保つ最終年
R1_FADE_END = 20      # R1: Ke へ下げ終わる年（以降の残余利益は0）
PAYOUT_RATIO = 0.0    # 配当で出す割合（全部残す。SOFI は無配）


def is_financial_institution_ticker(ticker: str) -> bool:
    """残余利益モデルの対象か。業種のマスター（config/sector_master.json）の financial が true で、保険でない銘柄
    （[[SECTOR-MASTER-ADOPT-1]] 段3。保険は想定外なので除く）。JPM・GS は登録されるとマスターで自動的に対象になる"""
    from common.sector_master import master_entry, is_financial_ticker
    if not is_financial_ticker(ticker):
        return False
    industry = ((master_entry(ticker) or {}).get("industry") or "").lower()
    return "insurance" not in industry


def load_rotce_inputs(ticker: str, rotce_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """rotce.py の出力（docs/common/sec_data/rotce/{T}.json）から材料を読む。読めない・TCE が0以下・ROTCE が無いときは None"""
    path = os.path.join(rotce_dir or ROTCE_DIR, f"{ticker}.json")
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return None
    cur = d.get("current") or {}
    tce = cur.get("tce")
    rotce_now = cur.get("rotce_ttm")
    if not isinstance(tce, (int, float)) or tce <= 0 or not isinstance(rotce_now, (int, float)):
        return None
    cr = d.get("company_reported") or {}
    lt = cr.get("long_term_target") or {}
    gd = cr.get("guidance") or {}
    return {
        "tce": float(tce),
        "tce_quarter_end": cur.get("quarter_end"),
        "rotce_ttm": float(rotce_now),
        "rotce_ttm_basis": cur.get("rotce_ttm_basis"),
        "rotce_quarter": cur.get("rotce"),
        "target_low": lt.get("low"),
        "target_high": lt.get("high"),
        "target_source": lt.get("source"),
        "guidance_value": gd.get("value"),
        "guidance_period": gd.get("period"),
    }


def _interp(a: float, b: float, t: int, n: int) -> float:
    return a + (b - a) * t / n


def rotce_path_r2(rotce_now: float, target_low: Optional[float]) -> List[float]:
    """R2: 今の ROTCE から（今 + 目標の下限）÷ 2 へ R2_YEARS 年で直線。以降は無い（打ち切り）"""
    goal = (rotce_now + target_low) / 2 if isinstance(target_low, (int, float)) else rotce_now
    return [_interp(rotce_now, goal, t, R2_YEARS) for t in range(1, R2_YEARS + 1)]


def rotce_path_r1(rotce_now: float, target: float, ke: float) -> List[float]:
    """R1: 目標へ R1_RAMP_YEARS 年で上げ、R1_HOLD_YEARS 年まで保ち、R1_FADE_END 年までに Ke へ下げる"""
    out = []
    for t in range(1, R1_FADE_END + 1):
        if t <= R1_RAMP_YEARS:
            out.append(_interp(rotce_now, target, t, R1_RAMP_YEARS))
        elif t <= R1_HOLD_YEARS:
            out.append(target)
        else:
            out.append(_interp(target, ke, t - R1_HOLD_YEARS, R1_FADE_END - R1_HOLD_YEARS))
    return out


def present_value_of_residual_income(tce0: float, path: List[float], ke: float) -> float:
    """残余利益の現在価値の合計（path の外の年は0）"""
    tce = tce0
    pv = 0.0
    for t, r in enumerate(path, start=1):
        pv += (r - ke) * tce / (1 + ke) ** t
        tce = tce * (1 + r * (1 - PAYOUT_RATIO))
    return pv


def calculate_residual_income(
    tce: float,
    shares: float,
    ke: float,
    rotce_now: float,
    target_low: Optional[float] = None,
    target_high: Optional[float] = None,
) -> Dict[str, Any]:
    """残余利益モデル（銘柄非依存の共通関数）。メインは R2、参考に R1（目標の下限・上限）。
    available=False のときは reason だけ（呼び出し側は FCF の DCF のまま UNDETERMINED にする）"""
    base = {"tce": tce, "shares": shares, "cost_of_equity": ke, "rotce_ttm": rotce_now,
            "target_low": target_low, "target_high": target_high}
    if not shares or shares <= 0:
        return {"available": False, "reason": "diluted_shares_unavailable", **base}
    if not tce or tce <= 0:
        return {"available": False, "reason": "tce_nonpositive", **base}
    if ke is None or ke <= 0:
        return {"available": False, "reason": "cost_of_equity_invalid", **base}

    def _value(path):
        pv = present_value_of_residual_income(tce, path, ke)
        return {"intrinsic_value_total": tce + pv, "intrinsic_value_per_share": (tce + pv) / shares,
                "residual_income_pv_per_share": pv / shares}

    r2_path = rotce_path_r2(rotce_now, target_low)
    main = _value(r2_path)
    scenarios: Dict[str, Any] = {}
    for name, target in (("R1_low", target_low), ("R1_high", target_high)):
        if isinstance(target, (int, float)):
            scenarios[name] = {"target_rotce": target, **_value(rotce_path_r1(rotce_now, target, ke))}
    return {
        "available": True,
        "method": "residual_income_R2",
        "intrinsic_value_total": main["intrinsic_value_total"],
        "intrinsic_value_per_share": main["intrinsic_value_per_share"],
        "tce_per_share": tce / shares,
        "residual_income_pv_per_share": main["residual_income_pv_per_share"],
        "r2_goal_rotce": r2_path[-1],
        "r2_years": R2_YEARS,
        "scenarios": scenarios,
        **base,
    }
