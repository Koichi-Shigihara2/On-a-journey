"""FCF の基準・成長の上限が大きく動いた印（[[TANUKI-FCF-BASE-SWING-1]]。仕様は docs/architecture/TANUKI_FCF_BASE_SWING_STEP0.md §7）。

参考表示だけ。理論株価・判定・funda・stage には使わない。判定はこのファイルの1か所。読むのは stock.html と score_watcher.py。
  - base: 理論株価の計算が実際に使った FCF の基準（components.fcf_base_used）が前回の公開から ±30% 以上動いた
    （fcf_base.base_fcf は外れ値の除外・R&D の資本化の前の値で、使った値と違う。2026-12-16 に ORCL で取り違えを直した。CHAT_RULES 事例49）
  - cagr_max: 逓減モデルとの混合 s の段（0／途中／1）が前回から変わった、または CAGR_max（growth_sanity.cagr_trigger_max）が
    前回から ±20 ポイント以上動いた（s は CAGR_max が 0.50 を超えるまで 0 なので、段だけでは 15%→50% を拾えない）
印は、動いた後の値が変わらない間は持ち越す（同じ日の2回目の実行や翌日の実行で消えないように）。
値が次に動けば（次の決算など）消えるか、新しい印に置き換わる。
"""
from __future__ import annotations

import math
from typing import Any, Optional

from growth_sanity import cagr_trigger_max

BASE_SWING_RATIO = 0.30
CAGR_MAX_SWING = 0.20    # CAGR_max が前回から何ポイント以上動いたら印（±）
KEY = "fcf_swing"


def _stage(s: Optional[float]) -> Optional[str]:
    if s is None:
        return None
    return "median" if s <= 0.0 else "decay" if s >= 1.0 else "mix"


def _read(doc: dict) -> dict:
    """latest.json の形（または書く直前の dict）から、比べる値を取り出す"""
    fb = doc.get("fcf_base") or {}
    gs = doc.get("growth_sanity") or {}
    return {
        "base": (doc.get("components") or {}).get("fcf_base_used"),
        "method": fb.get("method"),
        "stage": _stage(gs.get("growth_blend_s")),
        "cagr_max": cagr_trigger_max(doc.get("phase1_growth_original"), gs.get("rev_cagr_3yr"), gs.get("rev_cagr_5yr")),
    }


def _same(a: Optional[float], b: Optional[float]) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=1e-6)


def build(prev: Optional[dict], cur: dict, date: str) -> Optional[dict]:
    """prev＝書き換える前の latest.json（無ければ None）、cur＝今回の値。印が無ければ None。"""
    if not isinstance(prev, dict):
        return None
    before, after = _read(prev), _read(cur)
    carried = prev.get(KEY) or {}
    out: dict[str, Any] = {}

    b, a = before["base"], after["base"]
    if b is not None and a is not None and not _same(a, b) and abs(a - b) >= BASE_SWING_RATIO * abs(b):
        out["base"] = {"date": date, "before": b, "after": a,
                       "method_before": before["method"], "method_after": after["method"]}
    elif "base" in carried and _same(carried["base"].get("after"), a):
        out["base"] = carried["base"]

    sb, sa = before["stage"], after["stage"]
    xb, xa = before["cagr_max"], after["cagr_max"]
    moved = xb is not None and xa is not None and abs(xa - xb) >= CAGR_MAX_SWING - 1e-9
    if sb is not None and sa is not None and (sb != sa or moved):
        out["cagr_max"] = {"date": date, "before": before["cagr_max"], "after": after["cagr_max"],
                           "stage_before": sb, "stage_after": sa}
    else:
        c = carried.get("cagr_max")
        if c and c.get("stage_after") == sa and _same(c.get("after"), after["cagr_max"]):
            out["cagr_max"] = c
    return out or None
