"""
common/iv_withheld.py
意図して理論株価を出していない銘柄の判定（latest.json の basis_recast_pending）

組み替えの後の基準でそろうFCFの点が足りない銘柄（HON・APP など、ANNUAL-BASIS-GENERATION-1 / QUARTERLY-BASIS-MIX-1）は、
pipeline.py::mask_iv_for_pending が理論株価・上昇余地を None にし、basis_recast_pending に理由を書く。
読み手（TAIL のレビュー・シナリオ、System Health）が「出していない」と「壊れて欠けている」を区別するための1か所。
"""
from __future__ import annotations

from typing import Optional


def withheld_reason(latest: Optional[dict]) -> Optional[str]:
    """理論株価を意図して出していなければ、その理由の文。そうでなければ None（理論株価が None でも、印が無ければ欠けている扱い）"""
    if not isinstance(latest, dict):
        return None
    bp = latest.get("basis_recast_pending")
    if isinstance(bp, dict) and bp.get("label"):
        return str(bp["label"])
    return None
