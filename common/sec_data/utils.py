"""
共通ユーティリティ関数
"""
from datetime import date, timedelta
from typing import Any, Dict, Sequence, Tuple


PRIOR_YEAR_GAP_DAYS = (350, 380)  # 前年同期の期末の差（52週決算の371日までを含む）


def prior_year_by_end(values: Dict[str, Any]) -> Dict[str, Any]:
    """
    [[DUPLICATE-RULES-ZERO-EPIC-1]]: 期末（ISO日付）→値 から、各期末の「前年同期の値」を返す。
    行の位置で4つ前を取らず、期末の差が PRIOR_YEAR_GAP_DAYS（365に近い方）の期を探す。
    欠けた四半期があっても別の期と取り違えない。前年同期が無い期末は結果に入れない＝欠け。
    TTM・四半期・年次のどれでも使える（TTM の前年比、四半期の前年同期比、調整後EPSの前年比）。
    """
    lo, hi = PRIOR_YEAR_GAP_DAYS
    ends = {date.fromisoformat(k): v for k, v in values.items()}
    out: Dict[str, Any] = {}
    for d in ends:
        cand = [(abs((d - p).days - 365), pv) for p, pv in ends.items() if lo <= (d - p).days <= hi]
        if cand:
            out[d.isoformat()] = min(cand, key=lambda x: x[0])[1]
    return out


def quarters_in_trailing_window(
    quarters: Sequence[Tuple[str, Any]],
    fy_end: str,
    window_days: int = 370,
) -> list:
    """
    会計年度end日を起点に、trailing window_days日以内の四半期エントリの値を抽出する。

    暦年ラベル（end[:4]）での四半期グルーピングは非12月決算企業（KLAC/LRCX等）で
    誤判定を起こす（CHECK-QREV-FYE-1・DILUTION-FYE-1で同型バグとして独立に
    発見・修正されていた。ARCH-DATA-1残課題①として本関数へ一本化）。

    Args:
        quarters: (end日文字列, 値) のタプルのリスト（四半期エントリのみ・is_annual除外済み前提）
        fy_end: 年次end日文字列（ISO形式 "YYYY-MM-DD"）
        window_days: 窓の日数（デフォルト370日）

    Returns:
        list: window_start(=fy_end - window_days) < end <= fy_end を満たすエントリの値
              （入力の並び順を保持。ちょうど4件揃っているかの判定・合計/中央値等の
              集計方法は呼び出し元の責務とする——用途によって要件が異なるため）
    """
    fy_end_dt = date.fromisoformat(fy_end)
    window_start = fy_end_dt - timedelta(days=window_days)
    return [
        v for e, v in quarters
        if window_start < date.fromisoformat(e) <= fy_end_dt
    ]


# 年度ラベルの規則は fiscal_label.py の1か所（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7a、2026-12-20）。
# 既存の呼び出し（from common.sec_data.utils import determine_fiscal_year ほか）を壊さないよう、ここから再公開する
from .fiscal_label import (  # noqa: E402,F401
    _day_of_year, _cluster_fiscal_anchor_candidates, _collect_anchor_day_counts, _cluster_anchor_point,
    detect_fiscal_end_month, detect_fiscal_anchor_date, detect_fiscal_anchor_clusters, determine_fiscal_year,
)


def quarter_label(period_end: str, strict: bool = False) -> str:
    """期末日から暦の四半期の名前を作る（'2026-03-31' → '2026Q1'）。会計年度の名前ではない。

    [[DUPLICATE-RULES-ZERO-EPIC-1]] 段3: TAIL（edgar_rss_monitor・xbrl_segment_fetcher）と
    TANUKI（segment_growth_xbrl）の3つの同じ実装を1か所にした。
    strict=False（既定）: 日付として読めなければ入力をそのまま返す（TAILの従来の動き）。
    strict=True: 読めなければ ValueError（TANUKIの従来の動き）。
    """
    try:
        d = date.fromisoformat(period_end[:10])
        return f"{d.year}Q{(d.month - 1) // 3 + 1}"
    except Exception:
        if strict:
            raise
        return period_end
