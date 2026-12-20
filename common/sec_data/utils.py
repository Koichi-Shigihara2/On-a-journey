"""
共通ユーティリティ関数
"""
import hashlib
import json
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple


def compute_snapshot_hash(data: Dict[str, Any]) -> str:
    """fixed_registry.jsonのsnapshot_hash算出方式（[[SEC-DATA-REDESIGN-
    OPERATIONAL-POLICY-1]]）。annual_{year}.jsonの内容全体を
    sort_keys=Trueで正規化してからSHA-256を取る。fixed_registry.json
    生成時（Stage 1一括登録）・report_consistency_check.py CHECK-31
    （不一致検知）の両方から参照する単一実装（重複実装を避ける）。

    ticker/period/formのような不変メタ情報も含めてハッシュ化対象とする
    （これらは対象パスごとに恒久固定のため除外の必要がなく、除外ロジックを
    足すことでの実装ミスの余地を避けるため）。`parsed_at`のような揮発性
    タイムスタンプはannual_{year}.jsonファイル自体には含まれない
    （save_parsed_data()が年次ファイルへ書き込まないため）ことを実測確認
    済みで、再パース実行のたびの偽陽性は発生しない。
    """
    canonical = json.dumps(data, sort_keys=True, ensure_ascii=False)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# parser.py::_apply_fixed_registry_freeze()がfields_snapshotの各フィールドを
# 探索するカテゴリ順（同メソッドとCHECK-31で共有する単一定義）。
FIXED_REGISTRY_CATEGORIES = ("bs", "pl", "cf", "shares", "other")

# 凍結の規則（[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段1の残り、2026-11-03）。説明は SYSTEM_MAP.md の fixed_registry の節の1か所。
# 凍結するのは申告の値（入力）だけ。計算した値は凍結せず、凍結した入力から毎回作る。
# fields_snapshot に入れてはいけない項目（計算した値・もう書かない項目）。parser の凍結とテストが読む
FREEZE_FORBIDDEN_FIELDS = frozenset({
    "free_cash_flow",                  # 計算した値（common/sec_data/fcf.py）
    "fcf_method",                      # 計算の旗（2026-11-02からparserは書かない）
    "finance_lease_payments_applied",  # 同上
    "finance_lease_payments",          # 2026-11-02からparserは取らない（FCFの式に使わない）
})
# 逆算した値（provenanceのderived）を凍結した入力から作り直す項目: {項目: (区分, 引かれる数, 引く数)}。
# 式は parser の _backfill_gross_profit_from_revenue_cogs・_backfill_total_liabilities_via_identity と同じ。
# 入力が無く逆算の値そのものを凍結する年は、fixed_registry のエントリの frozen_derived（項目の一覧）に書く（「逆算の凍結」の印）
FREEZE_DERIVED_RECOMPUTE = {
    "gross_profit": ("pl", "revenue", "cost_of_revenue"),
    "total_liabilities": ("bs", "total_assets", "stockholders_equity"),
}
# 逆算の値を持ちうる項目（凍結するなら frozen_derived が要る）。operating_income は作り直しの式が複数のため FREEZE_DERIVED_RECOMPUTE に無い
FREEZE_DERIVABLE_FIELDS = frozenset(FREEZE_DERIVED_RECOMPUTE) | {"operating_income"}


def compute_fields_snapshot_hash(data: Dict[str, Any], fields: Sequence[str]) -> str:
    """fixed_registry.jsonの`fields_snapshot_hash`算出方式
    （[[CHECK31-WHOLE-FILE-HASH-VS-DIFF-FREEZE-1]]）。

    凍結機構（parser.py::_apply_fixed_registry_freeze()）が強制復元する
    範囲＝fields_snapshotの各フィールドについて、最初に見つかったカテゴリ・
    値・`{category}_provenance`の該当エントリのみをハッシュ化する。
    凍結機構は差分適用方式でfields_snapshot外の新規フィールドを通す設計の
    ため、ファイル全体のハッシュ（compute_snapshot_hash）で比較すると
    parser.pyへフィールドを追加しただけで凍結年度が全てNG化していた。
    フィールドが見つからない場合は`category=None`として含める（欠落も
    ハッシュ不一致として検知される）。
    """
    picked = {}
    for field in sorted(set(fields)):
        rec = {"category": None, "value": None, "provenance": None}
        for category in FIXED_REGISTRY_CATEGORIES:
            cat = data.get(category) or {}
            if field in cat:
                rec = {
                    "category": category,
                    "value": cat[field],
                    "provenance": (data.get(f"{category}_provenance") or {}).get(field),
                }
                break
        picked[field] = rec
    canonical = json.dumps(picked, sort_keys=True, ensure_ascii=False)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
