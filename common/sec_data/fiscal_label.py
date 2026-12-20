"""年度ラベル（会計年度のキー）の規則の1か所（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7a、2026-12-20）。

`annual_{年}.json` の年と `quarterly_{年}Q{n}.json` のキーは、parser と Layer3（年次・四半期の置き換え）が同じこのファイルの規則で作る・確かめる。

年次: 期末日と会計年度末月・決算アンカー日から年度を決める（`determine_fiscal_year`。アンカー日ウィンドウ方式）。
  本人の10-K の fy タグを年度のキーに採る場合の安全判定（`own_override_is_safe`・`is_boundary_collision`）もここ。
四半期: 10-Q の (fy, fp) がそのままキー（`quarterly_label`）。同じ (fy, fp) に複数の期末が載る
  （当期と前年同期の再掲）ときは、期末が最も新しい期を代表にする（`quarterly_period_ends`）。決算期変更・52/53週で
  `determine_fiscal_year` とずれる四半期（ELF・RCAT・AVAV ほか）も、この規則が fy タグどおりにキーを作る。

測定（2026-12-20、101銘柄）: 年次 1,144 ファイル（期末が決まったもの）で `annual_label` が全部一致、
四半期 1,988 ファイルで `quarterly_period_ends` が全部一致（fy タグ由来の 27 本を含む）。
"""
from __future__ import annotations

import collections
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, NamedTuple, Optional, Sequence, Tuple

from .tag_definitions import NET_INCOME_CANDIDATES

# 売上の候補タグ（優先順位順）。parser の XBRL_MAPPING["revenue"] もこの1か所を使う
REVENUE_TAGS: Tuple[str, ...] = (
    "Revenues",  # 最優先（最も汎用的）
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",  # SOUN等
    "RevenueFromContractWithCustomer",
    "SalesRevenueNet",
    "TotalRevenue",
    "RevenuesNetOfInterestExpense",  # 銀行向け（SOFI等）
)
# 会計年度末月・決算アンカー日の検出に使うタグ（純利益＋売上）
FISCAL_DETECTION_KEYS: List[str] = list(NET_INCOME_CANDIDATES) + list(REVENUE_TAGS)
# FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1: 真の境界衝突（決算期変更）とみなす最小の(月,日)循環距離。
# common/sec_data/fye_change_candidate_scan.py の MIN_CLUSTER_DISTANCE_DAYS と同じ値を使い、判定基準を一致させる
BOUNDARY_COLLISION_MIN_ANCHOR_DISTANCE_DAYS = 30


def detect_fiscal_end_month(us_gaap: dict, candidate_keys: Sequence[str]) -> int:
    """
    10-K（form完全一致・fp=="FY"）エントリのend月から、会計年度末月を検出する
    （最頻値を返す、デフォルト12）。

    ARCH-DATA-1ステージ2: parser.py::_detect_fiscal_end_month（10-K完全一致・
    10-K/A除外）とextract_key_facts.py::determine_fiscal_year_end（10-K/A含む
    startswith判定）の2系統に分かれていた検出ロジックをここに統一する。
    10-K/Aを含めると最頻値が変わり年度バケツ計算全体に波及する回帰が
    RCATで確認されているため（ARCH-DATA-1ステージ1実装時の検証）、
    10-K完全一致（10-K/A除外）をより保守的な基準として正本にする。

    candidate_keysは'us-gaap:'プレフィックス付き・なしのいずれでも受け付ける
    （呼び出し元ごとにタグ名の記法が異なるため）。

    [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]対応（案①）: form=="10-K"・
    fp=="FY"の条件だけでは、毎年の10-Kに再掲載される「Selected Quarterly
    Financial Data（未監査）」注記等の四半期比較値も同じform/fp属性を持つため
    集計に混入し、四半期エントリの反復再掲載が多い銘柄（ELF等）で真の年次月を
    量的に上回り最頻値が反転しうる。`_collect_own_data_annual()`・
    `detect_fiscal_anchor_date()`と同一の340-380日必須フィルタを追加し、
    真に年次（duration ~365日）のエントリのみを集計対象とする。

    Args:
        us_gaap: SEC XBRLデータ（facts["us-gaap"]相当の辞書）
        candidate_keys: 優先順位順のXBRLタグ名リスト（net_income+revenue等）

    Returns:
        int: 会計年度末の月（1-12、検出不可の場合はデフォルト12）
    """
    month_counts: Dict[int, int] = {}
    for raw_key in candidate_keys:
        xbrl_key = raw_key[8:] if raw_key.startswith("us-gaap:") else raw_key
        if xbrl_key not in us_gaap:
            continue
        for entry in us_gaap[xbrl_key].get("units", {}).get("USD", []):
            if entry.get("form") == "10-K" and entry.get("fp") == "FY":
                start = entry.get("start", "")
                end = entry.get("end", "")
                if not start or not end or len(start) < 10 or len(end) < 10:
                    continue
                try:
                    start_dt = datetime.strptime(start, "%Y-%m-%d")
                    end_dt = datetime.strptime(end, "%Y-%m-%d")
                except ValueError:
                    continue
                days = (end_dt - start_dt).days
                if not (340 <= days <= 380):
                    continue
                m = end_dt.month
                month_counts[m] = month_counts.get(m, 0) + 1
        if month_counts:
            break
    return max(month_counts, key=month_counts.get) if month_counts else 12


def _day_of_year(month: int, day: int) -> int:
    """(月,日)を基準うるう年(2000年)上の年内通算日(1-366)に変換する。
    2/29も基準年が閏年のため有効な日付として扱える"""
    return date(2000, month, day).timetuple().tm_yday


def _cluster_fiscal_anchor_candidates(
    day_counts: Dict[Tuple[int, int], int],
    merge_threshold_days: int = 7,
) -> list:
    """
    (月,日)の出現回数辞書を、年境界（12/31→1/1）をまたぐ循環距離で
    クラスタリングする（ARCH-DATA-1ステージ2: JNJ/TDY型対応）。

    52/53週企業は決算日が年によって12月末〜1月頭を往復するため、
    完全一致の(月,日)最頻値だけを見ると「12/28,12/29,12/30,12/31」
    （Dec側）と「1/1,1/2,1/3」（Jan側）に票が分散し、たまたま
    Jan側の特定の1日（例: 1/1固定）が単独最多になることがある。
    これをdetermine_fiscal_year()のアンカーに使うと、年境界を挟む
    候補年度の距離計算が「Dec31基準」と「Jan1基準」で逆転し、
    企業自身のfyタグと矛盾する年度判定になる（JNJ/TDYで実データ確認）。

    通算日(1-366)でソートし、隣接する点同士の循環距離が
    merge_threshold_days以内なら同一クラスタとして併合する
    （貪欲法。年境界をまたぐ併合も許可する）。

    Returns:
        list[list[tuple[int,int,int,int]]]: クラスタのリスト。
        各クラスタは (day_of_year, month, day, count) のリスト。
        入力が空の場合は空リストを返す。
    """
    points = []
    for (m, d), cnt in day_counts.items():
        points.append((_day_of_year(m, d), m, d, cnt))
    if not points:
        return []
    points.sort()
    n = len(points)
    if n == 1:
        return [points]

    gaps = []
    for i in range(n):
        cur = points[i][0]
        nxt = points[(i + 1) % n][0]
        gap = (nxt - cur) if i < n - 1 else (nxt + 366 - cur)
        gaps.append(gap)

    cut_positions = {i for i in range(n) if gaps[i] > merge_threshold_days}
    if not cut_positions:
        return [points]  # 全点が1つの循環クラスタにまとまる

    start = (min(cut_positions) + 1) % n
    rotated = points[start:] + points[:start]
    clusters = []
    current = [rotated[0]]
    for k in range(1, n):
        prev_original_index = (start + k - 1) % n
        if prev_original_index in cut_positions:
            clusters.append(current)
            current = []
        current.append(rotated[k])
    clusters.append(current)
    return clusters


def _collect_anchor_day_counts(us_gaap: dict, candidate_keys: Sequence[str]) -> Dict[Tuple[int, int], int]:
    """
    本人10-K annualエントリ（form in ("10-K","10-K/A")・fp=="FY"・
    340〜380日の真の年次期間）のend日から、(月,日)ごとの出現回数を集計する。

    detect_fiscal_anchor_date()・detect_fiscal_anchor_clusters()の共通部分
    （ARCH-DATA-1ステージ2 [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②で
    2関数に分岐する前の走査ロジックをここへ集約）。
    """
    day_counts: Dict[Tuple[int, int], int] = {}
    for raw_key in candidate_keys:
        xbrl_key = raw_key[8:] if raw_key.startswith("us-gaap:") else raw_key
        if xbrl_key not in us_gaap:
            continue
        for unit_type in ("USD", "shares", "USD/shares"):
            for entry in us_gaap[xbrl_key].get("units", {}).get(unit_type, []):
                if entry.get("form") not in ("10-K", "10-K/A") or entry.get("fp") != "FY":
                    continue
                start = entry.get("start", "")
                end = entry.get("end", "")
                if not start or not end or len(start) < 10 or len(end) < 10:
                    continue
                try:
                    start_dt = datetime.strptime(start, "%Y-%m-%d")
                    end_dt = datetime.strptime(end, "%Y-%m-%d")
                except ValueError:
                    continue
                days = (end_dt - start_dt).days
                if not (340 <= days <= 380):
                    continue
                key = (end_dt.month, end_dt.day)
                day_counts[key] = day_counts.get(key, 0) + 1
        if day_counts:
            break
    return day_counts


def _cluster_anchor_point(cluster: list) -> Tuple[int, int]:
    """クラスタ内エントリの加重中央値（実在しない場合はクラスタ内最頻値）をアンカー日とする"""
    weighted_points = []
    for doy, m, d, cnt in cluster:
        weighted_points.extend([(doy, m, d)] * cnt)
    weighted_points.sort()
    n = len(weighted_points)
    mid = n // 2
    if n % 2 == 1:
        _, month, day = weighted_points[mid]
    else:
        lower = weighted_points[mid - 1]
        upper = weighted_points[mid]
        if lower == upper:
            _, month, day = lower
        else:
            # 中央値がクラスタ内に実在しない(月,日)になる → クラスタ内最頻値を採用
            best_point = max(cluster, key=lambda p: p[3])
            month, day = best_point[1], best_point[2]
    return (month, day)


def detect_fiscal_anchor_date(us_gaap: dict, candidate_keys: Sequence[str]) -> Optional[Tuple[int, int]]:
    """
    本人10-K annualエントリ（form in ("10-K","10-K/A")・fp=="FY"・
    340〜380日の真の年次期間）のend日から、決算アンカー日（月+日）を
    検出する（ARCH-DATA-1ステージ2: アンカー日ウィンドウ方式の入力）。

    detect_fiscal_end_month()と同じcandidate_keys・us_gaapの走査パターンを
    共有する（片方のタグでエントリが見つかった時点で走査を打ち切る）。

    JNJ/TDY型対応（2026-07-17検証で発見・循環クラスタリング方式に変更）:
    単純な(月,日)完全一致の最頻値では、年境界をまたぐ企業のend日が
    Dec側とJan側に分散し、企業のfyタグと矛盾する年度判定を引き起こす。
    _cluster_fiscal_anchor_candidates()で年境界を考慮した循環クラスタに
    まとめた上で、最大クラスタ（合計出現数が最多）を採用し、その中央値
    （中央値がクラスタ内に実在しない場合はクラスタ内最頻値）をアンカー日とする。

    Args:
        us_gaap: SEC XBRLデータ（facts["us-gaap"]相当の辞書）
        candidate_keys: 優先順位順のXBRLタグ名リスト（net_income+revenue等）

    Returns:
        (anchor_month, anchor_day): 検出したアンカー日。
        該当エントリが1件もない場合はNone（呼び出し元は
        determine_fiscal_year()に anchor_month/anchor_day=None を渡し、
        従来の月のみ比較にフォールバックさせる）
    """
    day_counts = _collect_anchor_day_counts(us_gaap, candidate_keys)
    clusters = _cluster_fiscal_anchor_candidates(day_counts)
    if not clusters:
        return None

    best_cluster = max(clusters, key=lambda c: sum(p[3] for p in c))
    return _cluster_anchor_point(best_cluster)


def detect_fiscal_anchor_clusters(
    us_gaap: dict, candidate_keys: Sequence[str], min_support: int = 2
) -> List[Tuple[int, int]]:
    """
    [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②: detect_fiscal_anchor_date()と
    同一の(月,日)クラスタリング結果のうち、主anchor（最大クラスタ）以外で
    合計得票がmin_support以上の「有意な」クラスタのアンカー日を、era別決算期
    変更の追加候補（determine_fiscal_year()のextra_anchors引数）として返す。

    単一クラスタしか存在しない銘柄（実測105銘柄中100銘柄）は必ず空リストを
    返す。これによりdetermine_fiscal_year()に渡るextra_anchorsが空リストと
    なり、既存の計算結果と数学的に完全同一になることを設計上保証する
    （新規候補を追加するだけの加算的操作とし、既存の正しい判定を上書きする
    経路を作らない）。

    Args:
        us_gaap: SEC XBRLデータ（facts["us-gaap"]相当の辞書）
        candidate_keys: 優先順位順のXBRLタグ名リスト（net_income+revenue等）
        min_support: 追加候補として採用する最小クラスタ内合計得票数

    Returns:
        list[Tuple[int, int]]: 主クラスタ以外の(anchor_month, anchor_day)候補。
        単一クラスタの場合、または他クラスタがいずれもmin_support未満の場合は空リスト
    """
    day_counts = _collect_anchor_day_counts(us_gaap, candidate_keys)
    clusters = _cluster_fiscal_anchor_candidates(day_counts)
    if len(clusters) <= 1:
        return []

    best_cluster = max(clusters, key=lambda c: sum(p[3] for p in c))
    extra: List[Tuple[int, int]] = []
    for cluster in clusters:
        if cluster is best_cluster:
            continue
        support = sum(p[3] for p in cluster)
        if support >= min_support:
            extra.append(_cluster_anchor_point(cluster))
    return extra


def determine_fiscal_year(end_date, fiscal_end_month: int,
                           anchor_month: Optional[int] = None,
                           anchor_day: Optional[int] = None,
                           extra_anchors: Optional[Sequence[Tuple[int, int]]] = None) -> int:
    """
    期末日と会計年度末月から、その期間が属する会計年度を返す。

    ARCH-DATA-1ステージ2: anchor_month/anchor_day（detect_fiscal_anchor_date()
    で検出した決算アンカー日）が指定された場合、end_date.yearを中心に
    [year-1, year, year+1] の3候補年度それぞれでアンカー日を組み立て、
    end_dateとの日数差が最小の候補年度を採用する「アンカー日ウィンドウ方式」
    で判定する。旧来の「month > fiscal_end_month」片方向月比較は、
    12月決算企業でmonth>12が恒常的にFalseとなり年またぎ補正が原理的に
    機能しない欠陥と、52/53週企業の決算日前後変動・月境界またぎを
    扱えない欠陥の両方を持っていた（FY52WEEK-BUCKET-MISPLACE-1で判明）。

    [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②: extra_anchors（detect_fiscal_
    anchor_clusters()が返す、主anchor以外の有意なクラスタのアンカー日）が
    指定された場合、主anchor（anchor_month/anchor_day）とextra_anchorsの
    全候補から、同じ365日ウィンドウ探索でグローバルに最小距離の候補年度を
    採用する（実在する決算期変更を、era（年代）ごとに正しいanchorへ機械的に
    振り分ける）。extra_anchors省略時・空リスト時は主anchor単独のウィンドウ
    探索のみとなり、本引数追加前と数学的に完全同一の計算になる。

    anchor_month/anchor_day省略時、または最小日数差が60日を超える場合
    （未知の異常パターンへの安全弁）は、従来の月のみ比較にフォールバックし
    WARNログを出力する（silent failさせない）。

    Args:
        end_date: datetime.date または datetime.datetime
        fiscal_end_month: 会計年度末の月（1-12）
        anchor_month: 決算アンカー日の月（省略時は月のみ比較にフォールバック）
        anchor_day: 決算アンカー日の日（省略時は月のみ比較にフォールバック）
        extra_anchors: 主anchor以外に探索するアンカー日候補のリスト
                       （[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②）

    Returns:
        int: 会計年度（西暦4桁）

    Examples:
        AAPL (fiscal_end_month=9):  end_date=2024-12-28 → 2025
        MSFT (fiscal_end_month=6):  end_date=2024-09-30 → 2025
        NVDA (fiscal_end_month=1):  end_date=2025-04-27 → 2026
        Dec  (fiscal_end_month=12): end_date=2025-03-31 → 2025
        CDNS (fiscal_end_month=12, anchor=(12,31)): end_date=2015-01-03 → 2014
    """
    def _month_only_fallback() -> int:
        if end_date.month > fiscal_end_month:
            return end_date.year + 1
        return end_date.year

    if anchor_month is None or anchor_day is None:
        return _month_only_fallback()

    end_date_only = end_date.date() if isinstance(end_date, datetime) else end_date

    anchors = [(anchor_month, anchor_day)]
    if extra_anchors:
        anchors.extend(extra_anchors)

    best_year = None
    best_diff = None
    for a_month, a_day in anchors:
        for candidate_year in (end_date_only.year - 1, end_date_only.year, end_date_only.year + 1):
            try:
                candidate = date(candidate_year, a_month, a_day)
            except ValueError:
                if (a_month, a_day) == (2, 29):
                    candidate = date(candidate_year, 2, 28)  # 非うるう年フォールバック
                else:
                    continue
            diff = abs((end_date_only - candidate).days)
            if best_diff is None or diff < best_diff:
                best_diff = diff
                best_year = candidate_year

    if best_year is not None and best_diff <= 60:
        return best_year

    print(f"[WARN] determine_fiscal_year: アンカー日ウィンドウ判定の最小日数差が"
          f"60日を超えたため月のみ比較にフォールバックします "
          f"(end_date={end_date_only}, fiscal_end_month={fiscal_end_month}, "
          f"anchor=({anchor_month},{anchor_day}), best_diff={best_diff})")
    return _month_only_fallback()


class FiscalContext(NamedTuple):
    """銘柄の決算期の検出結果（年度ラベルを作る入力）"""
    fiscal_end_month: int
    anchor_month: Optional[int]
    anchor_day: Optional[int]
    extra_anchors: List[Tuple[int, int]]


def detect_context(us_gaap: dict, candidate_keys: Optional[Sequence[str]] = None) -> FiscalContext:
    """company_facts の us-gaap から決算期の検出結果を作る（parser の `_parse_raw_data` と同じ3つの検出）"""
    keys = list(candidate_keys) if candidate_keys is not None else FISCAL_DETECTION_KEYS
    anchor = detect_fiscal_anchor_date(us_gaap, keys)
    am, ad = anchor if anchor else (None, None)
    return FiscalContext(detect_fiscal_end_month(us_gaap, keys), am, ad, detect_fiscal_anchor_clusters(us_gaap, keys))


def annual_label(ctx: FiscalContext, end_date) -> int:
    """期末日（'YYYY-MM-DD' または date）が属する会計年度（年次ファイルの年）"""
    if isinstance(end_date, str):
        end_date = datetime.strptime(end_date[:10], "%Y-%m-%d")
    return determine_fiscal_year(end_date, ctx.fiscal_end_month, ctx.anchor_month, ctx.anchor_day, ctx.extra_anchors)


def quarterly_label(fy: Any, fp: str) -> str:
    """四半期ファイルのキー（10-Q の fy タグ＋fp。例 '2024Q1'）"""
    return f"{fy}{fp}"


def quarterly_period_ends(us_gaap: dict, candidate_keys: Optional[Sequence[str]] = None) -> Dict[str, str]:
    """四半期のキー → その期末日。10-Q（fp が Q1〜Q3）の (fy, fp) ごとに、期末が最も新しいものを代表にする
    （当期と前年同期の再掲が同じ (fy, fp) に載るため）。parser が四半期のキーを作る規則と同じ"""
    keys = list(candidate_keys) if candidate_keys is not None else FISCAL_DETECTION_KEYS
    out: Dict[str, str] = {}
    for k in keys:
        for _unit, entries in ((us_gaap.get(k) or {}).get("units") or {}).items():
            for e in entries:
                if e.get("form") == "10-Q" and e.get("fp") in ("Q1", "Q2", "Q3") and e.get("fy") and e.get("end"):
                    key = quarterly_label(e["fy"], e["fp"])
                    if key not in out or e["end"] > out[key]:
                        out[key] = e["end"]
    return out


def annual_fy_tag_ends(us_gaap: dict, candidate_keys: Optional[Sequence[str]] = None) -> Dict[int, set]:
    """年次の fy タグ → その10-K（fp=FY）の期末日の集合。本人の10-K の fy タグを年度のキーに採る年
    （小売の1月決算の「fy=2012 で期末が 2013-01-31」など、fy タグが期末の年とずれる）を、ラベルの規則に含めるために持つ"""
    keys = list(candidate_keys) if candidate_keys is not None else FISCAL_DETECTION_KEYS
    out: Dict[int, set] = collections.defaultdict(set)
    for k in keys:
        for _unit, entries in ((us_gaap.get(k) or {}).get("units") or {}).items():
            for e in entries:
                if e.get("form") == "10-K" and e.get("fp") == "FY" and e.get("fy") and e.get("end"):
                    out[int(e["fy"])].add(e["end"])
    return dict(out)


QUARTER_END_TOLERANCE_DAYS = 7  # 52/53週の期末の1日・数日のずれ（AVAV の 01-30 と 01-31 など）


class FiscalLabels(NamedTuple):
    """Layer3 側が使う入れ物: 銘柄の決算期の検出結果・四半期のキー → 期末日・年次の fy タグ → 期末日"""
    ctx: FiscalContext
    quarter_ends: Dict[str, str]
    annual_fy_ends: Dict[int, set] = {}

    def annual_matches(self, year: Any, end: str) -> bool:
        try:
            y = int(year)
            return annual_label(self.ctx, end) == y or end in self.annual_fy_ends.get(y, ())
        except (TypeError, ValueError):
            return False

    def quarter_matches(self, key: str, end: str) -> bool:
        q = self.quarter_ends.get(key)
        if q is None:
            return False
        try:
            return abs((date.fromisoformat(q[:10]) - date.fromisoformat(end[:10])).days) <= QUARTER_END_TOLERANCE_DAYS
        except ValueError:
            return q == end


def labels_from_company_facts(company_facts: Optional[dict]) -> Optional[FiscalLabels]:
    """company_facts.json（`facts` を持つ辞書）から作る。読めなければ None（Layer3 側は確かめを飛ばす）"""
    try:
        us_gaap = company_facts["facts"]["us-gaap"]
    except (KeyError, TypeError):
        return None
    return FiscalLabels(detect_context(us_gaap), quarterly_period_ends(us_gaap), annual_fy_tag_ends(us_gaap))


def anchors_far_apart(end_date_a: str, end_date_b: str) -> bool:
    """2つの end_date の (月,日) だけを比べ、暦年をまたぐ循環距離が BOUNDARY_COLLISION_MIN_ANCHOR_DISTANCE_DAYS を超えるか。
    「生fyタグが違う・end_dateも違う」だけでは足りず（ADSK/AVAV/CRM/CAKE 等の固定決算日企業では「同じ (月,日)・隣の暦年」が頻出する。
    fy タグの年ズレ＝WARN-23 の既知パターン）、決算日そのものが動いたかを見る"""
    try:
        dt_a = datetime.strptime(end_date_a, "%Y-%m-%d")
        dt_b = datetime.strptime(end_date_b, "%Y-%m-%d")
    except ValueError:
        return False
    diff = abs(_day_of_year(dt_a.month, dt_a.day) - _day_of_year(dt_b.month, dt_b.day))
    return min(diff, 366 - diff) > BOUNDARY_COLLISION_MIN_ANCHOR_DISTANCE_DAYS


def is_boundary_collision(existing_end: Optional[str], existing_fy_tag: Optional[int],
                          own_end: str, own_fy_tag: Optional[int]) -> bool:
    """FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1: 既存側（フォールバック採用済み）と本人データ側が真の境界衝突（決算期変更、RCAT型）か。
    すべて満たすときだけ True: ①既存側の end がある ②既存側の fy タグがあり本人側と違う ③end が違う ④(月,日) が十分離れている"""
    if existing_end is None or existing_fy_tag is None:
        return False
    if existing_fy_tag == own_fy_tag:
        return False
    if existing_end == own_end:
        return False
    return anchors_far_apart(existing_end, own_end)



def own_override_is_safe(year: int, own_end_date: str, fiscal_end_month: int,
                           annual_end_dates: Dict[int, str], annual_durations: Dict[int, Any],
                           annual_accn: Dict[int, str], accn_reportdate: Dict[str, str],
                           anchor_month: Optional[int] = None, anchor_day: Optional[int] = None,
                           is_instant: bool = False,
                           extra_anchors: Optional[List[tuple]] = None,
                           existing_fy_tag: Optional[int] = None,
                       own_fy_tag: Optional[int] = None) -> bool:
    """
    本人データによる上書きが安全か判定する。

    フォールバック（determine_fiscal_year()ベースのtie-break）が既にこの年度キーに
    「別の真の年次期間として自己無矛盾な、正規の年次データ（340-380日）」を
    採用済みの場合は上書きしない。

    WMTの実例で発覚: WMTの真のFY2010データ（$408,214M、end=2010-01-31）が、
    WMT自身のfiling原本内でfy=2009と誤りタグ付けされている（比較年度再掲ではなく
    原本自体の誤り）。この1件だけを見るとDELLのFY2019パターン（本人データの
    fyタグがdetermine_fiscal_year()の計算結果と食い違う正当なケース）と区別が
    つかないが、上書き先のfy=2009キーには既に自己無矛盾な真のFY2009年次データ
    （$404,374M、end=2009-01-31、reportDateとの一致はないがdetermine_fiscal_year()
    computed_year==2009と自己整合）が存在しており、無条件上書きするとこの正しい
    データを破壊してしまう。DELLの場合、上書き前のfallback値は90日間スタブ
    （determine_fiscal_year()の計算結果がキーと一致しない）であり本チェックには
    引っかからず、正しく上書きされる。

    ARCH-DATA-1ステージ2（設計変更）: 旧実装は「月またぎ補正
    (end_date.month > fiscal_end_month による+1)なしで自己整合する場合のみ
    安全とみなす」事前フィルタ（no_crossing_needed = existing_end_dt.month
    <= fiscal_end_month）を持っていたが、これはdetermine_fiscal_year()本体
    と同じ「月のみ比較」欠陥を共有しており、12月決算企業では
    month<=12が恒常的にTrueとなり事前フィルタが機能しない欠陥があった
    （CDNS FY2015のtotal_assets/revenueがFY2014値のまま誤って保持され続ける
    実害を確認済み）。determine_fiscal_year()自体がアンカー日ウィンドウ方式
    に置き換わり、月境界をまたぐか否かに関わらず「end_dateに最も近いアンカー日
    候補年度」を正しく計算できるようになったため、事前フィルタ自体を廃止し、
    統一版determine_fiscal_year()の計算結果とyearの一致判定のみで安全性を
    判定する（IOT型の52/53週誤配置とWMT型の自己整合データの区別は
    アンカー日ウィンドウ方式が両方とも正しく解決するため、月またぎの有無で
    場合分けする必要がなくなった）。

    ARCH-DATA-1残課題④（instant fact対応、VZ型の発覚）: 「existing_end ==
    own_end_date → 同一期間なので上書き安全」という最初のショートカットは
    duration factでは「同一期間を指す2つの候補タグは同じ概念の別名表記
    （WMT Revenues/SalesRevenueNet等）である可能性が高い」という前提の下で
    成立するが、instant fact（BS項目）ではこの前提が成立しない。BS項目は
    同一会計年度内であれば異なるタグ（例: ShortTermBorrowings＝短期借入金と
    LongTermDebtCurrent＝長期債務の流動化部分）でもend_dateが機械的に一致
    するため、このショートカットが「別概念の値」を安全と誤判定してしまう
    （VZの実例: xbrl_keys優先順位1位のShortTermBorrowings本人データ$441M
    が、freshness選定で勝っていたLongTermDebtCurrent本人データ$18,618M
    〈同一end_date〉を誤って上書きし、Net Debtが約$18.6B過小評価される
    回帰を検出）。instant fact向け呼び出し（is_instant=True）ではこの
    ショートカットをスキップし、後続のaccnベースの判定（既に別の本人データ
    が採用済みか）のみで安全性を判定する。
    """
    existing_end = annual_end_dates.get(year)
    if existing_end is None:
        return True  # フォールバックに何もない → 上書きして問題ない
    if not is_instant and existing_end == own_end_date:
        return True  # 同一期間 → 実質的に同じ値のはず（duration factのみ。上記docstring参照）

    existing_accn = annual_accn.get(year)
    if existing_accn is not None and accn_reportdate.get(existing_accn) == existing_end:
        # [[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-MISSELECT-1]] CRM型対応:
        # 既存エントリが自accnの本人データ（reportDateとend_dateが一致）で
        # あっても、その生fyタグ〈existing_fy_tag〉がこのyearバケツ自体と
        # 食い違っている場合（WARN-23と同種の「fyタグ裏取り不一致」）は、
        # 本バケツにとっての正当な本人データとは限らない。CRM(2011)実例:
        # end=2011-01-31（fy=2010タグ）がdetermine_fiscal_year()で偶然
        # year=2011バケツに計算され、本来year=2011の本人データである別accn
        # ・別タグの候補（own_fy_tag==2011で一致）を誤ってブロックしていた。
        # own_fy_tag側がyearと一致する〈真にこのバケツ向けの本人データ〉場合
        # に限り、この短絡判定をスキップして通常の安全確認へフォールスルー
        # する（existing_fy_tag/own_fy_tag省略時は従来通りFalseを返す。
        # WMT型〈existing_fy_tag==yearで自己整合〉はこの分岐に入らず、
        # 従来通りFalseで保護され続ける）。
        if not (existing_fy_tag is not None and existing_fy_tag != year
                and own_fy_tag is not None and own_fy_tag == year):
            return False  # 既に別の本人データが採用済み → 上書きしない（タグ優先順位を尊重）

    existing_days = annual_durations.get(year)
    if existing_days is not None and 340 <= existing_days <= 380:
        try:
            existing_end_dt = datetime.strptime(existing_end, '%Y-%m-%d')
        except ValueError:
            return True
        if determine_fiscal_year(existing_end_dt, fiscal_end_month, anchor_month, anchor_day,
                                  extra_anchors) == year:
            return False  # 既存エントリは別の真の年次データとして自己無矛盾に存在する

    return True
