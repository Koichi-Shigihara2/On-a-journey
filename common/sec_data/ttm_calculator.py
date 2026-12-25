"""
common/sec_data/ttm_calculator.py
責務: 直近4四半期を合算してTTM値を計算する（Rolling TTM系列）
出力: ttm/{ticker}_ttm_series.json（calc_ttm_series()/save_ttm_series()）

フェーズC（移行実装計画8章）: 入力元をnormalizer.py::normalize()の
戻り値（PascalCase、26フィールド）からlayer3_builder.py::
build_ticker_store()の戻り値（snake_case、Layer3の32フィールド）へ
切替済み。FLOW_FIELDS等の分類定数もsnake_caseへ統一した。
"""

import json
import logging
import os
from datetime import date, datetime, timedelta

from .contracts import validate_field_classification
from .retention import TTM_POINTS
from .utils import prior_year_by_end  # noqa: F401  前年同期の探し方の1か所（TTMの前年比もこれ）
from .layer3_builder import load_concept_definitions, get_field_entries
from .q4_implied import build_q4_implied_entries
from .fcf import CAPEX_NO_CF_LINE_MARK, CAPEX_TTM_NEGATIVE_MARK, free_cash_flow, ttm_capex

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(__file__)
TTM_DIR = os.path.join(BASE_DIR, "ttm")

# フロー系フィールド（4Q合算）。Layer3（config/sec_concept_definitions.json）
# のcategory="flow"に対応するsnake_caseフィールド名（17件）。
#
# [[TTM-FLOW-FIELDS-FROZENSET-NONDETERMINISTIC-1]]: frozensetはハッシュ
# ランダム化でイテレーション順序が実行のたびに変わり、`for field_name in
# FLOW_FIELDS:`（本ファイル下部、flow辞書構築ループ）で構築する各TTM
# エントリのキー順序がttm/{ticker}_ttm_series.json上で無関係なdiffを
# 発生させていたため、順序が決定的なtupleに変更した
# （validate_field_classification()はset(s)へ変換してから集合演算するため
# tuple化しても契約チェックへの影響なし。値・ロジックは変更しない純粋な
# 型変更）。
FLOW_FIELDS = (
    "operating_cash_flow", "investing_cash_flow", "financing_cash_flow",
    "capital_expenditure", "finance_lease_payments",
    "stock_based_compensation", "depreciation_and_amortization",
    "revenue", "gross_profit", "operating_income", "net_income",
    "research_and_development", "selling_and_marketing", "buyback",
    "eps_basic", "eps_diluted", "selling_general_and_administrative",
    # [[HYPECORE-STAGE-TIMESCALE-1]] 段B-3（2026-11-05）: 資本の使い方（定義v2）。1株配当は四半期の宣言額の合計
    "dividends_paid", "dividends_per_share", "equity_issuance_proceeds",
    "option_exercise_proceeds", "stock_issued_acquisitions",
)

# ストック系フィールド（最新Q末の値）。Layer3のcategory="stock"（14件）。
# CurrentAssets/CurrentLiabilities: GATE2-PHASE3B-1②で追加（貸借対照表項目の
# ためフロー〈4Q合算〉ではなくストック〈最新Q末の値〉分類が妥当。抽出はされて
# いたがFLOW/STOCK/SHARESいずれにも属さず消費者ゼロのままTTM出力から漏れて
# いた既知バグの是正）
#
# 【TTM-STOCK-FIELDS-DEAD-1 2026-07-18】この分類自体を実際に処理していた
# calc_ttm()/save_ttm()は本番未到達コードだったため削除した（本番経路は
# FLOW_FIELDSのみを扱うcalc_ttm_series()）。STOCK_FIELDSは以下2点のためだけに
# 残置している:
#   ① 下記validate_field_classification()の引数（Layer3フィールド定義の
#      全キーがFLOW/STOCK/SHARES/EXCLUDEDのいずれかに分類されることを
#      import時に保証する契約チェック。EXCLUDED_FIELDSへ統合すると
#      「意図的除外」の意味が変わってしまうため統合しない）
#   ② long_term_debt/shares_basic_weighted_avg/shares_diluted等は別経路
#      （reader.py・audit.py・quarterly_review_generator.py・
#      tail_dcf_bridge.py・pipeline.pyがnormalized JSONを直接読む）で
#      個別に生存しているため、それらの分類上の位置づけとしても意味を
#      保っている
STOCK_FIELDS = frozenset([
    "cash_and_equivalents", "short_term_debt", "long_term_debt",
    "deferred_revenue", "stockholders_equity", "total_assets",
    "current_assets", "current_liabilities",
    "short_term_investments", "total_liabilities",
    # [[ROTCE-PTBV-1]]（2026-10-10）: TCEの控除項目。TTM系列には出さない（ROTCEは
    # common/sec_data/rotce.pyがLayer3から直接読む）
    "goodwill", "intangible_assets_excl_goodwill", "preferred_stock", "minority_interest",
])

# 株式数フィールド（最新Q末の値）。Layer3のcategory="shares"（3件）。
# TTM-STOCK-FIELDS-DEAD-1 2026-07-18: STOCK_FIELDSと同じ理由
# （validate_field_classification()契約チェックのための残置）で
# calc_ttm_series()経由では使われない。個別実装（reader.py等）で別途生存。
SHARES_FIELDS = frozenset([
    "shares_diluted", "shares_basic_weighted_avg",
    "shares_outstanding_period_end_sec",
])

# 意図的にTTM出力対象外とするフィールド（GATE2-PHASE3B-1②で新設）。
# Layer3のcategory="excluded"（2件）。FLOW_FIELDS/STOCK_FIELDS/
# SHARES_FIELDSのいずれにも入れず、かつ「分類漏れ」として検知されない
# ようにするための明示的な除外リスト。
EXCLUDED_FIELDS = frozenset([
    # GrossProfit逆算用の内部計算専用フィールド。単独でTTM出力する意味が
    # ないため対象外は意図的。
    "cost_of_revenue",
    # reader.py::get_rpo_series()/get_rpo_context()がnormalized JSONを
    # 直接読む別経路で消費されるため、TTM層での分類は不要（GATE2-PHASE3B-1
    # 事前調査で確認済み。ttm.jsonを経由しないだけで実際には正常に消費されている）。
    "rpo",
    # [[STONKS-DEFICIT-REALITY-EPIC-1]] ②（2026-11-27）: 黒字化の予測のために営業利益へ足し戻す、現金を伴わない評価損益・減損。
    # common/profitability.py が Layer3 から直接読む（config/noncash_operating_items.json）。TTM出力には出さない
    "contingent_consideration_change", "goodwill_impairment", "intangible_impairment", "longlived_impairment",
])

# GATE2-PHASE3B-1②規約C: Layer3フィールド定義（config/
# sec_concept_definitions.json::fields、32キー）の全キーが上記4分類の
# いずれかに属することをモジュールロード時に検証する。新フィールド追加時に
# 分類を忘れると黙って出力から消える問題（CurrentAssets/CurrentLiabilities
# の実例）を、import時点で即座に検知するため。
_LAYER3_FIELD_DEFS = load_concept_definitions().get("fields", {})
validate_field_classification(_LAYER3_FIELD_DEFS, FLOW_FIELDS, STOCK_FIELDS, SHARES_FIELDS, EXCLUDED_FIELDS)

# Q4 implied生成本体はcommon/sec_data/q4_implied.py::build_q4_implied_entries()
# に集約済み（[[Q4-IMPLIED-CALC-TRIPLICATION-1]]対応、移行実装計画フェーズB）。
# BUG-TTM-Q4DUP-1（既存end日付との重複防止）は共有関数側に同等の実装として維持。
# CapExの符号は差し引きの前に abs（四半期・Q4は符号つき、[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段2）。
# 4四半期の合計が負の点は欠け（fcf.ttm_capex、印 capex_ttm_negative）


# ---------------------------------------------------------------------------
# Rolling TTM系列
# ---------------------------------------------------------------------------

def _select_anchors(all_end_dates: list[str], n_periods: int) -> list[str]:
    """
    anchor[0] = all_end_dates[0]（最新Q）
    anchor[i] = anchor[i-1] から約365日前に最も近い end_date

    許容差分: 305〜425日（365±60日）
    範囲外の場合はそのanchorをスキップ（n_periodsに満たなくても継続）。
    """
    if not all_end_dates:
        return []

    anchors: list[str] = [all_end_dates[0]]

    for _ in range(n_periods - 1):
        prev = anchors[-1]
        prev_date = date.fromisoformat(prev)

        best: str | None = None
        best_diff: int | None = None

        for d in all_end_dates:
            if d >= prev:
                continue
            gap = (prev_date - date.fromisoformat(d)).days
            if 305 <= gap <= 425:
                diff = abs(gap - 365)
                if best_diff is None or diff < best_diff:
                    best = d
                    best_diff = diff

        if best is None:
            break

        gap_actual = (prev_date - date.fromisoformat(best)).days
        if gap_actual < 305:
            logger.warning(
                "anchor gap too small: %s → %s (%d days)", prev, best, gap_actual
            )

        anchors.append(best)

    return anchors


# [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]: 連続性チェックの対象外
# フィールド。eps_basic/eps_dilutedはbuild_q4_implied_entries()の対象外
# （比率フィールドのため単純合算が数学的に無意味、q4_implied.py側のガード
# 対象外）という設計上の理由により、単独10-Qを提出しないほぼ全企業で
# Q4付近に構造的なギャップが生じる既知・実害なしの仕様（全母集団
# シミュレーションで99/105銘柄が誤検知することを確認済み）。
CONTIGUITY_CHECK_EXEMPT_FIELDS = frozenset(["eps_basic", "eps_diluted"])


def _last4_is_contiguous(last4: list[dict]) -> bool:
    """
    [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]: 採用した4四半期
    （end降順、last4[0]が最新）が実際に連続した約12ヶ月分かを検証する。

    条件（個々の四半期長〈end-start〉は判定基準に含めない。PEP等、決算暦
    特性により単一四半期が112日超と自然に長くなる正当なケースを誤検知
    するため）:
      - 合計スパン（last4[0]の end 〜 last4[3]の start）が305〜425日
      - 隣接四半期間の日数ギャップ・重複（newerのstart 〜 olderのend）が
        ±10日以内

    RCAT（標準タグの一時的空白）・KULR/FROG（開始日欠落等の異常エントリの
    混入）いずれのパターンもこの2条件で検知できることを全母集団
    シミュレーションで確認済み。不合格の場合は呼び出し元が「候補ゼロ」と
    同様に扱う（代替候補〈より古い4四半期〉の探索は行わない。KULRの試験
    実装で、探索が正規四半期を巻き添えで飛ばし約6ヶ月古いデータを現在
    時点のTTMとして無自覚に混入させる、除外より悪い結果を生むことが
    判明したため）。
    """
    try:
        span = (date.fromisoformat(last4[0]["end"]) - date.fromisoformat(last4[3]["start"])).days
        if not (305 <= span <= 425):
            return False
        for i in range(3):
            newer, older = last4[i], last4[i + 1]
            gap = (date.fromisoformat(newer["start"]) - date.fromisoformat(older["end"])).days
            if abs(gap) > 10:
                return False
        return True
    except (KeyError, TypeError, ValueError):
        return False


def _infer_start(end: str) -> str:
    return (date.fromisoformat(end) - timedelta(days=91)).isoformat()


def ttm_windows(entries: list[dict]) -> list[list[dict]]:
    """
    [[DUPLICATE-RULES-ZERO-EPIC-1]] 規則4: 四半期の値の列から、連続した4四半期の窓の一覧を返す（各窓は end の新しい順、
    窓の並びも最新が先）。連続は _last4_is_contiguous と同じ規則（305〜425日・隣接±10日）。欠けた四半期をまたぐ窓は入らない。

    entries: "end" を持つ dict（"start" が無い読み手〈EPS ANALYZER の四半期の記録〉は end の91日前を start とみなす）。
    窓の中身は渡された dict そのまま（合計する項目は呼び出し側が選ぶ）。
    """
    q = sorted(entries, key=lambda e: e["end"], reverse=True)
    out = []
    for i in range(len(q) - 3):
        w = q[i:i + 4]
        probe = [dict(e, start=e.get("start") or _infer_start(e["end"])) for e in w]
        if _last4_is_contiguous(probe):
            out.append(w)
    return out


def ttm_by_end(entries: list[dict]) -> dict[str, float]:
    """
    [[DUPLICATE-RULES-ZERO-EPIC-1]] 規則4: 四半期ごとの期末について、その期末で終わる4四半期のTTMを返す
    （calc_ttm_series の約1年おき6点とは別に、全期末を返す版。月次の売上の伸びなど期末ごとに要る読み手用）。

    entries: 四半期の値（"end"・"start"・"val" を持つ。val が None の要素は呼び出し側で除くこと）。
    4四半期が連続しない期末（欠けた四半期をまたぐ窓）は結果に入れない＝欠け（ttm_windows）。
    """
    return {w[0]["end"]: sum(e["val"] for e in w) for w in ttm_windows(entries)}


# [[LAYER3-RETENTION-PERIOD-1]]（2026-10-14、Koichi了承）: TANUKI VALUATIONのFCFの
# 平均（「5年平均」）・方式・外れ値・CAGRに使うTTMの点数。4四半期がそろう点のうち
# 直近の5点。年次の経路（get_fcf_list_with_dates(years=5)）・FCFのCAGR（fcf_list[:5]）と揃える。
# 以前は取れた点を全部平均しており、6点そろうと6点の平均になっていた
FCF_AVG_POINTS = 5

# [[TTM-STALE-QUARTER-IN-WINDOW-1]]: 採用した4四半期の最新の期末と点（anchor）の
# 期末の差の許容日数。_last4_is_contiguous()の隣接四半期の許容（±10日）と揃える。
# 2026-10-14の全98銘柄・全FLOWフィールド（EPS除く）の試算では、差は0日か
# 90日以上のどちらかで、1〜89日の点は無かった
_ANCHOR_REACH_MAX_DAYS = 10


def window_reaches_anchor(window_end: str, anchor: str) -> bool:
    """窓（4四半期）の最新の期末 window_end が、点（最新の四半期）の期末 anchor に接しているか。
    Layer3 の TTM 系列（calc_ttm_series）と倍率（common/multiples.py）が使う、届くかの判定の1か所
    （[[INSTANCE-GAP-ANY-AGE-1]]、2026-12-12。以前は倍率に無く、最新の窓が古くてもそのまま使っていた〈APLD〉）"""
    try:
        return (date.fromisoformat(anchor) - date.fromisoformat(window_end)).days <= _ANCHOR_REACH_MAX_DAYS
    except (TypeError, ValueError):
        return False


def latest_ttm_reaching(series: dict, anchor: str | None):
    """{期末: TTM} の最新の窓が anchor に届くときだけ (期末, 値)、届かなければ（窓が古い・窓が無い）None"""
    if not series or not anchor:
        return None
    e = max(series)
    return (e, series[e]) if window_reaches_anchor(e, anchor) else None


def _last4_reaches_anchor(last4: list[dict], anchor: str) -> bool:
    """
    [[TTM-STALE-QUARTER-IN-WINDOW-1]]: 採用した四半期（end降順、last4[0]が
    最新）の最新の期末が、点の期末（anchor）に接しているかを検証する。

    _last4_is_contiguous()は4四半期どうしの連続性だけを見るため、申告が
    途絶えた項目の古い4四半期（AMATのリース返済額が2023-10-29まで、等）が
    2026年の点のTTMにそのまま入っていた。4四半期そろわない（quarters_used<4）
    項目にも同じく適用する（点の期末に届かない部分合計も作らない）。
    """
    try:
        return window_reaches_anchor(last4[0]["end"], anchor)
    except (KeyError, IndexError):
        return False


def calc_ttm_series(
    ticker: str,
    store: dict,
    n_periods: int = TTM_POINTS,
) -> list[dict]:
    """
    Rolling TTM系列を生成する。
    直近Qをanchor[0]とし、約1年(4Q)ずつ遡ってn_periods点を計算。

    n_periods=6 の理由: rice.pyのCF計算が3年分必要（4点）+ FCF用5点 → 安全マージン6点。
    FCFの平均・方式・外れ値・CAGRに使うのは直近のFCF_AVG_POINTS（5）点だけで、
    6点目は余裕（4四半期がそろわない点を飛ばしたときの補い）として残す
    （[[LAYER3-RETENTION-PERIOD-1]]、2026-10-14）。6点に届くには保持期間が
    約6.75年要る（quarterly.pyの_QUARTERLY_YEARS=7）

    storeはlayer3_builder.py::build_ticker_store()の戻り値（インメモリ、
    ファイル経由にしない。フェーズC対応）。フィールド抽出は
    layer3_builder.py::get_field_entries()経由で行う。

    戻り値: ttm_end降順のリスト
    [
      {
        "ttm_end": "2026-01-25",
        "flow": {
          "operating_cash_flow":     {"val": ..., "quarters_used": 4, "missing": 0},
          "capital_expenditure":     {"val": ..., "quarters_used": 4, "missing": 0},
          "finance_lease_payments":  {"val": ..., "quarters_used": 4, "missing": 0},
          "FCF":                     {"val": ...},
          "revenue":                 {"val": ..., "quarters_used": 4, "missing": 0},
          "net_income":              {"val": ..., "quarters_used": 4, "missing": 0},
          "research_and_development":{"val": ..., "quarters_used": 4, "missing": 0},
          "selling_and_marketing":   {"val": ..., "quarters_used": 4, "missing": 2},
        }
      },
      ...
    ]
    """
    ticker = ticker.upper()
    field_names = store.get("fields", {}).keys()

    # 各フィールドを四半期・年次に分離
    quarterly_by_field: dict[str, list] = {}
    annual_by_field: dict[str, list] = {}

    for field_name in field_names:
        entries = get_field_entries(store, field_name)
        quarterly_by_field[field_name] = sorted(
            [e for e in entries if not e.get("is_annual")],
            key=lambda x: x["end"],
            reverse=True,
        )
        annual_by_field[field_name] = sorted(
            [e for e in entries if e.get("is_annual")],
            key=lambda x: x["end"],
            reverse=True,
        )

    # Q4 implied 合成エントリを計算し、quarterly に追加
    # [[LAYER3-TTM-REGRESSION-NEWFIELD-BLINDSPOT-1]]対応（2026-07-29投資調査）:
    # FLOW_FIELDSにはeps_basic/eps_dilutedが含まれるが、両者は比率フィールド
    # （加重平均株式数で変動するため単純合算・差分が数学的に無意味）であり、
    # q4_implied.py::Q4_IMPLIED_FIELDSのガードに含まれないため
    # build_q4_implied_entries()は常に空リストを返す（実害なし、冗長な
    # 呼び出しのみ）。この2フィールドをFLOW_FIELDSから除外する対応は
    # 本ループの外側（validate_field_classification()の分類契約）に影響する
    # ため今回は行わない。short_term_investments/total_liabilitiesは
    # category="stock"のためFLOW_FIELDSに含まれず、本ループに到達しない。
    for field_name in FLOW_FIELDS:
        q4_list = build_q4_implied_entries(
            annual_by_field.get(field_name, []),
            quarterly_by_field.get(field_name, []),
            field_name,
        )
        if q4_list:
            merged = sorted(
                quarterly_by_field.get(field_name, []) + q4_list,
                key=lambda x: x["end"],
                reverse=True,
            )
            quarterly_by_field[field_name] = merged

    # anchor選択: FLOW_FIELDS の全 end_date の union を使用
    all_end_dates: list[str] = sorted(
        {
            e["end"]
            for field_name in FLOW_FIELDS
            for e in quarterly_by_field.get(field_name, [])
        },
        reverse=True,
    )

    anchors = _select_anchors(all_end_dates, n_periods)

    series: list[dict] = []
    for anchor in anchors:
        flow: dict = {}

        for field_name in FLOW_FIELDS:
            q_entries = [
                e for e in quarterly_by_field.get(field_name, [])
                if e["end"] <= anchor
            ]
            last4 = q_entries[:4]
            if not last4:
                continue
            if (len(last4) == 4 and field_name not in CONTIGUITY_CHECK_EXEMPT_FIELDS
                    and not _last4_is_contiguous(last4)):
                # [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]: 連続性が
                # 崩れている場合は「候補ゼロ」と同様に扱う（quarters_used<4
                # 相当。代替候補探索は行わない）
                continue
            if (field_name not in CONTIGUITY_CHECK_EXEMPT_FIELDS
                    and not _last4_reaches_anchor(last4, anchor)):
                # [[TTM-STALE-QUARTER-IN-WINDOW-1]]: 最新の四半期が点の期末に
                # 届かない（申告が途絶えた古い四半期）場合も「候補ゼロ」と同様に扱う
                continue
            total = sum(e["val"] or 0 for e in last4)
            flow[field_name] = {
                "val": total,
                "quarters_used": len(last4),
                "missing": max(0, 4 - len(last4)),
            }
            if field_name == "capital_expenditure":
                # CF計算書にCapExの行が無い四半期（cf_linesの印）の数。0と「行が無い」を区別して表示する（APP型）
                _n_noline = sum(1 for e in last4 if e.get("mark") == CAPEX_NO_CF_LINE_MARK)
                if _n_noline:
                    flow[field_name]["no_cf_line_quarters"] = _n_noline
            if field_name == "capital_expenditure" and ttm_capex(total) is None:
                # 4四半期の合計が負（符号つきの四半期、fcf.ttm_capex）: 欠けにして印。FCFも作らない
                flow[field_name].update({"val": None, CAPEX_TTM_NEGATIVE_MARK: True})

        # FCF計算（派生値・quarters_used/missingなし）。式は common/sec_data/fcf.py の1か所
        # （[[FCF-DEFINITION-SINGLE-SOURCE-1]]）。CapExの欠けはNone（FCFも作らない）
        ocf_val   = flow.get("operating_cash_flow", {}).get("val")
        capex_val = flow.get("capital_expenditure", {}).get("val")
        fcf_val = free_cash_flow(ocf_val, capex_val)
        if fcf_val is not None:
            flow["FCF"] = {"val": fcf_val}

        series.append({
            "ttm_end": anchor,
            "flow": flow,
        })

    logger.info("[%s] TTM series calculated: %d periods", ticker, len(series))
    return series


# 組み替えの世代がそろわない点で欠けにする項目（[[BASIS-GENERATION-TTM-1]]、2026-12-25の決定: 売上・営業利益・CapEx と、それに依存する
# FCF。営業CFは総額・継続事業の基準の取り違えが組み替えの判定に入るので同じく欠けにする）
RECAST_PENDING_FIELDS = ("revenue", "operating_income", "capital_expenditure", "operating_cash_flow")
RECAST_PENDING_MARK = "basis_recast_pending"


def mark_basis_mix(series: list[dict], basis_mix: dict | None) -> list[dict]:
    """ベースが混在（[[QUARTERLY-BASIS-MIX-1]]、common/sec_data/basis_mix.py）の期末の点に
    "basis_mixed": true を付け、案A（[[BASIS-GENERATION-TTM-1]]）で組み替えの世代がそろわない点の値を欠けにする:
    RECAST_PENDING_FIELDS と FCF の val を None にして印 basis_recast_pending を付ける（旧ベースの点に戻して偽の安全を出さない。
    読み手はこの印の点で値を出さない）。混在していなければ何も付けない。"""
    ends = set((basis_mix or {}).get("mixed_ttm_ends") or [])
    for s in series:
        if s.get("ttm_end") in ends:
            s["basis_mixed"] = True
            s[RECAST_PENDING_MARK] = True
            flow = s.get("flow") or {}
            for f in RECAST_PENDING_FIELDS:
                if f in flow:
                    flow[f] = {**flow[f], "val": None, RECAST_PENDING_MARK: True}
            flow.pop("FCF", None)
    return series


def save_ttm_series(ticker: str, series: list[dict], n_periods: int = TTM_POINTS,
                    basis_mix: dict | None = None) -> str:
    """TTM系列をJSONファイルに保存し、パスを返す。basis_mix（混在の判定）があればファイルの先頭に置く"""
    os.makedirs(TTM_DIR, exist_ok=True)
    path = os.path.join(TTM_DIR, f"{ticker.upper()}_ttm_series.json")
    data = {
        "ticker": ticker.upper(),
        "generated_at": datetime.now().isoformat(),
        "n_periods": n_periods,
        "series": series,
    }
    if basis_mix:
        data["basis_mix"] = basis_mix
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    logger.info("[%s] TTM series saved -> %s", ticker, path)
    return path
