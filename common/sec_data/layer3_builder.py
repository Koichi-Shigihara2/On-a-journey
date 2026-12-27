"""
common/sec_data/layer3_builder.py
責務: Layer1（company_facts.json）＋Layer2（config/sec_concept_definitions.json）
から Layer3（32フィールド統合ストア）を生成する。

フェーズA（新規構築、既存コード非改変）: 詳細は
docs/architecture/new_data_platform/SEC_EDGAR_LAYER_DESIGN.md 8章を参照。
既存の data/・normalized/・raw/・ttm/ には一切書き込まない。
出力: build_ticker_store()の戻り値（ファイルには保存しない。読み手はその場で計算する。
store_v2/{TICKER}.jsonへの保存は読み手が無いため2026-10-20に削除、[[OUTPUT-INVENTORY-CHECK-1]]）。

設計上の再利用（意図的）:
XBRLエントリの期間分類（10-Q/10-K・is_annual/is_ytd判定、
common/sec_data/quarterly.py::_classify_period()）と、同一期間内で
複数エントリが競合した場合のfiled日タイブレーク（同::_process_entries()、
内部でcommon/sec_data/fact_selection.py::select_latest_filed()を使用）は、
過去に複数回のバグ修正（PARSER-ENTG-COMPYEAR-1・XBRL-TAG-KLAC-1・
BUG-CON-YTD-1等）を経て確定した実装のため、重複再実装によるバグ再導入
リスクを避け、そのままimportして再利用する。

本モジュールで新規実装する部分（フェーズAの本来の目的）:
- Layer2 candidatesに基づくフィールド抽出（最初に見つかった非空候補を採用）
- sign_normalize（符号正規化、CAPEX-SIGN-UNNORMALIZED-1対応。2026-11-03から差し引きの前のYTDで abs、
  [[FCF-DEFINITION-SINGLE-SOURCE-1]] 段2。単独の四半期は符号つき）
- YTD→単四半期差分変換（start/period_daysの再計算込み。
  NORMALIZER-YTD-METADATA-STALE-1のメタデータ不整合を修正）
- Q4逆算ロジックは[[Q4-IMPLIED-CALC-TRIPLICATION-1]]対応として
  common/sec_data/q4_implied.py::build_q4_implied_entries()に集約
  済み（フェーズB、[[LAYER3-Q4-IMPLIED-NOT-MIGRATED-1]]対応で本
  モジュールもそこに合流した）。同モジュールはPascalCase/snake_case
  両方のfield_nameを受け付け、normalizer.py::Q4_IMPLIED_FIELDS∪
  ttm_calculator.py::FLOW_FIELDSの和集合（15フィールド）にのみ
  適用するガードを持つ。FY年次値からQ1+Q2+Q3を差し引く近似はフロー系
  （累積可能）フィールドでのみ有効であり、shares系（加重平均株式数）や
  stock系（残高スナップショット）に無条件適用すると符号反転等の
  無意味な値を生む（layer3_builder.py独自実装時〈フェーズA〉に発見・
  修正したバグ。詳細はq4_implied.pyのdocstring参照）
- FCF計算の共有関数化（quarterly/annual生成側とTTM集計側の両方から
  呼べる設計。parser.py・ttm_calculator.pyの既存計算式と同一であることを
  確認済み: FCF = OCF - max(0, |CapEx| - |FinanceLeasePmts|)）

未実装（フェーズAのスコープ外、既知の制限。回帰レポートで扱う）:
- normalizer.py::_build_missing_quarter_implied_entries() 相当
  （Q4以外の任意欠落四半期の逆算）
- normalizer.py::_calc_gross_profit() 相当
  （Revenue - cost_of_revenue からのGrossProfit逆算）
- ticker_overrides.py::TICKER_RESTRICTIONS の銘柄別override
  （MSFTのexcludeのみ簡易反映、他8銘柄は未移行）
- quarterly.py::_FALLBACK_MIN/_FALLBACK_MIN_FIELDS 相当の
  「件数が少なければより多いフォールバックを採用」ロジック
  （単純に「最初に見つかった非空候補を採用」のみ）
- quarterly.py::_REVENUE_FALLBACKS のような複数タグ源のマージ
  （Revenueはcandidatesの中で最初に見つかった1タグのみを採用し、
  複数タグを合算しない）
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections import defaultdict
from datetime import date, datetime, timedelta

from .quarterly import _classify_period, _process_entries, earliest_filed_by_period
from .retention import anchored
from .ticker_overrides import TICKER_RESTRICTIONS
from .fact_selection import select_latest_filed  # noqa: F401  (contract of _process_entries)
from .fact_selection import ZERO_TERM, abs_entry, abs_term, derive, set_derived, strip_asof
from .q4_implied import _SNAKE_TO_PASCAL, build_q4_implied_entries
from .ocf_basis import basis_marks as ocf_basis_marks, with_derived_ocf_basis
from .tag_definitions import NET_INCOME_CANDIDATES, TAG_CANDIDATES, with_derived_net_income, with_derived_intangibles
from .share_unit_fix import with_share_unit_fix
from .conditional_tags import conditional_candidate
from .val_guard import guard_unit_errors, mark_known_errors, mark_suspect

logger = logging.getLogger(__name__)

# LAYER3-FALLBACK-STALE-TAG-PRIORITY-1対応の対象外フィールド。
# rpo: [[LAYER3-RPO-CANDIDATE-ORDER-1]]は別途概念分離（総額系/長期系の
# 分離）で対応する前提のため、本対応では変更しない（該当BACKLOGの
# 着手条件は変更なし）。
# shares_basic_weighted_avg・shares_outstanding_period_end_sec: 加重平均
# （PL項目）と期末残高（BS項目）は異なる会計概念であり、元々別フィールドに
# 分離済み（[[SCHEMA-SHARESBASIC-CONCEPT-MISMATCH-1]]）。統合しない。
NO_CANDIDATE_MERGE_FIELDS = frozenset({
    "rpo",
    "shares_basic_weighted_avg",
    "shares_outstanding_period_end_sec",
})

# [[LAYER2-SHARES-UNIT-THOUSANDS-1]]（2026-10-10）: 足し算できない値（株式数。
# 加重平均・期末発行済とも）のフィールド。YTD→単四半期変換（累計−前四半期）を
# かけず、単独四半期の値がない期は欠けたままにする。変換すると「上半期の加重平均
# 94,964,423 − 第1四半期の加重平均 94,621,365 = 343,058」のような意味のない値に
# なっていた（ESTC 2022-10-31・2022-01-31）。sec_concept_definitions.jsonの
# category="shares"の3フィールドと一致させる
NON_ADDITIVE_FIELDS = frozenset({
    "shares_diluted",
    "shares_basic_weighted_avg",
    "shares_outstanding_period_end_sec",
})

# [[QUARTERLY-BASIS-MIX-1]] 案4（2026-10-26）: YTDの差し引きで四半期を作るとき、今の累計の申告が前年同期を
# この割合以上組み替えていて、前の累計がそれより前の申告から来ていれば、作らずに欠けにする（累計どうしの
# ベースが違う）。HONの2026Q3の10-Qは比較期間を継続事業ベースに組み替え、「9か月（新しいベース）− 6か月
# （前の10-Q、旧ベース）」のCapExが369−538=−169になっていた。累計の逆転（今の累計が前の累計より小さい）だけでは
# 欠けにしない（ALAB等のCapExで理論株価が変わるため。2026-10-26のシミュレーション、FINDINGS.md 2026-10-26）
YTD_RESTATE_MIN_RATIO = 0.20

# [[LAYER3-ANNUAL-MISCLASSIFICATION-BBAI-1]]対応。quarterly.py::
# _classify_period()の`fp=='FY' and days>130`判定（[[XBRL-TAG-KLAC-1]]
# 対応時に追加、[[QUARTERLY-CLASSIFY-PERIOD-NO-UPPER-BOUND-1]]で上限が
# 無いことが既知課題として登録済み）に上限が無いため、10-K内の中間期
# 比較開示（6ヶ月・9ヶ月累計等、fp='FY'タグ付きだが真の年次ではない）が
# is_annual=Trueに誤分類されることがある。この関数はnormalized/生成と
# 共有の`_classify_period()`/`_process_entries()`自体は変更せず、
# Layer3側の後処理としてのみ対応する（normalized/への影響を避けるため）。
#
# 判定基準は「同一accn・同一start日内に、fp=='FY'かつ130<days<=300の
# is_annual=Trueエントリが複数（end日付が異なる）存在する」こと
# （accnのみでグルーピングすると、SPAC合併等でstart日が異なる正当な
# predecessor/successor2エンティティのstub決算〈両方とも130〜300日
# 相当〉を誤って巻き込む実害をBBAI自身の2020年データで確認したため、
# 同一start日を要件に追加した）。同一start日で複数end日付を持つ
# エントリ群は、真の単年度決算ではあり得ない（同一起点からのYTD累計を
# 複数時点で開示している比較データの混入）と判定できる。
#
# 対象は実データ検証済みのBBAI・DELL・SPIRのみ（2026-08-06投資調査で
# 105銘柄横断スキャンした結果、同型の誤分類がNOW・RMBS等18銘柄に及ぶ
# ことが判明したが、実害未検証のため当初はBBAIのみに限定していた。
# 2026-08-30、[[LAYER3-ANNUAL-MISCLASSIFICATION-NOW-RMBS-1]]・
# [[LAYER3-ANNUAL-MISCLASSIFICATION-MINOR-5TICKERS-1]]対応時に105銘柄
# 全数を実データで再スキャンしたところ、24日間のデータ更新により
# 前提が変化していたことが判明した:
#   - NOW・METAは現在は該当エントリ自体が0件（自然解消）
#   - DELL（net_income、2グループ計4件）・SPIR（revenue、1グループ
#     2件）はBBAIと完全に同型（同一accn・同一start内で複数end日付が
#     競合）のため対象に追加した
#   - RMBS（16件）・ASTS（1件）・VRT（3件）は、同一(accn,start)内の
#     end日付が1種類のみ（グループ内で競合していない）という別パターン
#     であり、本関数の判定基準（複数end日付の競合）では検知できない。
#     実データ確認の結果、いずれも2020年の孤立した9ヶ月累計
#     （period_days=273、真の年次end=2020-12-31とは別に混入）で、
#     現在のannualエントリ列の最古（7件中1件目）に位置し、Moat Score
#     等のtrailing window（直近3〜6年）には現時点で影響しないことを
#     確認済み。この3銘柄は別種の検知ロジックが必要なため今回は対象外
#     のまま両エントリに残す。
# BBAI・SPIRは2026-11-23に登録を抹消（[[UNIVERSE-REBALANCE-2026Q4-1]]）。残るのはDELLだけ
_ANNUAL_MISCLASSIFICATION_FIX_TICKERS = frozenset({"DELL"})


def _reclassify_misannotated_fy_entries(entries: list, ticker: str) -> list:
    """
    同一accn・同一start日内に、fp=='FY'かつ130<period_days<=300の
    is_annual=Trueエントリが複数（end日付が異なる）存在する場合、
    真の単年度決算ではあり得ない（同一起点からのYTD累計を複数時点で
    開示する比較データの混入）と判定し、該当エントリを除外する。

    グルーピング単位に`start`を含める理由: `accn`のみでグルーピング
    すると、SPAC合併等でpredecessor/successor2エンティティのstub決算
    （start日が異なり、両方とも130〜300日相当になりうる正当なケース）
    を誤って巻き込む（BBAI自身の2020年データで実際に確認・回帰した
    バグ）。同一start日を要件に加えることで、YTD比較開示（同一起点から
    の累計を複数end日で開示）のみを対象にできる。

    対象は`_ANNUAL_MISCLASSIFICATION_FIX_TICKERS`に含まれるtickerのみ
    （2026-08-30時点でBBAI・DELL・SPIR）。対象外のtickerでは入力を
    そのまま返す。

    除外方式（is_annual=Falseへの再分類ではなく完全除外）を採用した
    理由: これらのエントリをis_ytd=Trueの四半期候補として復活させると
    quarterly側の解決ロジック（YTDチェーン構築等）に予期しない影響を
    与えるリスクがあり、[[XBRL-TAG-KLAC-1]]対応時の設計方針
    （四半期duration混入は誤タグ由来として除外のみ行う）と一貫性を
    持たせるため、単純に除外する。
    """
    if ticker.upper() not in _ANNUAL_MISCLASSIFICATION_FIX_TICKERS:
        return entries

    suspect_ends_by_accn_start: dict[tuple, set] = defaultdict(set)
    for e in entries:
        if (
            e.get("is_annual")
            and e.get("fp") == "FY"
            and 130 < (e.get("period_days") or 0) <= 300
        ):
            suspect_ends_by_accn_start[(e.get("accn", ""), e.get("start", ""))].add(e.get("end"))
    bad_keys = {key for key, ends in suspect_ends_by_accn_start.items() if len(ends) > 1}
    if not bad_keys:
        return entries

    return [
        e for e in entries
        if not (
            e.get("is_annual")
            and e.get("fp") == "FY"
            and 130 < (e.get("period_days") or 0) <= 300
            and (e.get("accn", ""), e.get("start", "")) in bad_keys
        )
    ]


BASE_DIR = os.path.dirname(__file__)
REPO_ROOT = os.path.dirname(os.path.dirname(BASE_DIR))
DATA_DIR = os.path.join(BASE_DIR, "data")
CONFIG_PATH = os.path.join(REPO_ROOT, "config", "sec_concept_definitions.json")

# 保持期間はquarterly.pyの_QUARTERLY_YEARS・_ANNUAL_YEARS（_process_entries()がそれで切る）。
# 以前はここにも同じ名前の定数（5・6）があったが、どこからも使われていなかったため
# 2026-10-14に削除した（[[LAYER3-RETENTION-PERIOD-1]]）


# ---------------------------------------------------------------------------
# Layer1 / Layer2 ロード
# ---------------------------------------------------------------------------

def load_company_facts(ticker: str) -> dict | None:
    """Layer1: common/sec_data/data/{TICKER}/company_facts.json を読み込む。"""
    path = os.path.join(DATA_DIR, ticker.upper(), "company_facts.json")
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("[%s] company_facts.json 読み込み失敗: %s", ticker, e)
        return None


def load_concept_definitions() -> dict:
    """Layer2: config/sec_concept_definitions.json を読み込む。

    [[NET-INCOME-NCI-PARENT-ATTRIBUTION-1]]: net_incomeの候補リストはJSONから
    廃止し（`candidates_source`のみ保持）、tag_definitions.pyの
    NET_INCOME_CANDIDATES（parser.py・quarterly.pyと共通、連結系タグは
    NCI控除後の派生概念）を補う。
    """
    with open(CONFIG_PATH, encoding="utf-8") as f:
        defs = json.load(f)
    ni = defs.get("fields", {}).get("net_income")
    if ni is not None:
        ni["candidates"] = list(NET_INCOME_CANDIDATES)
    # CapExの候補もJSONから廃止し、tag_definitions.pyのTAG_CANDIDATES（parser.py・quarterly.pyと共通）を補う
    # （[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段1、2026-11-02。3か所とも同じ4タグ・同じ順で、値の変化0）
    cx = defs.get("fields", {}).get("capital_expenditure")
    if cx is not None:
        cx["candidates"] = list(TAG_CANDIDATES["CAPITAL_EXPENDITURE"])
    # 長期債務・現金の候補もJSONから廃止し、tag_definitions.pyのTAG_CANDIDATES（parser.pyと共通）を補う
    # （[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7b、2026-12-20。現金は parser にだけあった4番目のタグ
    #  CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents が Layer3 に無く SITM・NVT・GEV の現金が欠けていた。
    #  長期債務は同じタグ・同じ順だったところに LongTermNotesAndLoans を足した）
    # 営業CFの候補もJSONから廃止（[[BASIS-GENERATION-TTM-1]]、2026-12-25。基準をそろえた派生概念が先。common/sec_data/ocf_basis.py）
    for _field, _key in (("long_term_debt", "LONG_TERM_DEBT"), ("cash_and_equivalents", "CASH_AND_EQUIVALENTS"), ("rpo", "RPO"),
                         ("operating_cash_flow", "OPERATING_CASH_FLOW")):
        _d = defs.get("fields", {}).get(_field)
        if _d is not None:
            _d["candidates"] = list(TAG_CANDIDATES[_key])
    return defs


# ---------------------------------------------------------------------------
# 銘柄別の上書き設定（ticker_overrides.py::TICKER_RESTRICTIONSが唯一の正）
# ---------------------------------------------------------------------------
# [[TICKER-OVERRIDES-SINGLE-SOURCE-1]]（2026-09-24）: 従来はconfig/
# sec_concept_definitions.jsonのticker_overridesへ2026-07-24に一度だけ移行した
# 写しを読んでいたため、以降にTICKER_RESTRICTIONSへ追加されたCPRT/HEI
# （cash_concept）・CPRT/CEG/JOBY（cogs_concept）・LYFT（capex_concept）が
# Layer3に反映されず、ttm/でLYFTのcapital_expenditure・FCF、CPRT/CEG/JOBYの
# gross_profitがNoneになっていた。parser.py・quarterly.pyと同じ
# TICKER_RESTRICTIONSを直接読み、各キーの扱いもparser.pyに揃える。

# TICKER_RESTRICTIONSのキー → (Layer3フィールド名, 適用方法)。
# 適用方法はparser.py::_parse_raw_data()と同じ: override_concept=その1タグに
# 置き換え、append_concept=既存候補の末尾へ追加（cogs_conceptのみ。全置換すると
# 既存候補が値を持つ過去年度が欠損する回帰があるため）
_TICKER_CONCEPT_OVERRIDE_KEYS: dict[str, tuple[str, str]] = {
    "revenue_concept": ("revenue", "override_concept"),
    "ltdebt_concept": ("long_term_debt", "override_concept"),
    "sti_concept": ("short_term_investments", "override_concept"),
    "cash_concept": ("cash_and_equivalents", "override_concept"),
    "capex_concept": ("capital_expenditure", "override_concept"),
    "cogs_concept": ("cost_of_revenue", "append_concept"),
}
# TICKER_RESTRICTIONSのexclude（quarterly.pyのPascalCase名）→ Layer3フィールド名
_PASCAL_TO_SNAKE = {v: k for k, v in _SNAKE_TO_PASCAL.items()}


def _get_ticker_field_override(concept_defs: dict, ticker: str, field_name: str) -> dict | None:
    """
    quarterly.py::TICKER_RESTRICTIONSから、指定ticker・field_nameに対応する
    除外/概念差し替え/概念追加の設定を1件返す（該当なしの場合はNone）。

    戻り値は{"field", "action", "override_concept"}形式で、actionは
    "exclude"・"override_concept"・"append_concept"のいずれか。
    cross_filing_tags・注記専用キー（GOOGLのapproximate等）はこの関数の
    対象外（cross_filing_tagsは_apply_cross_filing_tags()参照）。
    concept_defsは呼び出し互換のため受け取るが参照しない。
    """
    restrictions = TICKER_RESTRICTIONS.get(ticker.upper(), {})
    if not restrictions:
        return None
    excluded = {_PASCAL_TO_SNAKE.get(f, f) for f in restrictions.get("exclude", [])}
    if field_name in excluded:
        return {"field": field_name, "action": "exclude"}
    for key, (target_field, action) in _TICKER_CONCEPT_OVERRIDE_KEYS.items():
        if target_field == field_name and restrictions.get(key):
            out = {"field": field_name, "action": action, "override_concept": restrictions[key]}
            # 固定したタグのあとに足す候補（固定したタグに値が無い期だけ使う。期ごとの優先順位マージ）。
            # 例: HEI は FY2026 の10-K から現金の行のタグが CashCashEquivalentsRestrictedCash... に変わった
            fallback = restrictions.get(key.replace("_concept", "_concept_fallback"))
            if fallback:
                out["fallback_concepts"] = list(fallback) if isinstance(fallback, (list, tuple)) else [fallback]
            return out
    return None


def _apply_cross_filing_tags(
    company_facts: dict, concept_defs: dict, ticker: str, field_name: str, unit: str,
) -> list:
    """
    ticker_overrides.{ticker}.cross_filing_tags.{field_name}を適用し、
    期間・フォーム条件付きで複数タグを合算したエントリを生成する
    （NVDA short_term_investments等、非上場投資先の上場等により
    単一タグでの捕捉が不可能なケース向け）。

    各ruleについて、componentsに列挙されたタグそれぞれから
    end_date・forms条件に合致するエントリを検索し、valを合算する。
    periodキーの型（int=annual、str "YYYYQN"=quarterly）でis_annualを
    判定する。componentsのいずれかが見つからない場合はそのruleを
    スキップする（不完全な合算をしない）。合算結果には
    "cross_filing": Trueを付与する（is_implied等の既存フラグとは
    別扱い。呼び出し元が既存end_dateへの追加のみに使うため、
    _merge_normalized_by_priority()の再マージや優先順位判定の対象には
    ならない）。
    """
    # [[TICKER-OVERRIDES-SINGLE-SOURCE-1]]: TICKER_RESTRICTIONSを直接読む
    ticker_config = TICKER_RESTRICTIONS.get(ticker.upper(), {})
    if not ticker_config:
        return []
    rules = ticker_config.get("cross_filing_tags", {}).get(field_name)
    if not rules:
        return []

    result: list = []
    for rule in rules:
        end_date = rule.get("end_date")
        period = rule.get("period")
        components = rule.get("components", [])
        if not end_date or not components:
            continue

        total = 0.0
        found_all = True
        for comp in components:
            raw_entries = _get_concept_units(company_facts, comp.get("tag", ""), unit)
            forms = comp.get("forms", [])
            match = next(
                (e for e in raw_entries if e.get("end") == end_date and e.get("form") in forms),
                None,
            )
            if match is None or match.get("val") is None:
                found_all = False
                break
            total += match["val"]
        if not found_all:
            continue

        is_annual = isinstance(period, int)
        result.append({
            "end": end_date,
            "start": "",
            "val": total,
            "fp": "FY" if is_annual else str(period),
            "fy": None,
            "form": "",
            "filed": "",
            "accn": "",
            "period_days": 0,
            "is_ytd": False,
            "is_annual": is_annual,
            "cross_filing": True,
            "approx_residual_pct": rule.get("approx_residual_pct"),
            "combined_tags": [comp.get("tag", "") for comp in components],
        })

    return result


# ---------------------------------------------------------------------------
# フィールド抽出（Layer2 candidatesベースのフォールバック）
# ---------------------------------------------------------------------------

def _get_concept_units(company_facts: dict, concept: str, unit: str) -> list:
    """company_facts.facts.{namespace}.{concept}.units.{unit} を安全に取得する。

    [[LAYER3-COGS-ASTS-LRCX-RECOVERABLE-FOLLOWUP-1]]対応: conceptに
    "名前空間:タグ名"形式（コロン区切り、例: "lrcx:CostOfGoodsAndServices
    SoldExcludingRestructuringCharges"）を許容する。企業固有の拡張タグ
    （ticker_overrides::override_conceptでのみ使用想定）を明示的に参照
    できるようにするため。コロンを含まない場合は従来通りus-gaap名前空間
    を参照する（完全な後方互換。既存のNVDA/KLAC/TER/V/SOFIのticker_
    overridesはいずれもus-gaap名前空間のタグのみを参照しており、本対応
    による動作変更はない）。
    """
    namespace, _, tag = concept.partition(":")
    if not tag:
        namespace, tag = "us-gaap", concept
    try:
        return company_facts["facts"][namespace][tag]["units"][unit]
    except (KeyError, TypeError):
        return []


# ━━━ 再タグの突き合わせ（[[SEC-RETAG-RECONCILE-1]]、2026-11-24） ━━━
# 最新の申告で候補のタグが別のタグに付け替わると（COHRの無形資産の償却: AmortizationOfIntangibleAssets →
# OtherAmortizationOfDeferredCharges）、候補のタグだけを見るLayer3は最新の期の値を取りこぼす。付け替えを、同じ申告の
# 前年同期の比較値で確かめる: 候補のタグ t が前の申告で報告した期の値と、新しい申告の別のタグ u の同じ期の値が0.5%以内で一致し
# （一致が1つ以上・食い違いが0）、uの名前がその項目の名前の目印に当たるとき、uのその申告の値のうち t に値が無い期を t の値として採る
# （採ったエントリには retag_alias=u を付け、source_tag に @retag:u を足す）。合わないものは採らず、最新期が欠けた守りに任せる。
# 項目ごとの名前の目印（銘柄名は書かない）。営業CFは継続事業の申告で組み替えがあり自動の別名にしない
RETAG_NAME_HINT = {
    "depreciation_and_amortization": re.compile(r"Amortization|Depreciation|Depletion"),
    "stock_based_compensation": re.compile(r"ShareBased|StockBased|StockCompensation|EquityBased"),
    "capital_expenditure": re.compile(r"PaymentsToAcquire|PaymentsForCapital|CapitalExpenditure|PropertyPlantAndEquipmentAdditions"),
}
RETAG_TOLERANCE = 0.005
RETAG_RECENT_FILINGS = 3
RETAG_SOURCE_MARK = "@retag:"


def retag_alias_rows(company_facts: dict, concept: str, raw_entries: list, unit: str, candidates: list, field_name: str) -> list:
    """候補のタグ concept の生エントリに、再タグの突き合わせで採れた別のタグの行（新しい申告の、concept に値が無い期）を足して返す。
    足す行は {**行, "retag_alias": u}。足すものが無ければ raw_entries をそのまま返す"""
    hint = RETAG_NAME_HINT.get(field_name)
    if not hint or not raw_entries:
        return raw_entries
    gaap = ((company_facts or {}).get("facts") or {}).get("us-gaap") or {}
    t_last = max((r.get("filed") or "") for r in raw_entries)
    filed_by_accn: dict = {}
    for rows in (v.get("units", {}).get(unit) or [] for v in gaap.values()):
        for r in rows:
            if str(r.get("form", "")).startswith(("10-Q", "10-K")) and r.get("accn"):
                filed_by_accn[r["accn"]] = max(filed_by_accn.get(r["accn"], ""), r.get("filed") or "")
    # 付け替えを見るのは、会社の最新の申告3本（10-Q・10-K）のうち、候補のタグの最後の申告より後のものだけ。
    # 古い申告まで遡ると、昔の期の別のタグ（AAPLの売上原価の中の減価償却等）を採ってしまう
    recent = sorted(filed_by_accn, key=lambda a: filed_by_accn[a], reverse=True)[:RETAG_RECENT_FILINGS]
    newer = {a for a in recent if filed_by_accn[a] > t_last}
    if not newer:
        return raw_entries
    prior: dict = {}
    for r in sorted(raw_entries, key=lambda r: r.get("filed") or ""):
        if r.get("start"):
            prior[(r["start"], r["end"])] = r
    # 規則4・5の材料だけの候補（単独では採らない）は別名の相手から外さない（FLYW: 付け替え先が Other のとき、DDA の最新期を取りこぼす）
    cand_set = set(candidates) - {DA_OTHER_TAG, DA_ACCRETION_TAG}
    extra: list = []
    for accn in sorted(newer):
        found: list = []
        for u, v in gaap.items():
            if u in cand_set or u == concept or not hint.search(u):
                continue
            rows = [r for r in v.get("units", {}).get(unit) or [] if r.get("accn") == accn and r.get("start")]
            if not rows:
                continue
            ties = bad = 0
            for r in rows:
                p = prior.get((r["start"], r["end"]))
                if p and p.get("val"):
                    if abs(r["val"] - p["val"]) <= RETAG_TOLERANCE * abs(p["val"]):
                        ties += 1
                    else:
                        bad += 1
            if ties >= 1 and bad == 0:
                found.append((ties, u, rows))
        if len(found) != 1:          # 0件は付け替えなし、2件以上は決められない（採らない）
            continue
        _ties, u, rows = found[0]
        for r in rows:
            if (r["start"], r["end"]) not in prior:
                extra.append({**r, "retag_alias": u})
    return list(raw_entries) + extra if extra else raw_entries


def extract_field_raw_entries(
    company_facts: dict, field_def: dict, field_name: str = "", ticker: str = "",
) -> tuple[list, str | None]:
    """
    Layer2のcandidatesからエントリを抽出する。

    [[LAYER3-FALLBACK-STALE-TAG-PRIORITY-1]]対応: field_nameが
    NO_CANDIDATE_MERGE_FIELDSに含まれない限り、候補タグごとに独立して
    正規化（YTD→単四半期変換）を完了させたうえで、その正規化済み系列を
    end_dateキーで優先順位マージする（_merge_candidate_entries参照）。
    「最初に見つかった非空候補を採用」方式は、直近データを持たない古い
    タグ（例: Revenues）が、より新しく実際に使われているタグより先に
    拾われてしまう問題があった（IONQ等で確認）。

    戻り値の正規化状態が呼び出し元（build_ticker_store）で分岐に使われる:
    NO_CANDIDATE_MERGE_FIELDS対象フィールドは従来通り「最初に見つかった
    非空候補を採用」方式を維持し、_process_entries()止まりの未正規化
    エントリを返す（呼び出し元が_normalize_field_entries()を適用する）。
    候補マージ対象フィールドは、本関数内で正規化まで完了させた結果を
    返す（呼び出し元は再度正規化しない。理由はモジュールdocstring・
    _merge_candidate_entries参照）。

    tickerは[[SOFI-TICKER-RESTRICTIONS-NOT-MIGRATED-1]]対応のticker_
    overrides適用箇所を明示するために保持する（exclude・
    override_concept自体はbuild_ticker_store()の呼び出し前に
    field_def.candidatesへ反映済みの前提で、本関数はその結果を
    通常通り処理するのみ）。

    戻り値: (エントリのリスト, 採用したタグ名（複数採用時は"+"区切り）or None)
    """
    unit = field_def.get("unit", "USD")
    candidates = field_def.get("candidates", [])
    # 符号の正規化（sign_normalize: "abs"）は差し引きの前の申告の値（タグごとのYTD・年次）で行う（[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段2）
    sign_abs = field_def.get("sign_normalize") == "abs"

    if field_name in NO_CANDIDATE_MERGE_FIELDS:
        # [[LAYER3-TAG-SELECTION-WINDOW-DEPENDENT-1]]: 候補は「保持期間の中に値がある
        # 最初の候補」ではなく、保持期間で切る前の全期間で最新の期末が最も新しい候補
        # から試す（同着は優先順位）。保持期間で切った後に「値があるか」で選ぶと、
        # 期間を延ばしたときに昔使われていた優先候補が選ばれ、直近の値が古い期の値に
        # 置き換わっていた（AMZNのrpo: 5年では2025-12-31まで、7年では2020-06-30が最新）
        def _latest_end(concept: str) -> str:
            raw = _get_concept_units(company_facts, concept, unit)
            return max((e.get("end") or "" for e in raw), default="")
        candidates = sorted(candidates, key=lambda c: (_latest_end(c), -candidates.index(c)), reverse=True)
        # [[LAYER3-FIRST-FILED-DATE-1]]: first_filed は候補のタグ全体で最小にする
        floor = earliest_filed_by_period(_get_concept_units(company_facts, c, unit) for c in candidates)
        for concept in candidates:
            raw_entries = _get_concept_units(company_facts, concept, unit)
            if not raw_entries:
                continue
            if sign_abs:
                raw_entries = [abs_entry(e) for e in raw_entries]
            processed = _process_entries(raw_entries, first_filed_floor=floor)
            processed = _reclassify_misannotated_fy_entries(processed, ticker)
            if processed:
                return processed, concept
        return [], None

    return _merge_candidate_entries(company_facts, candidates, unit, field_name, ticker, sign_abs=sign_abs)


def _merge_candidate_entries(
    company_facts: dict, candidates: list, unit: str, field_name: str = "", ticker: str = "", sign_abs: bool = False,
) -> tuple[list, str | None]:
    """
    候補タグごとに独立して_process_entries()→_normalize_field_entries()を
    適用し（各タグ内で完結したYTD→単四半期変換を完了させる）、得られた
    正規化済み系列同士をend_date単位で優先順位マージする。優先タグ
    （candidatesの先頭）にその期間のエントリがあれば採用し、なければ
    次候補にフォールバックする（_merge_normalized_by_priority参照）。

    設計変更の経緯: 当初は生エントリを先に統合してから正規化する順序
    だったが、異なるタグ由来のエントリが同一end_dateで競合した際の
    タイブレークが、_normalize_field_entries()内のFYチェーン判定
    （startの完全一致でグルーピング）を破壊し、YTD差分計算が中間四半期を
    1つ読み飛ばして2四半期分を1四半期として誤算出するバグを引き起こした
    （CPRT capital_expenditure・PEP他で実データ確認）。タグごとに
    独立して正規化を完了させてからマージすることで、この
    クロスタグ混入を構造的に防ぐ。

    欠落四半期逆算（[[LAYER3-ANCHOR-MISSING-LOOKBACK-WINDOW-1]]対応）は
    このタグ単位の正規化直後・クロスタグマージの前に適用する。マージ後
    （_merge_normalized_by_priority）は(end_date, is_annual)複合キーで
    候補を1件に絞り込むため、同一end_dateを持つYTD累計エントリと単独
    四半期エントリ（例: H1 YTDとQ2単独）が競合し、標準的な単四半期の
    period_days範囲外であるYTD側がマージの時点で破棄されてしまう
    （post-merge適用で実際に検証し、対象87件中10件しか復元できなかった
    ことを確認済み）。タグ単位・マージ前に適用することで、YTD累計
    エントリがまだ生きている状態で欠落四半期を逆算できる。

    各エントリに"source_tag"（採用元の候補タグ名）を付与する
    （[[LAYER3-DA-SBC-CANDIDATE-REGRESSION-1]]対応）。
    _merge_normalized_by_priority()は(end_date, is_annual)キーごとに
    独立して候補タグを選ぶため、年次キーと四半期キーで異なるタグが
    勝つことがある（優先タグが年次申告のみ・四半期申告のみ停止する
    ケース等、BSY等で実データ確認済み）。この"source_tag"を
    q4_implied.py::build_q4_implied_entries()が参照し、Q4逆算に使う
    年次・Q1・Q2・Q3の4エントリのsource_tagが完全一致しない場合は
    Q4逆算をスキップするガードに用いる。

    Q4逆算はこのタグ単位ループの中で、各タグ自身の年次・四半期
    エントリのみを使って独立して試みる（優先順位順に候補タグを
    1つずつ試し、最初に4エントリが揃ったタグの結果を採用する構造。
    実データ確認の結果、同一source_tagガード導入後に欠落した112件中
    88件が、優先タグ以外の候補タグ単独では年次・Q1・Q2・Q3が揃って
    おり復元可能だったため）。このタグ単位Q4逆算は、呼び出す
    build_q4_implied_entries()自身が「同一タグ内の年次・四半期のみ」
    を渡されるため、source_tagガードは常に自明に通過する（同一タグの
    entries全てが同じsource_tagを持つため）。生成されたQ4エントリにも
    その候補タグ名をsource_tagとして付与し、マージ時に他タグの
    エントリと同様に優先順位に従って競合解決される（優先タグに
    Q4エントリがあればそちらが採用され、無ければ次点タグのQ4
    エントリが採用される）。この結果、build_ticker_store()側の
    マージ後Q4逆算呼び出し（既存、マージ済みentriesに対して同一
    ガードを適用）は、タグ単位で既に復元済みの場合は
    existing_ends判定により重複生成せず、どのタグでも4エントリが
    揃わなかった場合のみ空リストを返す（結果的に冗長だが無害な
    二重チェックとして残置）。
    """
    used_concepts: list = []
    per_tag_normalized: list = []
    apply_missing_quarter = field_name in MISSING_QUARTER_IMPLIED_FIELDS
    # [[LAYER3-FIRST-FILED-DATE-1]]: first_filed は候補のタグ全体で最小にする（first_val は各タグの値）
    floor = earliest_filed_by_period(_get_concept_units(company_facts, c, unit) for c in candidates)
    for concept in candidates:
        raw_entries = _get_concept_units(company_facts, concept, unit)
        if not raw_entries:
            continue
        # 再タグの突き合わせ（SEC-RETAG-RECONCILE-1）: 新しい申告で別のタグに付け替わった期を足す（足す行は sign_abs の前）
        _with_alias = retag_alias_rows(company_facts, concept, raw_entries, unit, candidates, field_name)
        _alias_by_end: dict = {}
        if _with_alias is not raw_entries:
            for _r in _with_alias[len(raw_entries):]:
                _alias_by_end[(_r["end"], _r.get("accn"))] = _r["retag_alias"]
            raw_entries = _with_alias
        if sign_abs:
            raw_entries = [abs_entry(e) for e in raw_entries]
        processed = _process_entries(raw_entries, first_filed_floor=floor)
        processed = _reclassify_misannotated_fy_entries(processed, ticker)
        if not processed:
            continue
        normalized = _normalize_field_entries(processed, additive=field_name not in NON_ADDITIVE_FIELDS)
        if not normalized:
            continue
        for e in normalized:
            e["source_tag"] = concept
            _al = _alias_by_end.get((e["end"], e.get("accn"))) if _alias_by_end else None
            if _al:
                e["retag_alias"] = _al
                e["source_tag"] = concept + RETAG_SOURCE_MARK + _al
        # val の守り(i)（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段1）: 単位の誤り（10の累乗）の val は first_val に戻す。Q4の逆算より前
        guard_unit_errors(normalized)
        if apply_missing_quarter:
            missing_list = _build_missing_quarter_implied_entries(normalized)
            if missing_list:
                for e in missing_list:
                    e["source_tag"] = concept
                existing_ends = {e["end"] for e in normalized if not e.get("is_annual")}
                added = [e for e in missing_list if e["end"] not in existing_ends]
                if added:
                    normalized = sorted(normalized + added, key=lambda x: x["end"])

        # タグ単位Q4逆算（[[LAYER3-DA-SBC-CANDIDATE-REGRESSION-1]]対応）:
        # このタグ自身の年次・四半期エントリのみでQ4逆算を試みる。
        tag_annual_for_q4 = [e for e in normalized if e.get("is_annual")]
        tag_quarterly_for_q4 = [
            e for e in normalized
            if not e.get("is_annual") and not e.get("is_ytd")
        ]
        tag_q4_list = build_q4_implied_entries(tag_annual_for_q4, tag_quarterly_for_q4, field_name)
        if tag_q4_list:
            for e in tag_q4_list:
                e["source_tag"] = concept
            existing_ends = {e["end"] for e in normalized if not e.get("is_annual")}
            added = [e for e in tag_q4_list if e["end"] not in existing_ends]
            if added:
                normalized = sorted(normalized + added, key=lambda x: x["end"])

        used_concepts.append(concept)
        per_tag_normalized.append(normalized)

    if not per_tag_normalized:
        return [], None

    if field_name in PARTIAL_SUM_FIELDS:
        per_tag_normalized, used_concepts = _add_partial_sum_series(
            per_tag_normalized, used_concepts, PARTIAL_SUM_FIELDS[field_name])
        per_tag_normalized, used_concepts = _apply_da_scope_rules(
            ticker, per_tag_normalized, used_concepts, PARTIAL_SUM_FIELDS[field_name])

    merged = _merge_normalized_by_priority(per_tag_normalized)
    if field_name in PARTIAL_SUM_FIELDS:
        merged = _apply_partial_sum_period_rules(merged, PARTIAL_SUM_FIELDS[field_name])   # 規則3・2（[[DA-TAG-SELECTION-RULES-1]]）
        # 合計のタグが無く部分の1つだけを採った期は、値は変えず印を付ける（過小の可能性。SEC-RETAG-RECONCILE-1）
        _pair = PARTIAL_SUM_FIELDS[field_name]
        for e in merged:
            if e.get("source_tag") in _pair and not e.get("partial_sum"):
                e["partial_concept_only"] = True
    source_tag = "+".join(used_concepts) if len(used_concepts) > 1 else used_concepts[0]
    return merged, source_tag


# 部分概念のタグ2つを足して1つの系列にする項目（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段0、2026-11-11）。
# D&Aの候補のうち Depreciation（有形固定資産の減価償却）・AmortizationOfIntangibleAssets（無形資産の償却）は
# 合計ではなく部分。合計のタグ（DepreciationAndAmortization・DepreciationDepletionAndAmortization）が無い期に
# 片方だけを採ると、D&Aが過小になる（ABBV: 減価償却だけ4.7億に対し償却12.9億）。両方ある期は足し、
# 優先順位は「合計のタグ ＞ 2つの合計 ＞ 片方だけ」。片方しか無い期は今までどおり（値は変えない）
PARTIAL_SUM_FIELDS = {"depreciation_and_amortization": ("Depreciation", "AmortizationOfIntangibleAssets")}
PARTIAL_TOTAL_TOLERANCE = 0.005     # 合計のタグの値が部分の値と一致するとみなす幅（SEC-RETAG-RECONCILE-1）
# [[DA-TAG-SELECTION-RULES-1]]（2026-12-12、docs/architecture/DA_TAG_SELECTION_STEP0.md）規則1: 合計のタグの値が部分の1つに
# PARTIAL_TOTAL_LOOSE_TOLERANCE 以内で一致し、かつ（減価償却＋無形資産の償却）の PARTIAL_TOTAL_SUM_RATIO 倍未満なら、その合計のタグは
# 部分だけを表している（ONDS: DDA は有形の減価償却だけで、部分の側が百万単位に丸められ 0.5% の許容に入らなかった）ので和に替える
PARTIAL_TOTAL_LOOSE_TOLERANCE = 0.05
PARTIAL_TOTAL_SUM_RATIO = 0.9
# 規則2: 部分のタグだけを採った期（partial_concept_only）で、隣の期が合計のタグかつこの期の値が隣の値の PARTIAL_ONLY_NEIGHBOR_RATIO 倍未満なら、採らず欠けにする
PARTIAL_ONLY_NEIGHBOR_RATIO = 0.5
# 規則3: 四半期（年次・累計でない）の period_days がこれを超える期は採らない（タグが替わった累計の差は2四半期分になる。WDC）
PARTIAL_SUM_MAX_QUARTER_DAYS = 105


def _total_tag_is_partial(val: float, d: float, a: float) -> bool:
    """合計のタグの値 val が、部分 d（減価償却）・a（無形資産の償却）の片方だけを表しているか（規則1。d・a は正）"""
    if any(abs(val - x) <= PARTIAL_TOTAL_TOLERANCE * abs(val) for x in (d, a)):
        return True
    return val < PARTIAL_TOTAL_SUM_RATIO * (d + a) and any(abs(val - x) <= PARTIAL_TOTAL_LOOSE_TOLERANCE * abs(val) for x in (d, a))


def _apply_partial_sum_period_rules(merged: list, pair: tuple) -> list:
    """規則3→規則2（優先順位のマージの後）。値は変えず、採らない期を除く（欠けにする）。
    規則3: 四半期で period_days が PARTIAL_SUM_MAX_QUARTER_DAYS 超（累計の差が2四半期分）。
    規則2: 部分のタグだけの期（source_tag が pair のどちらか）で、同じ区分（年次／四半期）の隣の期が合計のタグ（pair 以外）かつ
    値がその PARTIAL_ONLY_NEIGHBOR_RATIO 倍未満。隣は規則3の後の前後1期ずつ。"""
    kept = [e for e in merged if e.get("is_annual") or e.get("is_ytd") or (e.get("period_days") or 0) <= PARTIAL_SUM_MAX_QUARTER_DAYS]
    out = []
    for is_annual in (False, True):
        grp = [e for e in kept if bool(e.get("is_annual")) == is_annual and not e.get("is_ytd")]
        grp.sort(key=lambda x: x["end"])
        for i, e in enumerate(grp):
            val = e.get("val")
            if e.get("source_tag") in pair and not e.get("partial_sum") and val is not None:
                nb = [grp[j] for j in (i - 1, i + 1) if 0 <= j < len(grp)]
                if any((n.get("source_tag") or "") not in pair and n.get("val") and n["val"] > 0
                       and val < PARTIAL_ONLY_NEIGHBOR_RATIO * n["val"] for n in nb):
                    continue
            out.append(e)
    out.extend(e for e in kept if e.get("is_ytd"))
    return sorted(out, key=lambda x: x["end"])


# ━━━ D&A の規則4・5・範囲（[[LAYER3-DA-PARTIAL-CONCEPT-MRVL-1]]、2026-12-19。docs/architecture/LAYER3_DA_PARTIAL_STEP0.md「決定」）━━━
# 規則4（足りない部分）: CF の D&A の行が OtherDepreciationAndAmortization（MRVL）で、無形資産の償却が別の行のとき、
#   Depreciation（有形の減価償却。Other の一部）＋償却では Other の残りが欠ける。Other＋償却を和の候補にする。
#   償却が Other より大きい期だけ（償却が Other に入っているなら足すと二重。ESTC は Other 12.3M・償却 9.2M で対象外）。
#   Other と同じ値の合計のタグ（MRVL の DepreciationAndAmortization は Other だけ）は部分なので和に替える。和どうしは大きい方
# 規則5（合計の入れ子）: DepreciationAndAmortization ⊂ DepreciationDepletionAndAmortization ⊂ DepreciationAmortizationAndAccretionNet。
#   大きい方が合計の概念で小さい方がその一部のときだけ、大きい方を採る（FICO・JOBY・HWM・ELF）。入れ子の向きが逆（上位が小さい）の
#   食い違いは採らず、total_tag_conflict の印を付ける（10-10 の share_unit_fix で MSCI は大きい方でなく小さい方が正しかった。
#   「大きい方が正」とは限らないので、入れ子の関係があるときだけ）
# 範囲: D&A の範囲はキャペックスの範囲にそろえる。増加分・核燃料の償却を含む行（AccretionNet）は、キャペックスがその資産を含む銘柄だけ
#   da_range_includes_accretion で採る（銘柄・期ごとの機械的な判定。登録の一覧は持たない）。含まない期は採らず印を付ける
DA_TOTAL_LEVELS = ("DepreciationAndAmortization", "DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet")
DA_OTHER_TAG = "OtherDepreciationAndAmortization"
DA_ACCRETION_TAG = DA_TOTAL_LEVELS[2]
DA_HIERARCHY_TOLERANCE = 0.05          # 5%以内の差は丸め（ALAB: 5.0 対 5.1）で、入れ子の食い違いとしない
DA_ACCRETION_OBJECT = re.compile(r"NuclearFuel", re.I)   # 増加分の対象（核燃料の取得）のタグ。キャペックスと別の行で払う会社は、その分がキャペックスに入らない


def da_range_includes_accretion(ticker: str, end: str) -> bool:
    """期末 end の D&A に、増加分を含む行（DepreciationAmortizationAndAccretionNet）を採ってよいか（範囲の判定は1か所）。
    Layer3 のキャペックス（cf_lines の ppe＋software）が増加分の対象を含むかで決める。対象（核燃料の取得）の行が、投資CFの区分に
    キャペックスと別にある（対象のタグ・払い出しの値あり）期は含まない（その分は D&A の増加分の行に入っていても、キャペックスに無い）。
    別の行が無ければ、取得はキャペックスの行に入っている（CEG・VST。SOUN は対象が無く、この行が D&A の行そのもの）。
    cf_lines の記録が無い期（2021年より前等）は、同じ銘柄のほかの期に別の行があれば含まない"""
    ends, covered = _da_object_line_ends(ticker)
    if end in ends:
        return False
    if end in covered:
        return True
    return not ends


_DA_OBJECT_CACHE: dict = {}


def _da_object_line_ends(ticker: str) -> tuple:
    """(対象の別の行に値のある期末の集合, cf_lines の記録がある期末の集合)。銘柄ごとに1回だけ読む"""
    if ticker not in _DA_OBJECT_CACHE:
        from .cf_lines import line_kinds, load_records
        ends: set = set()
        covered: set = set()
        for rec in load_records(ticker).values():
            if rec.get("status") != "ok":
                continue
            for kind, x in line_kinds(rec):
                if kind == "total":
                    covered |= {k.split("~")[-1] for k in x["values"]}
                    continue
                local = x["concept"].split(":", 1)[-1]
                if kind in ("ppe", "software") or not DA_ACCRETION_OBJECT.search(local) or re.search(r"Proceed|Sale", local):
                    continue
                ends |= {k.split("~")[-1] for k, v in x["values"].items() if v}
        _DA_OBJECT_CACHE[ticker] = (ends, covered)
    return _DA_OBJECT_CACHE[ticker]


def _da_key(e: dict) -> tuple:
    return (e["end"], bool(e.get("is_annual")))


def _apply_da_scope_rules(ticker: str, per_tag_normalized: list, used_concepts: list, pair: tuple) -> tuple:
    """D&A の規則4・5・範囲（上のコメント）。マージの前、_add_partial_sum_series の後に呼ぶ。値は変えず、採らない期を除く"""
    per_tag = list(per_tag_normalized)
    used = list(used_concepts)
    d_tag, a_tag = pair

    def series(tag: str) -> list:
        return per_tag[used.index(tag)] if tag in used else []

    def put(tag: str, lst: list) -> None:
        per_tag[used.index(tag)] = lst

    def live(lst: list) -> dict:
        return {_da_key(e): e for e in lst if not e.get("is_ytd") and e.get("val")}

    # ── 規則4 ──
    oth, amo = live(series(DA_OTHER_TAG)), live(series(a_tag))
    sum2: dict = {}
    for k, oe in oth.items():
        ae = amo.get(k)
        if ae is None or not (ae["val"] > oe["val"] > 0):
            continue
        n = dict(oe)
        n.pop("_asof", None)
        n["val"] = oe["val"] + ae["val"]
        n["first_val"] = (oe["first_val"] + ae["first_val"]
                          if oe.get("first_val") is not None and ae.get("first_val") is not None else n["val"])
        n["first_filed"] = max(x for x in (oe.get("first_filed"), ae.get("first_filed")) if x) if (
            oe.get("first_filed") or ae.get("first_filed")) else None
        n["source_tag"] = DA_OTHER_TAG + "+" + a_tag
        n["partial_sum"] = True
        sum2[k] = n
    sum1_name = d_tag + "+" + a_tag
    if sum2:
        s1 = live(series(sum1_name))
        for k in list(sum2):
            if k in s1 and s1[k]["val"] >= sum2[k]["val"]:
                del sum2[k]
        if sum1_name in used:
            put(sum1_name, [e for e in series(sum1_name) if e.get("is_ytd") or _da_key(e) not in sum2])
        for t in DA_TOTAL_LEVELS[:2]:
            if t not in used:
                continue
            kept = []
            for e in series(t):
                k = _da_key(e)
                if (k in sum2 and not e.get("is_ytd") and e.get("val")
                        and abs(e["val"] - oth[k]["val"]) <= PARTIAL_TOTAL_TOLERANCE * abs(e["val"])):
                    sum2[k]["total_tag_was_partial"] = t       # 合計のタグが Other だけ（MRVL FY22・FY23）
                    continue
                kept.append(e)
            put(t, kept)
        if sum2:
            pos = min(used.index(t) for t in (d_tag, a_tag, sum1_name) if t in used) if any(t in used for t in (d_tag, a_tag, sum1_name)) else len(used)
            per_tag.insert(pos, sorted(sum2.values(), key=lambda x: x["end"]))
            used.insert(pos, DA_OTHER_TAG + "+" + a_tag)
    if DA_OTHER_TAG in used:                                   # Other は部分の材料だけ。単独では採らない
        i = used.index(DA_OTHER_TAG)
        del per_tag[i], used[i]

    # ── 規則5・範囲 ──
    levels = [t for t in DA_TOTAL_LEVELS if t in used]
    by = {t: live(series(t)) for t in levels}
    drop: dict = {t: set() for t in levels}
    keys = {k for t in levels for k in by[t]}
    acc_ok: set = set()                                          # 増加分を含む行を採ってよい期（範囲の判定）
    for k in keys:
        present = [t for t in levels if k in by[t]]
        in_range = DA_ACCRETION_TAG in present and da_range_includes_accretion(ticker, k[0])
        if in_range:
            acc_ok.add(k)
        eligible = [t for t in present if t != DA_ACCRETION_TAG or in_range]
        if not eligible:
            continue
        cur = eligible[0]
        for h in eligible[1:]:
            hv, cv = by[h][k]["val"], by[cur][k]["val"]
            if hv > cv * (1 + DA_HIERARCHY_TOLERANCE):
                drop[cur].add(k)                                 # 大きい方が合計・小さい方がその一部
                by[h][k]["total_tag_adopted_over"] = cur
                cur = h
            elif hv < cv * (1 - DA_HIERARCHY_TOLERANCE):         # 入れ子の向きが逆: 採らず印
                drop[h].add(k)
                by[cur][k]["total_tag_conflict"] = h
        if DA_ACCRETION_TAG in present and not in_range:
            av = by[DA_ACCRETION_TAG][k]["val"]
            if av > by[cur][k]["val"] * (1 + DA_HIERARCHY_TOLERANCE):
                by[cur][k]["total_tag_conflict"] = DA_ACCRETION_TAG   # 範囲に含まれない期: 増加分を含む行は採らず印
    for t in levels:
        if t == DA_ACCRETION_TAG:
            continue
        put(t, [e for e in series(t) if e.get("is_ytd") or _da_key(e) not in drop[t]])
    if DA_ACCRETION_TAG in used:
        i = used.index(DA_ACCRETION_TAG)
        s = [e for e in per_tag[i] if not e.get("is_ytd") and _da_key(e) in acc_ok and _da_key(e) not in drop[DA_ACCRETION_TAG]]
        del per_tag[i], used[i]
        if s:
            per_tag.insert(0, s)                                 # 採った期は合計のタグの扱い（和より先）
            used.insert(0, DA_ACCRETION_TAG)
    return per_tag, used


def _add_partial_sum_series(per_tag_normalized: list, used_concepts: list, pair: tuple) -> tuple:
    a_tag, b_tag = pair
    if a_tag not in used_concepts or b_tag not in used_concepts:
        return per_tag_normalized, used_concepts
    sa = per_tag_normalized[used_concepts.index(a_tag)]
    sb = per_tag_normalized[used_concepts.index(b_tag)]
    bk = {(e["end"], bool(e.get("is_annual"))): e for e in sb if not e.get("is_ytd") and e.get("val") is not None}
    out = []
    for e in sa:
        if e.get("is_ytd") or e.get("val") is None:
            continue
        o = bk.get((e["end"], bool(e.get("is_annual"))))
        if o is None:
            continue
        n = dict(e)
        n.pop("_asof", None)
        n["val"] = e["val"] + o["val"]
        n["first_val"] = (e["first_val"] + o["first_val"]
                          if e.get("first_val") is not None and o.get("first_val") is not None else n["val"])
        n["first_filed"] = max(x for x in (e.get("first_filed"), o.get("first_filed")) if x) if (
            e.get("first_filed") or o.get("first_filed")) else None
        n["source_tag"] = a_tag + "+" + b_tag
        n["partial_sum"] = True
        if o.get("retag_alias") or e.get("retag_alias"):
            n["retag_alias"] = o.get("retag_alias") or e.get("retag_alias")
        out.append(n)
    if not out:
        return per_tag_normalized, used_concepts
    pos = min(used_concepts.index(a_tag), used_concepts.index(b_tag))
    per_tag_normalized = list(per_tag_normalized)
    used_concepts = list(used_concepts)
    # 合計のタグの値が部分の1つに一致する期（ENTG: DepreciationDepletionAndAmortization が減価償却だけで、無形資産の償却は別の行）は、
    # 合計のタグでなく和を採る。合計のタグの値と部分の値が一致しない期（合計が本物）は今までどおり合計のタグ（SEC-RETAG-RECONCILE-1）
    comp = {}
    for e in sa:
        k = (e["end"], bool(e.get("is_annual")))
        if not e.get("is_ytd") and e.get("val") is not None and k in bk:
            comp[k] = (e["val"], bk[k]["val"])
    sum_by = {(n["end"], bool(n.get("is_annual"))): n for n in out}
    for i, c in enumerate(used_concepts):
        if c in (a_tag, b_tag) or "+" in c:
            continue
        kept = []
        for e in per_tag_normalized[i]:
            k = (e["end"], bool(e.get("is_annual")))
            if (not e.get("is_ytd") and k in sum_by and k in comp and e.get("val") and all(x > 0 for x in comp[k])
                    and _total_tag_is_partial(e["val"], *comp[k])):
                sum_by[k]["total_tag_was_partial"] = c
                continue
            kept.append(e)
        per_tag_normalized[i] = kept
    per_tag_normalized.insert(pos, out)
    used_concepts.insert(pos, a_tag + "+" + b_tag)
    return per_tag_normalized, used_concepts


# [[LAYER3-MISSING-QUARTER-IMPLIED-GAP-1]]対応: 標準的な単四半期として
# 妥当なperiod_daysの範囲。105銘柄×32フィールド全数（is_annual・
# is_implied除外後、約38,000エントリ）のperiod_days分布を確認した結果、
# 正常な単四半期は83〜98日に密集しており、唯一の異常値（RCAT
# stock_based_compensationの優先タグ内欠落による誤合算値）は183日
# だった。75〜100日を範囲とすることで、正常値（83〜98日）には
# 十分な余裕を持たせつつ、183日の異常値は明確に除外できる。
# 27〜55日の少数の短期スタブ期間（IPO直後の端数月次報告等、APGE/CEG/
# FROG/LITE/VZで確認）はこの範囲より短いが正当なデータのため、
# range外と判定された場合でも即座に破棄せず次候補を探索し、
# 全候補が範囲外だった場合は元の優先候補の値を採用する
# （データを失わないためのフォールバック、下記_merge_normalized_by_priority参照）。
_STANDARD_QUARTER_MIN_DAYS = 75
_STANDARD_QUARTER_MAX_DAYS = 100

# [[LAYER3-ANNUAL-QUARTERLY-COLLISION-1]]対応: 標準的な年次として
# 妥当なperiod_daysの範囲。105銘柄×28フィールド全数のis_annual=True
# エントリ（11,517件）のperiod_days分布を確認した結果、95%が
# 363〜365日に、99%が370日以内に収まっていた。一方295日以下にも
# 156件のクラスタ（180〜295日、300日未満）があり、これは
# [[QUARTERLY-CLASSIFY-PERIOD-NO-UPPER-BOUND-1]]（quarterly.py::
# _classify_period()のis_annual判定に上限が無く、中間的な期間長の
# エントリを誤ってis_annual=Trueに分類するバグ）の実例と判明した
# （DELL等）。300日を下限とすることで、この誤分類クラスタと明確に
# 分離できる（_classify_period()自身が持つdays>300の代替分岐と
# 一致させた値）。上限400日は53週決算年度等の変則的な年度長にも
# 余裕を持たせるための保守的な値。
_STANDARD_ANNUAL_MIN_DAYS = 300
_STANDARD_ANNUAL_MAX_DAYS = 400


def _is_plausible_standalone_quarter(e: dict) -> bool:
    """
    標準的な単四半期として妥当なperiod_daysか判定する。
    is_annual・is_implied（Q4逆算等）エントリはチェック対象外（常にTrue）。
    period_days=0（残高スナップショット等のinstant fact）もチェック対象外
    （四半期の「長さ」という概念が存在しないフィールドのため）。
    """
    if e.get("is_annual") or e.get("is_implied"):
        return True
    period_days = e.get("period_days")
    if not period_days:
        return True
    return _STANDARD_QUARTER_MIN_DAYS <= period_days <= _STANDARD_QUARTER_MAX_DAYS


def _is_plausible_annual(e: dict) -> bool:
    """
    標準的な年次として妥当なperiod_daysか判定する
    （[[LAYER3-ANNUAL-QUARTERLY-COLLISION-1]]対応）。
    period_days=0（instant fact）はチェック対象外。
    """
    period_days = e.get("period_days")
    if not period_days:
        return True
    return _STANDARD_ANNUAL_MIN_DAYS <= period_days <= _STANDARD_ANNUAL_MAX_DAYS


def _merge_normalized_by_priority(per_tag_normalized: list) -> list:
    """
    候補タグごとに正規化済みの系列（per_tag_normalizedの並び順＝
    candidatesの優先順位）を、(end_date, is_annual)の複合キー単位で
    優先順位マージする。優先タグ（リスト先頭）にその期間・区分の
    エントリがあれば採用し、なければ次候補にフォールバックする。

    [[LAYER3-ANNUAL-QUARTERLY-COLLISION-1]]対応: end_dateのみをキーに
    すると、カレンダー年決算企業の年次エントリ（is_annual=True、365日
    前後）と「Q4単独開示」エントリ（fp='FY'だが実際は91日程度、
    is_annual=False）が同一end_dateを持つ場合に競合し、一方が黙って
    破棄される問題があった（[[XBRL-TAG-KLAC-1]]と同型のパターン）。
    is_annualをキーに含めることで、年次・四半期を別スロットに分離し、
    両方とも最終出力に残す。

    [[LAYER3-MISSING-QUARTER-IMPLIED-GAP-1]]対応: is_annual=False
    スロット内で優先タグのエントリが標準的な単四半期として妥当な
    period_daysの範囲から外れている場合（優先タグ自体が特定四半期の
    報告を欠落させ、隣接四半期と合算した値を報告しているケース。RCAT
    等で確認）、そのエントリを不採用とし、次候補タグの同一キーの
    エントリを探す。is_annual=Trueスロットについても同様の妥当性判定
    （_is_plausible_annual）を適用する。全候補が範囲外だった場合は、
    データを完全に失わないよう最も優先度の高い候補の値にフォールバック
    する（27〜55日の正当な短期スタブ期間等を誤って欠落させないため）。

    [[LAYER3-IMPLIED-BLOCKS-FALLBACK-1]]対応: 上記の選択はタグ優先順位
    のみに従っていたため、優先タグに欠落四半期逆算（is_implied=True）
    による派生値が新規に生成されると、それが実報告値（is_implied=False）
    を持つ下位タグより先に採用されてしまう問題があった（ONDS
    selling_and_marketing 2024Q1で実データ確認: 最優先タグの狭い概念
    "広告費のみ"の派生値26,143が、次点タグの正しい報告値1,321,149より
    先に採用されていた）。「実報告データは派生値より常に優先する」
    原則をタグ優先順位より上位に置くため、①is_implied=Falseかつ妥当な
    エントリをタグ優先順位順に探し、②該当が1件もない場合のみ
    is_implied=Trueのエントリをタグ優先順位順に探す、の2段階選択に
    変更する。
    """
    candidates_by_key: dict[tuple, list] = defaultdict(list)
    for normalized in per_tag_normalized:
        for e in normalized:
            candidates_by_key[(e["end"], bool(e.get("is_annual")))].append(e)

    merged: list = []
    for (end, is_annual), entries in candidates_by_key.items():
        plausible_check = _is_plausible_annual if is_annual else _is_plausible_standalone_quarter
        chosen = next(
            (e for e in entries if not e.get("is_implied") and plausible_check(e)),
            None,
        )
        if chosen is None:
            chosen = next((e for e in entries if plausible_check(e)), entries[0])
        merged.append(chosen)

    return sorted(merged, key=lambda x: x["end"])


# ---------------------------------------------------------------------------
# YTD→単四半期差分変換（NORMALIZER-YTD-METADATA-STALE-1対応）
# ---------------------------------------------------------------------------

def _restating_filings(raw_entries: list) -> frozenset:
    """[[QUARTERLY-BASIS-MIX-1]] 案4: 同じ項目の前年の同じ期（YTD・単独四半期）を YTD_RESTATE_MIN_RATIO 以上
    組み替えた申告（accn）。first_filed が今の申告より前で、first_val と今の値の差が first_val の絶対値の
    その割合以上で、同じ申告がその期の約1年後（330〜400日）の同じ長さの期も申告しているもの。"""
    by_accn: dict = defaultdict(set)
    for e in raw_entries:
        if not e.get("is_annual") and e.get("accn") and e.get("start") and e.get("end"):
            by_accn[e["accn"]].add((e["start"], e["end"]))
    out = set()
    for e in raw_entries:
        fv, ff, v, f, accn = e.get("first_val"), e.get("first_filed"), e.get("val"), e.get("filed"), e.get("accn")
        if e.get("is_annual") or fv is None or v is None or not fv or not ff or not f or not accn or ff >= f:
            continue
        if abs(v - fv) < YTD_RESTATE_MIN_RATIO * abs(fv):
            continue
        try:
            s0, e0 = date.fromisoformat(e["start"]), date.fromisoformat(e["end"])
            later = any(330 <= (date.fromisoformat(e1) - e0).days <= 400
                        and abs((date.fromisoformat(e1) - date.fromisoformat(s1)).days - (e0 - s0).days) <= 15
                        for s1, e1 in by_accn[accn])
        except (KeyError, ValueError, TypeError):
            later = False
        if later:
            out.add(accn)
    return frozenset(out)


def _ytd_to_quarterly(fy_entries: list, restating: frozenset = frozenset()) -> tuple[list, list]:
    """
    YTDエントリのリストを受け取り、差分変換した単一四半期エントリを返す。

    [[QUARTERLY-BASIS-MIX-1]] 案4: 今の累計の申告がrestating（_restating_filings()）に入っていて
    前の累計がそれより前の申告から来ているときは、差し引きで四半期を作らずに欠けにする
    （次の差し引きの起点には今の累計を使う）。

    YTD→四半期の差し引きの唯一の実装（normalizer.py・parser.py もこれを呼ぶ。2026-12-07 に normalizer の写しを消した）。差分変換後の
    start/period_days を変換後の期間（前四半期end翌日〜当四半期end）に
    再計算する点が異なる（NORMALIZER-YTD-METADATA-STALE-1のメタデータ
    不整合を修正: 旧実装はvalのみYTD差分にし、start/period_daysをYTD期間
    のまま残していた）。

    [[NORMALIZER-YTD-METADATA-STALE-1]]normalizer.py側修正時に発見した
    本関数自体のオフバイワン修正（2026-09-10）: 起点をprev_end自体（前
    四半期のend日そのもの）としていたため、start日が前四半期のend日と
    同一になり、period_daysが1日過大だった（AAPL実データ: Q2 CapEx
    start=2025-12-27・period_days=91だったが、本人申告SAエントリ
    〈Revenue等〉の実際の慣例はstart=2025-12-28・period_days=90）。
    起点を「prev_endの翌日」に修正する。

    戻り値: (converted, unresolved)
    """
    converted: list = []
    unresolved: list = []
    prev_ytd: float = 0
    prev_ytd_known = False
    prev_end: str | None = None
    prev_filed = ""
    # [[LAYER3-FIRST-FILED-DATE-1]]: 前回までの累計の first_filed・first_val・_asof（valと同じ計算でたどる）
    prev_first: dict = ZERO_TERM

    for entry in fy_entries:
        new_entry = dict(entry)

        if not entry.get("is_ytd"):
            standalone = entry["val"]
            prev_ytd += standalone
            prev_ytd_known = True
            prev_end = entry["end"]
            prev_filed = max(prev_filed, entry.get("filed", ""))
            prev_first = derive([(1, prev_first), (1, entry)])
            new_entry["val"] = standalone
            converted.append(new_entry)
            continue

        if not prev_ytd_known:
            unresolved.append(new_entry)
            prev_ytd = entry["val"]
            prev_ytd_known = True
            prev_end = entry["end"]
            prev_filed = entry.get("filed", "")
            prev_first = derive([(1, entry)])
            continue

        if entry.get("accn") in restating and prev_filed < entry.get("filed", ""):
            logger.warning(
                "YTD basis break for end=%s fp=%s val=%s prev_ytd=%s prev_filed=%s filed=%s: quarter left missing",
                entry.get("end"), entry.get("fp"), entry["val"], prev_ytd, prev_filed, entry.get("filed"),
            )
            prev_ytd = entry["val"]
            prev_end = entry["end"]
            prev_filed = entry.get("filed", "")
            prev_first = derive([(1, entry)])
            continue

        standalone = entry["val"] - prev_ytd
        set_derived(new_entry, derive([(1, entry), (-1, prev_first)]))
        prev_first = derive([(1, entry)])
        if prev_ytd > 0 and entry["val"] < prev_ytd:
            new_entry["anomaly"] = True
            logger.warning(
                "YTD reversal for end=%s fp=%s val=%s prev_ytd=%s",
                entry.get("end"), entry.get("fp"), entry["val"], prev_ytd,
            )

        # --- NORMALIZER-YTD-METADATA-STALE-1対応: start/period_daysを
        #     変換後の単四半期期間に再計算する（起点はprev_endの翌日） ---
        new_start = None
        period_days = entry.get("period_days")
        if prev_end:
            try:
                new_start_date = date.fromisoformat(prev_end) + timedelta(days=1)
                new_start = new_start_date.isoformat()
                period_days = (date.fromisoformat(entry["end"]) - new_start_date).days
            except (ValueError, TypeError):
                new_start = None
                period_days = entry.get("period_days")

        prev_ytd = entry["val"]
        prev_end = entry["end"]
        prev_filed = entry.get("filed", "")
        new_entry["is_ytd"] = False
        new_entry["val"] = standalone
        if new_start:
            new_entry["start"] = new_start
        if period_days is not None:
            new_entry["period_days"] = period_days
        converted.append(new_entry)

    return converted, unresolved


def _normalize_field_entries(raw_entries: list, additive: bool = True, break_on_restating: bool = True) -> list:
    """
    1フィールドのエントリ群をYTD→単四半期変換する
    （normalizer.py の `_normalize_field` はこの関数を呼ぶ。2026-12-07 に写しを消した）。

    additive=False（株式数等の足し算できない値、NON_ADDITIVE_FIELDS）のときは
    変換せず、年次と単独四半期のエントリだけを返す（YTD累計は捨てる）。

    [[QUARTERLY-BASIS-MIX-1]] 案4: 累計どうしのベースが違う差し引きは欠けにする（_ytd_to_quarterly()）。
    break_on_restating=False は案4の前の動き（normalizer.py が呼ぶ。normalized/ の値を変えないため。2026-12-07、規則2の一本化で写しを消したときに残した）。
    """
    if not raw_entries:
        return []

    annual = [e for e in raw_entries if e.get("is_annual")]
    quarterly = [e for e in raw_entries if not e.get("is_annual")]

    sa_entries = [e for e in quarterly if not e.get("is_ytd")]
    ytd_entries = [e for e in quarterly if e.get("is_ytd")]

    if not additive:
        return sorted(annual + sa_entries, key=lambda x: x["end"])

    if not ytd_entries:
        return sorted(annual + sa_entries, key=lambda x: x["end"])

    ytd_starts = {e["start"] for e in ytd_entries}
    chain_entries = [e for e in quarterly if e["start"] in ytd_starts]
    passthrough_entries = [e for e in quarterly if e["start"] not in ytd_starts]

    by_fy_start: dict[str, list] = defaultdict(list)
    for e in chain_entries:
        by_fy_start[e["start"]].append(e)

    restating = _restating_filings(raw_entries) if break_on_restating else frozenset()
    converted: list = []
    unresolved: list = []
    for fy_start, fy_entries in by_fy_start.items():
        sorted_entries = sorted(fy_entries, key=lambda x: x["end"])
        c, u = _ytd_to_quarterly(sorted_entries, restating)
        converted.extend(c)
        unresolved.extend(u)

    by_end: dict[str, list] = defaultdict(list)
    for e in passthrough_entries:
        by_end[e["end"]].append(("passthrough", e))
    for e in converted:
        by_end[e["end"]].append(("converted", e))

    all_quarterly: list = []
    for end_date, candidates in by_end.items():
        raw_sa = [e for kind, e in candidates if kind == "passthrough"]
        pool = raw_sa if raw_sa else [e for kind, e in candidates if kind == "converted"]
        all_quarterly.append(select_latest_filed(pool))
    all_quarterly.extend(unresolved)

    all_quarterly.sort(key=lambda x: x["end"])
    return sorted(annual + all_quarterly, key=lambda x: x["end"])


# ---------------------------------------------------------------------------
# 欠落四半期逆算（任意欠落四半期の逆算、[[LAYER3-ANCHOR-MISSING-LOOKBACK-
# WINDOW-1]]対応）。normalizer.py::_build_missing_quarter_implied_entries()
# の移植（先頭欠落パターンのみに限定した派生版）。
#
# 【末尾欠落パターンを対象外とした理由】normalizer.py版は先頭・末尾どちらの
# 欠落も扱うが、末尾欠落（FY−Q1−Q2−Q3=Q4型）はq4_implied.pyの担当領域と
# 数学的に同型である。本関数はタグ単位・クロスタグマージ前に適用するため、
# 末尾欠落も扱うと「単一タグのみの視点」で独自にQ4相当を再計算してしまい、
# マージ後の統合系列（複数タグ横断）を使う既存q4_implied.pyの結果と乖離する
# ことが実データで判明した（DDOG NetIncome 2024-12-31: 旧パイプラインは
# クロスタグマージ後の異常な断片エントリによりq4_implied.py側のQ4逆算が
# 発火せず旧データはそのまま残っていたが、本関数はタグ単位のためこの断片を
# 見ずに独自にQ4を再計算し、値が旧normalized/と乖離した。ASTS Revenue・
# ONDS SMでも同型の乖離を確認）。末尾欠落はq4_implied.pyに完全に委ね、
# 本関数は末尾欠落と重複しない先頭欠落パターンのみを扱う。
# ---------------------------------------------------------------------------

# 適用対象フィールド（スコープ制限）。normalizer.py::normalize()内の既存
# 13フィールドスコープ（Revenue/_COGS/OCF/ICF/CFF/CapEx/RD/SM/SBC/DA/
# NetIncome/OperatingIncome/GrossProfit）をsnake_caseで踏襲する。
# q4_implied.py::Q4_IMPLIED_FIELDS（16フィールド、PascalCase）とは非対称
# であり、finance_lease_payments・buybackは含まない（normalizer.py側が
# 元々この2フィールドを欠落四半期逆算の対象にしていないため、既存動作を
# 変えない範囲でスコープを揃える。詳細はq4_implied.pyのdocstring参照）。
# この関数自体にはフィールド種別のガードが無く、shares/stock系フィールド
# （shares_diluted等）に適用すると符号異常な値を生む（105銘柄スキャンで
# 実データ確認済み）ため、呼び出し側は必ずこのスコープで絞り込むこと。
#
# [[LAYER3-SGA-Q4-MISSING-1]]対応（2026-07-29）: selling_general_and_
# administrativeを追加。Layer2スキーマ追加時の新規フィールドのため
# normalizer.py側の元々の13フィールドスコープには存在しなかったが、SM
# 同様のフロー系費用項目であり本関数の適用対象として妥当。
#
# [[LAYER3-TTM-REGRESSION-NEWFIELD-BLINDSPOT-1]]対応: 同じくLayer2スキーマ
# 追加時の新規フィールドであるshort_term_investments・total_liabilities
# （category="stock"）・eps_basic・eps_diluted（比率フィールド）は、上記
# 「shares/stock系フィールドに適用すると符号異常な値を生む」ガード対象と
# 同種の理由で意図的にこのスコープに含めていない（詳細はq4_implied.pyの
# モジュールdocstring参照）。cost_of_revenueは元々このスコープに含まれている。
MISSING_QUARTER_IMPLIED_FIELDS = frozenset({
    "revenue", "cost_of_revenue",
    "operating_cash_flow", "investing_cash_flow", "financing_cash_flow",
    "capital_expenditure",
    "research_and_development", "selling_and_marketing",
    "stock_based_compensation", "depreciation_and_amortization",
    "net_income", "operating_income", "gross_profit",
    "selling_general_and_administrative",
})


def _build_missing_quarter_implied_entries(entries: list) -> list:
    """
    複数四半期分のYTD累計（is_ytd=Trueのまま未解決で残っているエントリ、
    または年次実績）から、既知の単独四半期を差し引いて、残る1四半期分の
    値を逆算する。normalizer.py::_build_missing_quarter_implied_entries()
    のアルゴリズムをベースに、**先頭欠落パターンのみ**に限定した派生版
    （9ヶ月累計等の中間累計からも欠落四半期を復元できるようにする一般化。
    例: H1 YTD − Q2単独 = Q1）。

    対象スパン内にちょうど1四半期分の欠落がある場合のみ逆算する
    （複数四半期欠落・重複計上の疑いがある場合は対象外とし何もしない）。
    欠落位置は先頭（既知四半期群より前）のみ対応。末尾欠落
    （FY−Q1−Q2−Q3=Q4型）はq4_implied.pyの担当領域のため対象外とし、
    中間の飛び地も非対応（モジュール冒頭のコメント参照）。
    """
    cumulative_candidates = [
        e for e in entries
        if (e.get("is_annual") or e.get("is_ytd")) and e.get("val") is not None
        and e.get("start") and e.get("end")
    ]
    known_quarters = [
        e for e in entries
        if not e.get("is_annual") and not e.get("is_ytd") and e.get("val") is not None
    ]

    result: list = []
    for cand in cumulative_candidates:
        c_start, c_end, c_val = cand["start"], cand["end"], cand["val"]
        try:
            span_days = (date.fromisoformat(c_end) - date.fromisoformat(c_start)).days
        except (ValueError, TypeError):
            continue

        # 単一四半期未満のスパンは対象外（2四半期分=約150日以上のみ）
        if span_days < 150:
            continue
        n_quarters = round(span_days / 91)
        if n_quarters < 2:
            continue

        contained = [
            q for q in known_quarters
            if q.get("start", "") >= c_start and q.get("end", "") <= c_end
        ]
        if len(contained) != n_quarters - 1:
            continue  # ちょうど1四半期分の欠落でなければ対象外（安全側に倒す）

        contained_sorted = sorted(contained, key=lambda x: x["start"])
        try:
            covered_span = sum(
                (date.fromisoformat(q["end"]) - date.fromisoformat(q["start"])).days
                for q in contained_sorted
            )
        except (ValueError, TypeError):
            continue
        # 既知四半期の合計期間 + 欠落想定1四半期(約91日) がスパン全体と
        # ほぼ一致することを確認（重複・飛び地の混入を防ぐ簡易チェック）
        if abs(covered_span + 91 - span_days) > 20:
            continue

        first_known_start = contained_sorted[0]["start"]
        if first_known_start <= c_start:
            # 欠落四半期が先頭でない（末尾または中間の飛び地）。末尾欠落
            # （FY−Q1−Q2−Q3=Q4型）はq4_implied.pyの担当領域のため、本関数
            # では意図的に何もしない（モジュール冒頭のコメント参照）。
            continue
        # 欠落四半期は先頭（既知四半期群より前）
        try:
            missing_end = (
                date.fromisoformat(first_known_start) - timedelta(days=1)
            ).isoformat()
        except (ValueError, TypeError):
            continue
        missing_start = c_start

        missing_val = c_val - sum(q["val"] for q in contained_sorted)
        first = derive([(1, cand)] + [(-1, q) for q in contained_sorted])  # [[LAYER3-FIRST-FILED-DATE-1]]

        try:
            period_days = (date.fromisoformat(missing_end) - date.fromisoformat(missing_start)).days
        except (ValueError, TypeError):
            period_days = 90

        result.append({
            "end":         missing_end,
            "start":       missing_start,
            "val":         missing_val,
            "fp":          "implied",
            "fy":          cand.get("fy"),
            "form":        cand.get("form", ""),
            "filed":       cand.get("filed", ""),
            "accn":        cand.get("accn", ""),
            "period_days": period_days,
            "is_ytd":      False,
            "is_annual":   False,
            "is_implied":  True,
            **first,
        })

    # 複数の累計候補（例: 6ヶ月YTDと9ヶ月YTDの両方）が同一の欠落四半期を
    # 独立に逆算することがあるため、(start, end) 単位で重複排除する。
    # 値が食い違う場合は不整合として両方除外する（HQY GrossProfit/_COGS
    # end=2021-04-30で実データ確認済みの挙動）。
    by_period: dict[tuple, list] = defaultdict(list)
    for e in result:
        by_period[(e["start"], e["end"])].append(e)

    deduped: list = []
    for period, candidates in by_period.items():
        vals = {round(c["val"], 2) for c in candidates}
        if len(vals) == 1:
            deduped.append(candidates[0])
        else:
            logger.warning(
                "missing quarter implied value mismatch for %s: %s",
                period, [c["val"] for c in candidates],
            )

    return deduped


# ---------------------------------------------------------------------------
# Q4逆算本体はcommon/sec_data/q4_implied.py::build_q4_implied_entries()に
# 集約済み（[[Q4-IMPLIED-CALC-TRIPLICATION-1]]・[[LAYER3-Q4-IMPLIED-
# NOT-MIGRATED-1]]対応）。ここではimportして再利用する（上部import参照）。
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# FCF共有関数（parser.py・ttm_calculator.pyの既存計算式と同一）
# ---------------------------------------------------------------------------

# calc_fcf()は呼び出し元0件のまま「両方が本関数を呼ぶ」と書かれていたため削除した
# （[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段1、2026-11-02。FCFの式は common/sec_data/fcf.py の1か所）


# ---------------------------------------------------------------------------
# 銘柄単位のLayer3構築
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# GrossProfitバックフィル（[[LAYER3-GROSSPROFIT-BACKFILL-MISSING-1]]対応）。
# normalizer.py::_calc_gross_profit()の移植。
# ---------------------------------------------------------------------------

def _index_quarterly_by_end(entries: list) -> dict:
    """
    非annualの四半期エントリをend日付でインデックス化する（valueではなく
    エントリ全体を保持）。normalizer.py もこれを呼ぶ（2026-12-07 に写しを消した）。

    同一end日付に複数候補が存在する場合（単独四半期値=is_ytd Falseと、
    まだ最終クリーンアップ前で残っている未解決の累積値=is_ytd Trueが
    共存するケース）、単独四半期値を優先する。単独四半期値がない場合のみ
    累積値にフォールバックし、同種同士では最新filed優先とする。
    """
    by_end: dict[str, list] = defaultdict(list)
    for e in entries:
        if e.get("is_annual"):
            continue
        by_end[e["end"]].append(e)

    result: dict[str, dict] = {}
    for end_date, candidates in by_end.items():
        sa = [c for c in candidates if not c.get("is_ytd")]
        pool = sa if sa else candidates
        result[end_date] = select_latest_filed(pool)
    return result


def _backfill_gross_profit(fields_out: dict) -> None:
    """
    gross_profitが欠落している四半期をrevenue − cost_of_revenueで
    逆算する。normalizer.py::_calc_gross_profit()と同一のアルゴリズム
    （[[LAYER3-GROSSPROFIT-BACKFILL-MISSING-1]]対応）。

    build_ticker_store()の全フィールドループが完了した後の後処理として
    呼び出すこと。config/sec_concept_definitions.jsonのフィールド定義
    順序ではrevenueが7番目・cost_of_revenueが30番目と大きく離れており、
    ループ内で参照するとcost_of_revenueが未処理のタイミングと衝突する
    ため、ループ完了後の一括後処理でなければrevenue・cost_of_revenue
    双方の最終値（マージ・欠落四半期逆算・Q4逆算まで完了済み）を確実に
    参照できない。

    fields_outを直接変更する（gross_profitキーのentriesに追加）。
    既存gross_profitエントリのend日付には追加しない（上書きしない）ため
    _merge_normalized_by_priority()の再実行は不要。出力エントリには
    is_impliedではなく"backfilled": Trueを設定する（normalizer.py側の
    既存規約を踏襲）。
    """
    gp_field = fields_out.get("gross_profit")
    rev_field = fields_out.get("revenue")
    cogs_field = fields_out.get("cost_of_revenue")
    if gp_field is None or rev_field is None or cogs_field is None:
        return

    gp_entries = gp_field["entries"]
    rev_entries = rev_field["entries"]
    cogs_entries = cogs_field["entries"]

    if not cogs_entries or not rev_entries:
        return

    # 既存gross_profitのend日付集合
    gp_ends = {e["end"] for e in gp_entries if not e.get("is_annual")}

    rev_by_end = _index_quarterly_by_end(rev_entries)
    cogs_by_end = _index_quarterly_by_end(cogs_entries)

    backfilled: list = []
    for end_date, rev_entry in rev_by_end.items():
        if end_date in gp_ends:
            continue
        cogs_entry = cogs_by_end.get(end_date)
        if cogs_entry is None or rev_entry.get("val") is None or cogs_entry.get("val") is None:
            continue
        # revenue・cost_of_revenueは符号が正なので単純差分
        gp_val = rev_entry["val"] - abs(cogs_entry["val"])
        backfilled.append({
            **{k: rev_entry[k] for k in ("end", "start", "fp", "fy", "form", "filed",
                                          "period_days", "is_ytd", "is_annual")
               if k in rev_entry},
            "val": gp_val,
            "accn": rev_entry.get("accn", ""),
            "backfilled": True,
            **derive([(1, rev_entry), (-1, abs_term(cogs_entry))]),  # [[LAYER3-FIRST-FILED-DATE-1]]
        })

    # 年次（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段6）: 年次の粗利が無い期末日を、同じ申告（accn）の売上−売上原価で埋める。
    # 売上が0以下・原価が負・粗利が売上を超える年は作らない（ETN・TDY の売上が0や一部だけの年を拾わない）
    gp_ends_a = {e["end"] for e in gp_entries if e.get("is_annual")}
    rev_a = {e["end"]: e for e in rev_entries if e.get("is_annual") and e.get("val") is not None}
    cogs_a = {e["end"]: e for e in cogs_entries if e.get("is_annual") and e.get("val") is not None}
    for end_date, rev_entry in rev_a.items():
        cogs_entry = cogs_a.get(end_date)
        if end_date in gp_ends_a or cogs_entry is None:
            continue
        if rev_entry.get("accn") != cogs_entry.get("accn") or rev_entry["val"] <= 0 or cogs_entry["val"] < 0:
            continue
        if abs(cogs_entry["val"]) > rev_entry["val"]:
            continue
        backfilled.append({
            **{k: rev_entry[k] for k in ("end", "start", "fp", "fy", "form", "filed",
                                          "period_days", "is_ytd", "is_annual")
               if k in rev_entry},
            "val": rev_entry["val"] - abs(cogs_entry["val"]),
            "accn": rev_entry.get("accn", ""),
            "backfilled": True,
            **derive([(1, rev_entry), (-1, abs_term(cogs_entry))]),
        })

    if backfilled:
        gp_field["entries"] = sorted(gp_entries + backfilled, key=lambda x: x["end"])


def _backfill_operating_income(fields_out: dict) -> None:
    """
    operating_incomeが欠落している四半期を、GP法（gross_profit -
    research_and_development - selling_general_and_administrative、
    統合SGAを報告しない企業はselling_and_marketingで代替）で逆算する。
    `[[LAYER3-OI-RECONSTRUCTION-FALLBACK-GAP-1]]`対応。

    `common/sec_data/parser.py::_backfill_operating_income()`のGP法部分と
    同一アルゴリズムだが、以下2点は意図的にスコープを絞った（着手前の
    実消費者調査により判明した設計判断、詳細はBACKLOG_DONE.md参照）:

    - **四半期粒度が対象**（parser.py版は年次のみ。年次は段7b〈2026-12-20〉で下の `_backfill_operating_income_annual` に移した。
      pretax 法・RestructuringCharges 控除もそちら）。Layer3の実消費者
      `src/tail/tail_dcf_bridge.py`・`quarterly_review_generator.py`は
      いずれも`get_latest_quarterly()`/`get_quarterly_series()`で
      四半期粒度のoperating_incomeを参照しており、年次粒度の消費者は
      現状存在しないため。
    - pretax調整法は本関数ではなく `_backfill_operating_income_quarterly_pretax`（段7f、2026-12-24）が、本関数の後に
      GP法で取れなかった四半期へ年次と同じ規則で当てる（gross_profit自体が構造的に存在しないASTS等）。
    - **RestructuringCharges控除
      （`[[OI-RECONSTRUCTION-MISSING-OPEX-LINES-1]]`相当）は未実装**。
      Layer3に`restructuring_charges`フィールド自体が未定義であり、
      四半期粒度でのYTD→四半期変換を新規実装するコストに見合う改善幅か
      要検討のため、GP法の基本形（RestructuringCharges控除なし）に
      とどめた。既存のparser.py側（年次・RestructuringCharges控除あり）
      と比べてやや粗い精度になる点に注意。

    **GP法入力の整合性ガード**（parser.py同型、案D）: revenue =
    gross_profit + cost_of_revenueという定義上の関係が成立しない
    （|gross_profit| > |revenue|）場合はgross_profitを信頼できない
    測定値とみなし使用しない。

    build_ticker_store()の全フィールドループ完了後、
    _backfill_gross_profit()の**後**に呼び出すこと（依存するgross_profit
    の最終値〈backfill済み含む〉を確実に参照するため）。

    fields_outを直接変更する（operating_incomeキーのentriesに追加）。
    既存operating_incomeエントリのend日付には追加しない（上書きしない）
    ため_merge_normalized_by_priority()の再実行は不要。出力エントリには
    "backfilled": True・"backfill_source": "reconstructed_gp"を設定する。
    """
    oi_field = fields_out.get("operating_income")
    gp_field = fields_out.get("gross_profit")
    rd_field = fields_out.get("research_and_development")
    sga_field = fields_out.get("selling_general_and_administrative")
    sm_field = fields_out.get("selling_and_marketing")
    rev_field = fields_out.get("revenue")
    if oi_field is None or gp_field is None:
        return

    oi_entries = oi_field["entries"]
    gp_entries = gp_field["entries"]
    if not gp_entries:
        return

    oi_ends = {e["end"] for e in oi_entries if not e.get("is_annual")}
    gp_by_end = _index_quarterly_by_end(gp_entries)
    rd_by_end = _index_quarterly_by_end(rd_field["entries"]) if rd_field else {}
    sga_by_end = _index_quarterly_by_end(sga_field["entries"]) if sga_field else {}
    sm_by_end = _index_quarterly_by_end(sm_field["entries"]) if sm_field else {}
    rev_by_end = _index_quarterly_by_end(rev_field["entries"]) if rev_field else {}

    backfilled: list = []
    for end_date, gp_entry in gp_by_end.items():
        if end_date in oi_ends:
            continue
        gp_val = gp_entry.get("val")
        if gp_val is None:
            continue

        # スケール不一致ガード（着手時の実データ検証で発見、案外の追加分）:
        # 52/53週決算企業（JNJ等）で、fp="FY"だがis_annual=Falseに分類
        # された年次スケールの値が"四半期"として紛れ込むケースが確認された
        # （JNJ実測: gross_profitのみend=2023-01-01/2023-12-31でfp="FY"・
        # 年次スケール$13.8B/$14.6Bとなる一方、同end日のR&D/SGAは
        # fp="Q4"・四半期スケール$3-5Bのまま——スケールの異なる値を
        # 引き算すると意味のない値が生成される。この期間分類自体の不整合は
        # `[[LAYER3-ANNUAL-CLASSIFICATION-DROPS-DATA-1]]`とは別種の問題
        # のため新規登録し、本関数側では逆算対象から機械的に除外する
        # 防御ガードのみ追加する）。
        if gp_entry.get("fp") == "FY":
            continue

        # GP法入力の整合性ガード（parser.py同型、案D）
        rev_entry = rev_by_end.get(end_date)
        rev_val = rev_entry.get("val") if rev_entry else None
        if rev_val is not None and abs(gp_val) > abs(rev_val):
            continue

        rd_entry = rd_by_end.get(end_date)
        rd_val = rd_entry.get("val") if rd_entry else None
        if rd_val is None:
            continue

        sga_entry = sga_by_end.get(end_date)
        sga_val = sga_entry.get("val") if sga_entry else None
        if sga_val is None:
            sga_entry = sm_by_end.get(end_date)
            sga_val = sga_entry.get("val") if sga_entry else None
        if sga_val is None:
            continue

        oi_val = gp_val - rd_val - sga_val
        backfilled.append({
            **{k: gp_entry[k] for k in ("end", "start", "fp", "fy", "form", "filed",
                                         "period_days", "is_ytd", "is_annual")
               if k in gp_entry},
            "val": oi_val,
            "accn": gp_entry.get("accn", ""),
            "backfilled": True,
            "backfill_source": "reconstructed_gp",
            **derive([(1, gp_entry), (-1, rd_entry), (-1, sga_entry)]),  # [[LAYER3-FIRST-FILED-DATE-1]]
        })

    if backfilled:
        oi_field["entries"] = sorted(oi_entries + backfilled, key=lambda x: x["end"])


# 年次の営業利益の逆算（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7b、2026-12-20。parser.py::_backfill_operating_income の
# 年次の逆算〈GP法・pretax法〉をここ1か所にした。四半期の GP 法は上の _backfill_operating_income）。
# 営業利益の行が無い銘柄（LLY は OperatingIncomeLoss がどの年にも無い。SOFI・ETN・COHR は途中から申告をやめた）の
# 年次の営業利益を、損益計算書の行どうしの引き算で作る。標準タグで取れた期末は上書きしない（欠けの穴埋めだけ）。
_OI_PRETAX_TAGS = (
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
)
_OI_NONOP_AGGREGATE_TAGS = ("NonoperatingIncomeExpense",)
# GP法が控除しない別建ての営業費用（全105銘柄・772件のバックテストで誤差の改善に寄与。OI-RECONSTRUCTION-MISSING-OPEX-LINES-1）
_OI_RESTRUCTURING_TAGS = ("RestructuringCharges",)
_OI_NONOP_EXPENSE_TAGS = ("InterestExpense", "InterestExpenseDebt")           # 費用側（正の値＝コスト）
_OI_NONOP_INTEREST_INCOME_TAGS = ("InvestmentIncomeInterest", "InterestIncomeOther")   # 収益側
_OI_NONOP_OTHER_INCOME_TAGS = ("OtherNonoperatingIncomeExpense",)


def _oi_find_fy_value(us_gaap: dict, tags: tuple, end: str) -> float | None:
    """10-K・10-K/A の fp=FY で、その期末（end）の最新申告の値（USD）。無ければ None"""
    for tag in tags:
        entries = ((us_gaap.get(tag) or {}).get("units") or {}).get("USD") or []
        m = [e for e in entries if e.get("fp") == "FY" and e.get("form") in ("10-K", "10-K/A")
             and e.get("end") == end and e.get("val") is not None]
        if m:
            m.sort(key=lambda e: e.get("filed", ""))
            return m[-1]["val"]
    return None


def _oi_pretax_and_nonop(us_gaap: dict, end: str, find=None) -> tuple:
    """(pretax, 営業利益 = pretax − nonop_adjustment の調整額, 見つかった非事業性項目)。pretax が無ければ (None, None, {})。
    find(tags) は値の探し方（既定は年次: その期末の10-K・fp=FY の最新申告。四半期は _oi_find_quarter_value を渡す）。年次と四半期で同じ規則"""
    if find is None:
        def find(tags):
            return _oi_find_fy_value(us_gaap, tags, end)
    pretax = find(_OI_PRETAX_TAGS)
    if pretax is None:
        return None, None, {}
    agg = find(_OI_NONOP_AGGREGATE_TAGS)
    if agg is not None:
        return pretax, agg, {"nonop_net": agg}
    adj, items = 0.0, {}
    ex = find(_OI_NONOP_EXPENSE_TAGS)
    if ex is not None:
        adj -= ex
        items["interest_expense"] = ex
    ii = find(_OI_NONOP_INTEREST_INCOME_TAGS)
    if ii is not None:
        adj += ii
        items["interest_income"] = ii
    oo = find(_OI_NONOP_OTHER_INCOME_TAGS)
    if oo is not None:
        adj += oo
        items["other_nonop_income"] = oo
    return pretax, adj, items


_OI_OPEX_TAGS = ("OperatingExpenses",)
_OI_COST_OF_REVENUE_TAGS = ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold")
OI_OPEX_CONFIRM_TOLERANCE = 0.01


def _oi_opex_confirms(val: float, revenue: float | None, find) -> bool:
    """逆算した営業利益 val が、申告の別の行の引き算（売上 − 売上原価 − OperatingExpenses）と一致するか（誤差1%以内）。
    売上は Layer3 の売上と「売上なし（0）」の両方で比べる（無収益の期に、別の意味の売上タグが残る銘柄のため。ASTS 2023Q1）。
    OperatingExpenses の行が無ければ False（確認できない）。純利益との比べ（営業利益 < 純利益なら採らない）が外れる銘柄
    （ASTS: 純利益が非支配持分の按分後で、営業外の利益〈受取利息・ワラントの評価益〉が大きい年）を、独立の道で確かめて通す"""
    opex = find(_OI_OPEX_TAGS)
    if opex is None or revenue is None:
        return False
    cost = find(_OI_COST_OF_REVENUE_TAGS) or 0.0
    return any(abs(val - (r - cost - opex)) <= OI_OPEX_CONFIRM_TOLERANCE * max(abs(r - cost - opex), 1.0) for r in (revenue, 0.0))


def _oi_days(start: str, end: str) -> int:
    return (date.fromisoformat(end) - date.fromisoformat(start)).days


def _oi_find_quarter_value(us_gaap: dict, tags: tuple, start: str, end: str) -> float | None:
    """四半期（start〜end）の単独の値（USD）。10-Q の3か月の申告があればその最新申告、無ければ同じ会計年度の累計（YTD）の差
    （この期末までの累計 − 前の四半期末までの累計）。どちらも無ければ None。年次の _oi_find_fy_value の四半期版"""
    for tag in tags:
        entries = [e for e in ((us_gaap.get(tag) or {}).get("units") or {}).get("USD") or []
                   if e.get("form") in ("10-Q", "10-Q/A") and e.get("val") is not None and e.get("start") and e.get("end")]
        if not entries:
            continue

        def latest(rows):
            return sorted(rows, key=lambda e: e.get("filed", ""))[-1]["val"] if rows else None
        direct = latest([e for e in entries if e["end"] == end and e["start"] == start])
        if direct is not None:
            return direct
        ytd = [e for e in entries if e["end"] == end and _oi_days(e["start"], e["end"]) > 100]
        if not ytd:
            continue
        s0 = sorted(ytd, key=lambda e: e.get("filed", ""))[-1]["start"]
        cur = latest([e for e in ytd if e["start"] == s0])
        prev_end = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
        prev = latest([e for e in entries if e["start"] == s0 and e["end"] == prev_end])
        if prev is None:
            # 前の四半期末の累計が10-Qに無い（直前が Q1 なら単独の3か月が累計と同じ）
            prev = latest([e for e in entries if e["end"] == prev_end and abs(_oi_days(e["start"], e["end"]) - 91) <= 10 and e["start"] == s0])
        if cur is not None and prev is not None:
            return cur - prev
    return None


def _backfill_operating_income_annual(fields_out: dict, us_gaap: dict) -> None:
    """年次の営業利益が無い期末を、①GP法（売上総利益 − R&D − 販管費〈無ければ販売費〉− RestructuringCharges）、
    ②GP法が作れない期末だけ pretax 法（税引前利益 − 非事業性項目。受取利息が本業の金融では営業利益が純利益を下回るので採らない）で作る。
    GP法が作れる期末は常にGP法（実測でGP法が yfinance と一致、pretax 法は −11〜−82% 外れた。OPERATING-INCOME-EXTRACTION-GAP-1）。
    売上総利益・R&D・販管費・売上・純利益は fields_out の年次のエントリ。_backfill_gross_profit の後に呼ぶ。
    エントリには backfilled・backfill_source（reconstructed_gp / reconstructed_pretax）・backfill_detail を付ける"""
    oi_field = fields_out.get("operating_income")
    rev_field = fields_out.get("revenue")
    if oi_field is None or rev_field is None:
        return

    def annual(name: str) -> dict:
        d = (fields_out.get(name) or {}).get("entries") or []
        return {e["end"]: e for e in d if e.get("is_annual") and e.get("val") is not None}

    oi_ends = {e["end"] for e in oi_field["entries"] if e.get("is_annual")}
    gp_by, rd_by, sga_by = annual("gross_profit"), annual("research_and_development"), annual("selling_general_and_administrative")
    sm_by, rev_by, ni_by = annual("selling_and_marketing"), annual("revenue"), annual("net_income")
    added: list = []
    for end, rev_e in rev_by.items():
        if end in oi_ends:
            continue
        gp_e, rd_e = gp_by.get(end), rd_by.get(end)
        gp_val = gp_e["val"] if gp_e else None
        # GP法の入力の整合性ガード: 売上が 0・無いのに売上総利益が非ゼロ、または |売上総利益| > |売上| は測定値として信頼しない
        rejected = None
        rev_val = rev_e["val"]
        if gp_val is not None:
            if (rev_val is None or rev_val == 0) and gp_val != 0:
                rejected = "revenue=0/未取得なのに gross_profit が非ゼロ"
                gp_val = None
            elif rev_val and abs(gp_val) > abs(rev_val):
                rejected = "|gross_profit| > |revenue|"
                gp_val = None
        parts = None
        if gp_val is not None and rd_e is not None:
            sga_e = sga_by.get(end) or sm_by.get(end)
            if sga_e is not None:
                parts = [(1, gp_e), (-1, rd_e), (-1, sga_e)]
        pretax, adj, items = _oi_pretax_and_nonop(us_gaap, end)
        val = source = None
        detail: dict = {}
        if rejected:
            detail["gp_rejected_reason"] = rejected
        if parts is not None:
            val = gp_val - rd_e["val"] - parts[2][1]["val"]
            restr = _oi_find_fy_value(us_gaap, _OI_RESTRUCTURING_TAGS, end)
            if restr is not None:
                val -= restr
            source = "reconstructed_gp"
            detail.update({"gp_estimate": val, "restructuring_charges_deducted": restr})
            if pretax is not None:
                gap = abs(val - pretax)
                cover = sum(abs(v) for v in items.values())
                detail.update({"pretax_raw": pretax, "nonop_coverage_ratio": round((cover / gap) if gap > 0 else 1.0, 4)})
        elif pretax is not None and adj is not None:
            val = pretax - adj
            source = "reconstructed_pretax"
            detail.update({"pretax_raw": pretax, "cross_check": "rejected_by_integrity_guard" if rejected else "unavailable_no_gp_estimate"})
            ni = ni_by.get(end)
            if ni is not None and val < ni["val"] and not _oi_opex_confirms(
                    val, rev_e.get("val"), lambda tags, e=end: _oi_find_fy_value(us_gaap, tags, e)):
                continue        # 受取利息が本業収益の金融などで、非事業性項目の分類を誤っている印。採らない
                                # （売上 − 売上原価 − OperatingExpenses と一致すれば通す。ASTS 2021〜2023、段7f）
        if val is None:
            continue
        detail["nonop_items"] = items
        # pretax 法は最初の申告の値を持たない（売上の first_val を入れると営業利益の最初の申告の値が売上になる。MTZ・JNJ・HON の年次、段7c）
        first = derive(parts) if parts is not None else {"first_val": val, "first_filed": rev_e.get("first_filed") or rev_e.get("filed")}
        if source == "reconstructed_gp" and detail.get("restructuring_charges_deducted") is not None and first.get("first_val") is not None:
            first["first_val"] -= detail["restructuring_charges_deducted"]    # 控除した別建て費用は最初の申告の値を持たないので今の値で引く
        added.append({
            **{k: rev_e[k] for k in ("end", "start", "fp", "fy", "form", "filed", "period_days", "is_ytd", "is_annual", "accn") if k in rev_e},
            "val": val,
            "backfilled": True,
            "backfill_source": source,
            "backfill_detail": detail,
            **first,
        })
    if added:
        oi_field["entries"] = sorted(oi_field["entries"] + added, key=lambda x: x["end"])


def _backfill_operating_income_quarterly_pretax(fields_out: dict, us_gaap: dict) -> None:
    """四半期の営業利益が、GP法（_backfill_operating_income）でも作れず欠けている期を、年次と同じ pretax 法
    （税引前利益 − 非事業性項目。`_oi_pretax_and_nonop`）で作る（段7f、2026-12-24。ASTS: OperatingIncomeLoss は 2021Q1 で申告をやめ、
    売上総利益の行が無い）。標準タグ・GP法で取れた期末は上書きしない。年次と同じく、営業利益が純利益を下回る期は、売上 − 売上原価 − OperatingExpenses と一致しない限り採らない。
    _backfill_operating_income の後に呼ぶ。エントリには backfilled・backfill_source=reconstructed_pretax・backfill_detail を付ける"""
    oi_field = fields_out.get("operating_income")
    if oi_field is None:
        return
    oi_ends = {e["end"] for e in oi_field["entries"] if not e.get("is_annual")}
    rev_by = _index_quarterly_by_end((fields_out.get("revenue") or {}).get("entries") or [])
    ni_by = _index_quarterly_by_end((fields_out.get("net_income") or {}).get("entries") or [])
    added: list = []
    for end, base in sorted({**ni_by, **rev_by}.items()):
        if end in oi_ends or base.get("fp") == "Q4" or not base.get("start"):
            continue
        if not 60 <= _oi_days(base["start"], end) <= 100:
            continue        # 3か月でない（YTD の未解決・52/53週の年次スケールなど）
        start = base["start"]
        pretax, adj, items = _oi_pretax_and_nonop(
            us_gaap, end, find=lambda tags, s=start, e=end: _oi_find_quarter_value(us_gaap, tags, s, e))
        if pretax is None or adj is None:
            continue
        val = pretax - adj
        ni = ni_by.get(end)
        if ni is not None and ni.get("val") is not None and val < ni["val"] and not _oi_opex_confirms(
                val, (rev_by.get(end) or {}).get("val"),
                lambda tags, s=start, e=end: _oi_find_quarter_value(us_gaap, tags, s, e)):
            continue
        added.append({
            **{k: base[k] for k in ("end", "start", "fp", "fy", "form", "filed", "period_days", "is_ytd", "is_annual", "accn") if k in base},
            "val": val,
            "backfilled": True,
            "backfill_source": "reconstructed_pretax",
            "backfill_detail": {"pretax_raw": pretax, "nonop_items": items, "cross_check": "unavailable_no_gp_estimate"},
            "first_val": val,
            "first_filed": base.get("first_filed") or base.get("filed"),
        })
    # 年単位で採る: 年次の期間の中の Q1〜Q3 に営業利益の無い四半期が残る年は、逆算した四半期も採らない（飛び飛びの値は4四半期のTTMを
    # 作れず、古い期末のTTMだけが残って「最新」に見えるため。年次が出ていない最新の年は対象外）
    have = oi_ends | {a["end"] for a in added}
    spans = {(e["start"], e["end"]) for f in ("revenue", "operating_income", "net_income")
             for e in (fields_out.get(f) or {}).get("entries") or [] if e.get("is_annual") and e.get("start")}
    bad_years = set()
    for a in added:
        span = next(((s, e) for s, e in spans if s <= a["end"] <= e), None)
        if span and any(q_end not in have for q_end, q in {**ni_by, **rev_by}.items()
                        if span[0] <= q_end <= span[1] and q.get("fp") != "Q4" and q.get("start") and 60 <= _oi_days(q["start"], q_end) <= 100):
            bad_years.add(span)
    added = [a for a in added if not any(s <= a["end"] <= e for s, e in bad_years)]
    if added:
        oi_field["entries"] = sorted(oi_field["entries"] + added, key=lambda x: x["end"])


def _backfill_operating_income_fourth_quarter(fields_out: dict) -> None:
    """逆算で作った年次・四半期の営業利益のあと、Q4（年次 − Q1 − Q2 − Q3）が欠けている年の分を作る（段7f）。
    Q4の逆算はフィールドごとのループの中で済んでいて、その後に作った営業利益（_backfill_operating_income*）には当たらないため。
    既に Q4 のある期末日・年次か Q1〜Q3 の欠ける年は作らない（build_q4_implied_entries が判定）"""
    oi_field = fields_out.get("operating_income")
    if oi_field is None:
        return
    entries = oi_field["entries"]
    if not any(e.get("backfilled") for e in entries):
        return
    annual = [e for e in entries if e.get("is_annual")]
    quarterly = [e for e in entries if not e.get("is_annual") and not e.get("is_ytd")]
    have = {e["end"] for e in entries if not e.get("is_annual")}
    added = [e for e in build_q4_implied_entries(annual, quarterly, "operating_income") if e["end"] not in have]
    if added:
        oi_field["entries"] = sorted(entries + added, key=lambda x: x["end"])


@anchored(lambda ticker: load_company_facts(ticker.upper()))   # [[LAYER3-RETENTION-ANCHOR-1]]: 保持期間の起点を銘柄ごとに決める
def build_ticker_store(ticker: str) -> dict | None:
    """
    1銘柄分のLayer3データ（36フィールド。2026-10-10に[[ROTCE-PTBV-1]]のTCE控除項目4つを追加）を構築する。

    戻り値の構造:
    {
      "ticker": "AAPL",
      "generated_at": "...",
      "layer2_schema_version": "1.0",
      "fields": {
        "operating_cash_flow": {
          "source_tag": "NetCashProvidedByUsedInOperatingActivities",
          "entries": [...]
        },
        ...
      }
    }
    """
    ticker = ticker.upper()
    company_facts = load_company_facts(ticker)
    if company_facts is None:
        return None
    company_facts_raw = company_facts
    # [[NET-INCOME-NCI-PARENT-ATTRIBUTION-1]]: net_income用の派生概念を追加
    company_facts = with_derived_net_income(company_facts)
    # [[ROTCE-PTBV-1]]: intangible_assets_excl_goodwill用の派生概念を追加
    company_facts = with_derived_intangibles(company_facts)
    # [[BASIS-GENERATION-TTM-1]]: 営業CFの基準（投資CFに非継続事業の行が別にある期は継続事業の値）をCapExにそろえる派生概念
    company_facts = with_derived_ocf_basis(company_facts)
    # [[LAYER2-SHARES-UNIT-THOUSANDS-1]]: 株式数の千株単位の申告の誤り（同じ期間の1,000倍・100万倍の
    # 2値は大きい方）。parser.pyと同じ前処理（置き換えの記録のファイルは2026-10-20に削除）
    company_facts, _ = with_share_unit_fix(company_facts, ticker)

    concept_defs = load_concept_definitions()
    fields_def = concept_defs.get("fields", {})

    fields_out: dict[str, dict] = {}

    for field_name, field_def in fields_def.items():
        # ticker_overrides（[[SOFI-TICKER-RESTRICTIONS-NOT-MIGRATED-1]]
        # 対応）: 抽出処理そのものに入る前に、この銘柄・フィールドに
        # 単純除外/概念差し替えの設定が無いか判定する。
        override = _get_ticker_field_override(concept_defs, ticker, field_name)
        # 条件付きの候補タグ（[[LAYER3-LATEST-FILING-TAG-DROP-1]]、common/sec_data/conditional_tags.py）:
        # 採用条件を満たす銘柄だけ、候補の最後に加える（期間ごとの優先順位マージのため、
        # 既存の候補に値がある期は上書きしない）。銘柄別の上書き設定がある項目には加えない
        conditional = None if override else conditional_candidate(
            field_name, company_facts, list(field_def.get("candidates", [])), field_def.get("unit", "USD"))
        if conditional:
            field_def = dict(field_def, candidates=list(field_def.get("candidates", [])) + [conditional[0]])
        if override and override.get("action") == "exclude":
            # 抽出処理自体をスキップする（quarterly.py::build_raw_table()の
            # excluded判定と同型）。
            raw_entries, source_tag = [], None
        elif override and override.get("action") == "override_concept":
            # candidatesを銘柄固有タグ1件に完全に置き換えてから、通常の
            # 抽出処理を行う（複数候補タグの混在によりタグ採用が不定に
            # なる問題を避けるため、SOFI等のnoteが要求する「単一タグに
            # 固定」を実現する）。
            override_field_def = dict(field_def)
            override_field_def["candidates"] = [override["override_concept"]] + list(override.get("fallback_concepts") or [])
            raw_entries, source_tag = extract_field_raw_entries(
                company_facts, override_field_def, field_name, ticker,
            )
        elif override and override.get("action") == "append_concept":
            # 既存候補の末尾へ銘柄固有タグを追加する（parser.pyのcogs_conceptと
            # 同じ扱い、[[TICKER-OVERRIDES-SINGLE-SOURCE-1]]）
            override_field_def = dict(field_def)
            override_field_def["candidates"] = (
                list(field_def.get("candidates", [])) + [override["override_concept"]]
            )
            raw_entries, source_tag = extract_field_raw_entries(
                company_facts, override_field_def, field_name, ticker,
            )
        else:
            raw_entries, source_tag = extract_field_raw_entries(
                company_facts, field_def, field_name, ticker,
            )

        if field_name in NO_CANDIDATE_MERGE_FIELDS:
            # NO_CANDIDATE_MERGE_FIELDSはextract_field_raw_entries()が
            # _process_entries()止まりの未正規化エントリを返すため、ここで正規化する。
            normalized_entries = _normalize_field_entries(
                raw_entries, additive=field_name not in NON_ADDITIVE_FIELDS)
        else:
            # 候補マージ対象フィールドはextract_field_raw_entries()内
            # （_merge_candidate_entries）で既に正規化済み。ここで再度
            # _normalize_field_entries()を適用すると、複数タグ由来の
            # エントリが混在した状態で再度FYチェーン判定が走り、
            # クロスタグ混入バグを再発させかねないため適用しない。
            normalized_entries = raw_entries

        # cross_filing_tags（NVDA short_term_investments等、
        # [[SOFI-TICKER-RESTRICTIONS-NOT-MIGRATED-1]]対応）: 期間・フォーム
        # 条件付きで複数タグを合算した値を、既存エントリに無いend_dateに
        # のみ追加する（GrossProfitバックフィルと同様、既存エントリを
        # 上書きしないため_merge_normalized_by_priority()の再実行は不要）。
        cross_filing_entries = _apply_cross_filing_tags(
            company_facts, concept_defs, ticker, field_name, field_def.get("unit", "USD"),
        )
        if cross_filing_entries:
            existing_ends = {e["end"] for e in normalized_entries}
            added = [e for e in cross_filing_entries if e["end"] not in existing_ends]
            if added:
                normalized_entries = sorted(normalized_entries + added, key=lambda x: x["end"])

        # 欠落四半期逆算（[[LAYER3-ANCHOR-MISSING-LOOKBACK-WINDOW-1]]対応）は
        # ここではなく_merge_candidate_entries()内、タグ単位・クロスタグ
        # マージ前に適用済み（マージ後に適用すると、同一end_dateを持つYTD
        # 累計エントリと単独四半期エントリが競合し、YTD側がマージの時点で
        # 破棄されてしまうため。詳細は_merge_candidate_entries()のdocstring
        # 参照）。実行順序: ①タグ正規化 → ②欠落四半期逆算（タグ単位、上記
        # extract_field_raw_entries内） → ③クロスタグマージ（同）→
        # ④Q4逆算（下記、マージ後の統一系列に対して既存通り適用） →
        # ⑤CapEx符号正規化（末尾、既存）。④が③の後段である理由: Q4逆算は
        # 複数タグから拾い集めた四半期を使うことに意味があるため、タグ単位に
        # 分離する必要がない（②とは異なりクロスタグ混入のリスクがない）。

        # field_nameがQ4_IMPLIED_FIELDS（q4_implied.py側、PascalCase/
        # snake_case両対応）に該当しない場合はbuild_q4_implied_entries()
        # 内部のガードにより空リストが返るため、ここでの事前フィルタは不要。
        # is_ytd=Trueの未解決エントリはQ1〜Q3候補から除外する（normalizer.py
        # の対応する呼び出し箇所と同様。未解決YTD累計自体の除外は本ループ
        # 後段で行うが、Q4逆算の入力としては先に除外しておく必要がある）。
        annual_for_q4 = [e for e in normalized_entries if e.get("is_annual")]
        quarterly_for_q4 = [
            e for e in normalized_entries
            if not e.get("is_annual") and not e.get("is_ytd")
        ]
        q4_negative_marks: list = []   # 性質上負にならない項目の負のQ4（作らずに印だけ。q4_implied.py の non_negative の規則）
        q4_list = build_q4_implied_entries(annual_for_q4, quarterly_for_q4, field_name, marks_out=q4_negative_marks)
        if q4_list:
            existing_ends = {e["end"] for e in normalized_entries if not e.get("is_annual")}
            added = [e for e in q4_list if e["end"] not in existing_ends]
            if added:
                normalized_entries = sorted(normalized_entries + added, key=lambda x: x["end"])

        # 未解決YTD累計の除外（is_ytd=Trueの残骸を四半期として誤計上しない）
        normalized_entries = [
            e for e in normalized_entries
            if e.get("is_annual") or not e.get("is_ytd")
        ]

        # 符号の正規化は抽出の中で、差し引きの前の申告の値に済ませた（extract_field_raw_entries、
        # [[FCF-DEFINITION-SINGLE-SOURCE-1]] 段2）。単独の四半期・Q4は符号つき（YTDが減った期は負）

        if conditional:
            for e in normalized_entries:
                if e.get("source_tag") == conditional[0]:
                    e["fallback_reason"] = conditional[1]

        fields_out[field_name] = {
            "source_tag": source_tag,
            "category": field_def.get("category"),
            "entries": normalized_entries,
        }
        if q4_negative_marks:
            # 逆算したQ4が負で欠けにした期の印（q4_implied.Q4_NEGATIVE_MARK、[[HYPECORE-STAGE-TIMESCALE-1]] 段B-3の後）
            have = {e["end"] for e in normalized_entries if not e.get("is_annual")}
            fields_out[field_name]["q4_implied_negative"] = [m for m in q4_negative_marks if m["end"] not in have]

    # GrossProfitバックフィル（[[LAYER3-GROSSPROFIT-BACKFILL-MISSING-1]]対応）。
    # 全フィールドループ完了後の後処理。revenue・cost_of_revenue双方の
    # 最終値を参照する必要があるため、ループ内ではなくここで実行する
    # （理由は_backfill_gross_profit()のdocstring参照）。
    _backfill_gross_profit(fields_out)

    # OperatingIncomeバックフィル（[[LAYER3-OI-RECONSTRUCTION-FALLBACK-
    # GAP-1]]対応）。gross_profitのbackfill結果に依存するため、必ず
    # _backfill_gross_profit()の後に実行する（理由は
    # _backfill_operating_income()のdocstring参照）。
    _backfill_operating_income(fields_out)
    _backfill_operating_income_annual(fields_out, (company_facts.get("facts") or {}).get("us-gaap") or {})
    _backfill_operating_income_quarterly_pretax(fields_out, (company_facts.get("facts") or {}).get("us-gaap") or {})
    _backfill_operating_income_fourth_quarter(fields_out)

    # CapExの欠けの規則（[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段5b、2026-11-04。規則は cf_lines.py の1か所）:
    # 申告のCF計算書にCapExの行が無い期は0（印）、Layer3に無い期は cf_lines の有形固定資産等の行で埋める
    from .cf_lines import fill_layer3_capex
    capex_f = fields_out.setdefault("capital_expenditure", {"source_tag": None, "entries": []})
    capex_f["entries"] = fill_layer3_capex(ticker, capex_f.get("entries") or [])

    # 貸借対照表の行の補い（[[EXTERNAL-SOURCE-CHANGE-WATCH-1]] ②、2026-11-04。規則は bs_lines.py の1か所）: 純資産の値がある期末日で
    # 借入金・短期投資・優先株・のれん・無形資産・非支配持分の値が無い期を、申告の貸借対照表の行（独自タグを含む）で埋める
    from .bs_lines import fill_layer3_bs, prefer_face_debt
    fill_layer3_bs(ticker, fields_out)
    # 借入金は申告の貸借対照表の行（完全に取れた申告だけ）を正にする（段1）。タグが1年内返済を含む合計だったり、流動の行を1つしか採らない期を直す
    prefer_face_debt(ticker, fields_out)
    # 純資産が非支配持分込みのタグなら、minority_interest を引いた親会社の純資産にする（段1）。恒等式（負債合計）より前
    _equity_ex_nci(fields_out)

    # 負債合計（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段0、2026-11-11）: 候補から LiabilitiesAndStockholdersEquity（負債・純資産の合計＝資産合計）を
    # 外した。Liabilities が無い期末日は、貸借対照表の恒等式（資産合計 − 純資産 − 非支配持分）で埋める
    _derive_total_liabilities(fields_out, company_facts)

    # val の守り(iii)（段1）: 隣の期から外れる val は値を変えず印だけ
    mark_suspect(fields_out)
    mark_known_errors(ticker, fields_out)       # (iv) 既知の誤り（台帳）。値は変えず印だけ

    # 営業CFの基準の印（[[BASIS-GENERATION-TTM-1]]）: 継続事業の値を採った期・総額のままで印を付けた期の期末。無ければキーを書かない
    _ocf_marks = ocf_basis_marks(company_facts_raw)
    if _ocf_marks and "operating_cash_flow" in fields_out:
        fields_out["operating_cash_flow"]["basis_marks"] = _ocf_marks

    # 申告の履歴（_asof）はQ4の逆算・補完のためのメモリの中だけのキー。読み手に渡す前に消す（[[LAYER3-FIRST-FILED-DATE-1]]）
    for f in fields_out.values():
        strip_asof(f["entries"])

    store = {
        "ticker": ticker,
        "generated_at": datetime.now().isoformat(),
        "layer2_schema_version": concept_defs.get("_schema_version"),
        "fields": fields_out,
    }
    store["latest_period_end"] = latest_period_end(store)
    store["latest_fiscal_year_end"] = latest_fiscal_year_end(store)
    return store


# [[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]対応（2026-09-11）:
# shares_dilutedフィールドはCommonStockSharesOutstanding（期末発行済
# 株式数、BS概念）をフォールバックタグとして含むため、加重平均
# （WeightedAverageNumberOfDilutedSharesOutstanding、PL概念）と概念が
# 混在する。get_quarterly_series()/get_latest_quarterly()の
# source_tag引数でこの定数を渡すと、加重平均由来のエントリのみに
# 絞り込める（[[LAYER3-SHARESDILUTED-TAG-GAP-1]]でpipeline.py側の
# 分割検知に個別実装されていたフィルタを、共通アクセサへ統合したもの）。
WEIGHTED_AVG_DILUTED_SHARES_TAG = "WeightedAverageNumberOfDilutedSharesOutstanding"


SE_NCI_TAG = "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
EQUITY_EX_NCI_TAG = SE_NCI_TAG + "-MinorityInterest"      # 引いたあとの source_tag（rotce が minority_interest を二重に引かないよう別の名前にする）
EQUITY_INCL_NCI_MARK = "純資産が非支配持分込み（minority_interestの値なし）"


def _equity_ex_nci(fields_out: dict) -> None:
    """stockholders_equity が非支配持分込みのタグ（SE_NCI_TAG）の期末日は、minority_interest を引く（val・first_val とも）。
    minority_interest の値が無い期は値を残して印（mark）だけ付ける（0で埋めない、[[PARSER-LAYER3-SINGLE-SOURCE-1]] 決定(c)）。
    非支配持分の値が無いのは、非支配持分が無い会社が込みのタグで申告している場合もあるため、引かないことが誤りとは限らない"""
    eq = (fields_out.get("stockholders_equity") or {}).get("entries") or []
    mi = {e["end"]: e for e in (fields_out.get("minority_interest") or {}).get("entries") or [] if e.get("val") is not None}
    for e in eq:
        if e.get("source_tag") != SE_NCI_TAG or e.get("val") is None:
            continue
        m = mi.get(e["end"])
        if m is None:
            e["mark"] = EQUITY_INCL_NCI_MARK
            continue
        e["val_incl_nci"] = e["val"]
        e["val"] = e["val"] - m["val"]
        if e.get("first_val") is not None:
            e["first_val"] = e["first_val"] - (m["first_val"] if m.get("first_val") is not None else m["val"])
        e["source_tag"] = EQUITY_EX_NCI_TAG


TEMPORARY_EQUITY_CONCEPTS = (
    "TemporaryEquityCarryingAmountAttributableToParent",
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests",
)


def _derive_total_liabilities(fields_out: dict, company_facts: dict | None = None) -> None:
    """Liabilities の値が無い期末日の total_liabilities を、total_assets − stockholders_equity − minority_interest
    （− 一時的持分〈mezzanine、TEMPORARY_EQUITY_CONCEPTS〉があれば）で埋める（その場で書き換え）。
    純資産か資産合計が無い期・結果が0以下の期は作らない。minority_interest が無い期は0。
    印: source_tag="identity:Assets-StockholdersEquity-MinorityInterest"・derived=True。
    検証: Liabilities のある期末日（約2,100点）では恒等式の値が0.5%以内で一致するのが約90%、残りはほぼ一時的持分のある会社（ASTS等）"""
    ta = (fields_out.get("total_assets") or {}).get("entries") or []
    se = (fields_out.get("stockholders_equity") or {}).get("entries") or []
    if not ta or not se:
        return
    tl_f = fields_out.setdefault("total_liabilities", {"source_tag": None, "category": "stock", "entries": []})
    have = {e["end"] for e in tl_f["entries"] if e.get("val") is not None}
    se_by = {e["end"]: e for e in se if e.get("val") is not None and not e.get("is_ytd")}
    mi_by = {e["end"]: e for e in (fields_out.get("minority_interest") or {}).get("entries") or []
             if e.get("val") is not None and not e.get("is_ytd")}
    temp_by_end: dict = {}
    for c in TEMPORARY_EQUITY_CONCEPTS:
        for e in _get_concept_units(company_facts or {}, c, "USD"):
            if e.get("val") and e.get("end"):
                temp_by_end[e["end"]] = max(temp_by_end.get(e["end"], 0), e["val"])
    added = []
    for a in ta:
        if a.get("is_ytd") or a.get("val") is None or a["end"] in have:
            continue
        s_ = se_by.get(a["end"])
        if s_ is None:
            continue
        m_ = mi_by.get(a["end"])
        temp = temp_by_end.get(a["end"], 0)
        val = a["val"] - s_["val"] - (m_["val"] if m_ else 0) - temp
        if val <= 0:
            continue
        first = None
        if a.get("first_val") is not None and s_.get("first_val") is not None and (m_ is None or m_.get("first_val") is not None):
            first = a["first_val"] - s_["first_val"] - (m_["first_val"] if m_ else 0) - temp
        n = dict(a)
        n["val"] = val
        n["first_val"] = first if first is not None else val
        ff = [x for x in (a.get("first_filed"), s_.get("first_filed"), m_.get("first_filed") if m_ else None) if x]
        if ff:
            n["first_filed"] = max(ff)
        n["source_tag"] = "identity:Assets-StockholdersEquity-MinorityInterest"
        n["derived"] = True
        added.append(n)
    if added:
        tl_f["entries"] = sorted(tl_f["entries"] + added, key=lambda x: (x["end"], bool(x.get("is_annual"))))


def get_field_entries(store: dict, field_name: str) -> list:
    """
    build_ticker_store()の戻り値からフィールド名を指定してentriesを
    取り出す（reader.py::get_quarterly_series()等と同じget_接頭辞の
    既存命名慣習に準拠したLayer3用アクセサ、フェーズC対応）。
    """
    return store.get("fields", {}).get(field_name, {}).get("entries", [])


def get_quarterly_series(store: dict, field_name: str, source_tag: str | None = None) -> list:
    """
    is_annual・is_ytd両方を除外した四半期エントリをend日昇順で返す
    （reader.py::get_quarterly_series(normalized, field_name)のLayer3版、
    移行実装計画フェーズD Step1対応）。

    reader.py側は第一引数にnormalize()の戻り値（PascalCaseキー、
    fields[field_name]がentriesリストそのもの）を取るのに対し、本関数は
    build_ticker_store()の戻り値（snake_caseキー、fields[field_name]が
    {source_tag, category, entries}のdict）を取る。entries自体は
    quarterly.py::_process_entries()を両者が共通で再利用しているため
    同一shape（end/start/val/accn/fp/fy/form/filed/period_days/is_ytd/
    is_annual、Layer3側はsource_tagが追加で付与される）。

    呼び出し元がbuild_ticker_store()を1回呼んでstoreを保持し、同一
    ticker内の複数フィールド参照に使い回す設計を前提とする（第一引数を
    tickerではなくstore dictにしているのはget_field_entries()の既存
    シグネチャに揃えたもの。quarterly_review_generator.py等、1銘柄で
    get_latest_quarterly()を複数フィールド分呼ぶ既存消費者の呼び出し
    パターンに合わせ、build_ticker_store()の重複呼び出しを避ける）。

    この段階では新規追加のみで、既存normalized/経由の呼び出し
    （reader.py::get_quarterly_series()）には一切影響しない。

    source_tag: 指定時はそのタグ由来のエントリのみに絞り込む
    （[[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]対応、既定Noneは従来通り
    絞り込みなし。shares_diluted以外の既存呼び出し元は全て未指定の
    ままのため無影響）。
    """
    entries = get_field_entries(store, field_name)
    quarterly = [
        e for e in entries
        if not e.get("is_annual") and not e.get("is_ytd")
        and (source_tag is None or e.get("source_tag") == source_tag)
    ]
    return sorted(quarterly, key=lambda x: x["end"])


# [[LAYER3-STALE-LATEST-VALUE-1]]（2026-10-14）: 「直近の値」として扱う期末の古さの上限（日）。
# その銘柄の最新の期末（latest_period_end()）からこの日数より前の値は、直近の値として使わない
# （何年も前に申告が止まった項目の古い値が、今の値に見えるのを防ぐ）。
# STONKS SILOの財務の鮮度の判定（src/value/stonks_silo/financial_as_of.py::
# STALE_DAYS_AFTER_QUARTER_END = 135、四半期末＋提出の遅れ）と同じ値に揃える
CURRENT_VALUE_MAX_LAG_DAYS = 135

# 銘柄の最新の期末を決める項目（どれかに値があれば、その期の書類は取り込まれている）
_LATEST_PERIOD_FIELDS = ("revenue", "operating_cash_flow", "net_income", "total_assets", "stockholders_equity")
# 最新の会計年度末（最新の10-Kの期末）を決める項目（年次の値）
_LATEST_FY_FIELDS = ("revenue", "net_income", "operating_cash_flow")
# 会計年度末の一致の許容（52/53週の決算で数日ずれる）
_FY_END_TOLERANCE_DAYS = 7


def latest_period_end(store: dict) -> str | None:
    """銘柄の最新の期末（主要項目のエントリの期末の最大）。build_ticker_store()がstoreに入れる。"""
    if store.get("latest_period_end"):
        return store["latest_period_end"]
    ends = [e["end"] for f in _LATEST_PERIOD_FIELDS for e in get_field_entries(store, f)
            if e.get("end") and e.get("val") is not None]
    return max(ends) if ends else None


def latest_fiscal_year_end(store: dict) -> str | None:
    """銘柄の最新の会計年度末（主要項目の年次の値の期末の最大＝最新の10-Kの期末）。build_ticker_store()がstoreに入れる。"""
    if store.get("latest_fiscal_year_end"):
        return store["latest_fiscal_year_end"]
    ends = [e["end"] for f in _LATEST_FY_FIELDS for e in get_field_entries(store, f)
            if e.get("is_annual") and e.get("end") and e.get("val") is not None]
    return max(ends) if ends else None


def is_current_end(store: dict, end: str | None) -> bool:
    """
    endの値を「直近の値」として扱ってよいか（最新の期末が分からなければTrue）。
    次のどちらかを満たせば直近の値（[[LAYER3-STALE-LATEST-VALUE-1]]、2026-10-14改）:
      - 銘柄の最新の期末からCURRENT_VALUE_MAX_LAG_DAYS（135日）以内
      - 銘柄の最新の会計年度末（最新の10-Kの期末）以降の期末（許容7日）
    2つ目は、10-Kだけで申告される項目（年度末の発行済株式数・のれん・優先株等）の年度末の値を、
    第1〜3四半期の時点でも最新の開示として残すため（135日だけでは第2・第3四半期に外れていた）。
    get_latest_quarterly()・get_long_term_debt_latest()・STONKS SILOのベクトルが共通に使う。
    """
    latest = latest_period_end(store)
    if not end or not latest:
        return bool(end)
    try:
        if (date.fromisoformat(latest) - date.fromisoformat(end)).days <= CURRENT_VALUE_MAX_LAG_DAYS:
            return True
        fy_end = latest_fiscal_year_end(store)
        if fy_end and (date.fromisoformat(fy_end) - date.fromisoformat(end)).days <= _FY_END_TOLERANCE_DAYS:
            return True
        return False
    except ValueError:
        return False


def get_latest_quarterly(store: dict, field_name: str, source_tag: str | None = None) -> dict | None:
    """
    get_quarterly_series()の最新1件（末尾）を返す。空ならNone
    （reader.py::get_latest_quarterly()のLayer3版、フェーズD Step1対応）。

    source_tag: get_quarterly_series()にそのまま伝播する
    （[[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]対応）。

    [[LAYER3-STALE-LATEST-VALUE-1]]（2026-10-14）: 最新の1件が銘柄の最新の期末から
    CURRENT_VALUE_MAX_LAG_DAYSより古い（申告が止まった項目）ならNoneを返す。
    """
    series = get_quarterly_series(store, field_name, source_tag=source_tag)
    if not series or not is_current_end(store, series[-1]["end"]):
        return None
    return series[-1]


def get_long_term_debt_latest(store: dict) -> float:
    """
    long_term_debtの非NULLエントリのうち最新end日の値を返す
    （reader.py::SECReader.get_lt_debt_from_normalized()のLayer3版、
    フェーズD Step2-1対応）。

    normalized/へのフォールバックは行わない。2026-08-06のSEC EDGAR
    直接照合（companyconcept API）で、両者が食い違う3銘柄
    （RCAT/SPIR/CPRT）全てでLayer3側の値がより正確・現行であることを
    確認済み（`[[LAYER3-SHARESDILUTED-TAG-GAP-1]]`調査と同一セッション、
    詳細はチャット記録参照）:
    - RCAT: normalized/は2023-10-31時点の値のまま2年以上停止していた
      （candidates不足）。Layer3は2026-03-31まで正しく追随
    - CPRT: normalized/は2023-04-30時点の値のまま停止。Layer3は
      2024-07-31時点の正しい$0（実際の負債完済）まで追随
    - SPIR: 同一accn・同一end日で、normalized/はLongTermDebt
      （$103.7M、流動/非流動区分を反映しない総額系タグ）を採用する
      一方、Layer3はLongTermDebtNoncurrent（$0、優先）を採用。
      SEC EDGARでLongTermDebtCurrent=$100Mを確認し、当該四半期の
      長期負債がほぼ全額流動負債へ再分類されていたことを検証済み。
      normalized/の値をそのまま使うとshort_term_debtとの二重計上
      リスクがある

    エントリが無い場合は0.0を返す（呼び出し元は`bs.get("long_term_
    debt") or get_long_term_debt_latest(store)`のようなフォールバック
    パターンで使うことを想定）。
    """
    entries = [e for e in get_field_entries(store, "long_term_debt") if e.get("val") is not None]
    if not entries:
        return 0.0
    latest = max(entries, key=lambda e: e["end"])
    # [[LAYER3-STALE-LATEST-VALUE-1]]: 申告が止まった古い値は直近の値として使わない（エントリ無しと同じ0.0）
    if not is_current_end(store, latest["end"]):
        return 0.0
    return float(latest["val"])

