"""会計恒等式（CHECK-29）の検査: 資産 ＝ 負債 ＋ 純資産（＋非支配持分・一時的持分）（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7c、2026-12-20）。

parser.py の `_check_bs_identity_violations` と許可リスト（NCI・一時的持分の簿価タグ）・解消の規則（拡張形・HEI 型フォールバック・
dimension_aggregate_registry.json の次元合算）を、そのまま Layer3 の側（年次ファイルの値＋company_facts）に移した。parser はもう書かない。
rcc の CHECK-29 は、この関数の結果の「解消していないもの」だけを WARN にする（ログファイルは作らない）。

検査の対象は年次ファイル（annual_*.json）の total_assets・total_liabilities・stockholders_equity と、total_assets の bs_provenance.accn。
本体一致（許容 2% または $2M）で解消したものは出さない。NCI・一時的持分を加算した拡張形で解消したものは resolved_by_extension=True、
どちらでも解消しないものは False（rcc が数える）。自動修正はしない。
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

from .dimension_aggregate_fetcher import load_dimension_aggregate_registry as _load_dimension_aggregate_registry

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")

# [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]: 会計恒等式
# Total_Assets = Total_Liabilities + Stockholders_Equity（+NCI+一時的
# 持分）の検証。実装前シミュレーション（チャット記録）で、無条件に
# NCI・一時的持分を加算する設計は既存の正しいケース（KO/WMT/VZ等、
# stockholders_equityが候補タグ選定の結果次第でNCI込みの場合がある）で
# 二重計上による新規誤検知を引き起こすと判明したため、①まず
# TA==TL+SE（本体のみ）を試し、②不一致の場合のみ許可リストの
# NCI・一時的持分タグを加算した拡張形を試す、というOR条件の
# フォールバック方式を採用する。

# 許可リスト: 簿価（carrying amount）を表すタグのみに限定する。
# 実装前シミュレーションで、単純な部分一致（タグ名に"Noncontrolling"・
# "TemporaryEquity"を含むか）は、TemporaryEquityLiquidationPreference
# （清算優先分配額）・RedeemableNoncontrollingInterestEquityCommon
# FairValue（公正価値）等、簿価とは異なる測定基準の開示専用タグまで
# 合算してしまい、LYFT(2018)で$10.3Bの過大計上を引き起こす等、重大な
# 誤りがあることが判明したため、簿価タグのみへ限定する。
# [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]ASTS(2020)個別調査（Stage 3
# 実装、チャット記録）: `TemporaryEquityValueExcludingAdditionalPaid
# InCapital`を追加。RDW型（RedemptionValue、フォールバック機構へ追加）
# とは異なり、本タグは無条件でこの主許可リストへ追加した。理由:
# ①本タグはASTS own accnの一次パス（own-accn限定）だけで残差
# $150,596,928と完全一致（diff=$0）し、二次パス（cross-accn探索）を
# 経由する`MinorityInterest`のcross-accn一致（$2,490,000、後年
# filingの比較列由来）は一次パスで既に恒等式が解決するため参照され
# ない（本タグをフォールバック機構側へ追加した場合、既にcross-accnで
# matched済みのMinorityInterestの上に本タグが後乗せされ、
# diff=-$2,490,000という不正確な〈許容誤差内のため見かけ上resolved
# になるだけの〉合算になってしまうことをシミュレーションで確認済み）。
# ②「Value Excluding APIC」という名称自体が貸借対照表上の簿価
# （CarryingAmount系と同種の測定基準）を表しており、RedemptionValue
# のような測定基準の異なる開示専用タグではない。
# 全105銘柄・全既知違反年度の机上シミュレーションで、本タグの追加は
# ASTS(2020)を解消する以外に、FRSH(2020)（既に解消済み・
# `TemporaryEquityCarryingAmountAttributableToParent`使用）で
# 同タグの$0.0001（XBRL上の名目値、複数期間で同一の定型値と確認済み）
# が追加で一致するのみで、金額・解決判定とも実質的な影響なしと確認
# 済み。ASTS(2019)（別問題、[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]
# ③要さらなる確認）は本タグ追加後も未解消のまま（cross-accn値が
# 必要額と一致しないため）で、想定通り無関係。
# [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]: frozensetは
# ハッシュランダム化でイテレーション順序が実行のたびに変わり、下記
# `for tag in _BS_IDENTITY_ALLOWLIST:`（3010・3026行目）で構築する
# `matched`/`extra_components`辞書のキー順序がbs_identity_violations_
# log.json上で無関係なdiffを発生させていたため、順序が決定的なtupleに
# 変更した（メンバーシップ判定以外の集合演算では使われていないため
# 型変更の副作用なし。値・ロジックは変更しない純粋な型変更）。
_BS_IDENTITY_ALLOWLIST = (
    "MinorityInterest",
    "TemporaryEquityCarryingAmount",
    "TemporaryEquityCarryingAmountAttributableToParent",
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests",
    "RedeemableNoncontrollingInterestEquityCarryingAmount",
    "RedeemableNoncontrollingInterestEquityCommonCarryingAmount",
    "RedeemableNoncontrollingInterestEquityPreferredCarryingAmount",
    "TemporaryEquityValueExcludingAdditionalPaidInCapital",
)

# "Including...NoncontrollingInterests"系タグ（一時的持分のうちNCI分も
# 含む合算値）が存在する場合、"AttributableToParent"系・無印の
# "TemporaryEquityCarryingAmount"はその内訳の一部を指すため、両方を
# 合算すると二重計上になる。前者が存在する場合は後者を除外する。
#
# [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]ONDS(2023)個別調査（実装前
# チャット記録）: RedeemableNoncontrollingInterestEquityCarrying
# Amount（優先株式・普通株式を合算した総額）が存在するのに、内訳の
# 一部である...PreferredCarryingAmount/...CommonCarryingAmountを
# 別途加算すると、優先株式分が二重計上される（ONDS(2023)で実測:
# base_diff($11,920,694)がCarryingAmount単体と完全一致するのに対し、
# ...PreferredCarryingAmount($14,692,000)まで加算すると
# 過大計上〈-13.7%〉に転じることを確認済み）。同型のルールを追加する。
_BS_IDENTITY_SUPERSEDES = {
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests": frozenset([
        "TemporaryEquityCarryingAmountAttributableToParent",
        "TemporaryEquityCarryingAmount",
    ]),
    "RedeemableNoncontrollingInterestEquityCarryingAmount": frozenset([
        "RedeemableNoncontrollingInterestEquityCommonCarryingAmount",
        "RedeemableNoncontrollingInterestEquityPreferredCarryingAmount",
    ]),
}

# [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]HEI(2009-2013)個別調査
# （実装前チャット記録）: 2009-2013年当時のHEIは一時的持分の簿価を
# 表す"CarryingAmount"系タグを一切報告しておらず、
# `TemporaryEquityRedemptionValue`（償還価額）がその代わりに貸借
# 対照表上の簿価として機能していたことを実測で確認済み（例: 2013年度
# TL+SE+MinorityInterest+RedemptionValueがTAと完全一致）。ただし
# RedemptionValueは通常、簿価とは異なる測定基準の開示専用タグである
# ため（LYFT(2018)等での過大計上の教訓）、無条件加算は行わず、同一
# accn・同一end_dateに簿価系タグ（下記_BS_IDENTITY_CARRYING_AMOUNT_
# TEMP_EQUITY_TAGS）が1つも存在しない場合のみのフォールバックとして
# 限定する。
#
# [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]RDW(2020)個別調査（Stage 3
# 実装、チャット記録）: `RedeemableNoncontrollingInterestEquityCommon
# RedemptionValue`もHEI型と同型の別タグ名パターンと確認（RDW own accn
# ・own end_dateに簿価系タグが1つも存在せず、このRedemptionValueタグ
# （$120,314,578）を加算するとTA=TL+SE+RedemptionValueが完全一致）。
# 全105銘柄・全既知違反年度での机上シミュレーションで、このタグを
# `_BS_IDENTITY_ALLOWLIST`へ無条件追加する案・本フォールバック機構へ
# 追加する案のいずれも結果は同一（RDW(2020)のみ解消、他104銘柄・
# RDW自身の他年度に影響なし）と確認したが、RedemptionValueは簿価とは
# 異なる測定基準であるという上記TemporaryEquityRedemptionValueと同じ
# 設計上の懸念が当てはまるため、安全側であるフォールバック機構への
# 追加を採用した（無条件許可リストへの追加は、将来别銘柄で簿価系タグと
# このRedemptionValueタグが同一accn・同一end_dateに共存した場合の
# 二重計上リスクを理論上残すため）。
_BS_IDENTITY_CARRYING_AMOUNT_TEMP_EQUITY_TAGS = frozenset([
    "TemporaryEquityCarryingAmount",
    "TemporaryEquityCarryingAmountAttributableToParent",
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests",
])
_BS_IDENTITY_FALLBACK_ONLY_TAGS = (
    "TemporaryEquityRedemptionValue",
    "RedeemableNoncontrollingInterestEquityCommonRedemptionValue",
)

_BS_IDENTITY_TOL_REL = 0.02
_BS_IDENTITY_TOL_ABS = 2_000_000

# [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]: 重複値ガード用の
# 許容誤差（本体の恒等式許容誤差とは別の、より厳格な基準）。
_BS_IDENTITY_DUP_TOL_REL = 0.001
_BS_IDENTITY_DUP_TOL_ABS = 1_000

def _bs_identity_values_equal(a: float, b: float) -> bool:
    if a is None or b is None:
        return False
    if abs(a - b) <= _BS_IDENTITY_DUP_TOL_ABS:
        return True
    denom = max(abs(a), abs(b), 1)
    return abs(a - b) / denom <= _BS_IDENTITY_DUP_TOL_REL

def _find_assets_end_date(us_gaap: dict, accn: Optional[str], target_val: Any) -> Optional[str]:
    """total_assetsの採用accn・値から対応するend_dateを逆引きする
    （total_assetsの候補タグはXBRL_MAPPINGで"Assets"単独のため、
    このタグのみを見れば良い）。"""
    if not accn:
        return None
    entries = us_gaap.get("Assets", {}).get("units", {}).get("USD", [])
    for e in entries:
        if e.get("accn") == accn and e.get("val") == target_val and e.get("form") in ("10-K", "10-K/A"):
            return e.get("end")
    for e in entries:
        if e.get("accn") == accn and e.get("val") == target_val:
            return e.get("end")
    return None

def _bs_identity_extra_components(us_gaap: dict, accn: str, end_date: str,
                                   ta: float, tl: float, se: float) -> Dict[str, float]:
    """同一accn・同一end_dateに紐づくNCI・一時的持分の簿価タグ（許可
    リストのみ）を収集する。instant fact（start_date不要）のみ対象。

    [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]: own-accnに該当
    タグが1件も見つからない場合、同一end_dateの他filing（後続四半期の
    比較列等）へ探索範囲を広げるフォールバックを行う。M&A・組織再編
    直後、一時的持分が当該年度自身の10-Kには一切開示されず後続filing
    の比較列としてのみ開示されるケース（COHR/CRWV/VRT）に対応。

    フォールバックには2段階のガードを設ける（実データ検証で判明した
    回帰〈SOUN2021・PM2010/2011・TSLA2020/2021・HEI2014・FCX2015〉の
    再発防止）:
    ① ベースゲート: own-accnのみの値で恒等式が厳密に一致（diff=0）
       する場合、そのentity（年度）に対してはcross-accnフォール
       バック自体を一切実行しない。own-accnのみで既に完成している
       解を、無関係な後続filingの値で上書きしないため。
    ② 重複値ガード: ①を通過した場合でも、フォールバックで見つかった
       候補値が既にmatched済みの他タグの値と一致（許容誤差0.1%または
       $1,000以内）する場合は採用しない（別タグ族での同額の二重計上
       を防ぐ。実例: FCX(2015)の`RedeemableNoncontrollingInterest
       EquityCarryingAmount`が、既にmatched済みの`TemporaryEquity
       CarryingAmountIncludingPortion...`と同額$764,000,000で重複
       していた）。

    [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]型D対応（2026-09-10）:
    `dimension_aggregate_registry.json`に当該accn・end_dateの登録
    エントリがある場合は、以下の全フォールバック（cross-accn探索・
    HEI/RDW型フォールバック含む）より優先し、そのエントリの値のみを
    単独で返す（早期return）。理由: レジストリの値は個別filingの
    生XBRLを直接パースして当該accn・end_date自身から機械的に抽出・
    `--expect`で既知の正解と突合検証済みの確定値であり、他の
    フォールバック（他filingの近似値探索等）より正確性の確実性が
    高い。ASTS(2019)で、cross-accnフォールバックが見つける近似値
    （後年10-K/Aの$202,557,751、本人年度とは厳密には不一致）と
    本レジストリの値（本人年度own-accnの$218,519,748、diff_baseと
    完全一致）を両方加算すると二重計上になることを実データで確認
    したため、早期returnで排他的にした。
    """
    dim_entry = _load_dimension_aggregate_registry().get(f"{accn}|{end_date}")
    if dim_entry is not None:
        return {f"DimensionAggregate:{dim_entry['concept']}": dim_entry["computed_value"]}

    matched: Dict[str, float] = {}
    for tag in _BS_IDENTITY_ALLOWLIST:
        tagdata = us_gaap.get(tag)
        if not tagdata:
            continue
        entries = tagdata.get("units", {}).get("USD", [])
        for e in entries:
            if (e.get("accn") == accn and e.get("end") == end_date
                    and not e.get("start")):
                matched[tag] = e.get("val")
                break
    for winner, losers in _BS_IDENTITY_SUPERSEDES.items():
        if winner in matched:
            for loser in losers:
                matched.pop(loser, None)

    if ta - (tl + se + sum(matched.values())) != 0:
        for tag in _BS_IDENTITY_ALLOWLIST:
            if tag in matched:
                continue
            tagdata = us_gaap.get(tag)
            if not tagdata:
                continue
            entries = tagdata.get("units", {}).get("USD", [])
            candidate = None
            for e in entries:
                if e.get("end") == end_date and not e.get("start"):
                    candidate = e.get("val")
                    break
            if candidate is None:
                continue
            if any(_bs_identity_values_equal(candidate, v) for v in matched.values()):
                continue
            matched[tag] = candidate
        for winner, losers in _BS_IDENTITY_SUPERSEDES.items():
            if winner in matched:
                for loser in losers:
                    matched.pop(loser, None)

    # [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]HEI型フォールバック
    # （RDW(2020)対応でRedeemableNoncontrollingInterestEquityCommon
    # RedemptionValueを追加、複数タグ対応化）:
    # 簿価系タグ（_BS_IDENTITY_CARRYING_AMOUNT_TEMP_EQUITY_TAGS）が
    # 1つも見つからなかった場合のみ、測定基準の異なるRedemptionValue系
    # タグ（_BS_IDENTITY_FALLBACK_ONLY_TAGS）を先頭から順に探索し、
    # 最初に見つかったものを最終手段として採用する。
    if not (_BS_IDENTITY_CARRYING_AMOUNT_TEMP_EQUITY_TAGS & matched.keys()):
        for tag in _BS_IDENTITY_FALLBACK_ONLY_TAGS:
            tagdata = us_gaap.get(tag)
            if not tagdata:
                continue
            entries = tagdata.get("units", {}).get("USD", [])
            found = False
            for e in entries:
                if (e.get("accn") == accn and e.get("end") == end_date
                        and not e.get("start")):
                    matched[tag] = e.get("val")
                    found = True
                    break
            if found:
                break

    return matched

def _check_bs_identity_violations(ticker: str, result: Dict[str, Any],
                                   us_gaap: dict) -> List[Dict[str, Any]]:
    """年次データのTotal_Assets = Total_Liabilities + Stockholders_
    Equity（+NCI+一時的持分）を検証する。検知専用（自動修正なし）。
    ①本体一致で解消したケースはログに含めない（ノイズ削減、既存の
    fy_collision_log等と同じ「異常のみ記録」方針）。②拡張形で解消した
    ケース・③いずれでも解消しないケースのみ記録する。
    """
    violations: List[Dict[str, Any]] = []
    for year, data in result.get("annual", {}).items():
        bs = data.get("bs", {})
        ta = bs.get("total_assets")
        tl = bs.get("total_liabilities")
        se = bs.get("stockholders_equity")
        if ta is None or tl is None or se is None:
            continue

        base_diff = ta - (tl + se)
        base_denom = max(abs(ta), abs(tl + se), 1)
        base_pct = base_diff / base_denom
        if abs(base_diff) <= _BS_IDENTITY_TOL_ABS or abs(base_pct) <= _BS_IDENTITY_TOL_REL:
            continue  # ①本体一致で解消。ログ対象外。

        prov = data.get("bs_provenance", {}).get("total_assets", {})
        accn = prov.get("accn")
        end_date = _find_assets_end_date(us_gaap, accn, ta)

        entry: Dict[str, Any] = {
            "period": year,
            "accn": accn,
            "end_date": end_date,
            "total_assets": ta,
            "total_liabilities": tl,
            "stockholders_equity": se,
            "diff_base": base_diff,
            "diff_base_pct": round(base_pct, 4),
        }

        if not accn or not end_date:
            entry["extra_components"] = {}
            entry["diff_extended"] = base_diff
            entry["resolved_by_extension"] = False
            entry["method"] = None
            violations.append(entry)
            continue

        extra = _bs_identity_extra_components(us_gaap, accn, end_date, ta, tl, se)
        extra_sum = sum(extra.values())
        ext_diff = ta - (tl + se + extra_sum)
        ext_denom = max(abs(ta), abs(tl + se + extra_sum), 1)
        ext_pct = ext_diff / ext_denom
        resolved = abs(ext_diff) <= _BS_IDENTITY_TOL_ABS or abs(ext_pct) <= _BS_IDENTITY_TOL_REL

        entry["extra_components"] = extra
        entry["diff_extended"] = ext_diff
        entry["resolved_by_extension"] = resolved
        entry["method"] = "extended" if resolved else None
        violations.append(entry)

    return violations


def annual_bs_from_facts(us_gaap: dict, labels: Any, latest: bool = False) -> Dict[str, Dict[str, Any]]:
    """company_facts から、年度ごとの本人の 10-K（latest=False: その期末を最初に申告した書類、True: 最後に申告した 10-K・10-K/A）の資産・負債・純資産を作る。
    {年: {"bs": {total_assets, total_liabilities, stockholders_equity}, "bs_provenance": {"total_assets": {"accn"}}}}。
    年次ファイルの値ではなく原本の申告そのもので検査する（Layer3 の値の申告番号は「その期末を最後に申告した書類」で、後の 10-Q・10-K/A の
    比較列になることがあり、拡張形の簿価タグ・次元合算の台帳〈申告番号｜期末日〉が本人の 10-K の番号でないと引けないため）。
    負債合計の無い年（parser・Layer3 は純資産から逆算する＝恒等式が自明）は対象外。年度ラベルは fiscal_label の1か所"""
    from .fiscal_label import annual_label
    from .retention import ANNUAL_YEARS

    def facts(tag: str) -> list:
        return [e for e in (us_gaap.get(tag) or {}).get("units", {}).get("USD", [])
                if e.get("form") in ("10-K", "10-K/A") and e.get("accn") and not e.get("start") and e.get("val") is not None]

    assets = facts("Assets")
    by_end: Dict[str, Dict[str, Any]] = {}
    for e in sorted(assets, key=lambda x: (x.get("filed") or "", x["accn"])):
        if latest:
            by_end[e["end"]] = e                                       # その期末を最後に申告した 10-K・10-K/A（訂正申告）
        else:
            by_end.setdefault(e["end"], e)                             # その期末を最初に申告した 10-K
    liab = {(e["accn"], e["end"]): e["val"] for e in facts("Liabilities")}
    equity: Dict[Any, Any] = {}
    for tag in ("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "StockholdersEquity"):
        for e in facts(tag):
            equity[(e["accn"], e["end"])] = e["val"]                      # 後ろの StockholdersEquity が優先（parser の候補順と同じ）
    out: Dict[str, Dict[str, Any]] = {}
    chosen: Dict[int, str] = {}
    for end, e in by_end.items():
        key = (e["accn"], end)
        if key not in liab or key not in equity:
            continue
        try:
            y = annual_label(labels.ctx, end)
        except Exception:  # noqa: BLE001
            continue
        if y in chosen and chosen[y] > end:
            continue
        chosen[y] = end
        out[str(y)] = {"bs": {"total_assets": e["val"], "total_liabilities": liab[key], "stockholders_equity": equity[key]},
                       "bs_provenance": {"total_assets": {"accn": e["accn"]}}}
    if out:
        newest = max(int(y) for y in out)
        out = {y: r for y, r in out.items() if int(y) > newest - ANNUAL_YEARS}
    return out


def violations_for_ticker(ticker: str, data_dir: str = DATA_DIR) -> List[Dict[str, Any]]:
    """銘柄の恒等式の検査結果（拡張形で解消したものと、解消しないもの）。company_facts.json だけを読む（SEC は呼ばない）"""
    from .fiscal_label import labels_from_company_facts
    try:
        with open(os.path.join(data_dir, ticker, "company_facts.json"), encoding="utf-8") as f:
            cf = json.load(f)
    except (OSError, ValueError):
        return []
    labels = labels_from_company_facts(cf)
    us_gaap = (cf.get("facts") or {}).get("us-gaap") or {}
    if labels is None or not us_gaap:
        return []
    # 最初の 10-K と、訂正申告（10-K/A）を含む最後の 10-K の両方で見て、どちらかで成り立てば解消とする
    # （ASTS 2020 は訂正申告で負債・一時的持分の分類が変わった。他は最初の 10-K の番号でないと拡張形の台帳〈申告番号｜期末日〉を引けない）
    first = {str(v["period"]): v for v in _check_bs_identity_violations(ticker, {"annual": annual_bs_from_facts(us_gaap, labels)}, us_gaap)}
    last = {str(v["period"]): v for v in _check_bs_identity_violations(ticker, {"annual": annual_bs_from_facts(us_gaap, labels, True)}, us_gaap)}
    out: List[Dict[str, Any]] = []
    for y in sorted(set(first) | set(last)):
        if y not in first or y not in last:
            continue                                                   # どちらかで本体一致（違反なし）
        out.append(last[y] if (last[y].get("resolved_by_extension") and not first[y].get("resolved_by_extension")) else first[y])
    return out


def unresolved(ticker: str, data_dir: str = DATA_DIR) -> List[Dict[str, Any]]:
    """解消していないもの（rcc の CHECK-29 が WARN にする）"""
    return [v for v in violations_for_ticker(ticker, data_dir) if not v.get("resolved_by_extension")]
