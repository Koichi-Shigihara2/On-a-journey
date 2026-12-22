"""年次・四半期のファイル（annual_{年}.json・quarterly_{年}Q{n}.json）の書き手（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7c、2026-12-20）。

値は Layer3（build_ticker_store）の1か所から作る。parser（SECParser）は書かない。company_facts を直接読むのは Layer3 の側だけ。
読み手が読む形（bs・pl・cf・shares・other・period・form・ticker・{区分}_provenance・data_quality）は変えない。

規則（1つの規則は1か所）:
  - 年次の期: Layer3 の年次の流量エントリ（is_annual）がある期末日。年度ラベル（会計年度のキー）は fiscal_label の1か所
    （FiscalLabels.annual_matches）。同じ年に2つの期末が当たるときは、項目の数が多い方→期末が新しい方。
    Layer3 の年次の保持期間（retention.ANNUAL_YEARS）より古い年は書かない。
  - 四半期の期: fiscal_label.quarterly_period_ends の (fy, fp) → 期末日（10-Q の Q1〜Q3）。
  - 値: 年次は「最新の 10-K の申告（basis_mix.latest_annual_accn）が val を持つ年だけ val、ほかは first_val」（段4の案B。器の会社の年は val）。
    キャペックス・D&A は常に val（cf_lines・DA の規則で済んでいる）。四半期は val（その期を最後に申告した値）。
  - 0: 書くのは「貸借対照表に行なし」と確かめた 0（bs_lines の NO_BS_LINE_MARK）と、原本のタグが 0 を申告した 0 だけ。ほかの 0 は欠け（None）。
  - 非負の項目（売上・費用・R&D・S&M・SG&A・SBC）が負の val なら欠けにして印 nonneg_layer3_negative。EPS・株数の val が 0 でも欠けにして印。
  - 引用つきの事実（fact_overrides.json）は年次のセルに当てる（fill_missing は欠けを埋める）。
  - 売上・売上原価・粗利は同じ申告で整合した組だけ（rcc WARN-46）。整合しないときは粗利を売上−売上原価に直さず、売上原価・粗利を欠けにする。
  - 四半期の capital_expenditure・free_cash_flow は書かない（読み手が TTM 側の定義）。年次の free_cash_flow は fcf.py の式。
作らないもの: restricted_cash・insurance_reserves・bs_tag_sources（読み手 0）、凍結（fixed_registry.json は廃止）。

手元で既存のファイルを作り直す: `python common/sec_data/layer3_files.py [TICKER ...]`（SEC は呼ばない）。
"""
from __future__ import annotations

import collections
import contextlib
import io
import json
import os
import sys
from typing import Any, Dict, List, Optional, Set, Tuple

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from common.sec_data.val_guard import KNOWN_ERROR, annual_known_error, get_suspect  # noqa: E402

DATA_DIR = os.path.join(REPO, "common", "sec_data", "data")
FACT_OVERRIDES_PATH = os.path.join(REPO, "common", "sec_data", "fact_overrides.json")

# parser のフィールド → Layer3 のフィールド（期末日の多数決に使う全項目。置き換えるのは bs だけ）
PARSER_TO_LAYER3: Dict[Tuple[str, str], str] = {
    ("bs", "cash_and_equivalents"): "cash_and_equivalents", ("bs", "current_assets"): "current_assets",
    ("bs", "current_liabilities"): "current_liabilities", ("bs", "goodwill"): "goodwill",
    ("bs", "intangible_assets_excl_goodwill"): "intangible_assets_excl_goodwill", ("bs", "long_term_debt"): "long_term_debt",
    ("bs", "minority_interest"): "minority_interest", ("bs", "preferred_stock"): "preferred_stock",
    ("bs", "short_term_debt"): "short_term_debt", ("bs", "short_term_investments"): "short_term_investments",
    ("bs", "stockholders_equity"): "stockholders_equity", ("bs", "total_assets"): "total_assets",
    ("bs", "total_liabilities"): "total_liabilities",
    ("cf", "buyback"): "buyback", ("cf", "capital_expenditure"): "capital_expenditure",
    ("cf", "depreciation_and_amortization"): "depreciation_and_amortization",
    ("cf", "operating_cash_flow"): "operating_cash_flow", ("cf", "stock_based_compensation"): "stock_based_compensation",
    ("other", "rpo"): "rpo",
    ("pl", "cost_of_revenue"): "cost_of_revenue", ("pl", "eps_basic"): "eps_basic", ("pl", "eps_diluted"): "eps_diluted",
    ("pl", "gross_profit"): "gross_profit", ("pl", "net_income"): "net_income", ("pl", "operating_income"): "operating_income",
    ("pl", "research_and_development"): "research_and_development", ("pl", "revenue"): "revenue",
    ("pl", "selling_and_marketing"): "selling_and_marketing",
    ("pl", "selling_general_and_administrative"): "selling_general_and_administrative",
    ("shares", "shares_basic"): "shares_basic_weighted_avg", ("shares", "shares_diluted"): "shares_diluted",
}
# 分割の調整・組み替えで意味が変わる項目（EPS・株数）。parser と Layer3 の比が SPLIT_LIKE_RATIO 倍超のときだけ印を考える
SPLIT_FIELDS = {("pl", "eps_basic"), ("pl", "eps_diluted"), ("shares", "shares_basic"), ("shares", "shares_diluted")}
SPLIT_LIKE_RATIO = 1.5
# 段2bの印（replace_marks）: 一部の分割だけ調整済み（登録の分割のうち、Layer3 の val が反映したのは一部）／登録の分割が無いのに比が大きい（SPAC の
# 組み替え・再表示・parser の誤り）／Layer3 の val が0で parser が0でない値（ASTS 型。0 で埋めず欠けにする）
MARK_SPLIT_PARTIAL = "split_basis_partial"
MARK_RECAST = "recast_no_registered_split"
MARK_LAYER3_ZERO = "layer3_zero_parser_nonzero"
# 正から負への置き換えをしない項目（負になるのは組み替え・累計の差の誤り）
NONNEG_FIELDS = {("pl", "revenue"), ("pl", "cost_of_revenue"), ("pl", "research_and_development"),
                 ("pl", "selling_and_marketing"), ("pl", "selling_general_and_administrative"),
                 ("cf", "stock_based_compensation")}

SOURCE = "layer3_val"
QUARTERLY_CF_NOT_WRITTEN = {"capital_expenditure", "free_cash_flow"}
# 値の取り方が「常に val」の項目（cf_lines・D&A の規則で済んでいる。段4の REVISION_EXCLUDED）
ALWAYS_VAL: Set[Tuple[str, str]] = set()
# 符号をそろえる項目（Layer3 は申告の符号のまま、読み手は正を期待）
ABS_FIELDS = {("cf", "capital_expenditure"), ("cf", "buyback")}
SECTIONS = ("bs", "pl", "cf", "shares", "other")
GP_TOL = 1e-3
ZERO_BS_FIELDS = {f for (s, f) in PARSER_TO_LAYER3 if s == "bs"}


def _split_mark(sec: str, f: str, before: float, after: float, end: str, splits: Optional[List[Dict[str, Any]]]) -> Optional[str]:
    """EPS・株数の置き換えの印。比が大きい（分割の調整・組み替え）とき: 登録の分割（end より後の分割の積）と比が合えば印なし、
    登録の分割があって合わなければ split_basis_partial、登録の分割が無ければ recast_no_registered_split。比が小さければ印なし"""
    if (sec, f) not in SPLIT_FIELDS or not before or not after:
        return None
    ratio = abs(before / after)
    if ratio <= SPLIT_LIKE_RATIO and ratio >= 1 / SPLIT_LIKE_RATIO:
        return None
    exp = 1.0
    for s in splits or []:
        if str(s.get("date")) > end:
            exp *= float(s["ratio"])
    if exp == 1.0:
        return MARK_RECAST
    signed = (after / before) if sec == "shares" else (before / after)   # 株数は後÷前、EPS は前÷後 が、その期より後の分割の積になる
    return None if abs(signed / exp - 1) < 0.1 else MARK_SPLIT_PARTIAL


def _build_store(ticker: str) -> Optional[Dict[str, Any]]:
    import logging
    from common.sec_data.layer3_builder import build_ticker_store
    from common.sec_data import quarterly
    logging.disable(logging.CRITICAL)
    quarterly.STOCK_ANNUAL_RETENTION = True        # 年次の BS（10-K の決算期末の値）も年次の保持期間まで持つ（段6）
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            return build_ticker_store(ticker)
    except Exception:  # noqa: BLE001  Layer3 が作れない銘柄は置き換えない（parser の値のまま）
        return None
    finally:
        quarterly.STOCK_ANNUAL_RETENTION = False
        logging.disable(logging.NOTSET)


def _splits(ticker: str) -> List[Dict[str, Any]]:
    from common.sec_data.split_adjust import load_split_history
    return load_split_history().get(ticker, [])


# ファイルの中の並び（parser の並びを引き継ぐ。差分が値の違いだけになる）
FIELD_ORDER = {
    "bs": ["total_assets", "stockholders_equity", "total_liabilities", "cash_and_equivalents", "short_term_investments",
           "long_term_debt", "short_term_debt", "current_assets", "current_liabilities"],
    "pl": ["revenue", "gross_profit", "cost_of_revenue", "net_income", "eps_diluted", "eps_basic", "research_and_development",
           "selling_and_marketing", "selling_general_and_administrative", "operating_income"],
    "cf": ["operating_cash_flow", "capital_expenditure", "depreciation_and_amortization", "stock_based_compensation", "buyback",
           "free_cash_flow"],
    "shares": ["shares_diluted", "shares_basic"],
    "other": ["rpo"],
}
TOP_ORDER = ["ticker", "period", "form", "bs", "pl", "cf", "shares", "other", "bs_provenance", "pl_provenance", "cf_provenance",
             "shares_provenance", "other_provenance", "replace_marks", "known_error_marks", "data_quality"]


def ordered(rec: Dict[str, Any]) -> Dict[str, Any]:
    """レコードの項目を決まった順に並べる（値は変えない）"""
    out: Dict[str, Any] = {}
    for k in TOP_ORDER:
        if k not in rec:
            continue
        v = rec[k]
        if k in FIELD_ORDER and isinstance(v, dict):
            v = {f: v[f] for f in FIELD_ORDER[k] if f in v} | {f: x for f, x in v.items() if f not in FIELD_ORDER[k]}
        out[k] = v
    return out | {k: v for k, v in rec.items() if k not in out}


def annual_entries(store: Dict[str, Any], field: str) -> List[Dict[str, Any]]:
    """Layer3 の年次のエントリ（フロー項目は is_annual、ストック項目は累計でないもの）"""
    return _entries(store, field, True)


def load_fact_overrides() -> dict:
    """fact_overrides.json（引用つきの事実の上書き。{ticker: {年: {fields: {項目: {value, source_accn, ...}}}}}）。不在・壊れは空"""
    if os.path.exists(FACT_OVERRIDES_PATH):
        try:
            with open(FACT_OVERRIDES_PATH, encoding="utf-8") as f:
                data = json.load(f)
            return {k: v for k, v in data.items() if not k.startswith("_")}
        except (OSError, ValueError):
            return {}
    return {}


def _entries(store: Dict[str, Any], field: str, annual: bool) -> List[Dict[str, Any]]:
    """annual=True: 年次（フロー項目は is_annual、ストック項目は累計でないもの）。False: 四半期（単独の期。年次のフローを除く）"""
    d = (store.get("fields") or {}).get(field)
    if not d:
        return []
    stock = d.get("category") == "stock"
    out = []
    for e in d.get("entries") or []:
        if e.get("val") is None or e.get("is_ytd"):
            continue
        if annual:
            if not stock and not e.get("is_annual"):
                continue
        elif not stock and e.get("is_annual"):
            continue
        out.append(e)
    return out


def annual_period_ends(store: Dict[str, Any]) -> Set[str]:
    """年次の期末日の候補: 年次の流量エントリ（is_annual）を持つ期末日"""
    ends: Set[str] = set()
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        d = (store.get("fields") or {}).get(lf)
        if not d or d.get("category") == "stock":
            continue
        for e in d.get("entries") or []:
            if e.get("val") is not None and e.get("is_annual"):
                ends.add(e["end"])
    return ends


def _count_fields(store: Dict[str, Any], end: str, annual: bool) -> int:
    n = 0
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        if any(e["end"] == end for e in _entries(store, lf, annual)):
            n += 1
    return n


def annual_years(store: Dict[str, Any], labels: Any) -> Dict[int, str]:
    """年（ファイルの年）→ 期末日。fiscal_label の規則（アンカー日・fy タグ）で年を決める"""
    from common.sec_data.fiscal_label import annual_label
    out: Dict[int, List[str]] = collections.defaultdict(list)
    for end in annual_period_ends(store):
        out[annual_label(labels.ctx, end)].append(end)      # 年度ラベルの規則はこれだけ（fy タグは年の候補に使わない。比較年度の再掲が混じる）
    res: Dict[int, str] = {}
    for y, ends in out.items():
        res[y] = max(ends, key=lambda en: (_count_fields(store, en, True), en))
    return res


def _val_for(e: Dict[str, Any], sec: str, f: str, annual: bool, basis_accn: Optional[str], shell: bool) -> Any:
    if not annual or (sec, f) in ALWAYS_VAL:

        return e["val"]
    fv = e.get("first_val")
    if fv is None or shell or (basis_accn is not None and e.get("accn") == basis_accn):
        return e["val"]
    return fv


def _gp_ok(rev: Any, cogs: Any, gp: Any) -> bool:
    return None in (rev, cogs, gp) or abs(rev - cogs - gp) <= GP_TOL * max(abs(rev), 1.0)


def _confirmed_zero(e: Dict[str, Any]) -> bool:
    """0 を書いてよいか: 貸借対照表に行なしと確かめた 0（NO_BS_LINE_MARK）か、原本のタグが 0 を申告した 0。
    bs_lines の足した 0（行なし以外）・逆算の 0 は書かない。
    Layer3 の優先順位マージは先に当たった候補タグを採る（0 でも）ので、ほかの候補タグが 0 でない値を申告している期でも 0 が残る
    （AAPL 2014 の短期債務・ETN 2012〜2016 の売上ほか 32 セル。parser は別の候補を採っていた）。Layer3 の規則どおり（TTM・normalized と
    同じ値）に書き、直すなら Layer3 の候補の選び方で直す（FINDINGS 2026-12-20）"""
    from common.sec_data.bs_lines import NO_BS_LINE_MARK
    if e.get("mark") == NO_BS_LINE_MARK:
        return True
    return e.get("source_tag") not in (None, "bs_lines") and not e.get("derived")


def build_record(ticker: str, store: Dict[str, Any], end: str, period: Any, annual: bool,
                 basis_accn: Optional[str] = None, shell: bool = False,
                 splits: Optional[List[Dict[str, Any]]] = None, overrides: Optional[dict] = None) -> Optional[Dict[str, Any]]:
    """1期のレコード（annual_*.json・quarterly_*.json の中身）を Layer3 の期末日 end の値から作る。値が1つも無ければ None"""
    rec: Dict[str, Any] = {"ticker": ticker, "period": str(period), "form": "10-K" if annual else "10-Q",
                           **{s: {} for s in SECTIONS}}
    marks: Dict[str, Any] = {}
    picked: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        if not annual and f in QUARTERLY_CF_NOT_WRITTEN:
            continue
        cand = [e for e in _entries(store, lf, annual) if e["end"] == end]
        if not cand:
            continue
        e = cand[-1]
        v = _val_for(e, sec, f, annual, basis_accn, shell)
        if v is None:
            continue
        if v == 0 and not _confirmed_zero(e):
            if (sec, f) in SPLIT_FIELDS:
                marks[f] = MARK_LAYER3_ZERO
            continue
        if (sec, f) in NONNEG_FIELDS and v < 0:
            marks[f] = "nonneg_layer3_negative"
            continue
        if (sec, f) in ABS_FIELDS:
            v = abs(v)
        rec[sec][f] = v
        picked[(sec, f)] = e
        prov = {"accn": e.get("accn"), "filed": e.get("filed"), "is_own_data": True, "source": SOURCE}
        if e.get("derived") or e.get("is_implied"):
            prov["derived"] = True
        if e.get("cross_filing"):
            prov["is_approximated"] = e.get("approx_residual_pct") is not None
            prov["residual_pct"] = e.get("approx_residual_pct")
            if e.get("combined_tags"):
                prov["combined_tags"] = list(e["combined_tags"])
        rec.setdefault(f"{sec}_provenance", {})[f] = prov
        if get_suspect(e):
            marks[f] = f"val_suspect:{get_suspect(e)}"
        elif (sec, f) in SPLIT_FIELDS and splits is not None:
            m = _split_mark(sec, f, v, e["val"], end, splits)
            if m and m != "":
                marks[f] = m
    pl = rec["pl"]
    if not _gp_ok(pl.get("revenue"), pl.get("cost_of_revenue"), pl.get("gross_profit")):
        for f in ("cost_of_revenue", "gross_profit"):
            pl.pop(f, None)
            (rec.get("pl_provenance") or {}).pop(f, None)
            marks[f] = "gp_identity_broken"
    if annual:
        _apply_overrides(rec, ticker, period, overrides if overrides is not None else load_fact_overrides(), marks)
        for (sec, f), lf in PARSER_TO_LAYER3.items():
            sid = annual_known_error(ticker, end, lf)
            if sid and rec[sec].get(f) is not None and f not in marks:
                rec.setdefault("known_error_marks", {})[f] = f"{KNOWN_ERROR}:{sid}"
        _set_fcf(rec)
    if marks:
        rec["replace_marks"] = marks
    if not any(rec[s] for s in ("bs", "pl", "cf")):
        return None
    _data_quality(rec)
    return ordered(rec)


def _apply_overrides(rec: Dict[str, Any], ticker: str, period: Any, overrides: dict, marks: Dict[str, Any]) -> None:
    ov_year = (overrides.get(ticker) or {}).get(str(period)) or {}
    for (sec, f) in PARSER_TO_LAYER3:
        ov = (ov_year.get("fields") or {}).get(f)
        if not ov:
            continue
        cur = rec[sec].get(f)
        if cur is None and not ov.get("fill_missing"):
            continue
        if cur == ov["value"]:
            continue
        rec[sec][f] = ov["value"]
        marks[f] = "fact_override"
        rec.setdefault(f"{sec}_provenance", {})[f] = {"accn": ov.get("source_accn"), "filed": ov.get("source_filed"),
                                                    "is_own_data": False, "override_applied": True}


def _set_fcf(rec: Dict[str, Any]) -> None:
    from common.sec_data.fcf import free_cash_flow
    cf = rec.get("cf") or {}
    ocf = cf.get("operating_cash_flow", 0)
    capex = cf.get("capital_expenditure")
    if ocf != 0 and capex is not None:
        cf["free_cash_flow"] = free_cash_flow(ocf, capex)
    else:
        cf.pop("free_cash_flow", None)


def _data_quality(rec: Dict[str, Any]) -> None:
    """S&M が無く SGA が売上の 5% 超のとき警告（rice.py が読む。投資強度が過小になりうる）"""
    pl = rec["pl"]
    sga, rev = pl.get("selling_general_and_administrative"), pl.get("revenue") or 0
    if pl.get("selling_and_marketing") is None and sga and sga > 0 and rev > 0 and sga / rev > 0.05:
        rec["data_quality"] = {
            "sga_gap_warning": True, "sga_total": sga, "sga_captured": 0, "gap_amount": sga, "gap_ratio": 1.0,
            "note": f"S&M未取得かつSGA総額${sga/1e6:.0f}M（売上比{sga/rev*100:.0f}%）。"
                    "企業がSGA内訳を非開示の可能性。投資強度が過小になる場合があります",
        }


def build_ticker(ticker: str, store: Optional[Dict[str, Any]] = None, labels: Any = None,
                 data_dir: str = DATA_DIR) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """{'annual': {年: レコード}, 'quarterly': {キー: レコード}}。labels は FiscalLabels（無ければ company_facts から作る）"""
    from common.sec_data.basis_mix import latest_annual_accn, shell_year_ends
    from common.sec_data.fiscal_label import labels_from_company_facts
    from common.sec_data.retention import ANNUAL_YEARS
    ticker = ticker.upper()
    store = store if store is not None else _build_store(ticker)
    if not store:
        return {"annual": {}, "quarterly": {}}
    if labels is None:
        with open(os.path.join(data_dir, ticker, "company_facts.json"), encoding="utf-8") as f:
            labels = labels_from_company_facts(json.load(f))
    out: Dict[str, Dict[str, Dict[str, Any]]] = {"annual": {}, "quarterly": {}}
    if labels is None:
        return out
    basis = latest_annual_accn(store)
    shells = shell_year_ends(store)
    splits = _splits(ticker)
    overrides = load_fact_overrides()
    years = annual_years(store, labels)
    oldest = (max(years) - ANNUAL_YEARS + 1) if years else None
    for y, end in sorted(years.items()):
        if oldest is not None and y < oldest:
            continue
        rec = build_record(ticker, store, end, y, True, basis, end in shells, splits, overrides)
        if rec:
            out["annual"][str(y)] = rec
    for key, end in sorted(labels.quarter_ends.items()):
        rec = build_record(ticker, store, end, key, False, None, False, splits, overrides)
        if rec:
            out["quarterly"][key] = rec
    return out


def write_ticker(ticker: str, data_dir: str = DATA_DIR, store: Optional[Dict[str, Any]] = None, labels: Any = None) -> Dict[str, int]:
    """作ったレコードを annual_*.json・quarterly_*.json に書く（書き手はここだけ）。戻り値: 書いた数"""
    ticker = ticker.upper()
    built = build_ticker(ticker, store, labels, data_dir)
    tdir = os.path.join(data_dir, ticker)
    os.makedirs(tdir, exist_ok=True)
    for kind, recs in (("annual", built["annual"]), ("quarterly", built["quarterly"])):
        for key, rec in recs.items():
            with open(os.path.join(tdir, f"{kind}_{key}.json"), "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False, indent=2)
    return {k: len(v) for k, v in built.items()}


if __name__ == "__main__":
    import glob
    only = [a.upper() for a in sys.argv[1:]]
    tickers = only or sorted(os.path.basename(d) for d in glob.glob(os.path.join(DATA_DIR, "*")) if glob.glob(os.path.join(d, "company_facts.json")))
    total = {"annual": 0, "quarterly": 0}
    for tk in tickers:
        n = write_ticker(tk)
        for k in total:
            total[k] += n[k]
    print(f"書いたファイル 年次 {total['annual']}・四半期 {total['quarterly']}（{len(tickers)}銘柄）")
