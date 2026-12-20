"""parser の年次（annual_{YYYY}.json）の「定義の違い」のセルを Layer3 の val で置き換える1か所（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段3、2026-12-18）。

対象は、parser の値が Layer3 の `val`（最新の申告）とも `first_val`（その期を最初に申告した値）とも違うセルだけ
（タグの選び方・合算の規則が違う。例: ZS・GEV・MSCI・MRVL の D&A〈parser は減価償却だけ、Layer3 は無形資産の償却も足す〉、
MSCI の2018・2019年のキャペックス〈parser は有形固定資産だけ、Layer3 は cf_lines の規則でソフトウェアの資産計上も足す〉、
SOFI・RKLB の2020年の純資産〈合併前の SPAC の値〉）。
改訂（parser が first_val と同じ。段4、2026-12-19、案B）は、**最新の 10-K の申告（basis_mix.latest_annual_accn）が val を持つ年だけ**置き換える
（PL・EPS・株数〈段4〉・営業CF・SBC・買戻し〈段5〉。引数 basis_accn。それより古い申告から来る年は原本のまま。系列を1つの申告にそろえて、基準の混在を広げない）。印は annual_layer3_revision。
丸め（相対差 0.1% 未満）・符号だけの違いも置き換えない。

置き換えない（parser のまま）もの:
  - 凍結した年・項目（fixed_registry.json の fields_snapshot。確認済みの入力）
  - Layer3 の val が 0 で parser が 0 でないセル（0 で埋めない。bs_lines の「行なし」の0）
  - 非負の項目が正→負になる置き換え
  - 定義の違いの置き換えでの EPS・株数（改訂のセルだけ置き換え、quarterly_bs._split_mark の印を付ける。段2b と同じ規則）・RPO（Layer3 は四半期だけ）
  - 改訂の置き換えは PL・株数（段4）・CF（段5。営業CF・SBC・買戻し）だけ（REVISION_SECTIONS）。キャペックス・D&A は触らない（REVISION_EXCLUDED）。BS は段6（SPAC の年は最新の 10-K でなく合併後の申告の値）
置き換えたセルは record["replace_marks"][項目] = ANNUAL_MARK と {区分}_provenance[項目] の source に残す。
キャペックス・営業CFを置き換えたら FCF は fcf.py の式で作り直す。

期末日は、parser の年次のファイルには無いので、その年の各項目の値と一致する Layer3 の年次エントリの期末日の多数決で決める
（quarterly_bs.resolve_period_end と同じ規則、年次のエントリを使う）。決まらない年（Layer3 が持たない古い年）は置き換えない。

書き手はここだけ: SECParser.parse_and_save が保存の前に呼ぶ（このファイルは値を作るだけでファイルを書かない）。手元で既存のファイルに当てるときは
`python tools/sim/annual_layer3_apply.py [TICKER ...]`（SECは呼ばない）。
"""
from __future__ import annotations

import collections
import copy
import os
import sys
from typing import Any, Dict, List, Optional, Set, Tuple

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from common.sec_data.quarterly_bs import (  # noqa: E402  段1・段2の規則と同じ部品を使う（新しい規則は作らない）
    MIN_VOTE_SHARE, MIN_VOTES, NONNEG_FIELDS, PARSER_TO_LAYER3, SPLIT_FIELDS, _build_store, _near, _split_mark, _splits,
)
from common.sec_data.val_guard import get_suspect  # noqa: E402

DATA_DIR = os.path.join(REPO, "common", "sec_data", "data")
ANNUAL_MARK = "annual_layer3_definition"
REVISION_MARK = "annual_layer3_revision"      # 段4: 最新の 10-K の申告の年の改訂のセル
REVISION_SECTIONS = {"pl", "shares", "cf", "bs"}    # 段4: PL・株数、段5: CF、段6: BS
# 改訂の置き換えをしない項目: キャペックス・D&A は段3の定義の違いと DA の規則（cf_lines・LAYER3-DA-PARTIAL-CONCEPT-MRVL-1）で済んでいる
REVISION_EXCLUDED = {("cf", "capital_expenditure"), ("cf", "depreciation_and_amortization")}
ROUND_REL = 1e-3          # 相対差がこれ未満は丸め（置き換えない）
# 置き換える項目: 年次の全項目から EPS・株数（段4）と RPO（Layer3 は四半期だけ）を除く
REPLACED_FIELDS = {k for k in PARSER_TO_LAYER3 if k not in SPLIT_FIELDS and k != ("other", "rpo")}
FCF_INPUTS = {("cf", "operating_cash_flow"), ("cf", "capital_expenditure")}


def annual_entries(store: Dict[str, Any], field: str) -> List[Dict[str, Any]]:
    """Layer3 の年次のエントリ（フロー項目は is_annual、ストック項目は累計でないもの）"""
    d = (store.get("fields") or {}).get(field)
    if not d:
        return []
    stock = d.get("category") == "stock"
    out = []
    for e in d.get("entries") or []:
        if e.get("val") is None:
            continue
        if stock:
            if e.get("is_ytd"):
                continue
        elif not e.get("is_annual"):
            continue
        out.append(e)
    return out


def resolve_annual_end(record: Dict[str, Any], store: Dict[str, Any], labels: Any = None) -> Optional[str]:
    """labels（fiscal_label.FiscalLabels）を渡すと、期末の候補を「その期末の年度ラベルがファイルの年と同じもの」に絞る（年度ラベルの規則は fiscal_label の1か所）"""
    votes: collections.Counter = collections.Counter()
    n_vals = 0
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        v = (record.get(sec) or {}).get(f)
        if v is None:
            continue
        n_vals += 1
        if v == 0:
            continue
        for en in {e["end"] for e in annual_entries(store, lf) if _near(e["val"], v)}:
            votes[en] += 1
    try:
        ly = int(str(record.get("period"))[:4])
    except (TypeError, ValueError):
        ly = None
    votes = collections.Counter({en: n for en, n in votes.items() if ly is None or abs(int(en[:4]) - ly) <= 1})
    if labels is not None and ly is not None:
        votes = collections.Counter({en: n for en, n in votes.items() if labels.annual_matches(ly, en)})
    if not votes or votes.most_common(1)[0][1] < max(MIN_VOTES, int(MIN_VOTE_SHARE * n_vals)):
        return None
    return votes.most_common(1)[0][0]


def replace_record(record: Dict[str, Any], store: Dict[str, Any], frozen: Optional[Set[str]] = None,
                   basis_accn: Optional[str] = None, ticker: Optional[str] = None, labels: Any = None) -> List[Tuple[str, Any, Any]]:
    """record（年次）の定義の違いのセルを Layer3 の val で置き換える（その場で）。戻り値: [(項目, 前, 後)]。frozen は凍結した項目名。
    basis_accn（最新の 10-K の申告番号。basis_mix.latest_annual_accn）を渡すと、改訂のセル（PL・EPS・株数）のうち val がその申告のものも置き換える。
    None（既定）は改訂を置き換えない（段3のまま）。ticker は EPS・株数の分割の印と年次の台帳（known_error）に使う（無ければ record["ticker"]）"""
    if not record.get("bs") and not record.get("pl") and not record.get("cf"):
        return []
    end = resolve_annual_end(record, store, labels)
    if not end:
        return []
    frozen = set(frozen or set())
    changed: List[Tuple[str, Any, Any]] = []
    ticker = ticker or record.get("ticker")
    from common.sec_data.basis_mix import shell_year_ends
    shell = end in shell_year_ends(store)                               # 器の会社の年（段6）。最新の 10-K でなく合併後の申告の値を採る
    frozen |= _apply_fact_overrides(record, ticker, end, changed)
    splits = None
    saved_prov: Dict[str, Any] = {}          # 置き換える前の出所（粗利の整合で取り消すとき、parser の出所を戻す）
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        if f in frozen or (sec, f) == ("other", "rpo"):
            continue
        is_split = (sec, f) in SPLIT_FIELDS
        if not is_split and (sec, f) not in REPLACED_FIELDS and sec not in REVISION_SECTIONS:
            continue
        target = record.get(sec) or {}
        pv = target.get(f)
        if pv is None:
            continue
        cand = [e for e in annual_entries(store, lf) if e["end"] == end]
        if not cand:
            continue
        e = cand[-1]
        v3 = e["val"]
        if v3 == pv or _near(v3, pv):
            continue
        if v3 == 0:
            continue                                                    # 0 で埋めない
        if abs(v3 - pv) / max(abs(pv), 1e-9) < ROUND_REL and abs(pv) > 1e3:
            continue                                                    # 丸め
        fv = e.get("first_val")
        revision = fv is not None and _near(fv, pv)                     # 改訂（parser は最初の申告の値＝原本と同じ）
        mark = ANNUAL_MARK
        if revision:
            if basis_accn is None or sec not in REVISION_SECTIONS or (sec, f) in REVISION_EXCLUDED or (e.get("accn") != basis_accn and not shell):
                continue                                                # 最新の 10-K の申告の年だけ（案B）。それ以外は原本のまま
            mark = REVISION_MARK
        elif is_split or (sec, f) not in REPLACED_FIELDS:
            continue                                                    # 定義の違いの置き換えは EPS・株数・RPO を除く
        if (sec, f) in NONNEG_FIELDS and pv > 0 and v3 < 0:
            continue
        if is_split:
            if splits is None:
                splits = _splits(ticker) if ticker else []
            sm = _split_mark(sec, f, pv, v3, end, splits)               # 段2b と同じ印（分割の調整）
            if sm:
                mark = f"{mark}+{sm}"
        target[f] = v3
        record.setdefault("replace_marks", {})[f] = mark if not get_suspect(e) else f"{mark}+val_suspect:{get_suspect(e)}"
        prov = record.setdefault(f"{sec}_provenance", {})
        saved_prov[f"{sec}.{f}"] = copy.deepcopy(prov.get(f))
        prov[f] = {"accn": e.get("accn"), "filed": e.get("filed"), "is_own_data": True, "source": "layer3_val"}
        changed.append((f"{sec}.{f}", pv, v3))
    kept = _keep_gross_profit_identity(record, store, end, changed, frozen)
    for name, _b, _a in changed:
        if all(name != k[0] for k in kept) and saved_prov.get(name) is not None:     # 取り消したセルは parser の出所のまま（消さない）
            sec, f = name.split(".")
            record.setdefault(f"{sec}_provenance", {})[f] = saved_prov[name]
    changed = kept
    _mark_known_errors(record, end, ticker)
    if any((s, f) in FCF_INPUTS for s, f in (tuple(c[0].split(".")) for c in changed)):
        from common.sec_data.parser import SECParser
        SECParser._set_free_cash_flow(record)
    return changed


def _apply_fact_overrides(record: Dict[str, Any], ticker: Optional[str], end: str, changed: List[Tuple[str, Any, Any]]) -> Set[str]:
    """引用つきの事実の上書き（fact_overrides.json、parser が読む台帳）を年次ファイルのセルに当てる。当てた項目名（parser の項目名）を返す。
    Layer3 の val が原本の本文と違う年（companyfacts の注記の丸めた事実など。MPWR の買戻し）を、原本の値に戻す。置き換えの規則はそのセルに当てない"""
    if not ticker:
        return set()
    from common.sec_data.parser import _load_fact_overrides
    ov_year = (_load_fact_overrides().get(ticker) or {}).get(str(record.get("period") or end[:4])) or {}
    done: Set[str] = set()
    for (sec, f) in PARSER_TO_LAYER3:
        ov = (ov_year.get("fields") or {}).get(f)
        if not ov:
            continue
        cur = (record.get(sec) or {}).get(f)
        # "fill_missing": true の上書きは、companyfacts に事実が無い値（本文だけの開示。AMZN の RPO など）を引用つきで埋める
        # （parser.py::_apply_fact_overrides と同じ。段7b、2026-12-20）。それ以外は値がある期だけ差し替える
        if cur is None and not ov.get("fill_missing"):
            continue
        done.add(f)
        if cur == ov["value"]:
            continue
        changed.append((f"{sec}.{f}", cur, ov["value"]))
        record.setdefault(sec, {})[f] = ov["value"]
        record.setdefault("replace_marks", {})[f] = "fact_override"
        record.setdefault(f"{sec}_provenance", {})[f] = {"accn": ov.get("source_accn"), "filed": ov.get("source_filed"),
                                                         "is_own_data": False, "override_applied": True}
    return done


def _mark_known_errors(record: Dict[str, Any], end: str, ticker: Optional[str]) -> None:
    """年次の台帳（val_guard.KNOWN_ERRORS_ANNUAL）に当たるセルに印 known_error を付ける（値は変えない。置き換えたセルには付けない）"""
    record.pop("known_error_marks", None)          # 台帳から消えた行（段6で置き換えた SPAC の年）の印を残さない
    if not ticker:
        return
    from common.sec_data.val_guard import KNOWN_ERROR, annual_known_error
    for (sec, f), lf in PARSER_TO_LAYER3.items():
        sid = annual_known_error(ticker, end, lf)
        if sid and (record.get(sec) or {}).get(f) is not None and f not in (record.get("replace_marks") or {}):
            record.setdefault("known_error_marks", {})[f] = f"{KNOWN_ERROR}:{sid}"


GP_TOL = 1e-3


def _gp_ok(rev: Any, cogs: Any, gp: Any) -> bool:
    return None in (rev, cogs, gp) or abs(rev - cogs - gp) <= GP_TOL * max(abs(rev), 1.0)


def _keep_gross_profit_identity(record: Dict[str, Any], store: Dict[str, Any], end: str,
                                changed: List[Tuple[str, Any, Any]], frozen: Set[str]) -> List[Tuple[str, Any, Any]]:
    """売上・売上原価・粗利の3つは、同じ申告からまとめて置き換えるか、まとめて置き換えないか（rcc WARN-46。段6で規則を直した）。
    3つのどれかが置き換わったとき、Layer3 の3つが同じ申告（accn）で そろっていて 売上−売上原価＝粗利 が整合し、凍結が無ければ、3つとも Layer3 の val にする。
    そうでなければ置き換えた分を取り消す（parser の整合した組のまま）。以前は売上・売上原価が動いたときだけ見て、売上原価が改訂（最新の10-Kの申告でない）で
    置き換わらないと「売上・粗利が Layer3、売上原価が parser」の食い違うセルになった（DELL 2017・2018、SMCI 2015・2016）"""
    names = ("pl.revenue", "pl.cost_of_revenue", "pl.gross_profit")
    moved = {c[0]: c for c in changed if c[0] in names}
    if not moved:
        return changed
    pl = record.get("pl") or {}
    if _gp_ok(pl.get("revenue"), pl.get("cost_of_revenue"), pl.get("gross_profit")):
        return changed                                                  # 置き換えたあとも整合している（売上だけの改訂など）

    def l3(f: str) -> Any:
        c = [e for e in annual_entries(store, f) if e["end"] == end]
        return c[-1] if c else None
    e3 = {f: l3(f) for f in ("revenue", "cost_of_revenue", "gross_profit")}
    ok = all(e is not None for e in e3.values()) and not ({"revenue", "cost_of_revenue", "gross_profit"} & frozen) \
        and len({e.get("accn") for e in e3.values()}) == 1 \
        and _gp_ok(e3["revenue"]["val"], e3["cost_of_revenue"]["val"], e3["gross_profit"]["val"])
    if ok:
        out = list(changed)
        for f, e in e3.items():
            if pl.get(f) == e["val"]:
                continue
            old = pl.get(f)
            if old is None:
                continue
            pl[f] = e["val"]
            record.setdefault("replace_marks", {}).setdefault(f, ANNUAL_MARK)
            record.setdefault("pl_provenance", {})[f] = {"accn": e.get("accn"), "filed": e.get("filed"), "is_own_data": True, "source": "layer3_val"}
            out.append((f"pl.{f}", old, e["val"]))
        return out
    for name, (_, before, _a) in moved.items():
        f = name.split(".")[1]
        pl[f] = before
        record["replace_marks"].pop(f, None)
        (record.get("pl_provenance") or {}).pop(f, None)
    if not record["replace_marks"]:
        record.pop("replace_marks")
    return [c for c in changed if c[0] not in moved]


def frozen_fields(ticker: str, year: Any) -> Set[str]:
    from common.sec_data.parser import _load_fixed_registry
    return set((_load_fixed_registry().get(ticker, {}).get(str(year)) or {}).get("fields_snapshot", []))


def replace_from_layer3(ticker: str, parsed: Dict[str, Any], store: Optional[Dict[str, Any]] = None, labels: Any = None) -> int:
    """parse_company_facts の戻り（parsed['annual']）に同じ置き換えを当てる。置き換えたセルの数"""
    annual = (parsed or {}).get("annual") or {}
    if not annual:
        return 0
    store = store if store is not None else _build_store(ticker)
    if not store:
        return 0
    from common.sec_data.basis_mix import latest_annual_accn
    basis = latest_annual_accn(store)
    n = 0
    for year, rec in annual.items():
        rec.setdefault("period", year)
        n += len(replace_record(rec, store, frozen_fields(ticker, year), basis, ticker, labels))
    return n
