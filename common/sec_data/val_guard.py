"""Layer3 の val（その期を最後に載せた申告の値）の守り（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段1、2026-11-11）。

最新の申告に取得元の誤りや内訳の欠けがあると、val にそのまま入る（COHR 2023年次のD&A 1,000倍、APP 2021・2022年次のcapexでソフト開発費の行が落ちる）。
機械で見分ける規則（銘柄の名前は書かない。根拠と全期での当たりは docs/architecture/PARSER_LAYER3_STAGE1_STEP0.md・PARSER_LAYER3_VAL_GUARD_hits.csv）:
  (i)  単位の誤り: val ÷ first_val が 10 の累乗（|k|≥3。分割の組み替えは 10 倍・100 倍が正しく起きるので 1000 倍以上だけ）で、
       隣の期（同じ種類で前後2期ずつの中央値）に first_val の方が近いとき、first_val を採る。印 val_guard="unit_pow10"、置き換え前の値 val_latest
  (ii) 内訳の行が減った: cf_lines の capex で、最新の申告が前の申告にあった内訳の行（ppe・software）を持たず、その額がどの行にも残っていないとき、
       内訳の揃った申告の値を採る（cf_lines.period_values）。印 val_guard="components_dropped:..."
  (iii) 隣の期から約3.2倍以上外れるのに first_val は約2倍以内: 15件中真の誤りは1件で、ほかは本物の再表示・訂正。値は変えず印 val_suspect だけ
  (iv)  既知の誤り（KNOWN_ERRORS の台帳。銘柄＋期末日＋項目で引く）: Layer3 の四半期の値そのものが誤り（上場前の SPAC の期間が混ざる等）。
       値は変えず印 val_suspect="known_error" だけ（LAYER3-QUARTERLY-KNOWN-ERRORS-1 で直したら台帳の行を消す）

印の値（val_suspect）と読み手に出す説明（RULE_TEXT）:
  | val_suspect      | 意味                                                                       |
  | neighbor_outlier | (iii) 隣の期から大きく外れる（再表示の可能性もある。値は変えていない）                 |
  | known_error      | (iv) 既知の誤り（LAYER3-QUARTERLY-KNOWN-ERRORS-1）。値は誤り（値は変えていない）    |
読み手（EPS ANALYZER・quarterly_bs）は印を get_suspect(entry) で受け取る（同じ1つの関数）。
"""
from __future__ import annotations

import math
import statistics
from typing import Any, Dict, List, Optional

# 持ち株数・1株の値は株式分割の組み替えで val が正しく 10 倍・100 倍になる → (iii)の対象外、(i)は |k|≥3 だけ（全項目 |k|≥3）
SPLIT_FIELDS = frozenset({"shares_diluted", "shares_basic_weighted_avg", "shares_outstanding_period_end_sec",
                          "eps_basic", "eps_diluted", "dividends_per_share"})
POW10_MIN_K = 3
POW10_TOL = 0.003           # log10 の比が整数から 0.003 以内（約0.7%）
DEV_VAL = 0.5               # (iii) val が隣の期の中央値から離れる log10
DEV_FIRST = 0.3             # (iii) first_val が離れていてもよい上限
BREADTH_LIMIT = 5           # (iii) 同じ期末で 5 項目以上が first_val から 20% 超動く期は期全体の組み替え（SPAC合併等）として対象外
MARK_WINDOW_YEARS = 3       # 読み手に渡す印は、最新の期末から 3 年以内の期だけ

UNIT_RULE = "unit_pow10"
KNOWN_ERROR = "known_error"
KNOWN_ERRORS_ID = "LAYER3-QUARTERLY-KNOWN-ERRORS-1"
# (iv) 既知の誤りの台帳（銘柄, 期末日, 項目）→ 項目ID。値は変えない。BACKLOG の LAYER3-QUARTERLY-KNOWN-ERRORS-1 で直したら行を消す
KNOWN_ERRORS = {
    ("JOBY", "2020-12-31", "net_income"): KNOWN_ERRORS_ID,   # Q4: 上場前の SPAC（Reinvent）の期間 −63.9 が混ざる。正しくは −33.9
    ("RKLB", "2020-12-31", "net_income"): KNOWN_ERRORS_ID,   # Q4: 上場前の SPAC（Vector）の期間 −12.34 が混ざる。正しくは −19.0
    ("AVAV", "2021-04-30", "net_income"): KNOWN_ERRORS_ID,   # Q4: 同じ Q3 が 2021-01-30・01-31 の2つの期末で入る。20.8 でなく 11.0
    ("RCAT", "2024-04-30", "net_income"): KNOWN_ERRORS_ID,   # Q4: 決算期の変更（4月末→12月末）で暦年の四半期が重なる
    ("RCAT", "2023-04-30", "net_income"): KNOWN_ERRORS_ID,   # Q4: 年次に最初の 10-K の値、Q1〜Q3 に最新の値で世代が混ざる。−11.4 でなく −12.4
}

# (iv-年次) 既知の誤りの台帳（年次）: parser の年次のセルが上場前の SPAC の値（Layer3 の first_val）のまま。Layer3 の val は合併後の正しい値。
# 四半期の台帳と形は同じ（銘柄, 期末日, 項目）だが、印を付けるのは parser の年次のセル（record["known_error_marks"][項目]）で、Layer3 の値ではない。
# 値は変えない。PARSER-LAYER3-SPAC-YEAR-1（段6で古い年と一緒に直したら行を消す）。出典は SEC の 10-K 原本
SPAC_YEAR_ID = "PARSER-LAYER3-SPAC-YEAR-1"
KNOWN_ERRORS_ANNUAL = {
    # VRT 2018: 6,370,187 は上場前の GS Acquisition Holdings（SPAC）の税引前利益（信託の利息）。合併後の 10-K（2021-03-01、0001628280-21-003604）の
    # 2018 年の営業利益は Layer3 に無く置き換えられない。そのほかの SPAC の年のセルは段6で規則（basis_mix.shell_year_ends）により置き換えた
    ("VRT", "2018-12-31", "operating_income"): SPAC_YEAR_ID,
}

# (iv-年次2) 7c の公開前に分かった誤りのセル（2026-12-20、PARSER_LAYER3_STAGE7C_FROZEN_CELLS.md の (b)(c)。JNJ の短期債務の丸め12セルは除く）。
# 値は変えない。PARSER-LAYER3-SINGLE-SOURCE-1 の 7c-2（b1 first_val・b3 候補・c1 足し合わせを規則で直す）で直ったセルから行を消す。7d の前に行う。
# 値が無いセル（AMD 2016・2017・LMT 2017・JNJ 2017 の粗利、LMT 2017 の売上原価〈gp_identity_broken〉、AMD 2022 の D&A）には印を付けられない
C72_ID = "PARSER-LAYER3-7C2-1"
KNOWN_ERRORS_ANNUAL.update({
    ("AMD", "2016-12-31", "revenue"): C72_ID,   # 売上が組み替え後の基準の値（凍結は当時の10-Kの値）
    ("AMD", "2017-12-30", "revenue"): C72_ID,   # 売上が組み替え後の基準の値（凍結は当時の10-Kの値）
    ("AMZN", "2021-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("AMZN", "2022-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("AMZN", "2023-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("CSGP", "2019-12-31", "long_term_debt"): C72_ID,   # 原本の貸借対照表に借入なし（下位候補 OtherLongTermDebtNoncurrent の値を採っている）
    ("KO", "2012-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2012-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2013-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2013-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2014-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2014-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2015-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2015-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2016-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2016-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2017-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2017-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2018-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2018-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2019-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2019-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2020-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2020-12-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2021-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2022-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("KO", "2023-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("LMT", "2016-12-31", "revenue"): C72_ID,   # 売上が組み替え後の基準の値（凍結は当時の10-Kの値）
    ("LMT", "2017-12-31", "revenue"): C72_ID,   # 売上が組み替え後の基準の値（凍結は当時の10-Kの値）
    ("INTU", "2013-07-31", "short_term_investments"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2012-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2013-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2014-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2015-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2016-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2017-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2018-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
    ("HWM", "2019-12-31", "short_term_debt"): C72_ID,   # 貸借対照表の複数行の合計の一部だけ
})


def annual_known_error(ticker: str, end: Optional[str], field: str) -> Optional[str]:
    """年次の台帳（KNOWN_ERRORS_ANNUAL）に当たれば項目ID、無ければ None"""
    return KNOWN_ERRORS_ANNUAL.get(((ticker or "").upper(), end or "", field))


def _neighbors(series: List[dict], i: int) -> Optional[float]:
    nb = [abs(x["val"]) for x in series[max(0, i - 2):i] + series[i + 1:i + 3] if x.get("val")]
    return statistics.median(nb) if len(nb) >= 2 else None


def _kind_series(entries: List[dict]) -> Dict[bool, List[dict]]:
    es = [e for e in entries if e.get("val") is not None and not e.get("is_ytd")]
    return {ann: sorted([e for e in es if bool(e.get("is_annual")) == ann], key=lambda e: e["end"]) for ann in (True, False)}


def guard_unit_errors(entries: List[dict]) -> List[dict]:
    """(i) 1つの系列（1タグ・マージ前または1項目）の中で、単位の誤りの val を first_val に置き換える（その場で書き換え）。置き換えた entries を返す"""
    done: List[dict] = []
    for series in _kind_series(entries).values():
        for i, e in enumerate(series):
            v, fv = e["val"], e.get("first_val")
            if fv is None or v == fv or not v or not fv:
                continue
            lg = math.log10(abs(v / fv))
            k = round(lg)
            if abs(k) < POW10_MIN_K or abs(lg - k) > POW10_TOL:
                continue
            med = _neighbors(series, i)
            if med is None:
                continue                                    # 隣の期が無ければどちらが誤りか決められない（触らない）
            if abs(math.log10(abs(v) / med)) > abs(math.log10(abs(fv) / med)):
                e["val_latest"] = v
                e["val"] = fv
                e["val_guard"] = UNIT_RULE
                done.append(e)
    return done


def mark_suspect(fields_out: Dict[str, Any]) -> int:
    """(iii) 値は変えず、隣の期から外れる val に val_suspect の印を付ける。付けた数を返す"""
    breadth: Dict[tuple, int] = {}
    for f, fd in fields_out.items():
        if f in SPLIT_FIELDS:
            continue
        for e in fd.get("entries") or []:
            v, fv = e.get("val"), e.get("first_val")
            if v is None or fv is None or e.get("is_ytd") or v == fv:
                continue
            if abs(fv) < 1e-9 or abs(v / fv - 1) > 0.2:
                key = (e["end"], bool(e.get("is_annual")))
                breadth[key] = breadth.get(key, 0) + 1
    n = 0
    for f, fd in fields_out.items():
        if f in SPLIT_FIELDS:
            continue
        for ann, series in _kind_series(fd.get("entries") or []).items():
            for i, e in enumerate(series):
                v, fv = e["val"], e.get("first_val")
                if fv is None or v == fv or not v or not fv or e.get("val_guard"):
                    continue
                if breadth.get((e["end"], ann), 0) >= BREADTH_LIMIT:
                    continue
                med = _neighbors(series, i)
                if med is None:
                    continue
                if abs(math.log10(abs(v) / med)) > DEV_VAL and abs(math.log10(abs(fv) / med)) < DEV_FIRST:
                    e["val_suspect"] = "neighbor_outlier"
                    n += 1
    return n


def mark_known_errors(ticker: str, fields_out: Dict[str, Any]) -> int:
    """(iv) 台帳（KNOWN_ERRORS）の四半期の値に印 val_suspect="known_error" を付ける（値は変えない）。付けた数を返す"""
    n = 0
    for (t, end, f), _ in KNOWN_ERRORS.items():
        if t != (ticker or "").upper():
            continue
        for e in (fields_out.get(f) or {}).get("entries") or []:
            if e.get("end") == end and not e.get("is_annual") and not e.get("is_ytd") and e.get("val") is not None:
                e["val_suspect"] = KNOWN_ERROR
                n += 1
    return n


def get_suspect(entry: Optional[Dict[str, Any]]) -> Optional[str]:
    """Layer3 のエントリの印 val_suspect の値（無ければ None）。読み手（EPS ANALYZER・quarterly_bs）が印を受け取る1つの関数"""
    return (entry or {}).get("val_suspect") or None


def marks_from_store(store: Optional[dict]) -> List[Dict[str, Any]]:
    """読み手（TANUKIのreport.txt・stock.html・latest.json）に渡す印の一覧。最新の期末から MARK_WINDOW_YEARS 年以内の期だけ。
    {field, end, kind(年次/四半期), rule, val, other}。val は Layer3 が今使っている値、other は置き換え前（val_latest）または first_val"""
    if not store:
        return []
    latest = store.get("latest_period_end") or ""
    cut = f"{int(latest[:4]) - MARK_WINDOW_YEARS}{latest[4:]}" if latest[:4].isdigit() else ""
    out = []
    for f, fd in (store.get("fields") or {}).items():
        for e in fd.get("entries") or []:
            rule = e.get("val_guard") or ("suspect:" + e["val_suspect"] if e.get("val_suspect") else None)
            if not rule or e["end"] < cut:
                continue
            out.append({"field": f, "end": e["end"], "kind": "年次" if e.get("is_annual") else "四半期", "rule": rule,
                        "val": e.get("val"), "other": e.get("val_latest") if e.get("val_latest") is not None else e.get("first_val")})
    return sorted(out, key=lambda m: (m["end"], m["field"]))


def load_marks(ticker: str) -> List[Dict[str, Any]]:
    """銘柄の Layer3 ストアから印の一覧を作る（TANUKIのdata_fetcherが呼ぶ）"""
    from .layer3_builder import build_ticker_store
    try:
        return marks_from_store(build_ticker_store(ticker))
    except Exception:
        return []


RULE_TEXT = {
    UNIT_RULE: "最新の申告の値が単位の誤り（10の累乗の差）のため、最初の申告の値を使用",
    "components_dropped": "最新の申告で内訳の行が減っているため、内訳の揃った申告の値を使用",
    "suspect:neighbor_outlier": "最新の申告の値が隣の期から大きく外れる（値は変えていない。再表示の可能性もある）",
    "suspect:known_error": "既知の誤り（LAYER3-QUARTERLY-KNOWN-ERRORS-1）。Layer3 の値は誤り（値は変えていない）",
}


def rule_text(rule: str) -> str:
    return RULE_TEXT.get(rule) or RULE_TEXT.get(rule.split(":")[0]) or rule
