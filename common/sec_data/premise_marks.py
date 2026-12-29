"""前提を確かめてから使う値の注意の印（2026-12-26 Koichi 決定、MELI・FIG の登録で見つかった3つの型）。

印は表示だけ。理論株価・スコア・判定・推奨成長率は変えない（預り金・貸出を FCF の点から除く計算そのものは
custody_money.py。ここはその結果の印も並べる）。銘柄名の例外は持たない（条件に当たれば付く）。

規則（この1か所）:
  1. R&D資本化の足し戻し ÷ FCFの基準（足し戻しを含む）が 50% 以上
     … 営業CFは株式報酬を足し戻した値で、資本化する R&D にも株式報酬が含まれる（二重に足している可能性）。
  2. 投資CFの貸出の増加（直近の10-Kの正味）÷ 直近の年次FCF が 25% 以上
     … FCF は営業CF−設備投資で、貸出の元本の増加（投資CF）を引いていない。
  3. 理論株価 ÷ 株価 が 3 倍以上
     … 誤りではなく、前提（成長率・FCFの基準・割引率）を確かめてから使う。
理論株価が無い（None・非表示）ときは付けない。
"""
from __future__ import annotations

import glob
import json
import os
import re
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA = os.path.join(ROOT, "common", "sec_data", "data")

RD_SHARE_THRESHOLD = 0.5
LOAN_SHARE_THRESHOLD = 0.25
MULTIPLE_THRESHOLD = 3.0

# 貸出の増減を表す投資CFの概念（関連当事者・ノート・転換社債・借入側は含めない）
_LOAN_RE = re.compile(r"(?i)(LoansReceivable|Loans(AndLeases)?HeldForInvestment|FinancingReceivable)")
_LOAN_EXCL = re.compile(r"(?i)(Related|Convertible|Payable|Notes|Debt|Deposits)")


def _concept_name(concept: str) -> str:
    return concept.split(":", 1)[-1]


def _sign(name: str):
    """+1＝貸出の増加（現金の支出）、-1＝回収・売却（現金の受取）。判別できなければ None"""
    if name.startswith(("Payments", "IncreaseDecrease")):
        return 1
    if name.startswith(("Proceeds", "Repayment")):
        return -1
    return None


def _period_days(key: str) -> int:
    s, e = key.split("~")
    return (date.fromisoformat(e) - date.fromisoformat(s)).days


def loan_lines(rec: dict):
    """1申告の行から貸出の行 [(概念の名前, 符号, 行)]。custody_money（FCF から除く）と共通の選び方"""
    for line in rec.get("lines") or []:
        name = _concept_name(line["concept"])
        if not _LOAN_RE.search(name) or _LOAN_EXCL.search(name):
            continue
        sg = _sign(name)
        if sg is None:
            continue
        yield name, sg, line


def loan_net_increase(ticker: str, data_dir: str | None = None):
    """直近の 10-K の cf_lines から、貸出の元本の正味の増加（USD）。(金額, 期間の終わり, 概念の一覧) か None"""
    base = os.path.join(data_dir or DATA, ticker, "cf_lines")
    best = None
    for f in glob.glob(os.path.join(base, "*.json")):
        try:
            j = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        if j.get("form") in ("10-K", "10-K/A") and "lines" in j:
            if best is None or j["filed"] > best["filed"]:
                best = j
    if not best:
        return None
    parts = []
    end = None
    for name, sg, line in loan_lines(best):
        periods = [k for k in line["values"] if 300 <= _period_days(k) <= 380]
        if not periods:
            continue
        k = max(periods, key=lambda p: p.split("~")[1])
        end = max(end, k.split("~")[1]) if end else k.split("~")[1]
        parts.append((name, k.split("~")[1], sg * float(line["values"][k])))
    if not parts:
        return None
    parts = [p for p in parts if p[1] == end]
    return sum(p[2] for p in parts), end, [p[0] for p in parts]


def rd_mark(rd_cap: dict | None, base_fcf):
    if not rd_cap or not rd_cap.get("applied") or not base_fcf or base_fcf <= 0:
        return None
    adj = rd_cap.get("rd_adjustment") or 0
    if adj <= 0:
        return None
    share = adj / base_fcf
    if share < RD_SHARE_THRESHOLD:
        return None
    return {
        "kind": "rd_capitalization", "threshold": RD_SHARE_THRESHOLD, "share": round(share, 4),
        "rd_adjustment": adj, "fcf_base": base_fcf, "rd_current": rd_cap.get("rd_current"),
        "rd_revenue_ratio": rd_cap.get("rd_revenue_ratio"),
        "text": (f"R&D資本化の足し戻し ${adj/1e6:,.0f}M が FCFの基準 ${base_fcf/1e6:,.0f}M の {share*100:.0f}% を占めています"
                 f"（基準の条件 {RD_SHARE_THRESHOLD*100:.0f}%以上）。営業CFは株式報酬を足し戻した値で、資本化する R&D にも株式報酬が含まれるため、"
                 "二重に足している可能性があります。値は変えていません。"),
    }


def loan_mark(ticker: str, fcf_history: list | None, data_dir: str | None = None):
    r = loan_net_increase(ticker, data_dir)
    if not r or not fcf_history:
        return None
    amount, end, concepts = r
    last = next((e for e in reversed(fcf_history) if e.get("fcf") is not None), None)
    if not last or last["fcf"] <= 0 or amount <= 0:
        return None
    if abs(int(last["year"]) - int(end[:4])) > 1:      # 直近の年次FCFと同じ年度でなければ比べない
        return None
    share = amount / last["fcf"]
    if share < LOAN_SHARE_THRESHOLD:
        return None
    return {
        "kind": "loan_in_investing", "threshold": LOAN_SHARE_THRESHOLD, "share": round(share, 4),
        "loan_increase": amount, "fcf": last["fcf"], "fcf_year": last["year"], "period_end": end, "concepts": concepts,
        "text": (f"投資CFの貸出の増加 ${amount/1e6:,.0f}M（期末 {end}）が 直近の年次FCF（FY{last['year']}）${last['fcf']/1e6:,.0f}M の "
                 f"{share*100:.0f}% あります（条件 {LOAN_SHARE_THRESHOLD*100:.0f}%以上）。FCF は営業CF−設備投資で、貸出の元本の増加を引いていません。"
                 "営業CFには顧客の預り金などの増減が入ることもあります。値は変えていません。"),
    }


def multiple_mark(iv, price):
    if not iv or not price or iv <= 0 or price <= 0:
        return None
    m = iv / price
    if m < MULTIPLE_THRESHOLD:
        return None
    return {
        "kind": "iv_multiple", "threshold": MULTIPLE_THRESHOLD, "multiple": round(m, 2), "iv": iv, "price": price,
        "text": (f"理論株価 ${iv:,.2f} は株価 ${price:,.2f} の {m:.1f}倍です（条件 {MULTIPLE_THRESHOLD:.0f}倍以上）。誤りではありませんが、"
                 "前提（成長率・FCFの基準・割引率）を確かめてから使ってください。値は変えていません。"),
    }


def build(ticker: str, valuation: dict, fcf_history: list | None, data_dir: str | None = None) -> list:
    """valuation（latest.json と同じ形）から印の一覧。無ければ空の list"""
    iv = valuation.get("intrinsic_value_per_share")
    if iv is None:
        return []
    comps = valuation.get("components") or {}
    from common.sec_data.custody_money import marks as custody_marks
    custody = valuation.get("custody_money")
    # FCF の点から貸出を除いた銘柄には「貸出を引いていない」の印は付けない
    loan_excluded = any((p.get("loan") or 0) and p.get("deducted") for p in (custody or {}).get("points", []))
    marks = [
        rd_mark(valuation.get("rd_capitalization"), comps.get("fcf_base_used")),
        None if loan_excluded else loan_mark(ticker, fcf_history, data_dir),
        *custody_marks(custody),
        multiple_mark(iv, comps.get("current_price")),
    ]
    return [m for m in marks if m]
