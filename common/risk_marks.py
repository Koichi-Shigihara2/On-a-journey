#!/usr/bin/env python3
"""開示の本文から「リスクの印」を作る1か所（[[STONKS-DEFICIT-REALITY-EPIC-1]] ④ のデータの側、2026-12-17）。

参考表示だけ。判定・理論株価・funda・stage・RICE には入れない（tests/test_risk_marks.py で固定）。
材料は common/filing_text/ に保存した 10-K・10-Q の MD&A とリスク要因だけ（取得を増やさない。DEF 14A は読まない）。
置き場は docs/common/risk_marks/{T}.json。書き手は週1の SEC_Data_Update（common/sec_data/fetcher.py が本文の保存の直後に呼ぶ）。
本番の読み手は System Health の [U] RiskMarks（common/system_health.py）。画面の読み手は UI 共通化の側（docs/architecture/RISK_MARKS_UI_MEMO.md）。

印の種類（規則は下の正規表現。文は原文のまま evidence に残し、読む人が確かめられるようにする）:
  going_concern    事業継続の疑義。state = doubt（疑義あり）／alleviated（疑義は解消と書いてある）／unclear（要確認。印にしない）
  material_weakness 内部統制の重要な欠陥。state = identified（認めている）／remediated（是正済みと書いてある）
  atm              市場で随時売る増資枠（ATM）。state = program（枠か売却の文がある）。金額は
                   出さない（残りの枠・四半期の売却額の抜き出しは AI が要るので今回は作らない。金額は evidence の原文を読む）
人員削減・再編は作らない（8-K の Item 2.05 は出来事の印（docs/common/ の出来事の印のほう）が持つ。同じ出来事を二重に印にしない）。
「could」「may」「if we」など仮定の文（リスク要因の定型）は印にしない。誤り・取りこぼしがある（参考表示）。
"""
import os
import re
from typing import Any, Dict, List, Optional

from common.filing_text import store
from common.json_io import atomic_write_json

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(REPO_ROOT, "docs", "common", "risk_marks")
RULE_VERSION = 1
SECTIONS = ("mda", "risk_factors")
KINDS = ("going_concern", "material_weakness", "atm")
EVIDENCE_MAX = 2          # 1つの印に残す原文の文の数
EVIDENCE_CHARS = 400      # 1文の長さの上限

_SPLIT_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z“\"(])")
_HYPOTHETICAL_RE = re.compile(
    r"\b(?:could|may|might|would|can|if we|if our|if the company|in the future|future financial statements|any material weakness"
    r"|any future|unable to|cannot assure|no assurance)\b", re.I)

# --- going concern ---
_GC_RE = re.compile(r"substantial doubt", re.I)
_GC_NOT_RELIEVED_RE = re.compile(r"not\s+(?:been\s+)?(?:fully\s+)?alleviated", re.I)
_GC_RELIEVED_RE = re.compile(
    r"no longer exists?|alleviat|(?:does|do|did) not raise|no substantial doubt|has been (?:resolved|removed|eliminated)", re.I)
_GC_DOUBT_RE = re.compile(r"raise[sd]? substantial doubt|there is substantial doubt|substantial doubt (?:about|exists|remains)", re.I)

# --- 内部統制（TAIL の ctrl〈src/tail/sec_ctrl_fetcher.py〉も assess_controls を呼ぶ。検出式はここの1か所） ---
_RE_NOT_EFFECTIVE = re.compile(
    r"(were\s+not\s+effective|was\s+not\s+effective|"
    r"not\s+effective\s+as\s+of|concluded\s+.{0,60}not\s+effective)",
    re.IGNORECASE,
)
_RE_SIG_DEFICIENCY = re.compile(
    r"significant\s+deficienc(?:y|ies)",
    re.IGNORECASE,
)
_RE_EFFECTIVE = re.compile(
    r"(were\s+effective"
    r"|was\s+effective"
    r"|are\s+effective"
    r"|were\b.{0,80}\beffective\b"
    r"|concluded\s+.{0,120}effective\s+as\s+of"
    r")",
    re.I | re.S,
)
# --- material weakness ---
_MW_RE = re.compile(
    r"material\s+weakness(?:es)?",
    re.IGNORECASE,
)
_MW_REMEDIATED_RE = re.compile(
    r"material weakness(?:es)?[^.]{0,80}(?:has|have|had|was|were) (?:been )?(?:fully |successfully )?remediated"
    r"|remediation of (?:the|these|our)[^.]{0,40}material weakness(?:es)?[^.]{0,40}(?:was|were|has been|have been) (?:completed|concluded)", re.I)
_MW_ACTUAL_RE = re.compile(
    r"\b(?:we|company|management)\b[^.]{0,60}\b(?:identified|concluded|determined|reported|disclosed)\b[^.]{0,100}material weakness"
    r"|(?:existing|identified|previously identified|following) material weakness"
    r"|remediat\w+ (?:of )?(?:the |these |our )?(?:existing |identified |previously identified )?material weakness"
    r"|as a result of (?:these|the|this|the above|such) material weakness", re.I)

# --- ATM ---
_ATM_RE = re.compile(
    r"at[- ]the[- ]market|\bATM (?:offering|program|facility|agreement|equity)"
    r"|(?:sales|equity distribution|open market sale|controlled equity offering) agreement[^.]{0,200}(?:shares|common stock|aggregate offering price)", re.I)
_ATM_ACTUAL_RE = re.compile(
    r"\b(?:entered into|established|established an|sold|have sold|has sold|remaining|remain(?:s|ed)? available|available for (?:future )?(?:sale|issuance)"
    r"|aggregate offering price|pursuant to the|proceeds from)\b", re.I)


_PAGE_NOISE_RE = re.compile(r"\b\d{1,3}\s+Table\s+of\s+Contents\b|\bTable\s+of\s+Contents\b", re.I)


def sentences(text: str) -> List[str]:
    """文に分ける。ページの区切りの「34 Table of Contents」は文の途中に混ざるので外す。"""
    return _SPLIT_RE.split(re.sub(r"\s+", " ", _PAGE_NOISE_RE.sub(" ", text or "")).strip())


def _extract_snippets(text: str, pattern: "re.Pattern", context: int = 200) -> List[str]:
    """パターンに一致する語の前後 context 文字を返す（重複除去）"""
    seen, result = set(), []
    for m in pattern.finditer(text):
        start = max(0, m.start() - context)
        end = min(len(text), m.end() + context)
        snippet = text[start:end].strip()
        key = snippet[:80]
        if key not in seen:
            seen.add(key)
            result.append(snippet)
    return result


def assess_controls(text: str) -> Dict[str, Any]:
    """内部統制の節（TAIL の ctrl は 10-Q の Item 4・10-K の Item 9A）の文から、有効性・弱点を判定する。
    effective = True（開示統制は有効）／False（無効）／None（判定不能）。
    呼ぶ側が対象の節・銘柄を決める（ctrl は保有の Item 4・9A。risk_marks は27銘柄の MD&A・リスク要因）。"""
    not_eff = bool(_RE_NOT_EFFECTIVE.search(text))
    eff = bool(_RE_EFFECTIVE.search(text))
    has_mw = bool(_MW_RE.search(text))
    if not_eff:
        effective = False
    elif eff and not has_mw:
        effective = True
    else:
        effective = None
    return {
        "effective": effective,
        "material_weaknesses": _extract_snippets(text, _MW_RE),
        "significant_deficiencies": _extract_snippets(text, _RE_SIG_DEFICIENCY),
    }


def _clip(s: str, pattern: "re.Pattern") -> str:
    """長い文は、印の語の前後を残して切る（文頭が無関係な文のことがある）。"""
    if len(s) <= EVIDENCE_CHARS:
        return s
    m = pattern.search(s)
    start = max(0, (m.start() if m else 0) - EVIDENCE_CHARS // 3)
    end = min(len(s), start + EVIDENCE_CHARS)
    return ("…" if start else "") + s[start:end] + ("…" if end < len(s) else "")


_CLIP_BY_KIND = {"going_concern": _GC_RE, "material_weakness": _MW_RE, "atm": _ATM_RE}


def _going_concern(sents: List[str]) -> Optional[Dict[str, Any]]:
    doubt, relieved, unclear = [], [], []
    for s in sents:
        if not _GC_RE.search(s):
            continue
        if _GC_NOT_RELIEVED_RE.search(s):
            doubt.append(s)
        elif _GC_RELIEVED_RE.search(s):
            relieved.append(s)
        elif _HYPOTHETICAL_RE.search(s):
            continue
        elif _GC_DOUBT_RE.search(s):
            doubt.append(s)
        else:
            unclear.append(s)
    if relieved:
        return {"state": "alleviated", "marked": False, "evidence": relieved}
    if doubt:
        return {"state": "doubt", "marked": True, "evidence": doubt}
    if unclear:
        return {"state": "unclear", "marked": False, "evidence": unclear}
    return None


def _material_weakness(sents: List[str]) -> Optional[Dict[str, Any]]:
    remediated, actual = [], []
    for s in sents:
        if not _MW_RE.search(s):
            continue
        if _MW_REMEDIATED_RE.search(s) and not _HYPOTHETICAL_RE.search(s):
            remediated.append(s)
        elif _MW_ACTUAL_RE.search(s) and (not _HYPOTHETICAL_RE.search(s) or re.search(r"\b(?:we|management) (?:have |has )?identified\b", s)):
            actual.append(s)
    if remediated and not actual:
        return {"state": "remediated", "marked": False, "evidence": remediated}
    if actual:
        return {"state": "identified", "marked": True, "evidence": actual}
    return None


def _atm(sents: List[str]) -> Optional[Dict[str, Any]]:
    hits = [s for s in sents if _ATM_RE.search(s) and _ATM_ACTUAL_RE.search(s)]
    if not hits:
        return None
    return {"state": "program", "marked": True, "evidence": hits}


def marks_for_record(record: Dict[str, Any]) -> List[Dict[str, Any]]:
    """保存した1本（10-K・10-Q）の印。節が取れていない書類は何も作らない。"""
    sents: List[str] = []
    for key in SECTIONS:
        sec = record.get("sections", {}).get(key) or {}
        if sec.get("status") in ("ok", "truncated"):
            sents.extend(sentences(sec.get("text") or ""))
    found = {"going_concern": _going_concern(sents), "material_weakness": _material_weakness(sents), "atm": _atm(sents)}
    out = []
    for kind in KINDS:
        m = found[kind]
        if not m:
            continue
        m = dict(m)
        m["evidence"] = [_clip(s, _CLIP_BY_KIND[kind]) for s in m["evidence"][:EVIDENCE_MAX]]
        out.append({"kind": kind, "period": record["period"], "form": record["form"], "accession": record["accession"],
                    "filing_date": record["filing_date"], **m})
    return out


def build(ticker: str, data_dir: Optional[str] = None) -> Dict[str, Any]:
    """保存した本文だけから、1銘柄の印を作る。最新の 10-K・10-Q の状態（latest）と、保存にある期ごとの印（marks）。"""
    records = [store.read_record(ticker, period, accn, data_dir) for accn, period in store.stored(ticker, data_dir).items()]
    periodic = sorted((r for r in records if r and r["form"] in store.PERIODIC_FORMS), key=lambda r: (r["report_date"], r["filing_date"]), reverse=True)
    marks: List[Dict[str, Any]] = []
    for r in periodic:
        marks.extend(marks_for_record(r))
    latest = periodic[0] if periodic else None
    latest_state = {k: "none" for k in KINDS}
    if latest:
        for m in marks:
            if m["accession"] == latest["accession"]:
                latest_state[m["kind"]] = m["state"]
    return {
        "ticker": ticker.upper(),
        "rule_version": RULE_VERSION,
        "latest_period": latest["period"] if latest else None,
        "latest_filing_date": latest["filing_date"] if latest else None,
        "periods_read": [r["period"] for r in periodic],
        "latest": latest_state,
        "marks": marks,
    }


def path_for(ticker: str, out_dir: Optional[str] = None) -> str:
    return os.path.join(out_dir or OUT_DIR, f"{ticker.upper()}.json")


def load(ticker: str, out_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    import json
    try:
        with open(path_for(ticker, out_dir), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def update_ticker(ticker: str, data_dir: Optional[str] = None, out_dir: Optional[str] = None) -> Dict[str, Any]:
    """作り直して、前と違うときだけ書く（日付だけの差分を作らない。本文を持たない銘柄は書かない）。"""
    new = build(ticker, data_dir)
    if not new["periods_read"]:
        return new
    old = load(ticker, out_dir)
    if old != new:
        atomic_write_json(path_for(ticker, out_dir), new)
    return new


def update_all(data_dir: Optional[str] = None, out_dir: Optional[str] = None, tickers: Optional[List[str]] = None) -> Dict[str, Dict[str, Any]]:
    return {t: update_ticker(t, data_dir, out_dir) for t in (tickers if tickers is not None else store.target_tickers())}


if __name__ == "__main__":
    res = update_all()
    n = sum(len(v["marks"]) for v in res.values())
    print(f"risk_marks: {len(res)}銘柄・印 {n}件")
