#!/usr/bin/env python3
"""開示の本文から「リスクの印」を作る1か所（[[STONKS-DEFICIT-REALITY-EPIC-1]] ④ のデータの側、2026-12-17）。

参考表示だけ。判定・理論株価・funda・stage・RICE には入れない（tests/test_risk_marks.py で固定）。
材料は common/filing_text/ に保存した 10-K・10-Q の MD&A・リスク要因と、DEF 14A（委任状。直近1本）だけ（取得を増やさない）。
置き場は docs/common/risk_marks/{T}.json。書き手は週1の SEC_Data_Update（common/sec_data/fetcher.py が本文の保存の直後に呼ぶ）。
本番の読み手は System Health の [U] RiskMarks（common/system_health.py）。画面の読み手は UI 共通化の側（docs/architecture/RISK_MARKS_UI_MEMO.md）。

印の種類（規則は下の正規表現。文は原文のまま evidence に残し、読む人が確かめられるようにする）:
  going_concern    事業継続の疑義。state = doubt（疑義あり）／alleviated（疑義は解消と書いてある）／unclear（要確認。印にしない）
  material_weakness 内部統制の重要な欠陥。state = identified（認めている）／remediated（是正済みと書いてある）
  atm              市場で随時売る増資枠（ATM）。state = program（枠か売却の文がある）。金額は
                   出さない（残りの枠・四半期の売却額の抜き出しは AI が要るので今回は作らない。金額は evidence の原文を読む）
DEF 14A の印（ガバナンス。proxy に入れる。[[EVENT-RISK-UNMODELED-1]] の本文の印。置き場は出来事の印〈提出の一覧から作る〉でなくここ: 本文の文を原文のまま残す・
本文の保存の直後に書く・System Health [U] と UI のメモが同じ置き場、が揃っているため）:
  related_party    関連当事者の取引。state = disclosed（「関連当事者の取引」の節に、取引の語と金額のある文がある。相手と額は原文）／none_stated（無いと書いてある）。報酬・業績の文は除く
  family           役員・取締役の親族の雇用や取引。state = disclosed（「〜の兄弟／息子／娘で、従業員」など。取締役会の定型の「親族関係は無い」は印にしない）
  voting_control   議決権の集中。state = controlled（controlled company と書いてある、または1人・1組が議決権の50%以上）／concentrated（30%以上。種類株の票の割合）／
                   dual_class（1株10票など票の違う種類がある）。top_voting_pct は文にある最大の割合
人員削減・再編は作らない（8-K の Item 2.05 は出来事の印（docs/common/ の出来事の印のほう）が持つ。同じ出来事を二重に印にしない）。
「could」「may」「if we」など仮定の文（リスク要因の定型）は印にしない。誤り・取りこぼしがある（参考表示）。
"""
import difflib
import os
import re
from typing import Any, Dict, List, Optional

from common.filing_text import store
from common.json_io import atomic_write_json

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(REPO_ROOT, "docs", "common", "risk_marks")
RULE_VERSION = 4          # 2: DEF 14A の印（関連当事者・親族・議決権）を足した。3: evidence の選び方・risk_factor_changes・liquidity を足した。4: 見出しの比べで、相手の書類の本文に同じ文があれば新しい・消えたにしない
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


# --- DEF 14A（委任状）の印。関連当事者の取引・親族・議決権の集中（[[EVENT-RISK-UNMODELED-1]] の本文の印、2026-12-18） ---
# 材料は保存した DEF 14A の本文だけ（取得を増やさない）。関連当事者は「関連当事者の取引」の節の窓（見出しから約1.5万字）の中だけを読む
# （報酬の表の金額を拾わないため）。誤り・取りこぼしがある（参考表示）。判定には入れない。
PROXY_KINDS = ("related_party", "family", "voting_control")
PROXY_WINDOW_CHARS = 15000
_RP_HEAD_RE = re.compile(r"(?im)^[^\n]{0,50}(?:related[- ](?:person|party)|certain relationships)[^\n]{0,60}$")
_RP_END_RE = re.compile(r"(?im)^(?:executive compensation|compensation discussion|summary compensation|director compensation|security ownership|delinquent section 16|"
                        r"(?:stockholder|shareholder) proposals|other matters|householding|annual report|questions and answers|proposal\s+(?:no\.\s*)?\d+|"
                        r"audit committee report|equity compensation plan)[^\n]{0,60}$")        # 関連当事者の節の終わり（次の大きな見出し）
_RP_TRANSACTION_RE = re.compile(r"\b(?:paid|payments?|revenues?|purchas\w+|leases?|leased|rent|loans?|invest\w*|fees?|expenses?|incurred|sold|sale|services?|agreement|aircraft|private placement|"
                                r"reimburs\w+|subscri\w+|warrants?|notes?)\b", re.I)
_RP_NOT_TRANSACTION_RE = re.compile(r"\b(?:salary|bonus(?:es)?|incentive|RSUs?|PSUs?|equity award|stock award|annual base|severance|retention|TSR|total shareholder|growth|free cash flow|"
                                    r"market capitalization|net income|target|performance|grant date|record revenue)\b", re.I)
_RP_TOC_RE = re.compile(r"\s*\d{1,3}\s*\n")               # 目次の行（見出しの次の行がページ番号）
_AMOUNT_RE = re.compile(r"\$\s?\d[\d,.]*(?:\s?(?:million|billion|thousand)\b|\s?[MBK]\b)?", re.I)
_RP_THRESHOLD_RE = re.compile(r"\$\s?120,000|exceed(?:s|ed)?\s+\$|in excess of \$|more than \$|greater than \$|threshold", re.I)
_RP_NONE_RE = re.compile(r"\b(?:there were no|there have been no|there are no|no such|were not a party|has not been a party|have not been a party|did not (?:have|enter))\b[^.]{0,120}transactions?", re.I)
_KIN_RE = re.compile(r"\b(?:brother|sister|sibling|son|daughter|spouse|wife|husband|father|mother|son-in-law|daughter-in-law|brother-in-law|sister-in-law|cousin|nephew|niece|family member|immediate family)\b", re.I)
_KIN_WORK_RE = re.compile(r"\b(?:employ\w*|salary|compensation|consult\w*|serves? as|works? (?:as|for)|paid|received|advis\w+|commissions?|member of|engaged|retained)\b", re.I)
_KIN_DEFINITION_RE = re.compile(r"\b(?:means|includes?|including any|any child, stepchild|as defined|policy|procedures?)\b", re.I)
_KIN_NEGATIVE_RE = re.compile(r"\bno family relationships?\b|\bnot related\b|\bnone of (?:our|the)[^.]{0,80}(?:related|family)", re.I)
_KIN_RELATION_RE = re.compile(r"\b(?:is|was)\s+(?:the\s+)?(?:\w+\s+){0,3}(?:brother|sister|son|daughter|spouse|wife|husband|father|mother|cousin|nephew|niece|son-in-law|brother-in-law|sister-in-law|daughter-in-law)\b"
                              r"|\b(?:brother|sister|son|daughter|spouse|wife|husband|father|mother|cousin|nephew|niece)\s+of\b|family relationship", re.I)
_KIN_OF_INSIDER_RE = re.compile(r"\b(?:brother|sister|son|daughter|spouse|wife|husband|father|mother|cousin|nephew|niece|(?:brother|sister|son|daughter|father|mother)-in-law)\s+of\s+"
                                r"[^.;]{0,60}?(?:director|officer|CEO|CFO|President|Chair\w*|founder|executive|Board|member of our)", re.I)
_CONTROLLED_RE = re.compile(r"(?:\b(?:are|is|qualif\w+ as|considered|deemed)\s+(?:a\s+)?[\"“”']?controlled company|\bas a controlled company)", re.I)
_CONTROLLED_NOT_RE = re.compile(r"\bnot\s+(?:currently\s+)?(?:a\s+|considered\s+a\s+|deemed\s+a\s+)?[\"“”']?controlled company|\bno longer\b[^.]{0,40}controlled company"
                                r"|\bwould\s+(?:cease|become|qualify)|\bmay\s+(?:become|be)\b[^.]{0,30}controlled company|\bif\b[^.]{0,60}controlled company|\bcould\b|\bnot rely|\bno reliance", re.I)
_VOTES_RE = re.compile(r"\b(ten|10|twenty|20|fifteen|15|five|5|three|3|two|2|\d+)\s+votes?\s+per\s+share", re.I)
_VOTES_WORD = {"two": 2, "three": 3, "five": 5, "ten": 10, "fifteen": 15, "twenty": 20}
_VOTING_PCT_RE = re.compile(r"(\d{1,3}(?:\.\d+)?)\s?%\s+of\s+(?:the\s+|our\s+)?(?:total\s+|combined\s+|aggregate\s+|outstanding\s+)?(?:voting power|votes|voting rights)(?!\s+of\s+(?!Class|Series|Common|Capital|Our)[A-Z])", re.I)
_VOTING_OWN_RE = re.compile(r"\b(?:beneficially own|holds?|held|represent\w*|control\w*|entitled to|account\w* for|hold(?:ing)?)\b", re.I)
_VOTING_QUORUM_RE = re.compile(r"\b(?:quorum|required|approval|approve|vote required|majority of the votes cast|proposal|broker|abstention)\b", re.I)


def _vote_multiple(s: str) -> int:
    best = 1
    for m in _VOTES_RE.finditer(s):
        w = m.group(1).lower()
        n = _VOTES_WORD.get(w) or (int(w) if w.isdigit() else 1)
        best = max(best, n)
    return best


def _rp_windows(text: str) -> List[str]:
    out = []
    for m in _RP_HEAD_RE.finditer(text):
        if _RP_TOC_RE.match(text[m.end():m.end() + 300]):
            continue
        end = _RP_END_RE.search(text, m.end() + 200, m.start() + PROXY_WINDOW_CHARS)
        out.append(text[m.start():end.start() if end else m.start() + PROXY_WINDOW_CHARS])
    return out


def _related_party(text: str) -> Optional[Dict[str, Any]]:
    seen, hits, none_stmt = set(), [], False
    for win in _rp_windows(text):
        for s in sentences(win):
            if _RP_NONE_RE.search(s):
                none_stmt = True
            if (len(s) < 700 and _AMOUNT_RE.search(s) and _RP_TRANSACTION_RE.search(s) and not _RP_NOT_TRANSACTION_RE.search(s)
                    and not _RP_THRESHOLD_RE.search(s) and s[:60] not in seen):
                seen.add(s[:60])
                hits.append(s)
    if hits:
        return {"state": "disclosed", "marked": True, "count": len(hits), "evidence": hits}
    if none_stmt:
        return {"state": "none_stated", "marked": False, "count": 0, "evidence": []}
    return None


def _family(text: str) -> Optional[Dict[str, Any]]:
    seen, hits = set(), []
    pool = [s for win in _rp_windows(text) for s in sentences(win)]
    pool += [s for s in sentences(text) if _KIN_OF_INSIDER_RE.search(s)]
    for s in pool:
        if len(s) > 700 or s[:60] in seen or _KIN_NEGATIVE_RE.search(s) or _KIN_DEFINITION_RE.search(s):
            continue
        if _KIN_RE.search(s) and _KIN_WORK_RE.search(s) and _KIN_RELATION_RE.search(s):
            seen.add(s[:60])
            hits.append(s)
    return {"state": "disclosed", "marked": True, "count": len(hits), "evidence": hits} if hits else None


def _voting_control(text: str) -> Optional[Dict[str, Any]]:
    sents = sentences(text)
    controlled = [s for s in sents if _CONTROLLED_RE.search(s) and not _CONTROLLED_NOT_RE.search(s) and len(s) < 700]
    multi = [s for s in sents if _vote_multiple(s) > 1 and re.search(r"\bclass\b|\bshares?\b", s, re.I) and len(s) < 700]
    pcts = []
    for s in sents:
        if len(s) > 700 or _VOTING_QUORUM_RE.search(s) or not _VOTING_OWN_RE.search(s):
            continue
        vals = [float(m.group(1)) for m in _VOTING_PCT_RE.finditer(s)]
        if vals and max(vals) <= 100:
            pcts.append((max(vals), s))
    top = max((p for p, _ in pcts), default=0.0)
    if controlled or top >= 50:
        state, ev = "controlled", controlled + [s for p, s in pcts if p >= 50]
    elif top >= 30:
        state, ev = "concentrated", [s for p, s in pcts if p >= 30]
    elif multi:
        state, ev = "dual_class", multi
    else:
        return None
    return {"state": state, "marked": True, "top_voting_pct": top or None, "evidence": ev}


def marks_for_proxy(record: Dict[str, Any]) -> List[Dict[str, Any]]:
    """保存した DEF 14A 1本の印（関連当事者の取引・親族・議決権の集中）。本文が取れていなければ何も作らない。"""
    sec = (record.get("sections") or {}).get("proxy") or {}
    if sec.get("status") not in ("ok", "truncated") or not sec.get("text"):
        return []
    text = sec["text"]
    found = {"related_party": _related_party(text), "family": _family(text), "voting_control": _voting_control(text)}
    clip = {"related_party": _AMOUNT_RE, "family": _KIN_RE, "voting_control": _VOTING_PCT_RE}
    out = []
    for kind in PROXY_KINDS:
        m = found[kind]
        if not m:
            continue
        m = dict(m)
        m["evidence"] = [_clip(s, clip[kind]) for s in m["evidence"][:EVIDENCE_MAX]]
        out.append({"kind": kind, "period": record["period"], "form": record["form"], "accession": record["accession"],
                    "filing_date": record["filing_date"], **m})
    return out


# --- リスク要因の見出しの変化・MD&A の流動性の文（[[EXPECTATIONS-INVESTING-EPIC-1]] ③ 案A、2026-12-18。AI なし・規則だけ） ---
# 見出し = リスク要因の節の中の、1行で終わる題名の文（70〜320字、「may・could・adversely」などを含む）。前の同じ種類の書類（10-K は前の 10-K、
# 10-Q は前の 10-Q）と比べて、新しく出た・消えた見出しを原文で残す。10-Q のリスク要因は変更点だけの会社が多い。誤り・取りこぼしがある（参考表示）
CHANGE_TITLE_MIN, CHANGE_TITLE_MAX = 70, 320
CHANGES_KEEP = 15            # 新しい・消えた見出しを何件まで原文で残すか（件数は全部数える）
LIQUIDITY_KEEP = 10
LIQUIDITY_MIN_SECTION_CHARS = 10000      # これ未満のリスク要因の節は「節が取れていない」とみなして比べない
_TITLE_RE = re.compile(r"(?i)\b(?:may|could|would|adversely|harm|fail\w*|unable|depend\w*|subject to|loss|difficult\w*|substantial|significant)\b")
_TITLE_NOISE_RE = re.compile(r"(?i)item 1a|table of contents")
_LIQUIDITY_RE = re.compile(r"(?i)liquidity|going concern|substantial doubt|credit facility|term loan|convertible|sufficient to (?:fund|meet)|net loss|capital expenditures|at-the-market|cash and cash equivalents")
_REFER_RE = re.compile(r"(?i)\s*(?:refer to|see)\b")     # 「Refer to Part II, Item 7 ...」は参照であって流動性の文でない
_LIQUIDITY_HEAD_RE = re.compile(r"(?i)liquidity\s+and\s+capital\s+resources")


def _title_key(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())[:80]


def risk_titles(text: str) -> List[str]:
    """リスク要因の節の本文から、見出し（題名の1行）を順に取る。重複は除く。"""
    seen, out = set(), []
    for line in (x.strip() for x in (text or "").split("\n")):
        if CHANGE_TITLE_MIN <= len(line) <= CHANGE_TITLE_MAX and line[-1] in ".”\"" and line[0].isupper() and _TITLE_RE.search(line) and not _TITLE_NOISE_RE.search(line):
            k = _title_key(line)
            if k not in seen:
                seen.add(k)
                out.append(line)
    return out


def _flat(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def _same_title(key: str, prior_keys: List[str]) -> bool:
    return any(key == k or difflib.SequenceMatcher(None, key, k, autojunk=False).ratio() >= 0.9 for k in prior_keys)


def risk_factor_changes(cur: Dict[str, Any], prior: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """cur の書類のリスク要因の見出しを、prior（前の同じ種類の書類）と比べる。比べられなければ None。"""
    if not prior:
        return None
    sections = [(r.get("sections") or {}).get("risk_factors") or {} for r in (cur, prior)]
    if any(s.get("status") not in ("ok", "truncated") or (s.get("chars") or 0) < LIQUIDITY_MIN_SECTION_CHARS for s in sections):
        return None
    cur_t, prior_t = risk_titles(sections[0]["text"]), risk_titles(sections[1]["text"])
    ck, pk = [_title_key(x) for x in cur_t], [_title_key(x) for x in prior_t]
    cur_flat, prior_flat = _flat(sections[0]["text"]), _flat(sections[1]["text"])
    # 相手の書類の本文に同じ文があれば、見出しとして拾えなかっただけ（改行の分かれ方・書式の違い）なので「新しい」「消えた」にしない
    new = [t for t, k in zip(cur_t, ck) if not _same_title(k, pk) and _flat(t)[:70] not in prior_flat]
    removed = [t for t, k in zip(prior_t, pk) if not _same_title(k, ck) and _flat(t)[:70] not in cur_flat]
    return {"period": cur["period"], "form": cur["form"], "accession": cur["accession"], "filing_date": cur["filing_date"],
            "vs_period": prior["period"], "vs_accession": prior["accession"],
            "titles": len(cur_t), "vs_titles": len(prior_t), "new_count": len(new), "removed_count": len(removed),
            "new": [_clip(t, _TITLE_RE) for t in new[:CHANGES_KEEP]], "removed": [_clip(t, _TITLE_RE) for t in removed[:CHANGES_KEEP]]}


def liquidity_sentences(record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """MD&A の流動性の文（現金・債務・転換社債・ATM・疑義の語と数字のある文）。「Liquidity and Capital Resources」の見出しがあればその後から。"""
    sec = (record.get("sections") or {}).get("mda") or {}
    if sec.get("status") not in ("ok", "truncated") or not sec.get("text"):
        return None
    text = sec["text"]
    heads = [m.start() for m in _LIQUIDITY_HEAD_RE.finditer(text)]
    # 目次・参照でなく本文の見出し（後ろに十分な文がある最後の見出し）から読む
    start = next((h for h in reversed(heads) if len(text) - h > 1500), 0)
    hits = [s for s in sentences(text[start:start + 60000]) if _LIQUIDITY_RE.search(s) and re.search(r"\d", s) and len(s) < 400 and not _REFER_RE.match(s)]
    return {"period": record["period"], "form": record["form"], "accession": record["accession"], "filing_date": record["filing_date"],
            "count": len(hits), "sentences": [_clip(s, _LIQUIDITY_RE) for s in hits[:LIQUIDITY_KEEP]]}


def _evidence_rank(kind: str, s: str) -> int:
    """印の原文として読みやすい順（大きいほど先）。弱点・疑義・枠そのものを述べた文を、語が出てくるだけの文より先にする。"""
    if kind == "material_weakness":
        return 3 if re.search(r"(?i)\b(?:identified|concluded|determined|reported|disclosed)\b[^.]{0,100}material weakness", s) else (2 if _MW_ACTUAL_RE.search(s) else 1)
    if kind == "going_concern":
        return 3 if re.search(r"(?i)going concern|ability to continue", s) else 1
    if kind == "atm":
        return 3 if re.search(r"\$\s?\d", s) and re.search(r"(?i)aggregate offering price|remaining|sold|available", s) else (2 if re.search(r"\$\s?\d", s) else 1)
    return 1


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
        ranked = sorted(m["evidence"], key=lambda s: (-_evidence_rank(kind, s), len(s)))      # 同点は短い文を先に（長い文は無関係な前置きを含む）
        m["evidence"] = [_clip(s, _CLIP_BY_KIND[kind]) for s in ranked[:EVIDENCE_MAX]]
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
    proxies = sorted((r for r in records if r and r["form"] == store.PROXY_FORM), key=lambda r: r["filing_date"], reverse=True)
    proxy = None
    if proxies:
        pm = marks_for_proxy(proxies[0])
        proxy = {"period": proxies[0]["period"], "accession": proxies[0]["accession"], "filing_date": proxies[0]["filing_date"],
                 "latest": {k: next((m["state"] for m in pm if m["kind"] == k), "none") for k in PROXY_KINDS}, "marks": pm}
    changes: Dict[str, Any] = {}
    for form in store.PERIODIC_FORMS:           # 前の同じ種類の書類と比べる（10-K は前の 10-K、10-Q は前の 10-Q）
        same = [r for r in periodic if r["form"] == form]
        if same:
            changes[form] = risk_factor_changes(same[0], same[1] if len(same) > 1 else None)
    liquidity = liquidity_sentences(periodic[0]) if periodic else None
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
        "proxy": proxy,
        "risk_factor_changes": changes,
        "liquidity": liquidity,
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
