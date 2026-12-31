"""
common/sec_data/custody_money.py
株主のお金ではない資金の増減を、FCF の点から除く規則（[[TANUKI-FCF-CUSTODY-MONEY-1]]、2026-12-29 Koichi 決定）。
経緯と試算は docs/architecture/FCF_CUSTODY_MONEY_STEP0.md。銘柄名の分岐・手書きの値は持たない。

決まり（この1か所）:
  - 除く: 貸出（投資CFの貸出の行。選び方は premise_marks.loan_lines と同じ）と、預り金・加盟店への未払金
    （営業CFの行。表示名かタグ名で決める）。同じ点に両方あって向きが同じなら大きいほうだけを引く（同じお金を2回引かない）
  - 資産側の対（決済の未収金など）は、負債側の行がある申告で差し引く。一度でも対と判定したタグが別の申告で
    対と分からない名前（Receivables など）なら「束ねられた対」。同じ期間は、分かれている申告の値を使う
  - 対を分けられない点は預り金を引かず、貸出だけを引く（印を付ける）
  - 値を変えず印だけ: 他の項目を束ねた名前の行（"… and other …"）・残高の手がかり（行が無い会社の
    merchant・driver 等への未払金の残高）・保険準備金
  - 取得や判定に失敗した点は引かず、「該当なし」とは扱わずに印を付ける
  - 金融の会社（ROTCE の併記と同じ判定）は対象外（FCF を使わない。呼び出し側が exempt で渡す）

保存: common/sec_data/data/{T}/cf_op/{accn}.json（営業CFの区分のうち、下の規則に当たる行と対の候補の行、残高の手がかりの値だけ）。
取得は SEC Data Update の1銘柄ごと（まだ保存していない申告だけ。通信の失敗は保存せず次の実行で取り直す）。
"""
from __future__ import annotations

import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any, Dict, List, Optional

from . import cf_lines as _cf
from . import premise_marks as _pm

DATA_DIR = _cf.DATA_DIR
MAX_REQUESTS_PER_RUN = 3000

# ━━━ 行の規則 ━━━
_LIAB = re.compile(r"(?i)(funds|amounts?) payable.{0,40}(customer|client|merchant|card transaction)"
                   r"|(customer|client)s?\b.{0,25}\b(funds?|funding)\b|due to (customer|client|merchant)s?"
                   r"|merchant booking|settlement payable|(payable|due|owed).{0,20}(to|for).{0,10}merchant")
_ASSET = re.compile(r"(?i)funds held at payment processor|funds receivable from payment|settlement receivable"
                    r"|funds held (for|on behalf of)|cards? receivables?|other means of payments?")
# 対の候補（規則に当たらなくても保存する。束ねられた対を見分けるのに使う）
_CANDIDATE = re.compile(r"(?i)receivable|means of payment|processor|settlement|funds")
_INSURANCE = re.compile(r"(?i)insurance reserves?|self[- ]insurance|claims reserves?|unpaid (loss|claim)")
_NOT = re.compile(r"(?i)deferred revenue|unearned|gift card|loyalty|advances? from")
_MIXED = re.compile(r"(?i)\band other\b")
# 顧客に支払う対価（ASC 606）。預り金ではない
_CONSIDERATION_TAG = re.compile(r"ContractWithCustomerPayable")
# 残高の手がかり（貸借対照表・注記のタグ名を語に分けたもの）
_BAL = re.compile(r"(?i)(merchant|driver|shopper|seller|retailer|host|creator)s?\b.{0,30}(payable|liabilit)")
_BAL_NOT = re.compile(r"(?i)contract with customer|deferred|increase|proceeds|payments|text block")


def _words(concept: str) -> str:
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", concept.split(":")[-1])


def classify(line: Dict[str, Any]) -> Optional[str]:
    """営業CFの行の種類: custody（預り金の負債側）・custody_asset（資産側の対）・mixed（他の項目と束ねた行）・
    insurance（保険準備金）・None"""
    if _CONSIDERATION_TAG.search(line["concept"]):
        return None
    labels = [x for x in line.get("labels") or [] if len(x) < 120]
    for text in labels + [_words(line["concept"])]:
        if _NOT.search(text):
            continue
        if _INSURANCE.search(text):
            return "insurance"
        if _ASSET.search(text):
            return "custody_asset"
        if _LIAB.search(text):
            return "mixed" if any(_MIXED.search(x) for x in labels) else "custody"
    return None


# ━━━ 抜き出し・保存 ━━━
def operating_lines(arcs: list) -> List[str]:
    """CF計算書の表を順に平らにし、直前の「…Activities」の合計の次から営業CFの合計までを営業CFの区分とする"""
    kids: Dict[str, list] = {}
    tos = set()
    for f, t, o in arcs:
        kids.setdefault(f, []).append((o, t))
        tos.add(t)
    flat: List[str] = []
    seen = set()

    def walk(n):
        for _o, c in sorted(kids.get(n, []), key=lambda x: x[0]):
            if c is None or c in seen:
                continue
            seen.add(c)
            flat.append(c)
            walk(c)

    for r in [f for f in kids if f not in tos]:
        walk(r)
    tot = [i for i, c in enumerate(flat)
           if re.search(r":NetCashProvidedByUsedInOperatingActivities", c) and not c.endswith("Abstract")]
    if not tot:
        return []
    end = tot[0]
    start = 0
    for i in range(end - 1, -1, -1):
        if re.search(r":(NetCashProvidedByUsedIn\w*Activities|CashProvidedByUsedIn\w*Activities)", flat[i]) \
                and not flat[i].endswith("Abstract"):
            start = i + 1
            break
    return [c for c in flat[start:end + 1] if not c.endswith("Abstract")]


def balance_values(inst: bytes) -> Dict[str, Dict[str, float]]:
    """次元の無い時点の値のうち、残高の手がかりのタグ。{タグ名: {日付: 値}}"""
    root = ET.fromstring(inst)
    ctx = {}
    for c in root.iter(_cf.XBRLI + "context"):
        if c.find(_cf.XBRLI + "entity/" + _cf.XBRLI + "segment") is not None:
            continue
        x = c.find(_cf.XBRLI + "period").findtext(_cf.XBRLI + "instant")
        if x:
            ctx[c.get("id")] = x.strip()
    out: Dict[str, Dict[str, float]] = {}
    for el in root.iter():
        if not isinstance(el.tag, str) or el.get("contextRef") not in ctx:
            continue
        name = el.tag.split("}")[-1]
        words = _words(name)
        if _BAL.search(words) and not _BAL_NOT.search(words):
            try:
                out.setdefault(name, {})[ctx[el.get("contextRef")]] = float(el.text)
            except (TypeError, ValueError):
                continue
    return out


def extract(pre: bytes, inst: bytes, lab: Optional[bytes]) -> Dict[str, Any]:
    tr = _cf.cf_role_tree(pre)
    concepts = operating_lines(tr[1]) if tr else []
    if not concepts:
        return {"status": "no_cf_statement", "reason": "営業CFの区分を特定できない"}
    vals = _cf.instance_values(inst, concepts)
    labels = _cf.label_texts(lab, concepts) if lab else {}
    total = next((c for c in reversed(concepts) if "NetCashProvidedByUsedInOperatingActivities" in c), None)
    lines = [{"concept": c, "labels": labels.get(c, []), "values": vals[c]} for c in concepts]
    return {"status": "ok", "periods": sorted(vals.get(total) or {}),
            "lines": [x for x in lines if classify(x) or _candidate(x)], "balances": balance_values(inst)}


def _candidate(line: Dict[str, Any]) -> bool:
    return any(_CANDIDATE.search(t) for t in (line.get("labels") or []) + [_words(line["concept"])] if len(t) < 120)


def records_dir(ticker: str, data_dir: str = DATA_DIR) -> str:
    return os.path.join(data_dir, ticker.upper(), "cf_op")


def load_records(ticker: str, data_dir: str = DATA_DIR) -> Dict[str, Dict[str, Any]]:
    d = records_dir(ticker, data_dir)
    out: Dict[str, Dict[str, Any]] = {}
    if not os.path.isdir(d):
        return out
    for accn in sorted(n[:-5] for n in os.listdir(d) if n.endswith(".json")):
        with open(os.path.join(d, f"{accn}.json"), encoding="utf-8") as f:
            out[accn] = json.load(f)
    return out


def fetch_filing(cik: int, accn: str, form: str, filed: str, budget) -> Optional[Dict[str, Any]]:
    """1申告を取って記録を返す。通信の失敗・5xxは None（保存しない＝次の実行で取り直す）"""
    base = f"{_cf.SEC_BASE}/Archives/edgar/data/{int(cik)}/{accn.replace('-', '')}"
    head = {"accn": accn, "form": form, "filed": filed}
    r = _cf._get(base + "/index.json", f"cf_op {accn} index", budget, js=True)
    if r.status_code == 404:
        return {**head, "status": "not_found", "reason": "SECが404（申告のディレクトリが無い）"}
    if r.status_code != 200:
        return None
    items = [i["name"] for i in r.json().get("directory", {}).get("item", [])]
    inst_n, pre_n = _cf._pick_files(items)
    if not inst_n or not pre_n:
        return {**head, "status": "no_cf_statement", "reason": "インスタンスか表示の構造（_pre.xml・.xsd）が無い"}
    lab_n = pre_n if pre_n.endswith(".xsd") else next((n for n in items if n.endswith("_lab.xml")), None)
    got: Dict[str, bytes] = {}
    for n in dict.fromkeys(x for x in (inst_n, pre_n, lab_n) if x):
        rr = _cf._get(f"{base}/{n}", f"cf_op {accn} {n}", budget)
        if rr.status_code == 404:
            return {**head, "status": "not_found", "reason": f"SECが404（{n}）"}
        if rr.status_code != 200:
            return None
        got[n] = rr.content
    return {**head, **extract(got[pre_n], got[inst_n], got.get(lab_n))}


def fetch_new_filings(ticker: str, cik: int, company_facts: Dict[str, Any], data_dir: str = DATA_DIR,
                      budget=None) -> Dict[str, int]:
    """まだ保存していない申告だけを取って保存する。戻り値は件数"""
    budget = budget or _cf.Budget(MAX_REQUESTS_PER_RUN)
    have = set(load_records(ticker, data_dir))
    todo = sorted(((a, f, d) for a, (f, d) in _cf.target_filings(company_facts).items() if a not in have),
                  key=lambda x: x[2])
    n = {"new": len(todo), "saved": 0, "retry_later": 0}
    for accn, form, filed in todo:
        try:
            rec = fetch_filing(cik, accn, form, filed, budget)
        except RuntimeError:
            n["retry_later"] += len(todo) - n["saved"] - n["retry_later"]
            break
        except Exception as e:  # noqa: BLE001 — 通信の失敗は次の実行で取り直す
            print(f"   [WARN] cf_op {accn}: {e}")
            rec = None
        if rec is None:
            n["retry_later"] += 1
            continue
        d = records_dir(ticker, data_dir)
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, f"{accn}.json"), "w", encoding="utf-8") as f:
            json.dump(rec, f, ensure_ascii=False, indent=1, sort_keys=True)
        n["saved"] += 1
    return n


# ━━━ 期間の値 ━━━
def _days(key: str) -> int:
    s, e = key.split("~")
    return (date.fromisoformat(e) - date.fromisoformat(s)).days


def _near(a: str, b: str, tol: int = 10) -> bool:
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days) <= tol


def _filing_values(rec: Dict[str, Any]) -> Dict[str, Dict[str, float]]:
    """1申告の {種類: {期間: FCFから引く向きの額}}。資産側の対（custody_asset）は、同じ申告に負債側の行があるときだけ返す"""
    kinds = [(classify(x), x) for x in rec.get("lines") or []]
    paired = any(k in ("custody", "mixed") for k, _ in kinds)
    out: Dict[str, Dict[str, float]] = {}
    for k, x in kinds:
        if not k or (k == "custody_asset" and not paired):
            continue
        for p, v in x["values"].items():
            d = out.setdefault(k, {})
            d[p] = d.get(p, 0.0) + v
    return out


def custody_periods(records: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """{種類: {期間: 値 or None（その期間を載せた最新の申告に行が無い）}, "unsplit": 対を分けられない期間の集合}。
    custody・mixed は資産側の対を差し引いた後の額。対の額は、分かれて載っている申告のうち最新のものを使う"""
    out: Dict[str, Dict[str, Optional[float]]] = {"custody": {}, "mixed": {}, "insurance": {}}
    asset: Dict[str, float] = {}
    ordered = sorted(records.values(), key=lambda r: r.get("filed", ""))
    for rec in ordered:
        if rec.get("status") != "ok":
            continue
        vals = _filing_values(rec)
        periods = set(rec.get("periods") or [])
        for v in vals.values():
            periods |= set(v)
        for k in out:
            for p in periods:   # その申告に行があれば、値の無い期間（空欄）は0。行そのものが無ければ None
                out[k][p] = vals[k].get(p, 0.0) if k in vals else None
        if "custody_asset" in vals:
            for p in periods:
                asset[p] = vals["custody_asset"].get(p, 0.0)
    unsplit = set()
    if asset:   # 資産側の対がある会社だけ
        for k in ("custody", "mixed"):
            for p, v in out[k].items():
                if v is None:
                    continue
                if p in asset:
                    out[k][p] = v - asset[p]
                elif v:
                    unsplit.add(p)   # 束ねられた（対と分からない名前になった・行が無くなった）期間
    return {**out, "unsplit": unsplit}


def loan_periods(records: Dict[str, Dict[str, Any]]) -> Dict[str, Optional[float]]:
    """投資CFの貸出の正味の増加（cf_lines の記録から）。{期間: 値 or None（行が無い）}"""
    out: Dict[str, Optional[float]] = {}
    for rec in sorted(records.values(), key=lambda r: r.get("filed", "")):
        if rec.get("status") != "ok":
            continue
        periods: set = set()
        for x in rec.get("lines") or []:
            periods |= set(x["values"])
        cur: Dict[str, float] = {}
        rows = list(_pm.loan_lines(rec))
        for _name, sign, line in rows:
            for p, v in line["values"].items():
                cur[p] = cur.get(p, 0.0) + sign * v
        for p in periods:
            out[p] = cur.get(p, 0.0) if rows else None
    return out


def value_at(periods: Dict[str, Optional[float]], end: str, unsplit: Optional[set] = None):
    """期末 end の直近12か月の値。(値, 状態)。状態は ok／none（行が無い）／unverified（組み立てられない）／
    unsplit（組み立てに使う期間に、対を分けられないものがある）。
    通期の期間があればそれ、無ければ 通期＋当年の累計−前年の累計"""
    def fy_ending(e):
        c = [k for k in periods if 340 <= _days(k) <= 390 and _near(k.split("~")[1], e)]
        return max(c, key=lambda k: k.split("~")[1]) if c else None

    fy = fy_ending(end)
    if fy:
        keys = [(fy, 1)]
    else:
        ytd = [k for k in periods if 75 <= _days(k) < 300 and _near(k.split("~")[1], end)]
        if not ytd:
            return None, "unverified"
        cur = max(ytd, key=_days)
        start = cur.split("~")[0]
        prior_fy = fy_ending(start)
        if not prior_fy:
            return None, "unverified"
        prior_start = prior_fy.split("~")[0]
        prior = [k for k in periods if _near(k.split("~")[0], prior_start) and abs(_days(k) - _days(cur)) <= 14]
        if not prior:
            return None, "unverified"
        keys = [(prior_fy, 1), (cur, 1), (prior[0], -1)]
    if unsplit and any(k in unsplit for k, _ in keys):
        return None, "unsplit"
    parts = [(periods[k], s) for k, s in keys]
    if all(not v for v, _ in parts):   # どの期間にも行が無いか、値が0
        return 0.0, "none"
    if any(v is None for v, _ in parts):
        return None, "unverified"
    return sum(s * v for v, s in parts), "ok"


def combine(a: float, b: float) -> float:
    """貸出 a と預り金 b の引く額。向きが同じなら大きいほう、逆なら両方（打ち消し合う）"""
    if a > 0 and b > 0:
        return max(a, b)
    if a < 0 and b < 0:
        return min(a, b)
    return a + b


def balance_delta(records: Dict[str, Dict[str, Any]], end: str) -> Optional[float]:
    """残高の手がかりの前年差（タグの合計）。無ければ None"""
    bal: Dict[str, Dict[str, float]] = {}
    for rec in sorted(records.values(), key=lambda r: r.get("filed", "")):
        for name, v in (rec.get("balances") or {}).items():
            bal.setdefault(name, {}).update(v)
    total, found = 0.0, False
    for v in bal.values():
        cur = [x for k, x in v.items() if _near(k, end)]
        prev = [x for k, x in v.items() if 355 <= (date.fromisoformat(end) - date.fromisoformat(k)).days <= 375]
        if cur and prev:
            total, found = total + cur[0] - prev[0], True
    return total if found else None


def _annual_end(year, *series) -> Optional[str]:
    """年次の点（会計年度）の期末: その年に終わる通期の期間の期末（disc_ops_ocf と同じ直し方）"""
    ends = [k.split("~")[1] for s in series for k in s if 340 <= _days(k) <= 390 and k.split("~")[1][:4] == str(year)]
    return max(ends) if ends else None


def apply(ticker: str, fcf_list: List[float], fcf_dates: Optional[list], exempt: bool = False,
          data_dir: str = DATA_DIR):
    """FCF の点の一覧から引く。(引いた後の一覧, 内訳 dict か None)。
    fcf_dates は TTM の点なら期末の文字列、年次の点なら会計年度。内訳が None のときは対象外か、当たりも失敗も無い"""
    if exempt or not fcf_list:
        return fcf_list, None
    try:
        ops = load_records(ticker, data_dir)
        inv = _cf.load_records(ticker, data_dir)
        custody = custody_periods(ops)
        loans = loan_periods(inv)
        # CF計算書の行を保存した申告なのに、営業CFの行の記録が無い申告（取得の失敗）
        missing = sorted(a for a, r in inv.items() if r.get("status") == "ok" and ops.get(a, {}).get("status") != "ok")
        unsplit = custody["unsplit"]
        dates = list(fcf_dates or [None] * len(fcf_list))
        out, points = [], []
        for value, d in zip(fcf_list, dates):
            end = d if isinstance(d, str) else (_annual_end(d, loans, custody["custody"], custody["mixed"]) if d is not None else None)
            p = {"date": d, "reported": value, "loan": None, "custody": None, "mixed": None,
                 "insurance": None, "balance_delta": None, "deducted": 0.0, "unverified": [], "unsplit": False}
            if value is None or not end:
                p["unverified"].append("期末の日付が分からない")
            else:
                amounts = {}
                for key, series in (("loan", loans), ("custody", custody["custody"]),
                                    ("mixed", custody["mixed"]), ("insurance", custody["insurance"])):
                    if not any(v is not None for v in series.values()):
                        continue   # どの申告にもその行が無い
                    v, state = value_at(series, end, unsplit if key in ("custody", "mixed") else None)
                    if state == "unsplit":
                        p["unsplit"] = True   # 預り金は引かず、貸出だけを引く
                    elif state == "unverified":
                        p["unverified"].append(key)
                    else:
                        p[key] = amounts[key] = v
                p["deducted"] = combine(amounts.get("loan", 0.0), amounts.get("custody", 0.0))
                if not any(v is not None for v in custody["custody"].values()) \
                        and not any(v is not None for v in custody["mixed"].values()):
                    p["balance_delta"] = balance_delta(ops, end)
            points.append(p)
            out.append(value - p["deducted"] if value is not None else value)
        hit = any(p[k] for p in points for k in ("loan", "custody", "mixed", "insurance", "balance_delta")) \
            or any(p["unverified"] or p["unsplit"] for p in points) or bool(missing) or not ops
        if not hit:
            return out, None
        return out, {"points": points, "missing_filings": missing, "no_records": not ops}
    except Exception as e:  # noqa: BLE001 — 失敗は「該当なし」と扱わず、印を付ける
        return fcf_list, {"points": [], "missing_filings": [], "no_records": False,
                          "error": f"{type(e).__name__}: {e}"}


# ━━━ 印 ━━━
def _m(v: float) -> str:
    return f"${v / 1e6:,.0f}M"


def used_kinds(point: Dict[str, Any]) -> List[str]:
    """その点で実際に引いた種類（combine と同じ決まり）。同じ向きで両方あれば大きいほうだけ（同じ額なら貸出）"""
    loan, custody = point.get("loan") or 0.0, point.get("custody") or 0.0
    if loan * custody > 0:
        return ["loan" if abs(loan) >= abs(custody) else "custody"]
    return [k for k, v in (("loan", loan), ("custody", custody)) if v]


def marks(info: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """apply の内訳から注意の印（premise_marks と同じ形）"""
    if not info:
        return []
    pts = info.get("points") or []
    out: List[Dict[str, Any]] = []
    total = {k: sum(p.get(k) or 0.0 for p in pts) for k in ("loan", "custody", "mixed", "insurance", "balance_delta")}
    latest = pts[0] if pts else {}

    def up(k):   # 直近の点か、使う点の合計が増加
        return (latest.get(k) or 0) > 0 or total[k] > 0
    if any(p.get("deducted") for p in pts):
        used = {k for p in pts for k in used_kinds(p)}
        kinds = [k for k in ("loan", "custody") if k in used]
        parts = [{"loan": "貸出の増加（投資CF）", "custody": "預り金・加盟店への未払金の増加（営業CF）"}[k] for k in kinds]
        now = "と".join({"loan": "貸出の増加", "custody": "預り金の増加"}[k] for k in used_kinds(latest))
        note = f"直近の点は{now} {_m(latest.get('deducted') or 0)}" if now else "直近の点は $0M"
        if len(kinds) > 1:
            note += "。両方ある点は大きいほうだけ"
        label = "・".join({"loan": "貸出", "custody": "預り金"}[k] for k in ("custody", "loan") if k in used)
        out.append({"kind": "custody_excluded", "label": f"{label}を除く", "latest": latest.get("deducted"),
                    "text": f"FCF の点から、{'と'.join(parts)}を除いています（{note}）。株主に配れるお金ではないためです。"})
    if total["mixed"]:
        lean = "理論株価が高めに出ている可能性があります" if total["mixed"] > 0 else "理論株価がずれている可能性があります"
        out.append({"kind": "custody_mixed_row", "latest": latest.get("mixed"),
                    "text": (f"営業CFに、預り金とほかの項目を束ねた行があります（直近の点は {_m(latest.get('mixed') or 0)}）。"
                             f"預り金以外も含む行なので除いていません。{lean}。")})
    cut = [p for p in pts if p.get("unsplit")]
    if cut:
        when = "直近の点を含む" if latest.get("unsplit") else "直近の点を含まない"
        lean = "" if any(p.get("loan") is not None for p in cut) else "理論株価が高めに出ている可能性があります。"
        out.append({"kind": "custody_pair_unsplit", "latest": None,
                    "text": f"{when}{len(cut)}点では、預り金は対になる未収金を分けられないため除いていません。{lean}"})
    if up("balance_delta"):
        out.append({"kind": "custody_balance_clue", "latest": latest.get("balance_delta"),
                    "text": (f"加盟店・配達員などへの未払金の残高が増えています（直近の点の1年で {_m(latest.get('balance_delta') or 0)}）。"
                             "営業CFの行では分けられないため除いていません。理論株価が高めに出ている可能性があります。")})
    if up("insurance"):
        out.append({"kind": "custody_insurance", "latest": latest.get("insurance"),
                    "text": (f"営業CFに保険準備金の増加が含まれます（直近の点は {_m(latest.get('insurance') or 0)}）。"
                             "支払いの時期の差なので除いていません。")})
    failed = info.get("error") or info.get("no_records") or info.get("missing_filings") \
        or any(p.get("unverified") for p in pts)
    if failed:
        why = ("判定でエラーが起きました" if info.get("error") else
               "営業CFの行がまだ取得できていません" if info.get("no_records") else
               f"営業CFの行を取得できていない申告が{len(info['missing_filings'])}本あります" if info.get("missing_filings") else
               f"直近12か月の額を組み立てられない点が{sum(1 for p in pts if p.get('unverified'))}点あります")
        out.append({"kind": "custody_unverified", "latest": None,
                    "text": (f"預り金・貸出を確かめられていない点があります（{why}）。確かめられない分は除いていないため、"
                             "理論株価が高めに出ている可能性があります。")})
    return out
