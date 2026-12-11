"""XBRL の instance（提出の本体。`*_htm.xml`）を読む部品（[[SEC-JOINT-FILING-PARENT-FACTS-1]]・[[SEC-COVER-MULTI-CLASS-STALE-1]] 案②）。

companyfacts は、(a) 合同の提出（親と子会社）の事実を片方の CIK にしか載せないことがあり（CEG の9月期）、
(b) 次元つき（種類株の別）の表紙の値を載せない（SOUN・ASTS・PLTR ほか）。どちらも提出の instance を直接読めば取れる。

- 銘柄を直書きしない。入力は CIK と accn だけ。SEC へのアクセスは `common.external_api.sec_get`（毎秒10件以下）
- `entity_facts`: その CIK の、次元の無い context の事実だけを companyfacts と同じ形の行にする（子会社・セグメント・種類株は入れない）
- `cover_by_class`: `dei:EntityCommonStockSharesOutstanding` を種類株の別ごとに返す
- `missing_accns`: submissions にあって companyfacts に無い 10-K・10-Q の accn
- `merge_entity_facts`: companyfacts の dict へ足す（companyfacts にその accn が入ったら足さない）
"""
import datetime as dt
import json
import os
import re
import xml.etree.ElementTree as ET
from typing import Any, Dict, Iterable, List, Optional

_NS_XBRLI = "http://www.xbrl.org/2003/instance"
_NS_XBRLDI = "http://xbrl.org/2006/xbrldi"
_FORMS = ("10-K", "10-K/A", "10-Q", "10-Q/A")
_SKIP_SUFFIX = ("_cal.xml", "_def.xml", "_lab.xml", "_pre.xml")
COVER_TAG = "EntityCommonStockSharesOutstanding"


def _taxonomy(uri: str) -> Optional[str]:
    if "/us-gaap/" in uri:
        return "us-gaap"
    if "/dei/" in uri:
        return "dei"
    return None


def instance_name(index_items: Iterable[Dict[str, Any]]) -> Optional[str]:
    """index.json の item 一覧から instance のファイル名（`*_htm.xml`、無ければ線形の `.xml`）。"""
    names = [it.get("name", "") for it in index_items]
    for n in names:
        if n.endswith("_htm.xml"):
            return n
    for n in names:
        if n.endswith(".xml") and not n.endswith(_SKIP_SUFFIX) and not n.lower().startswith(("filingsummary", "metalinks")):
            return n
    return None


def fetch_instance(cik: Any, accn: str) -> bytes:
    """accn の instance の XML をそのまま取る（SEC へ 2 回: index.json と本体）。"""
    from common.external_api import sec_get
    c = int(cik)
    base = f"https://www.sec.gov/Archives/edgar/data/{c}/{accn.replace('-', '')}"
    idx = sec_get(f"{base}/index.json", "instance index", expect_json=True).json()
    name = instance_name(idx.get("directory", {}).get("item", []))
    if not name:
        raise RuntimeError(f"{accn}: instance が見つからない")
    return sec_get(f"{base}/{name}", f"instance {accn}").content


def parse_instance(xml: bytes) -> Dict[str, Any]:
    """{"contexts": {id: {cik, dims: {axis: member}, start, end, instant}}, "facts": [{taxonomy, tag, ctx, unit, val}]}"""
    root = ET.fromstring(xml)
    ctxs: Dict[str, Dict[str, Any]] = {}
    for c in root.findall(f"{{{_NS_XBRLI}}}context"):
        ent = c.find(f"{{{_NS_XBRLI}}}entity")
        ident = ent.find(f"{{{_NS_XBRLI}}}identifier").text.strip()
        dims = {m.get("dimension"): (m.text or "").strip() for m in ent.iter(f"{{{_NS_XBRLDI}}}explicitMember")}
        for m in ent.iter(f"{{{_NS_XBRLDI}}}typedMember"):
            dims[m.get("dimension")] = "typed"
        for m in c.iter(f"{{{_NS_XBRLDI}}}explicitMember"):      # 次元は segment にも scenario にも入りうる
            dims.setdefault(m.get("dimension"), (m.text or "").strip())
        per = c.find(f"{{{_NS_XBRLI}}}period")
        inst = per.find(f"{{{_NS_XBRLI}}}instant")
        ctxs[c.get("id")] = {
            "cik": ident.lstrip("0"), "dims": dims,
            "instant": inst.text if inst is not None else None,
            "start": None if inst is not None else per.find(f"{{{_NS_XBRLI}}}startDate").text,
            "end": None if inst is not None else per.find(f"{{{_NS_XBRLI}}}endDate").text,
        }
    facts: List[Dict[str, Any]] = []
    for e in root:
        ref = e.get("contextRef")
        if ref is None or ref not in ctxs or not e.text:
            continue
        m = re.match(r"\{(.+)\}(.+)", e.tag)
        tax = _taxonomy(m.group(1)) if m else None
        if not tax:
            continue
        facts.append({"taxonomy": tax, "tag": m.group(2), "ctx": ref, "unit": e.get("unitRef"), "text": e.text.strip()})
    return {"contexts": ctxs, "facts": facts}


def _num(text: str) -> Optional[float]:
    try:
        return float(text)
    except ValueError:
        return None


def entity_facts(inst: Dict[str, Any], cik: Any) -> List[Dict[str, Any]]:
    """その CIK の、次元の無い context の数値の事実。companyfacts の行（tag・taxonomy・unit・start・end・val）。"""
    want = str(int(cik))
    out = []
    for f in inst["facts"]:
        c = inst["contexts"][f["ctx"]]
        if c["cik"] != want or c["dims"]:
            continue
        v = _num(f["text"])
        if v is None or not f["unit"]:
            continue
        unit = {"usd": "USD", "shares": "shares"}.get(f["unit"].lower(), f["unit"])
        row = {"taxonomy": f["taxonomy"], "tag": f["tag"], "unit": unit, "val": int(v) if v == int(v) else v}
        if c["instant"]:
            row["end"] = c["instant"]
        else:
            row["start"], row["end"] = c["start"], c["end"]
        out.append(row)
    return out


def document_info(inst: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """表紙の dei（DocumentFiscalYearFocus・DocumentFiscalPeriodFocus・DocumentType・DocumentPeriodEndDate）"""
    info: Dict[str, Optional[str]] = {}
    for f in inst["facts"]:
        if f["taxonomy"] == "dei" and f["tag"] in ("DocumentFiscalYearFocus", "DocumentFiscalPeriodFocus",
                                                    "DocumentType", "DocumentPeriodEndDate"):
            info.setdefault(f["tag"], f["text"])
    return info


def cover_by_class(inst: Dict[str, Any], cik: Any = None) -> Dict[str, Any]:
    """表紙の発行済（dei:EntityCommonStockSharesOutstanding）を種類株ごとに。
    戻り値: {"date": 表紙の日付, "classes": {member: 株数}, "nodim": 次元の無い値, "total": 合計（次元があれば種類株の和、無ければ nodim）}。
    種類株の軸以外の次元がある context は数えない。cik を渡せば、その CIK の context だけ。"""
    want = str(int(cik)) if cik is not None else None
    classes: Dict[str, float] = {}
    nodim = None
    date = None
    for f in inst["facts"]:
        if f["taxonomy"] != "dei" or f["tag"] != COVER_TAG:
            continue
        c = inst["contexts"][f["ctx"]]
        if want and c["cik"] != want:
            continue
        v = _num(f["text"])
        if v is None:
            continue
        date = c["instant"] or date
        dims = c["dims"]
        if not dims:
            nodim = v
        elif len(dims) == 1 and "ClassOfStockAxis" in next(iter(dims)):
            classes[next(iter(dims.values()))] = v
    classes = _drop_combined(classes)
    total = sum(classes.values()) if classes else nodim
    return {"date": date, "classes": classes, "nodim": nodim, "total": total}


def _drop_combined(classes: Dict[str, float]) -> Dict[str, float]:
    """「A と B の合計」の member（ZETA の CommonClassAAndCommonClassB）は、他の member の和と同じなら外す（二重に数えない）。"""
    nz = {k: v for k, v in classes.items() if v}
    for k, v in sorted(nz.items(), key=lambda kv: -kv[1]):
        others = [x for kk, x in nz.items() if kk != k]
        if len(others) >= 2 and abs(sum(others) - v) < 0.5:
            return {kk: vv for kk, vv in classes.items() if kk != k}
    return classes


def companyfacts_accns(cf: Dict[str, Any]) -> set:
    out = set()
    for tax in (cf.get("facts") or {}).values():
        for concept in tax.values():
            for rows in concept.get("units", {}).values():
                out.update(r.get("accn") for r in rows if r.get("accn"))
    return out


def missing_accns(submissions_recent: Dict[str, List[Any]], cf: Dict[str, Any]) -> List[Dict[str, str]]:
    """submissions（filings.recent）にあって companyfacts に無い 10-K・10-Q（新しい順）。"""
    have = companyfacts_accns(cf)
    out = []
    for i, form in enumerate(submissions_recent.get("form", [])):
        accn = submissions_recent["accessionNumber"][i]
        if form in _FORMS and accn not in have:
            out.append({"accn": accn, "form": form, "filed": submissions_recent["filingDate"][i],
                        "report_date": submissions_recent["reportDate"][i]})
    return out


def merge_entity_facts(cf: Dict[str, Any], rows: List[Dict[str, Any]], *, accn: str, form: str, filed: str,
                       fy: Any = None, fp: Optional[str] = None) -> int:
    """instance 由来の行を companyfacts の dict に足す（us-gaap・dei だけ）。その accn が既にあれば足さない。戻り値は足した行数。"""
    if accn in companyfacts_accns(cf):
        return 0
    n = 0
    for r in rows:
        concept = cf.setdefault("facts", {}).setdefault(r["taxonomy"], {}).setdefault(r["tag"], {"units": {}})
        entry = {k: r[k] for k in ("start", "end", "val") if k in r}
        entry.update(accn=accn, fy=fy, fp=fp, form=form, filed=filed, source="instance")
        concept.setdefault("units", {}).setdefault(r["unit"], []).append(entry)
        n += 1
    return n


def add_missing_filings(cik: Any, cf: Dict[str, Any], submissions_recent: Dict[str, List[Any]]) -> List[Dict[str, Any]]:
    """companyfacts に無い提出の instance を読み、その CIK の次元の無い事実を cf に足す。足した提出の一覧（accn・form・行数）を返す。"""
    done = []
    for m in missing_accns(submissions_recent, cf):
        inst = parse_instance(fetch_instance(cik, m["accn"]))
        rows = entity_facts(inst, cik)
        if not rows:
            continue
        info = document_info(inst)
        fp = info.get("DocumentFiscalPeriodFocus")
        n = merge_entity_facts(cf, rows, accn=m["accn"], form=m["form"], filed=m["filed"],
                               fy=int(info["DocumentFiscalYearFocus"]) if info.get("DocumentFiscalYearFocus", "").isdigit() else None,
                               fp=fp)
        done.append({"accn": m["accn"], "form": m["form"], "rows": n})
    return done


# ── 保存（銘柄のフォルダの instance_facts.json。accn ごと。companyfacts を取り直すたびに instance を読み直さないため） ──
SIDECAR = "instance_facts.json"
GAP_MIN_AGE_DAYS = 7        # 提出から7日たっても companyfacts に無いものだけ「入らない提出」とみなす（通常は1〜2日で入る）
COVER_FILINGS = 4           # 種類株の表紙は直近この件数の 10-K・10-Q を見る（前の表紙 c0 に足りる）


def _load_sidecar(ticker_dir: str) -> Dict[str, Any]:
    p = os.path.join(ticker_dir, SIDECAR)
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    return {}


def _cover_accns(cf: Dict[str, Any]) -> set:
    rows = ((cf.get("facts") or {}).get("dei") or {}).get(COVER_TAG, {}).get("units", {}).get("shares", [])
    return {r.get("accn") for r in rows}


def _latest_filed(cf: Dict[str, Any]) -> str:
    best = ""
    for tag in ("Revenues", "NetIncomeLoss", "Assets", "RevenueFromContractWithCustomerExcludingAssessedTax"):
        for r in ((cf.get("facts") or {}).get("us-gaap") or {}).get(tag, {}).get("units", {}).get("USD", []):
            if r.get("form") in _FORMS:
                best = max(best, r.get("filed", ""))
    return best


def augment_company_facts(cik: Any, cf: Dict[str, Any], submissions_recent: Dict[str, List[Any]], ticker_dir: str,
                          today: Optional[dt.date] = None, fetch=fetch_instance, gap: bool = True) -> Dict[str, Any]:
    """companyfacts（cf）に instance 由来の行を足す。足すのは次の2つだけ:
    (a) 合同の提出などで companyfacts に入らない提出（submissions にあり、cf の最新の提出日より新しく、提出から7日以上）の、
        その CIK の次元の無い事実
    (b) 種類株の銘柄（instance の表紙が種類株ごと）の表紙の合計（cf に表紙の行が無い提出だけ）
    読んだ instance は ticker_dir/instance_facts.json に accn ごとに残し、次からは SEC を呼ばない。cf はその場で書き換える。
    戻り値: {"gap": [足した accn…], "cover": [足した accn…], "fetched": 読んだ instance の数}"""
    today = today or dt.date.today()
    side = _load_sidecar(ticker_dir)
    fetched = 0
    gap_accns = []
    latest = _latest_filed(cf)
    for m in (missing_accns(submissions_recent, cf) if gap else []):
        if m["filed"] <= latest or (today - dt.date.fromisoformat(m["filed"])).days < GAP_MIN_AGE_DAYS:
            continue
        gap_accns.append(m)
    have_cover = _cover_accns(cf)
    cover_targets = []
    for i, form in enumerate(submissions_recent.get("form", [])):
        if form in ("10-K", "10-Q") and len(cover_targets) < COVER_FILINGS:
            accn = submissions_recent["accessionNumber"][i]
            cover_targets.append({"accn": accn, "form": form, "filed": submissions_recent["filingDate"][i]})
    for m in gap_accns + [c for c in cover_targets if c["accn"] not in have_cover]:
        a = m["accn"]
        if a in side and ("rows" in side[a] or m not in gap_accns):
            continue
        inst = parse_instance(fetch(cik, a))
        info = document_info(inst)
        fy = info.get("DocumentFiscalYearFocus", "")
        side[a] = {"form": m["form"], "filed": m["filed"], "fp": info.get("DocumentFiscalPeriodFocus"),
                   "fy": int(fy) if fy.isdigit() else None,
                   "cover": cover_by_class(inst, cik)}
        if m in gap_accns:
            side[a]["rows"] = entity_facts(inst, cik)
        fetched += 1
    if fetched:
        os.makedirs(ticker_dir, exist_ok=True)
        with open(os.path.join(ticker_dir, SIDECAR), "w", encoding="utf-8") as f:
            json.dump(side, f, ensure_ascii=False, indent=1, sort_keys=True)
    out = {"gap": [], "cover": [], "fetched": fetched}
    for a, e in side.items():
        if gap and e.get("rows") and merge_entity_facts(cf, e["rows"], accn=a, form=e["form"], filed=e["filed"], fy=e.get("fy"), fp=e.get("fp")):
            out["gap"].append(a)
    have_cover = _cover_accns(cf)
    for a, e in side.items():
        c = e.get("cover") or {}
        if c.get("classes") and c.get("total") and c.get("date") and a not in have_cover:
            cf.setdefault("facts", {}).setdefault("dei", {}).setdefault(COVER_TAG, {"units": {}}).setdefault("units", {}).setdefault("shares", []).append(
                {"end": c["date"], "val": int(c["total"]), "accn": a, "fy": e.get("fy"), "fp": e.get("fp"), "form": e["form"],
                 "filed": e["filed"], "source": "instance_classes",
                 "classes": [int(v) for v in c["classes"].values() if v]})
            out["cover"].append(a)
    return out
