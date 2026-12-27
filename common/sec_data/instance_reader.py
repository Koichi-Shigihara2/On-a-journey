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

from common.sec_data.retention import QUARTERLY_YEARS

_NS_XBRLI = "http://www.xbrl.org/2003/instance"
_NS_XBRLDI = "http://xbrl.org/2006/xbrldi"
_FORMS = ("10-K", "10-K/A", "10-Q", "10-Q/A")
_SKIP_SUFFIX = ("_cal.xml", "_def.xml", "_lab.xml", "_pre.xml")
COVER_TAG = "EntityCommonStockSharesOutstanding"
UNITS_TAG = "CommonUnitOutstanding"      # Up-C 型の OpCo の持分単位（次元 srt:OwnershipAxis つき。companyfacts には入らない）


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


class InstanceNotFound(RuntimeError):
    """その提出に instance（XBRL の本体）が無い（XBRL 前の提出・XBRL を付けない小さな提出。何度取っても同じ）"""


def fetch_instance(cik: Any, accn: str) -> bytes:
    """accn の instance の XML をそのまま取る（SEC へ 2 回: index.json と本体）。"""
    from common.external_api import sec_get
    c = int(cik)
    base = f"https://www.sec.gov/Archives/edgar/data/{c}/{accn.replace('-', '')}"
    idx = sec_get(f"{base}/index.json", "instance index", expect_json=True).json()
    name = instance_name(idx.get("directory", {}).get("item", []))
    if not name:
        raise InstanceNotFound(f"{accn}: instance が見つからない")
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
    units: Dict[str, float] = {}
    units_date = None
    for f in inst["facts"]:
        if f["taxonomy"] != "us-gaap" or f["tag"] != UNITS_TAG:
            continue
        c = inst["contexts"][f["ctx"]]
        v = _num(f["text"])
        if v is None or (want and c["cik"] != want) or len(c["dims"]) != 1 or "OwnershipAxis" not in next(iter(c["dims"])):
            continue
        if c["instant"] and (units_date is None or c["instant"] >= units_date):
            if c["instant"] != units_date:
                units = {}
            units_date = c["instant"]
            units[next(iter(c["dims"].values()))] = v
    return {"date": date, "classes": classes, "nodim": nodim, "total": total, "units": units, "units_date": units_date}


def _drop_combined(classes: Dict[str, float]) -> Dict[str, float]:
    """「A と B の合計」の member（ZETA の CommonClassAAndCommonClassB）は、他の member の和と同じなら外す（二重に数えない）。"""
    nz = {k: v for k, v in classes.items() if v}
    for k, v in sorted(nz.items(), key=lambda kv: -kv[1]):
        others = [x for kk, x in nz.items() if kk != k]
        if len(others) >= 2 and abs(sum(others) - v) < 0.5:
            return {kk: vv for kk, vv in classes.items() if kk != k}
    return classes


def companyfacts_accns(cf: Dict[str, Any]) -> set:
    """companyfacts に事実が入っている accn。種類株の表紙だけを足した行（source=instance_classes、表紙の合計の1行）は数えない
    （数えると、提出が companyfacts に入る前に表紙だけ足された提出が「入っている」ことになり、本体を読む対象から外れる。
    IOT・DELL の 2026-12-08 の 10-Q。[[INSTANCE-GAP-ANY-AGE-1]]）"""
    out = set()
    for tax in (cf.get("facts") or {}).values():
        for concept in tax.values():
            for rows in concept.get("units", {}).values():
                out.update(r.get("accn") for r in rows if r.get("accn") and r.get("source") != "instance_classes")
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


# ── 保存（銘柄のフォルダの instance_facts.json。accn ごと。companyfacts を取り直すたびに instance を読み直さないため） ──
SIDECAR = "instance_facts.json"
GAP_MIN_AGE_DAYS = 7        # 提出から7日たっても companyfacts に無いものだけ「入らない提出」とみなす（通常は1〜2日で入る）
# 「入らない提出」を読む報告期の範囲＝Layer3の保持期間（四半期の保持年数。retention.py。年次だけの穴は範囲外）。条件は期の窓だけで、銘柄にも提出の新しさにも
# 依らない（以前は「companyfacts の最新の提出日より新しい」ものだけで、後の提出が先に入った穴〈SMTC の 2026-07-26 の 10-Q〉を
# 拾えなかった。[[INSTANCE-GAP-ANY-AGE-1]]、2026-12-12）
# [[LAYER3-RETENTION-ANCHOR-1]]（2026-12-27）: この窓は取得側で今日から数える（Layer3 の保持期間の起点〈銘柄の最新の決算期末〉には替えない）。取った行は instance_facts.json に残り、Layer3 の出力は company_facts だけから作るので日付に依らない
GAP_WINDOW_YEARS = QUARTERLY_YEARS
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


def _in_gap_window(report_date: str, today: dt.date) -> bool:
    """報告期が保持期間（GAP_WINDOW_YEARS）の内か。報告期が空の申告は提出日で見る"""
    if not report_date:
        return False
    try:
        return dt.date.fromisoformat(report_date) >= today - dt.timedelta(days=int(GAP_WINDOW_YEARS * 365.25))
    except ValueError:
        return False


def augment_company_facts(cik: Any, cf: Dict[str, Any], submissions_recent: Dict[str, List[Any]], ticker_dir: str,
                          today: Optional[dt.date] = None, fetch=fetch_instance, gap: bool = True,
                          cover: bool = True) -> Dict[str, Any]:
    """companyfacts（cf）に instance 由来の行を足す。足すのは次の2つだけ:
    (a) companyfacts に入らない提出（合同の提出・SECの取り込みの遅れ・取りこぼし。submissions にあり、報告期が保持期間の内で、
        提出から7日以上）の、その CIK の次元の無い事実。提出の新しさには依らない（[[INSTANCE-GAP-ANY-AGE-1]]）
    (b) 種類株の銘柄（instance の表紙が種類株ごと）の表紙の合計（cf に表紙の行が無い提出だけ）
    読んだ instance は ticker_dir/instance_facts.json に accn ごとに残し、次からは SEC を呼ばない。cf はその場で書き換える。
    戻り値: {"gap": [足した accn…], "cover": [足した accn…], "fetched": 読んだ instance の数}"""
    today = today or dt.date.today()
    side = _load_sidecar(ticker_dir)
    fetched = 0
    gap_accns = []
    for m in (missing_accns(submissions_recent, cf) if gap else []):
        if not _in_gap_window(m.get("report_date") or m["filed"], today) or (today - dt.date.fromisoformat(m["filed"])).days < GAP_MIN_AGE_DAYS:
            continue
        gap_accns.append(m)
    have_cover = _cover_accns(cf)
    cover_targets = []
    for i, form in enumerate(submissions_recent.get("form", []) if cover else []):
        if form in ("10-K", "10-Q") and len(cover_targets) < COVER_FILINGS:
            accn = submissions_recent["accessionNumber"][i]
            cover_targets.append({"accn": accn, "form": form, "filed": submissions_recent["filingDate"][i]})
    for m in gap_accns + [c for c in cover_targets if c["accn"] not in have_cover]:
        a = m["accn"]
        if a in side and ("rows" in side[a] or m not in gap_accns):
            continue
        try:
            inst = parse_instance(fetch(cik, a))
        except InstanceNotFound:
            # instance の無い提出は何度取っても同じ。空の行で控え、次からは SEC を呼ばない（表紙も無い）
            side[a] = {"form": None, "filed": m["filed"], "fp": None, "fy": None, "cover": {}, "rows": [], "no_instance": True}
            fetched += 1
            continue
        except Exception as e:  # noqa: BLE001  一時的な失敗は控えず、ほかの提出は続ける（次の実行でまた試す）
            print(f"   [WARN] instance の取得に失敗（{a}）: {type(e).__name__}: {e}")
            continue
        info = document_info(inst)
        fy = info.get("DocumentFiscalYearFocus", "")
        form = info.get("DocumentType") if info.get("DocumentType") in _FORMS else m["form"]   # 提出の種類は表紙の値を優先（submissions に種類が無い呼び方がある）
        side[a] = {"form": form, "filed": m["filed"], "fp": info.get("DocumentFiscalPeriodFocus"),
                   "fy": int(fy) if fy.isdigit() else None,
                   "cover": cover_by_class(inst, cik)}
        if m in gap_accns:
            side[a]["rows"] = entity_facts(inst, cik)
        fetched += 1
    for c in cover_targets:                                  # 種類株の銘柄で、持分単位（UNITS_TAG）をまだ読んでいない控えは1回だけ読み直す（無ければ空で控える）
        e = side.get(c["accn"])
        if e and (e.get("cover") or {}).get("classes") and "units" not in e["cover"]:
            try:
                cv = cover_by_class(parse_instance(fetch(cik, c["accn"])), cik)
            except Exception as ex:  # noqa: BLE001  一時的な失敗は控えず次の実行でまた試す
                print(f"   [WARN] instance の読み直しに失敗（{c['accn']}）: {type(ex).__name__}: {ex}")
                continue
            e["cover"]["units"], e["cover"]["units_date"] = cv.get("units", {}), cv.get("units_date")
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
    # 持分単位（Up-C 型）の行: 銘柄の最新の控えから、us-gaap の UNITS_TAG の行（member つき）として足す。読み手は common/shares_base.py
    new_u = [(a, e, m, v) for a, e in side.items() for m, v in ((e.get("cover") or {}).get("units") or {}).items() if (e.get("cover") or {}).get("units_date")]
    if new_u:
        rows_u = cf.setdefault("facts", {}).setdefault("us-gaap", {}).setdefault(UNITS_TAG, {"units": {}}).setdefault("units", {}).setdefault("shares", [])
        have_u = {(r.get("accn"), r.get("member")) for r in rows_u}
        for a, e, member, v in new_u:
            if (a, member) not in have_u:
                rows_u.append({"end": e["cover"]["units_date"], "val": int(v), "accn": a, "form": e["form"], "filed": e["filed"], "member": member,
                               "source": "instance_units"})
                out.setdefault("units", []).append(a)
    return out


def submissions_recent_from_payload(accn_to_reportdate: Dict[str, str], accn_to_filingdate: Dict[str, str]) -> Dict[str, List[Any]]:
    """fetcher.fetch_submissions の保存形（accn → 報告期・提出日。10-K・10-Q 系だけ、過去分のアーカイブも含む）を、
    missing_accns・augment_company_facts が読む形にする。種類は保存されていないので 10-Q と仮置きし、instance の表紙の
    DocumentType で置き換える（augment_company_facts）"""
    accns = [a for a in accn_to_filingdate if a in accn_to_reportdate]
    return {"form": ["10-Q"] * len(accns), "accessionNumber": accns,
            "filingDate": [accn_to_filingdate[a] for a in accns], "reportDate": [accn_to_reportdate[a] for a in accns]}


def augment_local_company_facts(cik: Any, cf: Dict[str, Any], accn_to_reportdate: Dict[str, str], accn_to_filingdate: Dict[str, str],
                                ticker_dir: str, today: Optional[dt.date] = None, fetch=fetch_instance) -> Dict[str, Any]:
    """companyfacts を取り直さない回（新しい提出なし）でも、保持期間の内で companyfacts に無い提出の instance を読んで足す
    （種類株の表紙は取り直す回だけ）。読んだ instance は augment_company_facts と同じサイドカーに残す。cf はその場で書き換える。
    戻り値は augment_company_facts と同じ形（"gap" に足した accn）"""
    sub = submissions_recent_from_payload(accn_to_reportdate, accn_to_filingdate)
    return augment_company_facts(cik, cf, sub, ticker_dir, today=today, fetch=fetch, cover=False)
