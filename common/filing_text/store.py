"""開示の本文（10-K・10-Q の節、DEF 14A）の取得と保存の1か所（[[STONKS-DEFICIT-REALITY-EPIC-1]] ③、2026-12-17）。

- 対象: STONKS SILO の銘柄 ∪ 保有・TAIL の銘柄（一覧から導く。銘柄名は手で書かない）
- 保存: common/filing_text/data/{T}/{期}_{accession}.json.gz。10-K・10-Q は直近8本（8四半期）、DEF 14A は直近1本
- 10-K・10-Q は MD&A・リスク要因・内部統制（10-Q の Item 4／10-K の Item 9A。TAIL の ctrl が読む）の節だけ（全文は持たない）。法的手続きは TAIL の画面の抜粋（先頭2,000字）だけ
- 8-K の Exhibit 99（Item 2.02 の決算の発表文。TAIL の text_kpi_extractor が読む）は保有銘柄だけ、直近8本（8四半期）。節は press の1つ
- 取るのは保存に無い書類だけ（新しい提出が出たときだけ）。submissions は呼び出し側が持っている応答を使う
  （週1の SEC_Data_Update は common/sec_data/fetcher.py の応答、TAIL は common/sec_data/submissions.py）
- 取れなかった書類は何も書かない（次の回にまた取る）。見出しが見つからない節は status=missing で残す（埋めない）
"""
import gzip
import json
import os
import re
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

from common.external_api import sec_get
from common.filing_text.extract import CONTROLS_CHARS, SECTION_PATTERNS, extract_controls, extract_item_section, strip_html
from common.sec_data.submissions import filing_rows, filing_url, recent_filings

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.path.join(REPO_ROOT, "common", "filing_text", "data")

EXTRACTOR_VERSION = 2           # 切り出しの規則を変えたら上げる（保存を取り直す）
PERIODIC_FORMS = ("10-K", "10-Q")
PROXY_FORM = "DEF 14A"
KEEP_PERIODIC = 8               # 直近8四半期（10-K・10-Q 合わせて8本）
KEEP_PROXY = 1
PRESS_FORM = "8-K"              # 決算の発表文（Item 2.02 の 8-K の Exhibit 99.1）。保有銘柄だけ
KEEP_PRESS = 8
MAX_PRESS_CHARS = 300_000
EDGAR_BASE = "https://www.sec.gov"
MAX_SECTION_CHARS = 800_000     # MD&A・リスク要因の1節の上限（切ったら status=truncated）
MAX_PROXY_CHARS = 2_000_000
LEGAL_CHARS = 2000              # TAIL の画面の抜粋の長さ
STORED_SECTIONS = {"mda": MAX_SECTION_CHARS, "risk_factors": MAX_SECTION_CHARS, "legal_proceedings": LEGAL_CHARS}


def period_of(form: str, report_date: str, filing_date: str) -> str:
    """保存の呼び名。10-K は 2025FY、10-Q は暦の四半期（TAIL の呼び名と同じ）、DEF 14A は提出の年。"""
    if form == PROXY_FORM:
        return f"{filing_date[:4]}DEF14A"
    if form == PRESS_FORM:
        return f"{filing_date}EX99"
    try:
        d = datetime.strptime(report_date, "%Y-%m-%d")
    except ValueError:
        return report_date or filing_date
    return f"{d.year}FY" if form == "10-K" else f"{d.year}Q{(d.month - 1) // 3 + 1}"


def target_tickers(repo_root: str = REPO_ROOT) -> List[str]:
    """保存の対象: STONKS SILO の results.json の銘柄 ∪ 保有・TAIL の監視銘柄。"""
    from src.market.market_pulse.sector_rotation import watch_tickers
    with open(os.path.join(repo_root, "docs", "value-monitor", "stonks-silo", "data", "results.json"), encoding="utf-8") as f:
        silo = json.load(f)["tickers"]
    names = {x if isinstance(x, str) else x["ticker"] for x in silo}
    return sorted(names | set(watch_tickers(repo_root)["all"]))


def press_tickers(repo_root: str = REPO_ROOT) -> List[str]:
    """決算の発表文（8-K Exhibit 99）を保存する銘柄 = ポートフォリオの保有銘柄（text_kpi_extractor が読む）。"""
    from src.market.market_pulse.sector_rotation import watch_tickers
    return list(watch_tickers(repo_root)["held"])


def is_earnings_8k(row: Dict[str, Any]) -> bool:
    """8-K の Item 2.02（決算の発表）か。items は「2.02,9.01」の形。"""
    return row["form"].strip() == PRESS_FORM and "2.02" in [x.strip() for x in str(row.get("items", "")).split(",")]


def wanted_filings(recent: Dict[str, List[Any]], press: bool = False) -> List[Dict[str, Any]]:
    """submissions の filings.recent から、保存する書類（新しい順。訂正の /A は含めない）。
    press=True（保有銘柄）なら、Item 2.02 の 8-K も直近 KEEP_PRESS 本。"""
    periodic: List[Dict[str, Any]] = []
    proxy: List[Dict[str, Any]] = []
    earnings: List[Dict[str, Any]] = []
    for row in filing_rows(recent):
        form = row["form"].strip()
        if form in PERIODIC_FORMS and len(periodic) < KEEP_PERIODIC:
            periodic.append(row)
        elif form == PROXY_FORM and len(proxy) < KEEP_PROXY:
            proxy.append(row)
        elif press and is_earnings_8k(row) and len(earnings) < KEEP_PRESS:
            earnings.append(row)
    return periodic + proxy + earnings


def record_path(ticker: str, period: str, accession: str, data_dir: Optional[str] = None) -> str:
    """1本の書類の保存の場所（書き手と読み手が同じ式を使う）。"""
    return os.path.join(data_dir or DATA_DIR, ticker.upper(), f"{period}_{accession}.json.gz")


def stored(ticker: str, data_dir: Optional[str] = None) -> Dict[str, str]:
    """保存にある書類 {accession: 期の呼び名}。"""
    d = os.path.join(data_dir or DATA_DIR, ticker.upper())
    if not os.path.isdir(d):
        return {}
    pairs = (n[:-len(".json.gz")].rsplit("_", 1) for n in sorted(os.listdir(d)) if n.endswith(".json.gz"))
    return {accession: period for period, accession in pairs}


def read_record(ticker: str, period: str, accession: str, data_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    try:
        with open(record_path(ticker, period, accession, data_dir), "rb") as f:
            return json.loads(gzip.decompress(f.read()).decode("utf-8"))
    except (OSError, ValueError):
        return None


def load(ticker: str, accession: str, data_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """保存済みの書類（今の切り出しの版のもの）。無ければ None。"""
    period = stored(ticker, data_dir).get(accession)
    record = read_record(ticker, period, accession, data_dir) if period else None
    return record if record and record.get("extractor_version") == EXTRACTOR_VERSION else None


def _section(text: str, start: Optional[int], cap: int, legal: bool) -> Dict[str, Any]:
    if start is None or not text:
        return {"status": "missing", "chars": 0, "text": ""}
    status = "truncated" if len(text) >= cap and not legal else "ok"
    return {"status": status, "chars": len(text), "text": text}


def build_sections(form: str, document: str) -> Dict[str, Dict[str, Any]]:
    """HTML を除いた本文から、保存する節を作る。"""
    if form == PROXY_FORM:
        body = document[:MAX_PROXY_CHARS]
        return {"proxy": _section(body, 0 if body else None, MAX_PROXY_CHARS, False)}
    if form == PRESS_FORM:
        body = document[:MAX_PRESS_CHARS]
        return {"press": _section(body, 0 if body else None, MAX_PRESS_CHARS, False)}
    prefix = "annual" if form == "10-K" else "quarterly"
    out = {}
    for key, cap in STORED_SECTIONS.items():
        cfg = SECTION_PATTERNS[key]
        start, text = extract_item_section(
            document, cfg[f"{prefix}_item_re"], cfg[f"{prefix}_next_res"], cfg[f"{prefix}_anchor_re"],
            restrict_after_re=cfg.get(f"{prefix}_restrict_after_re"), max_chars=cap, skip_cross_refs=True,
        )
        out[key] = _section(text, start, cap, key == "legal_proceedings")
    controls = extract_controls(document, form)       # 10-Q の Item 4・10-K の Item 9A（TAIL の ctrl が読む。長さの上限は切り出しの中）
    out["controls"] = _section(controls, 0 if controls else None, CONTROLS_CHARS, True)
    return out


def fetch_html(url: str) -> Optional[str]:
    """SEC の書類を1本、HTML のまま取る。取れなければ None。"""
    try:
        resp = sec_get(url, "開示の本文")
        resp.raise_for_status()
    except Exception as e:  # noqa: BLE001
        print(f"  [EDGAR] 取得失敗 {url}: {e}")
        return None
    return resp.text


def fetch_document(url: str) -> Optional[str]:
    """SEC の書類を1本取り、HTML を除いた文字にする。取れなければ None。"""
    html = fetch_html(url)
    return None if html is None else strip_html(html)


_ROW_RE = re.compile(r"<tr[^>]*>.*?</tr>", re.DOTALL | re.IGNORECASE)
_EX99_TYPE_RE = re.compile(r"<td[^>]*>\s*EX-99\.1\s*</td>", re.IGNORECASE)
_HREF_RE = re.compile(r'<a[^>]+href="([^"]+)"', re.IGNORECASE)


def exhibit99_url(index_html: str) -> Optional[str]:
    """8-K の提出の一覧ページ（{accession}-index.htm）から、EX-99.1 の URL。無ければ None。
    一覧の表は1行に「書類のリンク」の後ろに「種類」が並ぶので、種類が EX-99.1 の行の中のリンクを取る
    （以前の text_kpi_extractor は種類の後ろの最初のリンク＝次の行の書類を取り、APP では提出全体の .txt になっていた）。"""
    for row in _ROW_RE.findall(index_html):
        if _EX99_TYPE_RE.search(row):
            m = _HREF_RE.search(row)
            if m:
                path = m.group(1).replace("/ix?doc=", "")
                return path if path.startswith("http") else EDGAR_BASE + path
    return None


def get_or_fetch(ticker: str, cik: Any, filing: Dict[str, Any], form: str, data_dir: Optional[str] = None,
                 fetch: Optional[Callable[[str], Optional[str]]] = None,
                 fetch_index: Optional[Callable[[str], Optional[str]]] = None) -> Optional[Dict[str, Any]]:
    """保存にあればそれを返し、無ければ取って保存する。取れなければ None（何も書かない）。
    8-K は提出の一覧ページ（fetch_index。HTML のまま）から EX-99.1 を探して取る。EX-99.1 が無い 8-K は
    節 press を status=missing で残す（次の回にまた探さない）。"""
    accn = filing["accession"]
    record = load(ticker, accn, data_dir)
    if record:
        return record
    print(f"  [{ticker}] 開示の本文を取得: {form} {filing['report_date'] or filing['filing_date']} ({accn})")
    if form == PRESS_FORM:
        index_html = (fetch_index or fetch_html)(filing_url(cik, accn, f"{accn}-index.htm"))
        if index_html is None:
            return None
        url = exhibit99_url(index_html)
        document = "" if url is None else (fetch or fetch_document)(url)
        if document is None:
            return None
        url = url or ""
    else:
        pdoc = filing.get("primary_document")
        if not pdoc:
            print(f"  [{ticker}] primaryDocument なし ({accn})")
            return None
        url = filing_url(cik, accn, pdoc)
        document = (fetch or fetch_document)(url)
        if document is None:
            return None
    record = {
        "ticker": ticker.upper(), "form": form,
        "period": period_of(form, filing["report_date"], filing["filing_date"]),
        "accession": accn, "filing_date": filing["filing_date"], "report_date": filing["report_date"],
        "source_url": url, "extractor_version": EXTRACTOR_VERSION,
        "sections": build_sections(form, document),
    }
    _save(record, data_dir)
    return record


def _save(record: Dict[str, Any], data_dir: Optional[str]) -> None:
    os.makedirs(os.path.dirname(record_path(record["ticker"], record["period"], record["accession"], data_dir)), exist_ok=True)
    payload = gzip.compress(json.dumps(record, ensure_ascii=False, indent=1).encode("utf-8"), mtime=0)
    with open(record_path(record["ticker"], record["period"], record["accession"], data_dir), "wb") as f:       # mtime=0: 中身が同じなら同じバイト列。書きかけは読めず、次の回に取り直す
        f.write(payload)


def prune(ticker: str, data_dir: Optional[str] = None) -> int:
    """保持の本数を超えた古い書類（提出日の古い順）を消す。消した数。"""
    records = [r for r in (read_record(ticker, period, accn, data_dir) for accn, period in stored(ticker, data_dir).items()) if r]
    removed = 0
    for keep, forms in ((KEEP_PERIODIC, PERIODIC_FORMS), (KEEP_PROXY, (PROXY_FORM,)), (KEEP_PRESS, (PRESS_FORM,))):
        group = sorted((r for r in records if r["form"] in forms), key=lambda r: r["filing_date"], reverse=True)
        for r in group[keep:]:
            os.remove(record_path(ticker, r["period"], r["accession"], data_dir))
            removed += 1
    return removed


def sync(ticker: str, cik: Any, recent: Dict[str, List[Any]], data_dir: Optional[str] = None,
         fetch: Optional[Callable[[str], Optional[str]]] = None, press: bool = False,
         fetch_index: Optional[Callable[[str], Optional[str]]] = None) -> Dict[str, int]:
    """1銘柄の保存を今の提出の一覧に合わせる（新しい書類だけ取り、古い書類を消す）。press=True は決算の発表文も（保有銘柄）。"""
    stats = {"fetched": 0, "stored": 0, "failed": 0, "removed": 0}
    for filing in wanted_filings(recent, press):
        if load(ticker, filing["accession"], data_dir):
            stats["stored"] += 1
        elif get_or_fetch(ticker, cik, filing, filing["form"].strip(), data_dir, fetch, fetch_index):
            stats["fetched"] += 1
        else:
            stats["failed"] += 1
    stats["removed"] = prune(ticker, data_dir)
    return stats


def latest_text(ticker: str, cik: Any, source: str, max_chars: Optional[int] = None,
                data_dir: Optional[str] = None) -> Tuple[Optional[str], Optional[str]]:
    """TAIL の text_kpi_extractor の読み（長さの違う2つの版は、ここで切る長さを渡す1つにした）。
    source="10-Q": 最新の 10-Q の MD&A と四半期の呼び名（例 2026Q3）。source="8-K": 最新の Item 2.02 の 8-K の EX-99.1 と提出日。
    max_chars=None は全文（保存の上限まで）。submissions は event_marks と同じ取得（common/sec_data/submissions.py）。
    保存に無ければ get_or_fetch が取って保存する。取れない・節が無ければ (None, None)。"""
    if source == "10-Q":
        rows = recent_filings(str(cik), "10-Q", 1, label="TAIL EDGAR")
        section = "mda"
    else:
        rows = [r for r in recent_filings(str(cik), PRESS_FORM, 30, label="TAIL EDGAR") if is_earnings_8k(r)][:1]
        section = "press"
    if not rows:
        print(f"  [EDGAR] {source} が見つかりません")
        return None, None
    record = get_or_fetch(ticker, cik, rows[0], rows[0]["form"].strip(), data_dir)
    sec = (record or {}).get("sections", {}).get(section) or {}
    text = sec.get("text") or ""
    if not text:
        print(f"  [EDGAR] {source} の本文が取れません（{rows[0]['accession']}）")
        return None, None
    label = record["period"] if source == "10-Q" else record["filing_date"]
    return (text if max_chars is None else text[:max_chars]), label
