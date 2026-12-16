#!/usr/bin/env python3
"""SEC の submissions（提出の一覧）を読む1か所（[[EVENT-RISK-UNMODELED-1]]、2026-12-16）。

以前は edgar_rss_monitor・sec_ctrl_fetcher・text_kpi_extractor がそれぞれ同じ URL を読んでいた。
同じプロセスの中では CIK ごとに1回だけ取る（失敗は控えない）。
週1の SEC_Data_Update は common/sec_data/fetcher.py::fetch_submissions の応答を使う（ここは呼ばない）。
"""
from typing import Any, Dict, List, Optional

from common.external_api import sec_get

_CACHE: Dict[int, Dict[str, Any]] = {}


def get_submissions(cik: str, label: str = "") -> Optional[Dict[str, Any]]:
    """submissions の応答（JSON）。取れなければ None。"""
    cik_int = int(str(cik).lstrip("0") or "0")
    if cik_int in _CACHE:
        return _CACHE[cik_int]
    url = f"https://data.sec.gov/submissions/CIK{cik_int:010d}.json"
    try:
        resp = sec_get(url, label or "submissions", expect_json=True)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        print(f"  [EDGAR] 取得失敗 {url}: {e}")
        return None
    print(f"  [submissions] 取得 CIK={cik_int:010d}")   # 取得の回数を実行ログで数える
    _CACHE[cik_int] = data
    return data


def filing_url(cik: Any, accession: str, document: str) -> str:
    """提出の書類1本の URL（www.sec.gov の Archives）。"""
    cik_int = int(str(cik).lstrip("0") or "0")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accession.replace('-', '')}/{document}"


def filing_rows(recent: Dict[str, List[Any]]) -> List[Dict[str, Any]]:
    """filings.recent（列ごとの配列）を、提出1件ずつの行にする（並びはSECの返す順＝新しい順）。"""
    accns = recent.get("accessionNumber", [])

    def col(name: str, i: int) -> str:
        values = recent.get(name, [])
        return values[i] if i < len(values) else ""

    return [{
        "form":             form,
        "accession":        accns[i] if i < len(accns) else "",
        "filing_date":      col("filingDate", i),
        "report_date":      col("reportDate", i),
        "primary_document": col("primaryDocument", i),
        "items":            col("items", i),
    } for i, form in enumerate(recent.get("form", []))]


def recent_filings(cik: str, form: str, count: int = 1, after_date: Optional[str] = None,
                   label: str = "") -> List[Dict[str, Any]]:
    """指定の form の提出を新しい順に count 件まで。after_date を指定すると、報告期がその日より後のものだけ。
    取れなければ空の一覧。"""
    data = get_submissions(cik, label)
    if not data:
        return []
    want = form.strip().upper()
    out: List[Dict[str, Any]] = []
    for row in filing_rows(data.get("filings", {}).get("recent", {})):
        if row["form"].strip().upper() != want:
            continue
        if after_date and not (row["report_date"] and row["report_date"] > after_date):
            continue
        out.append(row)
        if len(out) >= count:
            break
    return out
