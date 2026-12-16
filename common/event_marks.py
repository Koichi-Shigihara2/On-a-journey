#!/usr/bin/env python3
"""提出の一覧から「出来事の印」を作る1か所（[[EVENT-RISK-UNMODELED-1]] 案A、2026-12-16）。

参考表示だけ。判定・理論株価・funda・stage・RICE には入れない（tests/test_event_marks.py で固定）。
材料は SEC の submissions の form・items・提出日。置き場は docs/common/event_marks/{T}.json（中身はまだ無い。週1の SEC_Data_Update の最初の実行でできる）。

印にする出来事:
  提出の遅れ（NT 10-K・NT 10-Q）、8-K の 4.01・4.02・2.05・1.03・3.01、
  8-K の 5.02 のうち本文が CEO・CFO の交代の語の規則に当たったもの。
  5.02 はすべて一覧に出し、当たらないもの・本文を読んでいないものは印なし。
内部統制の重要な欠陥はここで作らない（docs/portfolio/tail/data/ctrl/ の sec_ctrl_fetcher.py）。

書き手は2つの経路（どちらもこの update_ticker）: 週1の SEC_Data_Update（全銘柄、追加の取得なし）と、
平日の TAIL RSS Monitor（保有銘柄。5.02 の本文を読み、Discord の通知済みの日を残す）。
"""
import datetime as dt
import html
import os
import re
from typing import Any, Callable, Dict, List, Optional

from common.json_io import atomic_write_json
from common.sec_data.submissions import filing_rows

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(REPO_ROOT, "docs", "common", "event_marks")

WINDOW_DAYS = 365        # 一覧に残す期間（提出日）
NOTIFY_DAYS = 7          # 通知するのは提出からこの日数の内（初めて作った回に1年分を送らない。週末と休場をまたぐ）
NOTIFY_FROM = dt.date(2026, 12, 16)   # 公開日。これより前の提出は通知しない（画面には出る）
MESSAGE_LIMIT = 1900     # Discord の本文の上限（2,000字）の手前

LATE_FORMS = {"NT 10-K": "年次報告の提出の遅れ（NT 10-K）", "NT 10-Q": "四半期報告の提出の遅れ（NT 10-Q）"}
ITEM_LABELS = {
    "1.03": "破産・管財",
    "2.05": "撤退・人員削減の費用",
    "3.01": "上場の基準の不適合",
    "4.01": "監査法人の交代",
    "4.02": "過去の決算は信頼できない",
    "5.02": "役員・取締役の異動と報酬",
}
OFFICER_ITEM = "5.02"
OFFICER_LABEL_HIT = "CEO・CFO の交代らしい（5.02）"

_TITLE = r"(?:Chief Executive Officer|Chief Financial Officer|CEO|CFO)"
_VERB = r"(?:resign\w*|step(?:ping|ped|s)? down|terminat\w+|depart\w*|retire\w*|interim|reinstat\w*)"
_OFFICER_RE = re.compile(rf"{_VERB}[^.]{{0,200}}{_TITLE}|{_TITLE}[^.]{{0,200}}{_VERB}", re.I)


def officer_change(document: str) -> bool:
    """8-K の本文（HTML でも文字でもよい）が、CEO・CFO の交代の語の規則に当たるか。
    5.02 の見出しから署名の前までの、同じ文の中で見る。誤り・取りこぼしがある（EVENT_RISK_STEP0.md §2）。"""
    x = re.sub(r"(?is)<(style|script|ix:header)[^>]*>.*?</\1>", " ", document)
    x = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", x)))
    start = x.find("5.02")
    x = x[start:] if start >= 0 else x
    end = x.find("SIGNATURE")
    x = x[:end] if end > 0 else x
    x = re.sub(r"\b(Mr|Ms|Mrs|Dr|Inc|Jr)\.", r"\1", x)      # 敬称の点を文の終わりにしない
    return bool(_OFFICER_RE.search(x))


def filing_url(cik: Any, accession: str, document: str) -> str:
    cik_int = int(str(cik).lstrip("0") or "0")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accession.replace('-', '')}/{document}"


def events_from_recent(recent: Dict[str, List[Any]], cik: Any, today: dt.date) -> List[Dict[str, Any]]:
    """filings.recent から、期間内の出来事を新しい順に作る（本文は読まない）。"""
    since = (today - dt.timedelta(days=WINDOW_DAYS)).isoformat()
    out: List[Dict[str, Any]] = []
    for row in filing_rows(recent):
        form, date = row["form"].strip(), row["filing_date"]
        if date < since:
            continue
        if form in LATE_FORMS:
            codes = [form]
        elif form in ("8-K", "8-K/A"):
            codes = [c for c in (p.strip() for p in row["items"].split(",")) if c in ITEM_LABELS]
        else:
            continue
        for code in codes:
            out.append({
                "date":   date,
                "form":   form,
                "code":   code,
                "label":  LATE_FORMS.get(code) or ITEM_LABELS[code],
                "accn":   row["accession"],
                "url":    filing_url(cik, row["accession"], row["primary_document"]),
                "marked": code != OFFICER_ITEM,
            })
    return sorted(out, key=lambda e: (e["date"], e["accn"], e["code"]), reverse=True)


def path_for(ticker: str, out_dir: Optional[str] = None) -> str:
    return os.path.join(out_dir or OUT_DIR, f"{ticker.upper()}.json")


def load(ticker: str, out_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    import json
    try:
        with open(path_for(ticker, out_dir), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def update_ticker(ticker: str, cik: Any, recent: Dict[str, List[Any]], *, today: Optional[dt.date] = None,
                  fetch_document: Optional[Callable[[str], Optional[str]]] = None,
                  out_dir: Optional[str] = None) -> Dict[str, Any]:
    """1銘柄の印を作り直して保存し、保存した内容を返す。
    fetch_document を渡した回（保有銘柄）は、まだ読んでいない 5.02 の本文を読んで印を決める。
    読んだ結果（officer_checked）と通知の日（notified_at）は、前の内容から引き継ぐ。
    出来事が前と同じなら書き直さない（updated_at だけの差分を作らない）。"""
    today = today or dt.date.today()
    old = load(ticker, out_dir)
    previous = {(e.get("accn"), e.get("code")): e for e in (old or {}).get("events", [])}
    events = events_from_recent(recent, cik, today)
    for e in events:
        prev = previous.get((e["accn"], e["code"]), {})
        if prev.get("notified_at"):
            e["notified_at"] = prev["notified_at"]
        if e["code"] != OFFICER_ITEM:
            continue
        hit = prev.get("marked") if prev.get("officer_checked") else None
        if hit is None and fetch_document is not None:
            document = fetch_document(e["url"])
            hit = None if document is None else officer_change(document)
        if hit is None:
            continue
        e["officer_checked"] = True
        e["marked"] = bool(hit)
        if hit:
            e["label"] = OFFICER_LABEL_HIT
    result = {"ticker": ticker.upper(), "updated_at": today.isoformat(), "events": events}
    if old is None or old.get("events") != events:
        save(result, out_dir)
        return result
    return old


def save(data: Dict[str, Any], out_dir: Optional[str] = None) -> None:
    atomic_write_json(path_for(data["ticker"], out_dir), data)


def pending_notices(data: Dict[str, Any], today: Optional[dt.date] = None) -> List[Dict[str, Any]]:
    """まだ通知していない新しい印の出来事。"""
    today = today or dt.date.today()
    since = max(today - dt.timedelta(days=NOTIFY_DAYS), NOTIFY_FROM).isoformat()
    return [e for e in data.get("events", []) if e.get("marked") and not e.get("notified_at") and e["date"] >= since]


def notice_message(pending: Dict[str, List[Dict[str, Any]]]) -> str:
    """銘柄ごとの未通知の出来事を、1通の本文にする。"""
    lines = ["🔔 保有銘柄の新しい出来事（SEC の提出。参考。判定には入れていません）"]
    for ticker in sorted(pending):
        for e in pending[ticker]:
            lines.append(f"・**{ticker}** {e['date']} {e['label']} <{e['url']}>")
    text = lines[0]
    for i, line in enumerate(lines[1:], 1):
        if len(text) + len(line) + 1 > MESSAGE_LIMIT:      # Discord の1通の上限
            return f"{text}\nほか {len(lines) - i}件（TANUKI TAIL の画面）"
        text += "\n" + line
    return text
