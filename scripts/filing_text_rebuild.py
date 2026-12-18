"""保存した開示の本文（common/filing_text/data）を、今の切り出しの規則で作り直す（EXTRACTOR_VERSION を上げたあとに1回）。
10-K・10-Q は source_url から書類を取り直して節を作り直す。DEF 14A・8-K は節を変えず、版だけ今の版にして書き直す。
使い方: python scripts/filing_text_rebuild.py [--dry] [銘柄...]   （--dry は書かず、変わった節の一覧だけ出す）
出力: 1行ごとに 銘柄 期 書類 節 前→後（status・文字数・先頭の80字が変わったか）。"""
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
sys.stdout.reconfigure(encoding="utf-8")
from common.filing_text import store  # noqa: E402


def main(argv):
    dry = "--dry" in argv
    only = [a.upper() for a in argv if not a.startswith("--")]
    changed = failed = 0
    for t in store.target_tickers():
        if only and t not in only:
            continue
        for accn, period in sorted(store.stored(t).items()):
            old = store.read_record(t, period, accn)
            if not old:
                continue
            if old["form"] in store.PERIODIC_FORMS:
                doc = store.fetch_document(old["source_url"])
                if doc is None:
                    failed += 1
                    print(f"{t} {period} {old['form']} 取得失敗")
                    continue
                new = {**old, "extractor_version": store.EXTRACTOR_VERSION, "sections": store.build_sections(old["form"], doc)}
            else:
                new = {**old, "extractor_version": store.EXTRACTOR_VERSION}
            for key in new["sections"]:
                a, b = old["sections"].get(key) or {}, new["sections"][key]
                if (a.get("status"), a.get("chars"), a.get("text")) != (b.get("status"), b.get("chars"), b.get("text")):       # 本文の全部を比べる（改行だけの違いも拾う）
                    changed += 1
                    print(json.dumps({"t": t, "period": period, "form": old["form"], "section": key,
                                      "before": [a.get("status"), a.get("chars"), (a.get("text") or "")[:80]],
                                      "after": [b.get("status"), b.get("chars"), (b.get("text") or "")[:80]],
                                      "lines": [(a.get("text") or "").count("\n"), (b.get("text") or "").count("\n")]}, ensure_ascii=False))
            if not dry:
                store._save(new, None)
    print(f"変わった節 {changed}・取得失敗 {failed}{'（dry）' if dry else ''}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
