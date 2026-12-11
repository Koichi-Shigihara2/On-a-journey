"""System Health の問題ごとの継続日数・🆕・3日で🔴への昇格・確認済みの台帳・終了コード（common/health_history.py、2026-11-29）。

11-23〜29 の6日間、⚠️ の3件が毎日同じ文面で続き、GitHub は⚠️だけでも failure になって気づけなかった事故への対応。
"""
import json
import os
import sys

_REPO = os.path.normpath(os.path.join(os.path.dirname(__file__), ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from common import health_history as hh  # noqa: E402
from common import system_health as sh  # noqa: E402


def _res(**sev):
    """項目の結果（A〜R）。sev で重大度を指定、それ以外は問題なし"""
    out = {k: {"ok": True, "short": "", "severity": 0} for k in "ABCDEFGHIJKLMNOPQR"}
    for k, v in sev.items():
        out[k] = {"ok": False, "short": f"{k}の問題", "severity": v}
    return out


def _days(*entries):
    return {"days": [{"date": d, "keys": dict(k)} for d, k in entries], "problems": {}}


def _run(history, today, results, p=None, ack=None):
    problems = hh.problem_keys(results, p)
    tracked = hh.track(history, today, problems, ack or {})
    hh.apply_to_results(results, tracked)
    return problems, tracked


def test_a_problem_not_in_the_previous_run_is_new():
    hist = _days(("2026-11-28", {"K": 1}))
    _, tr = _run(hist, "2026-11-29", _res(K=1, M=1))
    assert tr["K"]["new"] is False and tr["K"]["streak_days"] == 2 and tr["K"]["first_seen"] == "2026-11-28"
    assert tr["M"]["new"] is True and tr["M"]["streak_days"] == 1 and tr["M"]["first_seen"] == "2026-11-29"
    assert hh.summary_text(tr) == "⚠️ 2件（うち 🆕 1件、最長2日連続）"


def test_the_streak_counts_consecutive_runs_only_and_a_gap_starts_over():
    hist = _days(("2026-11-25", {"K": 1}), ("2026-11-26", {}), ("2026-11-27", {"K": 1}), ("2026-11-28", {"K": 1}))
    _, tr = _run(hist, "2026-11-29", _res(K=1))
    assert tr["K"]["first_seen"] == "2026-11-27" and tr["K"]["streak_days"] == 3          # 11-26 に無かったので、そこから数え直す


def test_three_days_in_a_row_without_ledger_goes_red():
    hist = _days(("2026-11-27", {"M": 1}), ("2026-11-28", {"M": 1}))
    results = _res(M=1)
    _, tr = _run(hist, "2026-11-29", results)
    assert tr["M"]["streak_days"] == 3 and tr["M"]["escalated"] is True and tr["M"]["severity"] == 2
    assert results["M"]["severity"] == 2 and results["M"]["icon"] == "🔴" and "昇格" in results["M"]["short"]
    assert sh._overall_severity(results) == 2
    assert hh.summary_text(tr) == "🔴 1件（うち 🆕 0件、最長3日連続）"


def test_two_days_stay_a_warning():
    hist = _days(("2026-11-28", {"M": 1}))
    results = _res(M=1)
    _, tr = _run(hist, "2026-11-29", results)
    assert tr["M"]["severity"] == 1 and tr["M"]["escalated"] is False and sh._overall_severity(results) == 1


def test_an_acknowledged_problem_is_not_counted_and_never_escalates():
    hist = _days(("2026-11-23", {"M": 1}), ("2026-11-24", {"M": 1}), ("2026-11-25", {"M": 1}))
    results = _res(M=1, K=1)
    _, tr = _run(hist, "2026-11-26", results, ack={"M": {"key": "M", "comment": "SEC 側の反映待ち"}})
    assert tr["M"]["acknowledged"] is True and tr["M"]["severity"] == 0 and tr["M"]["escalated"] is False
    assert results["M"]["severity"] == 0 and results["M"]["icon"] == "⚪" and "確認済み" in results["M"]["short"]
    assert [t for t in hh.counted(tr)] == [tr["K"]]                                   # 数えるのは K だけ
    assert hh.summary_text(tr) == "⚠️ 1件（うち 🆕 1件、最長1日連続）"
    assert sh._overall_severity(results) == 1


def test_ledger_ignores_rows_past_review_by(tmp_path):
    f = tmp_path / "ack.json"
    f.write_text(json.dumps({"acknowledged": [{"key": "M", "review_by": "2026-12-09"}, {"key": "K", "review_by": "2026-11-20"},
                                                {"key": "L"}]}), encoding="utf-8")
    assert sorted(hh.load_ack("2026-11-29", str(f), str(tmp_path / "none.json"))) == ["L", "M"]


def test_warn60_ledger_registration_also_acknowledges_m_ticker(tmp_path):
    """WARN-60 の台帳（config/warn_acknowledged.json）に入れた銘柄は M:{ticker} も確認済み（二重登録をしない）。review_by が過ぎれば効かない。
    system_health_acknowledged.json に同じ key があればそちらが優先"""
    ack = tmp_path / "ack.json"
    ack.write_text(json.dumps({"acknowledged": [{"key": "M:ZZZ", "comment": "こちらが優先"}]}), encoding="utf-8")
    warn = tmp_path / "warn.json"
    warn.write_text(json.dumps({"acknowledged": [
        {"check": "WARN-60", "ticker": "CEG", "match": "0001-26-1", "review_by": "2026-12-16"},
        {"check": "WARN-60", "ticker": "OLD", "match": "0001-26-2", "review_by": "2026-11-01"},
        {"check": "WARN-60", "ticker": "ZZZ", "match": "0001-26-3"},
        {"check": "WARN-21", "ticker": "AVAV", "acknowledged_date": "2026-07-12"}]}), encoding="utf-8")
    out = hh.load_ack("2026-12-07", str(ack), str(warn))
    assert sorted(out) == ["M:CEG", "M:ZZZ"]
    assert out["M:ZZZ"]["comment"] == "こちらが優先" and out["M:CEG"]["source"] == "warn_acknowledged.json"


def test_external_change_items_are_tracked_one_by_one_and_ledger_items_are_not_problems():
    p = {"new": [{"kind": "contract", "ticker": "CL=F", "match": "2026-11-24"}, {"kind": "tag_switch", "ticker": "X", "match": "y"}],
         "detail": "新しい件2"}
    results = _res(P=1)
    problems = hh.problem_keys(results, p)
    assert set(problems) == {"P:contract:CL=F:2026-11-24", "P:tag_switch:X:y"}
    hist = _days(("2026-11-28", {"P:contract:CL=F:2026-11-24": 1}))
    tr = hh.track(hist, "2026-11-29", problems, {})
    assert tr["P:contract:CL=F:2026-11-24"]["new"] is False and tr["P:tag_switch:X:y"]["new"] is True
    assert hh.problem_keys(_res(), {"new": []}) == {}                                # 台帳に入った件は、そもそも問題に出ない


def test_save_history_replaces_the_same_day_and_keeps_45_days(tmp_path):
    path = str(tmp_path / "h.json")
    from datetime import date as _d, timedelta as _td
    ds = [(_d(2026, 10, 1) + _td(days=i)).isoformat() for i in range(59)]                    # 10-01〜11-28 の毎日
    hist = {"days": [{"date": x, "overall": 1, "keys": {"K": 1}} for x in ds], "problems": {}}
    problems = {"K": {"item": "K", "severity": 1, "text": "x"}}
    tr = hh.track(hist, "2026-11-29", problems, {})
    doc = hh.save_history(hist, "2026-11-29", problems, tr, 1, path)
    assert len(doc["days"]) == 45 and doc["days"][-1]["date"] == "2026-11-29"
    doc2 = hh.save_history(json.load(open(path, encoding="utf-8")), "2026-11-29", problems, tr, 1, path)      # 同じ日の再実行
    assert [d["date"] for d in doc2["days"]].count("2026-11-29") == 1
    assert doc2["problems"]["K"]["streak_days"] == 60 and doc2["problems"]["K"]["new"] is False


def test_exit_code_is_one_only_when_there_is_a_red_item():
    assert sh._exit_code(0) == 0 and sh._exit_code(1) == 0 and sh._exit_code(2) == 1


def test_discord_line_carries_the_summary_after_the_status():
    results = _res(K=1)
    hist = _days(("2026-11-28", {"K": 1}))
    _, tr = _run(hist, "2026-11-29", results)
    line = sh.build_one_line("2026-11-29", results, hh.summary_text(tr))
    assert line.startswith("🟡 System Health 2026-11-29: WARNING | ⚠️ 1件（うち 🆕 0件、最長2日連続） | ")
    assert "TickerAudit⚠️" in line and "（2日連続）" in line
    assert sh.build_one_line("2026-11-29", _res()).startswith("🟢 System Health 2026-11-29: HEALTHY | SEC")


def test_the_repo_history_file_and_ledger_are_readable():
    h = hh.load_history()
    assert h["days"] and all("keys" in d for d in h["days"])
    assert isinstance(hh.load_ack("2026-11-29"), dict)


def test_a_ledger_row_only_stops_a_warning_not_an_item_that_is_red_to_begin_with():
    hist = _days(("2026-11-28", {"M": 2}))
    results = _res(M=2)
    _, tr = _run(hist, "2026-11-29", results, ack={"M": {"key": "M", "comment": "待ち"}})
    assert tr["M"]["acknowledged"] is False and tr["M"]["severity"] == 2 and sh._overall_severity(results) == 2


# ───────── 台帳の単位: 項目＋対象（M:CEG）。同じ項目の別の対象は止まらない ─────────
def _m_results(targets, sev=1):
    r = _res(M=sev)
    r["M"]["targets"] = dict(targets)
    return r


def test_a_ledger_row_for_one_target_does_not_stop_another_target_of_the_same_item():
    hist = _days(("2026-11-27", {"M:CEG": 1, "M:KO": 1}), ("2026-11-28", {"M:CEG": 1, "M:KO": 1}))
    results = _m_results({"CEG": 1, "KO": 1})
    problems, tr = _run(hist, "2026-11-29", results, ack={"M:CEG": {"key": "M:CEG", "comment": "SEC 側の反映待ち"}})
    assert set(problems) == {"M:CEG", "M:KO"}
    assert tr["M:CEG"]["acknowledged"] is True and tr["M:CEG"]["severity"] == 0                   # CEG は止まる
    assert tr["M:KO"]["acknowledged"] is False and tr["M:KO"]["severity"] == 2 and tr["M:KO"]["escalated"] is True   # KO は止まらず3日で🔴
    assert results["M"]["severity"] == 2 and sh._overall_severity(results) == 2
    assert [t["item"] + ":" + k.split(":")[1] for k, t in tr.items() if t in hh.counted(tr)] == ["M:KO"]


def test_when_every_target_is_acknowledged_the_item_is_quiet():
    hist = _days(("2026-11-28", {"M:CEG": 1}))
    results = _m_results({"CEG": 1})
    _, tr = _run(hist, "2026-11-29", results, ack={"M:CEG": {"key": "M:CEG"}})
    assert results["M"]["severity"] == 0 and results["M"]["icon"] == "⚪" and hh.summary_text(tr) == ""


def test_an_item_wide_ledger_row_stops_every_target_of_the_item():
    hist = _days(("2026-11-28", {"M:CEG": 1, "M:KO": 1}))
    results = _m_results({"CEG": 1, "KO": 1})
    _, tr = _run(hist, "2026-11-29", results, ack={"M": {"key": "M"}})
    assert all(t["acknowledged"] for t in tr.values()) and results["M"]["severity"] == 0


def test_a_new_target_of_an_acknowledged_item_is_new_and_counted():
    hist = _days(("2026-11-28", {"M:CEG": 1}))
    results = _m_results({"CEG": 1, "AAPL": 1})
    _, tr = _run(hist, "2026-11-29", results, ack={"M:CEG": {"key": "M:CEG"}})
    assert tr["M:AAPL"]["new"] is True and tr["M:AAPL"]["severity"] == 1
    assert hh.summary_text(tr) == "⚠️ 1件（うち 🆕 1件、最長1日連続）"


def test_target_severity_is_kept_per_target():
    problems = hh.problem_keys(_m_results({"CEG": 1, "KO": 2}, sev=2))
    assert problems["M:CEG"]["severity"] == 1 and problems["M:KO"]["severity"] == 2


def test_check_m_reports_its_targets_per_ticker(tmp_path):
    import json as _json
    from datetime import datetime, timezone
    doc = {"generated_at": "2026-11-29T18:00:00Z", "counts": {},
           "tickers": {"CEG": {"status": "SEC_LAG", "pending": [{"accn": "A-1", "filing_date": "2026-11-09"}]},
                       "KO": {"status": "SEC_LAG", "pending": [{"accn": "A-2", "filing_date": "2026-10-01"}]},
                       "AAPL": {"status": "OK_NO_NEW"}}}
    f = tmp_path / "_freshness.json"
    f.write_text(_json.dumps(doc), encoding="utf-8")
    ack = tmp_path / "warn_ack.json"
    ack.write_text(_json.dumps({"acknowledged": []}), encoding="utf-8")
    r = sh._check_m(str(f), datetime(2026, 11, 29, 20, 0, tzinfo=timezone.utc), str(ack))
    assert r["targets"] == {"CEG": 1, "KO": 2}                          # CEG は20日（⚠️）、KO は59日（30日超で🔴）


def test_the_repo_ledger_has_no_blanket_m_entry():
    """M:CEG は 2026-12-11 に外した（CEG の9月期が入った）。銘柄を付けない M（全銘柄を止める）は台帳に無い"""
    ack = hh.load_ack("2026-12-11")
    assert "M" not in ack and "M:CEG" not in ack
