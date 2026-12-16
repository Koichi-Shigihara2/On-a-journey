"""TAIL の RSS Monitor の取得の失敗を見えるようにする（2026-12-16。全11銘柄が HTTP 400 でも success のままだった）。"""
import datetime as dt
import json

import common.system_health as sh
import src.tail.edgar_rss_monitor as erm

NOW = dt.datetime(2026, 12, 16, 17, 0, tzinfo=erm.JST)


def test_url_uses_a_count_sec_accepts(monkeypatch):
    urls = []
    monkeypatch.setattr(erm, "sec_get", lambda url, label="": urls.append(url) or (_ for _ in ()).throw(RuntimeError("x")))
    assert erm._fetch_rss_form("0000000001", "10-Q") == (False, None)
    assert "&count=10&" in urls[0]


def test_failed_ticker_is_collected(monkeypatch):
    monkeypatch.setattr(erm, "fetch_rss_latest", lambda cik: (None, ["10-Q", "10-K"]))
    failures = []
    erm.process_ticker("AAA", "1", {}, {"queue": []}, NOW, failures)
    assert failures == ["AAA"]


def test_status_file_and_workflow_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(erm, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(erm, "RSS_FETCH_STATUS_PATH", str(tmp_path / "rss_fetch_status.json"))
    assert erm.assert_fetched() == 1                      # 記録が無ければ失敗にする

    # 一部の失敗: 記録だけ（ワークフローは失敗にしない）。System Health が読む
    erm.report_fetch_failures(["A", "B"], ["B"], NOW, all_holdings=True)
    assert erm.assert_fetched() == 0
    assert sh._rss_fetch_failed(erm.RSS_FETCH_STATUS_PATH) == ["B"]
    # 1銘柄を指定した実行は、全銘柄の記録を上書きしない
    erm.report_fetch_failures(["A"], [], NOW, all_holdings=False)
    assert sh._rss_fetch_failed(erm.RSS_FETCH_STATUS_PATH) == ["B"]
    # 全銘柄の失敗: ワークフローを失敗にする
    erm.report_fetch_failures(["A", "B"], ["A", "B"], NOW, all_holdings=True)
    assert erm.assert_fetched() == 1
    # 回復した実行で記録は空に戻る
    erm.report_fetch_failures(["A", "B"], [], NOW, all_holdings=True)
    assert json.loads((tmp_path / "rss_fetch_status.json").read_text(encoding="utf-8"))["failed"] == []
    assert erm.assert_fetched() == 0


def test_health_tail_item_warns_on_rss_failure(monkeypatch):
    monkeypatch.setattr(sh, "_rss_fetch_failed", lambda: ["NVDA"])
    label, ok, detail = sh.check_f_tail()
    assert not ok and label.startswith("⚠️") and "RSSの取得失敗 1銘柄 (NVDA)" in detail
