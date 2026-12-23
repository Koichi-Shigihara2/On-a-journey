"""common/external_api.py（外部APIの呼び出し口、[[EXTERNAL-API-CLIENT-UNIFY-1]]、2026-10-24）。"""
import json

import pytest
import requests

from common import external_api as ea


class _Resp:
    def __init__(self, status, payload=None, raw=None):
        self.status_code = status
        self._payload = payload or {}
        self.content = raw if raw is not None else json.dumps(self._payload).encode("utf-8")
        self.text = self.content.decode("utf-8", "replace")

    def json(self):
        return json.loads(self.content.decode("utf-8-sig"))


@pytest.fixture
def no_wait(monkeypatch):
    waits = []
    monkeypatch.setattr(ea.time, "sleep", waits.append)
    return waits


def test_sec_retries_429_and_5xx_then_returns_success(monkeypatch, no_wait):
    seq = [_Resp(429), _Resp(503), _Resp(200, {"ok": 1})]
    sent = []

    def fake_get(url, timeout=None, headers=None, params=None):
        sent.append((timeout, headers["User-Agent"]))
        return seq.pop(0)

    monkeypatch.setenv("SEC_USER_AGENT_EMAIL", "me@example.invalid")
    monkeypatch.setattr(ea.requests, "get", fake_get)
    r = ea.sec_get("https://data.sec.gov/x.json", "test")
    assert r.status_code == 200
    assert sent == [(120, "On-a-journey me@example.invalid")] * 3
    assert [w for w in no_wait if w >= 1] == list(ea.RETRY_WAITS_SEC)


def test_sec_404_is_returned_without_retry(monkeypatch, no_wait):
    calls = []
    monkeypatch.setattr(ea.requests, "get", lambda url, **kw: calls.append(url) or _Resp(404))
    assert ea.sec_get("https://www.sec.gov/missing", "test").status_code == 404
    assert len(calls) == 1


def test_sec_network_failure_raises_request_exception(monkeypatch, no_wait):
    def boom(url, **kw):
        raise requests.exceptions.ConnectionError("down")

    monkeypatch.setattr(ea.requests, "get", boom)
    with pytest.raises(requests.exceptions.RequestException):
        ea.sec_get("https://www.sec.gov/x", "test")


def test_sec_without_user_agent_env_stops(monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT_EMAIL", raising=False)
    monkeypatch.setattr(ea.requests, "get", lambda *a, **k: pytest.fail("SECを呼んではいけない"))
    with pytest.raises(SystemExit):
        ea.sec_get("https://www.sec.gov/x", "test")


def test_grok_non_2xx_raises_and_success_returns_json(monkeypatch, no_wait):
    monkeypatch.setattr(ea.requests, "post", lambda url, **kw: _Resp(400, {"error": "bad"}))
    with pytest.raises(ea.ExternalApiError):
        ea.grok_request({"model": "grok-4.3"}, "test", api_key="k")
    body = {"choices": [{"message": {"content": "hi"}}], "usage": {"total_tokens": 3}}
    monkeypatch.setattr(ea.requests, "post", lambda url, **kw: _Resp(200, body))
    assert ea.grok_text([{"role": "user", "content": "x"}], "grok-4.3", "test", api_key="k") == "hi"


def test_grok_without_key_raises_without_calling(monkeypatch):
    monkeypatch.delenv("XAI_API_KEY", raising=False)
    monkeypatch.setattr(ea.requests, "post", lambda *a, **k: pytest.fail("Grokを呼んではいけない"))
    with pytest.raises(ea.ExternalApiError):
        ea.grok_request({"model": "grok-4.3"}, "test")


def test_fred_get_adds_key_and_file_type(monkeypatch, no_wait):
    sent = {}

    def fake_get(url, timeout=None, params=None):
        sent.update(url=url, timeout=timeout, params=params)
        return _Resp(200, {"release_dates": []})

    monkeypatch.setattr(ea.requests, "get", fake_get)
    assert ea.fred_get("releases/dates", {"limit": 1}, api_key="k") == {"release_dates": []}
    assert sent == {"url": "https://api.stlouisfed.org/fred/releases/dates", "timeout": 30,
                    "params": {"limit": 1, "api_key": "k", "file_type": "json"}}


# ── 2xxだがJSONでない応答（[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]、2026-11-03） ──
_HTML = b"<!DOCTYPE html><html><head><title>Service Unavailable</title></head><body>try later</body></html>"


def _seq(responses, calls):
    def fake(url, **kw):
        calls.append(url)
        return responses[len(calls) - 1]
    return fake


@pytest.mark.parametrize("raw", [b"", _HTML])
def test_fred_nonjson_2xx_is_retried_then_succeeds(monkeypatch, no_wait, raw):
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=raw), _Resp(200, {"release_dates": [1]})], calls))
    assert ea.fred_get("releases/dates", {}, api_key="k") == {"release_dates": [1]}
    assert len(calls) == 2 and no_wait == [2]          # 429・5xxと同じ待ち時間


def test_fred_nonjson_2xx_three_times_raises_with_reason(monkeypatch, no_wait, capsys):
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=_HTML)] * 3, calls))
    with pytest.raises(ea.ExternalApiError) as ei:
        ea.fred_get("releases/dates", {}, api_key="k")
    msg = str(ei.value)
    assert len(calls) == ea.RETRY_ATTEMPTS and no_wait == [2, 5]
    assert "2xx・非JSON" in msg and "<!DOCTYPE html>" in msg
    assert "2xx・非JSON" in capsys.readouterr().out   # ログにも残る


def test_sec_expect_json_retries_but_text_call_does_not(monkeypatch, no_wait):
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=_HTML), _Resp(200, {"cik": 1})], calls))
    assert ea.sec_get("https://data.sec.gov/x.json", "t", expect_json=True).json() == {"cik": 1}
    assert len(calls) == 2
    # JSONを期待しない呼び出し（HTML・XML・テキスト）は今までどおり1回で返す
    calls.clear()
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=_HTML)], calls))
    assert ea.sec_get("https://www.sec.gov/x.htm", "t").content == _HTML
    assert len(calls) == 1


def test_expect_json_non_2xx_is_unchanged(monkeypatch, no_wait):
    # 404はJSONかどうかを見ずにそのまま返す（今までどおり）。429・5xxは今までどおり最後の応答を返す
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(404, raw=_HTML)], calls))
    assert ea.sec_get("https://data.sec.gov/x.json", "t", expect_json=True).status_code == 404
    assert len(calls) == 1
    calls.clear()
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(503, raw=_HTML)] * 3, calls))
    assert ea.frb_get("/json/calendar.json", "t", expect_json=True).status_code == 503


def test_frb_json_with_bom_is_json(monkeypatch, no_wait):
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw="\ufeff".encode("utf-8") + b'{"events": []}')], calls))
    assert ea.frb_get("/json/calendar.json", "t", expect_json=True).status_code == 200
    assert len(calls) == 1


def test_grok_nonjson_2xx_is_retried(monkeypatch, no_wait):
    calls = []
    body = {"choices": [{"message": {"content": "ok"}}], "usage": {}}
    monkeypatch.setattr(ea.requests, "post", _seq([_Resp(200, raw=b""), _Resp(200, body)], calls))
    assert ea.grok_request({"model": "m"}, "t", api_key="k") == body
    assert len(calls) == 2


# ── そのほかの取得元（web_get、[[COMMON-PATH-GUARD-1]]、2026-11-03） ──
def test_web_get_default_user_agent_timeout_and_retry(monkeypatch, no_wait):
    sent = []
    seq = [_Resp(503), _Resp(200, raw=b"Date,Close\n2026-11-02,6800\n")]

    def fake_get(url, timeout=None, headers=None, params=None):
        sent.append((url, timeout, headers))
        return seq[len(sent) - 1]
    monkeypatch.setattr(ea.requests, "get", fake_get)
    r = ea.web_get("https://stooq.com/q/d/l/?s=%5Espx", "stooq ^spx")
    assert r.status_code == 200 and len(sent) == 2 and no_wait == [2]
    assert sent[0][1] == ea.TIMEOUT_SEC["web"] and sent[0][2] == {"User-Agent": ea.WEB_USER_AGENT}


def test_web_get_text_is_not_json_checked_but_json_call_is(monkeypatch, no_wait):
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=_HTML)], calls))
    assert ea.web_get("https://example.com/rss", "RSS", headers={}).status_code == 200 and len(calls) == 1
    calls = []
    monkeypatch.setattr(ea.requests, "get", _seq([_Resp(200, raw=_HTML), _Resp(200, {"score": {"score": 40}})], calls))
    assert ea.web_get("https://feargreedchart.com/api/", "F&G", expect_json=True).json()["score"]["score"] == 40
    assert len(calls) == 2


def test_grok_usage_is_logged_one_summary_line_per_process_and_a_failed_log_does_not_stop_the_call(monkeypatch, tmp_path):
    import json
    body = {"choices": [{"message": {"content": "x"}}], "usage": {"prompt_tokens": 1000, "completion_tokens": 200,
            "prompt_tokens_details": {"cached_tokens": 100}, "completion_tokens_details": {"reasoning_tokens": 50}}}

    class R:
        status_code = 200
        text = "{}"
        def json(self):
            return body
    monkeypatch.setattr(ea, "_request", lambda *a, **k: R())
    monkeypatch.setenv(ea.AI_USAGE_DIR_ENV, str(tmp_path))
    ea.grok_request({"model": "grok-4.3"}, "テスト label", api_key="k")
    ea.grok_request({"model": "grok-4.3"}, "テスト label", api_key="k")
    monkeypatch.setenv("GITHUB_WORKFLOW", "TANUKI TAIL RSS Monitor")
    ea.grok_request({"model": "grok-4.3"}, "別のワークフロー", api_key="k")
    assert list(tmp_path.glob("*/*.jsonl")) == []          # 呼び出しの途中では書かない（プロセスの終わりに1行）
    ea.flush_grok_usage()
    assert sorted(f.name for f in tmp_path.glob("*/*.jsonl")) == ["TANUKI_TAIL_RSS_Monitor.jsonl", "local.jsonl"]       # ワークフローごとの別のファイル
    lines = [json.loads(x) for f in tmp_path.glob("*/local.jsonl") for x in f.read_text(encoding="utf-8").splitlines()]
    one = round((900 * 1.25 + 100 * 0.20 + 250 * 2.50) / 1e6, 6)       # 推論のトークンは出力に足す
    assert len(lines) == 1 and lines[0]["calls"] == 2 and lines[0]["prompt_tokens"] == 2000 and lines[0]["completion_tokens"] == 400
    assert lines[0]["labels"] == {"テスト label": {"calls": 2, "prompt_tokens": 2000, "completion_tokens": 400, "cost_usd": round(one * 2, 6)}}
    assert lines[0]["cost_usd"] == round(one * 2, 6)
    ea.flush_grok_usage()                                  # 空の合計は何も書かない
    assert len([x for f in tmp_path.glob("*/local.jsonl") for x in f.read_text(encoding="utf-8").splitlines()]) == 1
    assert ea.grok_cost_usd({"cost_in_usd_ticks": 52756000}) == 0.005276
    bad = tmp_path / "file"
    bad.write_text("x")
    monkeypatch.setenv(ea.AI_USAGE_DIR_ENV, str(bad / "sub"))       # 書けない場所でも呼び出しは返る
    assert ea.grok_request({"model": "grok-4.3"}, "t", api_key="k") == body
    ea.flush_grok_usage()       # 書けない場所でも落ちない


def test_usage_summary_reads_both_the_old_per_call_rows_and_the_new_process_rows(tmp_path):
    import json, os, sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
    import ai_usage_summary as s
    d = tmp_path / "2026-12"
    d.mkdir()
    old = {"ts": "2026-12-23T01:00:00Z", "label": "A x", "prompt_tokens": 10, "completion_tokens": 5, "cost_usd": 0.5}
    new = {"ts": "2026-12-24T01:00:00Z", "run": "1", "calls": 3, "prompt_tokens": 30, "completion_tokens": 9, "cost_usd": 1.0,
           "labels": {"A x": {"calls": 2, "prompt_tokens": 20, "completion_tokens": 6, "cost_usd": 0.6},
                      "B y": {"calls": 1, "prompt_tokens": 10, "completion_tokens": 3, "cost_usd": 0.4}}}
    (d / "W.jsonl").write_text(json.dumps(old) + "\n" + json.dumps(new) + "\n", encoding="utf-8")
    total, by = s.summarize(s.load(directory=str(tmp_path)))
    assert total == {"calls": 4, "prompt": 40, "completion": 14, "cost_usd": 1.5} and by["W / A"] == (3, 1.1) and by["W / B"] == (1, 0.4)


def test_every_workflow_that_calls_grok_commits_its_own_usage_file():
    """Grok を呼ぶワークフロー（XAI_API_KEY を渡すもの）は、自分の使用量のファイル（common/ai_usage/）を commit する。"""
    import glob
    import os
    root = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".github", "workflows")
    grok = [f for f in glob.glob(os.path.join(root, "*.yml")) if "XAI_API_KEY" in open(f, encoding="utf-8").read()]
    assert len(grok) >= 7
    assert [os.path.basename(f) for f in grok if "common/ai_usage/" not in open(f, encoding="utf-8").read()] == []
