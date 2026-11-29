"""Discord への送信の1か所（common/notify.py、2026-11-29）。

手元で System Health を動かしたとき、手元の環境変数 DISCORD_WEB_HOOK で本物の Discord に確認前の仮の結果が2通飛んだ事故への対応。
送るのは GitHub Actions の中（GITHUB_ACTIONS=true）か、明示の --notify のときだけ。送る関数は common/notify.py の1つだけ。
"""
import importlib.util
import os
import subprocess
import sys
import urllib.request

import pytest

_REPO = os.path.normpath(os.path.join(os.path.dirname(__file__), ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)
for _d in (os.path.join(_REPO, "src", "value", "tanuki_valuation"),):
    if _d not in sys.path:
        sys.path.insert(0, _d)

from common import notify  # noqa: E402

_HOOK = "https://discord.invalid/api/webhooks/0/dummy-token"


class _Resp:
    status = 204

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    """各テストの前後で、明示の送信の許可と環境変数を元に戻す"""
    notify.enable_explicit(False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setenv("DISCORD_WEB_HOOK", _HOOK)
    monkeypatch.setenv("DISCORD_WEBHOOK", _HOOK)
    yield
    notify.enable_explicit(False)


@pytest.fixture
def sent(monkeypatch):
    calls = []
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=None: calls.append(req) or _Resp())
    return calls


def test_local_run_does_not_send_even_with_the_webhook_set(sent, capsys):
    assert notify.post_discord("x") is False
    assert sent == []
    assert "手元の実行のため送らない" in capsys.readouterr().err


def test_inside_github_actions_it_sends(sent, monkeypatch):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert notify.post_discord("x") is True
    assert len(sent) == 1 and sent[0].full_url == _HOOK
    assert not sent[0].get_header("User-agent").startswith("Python-urllib")


def test_explicit_notify_flag_sends_and_is_removed_from_argv(sent):
    argv = ["prog", "--notify", "NVDA"]
    assert notify.consume_notify_flag(argv) is True and argv == ["prog", "NVDA"]
    assert notify.post_discord("x") is True and len(sent) == 1


def test_no_flag_leaves_argv_alone_and_does_not_enable(sent):
    argv = ["prog", "NVDA"]
    assert notify.consume_notify_flag(argv) is False and argv == ["prog", "NVDA"]
    assert notify.post_discord("x") is False and sent == []


def test_other_env_name_and_empty_message(sent, monkeypatch):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("DISCORD_WEBHOOK", "https://discord.invalid/api/webhooks/1/other")
    assert notify.post_discord("x", env_name="DISCORD_WEBHOOK") is True and sent[0].full_url.endswith("/1/other")
    assert notify.post_discord("") is False and len(sent) == 1                  # 本文が空なら送らない
    monkeypatch.delenv("DISCORD_WEB_HOOK")
    assert notify.post_discord("x") is False and len(sent) == 1                 # URL 未設定


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(_REPO, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("name,rel,func", [
    ("n_audit", "common/sec_data/audit.py", "post_discord"),
    ("n_beta", "src/value/tanuki_valuation/beta_fetcher.py", "post_discord"),
    ("n_score", "src/value/tanuki_valuation/score_watcher.py", "post_discord"),
    ("n_macro", "src/market/macro_pulse/05_main.py", "send_discord"),
    ("n_tail", "src/tail/edgar_rss_monitor.py", "send_discord"),
])
def test_every_sender_goes_through_the_one_function(name, rel, func, sent, monkeypatch):
    mod = _load(name, rel)
    getattr(mod, func)("x")
    assert sent == []                                              # 手元の実行では、どのスクリプトの送信も送らない
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    getattr(mod, func)("x")
    assert len(sent) == 1                                          # Actions の中では送る（同じ関数を通る）


def test_system_health_label_says_why_it_was_not_sent(monkeypatch):
    from common import system_health as sh
    assert "手元の実行のため送らない" in sh.discord_notify_label(False)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert "送信失敗" in sh.discord_notify_label(False)


def test_no_other_code_posts_to_discord():
    """Discord に送る処理（Incoming Webhook への POST）は common/notify.py の1か所だけ"""
    files = subprocess.run(["git", "ls-files", "*.py"], cwd=_REPO, capture_output=True, text=True, encoding="utf-8", check=True).stdout.split()
    bad = []
    for f in files:
        if f.startswith(("tests/", "scripts/inventory/", "tools/")) or f.endswith("common/notify.py") or "/tests/" in f:
            continue
        try:
            src = open(os.path.join(_REPO, f), encoding="utf-8").read()
        except OSError:
            continue
        if "api/webhooks" in src or '{"content":' in src or "{'content':" in src:
            bad.append(f)
    assert bad == []
