"""
common/external_api.py

外部APIの呼び出し口（Grok・SEC・FRED。[[EXTERNAL-API-CLIENT-UNIFY-1]]、2026-10-24）。
そろえるのは通信の部分だけ: 宛先・タイムアウト・再試行（429・5xx・通信の失敗は待って再試行。回数と待ち時間は下の1つの設定）・
失敗の戻り値の形・ログ。プロンプト・モデル・温度・応答の読み方は呼び出し側に残す。

  - Grok（xAI）: grok_request(payload) が応答のJSONを返す。失敗は ExternalApiError。トークンの使用量をログに出し、
    **1つのプロセス（1回のスクリプトの実行）の終わりに1行**を、ワークフローごとの別のファイル
    common/ai_usage/{YYYY-MM}/{ワークフロー名}.jsonl へ追記する（2026-12-24 から。以前の月・日は呼び出しごとの行のまま）。
    行は {ts・run・calls・prompt_tokens・completion_tokens・cost_usd（全部の合計）・labels: {label: {calls・prompt_tokens・
    completion_tokens・cost_usd}}}。プロセスの終わり（atexit・SIGTERM。例外で落ちても、ワークフローの取り消しでも書く）に
    flush_grok_usage() が書く（SIGKILL だけは書けない）。
    （Grok の費用の記録の1か所。ワークフローは環境変数 GITHUB_WORKFLOW、手元は local。ワークフローは自分のファイルだけを commit するので
    ほかのワークフローと衝突しない。書けなくても呼び出しは止めない。集計は scripts/ai_usage_summary.py）。
    Grokが使えないときに画面・データに出す代わりの文は GROK_UNAVAILABLE_TEXT の1つ
  - SEC（EDGAR）: sec_get(url) が応答を返す（404等はそのまま。429・5xxは再試行し、それでもだめなら最後の応答）。
    User-Agent は環境変数 SEC_USER_AGENT_EMAIL から作り、無ければ止める（架空のアドレスで続けない）。毎秒10件の制限を守る
  - FRED: fred_get(path, params) がREST APIの応答のJSONを返す。fred_client() は fredapi の Fred（系列の取得、マクロデータ層）
  - FRB（www.federalreserve.gov）: frb_get(path) が応答を返す（FOMCの予定・声明のページ。404等はそのまま）
  - そのほかの取得元（stooq・Wikipedia・GitHub・RSS・feargreedchart・CNN・Alpha Vantage）: web_get(url, label) が応答を返す
    （404等はそのまま）。requests.get を直接呼ぶのはこのファイルだけ（tests/test_common_path_guard.py が検査する。
    [[COMMON-PATH-GUARD-1]]、2026-11-03）

失敗の形: 通信が最後まで失敗したら ExternalApiError（requests.exceptions.RequestException の仲間なので、
これまでの `except requests.exceptions.RequestException` / `except Exception` で受けられる）。

JSONを期待する呼び出し（expect_json=True。Grok・FREDは常に、SEC・FRBは呼び出し側が渡す）では、2xxなのに中身がJSONとして
読めない応答（空・HTML等）も一時的な失敗として、429・5xxと同じ回数・待ち時間で再試行する。尽きたら ExternalApiError
（理由は「2xx・非JSON」と中身の先頭）。JSONを期待しない呼び出し（テキスト・HTML・XML）の動きは変えない
（[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]、2026-11-03）。
"""

import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import requests

# ── 1つの設定 ────────────────────────────────────────────────────
RETRY_ATTEMPTS = 3                       # 1回目＋再試行2回
RETRY_WAITS_SEC = (2, 5)                 # 再試行の前に待つ秒数（429・5xx・通信の失敗・JSONを期待する呼び出しの2xx・非JSON）
NONJSON_HEAD_CHARS = 60                  # 2xx・非JSONの失敗の理由に残す中身の先頭の文字数
TIMEOUT_SEC = {"grok": 120, "sec": 120, "fred": 30, "frb": 20,   # 2026-10-24 までの呼び出しごとの値の最大（frbは2026-10-26）
               "web": 30}                                         # 2026-11-03 までの呼び出しごとの値（10・15・30秒）の最大
GROK_URL = "https://api.x.ai/v1/chat/completions"
SEC_MIN_INTERVAL_SEC = 0.11              # SECは毎秒10件まで
FRED_URL = "https://api.stlouisfed.org/fred/"
FRB_URL = "https://www.federalreserve.gov"
AI_USAGE_DIR_ENV = "AI_USAGE_LOG_DIR"    # 使用量の記録の置き場（既定は common/ai_usage。テストは conftest で一時の場所に向ける）
AI_USAGE_DEFAULT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ai_usage")
# 費用の単価（USD / 100万トークン。grok-4.3 の実測 MARKETPULSE_POSTMORTEM_STEP0 §9.1）。応答に cost_in_usd_ticks（1e10 で 1 USD）があればそちらを使う
GROK_PRICE_PER_M = {"input": 1.25, "cached_input": 0.20, "output": 2.50}
WEB_USER_AGENT = "Mozilla/5.0"           # web_get で headers を渡さないときの User-Agent
GROK_UNAVAILABLE_TEXT = "AI（Grok）の解説は取得できませんでした"
SEC_USER_AGENT_ENV = "SEC_USER_AGENT_EMAIL"
FRED_API_KEY_ENV = "FRED_API_KEY"


class ExternalApiError(requests.exceptions.RequestException):
    """外部APIの呼び出しが最後まで失敗した（通信の失敗、再試行しても429・5xx、JSONを期待する呼び出しの2xx・非JSON、Grokの2xx以外）。"""


def _retryable(status: int) -> bool:
    return status == 429 or status >= 500


def _nonjson_reason(resp: requests.Response) -> Optional[str]:
    """2xxの応答の中身がJSONとして読めなければ理由（「2xx・非JSON」と中身の先頭）、読めればNone。
    先頭のBOMは許す（FRBの calendar.json）"""
    raw = resp.content or b""
    try:
        json.loads(raw.decode("utf-8-sig"))
        return None
    except (ValueError, UnicodeDecodeError):
        head = raw[:NONJSON_HEAD_CHARS * 4].decode("utf-8", "replace")[:NONJSON_HEAD_CHARS]
        return f"HTTP {resp.status_code}・2xx・非JSON（{len(raw)}バイト、先頭: {head!r}）"


def _request(kind: str, method: str, url: str, label: str, expect_json: bool = False, **kw) -> requests.Response:
    """再試行つきの1回の呼び出し。429・5xxで尽きたら最後の応答を返し、通信の失敗で尽きたら ExternalApiError。
    expect_json: 2xxで中身がJSONとして読めない応答も再試行し、尽きたら ExternalApiError（判定はここの1か所）"""
    last_resp: Optional[requests.Response] = None
    last_err = ""
    for i in range(RETRY_ATTEMPTS):
        try:
            send = requests.post if method == "POST" else requests.get
            resp = send(url, timeout=TIMEOUT_SEC[kind], **kw)
        except requests.exceptions.RequestException as e:
            last_resp, last_err = None, f"{type(e).__name__}: {e}"
        else:
            if not _retryable(resp.status_code):
                bad = _nonjson_reason(resp) if expect_json and 200 <= resp.status_code < 300 else None
                if bad is None:
                    return resp
                last_resp, last_err = None, bad
            else:
                last_resp, last_err = resp, f"HTTP {resp.status_code}"
        if i < RETRY_ATTEMPTS - 1:
            wait = RETRY_WAITS_SEC[min(i, len(RETRY_WAITS_SEC) - 1)]
            print(f"  [{kind}] {label}: {last_err} → {wait}秒待って再試行（{i + 2}/{RETRY_ATTEMPTS}）")
            time.sleep(wait)
    print(f"  [{kind}] {label}: {RETRY_ATTEMPTS}回とも失敗（{last_err}）")
    if last_resp is not None:
        return last_resp
    raise ExternalApiError(f"{label}: {last_err}")


# ── Grok ─────────────────────────────────────────────────────────
def grok_request(payload: Dict[str, Any], label: str, api_key: Optional[str] = None) -> Dict[str, Any]:
    """Grok（xAI の chat completions）に payload をそのまま送り、応答のJSONを返す。2xx以外・通信の失敗は ExternalApiError。"""
    key = api_key if api_key is not None else os.environ.get("XAI_API_KEY", "")
    if not key:
        raise ExternalApiError(f"{label}: XAI_API_KEY が無い")
    resp = _request("grok", "POST", GROK_URL, f"Grok {label}", expect_json=True,
                    headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"}, json=payload)
    if not 200 <= resp.status_code < 300:
        raise ExternalApiError(f"{label}: HTTP {resp.status_code} {resp.text[:200]}")
    data = resp.json()
    u = data.get("usage") or {}
    print(f"  [grok] {label}: model={payload.get('model')} prompt_tokens={u.get('prompt_tokens')} "
          f"completion_tokens={u.get('completion_tokens')} total_tokens={u.get('total_tokens')}")
    _log_grok_usage(label, payload.get("model"), u)
    return data


def grok_cost_usd(usage: Dict[str, Any]) -> Optional[float]:
    """応答の usage から概算の費用（USD）。cost_in_usd_ticks があればそれ、無ければ単価×トークン（推論のトークンは出力に含まれる）。"""
    ticks = usage.get("cost_in_usd_ticks")
    if isinstance(ticks, (int, float)):
        return round(ticks / 1e10, 6)
    prompt, out = usage.get("prompt_tokens"), usage.get("completion_tokens")
    if not isinstance(prompt, (int, float)) or not isinstance(out, (int, float)):
        return None
    cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
    reasoning = (usage.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0
    p = GROK_PRICE_PER_M
    return round(((prompt - cached) * p["input"] + cached * p["cached_input"] + (out + reasoning) * p["output"]) / 1e6, 6)


_USAGE_ACC: Dict[tuple, Dict[str, Any]] = {}      # (使用量のフォルダ, ワークフローの名前) → このプロセスの合計
_USAGE_HOOKED = [False]


def _log_grok_usage(label: str, model: Optional[str], usage: Dict[str, Any]) -> None:
    """Grok の1回の呼び出しの使用量を、このプロセスの合計に足す（書くのはプロセスの終わりの flush_grok_usage の1行）。"""
    try:
        d = os.environ.get(AI_USAGE_DIR_ENV) or AI_USAGE_DEFAULT_DIR
        slug = re.sub(r"[^A-Za-z0-9_-]+", "_", os.environ.get("GITHUB_WORKFLOW") or "local").strip("_") or "local"
        acc = _USAGE_ACC.setdefault((d, slug), {"run": os.environ.get("GITHUB_RUN_ID", ""), "labels": {}})
        s = acc["labels"].setdefault(label, {"calls": 0, "prompt_tokens": 0, "completion_tokens": 0, "cost_usd": 0.0})
        s["calls"] += 1
        s["prompt_tokens"] += usage.get("prompt_tokens") or 0
        s["completion_tokens"] += usage.get("completion_tokens") or 0
        s["cost_usd"] = round(s["cost_usd"] + (grok_cost_usd(usage) or 0.0), 6)
        _hook_usage_flush()
    except Exception as e:      # 記録の失敗で呼び出しを止めない
        print(f"  [grok] 使用量の記録に失敗（呼び出しは成功）: {e}")


def _hook_usage_flush() -> None:
    """プロセスの終わり（atexit）と SIGTERM（ワークフローの取り消し）で flush_grok_usage を呼ぶ。1回だけ。"""
    if _USAGE_HOOKED[0]:
        return
    _USAGE_HOOKED[0] = True
    import atexit
    atexit.register(flush_grok_usage)
    try:
        import signal
        if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL:
            def _on_term(signum, frame):
                flush_grok_usage()
                signal.signal(signal.SIGTERM, signal.SIG_DFL)
                os.kill(os.getpid(), signal.SIGTERM)
            signal.signal(signal.SIGTERM, _on_term)
    except (ValueError, OSError, AttributeError):
        pass


def flush_grok_usage() -> None:
    """たまった合計を、ワークフローごとのファイルに1行（プロセスごと）で書き、合計を空にする。書けなくても止めない。"""
    items = list(_USAGE_ACC.items())
    _USAGE_ACC.clear()
    for (d, slug), acc in items:
        try:
            labels = acc["labels"]
            if not labels:
                continue
            now = datetime.now(timezone.utc)
            row = {"ts": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "run": acc["run"],
                   "calls": sum(v["calls"] for v in labels.values()),
                   "prompt_tokens": sum(v["prompt_tokens"] for v in labels.values()),
                   "completion_tokens": sum(v["completion_tokens"] for v in labels.values()),
                   "cost_usd": round(sum(v["cost_usd"] for v in labels.values()), 6), "labels": labels}
            dd = os.path.join(d, now.strftime("%Y-%m"))
            os.makedirs(dd, exist_ok=True)
            with open(os.path.join(dd, slug + ".jsonl"), "a", encoding="utf-8", newline="\n") as f:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
        except OSError as e:
            print(f"  [grok] 使用量の記録に失敗（呼び出しは成功）: {e}")


def grok_text(messages: list, model: str, label: str, api_key: Optional[str] = None, **params) -> str:
    """messages・model・その他の引数（temperature・max_tokens 等）で Grok を呼び、最初の答えの文字を返す。失敗は ExternalApiError。"""
    data = grok_request({"model": model, "messages": messages, **params}, label, api_key=api_key)
    return data["choices"][0]["message"]["content"]


def grok_messages(user_prompt: str, system_prompt: str = "") -> list:
    """system（あれば）と user の2つの発言。"""
    return ([{"role": "system", "content": system_prompt}] if system_prompt else []) + [{"role": "user", "content": user_prompt}]


# ── SEC ──────────────────────────────────────────────────────────
_SEC_LAST_AT = [0.0]


def sec_user_agent() -> str:
    """SECに名乗る User-Agent（"On-a-journey <連絡先のメール>"）。環境変数 SEC_USER_AGENT_EMAIL が無ければ止める。"""
    email = os.environ.get(SEC_USER_AGENT_ENV, "").strip()
    if not email:
        raise SystemExit(f"[ERROR] 環境変数 {SEC_USER_AGENT_ENV} が無い。SECは連絡先のメールを User-Agent に求める"
                         "（GitHub Actions は secrets.SEC_USER_AGENT_EMAIL、手元は CLAUDE_CODE_START.md の手順）")
    return f"On-a-journey {email}"


def sec_get(url: str, label: str = "", params: Optional[dict] = None, expect_json: bool = False) -> requests.Response:
    """SEC（www.sec.gov・data.sec.gov）から取る。毎秒10件の制限を守る。404等はそのまま返し、呼び出し側が読む。
    expect_json: JSONを読む呼び出し（submissions・companyfacts・company_tickers.json・index.json等）は True"""
    headers = {"User-Agent": sec_user_agent(), "Accept-Encoding": "gzip, deflate"}
    wait = SEC_MIN_INTERVAL_SEC - (time.monotonic() - _SEC_LAST_AT[0])
    if wait > 0:
        time.sleep(wait)
    try:
        return _request("sec", "GET", url, f"SEC {label or url}", expect_json=expect_json, headers=headers, params=params)
    finally:
        _SEC_LAST_AT[0] = time.monotonic()


# ── FRED ─────────────────────────────────────────────────────────
_FRED_CLIENT = [None]


def _fred_key(api_key: Optional[str] = None) -> str:
    key = api_key if api_key else os.environ.get(FRED_API_KEY_ENV, "")
    if not key:
        raise RuntimeError(f"{FRED_API_KEY_ENV} not set.")
    return key


def fred_get(path: str, params: Optional[dict] = None, api_key: Optional[str] = None) -> Dict[str, Any]:
    """FREDのREST API（https://api.stlouisfed.org/fred/<path>）の応答のJSON。2xx以外・通信の失敗は ExternalApiError。"""
    q = dict(params or {})
    q.update(api_key=_fred_key(api_key), file_type="json")
    resp = _request("fred", "GET", FRED_URL + path, f"FRED {path}", expect_json=True, params=q)
    if not 200 <= resp.status_code < 300:
        raise ExternalApiError(f"FRED {path}: HTTP {resp.status_code}")
    return resp.json()


def fred_client():
    """fredapi の Fred（プロセスで1つ。系列の値の取得、common/macro_data/fetcher.py）。キーが無ければ RuntimeError。"""
    if _FRED_CLIENT[0] is None:
        from fredapi import Fred
        _FRED_CLIENT[0] = Fred(api_key=_fred_key())
    return _FRED_CLIENT[0]


# ── FRB ──────────────────────────────────────────────────────────
def frb_get(path: str, label: str = "", expect_json: bool = False) -> requests.Response:
    """FRB（https://www.federalreserve.gov<path>）のページ。404等はそのまま返し、呼び出し側が読む。
    MACRO PULSEのFOMCの予定（fomccalendars.htm）と声明（[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]、2026-10-26）。
    expect_json: JSONを読む呼び出し（Market Pulseの /json/calendar.json）は True"""
    return _request("frb", "GET", FRB_URL + path, f"FRB {label or path}", expect_json=expect_json,
                    headers={"User-Agent": "Mozilla/5.0"})


# ── そのほかの取得元 ─────────────────────────────────────────────
def web_get(url: str, label: str, headers: Optional[dict] = None, params: Optional[dict] = None,
            expect_json: bool = False) -> requests.Response:
    """Grok・SEC・FRED・FRB 以外の取得元（stooq・Wikipedia・GitHub・RSS・feargreedchart・CNN・Alpha Vantage）から取る。
    404等はそのまま返し、呼び出し側が読む（raise_for_status 等）。headers を渡さなければ User-Agent は WEB_USER_AGENT。
    expect_json: 応答をJSONとして読む呼び出しは True（2xx・非JSONも再試行する）"""
    return _request("web", "GET", url, f"WEB {label}", expect_json=expect_json,
                    headers=headers if headers is not None else {"User-Agent": WEB_USER_AGENT}, params=params)
