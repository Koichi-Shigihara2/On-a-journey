"""Discord への送信の1か所（2026-11-29）。

背景: 手元で System Health を動かしたとき、手元の環境変数 DISCORD_WEB_HOOK で本物の Discord に確認前の仮の結果が2通飛んだ（11-29）。
送信する関数が5つ（SEC監査・System Health〈audit の関数を共用〉・β更新・判定の変化・MACRO PULSE のリマインド・TAIL の RSS）に
別々にあり、どれも「環境変数があれば送る」だったため。

決まり:
  - 送るのは、GitHub Actions の中（GITHUB_ACTIONS=true）か、明示の `--notify` を付けた実行のときだけ
  - それ以外（手元の実行・テスト）は送らず、スキップしたことを標準エラーに出す
  - 送る関数はここの post_discord だけ。各スクリプトの post_discord・send_discord はこれを呼ぶ薄い入口
  - 各スクリプトの main() は先頭で consume_notify_flag() を呼ぶ（sys.argv から `--notify` を取り除き、送信を許す）
"""
from __future__ import annotations

import json
import os
import sys

NOTIFY_FLAG = "--notify"
USER_AGENT = "On-a-journey-notifier/1.0"
_explicit = False


def enable_explicit(on: bool = True) -> None:
    """明示の送信を許す／許さない（`--notify`。テストでは元に戻す）"""
    global _explicit
    _explicit = on


def consume_notify_flag(argv=None) -> bool:
    """argv（既定 sys.argv）に `--notify` があれば取り除き、送信を許す。あったかどうかを返す。
    各スクリプトの main() の先頭で呼ぶ（以降の引数の解釈に `--notify` が混ざらないように取り除く）"""
    argv = sys.argv if argv is None else argv
    if NOTIFY_FLAG in argv:
        while NOTIFY_FLAG in argv:
            argv.remove(NOTIFY_FLAG)
        enable_explicit(True)
        return True
    return False


def notify_allowed() -> bool:
    """送ってよい実行か: GitHub Actions の中、または明示の --notify"""
    return os.environ.get("GITHUB_ACTIONS", "").lower() == "true" or _explicit


def skip_label() -> str:
    return "手元の実行のため送らない（GitHub Actions の中か --notify のときだけ送る）"


def post_discord(message: str, env_name: str = "DISCORD_WEB_HOOK", timeout: int = 10) -> bool:
    """Discord の Incoming Webhook に送る。送れたら True。送らなかった（手元の実行・URL未設定・本文が空）・失敗は False。
    webhook の URL（トークンを含む）は出力しない"""
    if not message:
        return False
    if not notify_allowed():
        print(f"Discord通知: {skip_label()}", file=sys.stderr)
        return False
    webhook = os.environ.get(env_name, "")
    if not webhook:
        return False
    try:
        import urllib.error
        import urllib.request
        payload = json.dumps({"content": message}).encode("utf-8")
        # [[DISCORD-NOTIFY-403-SILENT-1]]: User-Agent未指定だと urllib 既定の "Python-urllib/x.y" が付き、Discord 前段の
        # Cloudflare に error code 1010（HTTP 403）で拒否され通知が一度も届いていなかった
        req = urllib.request.Request(webhook, data=payload, method="POST",
                                     headers={"Content-Type": "application/json", "User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status in (200, 204)
    except urllib.error.HTTPError as e:
        print(f"Discord送信エラー: HTTP {e.code}", file=sys.stderr)
        return False
    except Exception as e:  # noqa: BLE001
        print(f"Discord送信エラー: {type(e).__name__}", file=sys.stderr)
        return False
