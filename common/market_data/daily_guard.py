"""Market Data Daily Updateの起動ガード（指示書㉕ STEP A、2026-09-30）。

Market_Data_Daily_Update.ymlは20:47〜23:17 UTCの間に30分おきに起動する（20:17 UTCは2026-10-01に削除）。各起動で、次の2つを判定し、
取得が必要なときだけ run=true を出力する（GitHub Actionsの$GITHUB_OUTPUTに追記する形式）。
  (1) NYSEのその日の引けから20分経っていなければ、何もせず終了する（夏時間・冬時間・短縮取引日は
      calendar_universe.py〈pandas_market_calendarsのXNYS〉で自動判定。休場日も何もしない）
  (2) その日の終値が既にdaily/にそろっていれば、何もせず終了する
      （直近10日に行がある銘柄のうち、その日の終値つきの確定した行〈_provisional でない〉を持つ銘柄が95%以上）
  (3) 例外（2026-11-27、[[MARKETPULSE-REVIEW-EPIC-1]] 順1）: ^N225 は区切りが違い(2)の数に入れないが、Yahooの日足の終値が引けの約39時間後に
      なって入る（common/value_freshness.py の JPX_CONFIRM_LAG）。米国の終値がそろっていても、期待する日本の取引日の行が未保存なら取り直す
      （NYSEの休場日も。以前は米国の休場〈感謝祭等〉と(2)で取り直しが止まり、日経の行が翌営業日以降まで入らなかった）。
      取り直しは期待する日から JPX_RETRY_DAYS 日以内だけ（Yahooに足が無い日で毎回起動し続けない）

使い方: python common/market_data/daily_guard.py [--now 2026-09-29T20:30:00Z]
出力（標準出力）: run=true|false / reason=... / expected_date=YYYY-MM-DD / mode=full|jpx_only
  mode=jpx_only は(3)の起動（日本の行の取り直しだけ）。ワークフローは ^N225 だけを取り、保存した後に自分を取り消して下流
  （Market Pulse・Stonks・TANUKI）を起動しない（下流は「新しいデータを保存した成功の実行」だけで動く作り）。米国の終値の取得（mode=full）とは別
"""
import argparse
import json
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _REPO_ROOT not in sys.path:   # ワークフローは python common/market_data/daily_guard.py で直接動かす
    sys.path.insert(0, _REPO_ROOT)
from common.market_data.calendar_universe import NYSE_CALENDAR_NAME, exchange_schedule  # noqa: E402

BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "daily")
CLOSE_WAIT = timedelta(minutes=20)
COMPLETE_RATIO = 0.95
JPX_RETRY_DAYS = 4
MODE_FULL, MODE_JPX_ONLY = "full", "jpx_only"


def _valid_close(r):
    c = r.get("close")
    return isinstance(c, (int, float)) and not math.isnan(c) and c > 0


def completeness(day: str, base: str = BASE) -> tuple:
    """(その日の終値を持つ銘柄数, 直近10日に行がある銘柄数)。^N225・為替・先物は区切りが違うため数えない。"""
    since = (datetime.strptime(day, "%Y-%m-%d") - timedelta(days=10)).strftime("%Y-%m-%d")
    have = active = 0
    for f in os.listdir(base):
        sym = f[:-5]
        if not f.endswith(".json") or sym in ("^N225", "JPY=X", "CL=F", "GC=F"):
            continue
        try:
            recs = json.load(open(os.path.join(base, f), encoding="utf-8")).get("records", [])
        except Exception:
            continue
        recent = [r for r in recs[-15:] if r.get("date", "") >= since]
        if not recent:
            continue
        active += 1
        # 暫定の行（_provisional。取引時間中などの確定前の値）は「そろっている」に数えない
        # （数えると、確定前に1回取った日は引けの後の起動がすべて止まり、暫定の値のまま残る。2026-12-10 の事故）
        if any(r.get("date") == day and _valid_close(r) and not r.get("_no_yahoo_bar") and not r.get("_provisional") for r in recent):
            have += 1
    return have, active


def jpx_pending(now: datetime, base: str = BASE) -> Optional[str]:
    """^N225 の、期待する日本の取引日（common/value_freshness.py）の行が未保存ならその日付。保存済み・Yahooに足が無い印（_no_yahoo_bar）・
    ^N225.json が無い・期待する日から JPX_RETRY_DAYS 日を過ぎた場合は None"""
    from common import value_freshness as freshness
    exp = freshness.jpx_expected_date(now)
    path = os.path.join(base, "^N225.json")
    if not exp or not os.path.exists(path):
        return None
    if (now.date() - datetime.strptime(exp, "%Y-%m-%d").date()).days > JPX_RETRY_DAYS:
        return None
    try:
        recs = json.load(open(path, encoding="utf-8")).get("records", [])
    except Exception:
        return None
    for r in recs[-10:]:
        if r.get("date") == exp and (_valid_close(r) or r.get("_no_yahoo_bar")):
            return None
    return exp


def decide(now: datetime, base: str = BASE) -> dict:
    ny_day = now.astimezone(ZoneInfo("America/New_York")).date()
    sched = exchange_schedule(NYSE_CALENDAR_NAME, ny_day, ny_day)
    day = ny_day.isoformat()
    if sched.empty:
        pend = jpx_pending(now, base)
        if pend:
            return {"run": "true", "reason": f"NYSE休場日（{day}）だが、^N225の{pend}の足が未保存（日本の行の取り直しだけ）",
                    "expected_date": day, "mode": MODE_JPX_ONLY}
        return {"run": "false", "reason": f"NYSE休場日（{day}）", "expected_date": day}
    close = sched["market_close"].iloc[0].to_pydatetime()
    if now < close + CLOSE_WAIT:
        return {"run": "false", "reason": f"引け（{close:%H:%M} UTC）から20分経っていない", "expected_date": day}
    have, active = completeness(day, base)
    if active and have / active >= COMPLETE_RATIO:
        pend = jpx_pending(now, base)
        if pend:
            return {"run": "true", "reason": f"{day}の終値はそろっているが、^N225の{pend}の足が未保存（{have}/{active}銘柄。日本の行の取り直しだけ）",
                    "expected_date": day, "mode": MODE_JPX_ONLY}
        return {"run": "false", "reason": f"{day}の終値はそろっている（{have}/{active}銘柄）", "expected_date": day}
    return {"run": "true", "reason": f"{day}の終値が未取得（{have}/{active}銘柄）", "expected_date": day, "mode": MODE_FULL}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--now", default=None)
    args = ap.parse_args()
    now = datetime.fromisoformat(args.now.replace("Z", "+00:00")) if args.now else datetime.now(timezone.utc)
    out = decide(now)
    for k, v in out.items():
        print(f"{k}={v}")
    print(f"[guard] {now:%Y-%m-%d %H:%M} UTC: {out['reason']} → run={out['run']}", file=sys.stderr)


if __name__ == "__main__":
    main()
