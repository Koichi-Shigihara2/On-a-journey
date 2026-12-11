"""ポートフォリオの株価・ドル円の元（[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]、2026-12-11）。

`common/market_data/daily` の**確定した終値だけ**を使う（`_provisional` の足・終値の無い足は使わない）。
取れないときは None（0 や既定値で埋めない）。株価の日付と古さ（営業日でなく暦日）も返す。
"""
import json
import os
from datetime import date as _date, timedelta as _timedelta
from pathlib import Path
from typing import Optional, Tuple

# common.market_data を import すると fetcher 経由で pandas が要る。Portfolio Snapshot のワークフローには pandas が無いので、
# daily/{SYMBOL}.json を直接読む（足なしの印 `_no_yahoo_bar` の行は reader と同じく除く）
MARKET_DATA_DIR = str(Path(__file__).resolve().parents[2] / "common" / "market_data")


def _resolve_base_dir(base_dir: Optional[str]) -> str:
    return base_dir if base_dir is not None else MARKET_DATA_DIR


def _load_daily_payload(symbol: str, base_dir: str) -> dict:
    path = os.path.join(base_dir, "daily", f"{symbol}.json")
    try:
        with open(path, encoding="utf-8") as f:
            payload = json.load(f)
    except (OSError, ValueError):
        return {"records": []}
    recs = payload.get("records") if isinstance(payload, dict) else None
    return {"records": [r for r in (recs or []) if not r.get("_no_yahoo_bar")]}

USDJPY_SYMBOL = "JPY=X"


def confirmed_close(symbol: str, as_of: Optional[str] = None,
                    base_dir: Optional[str] = None) -> Optional[Tuple[float, str]]:
    """as_of（YYYY-MM-DD。省略で最新）以前で、確定した終値を持つ最新の足の (終値, 日付)。無ければ None。"""
    base = _resolve_base_dir(base_dir)
    best = None
    for r in _load_daily_payload(symbol.upper(), base).get("records", []):
        c = r.get("close")
        d = r.get("date", "")
        if r.get("_provisional") or not (isinstance(c, (int, float)) and c == c and c > 0):
            continue
        if as_of and d > as_of:
            continue
        if best is None or d > best[1]:
            best = (round(float(c), 4), d)
    return best


def day_before(d: str) -> str:
    return (_date.fromisoformat(d) - _timedelta(days=1)).isoformat()


def stale_days(price_date: Optional[str], snapshot_date: str) -> Optional[int]:
    if not price_date:
        return None
    return (_date.fromisoformat(snapshot_date) - _date.fromisoformat(price_date)).days


def usdjpy_close(as_of: Optional[str] = None, base_dir: Optional[str] = None):
    return confirmed_close(USDJPY_SYMBOL, as_of, base_dir)
