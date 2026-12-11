"""[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]: ポートフォリオの株価・ドル円は daily の確定した終値だけ。欠けは null、150.0 は使わない。"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.portfolio import backfill_history_prices as bf  # noqa: E402
from src.portfolio.price_source import confirmed_close, day_before, stale_days  # noqa: E402


def _daily(tmp_path, symbol, rows):
    d = tmp_path / "daily"
    d.mkdir(exist_ok=True)
    (d / f"{symbol}.json").write_text(json.dumps({"symbol": symbol, "records": rows}), encoding="utf-8")


def test_provisional_and_no_close_rows_are_not_used(tmp_path):
    _daily(tmp_path, "AAA", [
        {"date": "2026-12-08", "close": 10.0},
        {"date": "2026-12-09", "close": 11.0, "_provisional": True},
        {"date": "2026-12-10", "close": None},
    ])
    assert confirmed_close("AAA", None, str(tmp_path)) == (10.0, "2026-12-08")


def test_as_of_limits_to_that_day_and_before(tmp_path):
    _daily(tmp_path, "AAA", [{"date": "2026-12-08", "close": 10.0}, {"date": "2026-12-10", "close": 12.0}])
    assert confirmed_close("AAA", "2026-12-09", str(tmp_path)) == (10.0, "2026-12-08")
    assert confirmed_close("AAA", "2026-12-07", str(tmp_path)) is None
    assert confirmed_close("NOPE", None, str(tmp_path)) is None


def test_stale_days_and_day_before():
    assert stale_days("2026-12-08", "2026-12-11") == 3
    assert stale_days(None, "2026-12-11") is None
    assert day_before("2026-12-01") == "2026-11-30"


def _snap(date="2026-12-11"):
    return {"date": date, "usdjpy": 150.0, "total_cash_usd": 100.0,
            "positions": {"AAA": {"shares": 2, "cost": 10.0, "value": 99, "price": 99},
                          "BBB": {"shares": 1, "cost": 5.0, "value": 99, "price": 99}}}


def test_backfill_recomputes_from_confirmed_closes(tmp_path):
    _daily(tmp_path, "AAA", [{"date": "2026-12-10", "close": 10.0}])
    _daily(tmp_path, "BBB", [{"date": "2026-12-09", "close": 4.0}])
    _daily(tmp_path, "JPY=X", [{"date": "2026-12-10", "close": 160.0}])
    n = bf.fix_snapshot(_snap(), str(tmp_path))
    assert n["total_equity_usd"] == 24.0 and n["total_assets_usd"] == 124.0
    assert n["total_pnl_usd"] == 24.0 - 15.0
    assert n["usdjpy"] == 160.0 and n["total_assets_jpy"] == 124.0 * 160.0
    assert n["price_date"] == "2026-12-09" and n["stale_days"] == 2 and n["price_missing"] == []


def test_backfill_missing_price_or_fx_gives_null_not_default(tmp_path):
    _daily(tmp_path, "AAA", [{"date": "2026-12-10", "close": 10.0}])      # BBB と JPY=X は無い
    n = bf.fix_snapshot(_snap(), str(tmp_path))
    assert n["price_missing"] == ["BBB"] and n["positions"]["BBB"]["price"] is None
    assert n["total_assets_usd"] is None and n["total_equity_usd"] is None and n["total_pnl_pct"] is None
    assert n["usdjpy"] is None and n["total_assets_jpy"] is None and n["total_cash_jpy"] is None


def test_backfill_is_idempotent(tmp_path):
    _daily(tmp_path, "AAA", [{"date": "2026-12-10", "close": 10.0}])
    _daily(tmp_path, "BBB", [{"date": "2026-12-09", "close": 4.0}])
    _daily(tmp_path, "JPY=X", [{"date": "2026-12-10", "close": 160.0}])
    once = bf.fix_snapshot(_snap(), str(tmp_path))
    assert bf.fix_snapshot(once, str(tmp_path)) == once


def test_snapshot_has_no_default_usdjpy_and_no_hypecore_price():
    src = (ROOT / "src/portfolio/snapshot.py").read_text(encoding="utf-8")
    assert "or 150" not in src and "_poc.json" not in src and "monthly" not in src


def test_portfolio_page_has_no_default_rate_and_skips_null_days():
    html = (ROOT / "docs/portfolio/index.html").read_text(encoding="utf-8")
    assert "let _usdJpy    = null" in html and "= 150;" not in html
    assert "_pick(s => s.total_assets_usd)" in html and "price-date-note" in html


def test_history_prices_match_daily_closes():
    """保存済みの history.json の株価が、再計算（確定の終値）と一致する（過去分の修正が済んでいる）。"""
    h = json.loads((ROOT / "docs/portfolio/data/history.json").read_text(encoding="utf-8"))
    assert h.get("notes"), "修正の注記がある"
    for s in h["snapshots"][-5:]:
        assert bf.fix_snapshot(s)["total_equity_usd"] == pytest.approx(s["total_equity_usd"], rel=1e-9) or s["date"] >= "2026-12-11"


def test_price_source_does_not_import_pandas_chain():
    """Portfolio Snapshot のワークフローには pandas が無い。common.market_data（fetcher→pandas）を import しない。"""
    src = (ROOT / "src/portfolio/price_source.py").read_text(encoding="utf-8")
    assert "from common" not in src and "import common" not in src
    code = "import sys; sys.modules['pandas']=None; sys.path.insert(0, %r); import src.portfolio.price_source, src.portfolio.backfill_history_prices" % str(ROOT)
    assert subprocess.run([sys.executable, "-c", code], capture_output=True).returncode == 0
