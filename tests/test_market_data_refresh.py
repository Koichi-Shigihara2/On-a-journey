"""確定後の取り直し（[[DAILY-BAR-REFRESH-1]]）: fetcher.refresh_recent_daily_rows と fetch_daily_prices への組み込み。

AAPL の 2026-11-02（月）の確定時刻は 21:00Z（冬時間の 16:00 ET）。引けの24時間以内＝11-03 21:00Z まで。"""
import json
import os
import sys
from datetime import datetime, timezone

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from common.market_data import fetcher  # noqa: E402

EARLY = datetime(2026, 11, 3, 10, 0, tzinfo=timezone.utc)    # 11-02 の引けの約13時間後（24時間以内）
LATE = datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc)     # 引けの約37時間後（24時間より後）


SETTLED = "2026-11-03T21:30:00Z"   # 前の値を取った時刻が、確定時刻（11-02 21:00Z）の24時間より後（+24.5時間）
FIRST = "2026-11-03T00:30:00Z"     # 前の値を取った時刻が、確定の直後（+3.5時間）。Daily の1回目の取得


def _bar(d, close, vol=1000, hi=None, lo=None):
    return {"date": d, "open": close, "high": hi if hi is not None else close + 1, "low": lo if lo is not None else close - 1,
            "close": close, "volume": vol}


def _seed(base, sym, rows):
    os.makedirs(os.path.join(base, "daily"), exist_ok=True)
    with open(os.path.join(base, "daily", f"{sym}.json"), "w", encoding="utf-8") as f:
        json.dump({"symbol": sym, "records": rows}, f)


def _read(base, sym):
    with open(os.path.join(base, "daily", f"{sym}.json"), encoding="utf-8") as f:
        return {r["date"]: r for r in json.load(f)["records"]}


def _log(base):
    p = os.path.join(base, fetcher.DAILY_REJECT_LOG)
    return json.load(open(p, encoding="utf-8"))["entries"] if os.path.exists(p) else []


def test_within_24h_overwrites_without_ledger(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0, vol=1000, hi=101.0)])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=1100, hi=101.2)], base, EARLY)
    got = _read(base, "AAPL")["2026-11-02"]
    assert res == {"refreshed": ["2026-11-02"], "ledger": [], "conflict": []}
    assert got["volume"] == 1100 and got["high"] == 101.2 and "_corrections" not in got


def test_after_24h_overwrites_and_records_ledger_with_reason_auto_refresh(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [{**_bar("2026-11-02", 100.0, vol=1000), "_fetched_at": SETTLED}])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=1100)], base, LATE)
    got = _read(base, "AAPL")["2026-11-02"]
    assert res["ledger"] == ["2026-11-02"] and got["volume"] == 1100
    c = got["_corrections"]
    assert len(c) == 1 and c[0]["reason"] == "auto_refresh" and c[0]["prev"] == {"volume": 1000}


def test_value_settling_after_first_fetch_is_not_in_ledger(tmp_path):
    """Daily の2回目の取得（引けの約+24.5時間）で、1回目の値が確定しただけの動きは台帳に載せない（2026-12-09、565行）。取り直しそのものはする"""
    base = str(tmp_path)
    _seed(base, "AAPL", [{**_bar("2026-11-02", 100.0, vol=1000, hi=101.0), "_fetched_at": FIRST}])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=1100, hi=101.2)], base, LATE)
    got = _read(base, "AAPL")["2026-11-02"]
    assert res == {"refreshed": ["2026-11-02"], "ledger": [], "conflict": []}
    assert got["volume"] == 1100 and got["high"] == 101.2 and "_corrections" not in got
    assert got["_fetched_at"] == "2026-11-04T10:00:00Z"
    # 次に動いたとき（前の値を取ったのが確定の24時間より後）は台帳に載る
    res2 = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=1200, hi=101.2)], base, LATE)
    assert res2["ledger"] == ["2026-11-02"]


def test_row_without_fetched_at_is_refreshed_but_not_in_ledger(tmp_path):
    """前の取得の時刻が行に無い（この欄の前の行）ときは、いつ取った値か分からないので台帳に載せない"""
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0, vol=1000)])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=1100)], base, LATE)
    assert res == {"refreshed": ["2026-11-02"], "ledger": [], "conflict": []}
    assert "_corrections" not in _read(base, "AAPL")["2026-11-02"]


def test_same_values_change_nothing(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0)])
    before = _read(base, "AAPL")
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0)], base, LATE)
    assert res == {"refreshed": [], "ledger": [], "conflict": []} and _read(base, "AAPL") == before


def test_close_over_1pct_is_not_overwritten_but_marked_and_logged(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0)])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 102.0)], base, LATE)
    got = _read(base, "AAPL")["2026-11-02"]
    assert res["conflict"] == ["2026-11-02"] and res["refreshed"] == []
    assert got["close"] == 100.0 and got[fetcher.REFRESH_CONFLICT_MARK] is True
    assert _log(base) and _log(base)[0]["fields"]["close"] == {"old": 100.0, "new": 102.0}


def test_close_within_1pct_is_overwritten(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0)])
    res = fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.4)], base, LATE)
    assert res["refreshed"] == ["2026-11-02"] and _read(base, "AAPL")["2026-11-02"]["close"] == 100.4


def test_zero_volume_index_row_is_filled(tmp_path):
    """保存した時に出来高が0だった行は、後で Yahoo が出来高を持てば埋まる（^NYA・^RUT は出来高なし扱いのため別のテスト）"""
    base = str(tmp_path)
    _seed(base, "SPY", [_bar("2026-11-02", 650.0, vol=0)])
    res = fetcher.refresh_recent_daily_rows("SPY", [_bar("2026-11-02", 650.0, vol=34491100)], base, EARLY)
    assert res["refreshed"] == ["2026-11-02"] and _read(base, "SPY")["2026-11-02"]["volume"] == 34491100


def test_only_last_two_trading_days_are_refreshed(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-10-29", 90.0, vol=1), _bar("2026-10-30", 95.0, vol=1), _bar("2026-11-02", 100.0, vol=1)])
    bars = [_bar("2026-10-29", 90.0, vol=2), _bar("2026-10-30", 95.0, vol=2), _bar("2026-11-02", 100.0, vol=2)]
    res = fetcher.refresh_recent_daily_rows("AAPL", bars, base, LATE)
    got = _read(base, "AAPL")
    assert res["refreshed"] == ["2026-10-30", "2026-11-02"] and got["2026-10-29"]["volume"] == 1


def test_untouched_rows_provisional_manual_correction_futures_and_unfinished_bar(tmp_path):
    base = str(tmp_path)
    manual = {**_bar("2026-11-02", 100.0), "_corrections": [{"reason": "manual", "prev": {}}]}
    _seed(base, "AAPL", [manual])
    assert fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=5)], base, LATE)["refreshed"] == []
    _seed(base, "GC=F", [_bar("2026-11-02", 100.0)])
    assert fetcher.refresh_recent_daily_rows("GC=F", [_bar("2026-11-02", 100.0, vol=5)], base, LATE)["refreshed"] == []
    _seed(base, "MSFT", [{**_bar("2026-11-02", 100.0), "_provisional": True}])
    assert fetcher.refresh_recent_daily_rows("MSFT", [_bar("2026-11-02", 100.0, vol=5)], base, LATE)["refreshed"] == []
    # 確定時刻の前の足（取得の時点でまだ引けていない）は、確定の行を動かさない
    _seed(base, "NVDA", [_bar("2026-11-02", 100.0)])
    before_close = datetime(2026, 11, 2, 18, 0, tzinfo=timezone.utc)
    assert fetcher.refresh_recent_daily_rows("NVDA", [_bar("2026-11-02", 100.0, vol=5)], base, before_close)["refreshed"] == []


def test_ledger_accumulates_and_keeps_previous_corrections(tmp_path):
    base = str(tmp_path)
    prev = {**_bar("2026-11-02", 100.0), "_fetched_at": SETTLED, "_corrections": [{"reason": "auto_refresh", "prev": {"volume": 1}}]}
    _seed(base, "AAPL", [prev])
    fetcher.refresh_recent_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=2000)], base, LATE)
    c = _read(base, "AAPL")["2026-11-02"]["_corrections"]
    assert [x["reason"] for x in c] == ["auto_refresh", "auto_refresh"] and c[1]["prev"] == {"volume": 1000}


def test_fetch_daily_prices_refreshes_and_reports_counts(tmp_path, monkeypatch):
    base = str(tmp_path)
    _seed(base, "AAPL", [{**_bar("2026-11-02", 100.0, vol=1000), "_fetched_at": SETTLED}])
    monkeypatch.setattr(fetcher, "_download_historical_bars",
                        lambda syms, period="5d", start=None: {"AAPL": [_bar("2026-11-02", 100.0, vol=1100)]})
    monkeypatch.setattr(fetcher, "_retry_missing_closes", lambda h, **k: {"still_missing": []})
    res = fetcher.fetch_daily_prices(["AAPL"], base_dir=base, now=LATE)
    assert res["status"] == "fetched" and res["refreshed_rows"] == 1 and res["refresh_ledger_rows"] == 1
    assert res["refresh_close_conflicts"] == 0 and res["rejected_overwrites"] == 0
    assert _read(base, "AAPL")["2026-11-02"]["volume"] == 1100


def test_writer_still_refuses_unknown_reason_and_plain_overwrite(tmp_path):
    base = str(tmp_path)
    _seed(base, "AAPL", [_bar("2026-11-02", 100.0)])
    out = fetcher.write_daily_rows("AAPL", [_bar("2026-11-02", 100.0, vol=7)], base, now=LATE)
    assert out["rejected"] == ["2026-11-02"] and _read(base, "AAPL")["2026-11-02"]["volume"] == 1000


# ── ^NYA・^RUT の出来高は「無し」（Yahooが ^GSPC と同じ数字を返す。2026-12-04） ──
def test_no_volume_symbols_are_not_refreshed_in_volume_but_other_fields_are(tmp_path):
    base = str(tmp_path)
    for s in fetcher.NO_VOLUME_SYMBOLS:
        _seed(base, s, [_bar("2026-11-02", 20000.0, vol=0, hi=20010.0)])
        res = fetcher.refresh_recent_daily_rows(s, [_bar("2026-11-02", 20000.0, vol=5520150000, hi=20020.0)], base, LATE)
        got = _read(base, s)["2026-11-02"]
        assert got["volume"] == 0 and got["high"] == 20020.0 and res["refreshed"] == ["2026-11-02"]


def test_no_volume_symbols_volume_only_difference_changes_nothing(tmp_path):
    base = str(tmp_path)
    _seed(base, "^RUT", [_bar("2026-11-02", 2400.0, vol=0)])
    before = _read(base, "^RUT")
    res = fetcher.refresh_recent_daily_rows("^RUT", [_bar("2026-11-02", 2400.0, vol=5520150000)], base, LATE)
    assert res == {"refreshed": [], "ledger": [], "conflict": []} and _read(base, "^RUT") == before


def test_fetch_daily_prices_saves_zero_volume_for_no_volume_symbols(tmp_path, monkeypatch):
    base = str(tmp_path)
    monkeypatch.setattr(fetcher, "_download_historical_bars",
                        lambda syms, period="5d", start=None: {"^NYA": [_bar("2026-11-02", 20000.0, vol=5520150000)]})
    monkeypatch.setattr(fetcher, "_retry_missing_closes", lambda h, **k: {"still_missing": []})
    fetcher.fetch_daily_prices(["^NYA"], base_dir=base, now=LATE)
    assert _read(base, "^NYA")["2026-11-02"]["volume"] == 0


def test_reader_returns_no_volume_for_no_volume_symbols(tmp_path):
    from common.market_data import reader
    base = str(tmp_path)
    for s in ("^NYA", "^RUT"):
        _seed(base, s, [_bar("2026-11-02", 100.0, vol=999), _bar("2026-11-03", 101.0, vol=998)])
        assert reader.get_latest_price(s, base_dir=base)["volume"] is None
        assert all(r["volume"] is None for r in reader.get_price_series(s, days=5, base_dir=base))
    _seed(base, "^GSPC", [_bar("2026-11-02", 100.0, vol=999)])
    assert reader.get_latest_price("^GSPC", base_dir=base)["volume"] == 999


def test_index_and_dollar_index_volume_is_not_refreshed_but_prices_are(tmp_path):
    """^で始まる指数と DX-Y.NYB は、出来高を上書きしない（open・high・low・close は取り直す）。出来高の差だけなら何も変えない"""
    base = str(tmp_path)
    for s in ("^GSPC", "^IXIC", "^DJI", "^VIX", "DX-Y.NYB"):
        _seed(base, s, [_bar("2026-11-02", 100.0, vol=3000, hi=101.0)])
        res = fetcher.refresh_recent_daily_rows(s, [_bar("2026-11-02", 100.0, vol=5200, hi=101.3)], base, LATE)
        got = _read(base, s)["2026-11-02"]
        assert got["volume"] == 3000 and got["high"] == 101.3 and res["refreshed"] == ["2026-11-02"], s
        _seed(base, s, [_bar("2026-11-02", 100.0, vol=3000)])
        only_vol = fetcher.refresh_recent_daily_rows(s, [_bar("2026-11-02", 100.0, vol=5200)], base, LATE)
        assert only_vol == {"refreshed": [], "ledger": [], "conflict": []} and _read(base, s)["2026-11-02"]["volume"] == 3000, s


def test_etf_and_stock_volume_is_still_refreshed(tmp_path):
    base = str(tmp_path)
    for s in ("SPY", "AAPL"):
        _seed(base, s, [_bar("2026-11-02", 100.0, vol=3000)])
        fetcher.refresh_recent_daily_rows(s, [_bar("2026-11-02", 100.0, vol=3100)], base, LATE)
        assert _read(base, s)["2026-11-02"]["volume"] == 3100


def test_index_volume_only_difference_is_not_logged_as_rejected_but_other_fields_are(tmp_path):
    base = str(tmp_path)
    for s in ("^GSPC", "DX-Y.NYB"):
        _seed(base, s, [_bar("2026-11-02", 100.0, vol=3000)])
        out = fetcher.write_daily_rows(s, [_bar("2026-11-02", 100.0, vol=5200)], base, now=LATE)
        assert out["rejected"] == [] and out["unchanged"] == ["2026-11-02"] and _read(base, s)["2026-11-02"]["volume"] == 3000
    assert _log(base) == []
    # 出来高以外の欄も違えば、今までどおり拒んで記録する。株・ETFの出来高だけの差も今までどおり
    out = fetcher.write_daily_rows("^GSPC", [_bar("2026-11-02", 100.0, vol=5200, hi=105.0)], base, now=LATE)
    assert out["rejected"] == ["2026-11-02"] and len(_log(base)) == 1
    _seed(base, "SPY", [_bar("2026-11-02", 100.0, vol=3000)])
    out = fetcher.write_daily_rows("SPY", [_bar("2026-11-02", 100.0, vol=5200)], base, now=LATE)
    assert out["rejected"] == ["2026-11-02"] and len(_log(base)) == 2


def test_repair_default_symbols_excludes_files_outside_the_fetch_universe(tmp_path, monkeypatch):
    base = str(tmp_path)
    for s in ("AAPL", "SPY", "AVB"):
        _seed(base, s, [_bar("2026-11-02", 100.0)])
    monkeypatch.setattr(fetcher, "get_default_symbol_universe", lambda base_dir=None: ["AAPL", "SPY", "MSFT"])
    assert fetcher.repair_default_symbols(base) == ["AAPL", "SPY"]
