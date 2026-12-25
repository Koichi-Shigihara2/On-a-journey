"""src/market/rates/credit_single.py（個別企業の倒産距離と届出の印）の決まりを固定する。"""
import json
import math
import os
import sys
from datetime import date, timedelta

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from src.market.rates import credit_single as cs  # noqa: E402


def _prices(n=600, start=100.0, drift=0.0, vol=0.02, seed=1):
    import random
    rnd = random.Random(seed)
    d, p, out = date(2024, 1, 1), start, []
    while len(out) < n:
        if d.weekday() < 5:
            p *= math.exp(drift + rnd.gauss(0, vol))
            out.append((d, p))
        d += timedelta(days=1)
    return out


def _store(assets, equity, current, shares, filed="2025-12-01"):
    row = lambda v: [{"end": "2025-09-30", "filed": filed, "val": v}]
    return {"fields": {"Assets": row(assets), "Equity": row(equity), "CurrentLiabilities": row(current), "SharesBasic": row(shares)}}


def test_filed_series_takes_latest_end_per_filing():
    rows = cs.filed_series([{"end": "2023-06-30", "filed": "2023-11-01", "val": 1},
                            {"end": "2023-09-30", "filed": "2023-11-01", "val": 2},
                            {"end": "2023-03-31", "filed": "2023-05-01", "val": 3}])
    assert [r[1] for r in rows] == [3.0, 2.0]


def test_shares_fall_back_to_diluted():
    f = {"SharesBasic": [], "SharesDiluted": [{"end": "2023-09-30", "filed": "2023-11-01", "val": 10}]}
    assert cs.shares_series(f)[0][1] == 10.0


def test_low_debt_company_is_ok_and_dd_is_high():
    r = cs.company("AAA", _store(1000e6, 900e6, 50e6, 10e6), _prices(vol=0.01), False, [], [])
    assert r["status"] == "ok" and r["dd"] > 3 and r["lev"] < 0.5


def test_high_debt_volatile_company_is_warn():
    r = cs.company("BBB", _store(10000e6, 500e6, 3000e6, 10e6), _prices(start=50, vol=0.05, drift=-0.002), False, [], [])
    assert r["status"] == "warn" and r["dd"] < cs.TH_DD and r["lev"] >= cs.TH_LEVERAGE
    assert any("1.5" in x for x in r["reasons"])


def test_low_debt_but_volatile_is_not_warn():
    # 借金が小さいと、倒産距離が低くても要注意にしない（借金÷時価総額 0.5 の線）
    r = cs.company("CCC", _store(1000e6, 950e6, 30e6, 100e6), _prices(start=5, vol=0.08, drift=-0.003), False, [], [])
    assert r["lev"] < cs.TH_LEVERAGE and r["status"] == "ok"


def test_flag_drop_rule():
    rows = [{"dd": 5.0, "lev": 1.0}] * 27 + [{"dd": 2.2, "lev": 1.0}]
    on, reasons, chg = cs.flag(rows)
    assert on and chg == -2.8 and any("26週" in x for x in reasons)
    on, _, _ = cs.flag([{"dd": 5.0, "lev": 1.0}] * 27 + [{"dd": 2.6, "lev": 1.0}])
    assert not on


def test_financial_and_missing_are_gray():
    assert cs.company("BNK", {}, [], True, [], [])["status"] == "gray"
    assert cs.company("NOD", {"fields": {}}, _prices(), False, [], [])["status"] == "gray"
    assert cs.company("SHT", _store(1000e6, 500e6, 100e6, 10e6), _prices(n=100), False, [], [])["status"] == "gray"


def test_split_after_last_shares_filing_is_gray():
    r = cs.company("SPL", _store(1000e6, 500e6, 100e6, 10e6), _prices(), False, [date(2026, 1, 15)], [])
    assert r["status"] == "gray" and "分割" in r["why"]


def test_stale_shares_give_no_value():
    # 株数の提出が400日より古い週は計算しない
    r = cs.company("OLD", _store(1000e6, 500e6, 100e6, 10e6, filed="2021-01-01"), _prices(), False, [], [])
    assert r["status"] == "gray"


def test_sec_marks_severe_only_for_going_concern_and_bankruptcy(tmp_path):
    rk, ev = tmp_path / "risk", tmp_path / "event"
    rk.mkdir(), ev.mkdir()
    (rk / "X.json").write_text(json.dumps({"latest": {"going_concern": "doubt"}, "latest_filing_date": "2026-11-01"}), encoding="utf-8")
    (ev / "X.json").write_text(json.dumps({"events": [
        {"date": "2026-12-01", "form": "8-K", "code": "4.02", "label": "過去の決算は信頼できない"},
        {"date": "2026-12-02", "form": "8-K", "code": "1.03", "label": "破産・管財"},
        {"date": "2026-12-03", "form": "8-K", "code": "5.02", "label": "役員"},
        {"date": "2026-12-04", "form": "8-K", "code": "2.04", "label": "債務の期限の前倒し"},
        {"date": "2025-01-01", "form": "8-K", "code": "1.03", "label": "古い"}]}), encoding="utf-8")
    marks = cs.sec_marks("X", date(2026, 12, 25), str(rk), str(ev))
    assert [m["label"] for m in marks] == ["事業継続の疑義", "過去の決算は信頼できない", "破産・管財", "債務の期限の前倒し"]
    assert [m["severe"] for m in marks] == [True, False, True, True]
    r = cs.company("X", _store(1000e6, 900e6, 50e6, 10e6), _prices(vol=0.01), False, [], marks[1:2])
    assert r["status"] == "ok"
    r = cs.company("X", _store(1000e6, 900e6, 50e6, 10e6), _prices(vol=0.01), False, [], marks)
    assert r["status"] == "warn"


def test_load_splits_reads_dates(tmp_path):
    p = tmp_path / "s.yaml"
    p.write_text('splits:\n  NOW:\n    - date: "2025-12-18"\n      ratio: 5\n  NVDA:\n    - date: "2024-06-10"\n    - date: "2007-09-11"\n', encoding="utf-8")
    assert cs.load_splits(str(p)) == {"NOW": [date(2025, 12, 18)], "NVDA": [date(2024, 6, 10), date(2007, 9, 11)]}


def test_output_has_no_holdings():
    # 金利画面は鍵なしで見えるので、保有の有無を書かない
    src = open(os.path.join(REPO, "src", "market", "rates", "credit_single.py"), encoding="utf-8").read()
    assert "portfolio.json" not in src and "positions" not in src
