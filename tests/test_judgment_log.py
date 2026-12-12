"""[[HUMAN-JUDGMENT-LOG-1]] 案2: 見立ての記録（tools/judgment_log.py）。外部の取得なし・値は差し替えて確かめる。"""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import judgment_log as jl  # noqa: E402

FG = {"2026-11-19": 20.0, "2026-11-20": 18.6, "2026-11-23": 25.0}


def px(sym, d):
    return {"^GSPC": 7000.0}.get(sym, 100.0)


def add(log, t, direction, d, retro=False):
    return jl.add(t, direction, "理由", d, retro, log=log, price_fn=px, fg_map=FG,
                  system_fn=lambda t, d: {"date": d, "tanuki_score": "BUY", "funda_score": 80}, now="2026-12-12T00:00:00Z")


def test_row_is_fixed_at_record_time_and_weekend_uses_previous_fg():
    log = {"judgments": []}
    r = add(log, "intu", "avoid", "2026-11-22", retro=True)     # 日曜
    assert r["ticker"] == "INTU" and r["source"] == "human:koichi:retro" and r["direction"] == "avoid"
    assert r["fg"] == 18.6 and r["fg_date"] == "2026-11-20"      # 直前の営業日の F&G
    assert r["entry_price"] == 100.0 and r["spx_price"] == 7000.0
    assert r["system"]["tanuki_score"] == "BUY"
    assert r["week"] == "2026-W47"


def test_direction_is_one_of_three():
    with pytest.raises(ValueError):
        add({"judgments": []}, "AVGO", "hold", "2026-11-21")


def test_exact_duplicate_is_not_added_but_a_changed_view_is():
    log = {"judgments": []}
    assert add(log, "AVGO", "long", "2026-11-21") is not None
    assert add(log, "AVGO", "long", "2026-11-21") is None
    assert add(log, "AVGO", "avoid", "2026-11-21") is not None       # 向きを変えたら行を足す（上書きしない）
    assert len(log["judgments"]) == 2


def test_same_ticker_within_30_days_counts_only_the_first_even_when_added_out_of_order():
    log = {"judgments": []}
    add(log, "AVGO", "long", "2026-12-10")
    add(log, "AVGO", "long", "2026-11-21")          # 後から古い日付を足す
    add(log, "AVGO", "avoid", "2026-12-25")         # 11-21 から34日 → 数える
    add(log, "NOW", "avoid", "2026-11-22")          # 別の銘柄は別
    by = {(j["ticker"], j["date"]): j["counts_in_eval"] for j in log["judgments"]}
    assert by[("AVGO", "2026-11-21")] is True
    assert by[("AVGO", "2026-12-10")] is False       # 11-21 から19日
    assert by[("AVGO", "2026-12-25")] is True
    assert by[("NOW", "2026-11-22")] is True
    assert sum(1 for j in log["judgments"] if j["counts_in_eval"]) == 3


def test_system_on_returns_last_row_on_or_before_and_none_when_not_registered(tmp_path):
    p = tmp_path / "score_history.json"
    p.write_text(json.dumps([{"date": "2026-11-20", "tanuki_score": "BUY", "funda_score": 80},
                             {"date": "2026-11-23", "tanuki_score": "HOLD", "funda_score": 70}]), encoding="utf-8")
    assert jl.system_on("X", "2026-11-22", p)["tanuki_score"] == "BUY"
    assert jl.system_on("X", "2026-11-19", p) is None
    assert jl.system_on("X", "2026-11-22", tmp_path / "none.json") is None


def test_saved_log_has_five_retro_rows_with_filled_values():
    log = json.loads(jl.LOG_PATH.read_text(encoding="utf-8"))
    rows = [j for j in log["judgments"] if j["source"] == "human:koichi:retro"]
    assert {(j["ticker"], j["date"], j["direction"]) for j in rows} >= {
        ("AVGO", "2026-11-21", "long"), ("INTU", "2026-11-22", "avoid"), ("CRM", "2026-11-22", "avoid"),
        ("NOW", "2026-11-22", "avoid"), ("ONDS", "2026-12-03", "long")}
    for j in rows:
        assert j["entry_price"] and j["spx_price"] and j["fg"] is not None and j["price_date"] <= j["date"]
