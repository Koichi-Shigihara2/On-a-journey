"""EPS ANALYZER の純利益は Layer3 の四半期系列を読む（DUPLICATE-RULES-ZERO-EPIC-1 段4a）。
Layer3 の印 val_suspect（既知の誤りを含む）は Layer3 のものをそのまま受け取る（値は変えない）。"""
from src.value.adjusted_eps_analyzer import extract_key_facts as ekf


def _patch(monkeypatch, series):
    monkeypatch.setattr(ekf, "build_ticker_store", lambda t: {"ok": True})
    monkeypatch.setattr(ekf, "get_quarterly_series", lambda store, key: series)


def test_values_come_from_layer3_by_period_end(monkeypatch):
    _patch(monkeypatch, [{"end": "2025-03-31", "val": 1.5e6}, {"end": "2025-06-30", "val": None}])
    assert ekf._layer3_net_income_by_end("AAPL") == {"2025-03-31": (1.5e6, None)}


def test_layer3_val_suspect_is_passed_through_with_the_same_function(monkeypatch):
    _patch(monkeypatch, [{"end": "2020-12-31", "val": -44.3e6, "val_suspect": "known_error"},
                         {"end": "2021-03-31", "val": -41.5e6}])
    got = ekf._layer3_net_income_by_end("JOBY")
    assert got["2020-12-31"] == (-44.3e6, "known_error") and got["2021-03-31"][1] is None


def test_layer3_failure_falls_back_to_empty(monkeypatch):
    def boom(t):
        raise RuntimeError("x")
    monkeypatch.setattr(ekf, "build_ticker_store", boom)
    assert ekf._layer3_net_income_by_end("AAPL") == {}
