"""EPS ANALYZER の純利益は Layer3 の四半期系列を読む（DUPLICATE-RULES-ZERO-EPIC-1 段4a）。
Layer3 の既知の誤り5期には既存の印 val_suspect を付ける（値は変えない）。"""
from src.value.adjusted_eps_analyzer import extract_key_facts as ekf


def _patch(monkeypatch, series):
    monkeypatch.setattr(ekf, "build_ticker_store", lambda t: {"ok": True})
    monkeypatch.setattr(ekf, "get_quarterly_series", lambda store, key: series)


def test_values_come_from_layer3_by_period_end(monkeypatch):
    _patch(monkeypatch, [{"end": "2025-03-31", "val": 1.5e6}, {"end": "2025-06-30", "val": None}])
    assert ekf._layer3_net_income_by_end("AAPL") == {"2025-03-31": (1.5e6, None)}


def test_known_layer3_errors_get_val_suspect_only_for_the_five(monkeypatch):
    _patch(monkeypatch, [{"end": "2020-12-31", "val": -44.3e6}, {"end": "2021-03-31", "val": -41.5e6}])
    got = ekf._layer3_net_income_by_end("JOBY")
    assert got["2020-12-31"] == (-44.3e6, "neighbor_outlier") and got["2021-03-31"][1] is None
    assert len(ekf._LAYER3_KNOWN_ERRORS) == 5


def test_layer3_failure_falls_back_to_empty(monkeypatch):
    def boom(t):
        raise RuntimeError("x")
    monkeypatch.setattr(ekf, "build_ticker_store", boom)
    assert ekf._layer3_net_income_by_end("AAPL") == {}
