"""TAIL の監視銘柄に KPI の準備（Grok の提案・layer2）が無いとき、rcc の CHECK-38 が WARN を出す（2026-12-18）。

AVGO・ONDS は 2026-12-11 に thesis とレビューのキューだけで足され、提案・layer2 が作られなかったのに、
以前の CHECK-38 は layer2 が無い銘柄を黙って飛ばしていた。
"""
import json

from common.sec_data import report_consistency_check as rcc


def test_missing_proposal_and_layer2_warn_per_ticker(tmp_path, monkeypatch):
    kpi, prop = tmp_path / "kpi", tmp_path / "kpi_proposals"
    kpi.mkdir()
    prop.mkdir()
    (prop / "HAVE_proposal.json").write_text("{}", encoding="utf-8")
    (kpi / "OK_layer2.json").write_text(json.dumps({"kpis": {"a": 1}, "missing_kpis": []}), encoding="utf-8")
    (prop / "OK_proposal.json").write_text("{}", encoding="utf-8")
    import src.tail.edgar_rss_monitor as mon
    import src.tail.kpi_proposer as kp
    import src.tail.quarterly_review_generator as qrg
    monkeypatch.setattr(mon, "get_monitored_tickers", lambda: ["NEW", "HAVE", "OK"])
    monkeypatch.setattr(qrg, "KPI_DIR", str(kpi))
    monkeypatch.setattr(kp, "KPI_PROPOSALS_DIR", str(prop))
    ng, warn = rcc._check_kpi_fetch_failures()
    text = "\n".join(warn)
    assert "NEW: 提案・layer2 が無い" in text and "HAVE: layer2 が無い" in text and "OK" not in text
    assert ng == []
