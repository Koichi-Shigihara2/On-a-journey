

def test_known_errors_ledger_marks_value_unchanged():
    from common.sec_data import val_guard as vg
    assert len(vg.KNOWN_ERRORS) == 5 and set(vg.KNOWN_ERRORS.values()) == {"LAYER3-QUARTERLY-KNOWN-ERRORS-1"}
    fields = {"net_income": {"entries": [
        {"end": "2020-12-31", "val": -44.3e6, "is_annual": False},
        {"end": "2020-12-31", "val": -114.2e6, "is_annual": True},
        {"end": "2021-03-31", "val": -41.5e6}]}}
    assert vg.mark_known_errors("JOBY", fields) == 1
    e = fields["net_income"]["entries"]
    assert e[0]["val_suspect"] == "known_error" and e[0]["val"] == -44.3e6
    assert "val_suspect" not in e[1] and "val_suspect" not in e[2]
    assert vg.mark_known_errors("AAPL", fields) == 0
    assert vg.get_suspect(e[0]) == "known_error" and vg.get_suspect(e[2]) is None
    assert "既知の誤り" in vg.rule_text("suspect:known_error")
