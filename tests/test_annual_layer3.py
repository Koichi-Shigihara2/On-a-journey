"""年次の「定義の違い」のセルを Layer3 の val に置き換える（common/sec_data/annual_layer3.py、PARSER-LAYER3-SINGLE-SOURCE-1 段3）"""
from common.sec_data import annual_layer3 as al


def _entry(end, val, first=None, annual=True, **kw):
    return {"end": end, "val": val, "first_val": val if first is None else first, "is_annual": annual, "is_ytd": False,
            "accn": "0000000000-26-000001", "filed": "2026-02-01", **kw}


def _store(**fields):
    return {"fields": {f: {"category": "stock" if f in ("total_assets", "stockholders_equity", "short_term_debt") else "flow", "entries": es}
                       for f, es in fields.items()}}


def _record():
    return {"period": "2024", "bs": {"total_assets": 5000.0, "stockholders_equity": 800.0, "short_term_debt": 70.0},
            "pl": {"revenue": 1000.0, "net_income": 100.0, "gross_profit": 400.0, "operating_income": 150.0},
            "cf": {"operating_cash_flow": 200.0, "capital_expenditure": 30.0, "depreciation_and_amortization": 17.0,
                   "free_cash_flow": 170.0}}


def _base():
    return dict(
        total_assets=[_entry("2024-12-31", 5000.0, annual=False)], stockholders_equity=[_entry("2024-12-31", 800.0, annual=False)],
        short_term_debt=[_entry("2024-12-31", 70.0, annual=False)],
        revenue=[_entry("2024-12-31", 1000.0)], net_income=[_entry("2024-12-31", 100.0)],
        gross_profit=[_entry("2024-12-31", 400.0)], operating_income=[_entry("2024-12-31", 150.0)],
        operating_cash_flow=[_entry("2024-12-31", 200.0)])


def test_definition_difference_is_replaced_and_marked_and_fcf_rebuilt():
    s = _base()
    s["depreciation_and_amortization"] = [_entry("2024-12-31", 181.0)]          # val も first_val も parser と違う（定義の違い）
    s["capital_expenditure"] = [_entry("2024-12-31", 49.0)]
    r = _record()
    ch = al.replace_record(r, _store(**s))
    assert {c[0] for c in ch} == {"cf.depreciation_and_amortization", "cf.capital_expenditure"}
    assert r["cf"]["depreciation_and_amortization"] == 181.0 and r["cf"]["capital_expenditure"] == 49.0
    assert r["replace_marks"]["depreciation_and_amortization"] == al.ANNUAL_MARK
    assert r["cf_provenance"]["capital_expenditure"]["source"] == "layer3_val"
    assert r["cf"]["free_cash_flow"] == 200.0 - 49.0                                # fcf.py の式で作り直す


def test_revision_rounding_zero_frozen_and_split_fields_are_left_alone():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 700.0, first=1000.0)]                    # 改訂（parser は原本と同じ）→段4・5
    s["net_income"] = [_entry("2024-12-31", 1_000_100_000.0)]                       # 丸め（相対差 1e-4）
    s["short_term_debt"] = [_entry("2024-12-31", 0.0, annual=False)]                # Layer3 が 0（0 で埋めない）
    s["stockholders_equity"] = [_entry("2024-12-31", 123.0, annual=False)]          # 凍結した項目
    s["eps_diluted"] = [_entry("2024-12-31", 9.0)]
    r = _record()
    r["pl"]["eps_diluted"] = 3.0
    r["pl"]["net_income"] = 1_000_000_000.0
    ch = al.replace_record(r, _store(**s), frozen={"stockholders_equity"})
    assert ch == [] and "replace_marks" not in r
    assert r["pl"]["revenue"] == 1000.0 and r["bs"]["short_term_debt"] == 70.0 and r["bs"]["stockholders_equity"] == 800.0
    assert r["pl"]["eps_diluted"] == 3.0


def test_year_without_layer3_period_is_not_touched():
    r = _record()
    r["period"] = "2014"
    assert al.replace_record(r, _store(revenue=[_entry("2024-12-31", 1.0)])) == []


def test_spac_year_equity_replaced_by_the_operating_company_value():
    s = _base()
    s["stockholders_equity"] = [_entry("2024-12-31", -166.0, annual=False)]
    r = _record()
    r["bs"]["stockholders_equity"] = 5.0                                            # 合併前の SPAC の値
    al.replace_record(r, _store(**s))
    assert r["bs"]["stockholders_equity"] == -166.0


def test_gross_profit_identity_is_kept_when_revenue_and_cogs_are_replaced():
    """売上・売上原価だけ置き換えて 売上−原価＝粗利 が崩れる（rcc WARN-46）なら、Layer3 の組が整合していれば粗利も置き換え、していなければ取り消す"""
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 450.0)]                                # Layer3 の3つは整合（1100−650＝450）
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    ch = al.replace_record(r, _store(**s))
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1100.0, 650.0, 450.0)
    assert {"pl.revenue", "pl.cost_of_revenue", "pl.gross_profit"} <= {c[0] for c in ch}
    s["gross_profit"] = [_entry("2024-12-31", 999.0)]                                # Layer3 が不整合なら置き換えない
    r2 = _record()
    r2["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r2, _store(**s))
    assert (r2["pl"]["revenue"], r2["pl"]["cost_of_revenue"], r2["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)


def test_frozen_gross_profit_is_not_touched_by_the_identity_guard():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 450.0)]
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r, _store(**s), frozen={"gross_profit"})
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)   # 凍結した粗利は動かさず、売上・原価を取り消す


# ───────── 段4（2026-12-19、案B）: 改訂のセルは最新の 10-K の申告の年だけ置き換える ─────────
LATEST, OLDER = "0000000000-26-000009", "0000000000-25-000002"


def _rev_entry(end, val, first, accn, **kw):
    return _entry(end, val, first=first, accn=accn, form="10-K", filed="2026-03-01" if accn == LATEST else "2025-03-01", **kw)


def test_latest_annual_accn_is_the_newest_10k_among_annual_entries():
    from common.sec_data import basis_mix
    s = _store(revenue=[_rev_entry("2024-12-31", 700.0, 1000.0, LATEST), _rev_entry("2022-12-31", 500.0, 600.0, OLDER)],
               net_income=[_entry("2023-12-31", 1.0, form="10-Q", accn="0000000000-26-000099", filed="2026-05-01")])
    assert basis_mix.latest_annual_accn(s) == LATEST            # 10-K だけ。10-Q の新しい申告は数えない
    assert basis_mix.latest_annual_accn({"fields": {}}) is None and basis_mix.latest_annual_accn(None) is None


def test_revision_cell_is_replaced_only_when_val_comes_from_the_latest_10k():
    s = _base()
    s["revenue"] = [_rev_entry("2024-12-31", 700.0, 1000.0, LATEST)]                # 改訂（parser＝first_val）、最新の 10-K の年
    r = _record()
    assert al.replace_record(r, _store(**s)) == [] and r["pl"]["revenue"] == 1000.0          # basis_accn 無し＝段3のまま
    ch = al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert r["pl"]["revenue"] == 700.0 and r["replace_marks"]["revenue"] == al.REVISION_MARK and ("pl.revenue", 1000.0, 700.0) in ch
    assert r["pl_provenance"]["revenue"]["accn"] == LATEST
    s["revenue"] = [_rev_entry("2024-12-31", 700.0, 1000.0, OLDER)]                 # 古い申告から来る年は原本のまま
    r2 = _record()
    assert al.replace_record(r2, _store(**s), basis_accn=LATEST) == [] and r2["pl"]["revenue"] == 1000.0


def test_revision_keeps_guards_zero_negative_and_frozen():
    s = _base()
    s["net_income"] = [_rev_entry("2024-12-31", 0.0, 100.0, LATEST)]                # val が 0 は置き換えない
    s["revenue"] = [_rev_entry("2024-12-31", -5.0, 1000.0, LATEST)]                 # 非負の項目が負になる置き換えはしない
    r = _record()
    assert al.replace_record(r, _store(**s), basis_accn=LATEST) == []
    assert r["pl"]["net_income"] == 100.0
    r["pl"]["operating_income"] = 150.0
    s["operating_income"] = [_rev_entry("2024-12-31", 120.0, 150.0, LATEST)]
    assert al.replace_record(r, _store(**s), basis_accn=LATEST, frozen={"operating_income"}) == []   # 凍結


def test_revision_keeps_gross_profit_identity():
    s = _base()
    s["revenue"] = [_rev_entry("2024-12-31", 1100.0, 1000.0, LATEST)]
    s["cost_of_revenue"] = [_rev_entry("2024-12-31", 650.0, 600.0, LATEST)]
    s["gross_profit"] = [_rev_entry("2024-12-31", 450.0, 400.0, LATEST)]
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (1100.0, 650.0, 450.0)
    s["gross_profit"] = [_rev_entry("2024-12-31", 999.0, 400.0, LATEST)]            # Layer3 が不整合なら取り消す
    r2 = _record()
    r2["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r2, _store(**s), basis_accn=LATEST)
    assert (r2["pl"]["revenue"], r2["pl"]["cost_of_revenue"], r2["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)


def test_revision_of_eps_and_shares_uses_the_stage_2b_split_marks(monkeypatch):
    s = _base()
    s["eps_diluted"] = [_rev_entry("2024-12-31", 1.2, 12.0, LATEST)]                # 10 分の 1（分割の調整）
    s["shares_diluted"] = [_rev_entry("2024-12-31", 100.0, 10.0, LATEST)]
    r = _record()
    r["pl"]["eps_diluted"] = 12.0
    r["shares"] = {"shares_diluted": 10.0}
    monkeypatch.setattr(al, "_splits", lambda t: [])                                 # 登録の分割なし
    al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    assert r["pl"]["eps_diluted"] == 1.2 and r["shares"]["shares_diluted"] == 100.0
    assert r["replace_marks"]["eps_diluted"] == f"{al.REVISION_MARK}+recast_no_registered_split"     # 段2b と同じ印
    assert r["replace_marks"]["shares_diluted"] == f"{al.REVISION_MARK}+recast_no_registered_split"
    r2 = _record()
    r2["pl"]["eps_diluted"] = 3.0                                                    # 定義の違い（first_val とも違う）の EPS は置き換えない
    s["eps_diluted"] = [_entry("2024-12-31", 1.2)]
    assert al.replace_record(r2, _store(**s), basis_accn=LATEST, ticker="ZZZ") == [] and r2["pl"]["eps_diluted"] == 3.0


def test_only_the_vrt_2018_operating_income_stays_in_the_annual_known_error_ledger():
    from common.sec_data import val_guard as vg
    assert vg.KNOWN_ERRORS_ANNUAL == {("VRT", "2018-12-31", "operating_income"): "PARSER-LAYER3-SPAC-YEAR-1"}
    assert vg.annual_known_error("vrt", "2018-12-31", "operating_income") == vg.SPAC_YEAR_ID and vg.annual_known_error("AAPL", "2021-12-31", "net_income") is None
    r = _record()
    r["period"] = "2018"
    r["pl"]["operating_income"] = 6_370_187.0
    al.replace_record(r, _store(**_base()), basis_accn=LATEST, ticker="VRT")           # 2024-12-31 の store なので当たらない（期末が違う）
    assert "known_error_marks" not in r


def test_shell_year_rule_takes_the_post_merger_value_even_from_an_older_filing():
    from common.sec_data.basis_mix import shell_year_ends
    s = _base()
    s["net_income"] = [_rev_entry("2024-12-31", -79_540_000.0, 100.0, OLDER)]            # first_val 100 < 0.1×|val|: 器の会社から合併後に替わった年
    s["operating_cash_flow"] = [_rev_entry("2024-12-31", -66_000_000.0, 200.0, OLDER)]
    st = _store(**s)
    assert shell_year_ends(st) == {"2024-12-31"}
    r = _record()
    al.replace_record(r, st, basis_accn=LATEST, ticker="ZZZ")
    assert r["pl"]["net_income"] == -79_540_000.0 and r["cf"]["operating_cash_flow"] == -66_000_000.0
    assert r["replace_marks"]["net_income"] == al.REVISION_MARK
    # 同じ形でも比が 1/10 以上（普通の組み替え）は、最新の 10-K の申告でなければ置き換えない（案B）
    s["net_income"] = [_rev_entry("2024-12-31", 300.0, 100.0, OLDER)]
    r2 = _record()
    assert shell_year_ends(_store(**s)) == set()
    al.replace_record(r2, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    assert r2["pl"]["net_income"] == 100.0


def test_balance_sheet_revision_follows_the_basis_accn_rule():
    s = _base()
    s["total_assets"] = [_rev_entry("2024-12-31", 4000.0, 5000.0, LATEST, is_annual=False)]
    s["stockholders_equity"] = [_rev_entry("2024-12-31", 700.0, 800.0, OLDER, is_annual=False)]
    r = _record()
    ch = al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    assert r["bs"]["total_assets"] == 4000.0 and r["bs"]["stockholders_equity"] == 800.0
    assert {c[0] for c in ch} == {"bs.total_assets"}


def test_fact_override_restores_the_original_value_and_is_not_replaced_again():
    from common.sec_data import parser as pmod
    s = _base()
    s["buyback"] = [_rev_entry("2024-12-31", 3_700_000.0, 3_700_000.0, LATEST)]
    r = _record()
    r["cf"]["buyback"] = 3_741_000.0
    orig = pmod._load_fact_overrides
    pmod._load_fact_overrides = lambda: {"ZZZ": {"2024": {"reason": "r", "fields": {"buyback": {"value": 3_741_000.0, "source_accn": "a", "source_filed": "2026-02-27"}}}}}
    try:
        al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
        assert r["cf"]["buyback"] == 3_741_000.0 and "buyback" not in (r.get("replace_marks") or {})
        r["cf"]["buyback"] = 3_700_000.0                                                  # 先に Layer3 の値が入っていたら、原本の値に戻す
        ch = al.replace_record(r, _store(**s), basis_accn=LATEST, ticker="ZZZ")
    finally:
        pmod._load_fact_overrides = orig
    assert r["cf"]["buyback"] == 3_741_000.0 and r["replace_marks"]["buyback"] == "fact_override" and ("cf.buyback", 3_700_000.0, 3_741_000.0) in ch
    assert r["cf_provenance"]["buyback"]["accn"] == "a"


def test_mpwr_buyback_overrides_are_in_the_ledger_with_citations():
    from common.sec_data.parser import _load_fact_overrides
    mp = _load_fact_overrides()["MPWR"]
    assert mp["2023"]["fields"]["buyback"]["value"] == 3_741_000 and mp["2025"]["fields"]["buyback"]["value"] == 7_686_000
    assert all(v["fields"]["buyback"]["source_accn"] == "0001437749-26-006113" for v in mp.values())


def test_stage5_cf_revision_replaces_ocf_sbc_buyback_but_not_capex_or_da():
    s = _base()
    s["operating_cash_flow"] = [_rev_entry("2024-12-31", 150.0, 200.0, LATEST)]
    s["stock_based_compensation"] = [_rev_entry("2024-12-31", 40.0, 50.0, LATEST)]
    s["buyback"] = [_rev_entry("2024-12-31", 7.0, 9.0, LATEST)]
    s["capital_expenditure"] = [_rev_entry("2024-12-31", 20.0, 30.0, LATEST)]            # 改訂でも触らない（段3と cf_lines の規則）
    s["depreciation_and_amortization"] = [_rev_entry("2024-12-31", 12.0, 17.0, LATEST)]
    r = _record()
    r["cf"].update({"stock_based_compensation": 50.0, "buyback": 9.0})
    ch = al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert {c[0] for c in ch} == {"cf.operating_cash_flow", "cf.stock_based_compensation", "cf.buyback"}
    assert r["cf"]["capital_expenditure"] == 30.0 and r["cf"]["depreciation_and_amortization"] == 17.0
    assert r["replace_marks"]["operating_cash_flow"] == al.REVISION_MARK
    assert r["cf"]["free_cash_flow"] == 150.0 - 30.0                                       # FCF は fcf.py の式で作り直す


def test_rolled_back_gross_profit_cells_keep_the_parser_provenance():
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 1100.0)]
    s["cost_of_revenue"] = [_entry("2024-12-31", 650.0)]
    s["gross_profit"] = [_entry("2024-12-31", 999.0)]                                 # Layer3 が不整合→取り消し
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    r["pl_provenance"] = {"cost_of_revenue": {"accn": "A", "fy_tag": 2018, "accn_aligned": True}}
    assert al.replace_record(r, _store(**s)) == []
    assert r["pl"]["cost_of_revenue"] == 600.0 and r["pl_provenance"]["cost_of_revenue"] == {"accn": "A", "fy_tag": 2018, "accn_aligned": True}
    assert "replace_marks" not in r


def test_revenue_cogs_and_gross_profit_move_together_or_not_at_all():
    """SMCI 2015・DELL 2017 の型: 売上は定義の違いで置き換わり、売上原価は改訂（最新の10-Kの申告でない）で置き換わらない。粗利だけ Layer3 になって WARN-46 が出ていた"""
    s = _base()
    s["revenue"] = [_entry("2024-12-31", 950.0, accn=OLDER)]                       # 定義の違い（first_val も parser と違う）
    s["cost_of_revenue"] = [_rev_entry("2024-12-31", 640.0, 600.0, OLDER)]         # 改訂・最新の申告でない → 単独では置き換えない
    s["gross_profit"] = [_entry("2024-12-31", 310.0, accn=OLDER)]                  # Layer3 の3つは同じ申告で整合（950−640＝310）
    r = _record()
    r["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r, _store(**s), basis_accn=LATEST)
    assert (r["pl"]["revenue"], r["pl"]["cost_of_revenue"], r["pl"]["gross_profit"]) == (950.0, 640.0, 310.0)
    assert r["pl"]["revenue"] - r["pl"]["cost_of_revenue"] == r["pl"]["gross_profit"]
    s["gross_profit"] = [_entry("2024-12-31", 310.0, accn=LATEST)]                 # 申告が違う3つ → まとめて置き換えない
    r2 = _record()
    r2["pl"]["cost_of_revenue"] = 600.0
    al.replace_record(r2, _store(**s), basis_accn=LATEST)
    assert (r2["pl"]["revenue"], r2["pl"]["cost_of_revenue"], r2["pl"]["gross_profit"]) == (1000.0, 600.0, 400.0)
