# tools/sim — 試算の共通の道具

計算方法の変更の前後を、全銘柄で、公開のデータに触れずに比べる。使い方は `sim.py` の先頭の説明を参照。

規則1 の Q4 の比べの道具 `step0_rule1_q4_compare.py` は（段4a の後に削除。最後の版は 03d7df93c0^ にある）。用の済んだ `daily_bar_probe.py`・`step0_rule4_ttm_compare.py`・`parser_l3/` は 2026-12-07 に削除（記録は `docs/architecture/` の各 STEP 0）。

標準の流れ（`CLAUDE_CODE_PROCEDURES.md`「計算方法の変更の手順」の1）:

```
python tools/sim/sim.py chain before --root <出力先>      # 前のコード（git stash で戻す）で TANUKI → HypeCore → TANUKI
python tools/sim/sim.py chain after  --root <出力先>      # 新しいコード
python tools/sim/sim.py compare before after --root <出力先>   # 変化の表（変化の大きい順・判定の変化は全件・保有銘柄は別）
python tools/sim/sim.py scope before after --id <ID> --root <出力先> --write   # config/method_change.json の scope
```

- Grok・SEC・Discord は呼ばない。出力は `--root`（既定 `.sim_out/`、gitignore）の下だけ
- 一時的な差し替え（確かめだけ）は `--hook FILE.py` の `apply(ctx)`（ctx は GS・MC・P・HC のモジュール）
- テスト: `tests/test_sim_tools.py`（作った値だけ。本物のパイプラインは回さない）

- **日足（`common/market_data/daily/`）を書き換えるコードの試算**は、手元の `daily/` に直接当てない。`.sim_out/` の下に `daily/` を写し、`fetch_daily_prices(..., base_dir=写し)` を呼ぶ（取り直しは `refresh_recent_daily_rows(..., base_dir=写し)`）。前後の比べの道具 `daily_bar_refresh_compare.py` は削除済み（復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表。2026-12-04、DAILY-BAR-REFRESH-1 の試算で手元の `daily/` に当てて `git checkout` で戻した件の再発防止）
