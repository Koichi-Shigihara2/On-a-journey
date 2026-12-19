# EPS（adjusted_eps_analyzer）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`eps_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/value-monitor/adjusted_eps_analyzer/`・`docs/value-monitor/tanuki_valuation/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-21）。画面の区画はKoichiさんの判断で stock.html・一覧の表を残し、管理のページ2つを消した。誰も読まないキーはチャット側の判断（TANUKI と同じ手順で、どこにも使われていないものだけ書くのをやめた）。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 5（ファイル 4・人が見るもの 1）／読み手0件 0／テストだけ 0／1件 0／2件以上 4／規則の二重 0（検出式 12種のうち。EPSのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 124（この段階の書き手あり 110・ほかの書き手あり 10・画面の中で作る値 1・**書き手なし 3**）／書き手があるのに誰も読まないキー **3**（今の書き手のコードに無いキー 0 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 1件／解決できた読み込み 13件＋ファイル名で当たった行 21件（2.9%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `scripts/method_change_scope.py` 行 212（`docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json`）: `for fn in ("quarterly.json", "ttm.json"):`

## 消したもの（段階2、2026-10-21）

- `docs/value-monitor/adjusted_eps_analyzer/admin.html（EPSの管理、596行）・docs/value-monitor/admin.html（VALUE MONITOR · Admin、3,650行）と、サブナビの「管理」「管理（VALUE MONITOR ADMIN）」のリンク・tests/test_admin_calc_wacc.py`: 削除（2026-10-21、Koichiさんの判断）。GitHubのAPIでリポジトリのファイルを直接読み書きする管理のページ。操作はClaude Codeが代わりにする（CLAUDE_CODE_START.md「管理の操作の手順」）。消したファイル（kpi_config.py・fcf_conversion_config.json）を読む2か所（FINDINGS 2026-10-21）もページと一緒に無くなった。scripts/audit_site_links.py でリンク切れ・孤立ページ0件
- `config/workflow_dependencies.json の label・accepts_tickers・input_param・bulk_update_order・bulk_update_phases・new_ticker_order`: 削除（2026-10-21）。読み手は管理のページの一括更新だけだった。depends_on・outputs（生成）とキー・yml は残す
- `誰も読まないキー11個（quarterly.json・ttm.json への書き込み）`: 書き込みをやめた（2026-10-21、チャット側の判断）: adjusted_income・condition1・detected_items・adjustment_amount・dta_detected・maturity_monitor・sbc_per_share・sector_threshold・sector_exclusions・split_adjusted・xbrl_eps。全95銘柄の EPS の出力は、消したキーのほかは前後で同じ。TANUKI の理論株価・判定も前後で同じ（EPS の annual.json を FCF の外れ値の判定が読むため確かめた）

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 2件以上 | `docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>（1ファイル） | 全銘柄の一覧（銘柄ごとの最新期のGAAP EPS・調整後EPS・差・前年比・健全性）と実行の結果（run_status）。EPSの画面の一覧・TANUKI VALUATIONの調整後EPSが読む | `pipeline.py:run` | 8・テスト7 | common/ticker-links.js（直接）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/stock.html（直接）<br>value-monitor/adjusted_eps_analyzer/tickers.html（直接）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・EPSの画面 | — | 残す（2026-10-21） |
| 2件以上 | `docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json`<br>（101ファイル） | 銘柄ごとの年次の調整後EPS（年ごとの調整項目）。TANUKI VALUATIONのFCFの外れ値の判定が、一過性の費用の突合に読む（calculator/adjustments.py） | `pipeline.py:process_one_ticker` | 3・テスト9 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | AS-IS-020・AS-IS-021 | 残す（2026-10-21） |
| 2件以上 | `docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json`<br>（101ファイル） | 銘柄ごとの四半期の調整後EPS（調整項目・税の調整・AIの分析・特記）と経営者実行力の指標（execution_metrics）。EPSの個別ページ・TANUKI VALUATIONの調整後PERが読む | `pipeline.py:process_one_ticker` | 9・テスト14 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（直接）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（直接）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・EPSの画面 | AS-IS-181・AS-IS-265 | 残す（2026-10-21） |
| 2件以上 | `docs/value-monitor/adjusted_eps_analyzer/data/{T}/ttm.json`<br>（101ファイル） | 銘柄ごとの直近4四半期の合計（TTM）の純利益・調整後純利益・EPSの時系列。EPSの個別ページが読む | `pipeline.py:process_one_ticker` | 3 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（直接）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・EPSの画面 | AS-IS-033 | 残す（2026-10-21） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|
| `${GITHUB_STEP_SUMMARY}` | GitHub Actionsの実行の画面に出す要約（成功・失敗の件数と失敗した銘柄、人が見る） | `pipeline.py:_write_step_summary` | .github/workflows/Adjusted_Eps_Analyzer_update.yml |

## 読み手の内訳

### `docs/value-monitor/adjusted_eps_analyzer/data/summary.json`（2件以上）
- 起動元: .github/workflows/Adjusted_Eps_Analyzer_update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `last_updated`(5)・`partial_run_status`(2)・`run_status`(3)・`tickers`(12)
- Python・保存済みファイル: `common/system_health.py` 行 207・366・420・1584・1712（経由 `common/system_health.py::_check_i`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 522・916・920
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 529・624・629・832・1003・1088・1149・1215・1412・1620・3126（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_eps_map`）
- JS・HTML・保存済みファイル: `docs/common/ticker-links.js` 行 33
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/index.html` 行 270
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/stock.html` 行 628
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/tickers.html` 行 255
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 290
- テスト・保存済みファイル: `tests/test_dcf_phase1_taper.py` 行 91（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_eps_map`）
- テスト・保存済みファイル: `tests/test_eps_run_status.py` 行 191・206・220・232・242・248・255・264（経由 `common/system_health.py::_check_i`、`src/value/adjusted_eps_analyzer/pipeline.py::generate_summary`）
- テスト・保存済みファイル: `tests/test_eps_upc_prereorg_filter.py` 行 177（経由 `src/value/adjusted_eps_analyzer/pipeline.py::generate_summary`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 211・233・253・266・285・289・294・299・304・309・332・348 ほか71（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_eps_map`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_i`）
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131・134・143（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_eps_map`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_check_i`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json`（2件以上）
- 起動元: .github/workflows/Adjusted_Eps_Analyzer_update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `last_updated`(0)・`ticker`(7)・`years`(7)
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/adjustments.py` 行 1006・1010・1155（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- Python・保存済みファイル: `src/value/tanuki_valuation/core_calculator.py` 行 255・1068（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 493・1066・1137・1161（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・その場で計算: `tests/test_eps_sector_classifier_master.py` 行 31・43・45・50（経由 `src/value/adjusted_eps_analyzer/sector_classifier_v2.py::SectorClassifierV2`）
- テスト・その場で計算: `tests/test_split_history_adjustments.py` 行 41・52（経由 `src/value/adjusted_eps_analyzer/pipeline.py::load_split_history`）
- テスト・保存済みファイル: `tests/test_core_calculator_rf_reference.py` 行 23（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_core_calculator_v0_note.py` 行 47・54・63・72（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 39（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_phase2_cap.py` 行 36（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 3115・3124
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 55（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_reverse_growth.py` 行 43・50・103・107（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 61・66（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- テスト・保存済みファイル: `tests/test_tanuki_calc_continuity.py` 行 73（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_annual`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json`（2件以上）
- 起動元: .github/workflows/Adjusted_Eps_Analyzer_update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `execution_metrics`(1)・`last_updated`(2)・`quarters`(9)・`ticker`(16)
- Python・保存済みファイル: `common/sec_data/audit.py` 行 126・130・227・382・491（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1285・1333・2465・2469・2969・3001・3035・3472・3714・3758（経由 `common/sec_data/report_consistency_check.py::_read_eps_quarterly`）
- Python・保存済みファイル: `common/system_health.py` 行 89・1576（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/adjustments.py` 行 1050・1054・1147（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_quarterly`）
- Python・保存済みファイル: `src/value/tanuki_valuation/core_calculator.py` 行 255・976・1033・1037・1068（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_quarterly`、`src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 493・529・1066・1137・1161・1412・1630・1634・2743・2746（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 170・180・301・310（経由 `tools/sim/sim.py::cmd_eps`）
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/stock.html` 行 650
- JS・HTML・保存済みファイル: `docs/value-monitor/stonks-silo/index.html` 行 741
- テスト・その場で計算: `tests/test_eps_sector_classifier_master.py` 行 31・43・45・50（経由 `src/value/adjusted_eps_analyzer/sector_classifier_v2.py::SectorClassifierV2`）
- テスト・その場で計算: `tests/test_split_history_adjustments.py` 行 41・52（経由 `src/value/adjusted_eps_analyzer/pipeline.py::load_split_history`）
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 66・71・78（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_read_eps_quarterly`）
- テスト・保存済みファイル: `tests/test_core_calculator_rf_reference.py` 行 23・27・28・41（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_core_calculator_v0_note.py` 行 47・54・63・72（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_dcf_phase1_taper.py` 行 91（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 39・64・75・92（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_phase2_cap.py` 行 36・42（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 211・233・253・266・285・289・294・299・304・309・642・662 ほか24（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 55・63・74（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_read_eps_quarterly`）
- テスト・保存済みファイル: `tests/test_reverse_growth.py` 行 43・50・103・107（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 61・66（経由 `src/value/tanuki_valuation/core_calculator.py::_calc_adjusted_per`）
- テスト・保存済みファイル: `tests/test_tanuki_calc_continuity.py` 行 73（経由 `src/value/tanuki_valuation/calculator/adjustments.py::_load_eps_quarterly`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/value-monitor/adjusted_eps_analyzer/data/{T}/ttm.json`（2件以上）
- 起動元: .github/workflows/Adjusted_Eps_Analyzer_update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `last_updated`(1)・`ticker`(4)・`ttm`(3)
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 529・1389・1393（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._save_result`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 176・301・310（経由 `tools/sim/sim.py::cmd_eps`）
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/stock.html` 行 666
- テスト・その場で計算: `tests/test_eps_sector_classifier_master.py` 行 31・43・45・50（経由 `src/value/adjusted_eps_analyzer/sector_classifier_v2.py::SectorClassifierV2`）
- テスト・その場で計算: `tests/test_split_history_adjustments.py` 行 41・52（経由 `src/value/adjusted_eps_analyzer/pipeline.py::load_split_history`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`

## 画面の項目

画面（`docs/value-monitor/adjusted_eps_analyzer/index.html`・`docs/value-monitor/adjusted_eps_analyzer/stock.html`・`docs/value-monitor/adjusted_eps_analyzer/tickers.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）

- `book_append_sheet`（`docs/value-monitor/adjusted_eps_analyzer/index.html` 行 516）
- `book_new`（`docs/value-monitor/adjusted_eps_analyzer/index.html` 行 514）
- `table_to_sheet`（`docs/value-monitor/adjusted_eps_analyzer/index.html` 行 515）

### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `finished_at`（`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `partial_run_status`（`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`）
- `share_structure_mismatch`（`docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

なし

### `docs/value-monitor/adjusted_eps_analyzer/index.html`（31項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| （確認3つのうちつ） | `action` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 237・237 | 残す（2026-10-21） |
| — | `adjusted_eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 442 | 残す（2026-10-21） |
| — | `book_append_sheet` | 書き手なし | 516 | 残す（2026-10-21） |
| — | `book_new` | 書き手なし | 514 | 残す（2026-10-21） |
| — | `buy_checklist` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 309 | 残す（2026-10-21） |
| — | `company_name` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 375・439 | 残す（2026-10-21） |
| — | `days` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 430 | 残す（2026-10-21） |
| 👁 過小評価候補 — 調整で実力が隠れている可能性（中身を個別で確かめる） | `deviation_rate` | 画面の中で作る値 | 244・285・301・331 | 残す（2026-10-21） |
| 過大調整 | `eps_diff` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 417・443・443 | 残す（2026-10-21） |
| 差分 | `eps_ratio` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 242・291・291・295 | 残す（2026-10-21） |
| — | `fear_greed` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 309 | 残す（2026-10-21） |
| — | `fg_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 235 | 残す（2026-10-21） |
| — | `gaap_eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 441 | 残す（2026-10-21） |
| 調整大 | `gaap_to_adj_positive` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 295・311・367・415 | 残す（2026-10-21） |
| 調整大 | `health` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 310・416・448・448 | 残す（2026-10-21） |
| データが見つかりません | `last_updated` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 274 | 残す（2026-10-21） |
| — | `latest_filing_date` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 430・430・431 | 残す（2026-10-21） |
| — | `latest_fiscal_quarter` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 218 | 残す（2026-10-21） |
| （確認3つのうちつ） | `points` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 237 | 残す（2026-10-21） |
| — | `score` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 309 | 残す（2026-10-21） |
| — | `stale` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 222 | 残す（2026-10-21） |
| — | `stale_days` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 222 | 残す（2026-10-21） |
| — | `stale_limit_days` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 218・219・222 | 残す（2026-10-21） |
| — | `table_to_sheet` | 書き手なし | 515 | 残す（2026-10-21） |
| — | `tanuki` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 279 | 残す（2026-10-21） |
| 市場の買いの判断（MARKET PULSE） | `text` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 315・475 | 残す（2026-10-21） |
| ⚠️ 過大評価注意 — 調整でGAAPより悪く見せている可能性 | `ticker` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 281・333・334・346 | 残す（2026-10-21） |
| データが見つかりません | `tickers` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 273 | 残す（2026-10-21） |
| 点検しない（F&G ${f != null ? Math.round(f) : | `triggered` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 236 | 残す（2026-10-21） |
| — | `upside_percent` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 284 | 残す（2026-10-21） |
| YoY成長 | `yoy_growth` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 243・384・384・434 | 残す（2026-10-21） |

### `docs/value-monitor/adjusted_eps_analyzer/stock.html`（92項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `add` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1114・1560 | 残す（2026-10-21） |
| — | `adjusted_eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1146・1147・1147・1147 | 残す（2026-10-21） |
| — | `adjusted_net_income` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1382 | 残す（2026-10-21） |
| 項目 | `adjustments` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1380・1499・1499・1504 | 残す（2026-10-21） |
| — | `ai_analysis` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1068・1506・1506・1506 | 残す（2026-10-21） |
| 調整なし | `comment` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1259 | 残す（2026-10-21） |
| — | `company_reported` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 866 | 残す（2026-10-21） |
| — | `components` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1015 | 残す（2026-10-21） |
| — | `computed` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 874 | 残す（2026-10-21） |
| 引用ソース: | `confidence` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1263・1263・1509・1509 | 残す（2026-10-21） |
| — | `current` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 816 | 残す（2026-10-21） |
| >出典: ${co.source \|\| | `definition` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 889 | 残す（2026-10-21） |
| — | `diff` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 875 | 残す（2026-10-21） |
| — | `diluted_shares_used` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1383 | 残す（2026-10-21） |
| — | `end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 897・921 | 残す（2026-10-21） |
| — | `eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1303 | 残す（2026-10-21） |
| — | `eps_diff_pct` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1170 | 残す（2026-10-21） |
| — | `eps_discrepancy` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1165 | 残す（2026-10-21） |
| — | `error` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 705 | 残す（2026-10-21） |
| — | `excluded_from_percentile` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 911 | 残す（2026-10-21） |
| — | `execution_metrics` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 702 | 残す（2026-10-21） |
| — | `extracted_from` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1520 | 残す（2026-10-21） |
| — | `filing_date` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1038・1089・1121・1130 | 残す（2026-10-21） |
| ・ | `filled_components` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 982 | 残す（2026-10-21） |
| — | `filled_from_annual` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 908・981 | 残す（2026-10-21） |
| — | `fiscal_year` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1283・1284 | 残す（2026-10-21） |
| XBRL計算EPS: | `gaap_eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1173・1184・1197・1223 | 残す（2026-10-21） |
| — | `gaap_net_income` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1379 | 残す（2026-10-21） |
| — | `guidance` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 876 | 残す（2026-10-21） |
| 調整なし | `health` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1255 | 残す（2026-10-21） |
| 長期目標 <span style= | `high` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 883 | 残す（2026-10-21） |
| — | `history` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 819 | 残す（2026-10-21） |
| — | `item` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1270・1508・1508 | 残す（2026-10-21） |
| — | `item_id` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1400・1508 | 残す（2026-10-21） |
| 記録なし | `item_name` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1400・1508・1517 | 残す（2026-10-21） |
| — | `label` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 962 | 残す（2026-10-21） |
| （登録済みの最新 ${co.last_registered_quarter_en | `last_registered_quarter_end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 879 | 残す（2026-10-21） |
| — | `last_updated` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 686 | 残す（2026-10-21） |
| >直近の四半期末（）の会社発表の値: 未登録 | `latest_quarter_end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 878 | 残す（2026-10-21） |
| — | `latest_registered` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 877 | 残す（2026-10-21） |
| — | `long_term_target` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 876 | 残す（2026-10-21） |
| 長期目標 <span style= | `low` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 883 | 残す（2026-10-21） |
| 算出不可 | `missing_components` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 825・825・826 | 残す（2026-10-21） |
| 。無形資産を0と仮定した期は除外 | `n_excluded_assumed_zero` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 862・862 | 残す（2026-10-21） |
| 比較できる四半期が期（8期以上で判定） | `n_quarters` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 855・861 | 残す（2026-10-21） |
| — | `net_adjustment_total` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1381 | 残す（2026-10-21） |
| 記録なし | `net_amount` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1398・1518 | 残す（2026-10-21） |
| 純利益（普通株主帰属のタグなし） | `net_income_source` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 841 | 残す（2026-10-21） |
| — | `next_earnings_date` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1006 | 残す（2026-10-21） |
| ・ | `notes` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 828 | 残す（2026-10-21） |
| — | `official_eps` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1169 | 残す（2026-10-21） |
| 「用語と計算方法」 | `open` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 984 | 残す（2026-10-21） |
| — | `per_adjusted_ttm` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1017 | 残す（2026-10-21） |
| — | `per_gaap_ttm_sec` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1016 | 残す（2026-10-21） |
| — | `percentile` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 816 | 残す（2026-10-21） |
| ガイダンス（）<span style= | `period` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 882・1077・1300・1575 | 残す（2026-10-21） |
| 期末: | `period_end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 774・774・1151・1287 | 残す（2026-10-21） |
| 末と末の平均 | `prev_quarter_end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 844 | 残す（2026-10-21） |
| 。参考（TTM）（自社比の目安はこちらで比較） | `price` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 848 | 残す（2026-10-21） |
| 。参考（TTM）（自社比の目安はこちらで比較） | `price_date` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 848 | 残す（2026-10-21） |
| — | `prior_4q_avg_yoy` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 745 | 残す（2026-10-21） |
| 。参考（TTM）（自社比の目安はこちらで比較） | `ptbv` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 820・823・846・846 | 残す（2026-10-21） |
| — | `q` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1157・1158・1158 | 残す（2026-10-21） |
| — | `quarter` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1283・1284 | 残す（2026-10-21） |
| （直近の四半期: ） | `quarter_end` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 831・831・843・844 | 残す（2026-10-21） |
| — | `quarters` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 658・659・659・688 | 残す（2026-10-21） |
| — | `raw` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1453 | 残す（2026-10-21） |
| 算出不可 | `reason` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 741・756・758・771 | 残す（2026-10-21） |
| — | `recent_4q_avg_yoy` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 745 | 残す（2026-10-21） |
| — | `revenue_growth_acceleration` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 738 | 残す（2026-10-21） |
| 直近16四半期分のデータ不足 | `roic_trend` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 752 | 残す（2026-10-21） |
| — | `roic_wacc_ratio` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 758 | 残す（2026-10-21） |
| 純利益（普通株主帰属のタグなし） | `rotce` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 820・823・836・839 | 残す（2026-10-21） |
| 末と末の平均 | `rotce_basis` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 844 | 残す（2026-10-21） |
| 。参考（TTM）（自社比の目安はこちらで比較） | `rotce_ttm` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 845・845 | 残す（2026-10-21） |
| 直近4年中3年以上で算出不能（営業赤字等） | `sbc_ratio` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 768 | 残す（2026-10-21） |
| 。参考（TTM）（自社比の目安はこちらで比較） | `shares_quarter_end` | ほかの書き手あり<br>`docs/common/sec_data/rotce/AAPL.json`<br>`docs/common/sec_data/rotce/ALAB.json` | 848 | 残す（2026-10-21） |
| — | `signal` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 851・852 | 残す（2026-10-21） |
| — | `snippet` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1271 | 残す（2026-10-21） |
| >出典: ${co.source \|\| | `source` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 889 | 残す（2026-10-21） |
| 調整なし | `sources` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1260・1260・1262・1506 | 残す（2026-10-21） |
| — | `special_flags` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 660・660・1164・1164 | 残す（2026-10-21） |
| — | `special_notes` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1165・1165・1204・1204 | 残す（2026-10-21） |
| — | `tanuki` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 674 | 残す（2026-10-21） |
| — | `ticker` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 630 | 残す（2026-10-21） |
| — | `tickers` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 630 | 残す（2026-10-21） |
| — | `ttm` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1075・1075・1076・1566 | 残す（2026-10-21） |
| — | `upc_prereorg_zero_profit` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 1204・1485 | 残す（2026-10-21） |
| ガイダンス（）<span style= | `value` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 621・642・741・742 | 残す（2026-10-21） |
| — | `values` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 871・921 | 残す（2026-10-21） |
| （ROIC、WACC=10%基準） | `year` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 761 | 残す（2026-10-21） |
| — | `years` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 755 | 残す（2026-10-21） |

### `docs/value-monitor/adjusted_eps_analyzer/tickers.html`（1項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `value` | この段階の書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/summary.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/{T}/annual.json` | 330 | 残す（2026-10-21） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/value-monitor/adjusted_eps_analyzer/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `action`（この段階の書き手あり）<br>`buy_checklist`（ほかの書き手あり）<br>`company_name`（この段階の書き手あり）<br>`deviation_rate`（画面の中で作る値）<br>`eps_ratio`（この段階の書き手あり）<br>`fear_greed`（ほかの書き手あり）<br>`fg_score`（ほかの書き手あり）<br>`gaap_to_adj_positive`（この段階の書き手あり）<br>`health`（この段階の書き手あり）<br>`last_updated`（この段階の書き手あり）<br>`points`（ほかの書き手あり）<br>`score`（この段階の書き手あり）<br>`tanuki`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり）<br>`triggered`（ほかの書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`yoy_growth`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表） |
| （JSで作る要素 #main-table） | `adjusted_eps`（この段階の書き手あり）<br>`book_append_sheet`（書き手なし）<br>`book_new`（書き手なし）<br>`company_name`（この段階の書き手あり）<br>`days`（この段階の書き手あり）<br>`deviation_rate`（画面の中で作る値）<br>`eps_diff`（この段階の書き手あり）<br>`eps_ratio`（この段階の書き手あり）<br>`gaap_eps`（この段階の書き手あり）<br>`gaap_to_adj_positive`（この段階の書き手あり）<br>`health`（この段階の書き手あり）<br>`latest_filing_date`（この段階の書き手あり）<br>`latest_fiscal_quarter`（この段階の書き手あり）<br>`stale`（この段階の書き手あり）<br>`stale_days`（この段階の書き手あり）<br>`stale_limit_days`（この段階の書き手あり）<br>`table_to_sheet`（書き手なし）<br>`text`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`yoy_growth`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表） |

### `docs/value-monitor/adjusted_eps_analyzer/stock.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| ヘッダー | `value`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| エラー | `error`（この段階の書き手あり）<br>`execution_metrics`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり）<br>`special_flags`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| メインコンテンツ | `last_updated`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| 銘柄ヘッダー | `next_earnings_date`（ほかの書き手あり）<br>`tanuki`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| メトリクスカード | `adjusted_eps`（この段階の書き手あり）<br>`eps_diff_pct`（この段階の書き手あり）<br>`eps_discrepancy`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`gaap_eps`（この段階の書き手あり）<br>`official_eps`（この段階の書き手あり）<br>`q`（この段階の書き手あり）<br>`special_flags`（この段階の書き手あり）<br>`special_notes`（この段階の書き手あり）<br>`upc_prereorg_zero_profit`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| 経営者実行力評価（参考指標、[[HYPECORE-EXPECTATION-FRAMEWORK-EPIC-1]]④、2026-09-23） | `period_end`（この段階の書き手あり）<br>`prior_4q_avg_yoy`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`recent_4q_avg_yoy`（この段階の書き手あり）<br>`revenue_growth_acceleration`（この段階の書き手あり）<br>`roic_trend`（この段階の書き手あり）<br>`roic_wacc_ratio`（この段階の書き手あり）<br>`sbc_ratio`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`year`（この段階の書き手あり）<br>`years`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| ROTCE・P/TBV（[[ROTCE-PTBV-1]]、2026-10-10、参考表示） | `current`（この段階の書き手あり）<br>`history`（この段階の書き手あり）<br>`missing_components`（この段階の書き手あり）<br>`net_income_source`（この段階の書き手あり）<br>`notes`（この段階の書き手あり）<br>`percentile`（この段階の書き手あり）<br>`prev_quarter_end`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`price_date`（この段階の書き手あり）<br>`ptbv`（この段階の書き手あり）<br>`quarter_end`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`rotce`（この段階の書き手あり）<br>`rotce_basis`（この段階の書き手あり）<br>`rotce_ttm`（この段階の書き手あり）<br>`shares_quarter_end`（ほかの書き手あり）<br>`signal`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| 会社発表のROTCE（[[ROTCE-QUARTERLY-ANNUALIZED-1]]、config/company_reported_metrics.jsonに登録した銘柄だけ） | `company_reported`（この段階の書き手あり）<br>`computed`（この段階の書き手あり）<br>`definition`（この段階の書き手あり）<br>`diff`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`excluded_from_percentile`（この段階の書き手あり）<br>`filled_components`（この段階の書き手あり）<br>`filled_from_annual`（この段階の書き手あり）<br>`guidance`（この段階の書き手あり）<br>`high`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`last_registered_quarter_end`（この段階の書き手あり）<br>`latest_quarter_end`（この段階の書き手あり）<br>`latest_registered`（この段階の書き手あり）<br>`long_term_target`（この段階の書き手あり）<br>`low`（この段階の書き手あり）<br>`n_excluded_assumed_zero`（この段階の書き手あり）<br>`n_quarters`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`ptbv`（この段階の書き手あり）<br>`quarter_end`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`rotce`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`values`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| PER比較（Addition G） | `components`（この段階の書き手あり）<br>`per_adjusted_ttm`（ほかの書き手あり）<br>`per_gaap_ttm_sec`（ほかの書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| 期間ピッカー | `add`（この段階の書き手あり）<br>`ai_analysis`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり）<br>`ttm`（この段階の書き手あり）<br>`value`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| チャート | `adjusted_eps`（この段階の書き手あり）<br>`eps`（この段階の書き手あり）<br>`fiscal_year`（この段階の書き手あり）<br>`gaap_eps`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`period_end`（この段階の書き手あり）<br>`quarter`（この段階の書き手あり）<br>`special_flags`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| AI分析 | `comment`（この段階の書き手あり）<br>`confidence`（この段階の書き手あり）<br>`health`（この段階の書き手あり）<br>`item`（この段階の書き手あり）<br>`snippet`（この段階の書き手あり）<br>`sources`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| ウォーターフォール図 | `adjusted_net_income`（この段階の書き手あり）<br>`adjustments`（この段階の書き手あり）<br>`diluted_shares_used`（この段階の書き手あり）<br>`gaap_net_income`（この段階の書き手あり）<br>`item_id`（この段階の書き手あり）<br>`item_name`（この段階の書き手あり）<br>`net_adjustment_total`（この段階の書き手あり）<br>`net_amount`（この段階の書き手あり）<br>`raw`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| 調整内訳 | `add`（この段階の書き手あり）<br>`adjustments`（この段階の書き手あり）<br>`ai_analysis`（この段階の書き手あり）<br>`confidence`（この段階の書き手あり）<br>`extracted_from`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`item`（この段階の書き手あり）<br>`item_id`（この段階の書き手あり）<br>`item_name`（この段階の書き手あり）<br>`net_amount`（この段階の書き手あり）<br>`open`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`sources`（この段階の書き手あり）<br>`special_flags`（この段階の書き手あり）<br>`special_notes`（この段階の書き手あり）<br>`ttm`（この段階の書き手あり）<br>`upc_prereorg_zero_profit`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |
| （区画を決められない） | `filing_date`（この段階の書き手あり）<br>`period_end`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断） |

### `docs/value-monitor/adjusted_eps_analyzer/tickers.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| DataTables CSS | `value`（この段階の書き手あり） | 残す（2026-10-21） |

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | EPSか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | はい | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。EPSのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | EPSを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）

## 本番外のコード（src/value/adjusted_eps_analyzer）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（11ファイル・3,511行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `adjustment_detector.py` | 165 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |
| `ai_analyzer.py` | 152 | — | `common/sec_data/report_consistency_check.py` | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |
| `company_metadata.py` | 39 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |
| `eps_calculator.py` | 73 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |
| `execution_metrics.py` | 125 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 1件 |
| `extract_key_facts.py` | 1,231 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 10件 |
| `fair_value_detector.py` | 440 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 2件 |
| `maturity_monitor.py` | 84 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |
| `pipeline.py` | 1,100 | `.github/workflows/Adjusted_Eps_Analyzer_update.yml` | `common/registration/register_ticker.py`<br>`common/sec_data/report_consistency_check.py`<br>`tools/sim/sim.py` | — | 12件 |
| `sector_classifier_v2.py` | 44 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 1件 |
| `tax_adjuster.py` | 58 | — | — | `src/value/adjusted_eps_analyzer/pipeline.py` | 0件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
