# TANUKI VALUATION・TANUKI Scoreの出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`tanuki_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/value-monitor/tanuki_valuation/`・`docs/value-monitor/tanuki_score/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-20）。画面の区画はKoichiさんの判断で「今日の特選銘柄」だけ消し、ほかは残す。出力・キー・本番外のコードはチャット側の判断。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 10（ファイル 9・人が見るもの 1）／読み手0件 0／テストだけ 0／1件 2／2件以上 7／規則の二重 0（検出式 13種のうち。TANUKIのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 505（この段階の書き手あり 451・ほかの書き手あり 40・画面の中で作る値 6・**書き手なし 8**）／書き手があるのに誰も読まないキー **19**（今の書き手のコードに無いキー 73 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 5件＋ファイル名で当たった行 9件／解決できた読み込み 32件＋ファイル名で当たった行 66件（12.5%）→ **当たる**

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `common/method_change.py` 行 43（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `"tanuki": ("docs/value-monitor/tanuki_valuation/data", "{T}/latest.json"),`
- `scripts/method_change_scope.py` 行 199（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `p = os.path.join(src, t, "latest.json")`
- `src/universe/fear_regime.py` 行 120（`docs/value-monitor/tanuki_valuation/data/{T}/history.json`）: `if not (p / "history.json").exists() or not (p / "score_history.json").exists():`
- `src/universe/fear_regime.py` 行 122（`docs/value-monitor/tanuki_valuation/data/{T}/history.json`）: `rows = sorted((r["date"][:10], r["upside_percent"], r["intrinsic_value_per_share"]) for r in _jl(p / "history.json")`
- `src/universe/fear_regime.py` 行 133（`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json`）: `sh = sorted((r["date"][:10], r.get("funda_score")) for r in _jl(p / "score_history.json") if r["date"][:10] <= as_of)`
- `src/universe/fear_regime.py` 行 136（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `dil = _jl(p / "latest.json").get("financial_health", {}).get("dilution_3yr_annual_pct")`
- `tools/sim/sim.py` 行 116（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `tickers = sorted(d for d in os.listdir(tanuki_dir) if os.path.isfile(os.path.join(tanuki_dir, d, "latest.json")))`
- `tools/sim/sim.py` 行 193（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `p = os.path.join(base, sub, ticker, "latest.json")`
- `tools/sim/sim.py` 行 205（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: `ts = sorted(t for t in os.listdir(d) if os.path.isfile(os.path.join(d, t, "latest.json")))`

## 消したもの（段階2、2026-10-20）

- `src/value/tanuki_valuation の diag_iv_trace.py・growth_model_audit.py・remove_legacy_tanuki_score.py・pipeline_log.txt`: 削除（2026-10-20、本番外。参照は自分自身のほか0件、計407行と UTF-16 のログ）
- `docs/value-monitor/tanuki_score/daily_pick.json・history.json`: 削除（2026-10-20。2026-06-27 から更新が無く、書き手・読み手0件。画面は integrated-dashboard を読む）
- `誰も読まないキー14個（latest.json 等への書き込み）`: 書き込みをやめた（2026-10-20）: avg_rev_growth_lagged・assumed_realization_years・intrinsic_value_pt・is_provisional・moat_gross_margin_norm・moat_roic_norm・moat_fcf_margin_norm・forward_earnings_yield・shares_yr_now_label・shares_yr_3ago_label・upside_pct・validated_at・hype_phase_label・hype_substage_label。98銘柄の latest.json の iv・判定・RICE・TANUKI Score は前後で同じ
- `今日の特選銘柄（src/value/tanuki_score/daily_pick.py・docs/integrated-dashboard/daily_pick.json・history.json・tanuki_score/index.html の区画・TANUKI_Score_Update.yml の段）`: 削除（2026-10-20、Koichiさんの判断で機能をまるごと。history.json の読み手は daily_pick.py 自身だけだった。src/value/tanuki_score/ と docs/integrated-dashboard/ はフォルダごと無くなった。判定の実績表は score_history.json を読み、影響なし）

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>（1ファイル） | score_watcherが前回の判定を覚えておく控え（判定の変化の通知に使う） | `score_watcher.py:save_state` | 1 | — | — | — | 残す（2026-10-20） |
| 1件 | `docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>（117ファイル） | 銘柄ごとのHypeCoreのライフサイクル・ステージ・フェーズの推移（TANUKIの実行のたびに1行） | `pipeline.py:TanukiValuationPipeline._save_hypecore_history` | 1 | value-monitor/tanuki_valuation/stock.html（直接） | 効く: TANUKI VALUATIONの画面 | — | 残す（2026-10-20） |
| 2件以上 | `config/beta_config.json`<br>（1ファイル） | 銘柄ごとのβ（市場との連動の強さ）の上書きの設定。WACCの計算に使う | `beta_fetcher.py:save_config` | 9・テスト13 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | — | AS-IS-013 | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/tickers.json`<br>（1ファイル） | 一覧のページ用の、全銘柄の理論株価・判定の要約 | `pipeline.py:TanukiValuationPipeline._save_tickers_index` | 10・テスト4 | common/ticker-links.js（直接）<br>portfolio/index.html（直接）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（直接）<br>value-monitor/tanuki_valuation/stock.html（直接）<br>value-monitor/universe_screen/index.html（直接） | 効く: TANUKI VALUATIONの画面・TANUKI SCOREの画面 | — | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/{T}/history.json`<br>（115ファイル） | 銘柄ごとの理論株価・上振れ余地・成長率などの推移（実行ごとに1行） | `pipeline.py:TanukiValuationPipeline._save_result` | 7・テスト1 | index.html（経由）<br>portfolio/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（直接）<br>value-monitor/universe_screen/index.html（経由） | 効く: HypeCore（TANUKI のtiming・判定の入力）・TANUKI VALUATIONの画面 | — | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`<br>（43141ファイル） | 銘柄ごとの、実行の日時ごとの評価の全体のスナップショット | `pipeline.py:TanukiValuationPipeline._save_result` | 2 | index.html（経由）<br>portfolio/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: HypeCore（TANUKI のtiming・判定の入力） | AS-IS-047・AS-IS-116・AS-IS-258・AS-IS-297・AS-IS-298・AS-IS-299・AS-IS-438・AS-IS-439・AS-IS-506 | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/{T}/latest.json`<br>（115ファイル） | 銘柄ごとの最新の評価の全体（理論株価・判定・DCF・RICE・各指標）。個別ページが読む | `pipeline.py:TanukiValuationPipeline._save_result`<br>`pipeline.py:TanukiValuationPipeline._save_result` | 26・テスト21 | index.html（経由）<br>market-monitor/market-pulse/index.html（経由）<br>portfolio/index.html（直接）<br>portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/stock.html（直接）<br>value-monitor/hypecore/detail.html（直接）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（直接）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（直接）<br>value-monitor/tanuki_valuation/stock.html（直接）<br>value-monitor/universe_screen/index.html（経由） | 効く: HypeCore（TANUKI のtiming・判定の入力）・保有銘柄の監視（TANUKI TAIL）・TANUKI VALUATIONの画面・TANUKI SCOREの画面 | AS-IS-056・AS-IS-071 | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/{T}/report.txt`<br>（115ファイル） | 銘柄ごとの評価の計算の説明（人が読む文の形式のレポート） | `pipeline.py:TanukiValuationPipeline._save_report` | 3・テスト3 | value-monitor/tanuki_valuation/stock.html（直接） | 効く: TANUKI VALUATIONの画面 | AS-IS-045・AS-IS-056・AS-IS-057・AS-IS-058・AS-IS-060 | 残す（2026-10-20） |
| 2件以上 | `docs/value-monitor/tanuki_valuation/data/{T}/score_history.json`<br>（117ファイル） | 銘柄ごとのTANUKI SCORE（funda等）・判定時の株価と、その後30・60・90日の値動きの推移 | `pipeline.py:TanukiValuationPipeline._save_result`<br>`score_verifier.py:verify_ticker` | 3・テスト3 | value-monitor/tanuki_score/index.html（直接） | 効く: TANUKI SCOREの画面 | — | 残す（2026-10-20） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|
| `${GITHUB_STEP_SUMMARY}` | GitHub Actionsの実行の画面に出す要約（人が見る） | `beta_fetcher.py:main`<br>`score_watcher.py:main` | .github/workflows/Beta_Config_Update.yml<br>.github/workflows/TANUKI_VALUATION_Update.yml |

## 読み手の内訳

### `docs/value-monitor/tanuki_valuation/data/.watcher_state.json`（1件）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `AAPL`(0)・`ABBV`(0)・`ABNB`(0)・`ADBE`(0)・`ADP`(0)・`ADSK`(0)・`ALAB`(0)・`AMAT`(0)・`AMD`(0)・`AMZN`(0)・`ANET`(0)・`APLD`(0)・`APP`(0)・`ASTS`(0)・`AVAV`(0)・`AVGO`(0)・`BE`(0)・`BKNG`(0)・`BROS`(0)・`BSY`(0)・`CAKE`(0)・`CART`(0)・`CAT`(0)・`CDNS`(0)・`CEG`(0)・`CELH`(0)・`CIEN`(0)・`CIX`(0)・`COHR`(0)・`CPRT`(0)・`CRDO`(0)・`CRM`(0)・`CRWD`(0)・`CRWV`(0)・`CSGP`(0)・`DASH`(0)・`DDOG`(0)・`DELL`(0)・`DOCN`(0)・`ELF`(0) ほか77
- Python・保存済みファイル: `src/value/tanuki_valuation/score_watcher.py` 行 45・66・358・401（経由 `src/value/tanuki_valuation/score_watcher.py::load_state`）

### `docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`（1件）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 560

### `config/beta_config.json`（2件以上）
- 起動元: .github/workflows/Beta_Config_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `_comment`(0)・`_damodaran_ref_2025`(0)・`_update_note`(0)・`_updated_at`(1)・`overrides`(8)
- Python・保存済みファイル: `common/registration/register_ticker.py` 行 100
- Python・保存済みファイル: `common/sec_data/audit.py` 行 33・321・412・491（経由 `common/sec_data/audit.py::audit_beta_drift`）
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 50・79・101・108・191・219・236・284・332・449・465・473 ほか5（経由 `common/sec_data/registration_validator.py::_load_json`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 272
- Python・保存済みファイル: `common/system_health.py` 行 208・312・1583・1712（経由 `common/system_health.py::check_h_config`）
- Python・保存済みファイル: `src/value/tanuki_valuation/beta_fetcher.py` 行 42・74・196・311・342（経由 `src/value/tanuki_valuation/beta_fetcher.py::load_config`）
- Python・保存済みファイル: `src/value/tanuki_valuation/core_calculator.py` 行 302・1070（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 502・508・522・577（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 541・577・1151・1222・1246・1511・2043・2044（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 87・95・99・104・111（経由 `common/sec_data/audit.py::audit_beta_drift`）
- テスト・保存済みファイル: `tests/test_core_calculator_rf_reference.py` 行 23（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_core_calculator_v0_note.py` 行 47・54・63・72（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_dcf_phase1_taper.py` 行 91（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99・105・111（経由 `common/sec_data/audit.py::audit_beta_drift`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 39（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_phase2_cap.py` 行 36（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 211・233・253・266・285・289・294・299・304・309・642・662 ほか22（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 55（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_reverse_growth.py` 行 43・50・103・107（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_h_config`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 61・66（経由 `src/value/tanuki_valuation/data_fetcher.py::resolve_beta_config_path`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/system_health.py::check_h_config`）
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
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/universe_screen/index.html`

### `docs/value-monitor/tanuki_valuation/data/tickers.json`（2件以上）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `count`(4)・`tickers`(12)・`updated_at`(0)
- Python・保存済みファイル: `common/sec_data/audit.py` 行 56・59・372・491（経由 `common/sec_data/audit.py::get_registered_tickers`）
- Python・保存済みファイル: `common/system_health.py` 行 162・1570・1579・1712（経由 `common/sec_data/audit.py::get_registered_tickers`、`common/system_health.py::check_d_actions`）
- Python・保存済みファイル: `src/value/tanuki_valuation/beta_fetcher.py` 行 86・89・302・342（経由 `src/value/tanuki_valuation/beta_fetcher.py::get_registered_tickers`）
- Python・保存済みファイル: `src/value/tanuki_valuation/score_watcher.py` 行 56・59・351・401（経由 `src/value/tanuki_valuation/score_watcher.py::get_tickers`）
- JS・HTML・保存済みファイル: `docs/common/ticker-links.js` 行 30
- JS・HTML・保存済みファイル: `docs/portfolio/index.html` 行 341
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 504
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/index.html` 行 594
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 2901
- JS・HTML・保存済みファイル: `docs/value-monitor/universe_screen/index.html` 行 216
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99・105・111（経由 `common/sec_data/audit.py::get_registered_tickers`）
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 216
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/sec_data/audit.py::get_registered_tickers`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/sec_data/audit.py::get_registered_tickers`）

### `docs/value-monitor/tanuki_valuation/data/{T}/history.json`（2件以上）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- Python・保存済みファイル: `common/multiples.py` 行 69・76・136・165・173・312・355・415・416・419・420・422 ほか10（経由 `common/multiples.py::_load`、`common/multiples.py::recorded_prices`）
- Python・保存済みファイル: `common/stage_v2.py` 行 339・344・355（経由 `common/multiples.py::_load`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 151・153・154・321・330（経由 `common/multiples.py::_load`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 246（経由 `common/multiples.py::_load`）
- Python・保存済みファイル: `src/value/stonks_silo/valuation_fetcher.py` 行 99（経由 `common/multiples.py::_load`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 101（経由 `common/multiples.py::_load`）
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 900
- テスト・保存済みファイル: `tests/test_multiples.py` 行 145（経由 `common/multiples.py::_load`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`（2件以上）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `alpha`(0)・`alpha_was_capped`(0)・`approx_value`(0)・`basis_mix`(1)・`basis_recast_pending`(0)・`beta`(0)・`bs_adjustment`(0)・`calculation_date`(1)・`calculation_steps`(0)・`components`(1)・`dcf_components`(0)・`dcf_type`(0)・`fcf_base`(0)・`fcf_estimation`(0)・`fcf_outlier`(0)・`fcf_source`(0)・`fcf_ttm_end`(0)・`fcf_ttm_periods`(0)・`formula`(0)・`future_values`(0)・`growth`(0)・`growth_options`(0)・`growth_scenarios`(0)・`implied_irr`(0)・`intrinsic_value_beta`(0)・`intrinsic_value_per_share`(2)・`intrinsic_value_pt`(0)・`intrinsic_value_rf`(0)・`intrinsic_value_rf_rate`(0)・`invalid`(1)・`invalid_reason`(0)・`kpi_data`(0)・`latest_period_missing`(0)・`m_total`(0)・`maturity_profile`(0)・`method_change`(0)・`method_change_applied`(0)・`method_change_prev_missing`(0)・`phase1_growth`(0)・`rd_capitalization`(0) ほか24
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 360・558・1100・1309（経由 `src/value/hypecore/hypecore.py::fetch_tanuki_iv`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 121（経由 `src/value/hypecore/hypecore.py::fetch_tanuki_iv`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/value-monitor/tanuki_valuation/data/{T}/latest.json`（2件以上）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `alpha`(4)・`alpha_was_capped`(2)・`basis_mix`(4)・`basis_recast_pending`(2)・`bs_adjustment`(5)・`calculation_date`(9)・`components`(24)・`computed_runway_basis`(1)・`computed_runway_basis_reason`(1)・`computed_runway_months`(3)・`computed_runway_ttm_end`(1)・`dcf_components`(6)・`dcf_type`(4)・`dilution_comment`(2)・`dilution_severity`(2)・`dupont`(5)・`earnings_pending`(5)・`eps_revision_mark`(3)・`erp`(2)・`fcf_base`(6)・`fcf_estimation`(4)・`fcf_history`(7)・`fcf_margin_bear_mult_applied`(1)・`fcf_margin_note`(1)・`fcf_outlier`(5)・`fcf_source`(0)・`fcf_ttm_end`(2)・`fcf_ttm_periods`(0)・`fcfe_valuation`(0)・`financial_health`(8)・`formula`(2)・`funda_score`(7)・`future_values`(4)・`growth`(12)・`growth_options`(3)・`growth_sanity`(6)・`growth_scenarios`(6)・`guidance_gap`(3)・`handset_growth_age`(3)・`intrinsic_value_beta`(3) ほか52
- Python・保存済みファイル: `common/earnings_pending.py` 行 125・132・134（経由 `common/earnings_pending.py::_load_prev`）
- Python・保存済みファイル: `common/screening/dcf_validity_checker.py` 行 68・82・168・205・228・256・363・366・369・370・371・372 ほか2（経由 `common/screening/dcf_validity_checker.py::_load_json`、`common/screening/dcf_validity_checker.py::check_ticker`）
- Python・保存済みファイル: `common/sec_data/audit.py` 行 127・138・227・382・491（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 79・101・108・163・191・219・236・284・332・424・449・465 ほか8（経由 `common/sec_data/registration_validator.py::_latest_json`、`common/sec_data/registration_validator.py::_load_json`、`common/sec_data/registration_validator.py::check_p1_registration_completeness` ほか）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1609・1613・1836・2246・2250・2312・2315・2535・2733・2762・2773・3298 ほか4（経由 `common/screening/dcf_validity_checker.py::_load_json`、`common/sec_data/report_consistency_check.py::_check_dcf_validation_failures`、`common/sec_data/report_consistency_check.py::_check_latest_period_missing` ほか）
- Python・保存済みファイル: `common/system_health.py` 行 89・135・140・1576・1578・1712（経由 `common/sec_data/audit.py::audit_ticker`、`common/system_health.py::check_c_latest`）
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 1589・1626・2005・2007（経由 `src/market/market_pulse/market_calendar.py::earnings_events`、`src/market/market_pulse/sector_rotation.py::_tanuki_score`）
- Python・保存済みファイル: `src/market/market_pulse/market_calendar.py` 行 122・125・215（経由 `src/market/market_pulse/market_calendar.py::earnings_events`）
- Python・保存済みファイル: `src/market/market_pulse/sector_rotation.py` 行 245・279（経由 `src/market/market_pulse/sector_rotation.py::_tanuki_score`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 136・138・140・315・317・1609・1610・1817・1829・1853（経由 `src/tail/quarterly_review_generator.py::load_layer1_financials`、`src/tail/quarterly_review_generator.py::load_tanuki_valuation`、`src/tail/tail_dcf_bridge.py::_load_latest_valuation`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 73・76・159・161・194・207・337・349（経由 `src/tail/tail_dcf_bridge.py::_load_latest_valuation`、`src/tail/tail_dcf_bridge.py::_load_layer1_financials`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 372・374・558・1100・1309（経由 `src/value/hypecore/hypecore.py::fetch_tanuki_iv`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 604・3450・3886（経由 `common/earnings_pending.py::_load_prev`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._save_tickers_index`）
- Python・保存済みファイル: `src/value/tanuki_valuation/score_watcher.py` 行 79・82・124・364・401（経由 `src/value/tanuki_valuation/score_watcher.py::load_latest`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 121（経由 `src/value/hypecore/hypecore.py::fetch_tanuki_iv`）
- JS・HTML・保存済みファイル: `docs/portfolio/index.html` 行 406
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 389
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 1031
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/index.html` 行 281
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/stock.html` 行 676
- JS・HTML・保存済みファイル: `docs/value-monitor/hypecore/detail.html` 行 454・701
- JS・HTML・保存済みファイル: `docs/value-monitor/stonks-silo/index.html` 行 519・701
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 513
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/index.html` 行 609
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 888・2907
- ワークフロー・保存済みファイル: `.github/workflows/TANUKI_VALUATION_Update.yml` 行 114
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 66・71・78（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_latest_period_missing`）
- テスト・保存済みファイル: `tests/test_close_missing_price.py` 行 129・139・149（経由 `src/value/tanuki_valuation/score_watcher.py::load_latest`）
- テスト・保存済みファイル: `tests/test_dcf_validity_checker.py` 行 46・64・77・86・95・107・118・128・133・143・155・165（経由 `common/screening/dcf_validity_checker.py::_load_json`）
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_earnings_pending.py` 行 43・68（経由 `common/earnings_pending.py::_load_prev`）
- テスト・保存済みファイル: `tests/test_iv_formula.py` 行 47・50・57（経由 `tests/test_iv_formula.py::_load`）
- テスト・保存済みファイル: `tests/test_latest_period_guard.py` 行 107（経由 `common/sec_data/report_consistency_check.py::_check_latest_period_missing`）
- テスト・保存済みファイル: `tests/test_market_pulse_implc.py` 行 445
- テスト・保存済みファイル: `tests/test_market_pulse_sector_rotation.py` 行 173
- テスト・保存済みファイル: `tests/test_method_change.py` 行 78・88・197・211・218（経由 `src/value/tanuki_valuation/score_watcher.py::load_latest`）
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 95・106・113・122・130・138・151・160・733（経由 `tests/test_output_inventory_check.py::_tanuki_inventory`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 461・500・522・2227・2244・2287・2314・2344・2367・2379・2392・2403 ほか18（経由 `common/earnings_pending.py::_load_prev`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_latest_period_missing`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_c_latest`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 94・97
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131（経由 `common/earnings_pending.py::_load_prev`）
- テスト・保存済みファイル: `tests/test_stock_html_waterfall_rm.py` 行 62
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/system_health.py::check_c_latest`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_tanuki_valuation`）
- テスト・保存済みファイル: `tests/test_tail_review_period_filter.py` 行 77・86・94（経由 `src/tail/quarterly_review_generator.py::load_layer1_financials`）
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/universe_screen/index.html`

### `docs/value-monitor/tanuki_valuation/data/{T}/report.txt`（2件以上）
- 起動元: .github/workflows/TANUKI_VALUATION_Update.yml
- Python・保存済みファイル: `common/screening/report_txt_parser.py` 行 245・248・265・275・280・305（経由 `common/screening/report_txt_parser.py::_all_tickers_with_report`、`common/screening/report_txt_parser.py::parse_ticker_report`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 2304・2307・2531・3262・3298・3594（経由 `common/sec_data/report_consistency_check.py::_read_report`、`common/sec_data/report_consistency_check.py::run_checks`）
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 3025
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::run_checks`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::run_checks`）
- テスト・保存済みファイル: `tests/test_report_txt_parser.py` 行 25・35・36・37・43・49・50（経由 `common/screening/report_txt_parser.py::_all_tickers_with_report`、`tests/test_report_txt_parser.py::_make_report`）

### `docs/value-monitor/tanuki_valuation/data/{T}/score_history.json`（2件以上）
- 起動元: .github/workflows/Score_Verifier.yml・.github/workflows/TANUKI_VALUATION_Update.yml
- Python・保存済みファイル: `common/system_health.py` 行 104・109・1577・1712（経由 `common/system_health.py::check_b_score_history`）
- Python・保存済みファイル: `tools/judgment_log.py` 行 32・77
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 848
- テスト・保存済みファイル: `tests/test_judgment_log.py` 行 65・66・67（経由 `tools/judgment_log.py::system_on`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_b_score_history`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/system_health.py::check_b_score_history`）

## 画面の項目

画面（`docs/value-monitor/tanuki_score/index.html`・`docs/value-monitor/tanuki_valuation/index.html`・`docs/value-monitor/tanuki_valuation/stock.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）

- `market_data`（`docs/value-monitor/tanuki_score/index.html` 行 947）: が
- `adj_net_income`（`docs/value-monitor/tanuki_valuation/stock.html` 行 976）
- `conversion_rate`（`docs/value-monitor/tanuki_valuation/stock.html` 行 977・1077）
- `divergence_ratio`（`docs/value-monitor/tanuki_valuation/stock.html` 行 978・1069）
- `divergence_warning`（`docs/value-monitor/tanuki_valuation/stock.html` 行 979）
- `ma_addback_detected_but_not_applied`（`docs/value-monitor/tanuki_valuation/stock.html` 行 986）
- `ma_addback_excluded`（`docs/value-monitor/tanuki_valuation/stock.html` 行 985）
- `rate_is_sector_default`（`docs/value-monitor/tanuki_valuation/stock.html` 行 1076）

### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `age_days`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 手書きの成長率（handset_growth）の鮮度の日数。status が stale になった理由を、人（Claude Code）が latest.json で確かめる
- `announced_period_end_est`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 決算は反映前の印（earnings_pending）の根拠。印が付いた・外れた理由を、決算の後の確認手順で、人（Claude Code）が latest.json を開いて確かめる
- `calculation_steps`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）: 残す（監査用）: 履歴ファイルの計算過程。過去の理論株価が今と違うとき、人（Claude Code）が history/{日付}.json を開いて、当時の計算の各段を比べる
- `dilution_basis`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 希薄化の率の取り方（3年／上場来）。希薄化の判定が動いたとき、人（Claude Code）が latest.json でどちらの基準だったかを確かめる
- `dupont_bs_period`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `earnings_source`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 決算は反映前の印（earnings_pending）の根拠。印が付いた・外れた理由を、決算の後の確認手順で、人（Claude Code）が latest.json を開いて確かめる
- `estimates_fetched_at`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 成長率と予想の差（guidance_gap）の予想を取った時刻。Market Data Weekly の後の確認で、人（Claude Code）が予想の鮮度を確かめる
- `fallback`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（監査用）: セグメント別の成長率の XBRL が2四半期以上古く、設定（segment_config）の静的値に戻したか（segment_xbrl_status.fallback）。DCF の成長率の出どころが変わった理由を、人（Claude Code）が latest.json で確かめる
- `fiscal_year_end`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）: 残す（監査用）: 履歴ファイルの会計年度末。過去の行を読む人（Claude Code）が、その行が何年度の値かを確かめる
- `formula_verification`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`、`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（動的な読み）: validator の検証の結果（validation.checks）。overall の判定を validator が読む
- `g_fundamental`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（動的な読み）: report_consistency_check.py が名前の組（_REC_G_CANDIDATE_KEYS）で読む（一覧の読みの形では拾えない）
- `max_eps`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `max_eps_ttm_end`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `method_change_prev_missing`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `pt_shares_consistency`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`、`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（動的な読み）: validator の検証の結果（validation.checks）。overall の判定を validator が読む
- `rec_evidence_weight`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 成長率の健全性（growth_sanity）の根拠の重み。推奨成長率が動いたとき、人（Claude Code）が根拠の強さを latest.json で確かめる
- `segment_quarter`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `segment_xbrl_status`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む
- `v0_note`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`、`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `adj_net_income`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `adjusted_net_income`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `alpha_clipped`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `alpha_raw`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `applicable`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `approx_value`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `assumed_realization_years`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `avg_rev_growth_lagged`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `base_cagr`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `config_growth`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `constraints`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `conversion_rate`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `current_subgroup`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `description`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `deviation_from_current`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `diluted_shares_used`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `direction`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `divergence_ratio`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `divergence_warning`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `equity_reinvestment_rate`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）
- `errors`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `extracted_from`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `fcf_calc_method`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `fcf_list`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `fcfe`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）
- `fcfe_valuation`（`docs/value-monitor/tanuki_valuation/data/{T}/latest.json`）
- `filing_date`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `gaap_net_income`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `implied_irr`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `inputs`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `intrinsic_value_pt`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `invalid`（`docs/value-monitor/tanuki_valuation/data/{T}/history.json`、`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `invalid_reason`（`docs/value-monitor/tanuki_valuation/data/{T}/history.json`、`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `is_provisional`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `key`（`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`）
- `kpi_data`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `last_updated`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `m_total`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `ma_addback_detected_but_not_applied`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `ma_addback_excluded`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `max`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `min`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `moat_fcf_margin_norm`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `moat_gross_margin_norm`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `moat_roic_norm`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `net_adjustment_total`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `net_amount`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `other`（`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`）
- `per_adjusted`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `per_is_forward`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `pre_tax`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `pretax_income`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `rate_is_sector_default`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `realized_ratio`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `reclassify_recommended`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `recommended_subgroup`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `required_growth_rf_base`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `required_growth_rf_live`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `software_system_reclassification`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `step1`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `step2`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `step3`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `step4`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `step5`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `sum`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `target_irr_deviation`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `tax_expense`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `tax_rate_applied`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `title`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `total_revenue`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `upside_pct`（`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json`）
- `v0_adjusted`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）
- `validated_at`（`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`）

### `docs/value-monitor/tanuki_score/index.html`（139項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| （確認3つのうちつ） | `action` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 316・316 | 残す（2026-10-20） |
| — | `all` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 509・845 | 残す（2026-10-20） |
| — | `analyst_revenue_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 610・614 | 残す（2026-10-20） |
| — | `asset_turnover` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1032・1297 | 残す（2026-10-20） |
| — | `available` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 575 | 残す（2026-10-20） |
| — | `base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 573 | 残す（2026-10-20） |
| — | `base_fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 554 | 残す（2026-10-20） |
| 市場データは米国終値 | `buy_checklist` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 498 | 残す（2026-10-20） |
| — | `buyback_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 618 | 残す（2026-10-20） |
| — | `components` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 555・556・557・576 | 残す（2026-10-20） |
| VIX指数 | `credit` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 493 | 残す（2026-10-20） |
| — | `cyclical` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 602・1240 | 残す（2026-10-20） |
| VIX指数 | `data_quality` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 495 | 残す（2026-10-20） |
| VIX指数 | `date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 494・496・920・921 | 残す（2026-10-20） |
| 銘柄 | `desc` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 736・760 | 残す（2026-10-20） |
| — | `detected` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 604 | 残す（2026-10-20） |
| — | `dilution_3yr_annual_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 598 | 残す（2026-10-20） |
| — | `dividend_yield` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 615 | 残す（2026-10-20） |
| — | `down_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 433 | 残す（2026-10-20） |
| DuPont信頼性LOW(${s.dupont?.reliability_rea | `dupont` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 596・980・984・984 | 残す（2026-10-20） |
| — | `earnings_pending` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 607・607 | 残す（2026-10-20） |
| 判定できない | `entries` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 339・1143・1150 | 残す（2026-10-20） |
| 📉EPS見通し悪化 | `eps_change_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 304・433 | 残す（2026-10-20） |
| — | `eps_revision_mark` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 612 | 残す（2026-10-20） |
| — | `excluded` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 984 | 残す（2026-10-20） |
| VIX指数 | `expected_close_date` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 495 | 残す（2026-10-20） |
| △床 | `fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 415・416・1180・1185 | 残す（2026-10-20） |
| — | `fcf_base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 554 | 残す（2026-10-20） |
| — | `fcf_floor_applied` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 557 | 残す（2026-10-20） |
| — | `fcf_history` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 603 | 残す（2026-10-20） |
| — | `fcf_outlier` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 604 | 残す（2026-10-20） |
| 市場データは米国終値 | `fear_greed` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 491・498 | 残す（2026-10-20） |
| — | `fg_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 314 | 残す（2026-10-20） |
| — | `fields` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 606 | 残す（2026-10-20） |
| 判定なし（比較できる四半期が | `filled_components` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1130 | 残す（2026-10-20） |
| 判定なし（比較できる四半期が | `filled_from_annual` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1125・1130・1149 | 残す（2026-10-20） |
| — | `financial_health` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 598・598・618・619 | 残す（2026-10-20） |
| — | `financial_leverage` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1033 | 残す（2026-10-20） |
| 銘柄なし | `funda` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json` | 421・421・637・637 | 残す（2026-10-20） |
| — | `funda_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 567 | 残す（2026-10-20） |
| β込みWACCで割り引いた上昇余地（参考。メインの上昇余地は割引率10%固定） | `g` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 435 | 残す（2026-10-20） |
| — | `gap_analyst_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 610 | 残す（2026-10-20） |
| — | `gap_tanuki_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 609 | 残す（2026-10-20） |
| 更新: （common/sec_data/rotce.py） | `generated_at` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1172 | 残す（2026-10-20） |
| — | `growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 432・597 | 残す（2026-10-20） |
| — | `growth_gap_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 613 | 残す（2026-10-20） |
| — | `guidance_gap` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 613・614・614・614 | 残す（2026-10-20） |
| — | `handset_growth_age` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 611・611・611 | 残す（2026-10-20） |
| 市場データは米国終値 | `held` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 497 | 残す（2026-10-20） |
| VIX指数 | `indicators` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 492 | 残す（2026-10-20） |
| 景気敏感() | `industry` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 600・1252 | 残す（2026-10-20） |
| — | `invalid` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json` | 871 | 残す（2026-10-20） |
| — | `key` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1227 | 残す（2026-10-20） |
| 区分ごとの件数 | `label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 420・651・655・671 | 残す（2026-10-20） |
| — | `latest_period_missing` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 606・606 | 残す（2026-10-20） |
| FCFは年次の値で評価（判定は通常どおり） | `layer3_period_end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 694 | 残す（2026-10-20） |
| 区分ごとの件数 | `length` | ほかの書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 487・549・606・645 | 残す（2026-10-20） |
| 悪化 | `marked` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 303・304 | 残す（2026-10-20） |
| が | `market_data` | 書き手なし | 947 | 残す（2026-10-20） |
| — | `matrix` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 571・665 | 残す（2026-10-20） |
| — | `max_eps_reliability` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 582 | 残す（2026-10-20） |
| — | `max_eps_shares` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 586 | 残す（2026-10-20） |
| — | `max_eps_shares_basis` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 584 | 残す（2026-10-20） |
| — | `monthly` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 549・549 | 残す（2026-10-20） |
| 判定なし（比較できる四半期が | `n_quarters` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1128 | 残す（2026-10-20） |
| — | `net_current_assets_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 617 | 残す（2026-10-20） |
| — | `net_debt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 619 | 残す（2026-10-20） |
| — | `net_margin` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1031・1298 | 残す（2026-10-20） |
| — | `no_data` | 画面の中で作る値 | 1142 | 残す（2026-10-20） |
| FCFは年次の値で評価（判定は通常どおり） | `note` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 691 | 残す（2026-10-20） |
| — | `payout_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 616 | 残す（2026-10-20） |
| — | `peg` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 579・677・678・678 | 残す（2026-10-20） |
| 低PER(x) | `per` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 428・428・676・676 | 残す（2026-10-20） |
| — | `per_forward_yf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 578 | 残す（2026-10-20） |
| — | `per_gaap_ttm_sec` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 577 | 残す（2026-10-20） |
| — | `per_max_eps_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 581 | 残す（2026-10-20） |
| （確認3つのうちつ） | `points` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 316 | 残す（2026-10-20） |
| — | `positive` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 703 | 残す（2026-10-20） |
| — | `price_at_judgment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 928・928 | 残す（2026-10-20） |
| — | `ps` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json` | 681・682・683 | 残す（2026-10-20） |
| — | `ps_ttm_sec` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 580 | 残す（2026-10-20） |
| — | `ptbv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1095・1095・1096・1096 | 残す（2026-10-20） |
| 判定なし（比較できる四半期が | `ptbv_pctl` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1129・1129 | 残す（2026-10-20） |
| \n直近の四半期: | `quarter_end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1131 | 残す（2026-10-20） |
| — | `qx` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 667・668・669 | 残す（2026-10-20） |
| — | `qy` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 667・668・669 | 残す（2026-10-20） |
| — | `rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 597 | 残す（2026-10-20） |
| β込みWACCで割り引いた上昇余地（参考。メインの上昇余地は割引率10%固定） | `reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 432・435・610・614 | 残す（2026-10-20） |
| — | `reliability` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1015・1259 | 残す（2026-10-20） |
| 一過性要因の可能性あり | `reliability_reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1017・1265 | 残す（2026-10-20） |
| — | `return_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json` | 875・875・875・929 | 残す（2026-10-20） |
| — | `return_60d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json` | 876・876・876・930 | 残す（2026-10-20） |
| — | `return_90d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json` | 877・878・878・931 | 残す（2026-10-20） |
| — | `rev_yoy` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 550 | 残す（2026-10-20） |
| — | `reverse_g` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 610 | 残す（2026-10-20） |
| — | `revisions_down_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 614 | 残す（2026-10-20） |
| — | `revisions_up_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 614 | 残す（2026-10-20） |
| — | `rice` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 573・573・575・599 | 残す（2026-10-20） |
| VIX指数 | `risk_off_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 493 | 残す（2026-10-20） |
| DuPont ROEと実績ROEの乖離が | `roe` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 979・1024・1024・1026 | 残す（2026-10-20） |
| — | `roe_10yr_avg` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 576 | 残す（2026-10-20） |
| DuPont ROEと実績ROEの乖離が | `roe_decomposed` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1009・1010・1014・1024 | 残す（2026-10-20） |
| — | `roic_wacc_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 599 | 残す（2026-10-20） |
| — | `rotce` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 1095・1096・1123・1124 | 残す（2026-10-20） |
| 判定なし（比較できる四半期が | `rotce_pctl` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1129 | 残す（2026-10-20） |
| 市場データは米国終値 | `rows` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 497 | 残す（2026-10-20） |
| — | `rule40` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 424・424・424・424 | 残す（2026-10-20） |
| — | `rule40_yoy_netmargin` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 551 | 残す（2026-10-20） |
| 市場データは米国終値 | `score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 491・498 | 残す（2026-10-20） |
| — | `sell_reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 570 | 残す（2026-10-20） |
| P/TBV（対数） | `signal` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1121・1146・1147・1148 | 残す（2026-10-20） |
| \n目安: ${sig ? sig.label : r.signal_reaso | `signal_reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1127・1148 | 残す（2026-10-20） |
| — | `split_suspect` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 598 | 残す（2026-10-20） |
| β込みWACCで割り引いた上昇余地（参考。メインの上昇余地は割引率10%固定） | `stage` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 436・552・1225・1225 | 残す（2026-10-20） |
| — | `stage_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 562 | 残す（2026-10-20） |
| — | `status` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 607・611・611 | 残す（2026-10-20） |
| — | `structural_deficit` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 555 | 残す（2026-10-20） |
| — | `structural_deficit_kind` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 556 | 残す（2026-10-20） |
| — | `substage_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 561 | 残す（2026-10-20） |
| FCFは年次の値で評価（判定は通常どおり） | `substituted_by_annual` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 691 | 残す（2026-10-20） |
| — | `tanuki_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 610 | 残す（2026-10-20） |
| — | `tanuki_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 569・870・920・927 | 残す（2026-10-20） |
| 市場データは米国終値 | `ticker` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 419・419・419・497 | 残す（2026-10-20） |
| — | `tickers` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 505・529・534・539 | 残す（2026-10-20） |
| 銘柄なし | `timing` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 422・422・725・749 | 残す（2026-10-20） |
| — | `timing_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 568 | 残す（2026-10-20） |
| — | `total` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 874・908 | 残す（2026-10-20） |
| 点検しない（F&G ${f != null ? Math.round(f) : | `triggered` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 315 | 残す（2026-10-20） |
| — | `undetermined_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 622 | 残す（2026-10-20） |
| — | `up_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 433 | 残す（2026-10-20） |
| 割安+% | `upside` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json` | 427・703・705・707 | 残す（2026-10-20） |
| — | `upside_band` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 622 | 残す（2026-10-20） |
| — | `upside_context` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 608・609・610・610 | 残す（2026-10-20） |
| — | `upside_percent` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 553 | 残す（2026-10-20） |
| — | `upside_percent_beta` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 608 | 残す（2026-10-20） |
| VIX指数 | `value` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 492・517・525 | 残す（2026-10-20） |
| 市場データは米国終値 | `watch_list` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/market-monitor/market-pulse/data/market_data.json` | 497 | 残す（2026-10-20） |
| — | `year` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1179・1179 | 残す（2026-10-20） |
| — | `yoy_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json` | 558 | 残す（2026-10-20） |

### `docs/value-monitor/tanuki_valuation/index.html`（47項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `all` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 606 | 残す（2026-10-20） |
| — | `at` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 633 | 残す（2026-10-20） |
| — | `base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 452・455・461・462 | 残す（2026-10-20） |
| — | `calculation_date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 475・632 | 残す（2026-10-20） |
| — | `cf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 556・556 | 残す（2026-10-20） |
| — | `cf_conversion` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 474 | 残す（2026-10-20） |
| (値 or 0.0) | `components` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 451・456・459・471 | 残す（2026-10-20） |
| — | `count` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 477 | 残す（2026-10-20） |
| — | `current_price` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 451 | 残す（2026-10-20） |
| — | `date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 557・557 | 残す（2026-10-20） |
| — | `fcf_base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 476 | 残す（2026-10-20） |
| — | `fcf_base_method` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 476 | 残す（2026-10-20） |
| — | `growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 553・553 | 残す（2026-10-20） |
| — | `growth_options` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 477 | 残す（2026-10-20） |
| — | `growth_rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 455 | 残す（2026-10-20） |
| — | `growth_scenarios` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 455・478 | 残す（2026-10-20） |
| 判定不能 | `held` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 435・619 | 残す（2026-10-20） |
| — | `intrinsic_value_beta` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 453 | 残す（2026-10-20） |
| — | `intrinsic_value_per_share` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 452・452・621 | 残す（2026-10-20） |
| — | `ivps_beta` | 画面の中で作る値 | 547・547 | 残す（2026-10-20） |
| — | `ma200` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 471 | 残す（2026-10-20） |
| — | `ma200_dev_md` | 画面の中で作る値 | 530・530・531・531 | 残す（2026-10-20） |
| — | `method` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 476 | 残す（2026-10-20） |
| (値 or 0.0) | `moat_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 456・641 | 残す（2026-10-20） |
| (値 or 0.0) | `moat_score_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 459・640 | 残す（2026-10-20） |
| — | `positive` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 526 | 残す（2026-10-20） |
| — | `price` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 545 | 残す（2026-10-20） |
| — | `primary` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 455・478 | 残す（2026-10-20） |
| — | `q` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 473・555・555・555 | 残す（2026-10-20） |
| — | `rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 455 | 残す（2026-10-20） |
| — | `rice` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 461・461・462・473 | 残す（2026-10-20） |
| — | `rice_per` | 画面の中で作る値 | 534・534・534 | 残す（2026-10-20） |
| — | `rice_per_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 462 | 残す（2026-10-20） |
| 判定不能 | `rows` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 435・619 | 残す（2026-10-20） |
| — | `scenario_valuations` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 452・455 | 残す（2026-10-20） |
| 保有 | `score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 437・441 | 残す（2026-10-20） |
| — | `source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 478 | 残す（2026-10-20） |
| — | `tanuki_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 481・481 | 残す（2026-10-20） |
| — | `ticker` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 438・481・502・503 | 残す（2026-10-20） |
| — | `tickers` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 597 | 残す（2026-10-20） |
| — | `title` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 647 | 残す（2026-10-20） |
| — | `type` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 580 | 残す（2026-10-20） |
| — | `upside` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json` | 526・527・527 | 残す（2026-10-20） |
| — | `upside_band` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 486 | 残す（2026-10-20） |
| — | `value` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 460 | 残す（2026-10-20） |
| — | `wacc` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 460・554・554 | 残す（2026-10-20） |
| — | `watch_list` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 619 | 残す（2026-10-20） |

### `docs/value-monitor/tanuki_valuation/stock.html`（319項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `CapEx` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`<br>`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` | 418・418・420・424 | 残す（2026-10-20） |
| — | `DA` | ほかの書き手あり<br>`docs/common/sec_data/normalized/AAPL_quarterly_normalized.json`<br>`docs/common/sec_data/normalized/ABBV_quarterly_normalized.json` | 432 | 残す（2026-10-20） |
| — | `OCF` | ほかの書き手あり<br>`docs/common/sec_data/normalized/AAPL_quarterly_normalized.json`<br>`docs/common/sec_data/normalized/ABBV_quarterly_normalized.json` | 417・420・424 | 残す（2026-10-20） |
| — | `Revenue` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`<br>`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` | 424・428・432 | 残す（2026-10-20） |
| — | `SBC` | ほかの書き手あり<br>`docs/common/sec_data/normalized/AAPL_quarterly_normalized.json`<br>`docs/common/sec_data/normalized/ABBV_quarterly_normalized.json` | 428 | 残す（2026-10-20） |
| 希薄化後株式数 | `_shares_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2279 | 残す（2026-10-20） |
| （確認3つのうちつ） | `action` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 872・872・990 | 残す（2026-10-20） |
| — | `adj_net_income` | 書き手なし | 976 | 残す（2026-10-20） |
| EPS 予想の改定 | `after` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 835・1946 | 残す（2026-10-20） |
| — | `ai_concerns` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1019 | 残す（2026-10-20） |
| — | `alpha` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 942・2565 | 残す（2026-10-20） |
| — | `alpha_uncapped` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 944 | 残す（2026-10-20） |
| — | `alpha_was_capped` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 943 | 残す（2026-10-20） |
| — | `amount` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1984 | 残す（2026-10-20） |
| （TANUKIの成長率 % − 売上予想の伸び〈次の会計年度〉%。参考表示で、理 | `analyst_count` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1156・1237・1237 | 残す（2026-10-20） |
| — | `analyst_rec_key` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1157 | 残す（2026-10-20） |
| （TANUKIの成長率 % − 売上予想の伸び〈次の会計年度〉%。参考表示で、理 | `analyst_revenue_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1237・1269 | 残す（2026-10-20） |
| — | `analyst_target_high` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1155 | 残す（2026-10-20） |
| — | `analyst_target_low` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1154 | 残す（2026-10-20） |
| — | `analyst_target_mean` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1153 | 残す（2026-10-20） |
| — | `analyst_target_median` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1152 | 残す（2026-10-20） |
| — | `analyst_vs_iv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1158 | 残す（2026-10-20） |
| — | `applied` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 973・1001・1068・1076 | 残す（2026-10-20） |
| 資産回転率（Asset Turnover） | `asset_turnover` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1851 | 残す（2026-10-20） |
| — | `at` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 879 | 残す（2026-10-20） |
| — | `available` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1010・1251・2928 | 残す（2026-10-20） |
| — | `base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 603・1011・1488・1488 | 残す（2026-10-20） |
| — | `base_fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 537・957 | 残す（2026-10-20） |
| （Ke ・高成長年 ＝ 表の中央） | `base_wacc` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1362 | 残す（2026-10-20） |
| （Ke ・高成長年 ＝ 表の中央） | `base_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1362 | 残す（2026-10-20） |
| FCFは古い期のTTMで評価しているため、DCF信頼性をLOWにして判定をWAT | `basis_mix` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1289・1289・1292 | 残す（2026-10-20） |
| 成長OPT 件 | `basis_recast_pending` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1223・1223・1223 | 残す（2026-10-20） |
| — | `bear` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1012・1489・1489 | 残す（2026-10-20） |
| Bear乗数 | `bear_multiplier` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1887 | 残す（2026-10-20） |
| この画面では分からないこと | `before` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 843・853・1946 | 残す（2026-10-20） |
| — | `beta` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1110 | 残す（2026-10-20） |
| — | `bs_adjustment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 998・2567 | 残す（2026-10-20） |
| — | `bull` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1013・1487・1487 | 残す（2026-10-20） |
| Bull乗数 | `bull_multiplier` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1888 | 残す（2026-10-20） |
| 保有 | `buy_checklist` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 868 | 残す（2026-10-20） |
| — | `calculation_date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 937 | 残す（2026-10-20） |
| 。直近の4四半期が組み替えの前後のベースで混ざるため、DCF信頼性をLOWにして | `capex_note` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1294・1296 | 残す（2026-10-20） |
| — | `cash` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1002 | 残す（2026-10-20） |
| — | `cash_and_equivalents` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1789 | 残す（2026-10-20） |
| — | `category` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1983 | 残す（2026-10-20） |
| 参考: 実績CAGR等 | `clipped` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1596・1899 | 残す（2026-10-20） |
| 最新年度 | `components` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 934・944・949・950 | 残す（2026-10-20） |
| ② 利益（FCF）の水準が今の ${d.upside_context.fcf_m | `consensus_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1275・1275・1278 | 残す（2026-10-20） |
| ※ ②③ は、コンセンサスの売上成長 % を上限・下限（−20%〜60%）で切っ | `consensus_growth_clamped` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1278 | 残す（2026-10-20） |
| ※ ②③ は、コンセンサスの売上成長 % を上限・下限（−20%〜60%）で切っ | `consensus_growth_raw` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1278・1278 | 残す（2026-10-20） |
| — | `conversion_rate` | 書き手なし | 977・1077 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `cost_of_equity` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1256 | 残す（2026-10-20） |
| — | `count` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 966 | 残す（2026-10-20） |
| — | `current_price` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 934・2695 | 残す（2026-10-20） |
| — | `cv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 961 | 残す（2026-10-20） |
| — | `damodaran_industry` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2438・2438 | 残す（2026-10-20） |
| — | `damodaran_year` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2439・2439 | 残す（2026-10-20） |
| ・計算方法の変更を含む | `date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 576・786・1946・2693 | 残す（2026-10-20） |
| Koichi式 v6.2 | `dcf_components` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 941・948・2562 | 残す（2026-10-20） |
| — | `dcf_type` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 947 | 残す（2026-10-20） |
| — | `deficit_quality` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2940 | 残す（2026-10-20） |
| — | `delay_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2203 | 残す（2026-10-20） |
| — | `detail` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 1943 | 残す（2026-10-20） |
| — | `detected` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 987 | 残す（2026-10-20） |
| ROTCE ベースの評価（併記） | `deviation_percent` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1253・1253・1253 | 残す（2026-10-20） |
| 最新年度 | `diluted_shares` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1032・1138・2566 | 残す（2026-10-20） |
| — | `dilution_3yr_annual_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1769 | 残す（2026-10-20） |
| — | `dilution_comment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1772 | 残す（2026-10-20） |
| — | `dilution_severity` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1771 | 残す（2026-10-20） |
| →（加重平均・12四半期前→直近） | `dilution_window` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1801・1801・1801 | 残す（2026-10-20） |
| — | `divergence_ratio` | 書き手なし | 978・1069 | 残す（2026-10-20） |
| — | `divergence_warning` | 書き手なし | 979 | 残す（2026-10-20） |
| 0 ? '+' : ''}%・改定 上方件／下方件。見通しの悪化の確認で、予測で | `down_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1246 | 残す（2026-10-20） |
| — | `dupont` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1817 | 残す（2026-10-20） |
| 下の数字・理論株価・判定は前の四半期（期末 ）までのSECデータで計算しています | `earnings_pending` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1228・1228・1230・1231 | 残す（2026-10-20） |
| SECの申告の値に注意が要る期があります（直近3年） | `end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 375・375・387・390 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `entries` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1257 | 残す（2026-10-20） |
| 0 ? '+' : ''}%・改定 上方件／下方件。見通しの悪化の確認で、予測で | `eps_change_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1246・1246 | 残す（2026-10-20） |
| EPS 予想の改定 | `eps_revision_mark` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 833・833・1242・1242 | 残す（2026-10-20） |
| — | `erp` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 688 | 残す（2026-10-20） |
| — | `error` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2914・3005 | 残す（2026-10-20） |
| — | `estimated_fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 537・975 | 残す（2026-10-20） |
| — | `estimated_revenue` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1574 | 残す（2026-10-20） |
| — | `events` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 783 | 残す（2026-10-20） |
| — | `excluded` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1822 | 残す（2026-10-20） |
| — | `expectation_score` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 619・622 | 残す（2026-10-20） |
| — | `expected_return_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1528 | 残す（2026-10-20） |
| — | `fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2337・2347・2361・2361 | 残す（2026-10-20） |
| — | `fcf_2yr_avg` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 959・959 | 残す（2026-10-20） |
| — | `fcf_5yr_avg` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 958・958 | 残す（2026-10-20） |
| — | `fcf_base` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 537・955 | 残す（2026-10-20） |
| — | `fcf_base_method` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 956 | 残す（2026-10-20） |
| — | `fcf_base_used` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 957・2954 | 残す（2026-10-20） |
| 。直近の4四半期が組み替えの前後のベースで混ざるため、DCF信頼性をLOWにして | `fcf_estimation` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 537・972・1294・1294 | 残す（2026-10-20） |
| FCF CAGR 上限 | `fcf_growth_cap` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1886 | 残す（2026-10-20） |
| FCF CAGR 下限 | `fcf_growth_floor` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1885 | 残す（2026-10-20） |
| — | `fcf_history` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2335 | 残す（2026-10-20） |
| — | `fcf_margin` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2203・2952 | 残す（2026-10-20） |
| ② 利益（FCF）の水準が今の ${d.upside_context.fcf_m | `fcf_multiple` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1275・1275・1275・1275 | 残す（2026-10-20） |
| — | `fcf_outlier` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 969 | 残す（2026-10-20） |
| 財務基準  ｜ 生成  ｜ 次回決算  ｜ インサイダー | `fcf_ttm_end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2392 | 残す（2026-10-20） |
| — | `fcf_value` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 995 | 残す（2026-10-20） |
| 点検しない（F&amp;G 。25以下で点検） | `fg_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 871・871 | 残す（2026-10-20） |
| SECの申告の値に注意が要る期があります（直近3年） | `field` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1301 | 残す（2026-10-20） |
| 参考表示（理論株価・判定には入れていません）。メインの理論株価は割引率10%固定 | `fields` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 369・1282 | 残す（2026-10-20） |
| — | `financial` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1039・1039 | 残す（2026-10-20） |
| — | `financial_health` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1765 | 残す（2026-10-20） |
| 財務レバレッジ（Financial Leverage） | `financial_leverage` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1852 | 残す（2026-10-20） |
| — | `fiscal_year` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 994・1006 | 残す（2026-10-20） |
| — | `floor` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2343 | 残す（2026-10-20） |
| Koichi式 v6.2 | `formula` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 938 | 残す（2026-10-20） |
| — | `found` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 991 | 残す（2026-10-20） |
| — | `from_peak` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 586 | 残す（2026-10-20） |
| 5年後 | `future_value` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1531・1544 | 残す（2026-10-20） |
| — | `future_values` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1127 | 残す（2026-10-20） |
| ／アナリストの売上予想 | `gap_analyst_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1269・1269・1269・1270 | 残す（2026-10-20） |
| ／アナリストの売上予想 | `gap_tanuki_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1269・1269 | 残す（2026-10-20） |
| 年 @ | `growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1576・1594・1714・1714 | 残す（2026-10-20） |
| 上限 | `growth_cap` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1902・1902 | 残す（2026-10-20） |
| 年 @ 、セクター上限）` : ''} | `growth_configured` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2100・2100 | 残す（2026-10-20） |
| 上限 | `growth_floor` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1902 | 残す（2026-10-20） |
| 下の数字・理論株価・判定は前の四半期（期末 ）までのSECデータで計算しています | `growth_gap_pt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1234・1236・1236 | 残す（2026-10-20） |
| — | `growth_options` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 964・2564 | 残す（2026-10-20） |
| — | `growth_rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1487・1488・1489・1624 | 残す（2026-10-20） |
| — | `growth_sanity` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1129 | 残す（2026-10-20） |
| — | `growth_scenarios` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1119 | 残す（2026-10-20） |
| — | `growth_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1116 | 残す（2026-10-20） |
| 下の数字・理論株価・判定は前の四半期（期末 ）までのSECデータで計算しています | `guidance_gap` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1234・1234・1236・1236 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `handset_growth_age` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1259・1259・1259・1261 | 残す（2026-10-20） |
| — | `held` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 862 | 残す（2026-10-20） |
| — | `high_growth_rate_used` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1027 | 残す（2026-10-20） |
| — | `high_growth_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1029 | 残す（2026-10-20） |
| — | `industry` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1034 | 残す（2026-10-20） |
| — | `insider_buy_count` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1168 | 残す（2026-10-20） |
| 財務基準  ｜ 生成  ｜ 次回決算  ｜ インサイダー | `insider_latest_date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1171・2392 | 残す（2026-10-20） |
| — | `insider_net_direction` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1170 | 残す（2026-10-20） |
| — | `insider_sell_count` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1169 | 残す（2026-10-20） |
| — | `intrinsic_value_beta` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 930 | 残す（2026-10-20） |
| ROTCE ベースの評価（併記） | `intrinsic_value_per_share` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 927・1253・1257・1257 | 残す（2026-10-20） |
| — | `intrinsic_value_rf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 931 | 残す（2026-10-20） |
| — | `intrinsic_value_rf_rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2463・2465 | 残す（2026-10-20） |
| — | `invalid` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/score_history.json` | 2690 | 残す（2026-10-20） |
| — | `is_annual` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 374 | 残す（2026-10-20） |
| — | `item_name` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1983 | 残す（2026-10-20） |
| — | `items` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 993 | 残す（2026-10-20） |
| — | `iv_move` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` | 1939・1940 | 残す（2026-10-20） |
| — | `key` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 3038 | 残す（2026-10-20） |
| SECの申告の値に注意が要る期があります（直近3年） | `kind` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1301 | 残す（2026-10-20） |
| ERP（株式リスクプレミアム、現在値） | `label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 414・715・786・1219 | 残す（2026-10-20） |
| 参考表示（理論株価・判定には入れていません）。メインの理論株価は割引率10%固定 | `latest_period_missing` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1282・1282・1284・1285 | 残す（2026-10-20） |
| — | `latest_revenue` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1136・1568・2955 | 残す（2026-10-20） |
| 下の数字・理論株価・判定は前の四半期（期末 ）までのSECデータで計算しています | `layer3_period_end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1231 | 残す（2026-10-20） |
| 直近件（新しい順） | `length` | ほかの書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 385・564・591・615 | 残す（2026-10-20） |
| — | `lifecycle` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 577 | 残す（2026-10-20） |
| — | `long_term_debt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1004 | 残す（2026-10-20） |
| — | `ma200` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2696 | 残す（2026-10-20） |
| — | `ma200_dev` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 585 | 残す（2026-10-20） |
| — | `ma_addback_detected_but_not_applied` | 書き手なし | 986 | 残す（2026-10-20） |
| — | `ma_addback_excluded` | 書き手なし | 985 | 残す（2026-10-20） |
| EPS 予想の改定 | `marked` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 783・833・1243・1245 | 残す（2026-10-20） |
| — | `market_cap_sec` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1147 | 残す（2026-10-20） |
| — | `market_cap_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1148 | 残す（2026-10-20） |
| Rm基準（βなし %） | `market_return` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1112・1336・2169・2460 | 残す（2026-10-20） |
| — | `matrix` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1117 | 残す（2026-10-20） |
| — | `maturity_profile` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1025・1029 | 残す（2026-10-20） |
| — | `method` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 956・2002 | 残す（2026-10-20） |
| ・計算方法の変更を含む | `method_changed` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 1946 | 残す（2026-10-20） |
| FCFは古い期のTTMで評価しているため、DCF信頼性をLOWにして判定をWAT | `mixed` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1289 | 残す（2026-10-20） |
| Phase1: 年（Moat Score由来${d.components?.mo | `moat_phase1_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2158 | 残す（2026-10-20） |
| Phase1: 年（Moat Score由来${d.components?.mo | `moat_score_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2158 | 残す（2026-10-20） |
| — | `model` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1021 | 残す（2026-10-20） |
| 表示期間: history記録開始以降（' + pivPoints[0].mon | `month` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 701・731・731・738 | 残す（2026-10-20） |
| — | `monthly` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 614・695・879 | 残す（2026-10-20） |
| — | `name` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1580・2199 | 残す（2026-10-20） |
| — | `net_cash` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 999 | 残す（2026-10-20） |
| — | `net_cash_per_share` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1000・2567 | 残す（2026-10-20） |
| — | `net_debt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1767 | 残す（2026-10-20） |
| 純利益率（Net Margin） | `net_margin` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1850 | 残す（2026-10-20） |
| 次回決算: | `next_earnings_date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1209・1209・1770・2392 | 残す（2026-10-20） |
| 成長OPT 件 | `note` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 980・989・1014・1223 | 残す（2026-10-20） |
| 営業利益率 | `op_margin` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2143 | 残す（2026-10-20） |
| 未実現の成長機会を「仮説セグメント」として定量化。TAM × 侵入率で期待売上、 | `options` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2196 | 残す（2026-10-20） |
| その他 | `other` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1944・1944 | 残す（2026-10-20） |
| 0?'+':''}%（制限付株式・未確定の株・転換前後など。分母には入れない） | `outstanding_gap_pct` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1803・1803・1803・1803 | 残す（2026-10-20） |
| — | `overall` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1020 | 残す（2026-10-20） |
| D&A比率 | `paper_bgcolor` | 画面の中で作る値 | 461・490・517 | 残す（2026-10-20） |
| その他 | `parts` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 1943・1943・1944 | 残す（2026-10-20） |
| — | `penetration` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2203 | 残す（2026-10-20） |
| — | `per_adjusted_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1133 | 残す（2026-10-20） |
| — | `per_gaap_ttm_sec` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1132 | 残す（2026-10-20） |
| — | `period_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1964 | 残す（2026-10-20） |
| — | `phase` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 579 | 残す（2026-10-20） |
| 年 @ | `phase1` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`<br>`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` | 1029・2094・2094 | 残す（2026-10-20） |
| — | `phase1_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2437 | 残す（2026-10-20） |
| — | `phase1_growth_auto_adjusted` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2411 | 残す（2026-10-20） |
| 年 @ 、セクター上限）` : ''} | `phase2` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2100・2100・2100・2100 | 残す（2026-10-20） |
| D&A比率 | `plot_bgcolor` | 画面の中で作る値 | 462・491・518 | 残す（2026-10-20） |
| （確認3つのうちつ） | `points` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 872・2996・2997 | 残す（2026-10-20） |
| — | `positive` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 936 | 残す（2026-10-20） |
| — | `price` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 581 | 残す（2026-10-20） |
| price/IV 推移（表示期間中） | `price_iv_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 582・701・704・704 | 残す（2026-10-20） |
| — | `primary` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1120・1121 | 残す（2026-10-20） |
| — | `probability` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2203 | 残す（2026-10-20） |
| — | `ps_ttm_sec` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1149 | 残す（2026-10-20） |
| — | `pv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2200 | 残す（2026-10-20） |
| — | `pv_fcf_rm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2607 | 残す（2026-10-20） |
| — | `pv_high` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 949 | 残す（2026-10-20） |
| — | `pv_phase1` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 951 | 残す（2026-10-20） |
| — | `pv_phase1_rm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2598 | 残す（2026-10-20） |
| — | `pv_phase2` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 952 | 残す（2026-10-20） |
| — | `pv_phase2_rm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2598 | 残す（2026-10-20） |
| — | `pv_terminal` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 950 | 残す（2026-10-20） |
| — | `pv_tv_rm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2598・2607 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `r2_goal_rotce` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1255 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `r2_years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1255・1255 | 残す（2026-10-20） |
| — | `rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1121・1512・1517・1714 | 残す（2026-10-20） |
| — | `rate_is_sector_default` | 書き手なし | 1076 | 残す（2026-10-20） |
| ・計算方法の変更を含む | `ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 960・961・1946 | 残す（2026-10-20） |
| — | `raw_fcf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 974 | 残す（2026-10-20） |
| 売上(推定=最新Revenue×weight) \| 構成比 \| 成長率シナリオ（ | `raw_weighted_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1592・1593・1901・1902 | 残す（2026-10-20） |
| 予想が取れていない | `reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1240・1269・1274・1275 | 残す（2026-10-20） |
| — | `recommendation` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 580 | 残す（2026-10-20） |
| ターミナル成長率 | `recommended_g` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1595・1896・1897・2412 | 残す（2026-10-20） |
| — | `recommended_g_median` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2413 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `residual_income_pv_per_share` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1256 | 残す（2026-10-20） |
| — | `return_metrics` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1128 | 残す（2026-10-20） |
| — | `rev_yoy` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 583 | 残す（2026-10-20） |
| — | `revenue_growth_pct` | ほかの書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 2940 | 残す（2026-10-20） |
| — | `revenue_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1135 | 残す（2026-10-20） |
| 最新年度 | `revenue_ttm_end` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1137 | 残す（2026-10-20） |
| 0 ? '+' : '') + d.upside_context.upside_ | `reverse_g` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1268・1268・1274・1274 | 残す（2026-10-20） |
| （TANUKIの成長率 % − 売上予想の伸び〈次の会計年度〉%。参考表示で、理 | `revisions_down_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1237・1237 | 残す（2026-10-20） |
| （TANUKIの成長率 % − 売上予想の伸び〈次の会計年度〉%。参考表示で、理 | `revisions_up_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1237・1237 | 残す（2026-10-20） |
| RICE_adj: R&D資本化想定（CapExのみ投資強度）参考値 | `rice` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 603・603・1009・1625 | 残す（2026-10-20） |
| — | `rice_adj` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1626・1626・1626・1633 | 残す（2026-10-20） |
| — | `rice_na_reason` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1625・1625・1632・1632 | 残す（2026-10-20） |
| — | `rice_per_ratio` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1627・1627・1634・1634 | 残す（2026-10-20） |
| — | `risk_free_rate` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1111・2463 | 残す（2026-10-20） |
| 固定値 | `risk_free_rate_live` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 720 | 残す（2026-10-20） |
| 固定値 | `risk_free_rate_live_date` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 718・719・2466・2467 | 残す（2026-10-20） |
| — | `risk_free_rate_live_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 717・718・2466 | 残す（2026-10-20） |
| セクター除外 | `roe_10yr_avg` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2932 | 残す（2026-10-20） |
| ROE（分解値） | `roe_decomposed` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1840・1840・1840・1853 | 残す（2026-10-20） |
| — | `roe_used` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1031 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `rotce_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1255 | 残す（2026-10-20） |
| ROTCE ベースの評価（併記） | `rotce_valuation` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1251・1251・1253・1253 | 残す（2026-10-20） |
| — | `rows` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 862 | 残す（2026-10-20） |
| — | `rpo` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1105 | 残す（2026-10-20） |
| 非連続RPO | `rpo_adjustment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2142・2143 | 残す（2026-10-20） |
| 非連続RPO | `rpo_incremental` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2142 | 残す（2026-10-20） |
| — | `rpo_pv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1106・2563 | 残す（2026-10-20） |
| SECの申告の値に注意が要る期があります（直近3年） | `rule` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 988・1301・1301 | 残す（2026-10-20） |
| — | `rule40` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 584 | 残す（2026-10-20） |
| Q異常値 | `runway` | ほかの書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 2937 | 残す（2026-10-20） |
| Q異常値 | `runway_months` | ほかの書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 2937 | 残す（2026-10-20） |
| — | `sbc_ttm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1768 | 残す（2026-10-20） |
| — | `scenario_bear` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2697 | 残す（2026-10-20） |
| — | `scenario_bull` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2698 | 残す（2026-10-20） |
| — | `scenario_valuations` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1126・1703 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `scenarios` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1257 | 残す（2026-10-20） |
| 判定（TANUKI SCORE） | `score_comment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 830・830・1219・1219 | 残す（2026-10-20） |
| — | `sector` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1033 | 残す（2026-10-20） |
| — | `segment` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1124 | 残す（2026-10-20） |
| DCF採用値（クリップ後）: % | `segment_growth_quarter` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1600・1600 | 残す（2026-10-20） |
| 売上(推定=最新Revenue×weight) \| 構成比 \| 成長率シナリオ（ | `segment_growth_source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1591 | 残す（2026-10-20） |
| — | `segments` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1566 | 残す（2026-10-20） |
| — | `sensitivity` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1114 | 残す（2026-10-20） |
| 発行済株数との差は出さない（分母の加重平均は一部の種類株（Class A など） | `shares_note` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1804・2279・2279 | 残す（2026-10-20） |
| →（加重平均・12四半期前→直近） | `shares_yr_3ago` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1801 | 残す（2026-10-20） |
| →（加重平均・12四半期前→直近） | `shares_yr_now` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1801 | 残す（2026-10-20） |
| — | `short_term_debt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1005 | 残す（2026-10-20） |
| — | `short_term_investments` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1003 | 残す（2026-10-20） |
| — | `signals` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2406 | 残す（2026-10-20） |
| — | `source` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1120 | 残す（2026-10-20） |
| ⚠ 未登録の分割の疑い（）。減点に使いません | `split_suspect` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1802・1802 | 残す（2026-10-20） |
| — | `stage` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 578・617・740・744 | 残す（2026-10-20） |
| ・ | `stage_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 618・740・751・881 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `status` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1228・1259・1259・2919 | 残す（2026-10-20） |
| ・ | `substage_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 881 | 残す（2026-10-20） |
| — | `substituted_by_annual` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1285 | 残す（2026-10-20） |
| — | `tam` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2203 | 残す（2026-10-20） |
| （TANUKIの成長率 % − 売上予想の伸び〈次の会計年度〉%。参考表示で、理 | `tanuki_growth` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1237・1269 | 残す（2026-10-20） |
| 判定不能 | `tanuki_score` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 826・863・1191・1191 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `target_high` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1257 | 残す（2026-10-20） |
| ` $（R2 との差 %）`).join(' ／ ')} | `target_low` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1257・1257・1257 | 残す（2026-10-20） |
| DCF の数字とは別の見方です。判定・TANUKI SCORE・メインの理論株価 | `tce_per_share` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1256 | 残す（2026-10-20） |
| — | `terminal_growth_used` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1030 | 残す（2026-10-20） |
| — | `ticker` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 862・2804・2818・2828 | 残す（2026-10-20） |
| — | `tickers` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2904・2913 | 残す（2026-10-20） |
| (' + count + '銘柄) | `title` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 2999 | 残す（2026-10-20） |
| — | `total_debt` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1789 | 残す（2026-10-20） |
| — | `total_pv` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 965・2564 | 残す（2026-10-20） |
| — | `total_transient_amount` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 992 | 残す（2026-10-20） |
| — | `transient_evidence` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 991・992・993 | 残す（2026-10-20） |
| — | `triggered` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 870 | 残す（2026-10-20） |
| — | `type` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 2818・2852 | 残す（2026-10-20） |
| 判定不能 | `undetermined_label` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1189・1219・1219 | 残す（2026-10-20） |
| 0 ? '+' : ''}%・改定 上方件／下方件。見通しの悪化の確認で、予測で | `up_30d` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1246 | 残す（2026-10-20） |
| — | `upside_band` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 936・936 | 残す（2026-10-20） |
| 成長率は設定（config/segment_config.json）の手書きの値 | `upside_context` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1264・1267・1267・1267 | 残す（2026-10-20） |
| — | `upside_percent` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 604・935・2921 | 残す（2026-10-20） |
| 0 ? '+' : '') + d.upside_context.upside_ | `upside_percent_beta` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 933・1267・1267・1267 | 残す（2026-10-20） |
| — | `upside_percent_rf` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 932 | 残す（2026-10-20） |
| — | `url` | ほかの書き手あり<br>`docs/common/event_marks/AAPL.json`<br>`docs/common/event_marks/ABBV.json` | 786 | 残す（2026-10-20） |
| Koichi式 v6.2 | `v0` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 941・2076・2115・2397 | 残す（2026-10-20） |
| Koichi式 v6.2 | `v0_rm` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 941・2562 | 残す（2026-10-20） |
| — | `val` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 391 | 残す（2026-10-20） |
| SECの申告の値に注意が要る期があります（直近3年） | `val_guard_marks` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1298・1298・1301 | 残す（2026-10-20） |
| — | `validation` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1018 | 残す（2026-10-20） |
| ② 利益（FCF）の水準が今の ${d.upside_context.fcf_m | `value` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/.watcher_state.json`<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json` | 1109・1275・1275・1276 | 残す（2026-10-20） |
| — | `verdict` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2405・2435 | 残す（2026-10-20） |
| Rm基準（βなし %） | `wacc` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1108・1336・2169・2460 | 残す（2026-10-20） |
| — | `wacc_values` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1115 | 残す（2026-10-20） |
| — | `warnings` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1015・2408 | 残す（2026-10-20） |
| — | `watch_list` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 862 | 残す（2026-10-20） |
| セグメント別売上構成（推定） | `weight` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1573・1594 | 残す（2026-10-20） |
| — | `year` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 2355・2365・2365 | 残す（2026-10-20） |
| 年 @ | `years` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/{T}/history/{filename_safe}.json`<br>`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` | 1029・2094・2100 | 残す（2026-10-20） |
| ③ コンセンサスの成長が ${d.upside_context.years_ne | `years_needed` | この段階の書き手あり<br>`docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json`<br>`docs/value-monitor/tanuki_valuation/data/tickers.json` | 1276・1276・1276・1276 | 残す（2026-10-20） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/value-monitor/tanuki_score/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `action`（この段階の書き手あり）<br>`all`（ほかの書き手あり）<br>`analyst_revenue_growth`（この段階の書き手あり）<br>`asset_turnover`（この段階の書き手あり）<br>`available`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`base_fcf`（この段階の書き手あり）<br>`buy_checklist`（ほかの書き手あり）<br>`buyback_ttm`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`credit`（ほかの書き手あり）<br>`cyclical`（この段階の書き手あり）<br>`data_quality`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`desc`（ほかの書き手あり）<br>`detected`（この段階の書き手あり）<br>`dilution_3yr_annual_pct`（この段階の書き手あり）<br>`dividend_yield`（この段階の書き手あり）<br>`down_30d`（この段階の書き手あり）<br>`dupont`（この段階の書き手あり）<br>`earnings_pending`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`eps_change_pct`（この段階の書き手あり）<br>`eps_revision_mark`（この段階の書き手あり）<br>`excluded`（この段階の書き手あり）<br>`expected_close_date`（ほかの書き手あり）<br>`fcf`（この段階の書き手あり）<br>`fcf_base`（この段階の書き手あり）<br>`fcf_floor_applied`（この段階の書き手あり）<br>`fcf_history`（この段階の書き手あり）<br>`fcf_outlier`（この段階の書き手あり）<br>`fear_greed`（ほかの書き手あり）<br>`fg_score`（ほかの書き手あり）<br>`fields`（この段階の書き手あり）<br>`filled_components`（この段階の書き手あり）<br>`filled_from_annual`（この段階の書き手あり）<br>`financial_health`（この段階の書き手あり）<br>`financial_leverage`（この段階の書き手あり）<br>`funda`（この段階の書き手あり）<br>`funda_score`（この段階の書き手あり）<br>`g`（この段階の書き手あり）<br>`gap_analyst_pt`（この段階の書き手あり）<br>`gap_tanuki_pt`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`growth`（この段階の書き手あり）<br>`growth_gap_pt`（この段階の書き手あり）<br>`guidance_gap`（この段階の書き手あり）<br>`handset_growth_age`（この段階の書き手あり）<br>`held`（ほかの書き手あり）<br>`indicators`（ほかの書き手あり）<br>`industry`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`latest_period_missing`（この段階の書き手あり）<br>`layer3_period_end`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`marked`（この段階の書き手あり）<br>`matrix`（この段階の書き手あり）<br>`max_eps_reliability`（この段階の書き手あり）<br>`max_eps_shares`（この段階の書き手あり）<br>`max_eps_shares_basis`（この段階の書き手あり）<br>`monthly`（ほかの書き手あり）<br>`n_quarters`（この段階の書き手あり）<br>`net_current_assets_ratio`（この段階の書き手あり）<br>`net_debt`（この段階の書き手あり）<br>`net_margin`（この段階の書き手あり）<br>`no_data`（画面の中で作る値）<br>`note`（この段階の書き手あり）<br>`payout_ratio`（この段階の書き手あり）<br>`peg`（この段階の書き手あり）<br>`per`（この段階の書き手あり）<br>`per_forward_yf`（この段階の書き手あり）<br>`per_gaap_ttm_sec`（この段階の書き手あり）<br>`per_max_eps_ttm`（この段階の書き手あり）<br>`points`（ほかの書き手あり）<br>`ps`（この段階の書き手あり）<br>`ps_ttm_sec`（この段階の書き手あり）<br>`ptbv`（この段階の書き手あり）<br>`ptbv_pctl`（この段階の書き手あり）<br>`quarter_end`（この段階の書き手あり）<br>`qx`（この段階の書き手あり）<br>`qy`（この段階の書き手あり）<br>`rate`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`reliability`（この段階の書き手あり）<br>`reliability_reason`（この段階の書き手あり）<br>`rev_yoy`（この段階の書き手あり）<br>`reverse_g`（この段階の書き手あり）<br>`revisions_down_30d`（この段階の書き手あり）<br>`revisions_up_30d`（この段階の書き手あり）<br>`rice`（この段階の書き手あり）<br>`risk_off_score`（ほかの書き手あり）<br>`roe`（この段階の書き手あり）<br>`roe_10yr_avg`（この段階の書き手あり）<br>`roe_decomposed`（この段階の書き手あり）<br>`roic_wacc_ratio`（この段階の書き手あり）<br>`rotce`（この段階の書き手あり）<br>`rotce_pctl`（この段階の書き手あり）<br>`rows`（ほかの書き手あり）<br>`rule40`（この段階の書き手あり）<br>`rule40_yoy_netmargin`（ほかの書き手あり）<br>`score`（この段階の書き手あり）<br>`sell_reason`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`signal_reason`（この段階の書き手あり）<br>`split_suspect`（この段階の書き手あり）<br>`stage`（この段階の書き手あり）<br>`stage_label`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`structural_deficit`（この段階の書き手あり）<br>`structural_deficit_kind`（この段階の書き手あり）<br>`substage_label`（この段階の書き手あり）<br>`substituted_by_annual`（この段階の書き手あり）<br>`tanuki_growth`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり）<br>`timing`（この段階の書き手あり）<br>`timing_score`（この段階の書き手あり）<br>`triggered`（ほかの書き手あり）<br>`undetermined_label`（この段階の書き手あり）<br>`up_30d`（この段階の書き手あり）<br>`upside`（この段階の書き手あり）<br>`upside_band`（この段階の書き手あり）<br>`upside_context`（この段階の書き手あり）<br>`upside_percent`（この段階の書き手あり）<br>`upside_percent_beta`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`watch_list`（ほかの書き手あり）<br>`year`（この段階の書き手あり）<br>`yoy_growth`（この段階の書き手あり） |  |
| 答え合わせ（判定実績） | `date`（この段階の書き手あり）<br>`invalid`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`market_data`（書き手なし）<br>`price_at_judgment`（この段階の書き手あり）<br>`return_30d`（この段階の書き手あり）<br>`return_60d`（この段階の書き手あり）<br>`return_90d`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`total`（この段階の書き手あり） |  |
| （JSで作る要素 #cat-board-body） | `all`（ほかの書き手あり） |  |
| （区画を決められない） | `desc`（ほかの書き手あり）<br>`entries`（この段階の書き手あり）<br>`fcf`（この段階の書き手あり）<br>`filled_from_annual`（この段階の書き手あり）<br>`funda`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`per`（この段階の書き手あり）<br>`positive`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`signal_reason`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`timing`（この段階の書き手あり）<br>`upside`（この段階の書き手あり） |  |

### `docs/value-monitor/tanuki_valuation/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `all`（ほかの書き手あり）<br>`at`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`calculation_date`（この段階の書き手あり）<br>`cf`（この段階の書き手あり）<br>`cf_conversion`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`count`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`fcf_base`（この段階の書き手あり）<br>`fcf_base_method`（この段階の書き手あり）<br>`growth`（この段階の書き手あり）<br>`growth_options`（この段階の書き手あり）<br>`growth_rate`（この段階の書き手あり）<br>`growth_scenarios`（この段階の書き手あり）<br>`held`（ほかの書き手あり）<br>`intrinsic_value_beta`（この段階の書き手あり）<br>`intrinsic_value_per_share`（この段階の書き手あり）<br>`ivps_beta`（画面の中で作る値）<br>`ma200`（この段階の書き手あり）<br>`ma200_dev_md`（画面の中で作る値）<br>`method`（この段階の書き手あり）<br>`moat_score`（この段階の書き手あり）<br>`moat_score_source`（この段階の書き手あり）<br>`positive`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`primary`（この段階の書き手あり）<br>`q`（この段階の書き手あり）<br>`rate`（この段階の書き手あり）<br>`rice`（この段階の書き手あり）<br>`rice_per`（画面の中で作る値）<br>`rice_per_ratio`（この段階の書き手あり）<br>`rows`（ほかの書き手あり）<br>`scenario_valuations`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり）<br>`title`（ほかの書き手あり）<br>`type`（この段階の書き手あり）<br>`upside`（この段階の書き手あり）<br>`upside_band`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`wacc`（この段階の書き手あり）<br>`watch_list`（ほかの書き手あり） |  |

### `docs/value-monitor/tanuki_valuation/stock.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `action`（この段階の書き手あり）<br>`adj_net_income`（書き手なし）<br>`after`（この段階の書き手あり）<br>`ai_concerns`（この段階の書き手あり）<br>`alpha`（この段階の書き手あり）<br>`alpha_uncapped`（この段階の書き手あり）<br>`alpha_was_capped`（この段階の書き手あり）<br>`analyst_count`（この段階の書き手あり）<br>`analyst_rec_key`（この段階の書き手あり）<br>`analyst_revenue_growth`（この段階の書き手あり）<br>`analyst_target_high`（この段階の書き手あり）<br>`analyst_target_low`（この段階の書き手あり）<br>`analyst_target_mean`（この段階の書き手あり）<br>`analyst_target_median`（この段階の書き手あり）<br>`analyst_vs_iv`（この段階の書き手あり）<br>`applied`（この段階の書き手あり）<br>`available`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`base_fcf`（この段階の書き手あり）<br>`base_wacc`（この段階の書き手あり）<br>`base_years`（この段階の書き手あり）<br>`basis_mix`（この段階の書き手あり）<br>`basis_recast_pending`（この段階の書き手あり）<br>`bear`（この段階の書き手あり）<br>`before`（この段階の書き手あり）<br>`beta`（この段階の書き手あり）<br>`bs_adjustment`（この段階の書き手あり）<br>`bull`（この段階の書き手あり）<br>`calculation_date`（この段階の書き手あり）<br>`capex_note`（この段階の書き手あり）<br>`cash`（この段階の書き手あり）<br>`cash_and_equivalents`（この段階の書き手あり）<br>`clipped`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`consensus_growth`（この段階の書き手あり）<br>`consensus_growth_clamped`（この段階の書き手あり）<br>`consensus_growth_raw`（この段階の書き手あり）<br>`conversion_rate`（書き手なし）<br>`cost_of_equity`（この段階の書き手あり）<br>`count`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`cv`（この段階の書き手あり）<br>`dcf_components`（この段階の書き手あり）<br>`dcf_type`（この段階の書き手あり）<br>`detected`（この段階の書き手あり）<br>`deviation_percent`（この段階の書き手あり）<br>`diluted_shares`（この段階の書き手あり）<br>`dilution_3yr_annual_pct`（この段階の書き手あり）<br>`dilution_comment`（この段階の書き手あり）<br>`dilution_severity`（この段階の書き手あり）<br>`dilution_window`（この段階の書き手あり）<br>`divergence_ratio`（書き手なし）<br>`divergence_warning`（書き手なし）<br>`down_30d`（この段階の書き手あり）<br>`dupont`（この段階の書き手あり）<br>`earnings_pending`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`eps_change_pct`（この段階の書き手あり）<br>`eps_revision_mark`（この段階の書き手あり）<br>`estimated_fcf`（この段階の書き手あり）<br>`estimated_revenue`（この段階の書き手あり）<br>`excluded`（この段階の書き手あり）<br>`expected_return_pct`（この段階の書き手あり）<br>`fcf_2yr_avg`（この段階の書き手あり）<br>`fcf_5yr_avg`（この段階の書き手あり）<br>`fcf_base`（この段階の書き手あり）<br>`fcf_base_method`（この段階の書き手あり）<br>`fcf_base_used`（この段階の書き手あり）<br>`fcf_estimation`（この段階の書き手あり）<br>`fcf_multiple`（この段階の書き手あり）<br>`fcf_outlier`（この段階の書き手あり）<br>`fcf_value`（この段階の書き手あり）<br>`field`（この段階の書き手あり）<br>`fields`（この段階の書き手あり）<br>`financial`（この段階の書き手あり）<br>`financial_health`（この段階の書き手あり）<br>`fiscal_year`（この段階の書き手あり）<br>`formula`（この段階の書き手あり）<br>`found`（この段階の書き手あり）<br>`future_value`（この段階の書き手あり）<br>`future_values`（この段階の書き手あり）<br>`gap_analyst_pt`（この段階の書き手あり）<br>`gap_tanuki_pt`（この段階の書き手あり）<br>`growth`（この段階の書き手あり）<br>`growth_gap_pt`（この段階の書き手あり）<br>`growth_options`（この段階の書き手あり）<br>`growth_rate`（この段階の書き手あり）<br>`growth_sanity`（この段階の書き手あり）<br>`growth_scenarios`（この段階の書き手あり）<br>`growth_years`（この段階の書き手あり）<br>`guidance_gap`（この段階の書き手あり）<br>`handset_growth_age`（この段階の書き手あり）<br>`high_growth_rate_used`（この段階の書き手あり）<br>`high_growth_years`（この段階の書き手あり）<br>`industry`（この段階の書き手あり）<br>`insider_buy_count`（この段階の書き手あり）<br>`insider_latest_date`（この段階の書き手あり）<br>`insider_net_direction`（この段階の書き手あり）<br>`insider_sell_count`（この段階の書き手あり）<br>`intrinsic_value_beta`（この段階の書き手あり）<br>`intrinsic_value_per_share`（この段階の書き手あり）<br>`intrinsic_value_rf`（この段階の書き手あり）<br>`is_annual`（この段階の書き手あり）<br>`items`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`latest_period_missing`（この段階の書き手あり）<br>`latest_revenue`（この段階の書き手あり）<br>`layer3_period_end`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`long_term_debt`（この段階の書き手あり）<br>`ma_addback_detected_but_not_applied`（書き手なし）<br>`ma_addback_excluded`（書き手なし）<br>`marked`（この段階の書き手あり）<br>`market_cap_sec`（この段階の書き手あり）<br>`market_cap_source`（この段階の書き手あり）<br>`market_return`（この段階の書き手あり）<br>`matrix`（この段階の書き手あり）<br>`maturity_profile`（この段階の書き手あり）<br>`method`（この段階の書き手あり）<br>`mixed`（この段階の書き手あり）<br>`model`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`net_cash`（この段階の書き手あり）<br>`net_cash_per_share`（この段階の書き手あり）<br>`net_debt`（この段階の書き手あり）<br>`next_earnings_date`（この段階の書き手あり）<br>`note`（この段階の書き手あり）<br>`outstanding_gap_pct`（この段階の書き手あり）<br>`overall`（この段階の書き手あり）<br>`per_adjusted_ttm`（この段階の書き手あり）<br>`per_gaap_ttm_sec`（この段階の書き手あり）<br>`phase1`（この段階の書き手あり）<br>`positive`（この段階の書き手あり）<br>`primary`（この段階の書き手あり）<br>`ps_ttm_sec`（この段階の書き手あり）<br>`pv_high`（この段階の書き手あり）<br>`pv_phase1`（この段階の書き手あり）<br>`pv_phase2`（この段階の書き手あり）<br>`pv_terminal`（この段階の書き手あり）<br>`r2_goal_rotce`（この段階の書き手あり）<br>`r2_years`（この段階の書き手あり）<br>`rate`（この段階の書き手あり）<br>`rate_is_sector_default`（書き手なし）<br>`ratio`（この段階の書き手あり）<br>`raw_fcf`（この段階の書き手あり）<br>`raw_weighted_growth`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`recommended_g`（この段階の書き手あり）<br>`residual_income_pv_per_share`（この段階の書き手あり）<br>`return_metrics`（この段階の書き手あり）<br>`revenue_ttm`（この段階の書き手あり）<br>`revenue_ttm_end`（この段階の書き手あり）<br>`reverse_g`（この段階の書き手あり）<br>`revisions_down_30d`（この段階の書き手あり）<br>`revisions_up_30d`（この段階の書き手あり）<br>`rice`（この段階の書き手あり）<br>`rice_adj`（この段階の書き手あり）<br>`rice_na_reason`（この段階の書き手あり）<br>`rice_per_ratio`（この段階の書き手あり）<br>`risk_free_rate`（この段階の書き手あり）<br>`roe_used`（この段階の書き手あり）<br>`rotce_ttm`（この段階の書き手あり）<br>`rotce_valuation`（この段階の書き手あり）<br>`rpo`（この段階の書き手あり）<br>`rpo_pv`（この段階の書き手あり）<br>`rule`（この段階の書き手あり）<br>`sbc_ttm`（この段階の書き手あり）<br>`scenario_valuations`（この段階の書き手あり）<br>`scenarios`（この段階の書き手あり）<br>`score_comment`（この段階の書き手あり）<br>`sector`（この段階の書き手あり）<br>`segment`（この段階の書き手あり）<br>`segment_growth_quarter`（この段階の書き手あり）<br>`segment_growth_source`（この段階の書き手あり）<br>`segments`（この段階の書き手あり）<br>`sensitivity`（この段階の書き手あり）<br>`shares_note`（この段階の書き手あり）<br>`shares_yr_3ago`（この段階の書き手あり）<br>`shares_yr_now`（この段階の書き手あり）<br>`short_term_debt`（この段階の書き手あり）<br>`short_term_investments`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`split_suspect`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`substituted_by_annual`（この段階の書き手あり）<br>`tanuki_growth`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`target_high`（この段階の書き手あり）<br>`target_low`（この段階の書き手あり）<br>`tce_per_share`（この段階の書き手あり）<br>`terminal_growth_used`（この段階の書き手あり）<br>`total_debt`（この段階の書き手あり）<br>`total_pv`（この段階の書き手あり）<br>`total_transient_amount`（この段階の書き手あり）<br>`transient_evidence`（この段階の書き手あり）<br>`undetermined_label`（この段階の書き手あり）<br>`up_30d`（この段階の書き手あり）<br>`upside_band`（この段階の書き手あり）<br>`upside_context`（この段階の書き手あり）<br>`upside_percent`（この段階の書き手あり）<br>`upside_percent_beta`（この段階の書き手あり）<br>`upside_percent_rf`（この段階の書き手あり）<br>`v0`（この段階の書き手あり）<br>`v0_rm`（この段階の書き手あり）<br>`val`（この段階の書き手あり）<br>`val_guard_marks`（この段階の書き手あり）<br>`validation`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`wacc`（この段階の書き手あり）<br>`wacc_values`（この段階の書き手あり）<br>`warnings`（この段階の書き手あり）<br>`weight`（この段階の書き手あり）<br>`years`（この段階の書き手あり）<br>`years_needed`（この段階の書き手あり） |  |
| 統合レポートモーダル | `key`（この段階の書き手あり） |  |
| （JSで作る要素 #all-matrices-grid） | `available`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`deficit_quality`（この段階の書き手あり）<br>`error`（この段階の書き手あり）<br>`fcf_base_used`（この段階の書き手あり）<br>`fcf_estimation`（この段階の書き手あり）<br>`fcf_margin`（この段階の書き手あり）<br>`latest_revenue`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`note`（この段階の書き手あり）<br>`points`（ほかの書き手あり）<br>`revenue_growth_pct`（ほかの書き手あり）<br>`rice`（この段階の書き手あり）<br>`roe_10yr_avg`（この段階の書き手あり）<br>`runway`（ほかの書き手あり）<br>`runway_months`（ほかの書き手あり）<br>`status`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり）<br>`title`（ほかの書き手あり）<br>`type`（この段階の書き手あり）<br>`upside_percent`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （JSで作る要素 #band-act） | `held`（ほかの書き手あり）<br>`rows`（ほかの書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`watch_list`（ほかの書き手あり） |  |
| （JSで作る要素 #band-hype） | `action`（この段階の書き手あり）<br>`at`（この段階の書き手あり）<br>`fg_score`（ほかの書き手あり）<br>`monthly`（ほかの書き手あり）<br>`points`（ほかの書き手あり）<br>`stage_label`（この段階の書き手あり）<br>`substage_label`（この段階の書き手あり）<br>`triggered`（ほかの書き手あり） |  |
| （JSで作る要素 #band-market） | `buy_checklist`（ほかの書き手あり） |  |
| （JSで作る要素 #cf-margin-chart） | `paper_bgcolor`（画面の中で作る値）<br>`plot_bgcolor`（画面の中で作る値） |  |
| （JSで作る要素 #cf-quality-chart） | `paper_bgcolor`（画面の中で作る値）<br>`plot_bgcolor`（画面の中で作る値） |  |
| （JSで作る要素 #cf-waterfall-chart） | `base_fcf`（この段階の書き手あり）<br>`estimated_fcf`（この段階の書き手あり）<br>`fcf_base`（この段階の書き手あり）<br>`fcf_estimation`（この段階の書き手あり） |  |
| （JSで作る要素 #cf-waterfall-section） | `CapEx`（この段階の書き手あり）<br>`DA`（ほかの書き手あり）<br>`OCF`（ほかの書き手あり）<br>`Revenue`（この段階の書き手あり）<br>`SBC`（ほかの書き手あり）<br>`label`（この段階の書き手あり） |  |
| （JSで作る要素 #event-marks-row） | `date`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`marked`（この段階の書き手あり）<br>`url`（ほかの書き手あり） |  |
| （JSで作る要素 #growth-sanity-container） | `_shares_source`（この段階の書き手あり）<br>`after`（この段階の書き手あり）<br>`amount`（この段階の書き手あり）<br>`asset_turnover`（この段階の書き手あり）<br>`bear_multiplier`（この段階の書き手あり）<br>`before`（この段階の書き手あり）<br>`bull_multiplier`（この段階の書き手あり）<br>`category`（この段階の書き手あり）<br>`clipped`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`damodaran_industry`（この段階の書き手あり）<br>`damodaran_year`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`delay_years`（この段階の書き手あり）<br>`detail`（この段階の書き手あり）<br>`fcf`（この段階の書き手あり）<br>`fcf_growth_cap`（この段階の書き手あり）<br>`fcf_growth_floor`（この段階の書き手あり）<br>`fcf_history`（この段階の書き手あり）<br>`fcf_margin`（この段階の書き手あり）<br>`fcf_ttm_end`（この段階の書き手あり）<br>`financial_leverage`（この段階の書き手あり）<br>`floor`（この段階の書き手あり）<br>`growth`（この段階の書き手あり）<br>`growth_cap`（この段階の書き手あり）<br>`growth_configured`（この段階の書き手あり）<br>`growth_floor`（この段階の書き手あり）<br>`insider_latest_date`（この段階の書き手あり）<br>`item_name`（この段階の書き手あり）<br>`iv_move`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`market_return`（この段階の書き手あり）<br>`method`（この段階の書き手あり）<br>`method_changed`（この段階の書き手あり）<br>`moat_phase1_years`（この段階の書き手あり）<br>`moat_score_source`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`net_margin`（この段階の書き手あり）<br>`next_earnings_date`（この段階の書き手あり）<br>`note`（この段階の書き手あり）<br>`op_margin`（この段階の書き手あり）<br>`options`（この段階の書き手あり）<br>`other`（この段階の書き手あり）<br>`outstanding_gap_pct`（この段階の書き手あり）<br>`parts`（この段階の書き手あり）<br>`penetration`（この段階の書き手あり）<br>`period_label`（この段階の書き手あり）<br>`phase1`（この段階の書き手あり）<br>`phase1_growth`（この段階の書き手あり）<br>`phase1_growth_auto_adjusted`（この段階の書き手あり）<br>`phase2`（この段階の書き手あり）<br>`probability`（この段階の書き手あり）<br>`pv`（この段階の書き手あり）<br>`ratio`（この段階の書き手あり）<br>`raw_weighted_growth`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`recommended_g`（この段階の書き手あり）<br>`recommended_g_median`（この段階の書き手あり）<br>`roe_decomposed`（この段階の書き手あり）<br>`rpo_adjustment`（この段階の書き手あり）<br>`rpo_incremental`（この段階の書き手あり）<br>`shares_note`（この段階の書き手あり）<br>`signals`（この段階の書き手あり）<br>`tam`（この段階の書き手あり）<br>`v0`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`verdict`（この段階の書き手あり）<br>`wacc`（この段階の書き手あり）<br>`warnings`（この段階の書き手あり）<br>`year`（この段階の書き手あり）<br>`years`（この段階の書き手あり） |  |
| （JSで作る要素 #history-chart-section） | `current_price`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`intrinsic_value_per_share`（この段階の書き手あり）<br>`invalid`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`ma200`（この段階の書き手あり）<br>`scenario_bear`（この段階の書き手あり）<br>`scenario_bull`（この段階の書き手あり） |  |
| （JSで作る要素 #hype-history-body） | `date`（この段階の書き手あり）<br>`from_peak`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`lifecycle`（この段階の書き手あり）<br>`ma200_dev`（この段階の書き手あり）<br>`phase`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`price_iv_ratio`（この段階の書き手あり）<br>`recommendation`（この段階の書き手あり）<br>`rev_yoy`（この段階の書き手あり）<br>`rule40`（この段階の書き手あり）<br>`stage`（この段階の書き手あり） |  |
| （JSで作る要素 #hype-history-section） | `length`（ほかの書き手あり） |  |
| （JSで作る要素 #hype-signal-row） | `base`（この段階の書き手あり）<br>`expectation_score`（ほかの書き手あり）<br>`length`（ほかの書き手あり）<br>`monthly`（ほかの書き手あり）<br>`rice`（この段階の書き手あり）<br>`stage`（この段階の書き手あり）<br>`stage_label`（この段階の書き手あり）<br>`upside_percent`（この段階の書き手あり） |  |
| （JSで作る要素 #layer2AdjustedIvps） | `alpha`（この段階の書き手あり）<br>`bs_adjustment`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`dcf_components`（この段階の書き手あり）<br>`diluted_shares`（この段階の書き手あり）<br>`growth_options`（この段階の書き手あり）<br>`net_cash_per_share`（この段階の書き手あり）<br>`rpo_pv`（この段階の書き手あり）<br>`total_pv`（この段階の書き手あり）<br>`v0`（この段階の書き手あり）<br>`v0_rm`（この段階の書き手あり） |  |
| （JSで作る要素 #rfValueBlock） | `intrinsic_value_rf_rate`（この段階の書き手あり）<br>`market_return`（この段階の書き手あり）<br>`risk_free_rate`（この段階の書き手あり）<br>`risk_free_rate_live_date`（この段階の書き手あり）<br>`risk_free_rate_live_source`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`wacc`（この段階の書き手あり） |  |
| （JSで作る要素 #signal-consistency-body） | `erp`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`length`（ほかの書き手あり）<br>`month`（この段階の書き手あり）<br>`monthly`（ほかの書き手あり）<br>`price_iv_ratio`（この段階の書き手あり）<br>`risk_free_rate_live`（この段階の書き手あり）<br>`risk_free_rate_live_date`（この段階の書き手あり）<br>`risk_free_rate_live_source`（この段階の書き手あり）<br>`stage`（この段階の書き手あり）<br>`stage_label`（この段階の書き手あり） |  |
| （区画を決められない） | `CapEx`（この段階の書き手あり）<br>`OCF`（ほかの書き手あり）<br>`pv_fcf_rm`（この段階の書き手あり）<br>`pv_phase1_rm`（この段階の書き手あり）<br>`pv_phase2_rm`（この段階の書き手あり）<br>`pv_tv_rm`（この段階の書き手あり） |  |

## ワークフローが自分で書く出力（.pyの外）

段階の.pyを動かすワークフローの中で、`$GITHUB_STEP_SUMMARY`に書く段。`.get()`で読むキーが、この段階のJSON（全ファイル）にあるか。

- `.github/workflows/TANUKI_VALUATION_Update.yml`（行 110・111・112・113・118）: `intrinsic_value_per_share`（ある）・`overall`（ある）・`validation`（ある）

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | TANUKIか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。TANUKIのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | TANUKIを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）・投下資本の作り方（純資産＋有利子負債−現金の式・長期債務を別の期で代用しない決め方）（1）

## 本番外のコード（src/value/tanuki_valuation）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 名前を挙げたもの（`diag_iv_trace.py`・`growth_model_audit.py`・`remove_legacy_tanuki_score.py`・`pipeline_log.txt`）と、段階のフォルダの.pyのうちワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの

### `src/value/tanuki_valuation`（4ファイル・0行）

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト | 残す／消す／移す |
|---|---|---|---|---|---|---|
| `diag_iv_trace.py` | 0 | — | — | — | — | 残す（2026-10-20） |
| `growth_model_audit.py` | 0 | — | — | — | — | 残す（2026-10-20） |
| `pipeline_log.txt` | 0 | — | — | — | — | 残す（2026-10-20） |
| `remove_legacy_tanuki_score.py` | 0 | — | — | — | — | 残す（2026-10-20） |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 5件
  - `common/method_change.py:203` previous_output → `docs/value-monitor/tanuki_valuation/data/<?>`
  - `src/value/tanuki_valuation/data_fetcher.py:265` TTMReader._load → `<?>`
  - `src/value/tanuki_valuation/data_fetcher.py:525` _load_beta_config → `<?>`
  - `tools/sim/sim.py:195` _latest → `<?>/<?>/tanuki2/{T}/latest.json`
  - `tools/sim/sim.py:195` _latest → `<?>/<?>/tanuki/{T}/latest.json`
