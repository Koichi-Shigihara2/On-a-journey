# STONKS SILO（src/value/stonks_silo）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`stonks_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/value-monitor/stonks-silo/`・`docs/value-monitor/tanuki_valuation/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-21）。画面の区画はKoichiさんの判断ですべて残す。フォルダの付け替えと誰も読まないキーはチャット側の判断。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 1（ファイル 1・人が見るもの 0）／読み手0件 0／テストだけ 0／1件 0／2件以上 1／規則の二重 0（検出式 12種のうち。STONKSのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 108（この段階の書き手あり 97・ほかの書き手あり 8・画面の中で作る値 0・**書き手なし 3**）／書き手があるのに誰も読まないキー **3**（今の書き手のコードに無いキー 0 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 1件＋ファイル名で当たった行 1件／解決できた読み込み 8件＋ファイル名で当たった行 14件（8.3%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `common/method_change.py` 行 45（`docs/value-monitor/stonks-silo/data/results.json`）: `"stonks": ("docs/value-monitor/stonks-silo/data", "results.json"),`

## 消したもの（段階2、2026-10-21）

- `discover/stonks-silo/src/ の6ファイル`: src/value/stonks_silo/ へ移した（2026-10-21、チャット側の判断）。Discover は削除済みのサブシステムで、フォルダの名前と中身が合わなかった（型E）。根からの深さは同じ3段で、根を階層の数で求めるコードは変えていない。出力 results.json と画面の場所は変えない。画面の見出しの「Discover · 10x Candidates」も「Value Monitor · Early-Stage Growth」に直した
- `誰も読まないキー10個（results.json への書き込み）`: 書き込みをやめた（2026-10-21、チャット側の判断）: angle・composite・population_size・fields_available・fields_missing・heatmap_fields・financial_vectors_note・gross_margin_note・ticker_count・unit_economics_label（data_quality はこの3つの入れ物ごと）。合成ベクトル・角度の計算と使われなくなった定数（COMPOSITE_FIELDS・HEATMAP_FIELDS・VECTOR_FIELDS の weight）も消した。全24銘柄の results.json は消したキーと時刻のほか前後で同じ、overall_verdict・overall_score も同じ

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 2件以上 | `docs/value-monitor/stonks-silo/data/results.json`<br>（1ファイル） | 赤字・小型の成長株の全銘柄の評価（生存能力〈runway〉・黒字化の道筋・拡大再生産・バリュエーション・総合の判定と点数）と、四半期・年次の財務の推移（financial_vectors）。STONKS SILOの画面・TANUKI VALUATIONの赤字銘柄の評価とTANUKI Score・rcc・System Healthが読む | `pipeline.py:run` | 14・テスト13 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（直接）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（直接） | 効く: 理論株価・判定（TANUKI VALUATION）・STONKS SILOの画面・TANUKI VALUATIONの画面 | — | 残す（2026-10-21） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|

## 読み手の内訳

### `docs/value-monitor/stonks-silo/data/results.json`（2件以上）
- 起動元: .github/workflows/Stonks_Silo_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `errors`(1)・`generated_at`(6)・`method_change_applied`(1)・`tickers`(13)
- Python・保存済みファイル: `common/filing_text/store.py` 行 56
- Python・保存済みファイル: `common/risk_marks.py` 行 489・493（経由 `common/filing_text/store.py::target_tickers`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 355・446（経由 `common/filing_text/store.py::target_tickers`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 180・216・1063・1854・1856・2661・3472・3578・3758（経由 `common/sec_data/report_consistency_check.py::_check_stonks_silo_flag_rule`、`common/sec_data/report_consistency_check.py::_load_stonks_results`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 61（経由 `common/filing_text/store.py::target_tickers`）
- Python・保存済みファイル: `common/system_health.py` 行 52・163・186・1284・1330・1579・1580・1603・1605・1712（経由 `common/filing_text/store.py::target_tickers`、`common/system_health.py::check_d_actions`、`common/system_health.py::check_e_silo`）
- Python・保存済みファイル: `scripts/filing_text_rebuild.py` 行 19・50（経由 `common/filing_text/store.py::target_tickers`）
- Python・保存済みファイル: `scripts/method_change_scope.py` 行 42
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 36
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 478・529・850・854・1215・1412・1699・1704・3626・3630（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._compute_tanuki_score`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._inject_ttm_for_general_segment`）
- JS・HTML・保存済みファイル: `docs/value-monitor/stonks-silo/index.html` 行 427
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 293
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 2903
- ワークフロー・保存済みファイル: `.github/workflows/Stonks_Silo_Update.yml` 行 81
- テスト・保存済みファイル: `tests/test_basis_mix.py` 行 193（経由 `tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_stonks_silo_flag_rule`）
- テスト・保存済みファイル: `tests/test_dcf_phase1_taper.py` 行 91（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`）
- テスト・保存済みファイル: `tests/test_fcf_definition_single_source.py` 行 141（経由 `tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_filing_text.py` 行 100・105（経由 `common/filing_text/store.py::target_tickers`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 31・64・75・92（経由 `tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_latest_period_guard.py` 行 67・79・89（経由 `tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 166・211・233・253・266・285・289・294・299・304・309・328 ほか70（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._compute_tanuki_score`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._generate_report`、`tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 58・63・74（経由 `tests/test_pipeline_logic.py::_write_stonks_json`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_stonks_silo_flag_rule`）
- テスト・保存済みファイル: `tests/test_risk_marks.py` 行 89・91・95・187・190（経由 `common/filing_text/store.py::target_tickers`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 278・290・302・317・345・505（経由 `common/filing_text/store.py::target_tickers`、`common/system_health.py::check_e_silo`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_e_silo`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`

## 画面の項目

画面（`docs/value-monitor/stonks-silo/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）

- `dilution_risk`（`docs/value-monitor/stonks-silo/index.html` 行 1181）: SBC負担
- `gaap_breakeven_reason`（`docs/value-monitor/stonks-silo/index.html` 行 1219・1544・1558）: 営業黒字化予測
- `gaap_breakeven_year`（`docs/value-monitor/stonks-silo/index.html` 行 1091・1219・1544・1561）: × Runway ヶ月安全

### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `fair_value_change`（`docs/value-monitor/stonks-silo/data/results.json`）: 残す（監査用）: 黒字化の予測から除いた分の種類別の内訳（by_kind のキー名）。画面・report.txt は exclusions（文）を読む。除外の額が合わないとき、人（Claude Code）が種類別の額をこのファイルで確かめる
- `impairment`（`docs/value-monitor/stonks-silo/data/results.json`）: 残す（監査用）: 黒字化の予測から除いた分の種類別の内訳（by_kind のキー名）。画面・report.txt は exclusions（文）を読む。除外の額が合わないとき、人（Claude Code）が種類別の額をこのファイルで確かめる
- `latest_year`（`docs/value-monitor/stonks-silo/data/results.json`）: 残す（確認用）: 検証のテスト（tests/）がこのキーの値を検査する。人が読むのではなく、テストが読む

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

なし

### `docs/value-monitor/stonks-silo/index.html`（108項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| （確認3つのうちつ） | `action` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 480・480 | 残す（2026-10-21） |
| — | `add` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 577・691・1503・1714 | 残す（2026-10-21） |
| — | `adjusted_eps` | ほかの書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/AAPL/quarterly.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/ABBV/quarterly.json` | 748・751 | 残す（2026-10-21） |
| 流出＝直近4四半期（期末 ${ra.burn_ttm_end \|\| | `burn_basis` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 631・632・633・634 | 残す（2026-10-21） |
| 流出＝直近4四半期（期末 ${ra.burn_ttm_end \|\| | `burn_reason` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 632・1653 | 残す（2026-10-21） |
| 流出＝直近4四半期（期末 ${ra.burn_ttm_end \|\| | `burn_reason_ja` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 632・1653 | 残す（2026-10-21） |
| 流出＝直近4四半期（期末 ${ra.burn_ttm_end \|\| | `burn_ttm_end` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 631・1652 | 残す（2026-10-21） |
| — | `buy_checklist` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 497 | 残す（2026-10-21） |
| 安全 | `cagr_3yr` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1079・1169・1169 | 残す（2026-10-21） |
| 月次資金消費 | `capex_annual` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1198 | 残す（2026-10-21） |
| 現金 | `cash` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1197 | 残す（2026-10-21） |
| — | `change_pct` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1285・1286 | 残す（2026-10-21） |
| （yfinance値） | `current_price` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 549・646・646・1114 | 残す（2026-10-21） |
| 赤字固定化リスク | `deficit_fixed_risk` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1180 | 残す（2026-10-21） |
| — | `deficit_quality` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 484・489・538・609 | 残す（2026-10-21） |
| SBC負担 | `dilution_risk` | 書き手なし | 1181 | 残す（2026-10-21） |
| ⚠ 非連続成長の可能性あり | `discontinuous_growth` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1222・1230 | 残す（2026-10-21） |
| ⚠ 非連続成長の可能性あり | `discontinuous_growth_note` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1222 | 残す（2026-10-21） |
| — | `end` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 823・824・1311・1311 | 残す（2026-10-21） |
| — | `entries` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 456・498・588 | 残す（2026-10-21） |
| （売上: | `ev_sales` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1119・1119 | 残す（2026-10-21） |
| ・ | `exclusions` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1645 | 残す（2026-10-21） |
| — | `fear_greed` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 497 | 残す（2026-10-21） |
| — | `fg_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 478 | 残す（2026-10-21） |
| — | `fields` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 818・1272・1283・1310 | 残す（2026-10-21） |
| ピン留め | `financial_as_of` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 456・457・641・1131 | 残す（2026-10-21） |
| — | `financial_vectors` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 818・1254・1449 | 残す（2026-10-21） |
| — | `from` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1347 | 残す（2026-10-21） |
| 営業黒字化予測 | `gaap_breakeven_reason` | 書き手なし | 1219・1544・1558 | 残す（2026-10-21） |
| × Runway ヶ月安全 | `gaap_breakeven_year` | 書き手なし | 1091・1219・1544・1561 | 残す（2026-10-21） |
| — | `generated_at` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 450 | 残す（2026-10-21） |
| 粗利率${dq.gross_margin_derived?' | `gross_margin` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 550・647・647・1170 | 残す（2026-10-21） |
| 粗利率${dq.gross_margin_derived?' | `gross_margin_derived` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1170 | 残す（2026-10-21） |
| × OCF黒字達成済み | `hidden_profit_already` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1092・1217・1217・1541 | 残す（2026-10-21） |
| — | `incremental_gp_delta` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1108・1108 | 残す（2026-10-21） |
| — | `incremental_margin` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1103・1105・1107・1108 | 残す（2026-10-21） |
| — | `incremental_margin_prev` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1102・1103・1104・1105 | 残す（2026-10-21） |
| — | `incremental_margin_trend` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1102・1104 | 残す（2026-10-21） |
| — | `incremental_rev_delta` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1108 | 残す（2026-10-21） |
| — | `key` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 850・851・902・903 | 残す（2026-10-21） |
| ② 生存能力 | `kind` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 485・485・485・490 | 残す（2026-10-21） |
| — | `label` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 927・1291・1292・1342 | 残す（2026-10-21） |
| 不明 | `latest_quarter_end` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 457・1604・1613 | 残す（2026-10-21） |
| 古い 銘柄 | `length` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 454・457・459・460 | 残す（2026-10-21） |
| （yfinance値） | `market_cap` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1114・1116・1116 | 残す（2026-10-21） |
| （yfinance値） | `market_cap_source` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1116 | 残す（2026-10-21） |
| 成熟想定利益 | `mature_profit` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1174・1174・1174 | 残す（2026-10-21） |
| 成熟想定利益 | `mature_profit_note` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1174 | 残す（2026-10-21） |
| × Runway ∞（CF黒字） | `monthly_burn` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1088・1198・1198・1198 | 残す（2026-10-21） |
| — | `months` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 485・490・623・1597 | 残す（2026-10-21） |
| （売上: | `net_cash` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1120・1120 | 残す（2026-10-21） |
| — | `net_income_fy` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1060・1062 | 残す（2026-10-21） |
| — | `next_earnings_date` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 706 | 残す（2026-10-21） |
| 営業黒字化予測 | `noncash_adjustment` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1220 | 残す（2026-10-21） |
| 月次資金消費 | `ocf_annual` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1054・1055・1198 | 残す（2026-10-21） |
| 営業CF黒字化予測(キャッシュ) | `ocf_breakeven_reason` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1218 | 残す（2026-10-21） |
| × Runway ヶ月安全 | `ocf_breakeven_year` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1091・1218・1542・1542 | 残す（2026-10-21） |
| OCFトレンド（金額） | `ocf_trend` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 486・490・548・645 | 残す（2026-10-21） |
| 営業黒字化予測 | `op_breakeven_reason` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 717・1219・1544・1558 | 残す（2026-10-21） |
| × Runway ヶ月安全 | `op_breakeven_year` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 716・1091・1219・1544 | 残す（2026-10-21） |
| — | `overall_score` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 486・544・613 | 残す（2026-10-21） |
| 段階ごとの件数 | `overall_verdict` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 506・545・589・642 | 残す（2026-10-21） |
| 黒字化進捗 | `path_score_basis` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1149・1209 | 残す（2026-10-21） |
| （確認3つのうちつ） | `points` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 480 | 残す（2026-10-21） |
| — | `profitability_path` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 484・489・540・611 | 残す（2026-10-21） |
| （売上: | `psr` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1118・1118 | 残す（2026-10-21） |
| — | `qoq` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1284 | 残す（2026-10-21） |
| — | `quarters` | ほかの書き手あり<br>`docs/value-monitor/adjusted_eps_analyzer/data/AAPL/quarterly.json`<br>`docs/value-monitor/adjusted_eps_analyzer/data/ABBV/quarterly.json` | 745 | 残す（2026-10-21） |
| — | `records` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1049・1049・1059・1060 | 残す（2026-10-21） |
| — | `reproduction_label` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1097 | 残す（2026-10-21） |
| × 年黒字化予測 | `reproduction_score` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1096 | 残す（2026-10-21） |
| — | `revenue` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1059・1061 | 残す（2026-10-21） |
| ※年は計算から除外（外れ値） | `revenue_outlier_years` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1237・1237 | 残す（2026-10-21） |
| 成長投資比率 | `rnd_ratio` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1173・1173 | 残す（2026-10-21） |
| 売上成長率(3年CAGR)+営業利益率の合計。40以上が優良SaaS基準 | `rule40_cagr3y_opmargin` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1171・1171・1171・1171 | 残す（2026-10-21） |
| — | `runway` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 484・489・539・547 | 残す（2026-10-21） |
| 売上成長データなし | `runway_months` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1087・1573 | 残す（2026-10-21） |
| （売上: | `sales_basis` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1118・1118 | 残す（2026-10-21） |
| SBC調整後FCF | `sbc_adjusted_fcf` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1175・1175・1175 | 残す（2026-10-21） |
| SBC負担 | `sbc_burden` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1181 | 残す（2026-10-21） |
| SBC比率（売上比） | `sbc_ratio` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1176 | 残す（2026-10-21） |
| SBCトレンド（前年比） | `sbc_yoy_change` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1177・1177・1177 | 残す（2026-10-21） |
| — | `score` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 497・546・1065・1066 | 残す（2026-10-21） |
| FY（期末 ${fa.scoring_fy_end \|\| | `scoring_fy` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1614・1614 | 残す（2026-10-21） |
| FY（期末 ${fa.scoring_fy_end \|\| | `scoring_fy_end` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1614 | 残す（2026-10-21） |
| — | `series` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 885 | 残す（2026-10-21） |
| — | `series_q` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 819・1310・1324・1450 | 残す（2026-10-21） |
| 成長投資比率 | `sm_ratio` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1173・1173 | 残す（2026-10-21） |
| 財務 不明 | `stale` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 456・1606・1615 | 残す（2026-10-21） |
| 古い | `stale_threshold_days` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1607 | 残す（2026-10-21） |
| — | `state` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 842・843・844・845 | 残す（2026-10-21） |
| — | `status` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 445・1641 | 残す（2026-10-21） |
| ※黒字化予測は過去トレンドの外挿であり、直近の急成長局面では実際の黒字化が予測よ | `summary` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1230 | 残す（2026-10-21） |
| — | `tanuki_score` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 522 | 残す（2026-10-21） |
| — | `target` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1739・1743・1748 | 残す（2026-10-21） |
| 市場の買いの判断（MARKET PULSE） | `text` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 505・1553・1585 | 残す（2026-10-21） |
| — | `tickers` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 447 | 残す（2026-10-21） |
| 点検しない（F&G ${f != null ? Math.round(f) : | `triggered` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 479 | 残す（2026-10-21） |
| — | `ttm_operating_income` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1642 | 残す（2026-10-21） |
| — | `ttm_operating_income_adjusted` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1642 | 残す（2026-10-21） |
| データ不足 | `type` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 886・887・888 | 残す（2026-10-21） |
| — | `val` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 803・820・823・824 | 残す（2026-10-21） |
| 拡大再生産 | `valuation` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 541・612・1113 | 残す（2026-10-21） |
| — | `values` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 457 | 残す（2026-10-21） |
| 成長・投資力 | `verdict` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 486・490・643・1139 | 残す（2026-10-21） |
| ② 生存能力 | `verdict_reason` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1190・1190 | 残す（2026-10-21） |
| — | `years` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 966 | 残す（2026-10-21） |
| — | `yoy` | この段階の書き手あり<br>`docs/value-monitor/stonks-silo/data/results.json` | 1284 | 残す（2026-10-21） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/value-monitor/stonks-silo/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `entries`（この段階の書き手あり）<br>`financial_as_of`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`latest_quarter_end`（この段階の書き手あり）<br>`length`（この段階の書き手あり）<br>`stale`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`tickers`（この段階の書き手あり）<br>`values`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表・買い／回避シグナル・黒字化への道のり・拡大再生産・①〜③・推移のグラフ・財務トレンド・使い方のすべて） |
| 今日の結論 | `action`（この段階の書き手あり）<br>`buy_checklist`（ほかの書き手あり）<br>`deficit_quality`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`fear_greed`（ほかの書き手あり）<br>`fg_score`（ほかの書き手あり）<br>`kind`（この段階の書き手あり）<br>`length`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`ocf_trend`（この段階の書き手あり）<br>`overall_score`（この段階の書き手あり）<br>`overall_verdict`（この段階の書き手あり）<br>`points`（ほかの書き手あり）<br>`profitability_path`（この段階の書き手あり）<br>`runway`（この段階の書き手あり）<br>`runway_months`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`triggered`（ほかの書き手あり）<br>`verdict`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表・買い／回避シグナル・黒字化への道のり・拡大再生産・①〜③・推移のグラフ・財務トレンド・使い方のすべて） |
| Guide | `add`（この段階の書き手あり）<br>`target`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表・買い／回避シグナル・黒字化への道のり・拡大再生産・①〜③・推移のグラフ・財務トレンド・使い方のすべて） |
| Table | `add`（この段階の書き手あり）<br>`adjusted_eps`（ほかの書き手あり）<br>`burn_basis`（この段階の書き手あり）<br>`burn_reason`（この段階の書き手あり）<br>`burn_reason_ja`（この段階の書き手あり）<br>`burn_ttm_end`（この段階の書き手あり）<br>`cagr_3yr`（この段階の書き手あり）<br>`capex_annual`（この段階の書き手あり）<br>`cash`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`deficit_fixed_risk`（この段階の書き手あり）<br>`deficit_quality`（この段階の書き手あり）<br>`dilution_risk`（書き手なし）<br>`discontinuous_growth`（この段階の書き手あり）<br>`discontinuous_growth_note`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`fields`（この段階の書き手あり）<br>`financial_as_of`（この段階の書き手あり）<br>`financial_vectors`（この段階の書き手あり）<br>`gaap_breakeven_reason`（書き手なし）<br>`gaap_breakeven_year`（書き手なし）<br>`gross_margin`（この段階の書き手あり）<br>`gross_margin_derived`（この段階の書き手あり）<br>`hidden_profit_already`（この段階の書き手あり）<br>`incremental_gp_delta`（この段階の書き手あり）<br>`incremental_margin`（この段階の書き手あり）<br>`incremental_margin_prev`（この段階の書き手あり）<br>`incremental_margin_trend`（この段階の書き手あり）<br>`incremental_rev_delta`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`latest_quarter_end`（この段階の書き手あり）<br>`length`（この段階の書き手あり）<br>`mature_profit`（この段階の書き手あり）<br>`mature_profit_note`（この段階の書き手あり）<br>`monthly_burn`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`net_income_fy`（この段階の書き手あり）<br>`next_earnings_date`（ほかの書き手あり）<br>`noncash_adjustment`（この段階の書き手あり）<br>`ocf_annual`（この段階の書き手あり）<br>`ocf_breakeven_reason`（この段階の書き手あり）<br>`ocf_breakeven_year`（この段階の書き手あり）<br>`ocf_trend`（この段階の書き手あり）<br>`op_breakeven_reason`（この段階の書き手あり）<br>`op_breakeven_year`（この段階の書き手あり）<br>`overall_score`（この段階の書き手あり）<br>`overall_verdict`（この段階の書き手あり）<br>`path_score_basis`（この段階の書き手あり）<br>`profitability_path`（この段階の書き手あり）<br>`quarters`（ほかの書き手あり）<br>`records`（この段階の書き手あり）<br>`reproduction_label`（この段階の書き手あり）<br>`reproduction_score`（この段階の書き手あり）<br>`revenue`（この段階の書き手あり）<br>`revenue_outlier_years`（この段階の書き手あり）<br>`rnd_ratio`（この段階の書き手あり）<br>`rule40_cagr3y_opmargin`（この段階の書き手あり）<br>`runway`（この段階の書き手あり）<br>`runway_months`（この段階の書き手あり）<br>`sbc_adjusted_fcf`（この段階の書き手あり）<br>`sbc_burden`（この段階の書き手あり）<br>`sbc_ratio`（この段階の書き手あり）<br>`sbc_yoy_change`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`series_q`（この段階の書き手あり）<br>`sm_ratio`（この段階の書き手あり）<br>`stale`（この段階の書き手あり）<br>`stale_threshold_days`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`val`（この段階の書き手あり）<br>`valuation`（この段階の書き手あり）<br>`verdict`（この段階の書き手あり）<br>`verdict_reason`（この段階の書き手あり）<br>`years`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表・買い／回避シグナル・黒字化への道のり・拡大再生産・①〜③・推移のグラフ・財務トレンド・使い方のすべて） |
| （区画を決められない） | `burn_basis`（この段階の書き手あり）<br>`burn_reason`（この段階の書き手あり）<br>`burn_reason_ja`（この段階の書き手あり）<br>`burn_ttm_end`（この段階の書き手あり）<br>`change_pct`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`ev_sales`（この段階の書き手あり）<br>`exclusions`（この段階の書き手あり）<br>`fields`（この段階の書き手あり）<br>`financial_vectors`（この段階の書き手あり）<br>`from`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`latest_quarter_end`（この段階の書き手あり）<br>`length`（この段階の書き手あり）<br>`market_cap`（この段階の書き手あり）<br>`market_cap_source`（この段階の書き手あり）<br>`net_cash`（この段階の書き手あり）<br>`psr`（この段階の書き手あり）<br>`qoq`（この段階の書き手あり）<br>`sales_basis`（この段階の書き手あり）<br>`scoring_fy`（この段階の書き手あり）<br>`scoring_fy_end`（この段階の書き手あり）<br>`series`（この段階の書き手あり）<br>`series_q`（この段階の書き手あり）<br>`stale`（この段階の書き手あり）<br>`state`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`ttm_operating_income`（この段階の書き手あり）<br>`ttm_operating_income_adjusted`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`val`（この段階の書き手あり）<br>`valuation`（この段階の書き手あり）<br>`yoy`（この段階の書き手あり） | 残す（2026-10-21、Koichiさんの判断: 一覧の表・買い／回避シグナル・黒字化への道のり・拡大再生産・①〜③・推移のグラフ・財務トレンド・使い方のすべて） |

## ワークフローが自分で書く出力（.pyの外）

段階の.pyを動かすワークフローの中で、`$GITHUB_STEP_SUMMARY`に書く段。`.get()`で読むキーが、この段階のJSON（全ファイル）にあるか。

- `.github/workflows/Stonks_Silo_Update.yml`（行 75・76・77・78・87）: `overall_score`（ある）・`overall_verdict`（ある）・`tickers`（ある）

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | STONKSか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。STONKSのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | STONKSを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）

## 本番外のコード（src/value/stonks_silo）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（6ファイル・2,351行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `analyzer.py` | 1,169 | — | — | `src/value/stonks_silo/pipeline.py` | 10件 |
| `fetcher.py` | 294 | — | — | `src/value/stonks_silo/pipeline.py` | 0件 |
| `financial_as_of.py` | 100 | — | — | `src/value/stonks_silo/pipeline.py` | 4件 |
| `financial_trend_calculator.py` | 393 | — | — | `src/value/stonks_silo/pipeline.py` | 3件 |
| `pipeline.py` | 267 | `.github/workflows/Stonks_Silo_Update.yml` | — | — | 6件 |
| `valuation_fetcher.py` | 128 | — | — | `src/value/stonks_silo/pipeline.py` | 3件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 1件
  - `src/value/stonks_silo/fetcher.py:73` load_annual_data → `<?>`
