# SECデータ層の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`sec_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-20、チャット側の案をKoichiさんが了承）。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 20（ファイル 19・人が見るもの 1）／読み手0件 0／テストだけ 0／1件 3／2件以上 16／規則の二重 0（検出式 6種のうち。SEC層のファイルを含むもの 0）

**誰も読まないキー**: **38**（この段階のJSONのキーで今の書き手のコードにある 463 のうち。下の「誰も読まないキー」。今の書き手のコードに無いキー 95 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋1件（4.8%）、読み方を決めきれない読み込み 1件＋ファイル名で当たった行 28件／解決できた読み込み 69件＋ファイル名で当たった行 92件（15.3%）→ **当たる**

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `.github/workflows/SEC_Data_Update.yml` 行 142（`common/sec_data/data/{T}/{kind}_{key}.json`）: `annual_count=$(ls -1 $dir/annual_*.json 2>/dev/null \| wc -l)`
- `common/health_history.py` 行 69（`common/sec_data/data/{T}/{kind}_{key}.json`）: `"comment": r.get("comment", ""), "source": "warn_acknowledged.json"})`
- `common/market_data/fetcher.py` 行 341（`common/sec_data/data/{T}/{kind}_{key}.json`）: `DAILY_REJECT_LOG = "_daily_rejected_overwrites.json"`
- `common/market_data/split_reconcile.py` 行 55（`common/sec_data/data/{T}/{kind}_{key}.json`）: `SKIPS_FILE = "_split_reconcile_skips.json"`
- `common/method_change.py` 行 44（`common/sec_data/data/{T}/{kind}_{key}.json`）: `"hypecore": ("docs/value-monitor/hypecore/data", "{T}_poc.json"),`
- `common/method_change.py` 行 47（`docs/common/sec_data/rotce/_summary.json`）: `"rotce_summary": ("docs/common/sec_data/rotce", "_summary.json"),`
- `common/sec_data/instance_reader.py` 行 228（`common/sec_data/data/{T}/{kind}_{key}.json`）: `SIDECAR = "instance_facts.json"`
- `common/sec_data/layer3_files.py` 行 403（`common/sec_data/data/{T}/company_facts.json`）: `tickers = only or sorted(os.path.basename(d) for d in glob.glob(os.path.join(DATA_DIR, "*")) if glob.glob(os.path.join(d`
- `common/sec_data/report_consistency_check.py` 行 1647（`common/sec_data/data/{T}/{kind}_{key}.json`）: `t = name[: -len("_quarterly_normalized.json")]`
- `common/sec_data/report_consistency_check.py` 行 1696（`common/sec_data/data/{T}/{kind}_{key}.json`）: `t = name[: -len("_ttm_series.json")]`
- `common/sec_data/rollback_failed.py` 行 29（`common/sec_data/data/{T}/{kind}_{key}.json`）: `RESULT_FILENAME = "sec_update_result.json"`
- `common/sec_data/update.py` 行 99（`common/sec_data/data/{T}/company_facts.json`）: `with open(os.path.join(ticker_dir, "company_facts.json"), "w", encoding="utf-8") as f:`
- `src/market/market_pulse/headlines_store.py` 行 182（`common/sec_data/data/{T}/{kind}_{key}.json`）: `PENDING_NAME = "headlines_pending.json"   # GitHub Actions の一時のフォルダ（RUNNER_TEMP、同じ job の段で共有）に置く`
- `src/market/market_pulse/headlines_store.py` 行 191（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = path or os.path.join(os.environ.get("RUNNER_TEMP", ""), "headlines_pending.json")`
- `src/market/market_pulse/headlines_store.py` 行 200（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = path or os.path.join(os.environ.get("RUNNER_TEMP", ""), "headlines_pending.json")`
- `src/market/rates/credit_single.py` 行 256（`common/sec_data/data/{T}/{kind}_{key}.json`）: `return sorted(n[: -len("_quarterly_normalized.json")] for n in names if n.endswith("_quarterly_normalized.json"))`
- `src/tail/workflow_write.py` 行 86（`common/sec_data/data/{T}/{kind}_{key}.json`）: `fname = f"{ticker}_thesis.json"`
- `src/universe/fear_regime.py` 行 53（`common/sec_data/data/{T}/{kind}_{key}.json`）: `OUT_NAME = "fear_regime.json"`
- `src/universe/fear_regime.py` 行 54（`common/sec_data/data/{T}/{kind}_{key}.json`）: `LOG_NAME = "fear_regime_log.json"`
- `src/universe/fear_regime.py` 行 120（`common/sec_data/data/{T}/{kind}_{key}.json`）: `if not (p / "history.json").exists() or not (p / "score_history.json").exists():`
- `src/universe/fear_regime.py` 行 133（`common/sec_data/data/{T}/{kind}_{key}.json`）: `sh = sorted((r["date"][:10], r.get("funda_score")) for r in _jl(p / "score_history.json") if r["date"][:10] <= as_of)`
- `src/value/tanuki_valuation/maturity_config.py` 行 119（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = os.path.join(_find_config_dir(), "sector_master.json")`
- `src/value/tanuki_valuation/maturity_config.py` 行 147（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = os.path.join(config_dir, "maturity_config.json")`
- `src/value/tanuki_valuation/maturity_config.py` 行 157（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = os.path.join(config_dir, "maturity_config.json")`
- `src/value/tanuki_valuation/segment_config.py` 行 68（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = os.path.join(config_dir, "segment_config.json")`
- `src/value/tanuki_valuation/segment_config.py` 行 83（`common/sec_data/data/{T}/{kind}_{key}.json`）: `path = os.path.join(config_dir, "growth_options_config.json")`
- `src/value/tanuki_valuation/segment_config.py` 行 113（`common/sec_data/data/{T}/{kind}_{key}.json`）: `_SEGMENT_CONFIG = _load_json("segment_config.json")`
- `src/value/tanuki_valuation/segment_config.py` 行 115（`common/sec_data/data/{T}/{kind}_{key}.json`）: `_GROWTH_OPTIONS_CONFIG = _load_json("growth_options_config.json")`

## 消したもの（段階2、2026-10-20）

- `common/sec_data/data/{T}/share_unit_fix_log.json`: 書き手 parser.py:SECParser._save_share_unit_fix_log と呼び出し、既存15ファイル（parser.py は段7eで削除。単位を直す処理は share_unit_fix.py に残る）
- `common/sec_data/data/{T}/spac_shell_detection_log.json`: 書き手 parser.py:SECParser._save_spac_shell_detection_log と呼び出し、既存98ファイル（parser.py は段7eで削除。SPACの時期の値を外す処理は basis_mix.shell_year_ends に残る）
- `common/sec_data/store_v2/{T}.json`: layer3_builder.py の save_ticker_store・build_and_save・手動のCLI・STORE_V2_DIR、.gitignore の行。その場で計算する読み手は変えない
- `scripts/analysis の14ファイル`: macro_alfred_lib・macro_claims_slot_rows_repair・macro_events_known_at_repair・macro_events_revision_repair・macro_events_slot_rows_repair・macro_liquidity_m2_yoy_repair・macro_liquidity_row_date_repair・macro_liquidity_weekly_before_after・macro_m4_hollow_rally・macro_m4_m2_percentile・macro_m4_score_vs_recession・macro_m4_thresholds・macro_m5_threshold_simulation・macro_ticker_history_check（.py）
- `scripts/analysis/futures_roll_suspects.py と src/market/market_pulse/backfill_futures_roll.py`: 組で削除（2026-10-20、保留の決着）。一過性の修復の道具で、互いの参照のほかに読み手0件。付けた印（roll_suspect 等）のデータは残る
- `scripts/analysis/macro_cfnai_ma3_rows_repair.py`: 削除（2026-10-20、保留の決着）。修復は 70793c2185（2026-10-03）で実行済み。browser_checks/check_macro_pulse.py の N-07 の説明の文から名前を消した
- `scripts/analysis/market_pulse_redesign.py`: 削除（2026-12-19、CLEANUP_CANDIDATES_2026-12-19 の表）。2026-10-20 は「残す」としたが、設計書の分布の再計算の道具で読み手は文書の言及だけ。stage_conclusions.py は閾値を自分の定数で持つ

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `common/sec_data/data/_cik_cache.json`<br>（0ファイル） | 銘柄とCIKの対応の控え | `fetcher.py:SECFetcher._save_cik_cache` | 1 | — | — | — | 残す（2026-10-20） |
| 1件 | `common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`<br>（5ファイル） | 社名・CIKが変わった銘柄の、旧CIKのXBRLの生データ | `fetcher.py:SECFetcher._fetch_legacy_company_facts` | 1 | — | — | — | 残す（2026-10-20） |
| 1件 | `{T}/instance_facts.json`<br>（0ファイル） | XBRL の instance（申告の本体）から読んだ種類株の表紙のクラス別の株数のキャッシュ（accn ごと）。companyfacts に足し、SEC を2回目から呼ばない | `instance_reader.py:augment_company_facts` | 1 | — | — | — | 残す（2026-10-20） |
| 2件以上 | `${RUNNER_TEMP}/sec_update_result.json` | SEC_Data_Updateの1回の実行の結果（成功・失敗の銘柄）。後の段の通知が読む | `update.py:_finalize` | 2（2） | — | — | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/_freshness.json`<br>（1ファイル） | 銘柄ごとのSECデータの新しさ（REFRESHED・SEC_LAG・FAILED等） | `freshness.py:write` | 3・テスト6 | — | — | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/_source_watch.json`<br>（1ファイル） | SECの取得元の変化・ばらつきの検知の結果（CIKの照合・タグの途切れ・切り替え・候補外・期末の数日違い）。SEC_Data_Updateが書き、System Healthの[P]が台帳と比べて読む（source_watch.py・external_watch.py） | `source_watch.py:write` | 3・テスト3 | — | — | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/bs_lines/{accn}.json`<br>（2872ファイル） | 申告ごとの貸借対照表の行（借入金・短期投資・優先株・のれん・無形資産・非支配持分、独自タグを含む）。Layer3の欠けの補いとTANUKIの純有利子負債の補いで使う（bs_lines.py） | `bs_lines.py:save_record` | 30・テスト14 | index.html（経由）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・HypeCore（TANUKI のtiming・判定の入力）・保有銘柄の監視（TANUKI TAIL） | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/cf_lines/{accn}.json`<br>（2872ファイル） | 申告ごとのCF計算書の投資CFの区分の行（2021年以降の10-K・10-Q。CapExの欠けの規則・独自タグの行で使う、cf_lines.py） | `cf_lines.py:save_record` | 30・テスト11 | index.html（経由）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・HypeCore（TANUKI のtiming・判定の入力）・保有銘柄の監視（TANUKI TAIL） | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/cf_op/{accn}.json`<br>（2822ファイル） | 申告ごとの営業CFの区分のうち預り金・保険準備金の行と、残高の手がかりの値（FCF の点から除く・印を付ける、custody_money.py） | `custody_money.py:fetch_new_filings` | 3・テスト2 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/company_facts.json`<br>（124ファイル） | SECから取った、その銘柄の全XBRLの申告の生データ | `fetcher.py:SECFetcher.fetch_company_facts` | 38・テスト33 | index.html（経由）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・HypeCore（TANUKI のtiming・判定の入力）・保有銘柄の監視（TANUKI TAIL） | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/submissions.json`<br>（124ファイル） | SECから取った、その銘柄の提出書類の一覧（提出日・対象期末） | `fetcher.py:SECFetcher.fetch_submissions` | 15・テスト12 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/data/{T}/submissions_legacy_{CIK}.json`<br>（5ファイル） | 社名・CIKが変わった銘柄の、旧CIKの提出書類の一覧 | `fetcher.py:SECFetcher._fetch_legacy_submissions` | 3 | value-monitor/universe_screen/index.html（経由） | — | — | 残す（2026-10-20。fetcher.py の _fetch_legacy_submissions が旧CIKの取得の24時間キャッシュと、取得に失敗したときの代わりとして読む） |
| 2件以上 | `common/sec_data/data/{T}/{kind}_{key}.json`<br>（4035ファイル） |  | `layer3_files.py:write_ticker` | 47・テスト51 | index.html（経由）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・HypeCore（TANUKI のtiming・判定の入力）・保有銘柄の監視（TANUKI TAIL） | AS-IS-013・AS-IS-019・AS-IS-033・AS-IS-046・AS-IS-047・AS-IS-056・AS-IS-071・AS-IS-300・AS-IS-334・AS-IS-388・AS-IS-390・AS-IS-391・AS-IS-469・AS-IS-481 | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/dimension_aggregate_registry.json`<br>（1ファイル） | セグメント等の内訳タグを合計して使う銘柄・項目の登録簿 | `dimension_aggregate_fetcher.py:_save_dimension_aggregate_registry` | 2・テスト1（1） | — | — | — | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/normalized/{T}_quarterly_normalized.json`<br>（124ファイル） | 四半期の財務を項目ごとの時系列に並べ直し、Q4の逆算を足したもの | `normalizer.py:save_normalized` | 11・テスト23 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（直接）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | AS-IS-071・AS-IS-093・AS-IS-096 | 残す（2026-10-20） |
| 2件以上 | `common/sec_data/ttm/{T}_ttm_series.json`<br>（124ファイル） | 直近4四半期の合計（TTM）の時系列 | `ttm_calculator.py:save_ttm_series` | 10・テスト15（3） | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | AS-IS-046 | 残す（2026-10-20） |
| 2件以上 | `config/cik_lookup.csv`<br>（1ファイル） | 登録銘柄の一覧（CIK・状態・各システムに載せるかの印）。新規登録の検証で状態を書き換える | `registration_validator.py:promote_ticker_status` | 32・テスト20 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/adjusted_eps_analyzer/tickers.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・保有銘柄の監視（TANUKI TAIL） | AS-IS-264・AS-IS-273 | 残す（2026-10-20） |
| 2件以上 | `docs/common/sec_data/rotce/_summary.json`<br>（1ファイル） | ROTCEの全銘柄のまとめ | `rotce.py:build_all` | 2 | value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/tanuki_score/index.html（直接） | — | — | 残す（2026-10-20） |
| 2件以上 | `docs/common/sec_data/rotce/{T}.json`<br>（124ファイル） | 銘柄ごとのROTCE（有形自己資本利益率）の計算結果 | `rotce.py:build_all` | 6・テスト5 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（直接）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由）<br>value-monitor/universe_screen/index.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION） | — | 残す（2026-10-20） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|
| `${GITHUB_STEP_SUMMARY}` | GitHub Actionsの実行の画面に出す要約（人が見る） | `audit.py:main`<br>`rollback_failed.py:main`<br>`update.py:_finalize` | .github/workflows/SEC_Data_Audit.yml<br>.github/workflows/SEC_Data_Update.yml |

## 読み手の内訳

### `common/sec_data/data/_cik_cache.json`（1件）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 83・84・100（経由 `common/sec_data/fetcher.py::SECFetcher._load_cik_cache`）

### `common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`（1件）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `cik`(1)・`entityName`(0)・`facts`(1)
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 252・489（経由 `common/sec_data/fetcher.py::SECFetcher._read_json_or_none`）

### `{T}/instance_facts.json`（1件）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- Python・保存済みファイル: `common/sec_data/instance_reader.py` 行 228・241
- テスト・その場で計算: `tests/test_eps_cik_history_merge.py` 行 101（経由 `common/sec_data/fetcher.py::SECFetcher._merge_us_gaap_facts`）

### `${RUNNER_TEMP}/sec_update_result.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- Python・その場で計算: `common/sec_data/fetcher.py` 行 581（経由 `common/sec_data/fetcher.py::SECFetcher`）
- Python・その場で計算: `common/sec_data/freshness.py` 行 135・160（経由 `common/sec_data/freshness.py::utc_now_iso`）
- Python・保存済みファイル: `common/sec_data/rollback_failed.py` 行 29
- Python・保存済みファイル: `common/sec_data/update_notify.py` 行 38・84・98（経由 `common/sec_data/update_notify.py::load_result`）
- テスト・その場で計算: `tests/test_sec_freshness.py` 行 83（経由 `common/sec_data/fetcher.py::SECFetcher`）

### `common/sec_data/data/_freshness.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `counts`(4)・`generated_at`(5)・`tickers`(6)
- Python・保存済みファイル: `common/sec_data/freshness.py` 行 19・147
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1751・3516・3594（経由 `common/sec_data/freshness.py::load`）
- Python・保存済みファイル: `common/system_health.py` 行 908・1593・1716（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_health_history.py` 行 210（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 396・407・428・433・439・445・454・457・460・480・483・505 ほか3（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_sec_update_ticker_failure.py` 行 234・249・266・296・302・308・313（経由 `common/sec_data/freshness.py::load`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/sec_data/freshness.py::load`）

### `common/sec_data/data/_source_watch.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `cik`(4)・`cik_checked_at`(1)・`generated_at`(3)・`tags`(2)・`updated_at`(1)
- Python・保存済みファイル: `common/external_watch.py` 行 47（経由 `common/sec_data/source_watch.py::load`）
- Python・保存済みファイル: `common/sec_data/source_watch.py` 行 27・172・179（経由 `common/sec_data/source_watch.py::load`）
- Python・保存済みファイル: `common/system_health.py` 行 1125（経由 `common/sec_data/source_watch.py::load`）
- テスト・保存済みファイル: `tests/test_external_watch.py` 行 39・41（経由 `common/sec_data/source_watch.py::load`）
- テスト・保存済みファイル: `tests/test_sector_master.py` 行 106（経由 `common/sec_data/source_watch.py::load`）
- テスト・保存済みファイル: `tests/test_source_watch_tags.py` 行 54・56（経由 `common/sec_data/source_watch.py::load`）

### `common/sec_data/data/{T}/bs_lines/{accn}.json`（2件以上）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accn`(20)・`concepts`(6)・`filed`(24)・`form`(23)・`lines`(8)・`reason`(16)・`role`(4)・`source_files`(2)・`status`(20)
- Python・保存済みファイル: `common/multiples.py` 行 399（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/profitability.py` 行 595（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/basis_generation.py` 行 85（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/basis_mix.py` 行 225（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/bs_lines.py` 行 214・241・344・410・439・470（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/cf_lines.py` 行 380（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/layer3_builder.py` 行 2132・2134（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/layer3_files.py` 行 111（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/reader.py` 行 56・143・638・665（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1074（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/revenue_tag_conflict_check.py` 行 77（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/roic.py` 行 47・75・123・182（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 425（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 218・293・391（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/val_guard.py` 行 213（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `common/stage_v2.py` 行 327（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 545（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 286・1614（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 138（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/xbrl_segment_fetcher.py` 行 403（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 147・329・381（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/extract_key_facts.py` 行 386（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 407（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 271（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_trend_calculator.py` 行 388（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 121・147（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py` 行 214（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 1077（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 490・3661（経由 `common/sec_data/bs_lines.py::load_records`）
- Python・保存済みファイル: `tools/sim/regen_derived.py` 行 33（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_bs_lines.py` 行 84・98・99・105・109・115・135・140・150・161（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_cf_lines.py` 行 262・267（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_conditional_tags_and_stale_latest.py` 行 56・95（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_da_scope_rules.py` 行 139（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_da_tag_rules.py` 行 71（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_financial_judgment_master.py` 行 71・73（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_layer3_capital_allocation.py` 行 82（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_layer3_stage7e.py` 行 39（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_layer3_val_guard_stage1.py` 行 109・117（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 1978・1991・2012・2031・2058・2074・2087（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_roic_shared_module.py` 行 143・161・162・181・188・191（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_runway_cash_unify.py` 行 149・158（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_sec_retag_reconcile.py` 行 41（経由 `common/sec_data/bs_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_source_watch_tags.py` 行 87（経由 `common/sec_data/bs_lines.py::load_records`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/data/{T}/cf_lines/{accn}.json`（2件以上）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accn`(18)・`filed`(23)・`form`(22)・`lines`(8)・`reason`(13)・`role`(2)・`source_files`(1)・`status`(17)
- Python・保存済みファイル: `common/multiples.py` 行 399（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/profitability.py` 行 595（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/basis_generation.py` 行 85（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/basis_mix.py` 行 225（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/cf_lines.py` 行 269・380・525・567（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/custody_money.py` 行 342（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/layer3_builder.py` 行 760・777・864・2127（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/layer3_files.py` 行 111（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/premise_marks.py` 行 69・114・160（経由 `common/sec_data/premise_marks.py::loan_net_increase`）
- Python・保存済みファイル: `common/sec_data/reader.py` 行 56・143（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/revenue_tag_conflict_check.py` 行 77（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/roic.py` 行 47（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 425（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 218・293・391（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/sec_data/val_guard.py` 行 213（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `common/stage_v2.py` 行 327（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 545（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 286・1614（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 138（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/tail/xbrl_segment_fetcher.py` 行 403（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 147・329・381（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/extract_key_facts.py` 行 386（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 407（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 271（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_trend_calculator.py` 行 388（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 147（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py` 行 214（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 764（経由 `common/sec_data/cf_lines.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 490・515・1339（経由 `common/sec_data/cf_lines.py::load_records`、`common/sec_data/premise_marks.py::loan_net_increase`）
- Python・保存済みファイル: `tools/sim/regen_derived.py` 行 33（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_cf_lines.py` 行 108・161・174・189・201・218・230・240・241・262・265・281 ほか5（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_conditional_tags_and_stale_latest.py` 行 56・95（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_custody_money.py` 行 74・80・85・92・97・102（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_da_scope_rules.py` 行 113・114・115・122・139（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_da_tag_rules.py` 行 71（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_layer3_capital_allocation.py` 行 82（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_layer3_stage7e.py` 行 39（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_premise_marks.py` 行 53・61・62・66・71・75・79・82・83・86・87・88 ほか6（経由 `common/sec_data/premise_marks.py::loan_net_increase`、`tests/test_premise_marks.py::_cf`）
- テスト・保存済みファイル: `tests/test_sec_retag_reconcile.py` 行 41（経由 `common/sec_data/cf_lines.py::load_records`）
- テスト・保存済みファイル: `tests/test_source_watch_tags.py` 行 87（経由 `common/sec_data/cf_lines.py::load_records`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/data/{T}/cf_op/{accn}.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accn`(2)・`balances`(2)・`filed`(2)・`form`(3)・`lines`(2)・`periods`(3)・`reason`(3)・`status`(3)
- Python・保存済みファイル: `common/sec_data/custody_money.py` 行 152・341（経由 `common/sec_data/custody_money.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 764（経由 `common/sec_data/custody_money.py::load_records`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 515（経由 `common/sec_data/custody_money.py::load_records`）
- テスト・保存済みファイル: `tests/test_custody_money.py` 行 74・80・85・92・97・102（経由 `common/sec_data/custody_money.py::load_records`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/custody_money.py::load_records`）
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

### `common/sec_data/data/{T}/company_facts.json`（2件以上）
- 起動元: .github/workflows/Market_Data_Weekly_Update.yml・.github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `cik`(7)・`entityName`(3)・`facts`(27)
- Python・保存済みファイル: `common/multiples.py` 行 376・389・399・433・459（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/profitability.py` 行 595・603（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/audit.py` 行 157・160・227・382・491（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `common/sec_data/basis_generation.py` 行 85（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/basis_mix.py` 行 225（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/bs_identity.py` 行 390・412（経由 `common/sec_data/bs_identity.py::violations_for_ticker`）
- Python・保存済みファイル: `common/sec_data/bs_lines.py` 行 208・211・470（経由 `common/sec_data/bs_lines.py::backfill_ticker`）
- Python・保存済みファイル: `common/sec_data/disc_ops_ocf.py` 行 205・212・213（経由 `common/sec_data/disc_ops_ocf.py::_company_facts`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 527・531
- Python・保存済みファイル: `common/sec_data/fye_change_candidate_scan.py` 行 100・149・166（経由 `common/sec_data/fetcher.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/layer3_builder.py` 行 221・225・1946・1966（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/layer3_files.py` 行 111・359・363・390・406（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/layer3_files.py::build_ticker`）
- Python・保存済みファイル: `common/sec_data/reader.py` 行 56・143・479・766（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`）
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 392・481・650・664・666（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 373・1074・1334・1340・1453・1456・1698・1866・1988・2508・2527・2529 ほか7（経由 `common/sec_data/bs_identity.py::violations_for_ticker`、`common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts` ほか）
- Python・保存済みファイル: `common/sec_data/revenue_tag_conflict_check.py` 行 77・82・118・157・195・207（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/roic.py` 行 47・79（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 425・431・705・745（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 61・149・204・236・243・282・293・391・521・524（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/layer3_files.py::build_ticker`）
- Python・保存済みファイル: `common/sec_data/val_guard.py` 行 213（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/stage_v2.py` 行 327（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/system_health.py` 行 90・803・1580・1591・1716（経由 `common/sec_data/audit.py::audit_ticker`、`common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 182・545・715・773・814（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 286・1614・1625・1832（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 138・208（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/xbrl_segment_fetcher.py` 行 403・533（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 145・147・154・194・321・330・381（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/extract_key_facts.py` 行 386・753（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 407・823（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 271・555（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/analyzer.py` 行 481（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_trend_calculator.py` 行 388（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 121・147・150・214・267（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py` 行 214・258・309・368（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 721・730・822・848・1077（経由 `common/sec_data/disc_ops_ocf.py::load`、`common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 490・515・1329・3258・3281・3407・3621・3762（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`）
- Python・保存済みファイル: `tools/sim/regen_derived.py` 行 27・33・48・49（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 183（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 66・71・78（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_basis_generation.py` 行 198（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_basis_mix.py` 行 98（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::check_ticker`）
- テスト・保存済みファイル: `tests/test_close_missing_price.py` 行 206・211・216（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_common_path_guard.py` 行 136・139・151・152（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_conditional_tags_and_stale_latest.py` 行 56・75・86・92・95・102・112・163（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_da_scope_rules.py` 行 136・139・152・156・160（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`tests/test_da_scope_rules.py::_annual`）
- テスト・保存済みファイル: `tests/test_da_tag_rules.py` 行 71・81・100（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`tests/test_da_tag_rules.py::_cumulative_dda`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_disc_ops_ocf.py` 行 131・134・144・159（経由 `tests/test_disc_ops_ocf.py::_real`）
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_eps_layer3_net_income.py` 行 13・19・27（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_financial_judgment_master.py` 行 71・73（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_layer3_capital_allocation.py` 行 82・90・102・107（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_layer3_files.py` 行 116・118・121・127（経由 `common/sec_data/layer3_files.py::build_ticker`）
- テスト・保存済みファイル: `tests/test_layer3_stage7e.py` 行 39・60・64・72・73・81・82（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 1978・1991・2012・2031・2058・2074・2087（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::check_ticker`）
- テスト・保存済みファイル: `tests/test_retention_anchor.py` 行 146
- テスト・保存済みファイル: `tests/test_retention_and_fcf_points.py` 行 96（経由 `common/sec_data/layer3_files.py::build_ticker`）
- テスト・保存済みファイル: `tests/test_rotce.py` 行 64・70・81・94・96・101・110・119・130・138・145・153 ほか20（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_runway_cash_unify.py` 行 149・158・169・170・172（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_runway_ttm.py` 行 26・34・37・42・48・56（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 120・148・160・173・185・198・212・224・240・252・264・332 ほか2（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_sec_retag_reconcile.py` 行 41・100・109・121・126・132（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_sec_update_ticker_failure.py` 行 95・230・243・247・258・264・270・274（経由 `common/sec_data/fetcher.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 34・41・44（経由 `tests/test_shallow_screen.py::_fake_repo`）
- テスト・保存済みファイル: `tests/test_share_count_outlier_check.py` 行 40・46・53・62・69・74（経由 `common/sec_data/report_consistency_check.py::_check_share_count_outliers`）
- テスト・保存済みファイル: `tests/test_source_watch_tags.py` 行 87（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_system_health_ticker_audit.py` 行 71・80・88・96・106・114・120・133・141・154・165・174 ほか6（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_tail_review_period_filter.py` 行 77・86・94（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/data/{T}/submissions.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accn_to_filingdate`(4)・`accn_to_reportdate`(8)・`cik`(6)・`entity_name`(4)・`former_names`(2)・`legacy_ciks_merged`(2)・`sic`(5)・`sic_description`(4)・`ticker`(17)
- Python・保存済みファイル: `common/dilution.py` 行 51
- Python・保存済みファイル: `common/external_watch.py` 行 54（経由 `common/sector_master.py::_load_json`）
- Python・保存済みファイル: `common/profitability.py` 行 617・678（経由 `common/sector_master.py::_load_json`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 547・551・569・573
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 418・571・724・2512・2518・3076・3298・3594（経由 `common/sec_data/fetcher.py::load_submissions`）
- Python・保存済みファイル: `common/sector_master.py` 行 190・206・207・233・247・257・280・291・309・330・341・350 ほか3（経由 `common/sector_master.py::_load_json`、`common/sector_master.py::build_entry`）
- Python・保存済みファイル: `common/stage_v2.py` 行 335・355（経由 `common/sector_master.py::_load_json`）
- Python・保存済みファイル: `common/system_health.py` 行 1310・1607・1716（経由 `common/system_health.py::_check_t`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 248・321・330・381（経由 `common/dilution.py::first_report_end`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 684・1036（経由 `common/sector_master.py::build_entry`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/sector_classifier_v2.py` 行 34・37（経由 `common/sector_master.py::_load_json`、`common/sector_master.py::build_entry`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_as_of.py` 行 64・83（経由 `common/sec_data/fetcher.py::load_submissions`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 177（経由 `common/sec_data/fetcher.py::load_submissions`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/residual_income.py` 行 48（経由 `common/sector_master.py::_load_json`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 578・1096・1181・1242・3295（経由 `common/dilution.py::first_report_end`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 40・89（経由 `common/sec_data/fetcher.py::load_submissions`）
- テスト・保存済みファイル: `tests/test_dilution.py` 行 164・165（経由 `common/dilution.py::first_report_end`）
- テスト・保存済みファイル: `tests/test_eps_sector_classifier_master.py` 行 32・33・34・35・36・37・43・45・54（経由 `common/sector_master.py::build_entry`）
- テスト・保存済みファイル: `tests/test_filing_text.py` 行 100・105（経由 `common/system_health.py::_check_t`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 461・500・522・2227・2244・2287・2314・2344・2367・2379・2392・2403 ほか12（経由 `common/dilution.py::first_report_end`）
- テスト・保存済みファイル: `tests/test_profitability.py` 行 173・175・177（経由 `common/sector_master.py::_load_json`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/fetcher.py::load_submissions`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_t`）
- テスト・保存済みファイル: `tests/test_sector_master.py` 行 49・68・69・70・76・82・85・86・89・90・96・134 ほか4（経由 `common/sector_master.py::_load_json`、`common/sector_master.py::build_entry`）
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131・134・143（経由 `common/dilution.py::first_report_end`）
- テスト・保存済みファイル: `tests/test_stonks_silo_financial_as_of.py` 行 68・72・73・75（経由 `common/sec_data/fetcher.py::load_submissions`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/system_health.py::_check_t`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sector_master.py → docs/common/sector_class.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/stonks_silo/pipeline.py → docs/value-monitor/stonks-silo/data/results.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/data/{T}/submissions_legacy_{CIK}.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accn_to_filingdate`(2)・`accn_to_reportdate`(2)・`cik`(3)・`ticker`(3)
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 182・245・252・584（経由 `common/sec_data/fetcher.py::SECFetcher._read_json_or_none`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 122（経由 `common/sec_data/fetcher.py::SECFetcher._read_json_or_none`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 315（経由 `common/sec_data/fetcher.py::SECFetcher._read_json_or_none`）
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/data/{T}/{kind}_{key}.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `0000046619-25-000082`(0)・`0000046619-26-000005`(0)・`0000046619-26-000016`(0)・`0000046619-26-000020`(0)・`0000046619-26-000025`(0)・`0000088941-26-000034`(0)・`0000950170-25-114605`(0)・`0001031308-26-000007`(0)・`0001031308-26-000017`(0)・`0001031308-26-000023`(0)・`0001031308-26-000034`(0)・`0001045810-26-000101`(0)・`0001104659-26-135657`(0)・`0001193125-26-067540`(0)・`0001193125-26-068598`(0)・`0001193125-26-199156`(0)・`0001193125-26-216950`(0)・`0001193125-26-333902`(0)・`0001193125-26-342550`(0)・`0001193125-26-453696`(0)・`0001193125-26-453759`(0)・`0001193125-26-458517`(0)・`0001193125-26-492197`(0)・`0001321655-26-000011`(0)・`0001321655-26-000028`(0)・`0001321655-26-000041`(0)・`0001321655-26-000048`(0)・`0001327811-26-000014`(0)・`0001327811-26-000026`(0)・`0001327811-26-000044`(0)・`0001327811-26-000058`(0)・`0001403161-26-000045`(0)・`0001403161-26-000079`(0)・`0001403161-26-000104`(0)・`0001403161-26-000134`(0)・`0001477333-26-000016`(0)・`0001477333-26-000038`(0)・`0001477333-26-000054`(0)・`0001477333-26-000061`(0)・`0001535527-26-000010`(0) ほか120
- Python・保存済みファイル: `common/multiples.py` 行 376・389・399・433・459（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/profitability.py` 行 595・603（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/registration/register_ticker.py` 行 230・247・250・453・505・516（経由 `common/registration/register_ticker.py::_segment_review_path`、`common/registration/register_ticker.py::step3_5_segment_config_gate`）
- Python・保存済みファイル: `common/screening/dcf_validity_checker.py` 行 68・81・82・168・205・228・256・366・369・370・371・372 ほか2（経由 `common/screening/dcf_validity_checker.py::_load_annual`、`common/screening/dcf_validity_checker.py::_load_json`）
- Python・保存済みファイル: `common/sec_data/audit.py` 行 157・160・227・382・491（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `common/sec_data/basis_generation.py` 行 85（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/basis_mix.py` 行 225（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/bs_identity.py` 行 390・412（経由 `common/sec_data/bs_identity.py::violations_for_ticker`）
- Python・保存済みファイル: `common/sec_data/bs_lines.py` 行 208・211・470（経由 `common/sec_data/bs_lines.py::backfill_ticker`）
- Python・保存済みファイル: `common/sec_data/disc_ops_ocf.py` 行 205・212・213（経由 `common/sec_data/disc_ops_ocf.py::_company_facts`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 147・154・182・220・226・245・252・331・486・489・527・531 ほか1（経由 `common/sec_data/fetcher.py::SECFetcher._fetch_legacy_company_facts`、`common/sec_data/fetcher.py::SECFetcher._fetch_legacy_submissions`、`common/sec_data/fetcher.py::SECFetcher._read_json_or_none` ほか）
- Python・保存済みファイル: `common/sec_data/fye_change_candidate_scan.py` 行 100・149・166（経由 `common/sec_data/fetcher.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/layer3_builder.py` 行 221・225・1946・1966（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/layer3_files.py` 行 111・359・363（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/reader.py` 行 56・143・211・235・236・244・253・284・306・332・348・353 ほか11（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`、`common/sec_data/reader.py::SECReader._load_json`）
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 392・481・650・664・666（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 373・379・384・562・564・636・717・719・977・1067・1074・1235 ほか36（経由 `common/screening/dcf_validity_checker.py::_load_annual`、`common/sec_data/bs_identity.py::violations_for_ticker`、`common/sec_data/fetcher.py::load_company_facts` ほか）
- Python・保存済みファイル: `common/sec_data/revenue_tag_conflict_check.py` 行 77・82・118・157・195・207（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/roic.py` 行 47・79・107・182（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/roic.py::invested_capital_parts`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 425・431・705・745（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 61・63・122・149・204・206・243・282・293・391・521・524（経由 `common/sec_data/fetcher.py::SECFetcher._fetch_legacy_submissions`、`common/sec_data/fetcher.py::SECFetcher.fetch_company_facts`、`common/sec_data/fetcher.py::load_company_facts` ほか）
- Python・保存済みファイル: `common/sec_data/val_guard.py` 行 213（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/segment_growth.py` 行 49・152（経由 `common/segment_growth.py::annual_revenues`）
- Python・保存済みファイル: `common/stage_v2.py` 行 327（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `common/system_health.py` 行 90・803・1580・1591・1716（経由 `common/sec_data/audit.py::audit_ticker`、`common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 182・545・715・773・814（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 286・1614・1625・1832（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 138・208（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/tail/xbrl_segment_fetcher.py` 行 403・533（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 145・147・154・194・315・321・330・381・430（経由 `common/sec_data/fetcher.py::SECFetcher.fetch_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/execution_metrics.py` 行 85・123（経由 `common/sec_data/roic.py::invested_capital_parts`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/extract_key_facts.py` 行 386・753（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 407・823（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/hypecore/hypecore.py` 行 271・555（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/analyzer.py` 行 481（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/fetcher.py` 行 56・278（経由 `src/value/stonks_silo/fetcher.py::load_annual_data`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_as_of.py` 行 52・54・83（経由 `src/value/stonks_silo/financial_as_of.py::scoring_fy_end`）
- Python・保存済みファイル: `src/value/stonks_silo/financial_trend_calculator.py` 行 388（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 114・121・147・150・177・214・267（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`、`src/value/stonks_silo/fetcher.py::load_annual_data` ほか）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/adjustments.py` 行 1391
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py` 行 214・258・309・368（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `src/value/tanuki_valuation/core_calculator.py` 行 338・450・1077（経由 `common/sec_data/reader.py::SECReader._load_json`、`src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 671・690・693・697・701・721・730・822・848・863・1077（経由 `common/sec_data/disc_ops_ocf.py::load`、`common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease` ほか）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 490・515・533・539・542・578・1096・1109・1110・1159・1181・1230 ほか17（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`common/sec_data/reader.py::SECReader._finance_lease`、`common/sec_data/roic.py::invested_capital_parts` ほか）
- Python・保存済みファイル: `src/value/tanuki_valuation/segment_config.py` 行 173・238（経由 `common/segment_growth.py::annual_revenues`）
- Python・保存済みファイル: `tools/sim/regen_derived.py` 行 27・33・48・49（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 183（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 66・71・78（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_basis_generation.py` 行 198（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_basis_mix.py` 行 98（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 40・89（経由 `common/sec_data/report_consistency_check.py::_check_operating_income_reconstruction_scope`、`common/sec_data/report_consistency_check.py::_check_revenue_net_income_reconciliation`）
- テスト・保存済みファイル: `tests/test_close_missing_price.py` 行 206・211・216（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_common_path_guard.py` 行 136・139・151・152（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_conditional_tags_and_stale_latest.py` 行 56・75・86・92・95・102・112・163（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_core_calculator_rf_reference.py` 行 23・27・28・41（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_core_calculator_v0_note.py` 行 47・54・63・72（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_da_scope_rules.py` 行 136・139・152・156・160（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`tests/test_da_scope_rules.py::_annual`）
- テスト・保存済みファイル: `tests/test_da_tag_rules.py` 行 71・81・100（経由 `common/sec_data/layer3_builder.py::load_company_facts`、`tests/test_da_tag_rules.py::_cumulative_dda`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_dcf_validity_checker.py` 行 46・64・77・86・95・107・118・128・133・143・155・165（経由 `common/screening/dcf_validity_checker.py::_load_annual`、`common/screening/dcf_validity_checker.py::_load_json`）
- テスト・保存済みファイル: `tests/test_disc_ops_ocf.py` 行 131・134・144・159（経由 `tests/test_disc_ops_ocf.py::_real`）
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_eps_layer3_net_income.py` 行 13・19・27（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_execution_metrics.py` 行 78・84・96・98・102（経由 `common/sec_data/roic.py::invested_capital_parts`）
- テスト・保存済みファイル: `tests/test_fcf_definition_single_source.py` 行 159
- テスト・保存済みファイル: `tests/test_financial_judgment_master.py` 行 71・73（経由 `common/sec_data/reader.py::SECReader._finance_lease`）
- テスト・保存済みファイル: `tests/test_gate2_phase3b1_reader_integration.py` 行 123・133（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 39・64・75・92（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_layer3_capital_allocation.py` 行 82・90・102・107（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_layer3_files.py` 行 116・118・121・127（経由 `common/sec_data/report_consistency_check.py::_check_files_reproducible`）
- テスト・保存済みファイル: `tests/test_layer3_stage7e.py` 行 39・60・64・72・73・81・82（経由 `common/sec_data/fetcher.py::load_company_facts`、`common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 57
- テスト・保存済みファイル: `tests/test_phase2_cap.py` 行 36・42（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 450・461・479・489・500・513・522・1916・1978・1991・2012・2031 ほか34（経由 `common/sec_data/reader.py::SECReader._finance_lease`、`common/sec_data/reader.py::SECReader._load_json`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_extra_data` ほか）
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 55・63・74（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_reader_fcf_list_with_dates.py` 行 22・37・44（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_reference_check.py` 行 23・26
- テスト・保存済みファイル: `tests/test_register_ticker_preflight.py` 行 68・90・106・124・141（経由 `common/registration/register_ticker.py::step3_5_segment_config_gate`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83・151（経由 `common/registration/register_ticker.py::step3_5_segment_config_gate`、`common/sec_data/report_consistency_check.py::_check_operating_income_reconstruction_scope`）
- テスト・保存済みファイル: `tests/test_retention_anchor.py` 行 146
- テスト・保存済みファイル: `tests/test_reverse_growth.py` 行 43・50・103・107（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_roic_shared_module.py` 行 40・50・56・65・79・87・96・106・117・131・143・153 ほか10（経由 `common/sec_data/roic.py::invested_capital_parts`）
- テスト・保存済みファイル: `tests/test_rotce.py` 行 64・70・81・94・96・101・110・119・130・138・145・153 ほか20（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_runway_cash_unify.py` 行 149・158・169・170・172（経由 `common/sec_data/reader.py::SECReader._finance_lease`、`common/sec_data/report_consistency_check.py::_read_latest_annual_bs`）
- テスト・保存済みファイル: `tests/test_runway_ttm.py` 行 26・34・37・42・48・56（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 120・121・148・160・173・185・198・212・224・240・252・264 ほか8（経由 `common/sec_data/fetcher.py::SECFetcher._fetch_legacy_submissions`、`common/sec_data/fetcher.py::SECFetcher.fetch_company_facts`、`common/sec_data/fetcher.py::load_company_facts` ほか）
- テスト・保存済みファイル: `tests/test_sec_retag_reconcile.py` 行 41・100・109・121・126・132（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_sec_update_ticker_failure.py` 行 95・230・231・243・246・247・248・258・261・264・270・274（経由 `common/sec_data/fetcher.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_segment_growth.py` 行 76・77・79・81（経由 `common/segment_growth.py::annual_revenues`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 61・66（経由 `src/value/tanuki_valuation/calculator/adjustments.py::capitalize_rd`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 34・41・44・67（経由 `common/sec_data/fetcher.py::SECFetcher.fetch_company_facts`、`tests/test_shallow_screen.py::_fake_repo`）
- テスト・保存済みファイル: `tests/test_share_count_outlier_check.py` 行 40・46・53・62・69・74（経由 `common/sec_data/report_consistency_check.py::_check_share_count_outliers`）
- テスト・保存済みファイル: `tests/test_source_watch_tags.py` 行 87（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131・134・143（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_extra_data`）
- テスト・保存済みファイル: `tests/test_stonks_silo_financial_as_of.py` 行 68・72・73・75（経由 `src/value/stonks_silo/financial_as_of.py::scoring_fy_end`）
- テスト・保存済みファイル: `tests/test_system_health_ticker_audit.py` 行 71・80・88・96・106・114・120・133・141・154・165・174 ほか6（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_tail_review_period_filter.py` 行 77・86・94（経由 `common/sec_data/layer3_builder.py::load_company_facts`）
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/portfolio/index.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/tickers.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/hypecore/hypecore.py → docs/value-monitor/hypecore/data/{T}_poc.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/dimension_aggregate_registry.json`（2件以上）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `0000813672-26-000016|2025-01-01~2025-12-31`(0)・`0000896878-25-000035|2024-08-01~2025-07-31`(0)・`0001144879-25-000021|2025-05-31`(0)・`0001193125-09-239249|2008-09-30`(0)・`0001193125-21-060650|2019-12-31`(0)・`0001213900-20-008037|2019-12-31`(0)・`0001341766-26-000024|2025-12-31`(0)・`0001579091-24-000027|2023-12-31`(0)・`0001579091-25-000015|2024-12-31`(0)・`0001579091-26-000018|2025-12-31`(0)
- Python・その場で計算: `common/sec_data/bs_identity.py` 行 210（経由 `common/sec_data/dimension_aggregate_fetcher.py::load_dimension_aggregate_registry`）
- Python・保存済みファイル: `common/sec_data/bs_identity.py` 行 210・324・400・401（経由 `common/sec_data/dimension_aggregate_fetcher.py::load_dimension_aggregate_registry`）
- Python・保存済みファイル: `common/sec_data/dimension_aggregate_fetcher.py` 行 73・92・402・434（経由 `common/sec_data/dimension_aggregate_fetcher.py::load_dimension_aggregate_registry`）
- テスト・保存済みファイル: `tests/test_layer3_files.py` 行 146・151・157（経由 `common/sec_data/dimension_aggregate_fetcher.py::load_dimension_aggregate_registry`）

### `common/sec_data/normalized/{T}_quarterly_normalized.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `basis_mix`(6)・`fields`(20)・`generated_at`(5)・`ticker`(19)
- Python・保存済みファイル: `common/earnings_pending.py` 行 63・65・128（経由 `common/earnings_pending.py::layer3_latest_period_end`）
- Python・保存済みファイル: `common/sec_data/reader.py` 行 211・236・244・253・284・306・332・348・353・371・373・399 ほか8（経由 `common/sec_data/reader.py::SECReader._load_json`、`common/sec_data/reader.py::SECReader.get_rpo_series`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 831・834・1074・1711・2526・3298・3476・3594（経由 `common/sec_data/reader.py::SECReader._load_json`、`common/sec_data/report_consistency_check.py::_check_basis_mix`、`common/sec_data/report_consistency_check.py::_check_ttm_parser_layer3_reconciliation`）
- Python・保存済みファイル: `common/sec_data/rollback_failed.py` 行 44・56・94・111（経由 `common/sec_data/rollback_failed.py::ticker_paths`）
- Python・保存済みファイル: `src/market/rates/credit_single.py` 行 77・198・201・260・265・267・281・288（経由 `src/market/rates/credit_single.py::_load`、`src/market/rates/credit_single.py::build`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 72・365・392・430・438（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 121（経由 `common/sec_data/reader.py::SECReader._load_json`）
- Python・保存済みファイル: `src/value/tanuki_valuation/core_calculator.py` 行 450・1077（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 671・690・693・697・701・863・1077（経由 `common/sec_data/reader.py::SECReader._load_json`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 515・542・578・1096・1159・1181・1230・1242・1254・3489（経由 `common/earnings_pending.py::layer3_latest_period_end`、`common/sec_data/reader.py::SECReader._load_json`、`common/sec_data/reader.py::SECReader.get_rpo_context`）
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 407
- テスト・その場で計算: `tests/test_capex_sign.py` 行 54（経由 `common/sec_data/quarterly.py::build_raw_table`）
- テスト・その場で計算: `tests/test_fcf_definition_single_source.py` 行 177（経由 `common/sec_data/normalizer.py::normalize`）
- テスト・その場で計算: `tests/test_ltdebt_priority_reversal.py` 行 78・99（経由 `common/sec_data/quarterly.py::build_raw_table`）
- テスト・その場で計算: `tests/test_normalized_selection_window.py` 行 45（経由 `common/sec_data/quarterly.py::build_raw_table`）
- テスト・その場で計算: `tests/test_normalizer.py` 行 204（経由 `common/sec_data/normalizer.py::normalize`）
- テスト・その場で計算: `tests/test_retention_anchor.py` 行 78・99・117（経由 `common/sec_data/quarterly.py::build_raw_table`）
- テスト・その場で計算: `tests/test_tag_fallback_selection.py` 行 152・184・215（経由 `common/sec_data/quarterly.py::build_raw_table`）
- テスト・保存済みファイル: `tests/test_basis_mix.py` 行 117・120・125（経由 `common/sec_data/report_consistency_check.py::_check_basis_mix`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_basis_mix`）
- テスト・保存済みファイル: `tests/test_check47_contiguous_window.py` 行 49・55・59・63（経由 `common/sec_data/report_consistency_check.py::_check_ttm_parser_layer3_reconciliation`）
- テスト・保存済みファイル: `tests/test_core_calculator_rf_reference.py` 行 23・27・28・41（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_core_calculator_v0_note.py` 行 47・54・63・72（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_credit_single.py` 行 95（経由 `src/market/rates/credit_single.py::_load`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_earnings_pending.py` 行 43・68（経由 `common/earnings_pending.py::layer3_latest_period_end`）
- テスト・保存済みファイル: `tests/test_fcf_definition_single_source.py` 行 168
- テスト・保存済みファイル: `tests/test_financial_judgment_master.py` 行 71・73（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_gate2_phase3b1_reader_integration.py` 行 123・133（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_iv_move_pipeline.py` 行 39・64・75・92（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_phase2_cap.py` 行 36・42（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 461・500・522・1916・1978・1991・2012・2031・2058・2074・2087・2227 ほか21（経由 `common/earnings_pending.py::layer3_latest_period_end`、`common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_policy_a_floor_end_to_end.py` 行 55・63・74（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_reader_fcf_list_with_dates.py` 行 22・37・44（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_basis_mix`）
- テスト・保存済みファイル: `tests/test_reverse_growth.py` 行 43・50・103・107（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_runway_cash_unify.py` 行 149・158（経由 `common/sec_data/reader.py::SECReader._load_json`）
- テスト・保存済みファイル: `tests/test_sec_update_ticker_failure.py` 行 232・244・256・259・273・278（経由 `common/sec_data/rollback_failed.py::ticker_paths`）
- テスト・保存済みファイル: `tests/test_sensitivity_tapering.py` 行 61・66（経由 `common/sec_data/reader.py::SECReader.get_rpo_context`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 42・45・47・67（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131（経由 `common/earnings_pending.py::layer3_latest_period_end`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/stonks_silo/pipeline.py → docs/value-monitor/stonks-silo/data/results.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/value/stonks_silo/pipeline.py → docs/value-monitor/stonks-silo/data/results.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `common/sec_data/ttm/{T}_ttm_series.json`（2件以上）
- 起動元: .github/workflows/SEC_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `basis_mix`(6)・`generated_at`(3)・`n_periods`(0)・`series`(13)・`ticker`(16)
- Python・その場で計算: `common/sec_data/reader.py` 行 57・144（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- Python・その場で計算: `src/universe/shallow_screen.py` 行 150（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- Python・その場で計算: `src/value/stonks_silo/financial_as_of.py` 行 40（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- Python・保存済みファイル: `common/sec_data/audit.py` 行 81・86・227・382・491（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `common/sec_data/basis_mix.py` 行 216・218
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 79・100・101・108・191・219・236・284・332・449・465・473 ほか5（経由 `common/sec_data/registration_validator.py::_load_json`、`common/sec_data/registration_validator.py::_ttm_end`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 832・839・1698・2526・3298・3476・3594（経由 `common/sec_data/basis_mix.py::load`、`common/sec_data/report_consistency_check.py::_check_ttm_parser_layer3_reconciliation`）
- Python・保存済みファイル: `common/sec_data/rollback_failed.py` 行 45・56・94・111（経由 `common/sec_data/rollback_failed.py::ticker_paths`）
- Python・保存済みファイル: `common/system_health.py` 行 90・1580（経由 `common/sec_data/audit.py::audit_ticker`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 71・365・392・430・438（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 280・822（経由 `common/sec_data/basis_mix.py::load`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 515・578・1096・1112・1181・1242・1495・1499・3319・3334・3558・3563 ほか2（経由 `common/sec_data/basis_mix.py::load`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_extra_data`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_ttm_revenue_yoy` ほか）
- ワークフロー・保存済みファイル: `.github/workflows/SEC_Data_Update.yml` 行 143
- テスト・その場で計算: `tests/test_capex_no_cf_line_note.py` 行 40・46（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- テスト・その場で計算: `tests/test_capex_sign.py` 行 68（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- テスト・その場で計算: `tests/test_ttm_anchor_reach.py` 行 47・60・67・78・91（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- テスト・その場で計算: `tests/test_ttm_calculator.py` 行 95・121（経由 `common/sec_data/ttm_calculator.py::calc_ttm_series`）
- テスト・保存済みファイル: `tests/test_audit_market_data_switch.py` 行 66・71・78（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_basis_generation.py` 行 192・193・207・214・245・252（経由 `tests/test_basis_generation.py::_ttm_ends`）
- テスト・保存済みファイル: `tests/test_basis_mix.py` 行 98・117・120・125（経由 `common/sec_data/basis_mix.py::load`）
- テスト・保存済みファイル: `tests/test_capex_sign.py` 行 93
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/basis_mix.py::load`）
- テスト・保存済みファイル: `tests/test_check47_contiguous_window.py` 行 49・55・59・63（経由 `common/sec_data/report_consistency_check.py::_check_ttm_parser_layer3_reconciliation`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `common/sec_data/basis_mix.py::load`）
- テスト・保存済みファイル: `tests/test_disc_ops_ocf.py` 行 157・158
- テスト・保存済みファイル: `tests/test_discord_user_agent.py` 行 99（経由 `common/sec_data/audit.py::audit_ticker`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 461・500・522・2227・2244・2287・2314・2344・2367・2379・2392・2403 ほか24（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_extra_data`、`tests/test_pipeline_logic.py::_write_dupont_ttm`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/basis_mix.py::load`）
- テスト・保存済みファイル: `tests/test_sec_update_ticker_failure.py` 行 233・245・256・260・265・273・278（経由 `common/sec_data/rollback_failed.py::ticker_paths`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 42・45・47・67（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- テスト・保存済みファイル: `tests/test_split_adjust.py` 行 131・134・143（経由 `src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_extra_data`）
- テスト・保存済みファイル: `tests/test_ttm_flow_key_names.py` 行 39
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
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `config/cik_lookup.csv`（2件以上）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- Python・保存済みファイル: `common/market_data/valuation_history.py` 行 63・70（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/multiples.py` 行 412（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/profitability.py` 行 618（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/registration/preflight_check.py` 行 158・207（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/registration/register_ticker.py` 行 99・115・417・430・505・516（経由 `common/registration/register_ticker.py::_load_cik_row`、`common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/screening/dcf_validity_checker.py` 行 395（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/screening/report_txt_parser.py` 行 264（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/config.py` 行 17・22・43・86（経由 `common/sec_data/config.py::_load_from_csv`、`common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/fye_change_candidate_scan.py` 行 134（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/registration_validator.py` 行 52・374・452・457・466・481・650・664・666（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`、`common/sec_data/registration_validator.py::run`、`common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1814・3257・3258・3544・3594（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/revenue_tag_conflict_check.py` 行 184（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 744（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/source_watch.py` 行 28・139（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/tickers.py` 行 13・19・25・38・58・84・101・109・114・119・124・169（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sec_data/update.py` 行 425・518（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/sector_master.py` 行 229・284（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/stage_v2.py` 行 336（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/stonks_target.py` 行 81・95（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `common/system_health.py` 行 313・314・390・771・803・1587・1591・1716（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`、`common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 711・814（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 245・297（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/tail/sec_items_fetcher.py` 行 423・455（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 334（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/tail/text_kpi_extractor.py` 行 268・388（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 50・356（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/extract_key_facts.py` 行 53・158・411（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/value/adjusted_eps_analyzer/pipeline.py` 行 393・396・676・986・1003・1010・1079・1080・1100（経由 `common/sec_data/tickers.py::_load`、`src/value/adjusted_eps_analyzer/pipeline.py::load_cik_data`）
- Python・保存済みファイル: `src/value/stonks_silo/pipeline.py` 行 46（経由 `common/sec_data/tickers.py::_load`）
- Python・保存済みファイル: `src/value/tanuki_valuation/data_fetcher.py` 行 1108
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 500・502・515・616・625・626・655・3946（経由 `common/sec_data/tickers.py::_load`、`src/value/tanuki_valuation/data_fetcher.py::TanukiDataFetcher.get_financials`、`src/value/tanuki_valuation/pipeline.py::TanukiValuationPipeline._load_tickers_from_csv`）
- Python・保存済みファイル: `src/value/tanuki_valuation/score_verifier.py` 行 112（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_data_fetcher_market_data_switch.py` 行 73・81・88・96・120・130・139・150・158・187・199・206 ほか1（経由 `src/value/tanuki_valuation/data_fetcher.py::TanukiDataFetcher.get_financials`）
- テスト・保存済みファイル: `tests/test_deficit_quality_adopt.py` 行 102・103・129・148・150・154・159・163・164（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_eps_get_cik_registry_only.py` 行 35・36・47（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_eps_run_status.py` 行 95・115・125・133・151・160・174（経由 `src/value/adjusted_eps_analyzer/pipeline.py::load_cik_data`）
- テスト・保存済みファイル: `tests/test_eps_sector_classifier_master.py` 行 18・52・65
- テスト・保存済みファイル: `tests/test_external_watch.py` 行 23（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_flag_consumer_audit_3.py` 行 59・87（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_iv_formula.py` 行 42（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 3781・3786・3792・3797（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_preflight_check.py` 行 173・186・199・212・223（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_register_ticker_preflight.py` 行 68・90・106・124・141（経由 `common/registration/register_ticker.py::_load_cik_row`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83・151（経由 `common/registration/register_ticker.py::_load_cik_row`、`common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_score_verifier.py` 行 47・70（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_sec_data_config.py` 行 66・74・86・96・97・100（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_sector_master.py` 行 115・135（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 24・147（経由 `common/sec_data/tickers.py::_load`）
- テスト・保存済みファイル: `tests/test_system_health_ticker_audit.py` 行 71・80・88・96・106・114・120・133・141・154・165・174 ほか6（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 310・318・450・463（経由 `common/sec_data/registration_validator.py::check_p4_orphan_configs`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/tail/sec_items_fetcher.py → docs/portfolio/tail/data/{item_key}/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/summary.json））: `docs/value-monitor/adjusted_eps_analyzer/tickers.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/adjusted_eps_analyzer/pipeline.py → docs/value-monitor/adjusted_eps_analyzer/data/{T}/quarterly.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/stonks_silo/pipeline.py → docs/value-monitor/stonks-silo/data/results.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

### `docs/common/sec_data/rotce/_summary.json`（2件以上）
- 起動元: .github/workflows/Market_Data_Daily_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `generated_at`(2)・`method_change`(0)・`method_change_applied`(0)・`reference_only`(1)・`thresholds`(1)・`tickers`(2)
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 687
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 330
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/{T}.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`

### `docs/common/sec_data/rotce/{T}.json`（2件以上）
- 起動元: .github/workflows/Market_Data_Daily_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `company_reported`(4)・`current`(6)・`generated_at`(2)・`history`(4)・`method_change`(0)・`method_change_applied`(0)・`method_change_prev_missing`(0)・`notes`(3)・`percentile`(4)・`reference_only`(1)・`tags`(2)・`ticker`(9)
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1789・3528・3594（経由 `common/sec_data/rotce.py::unregistered_latest_quarters`）
- Python・保存済みファイル: `common/sec_data/rotce.py` 行 655・659
- Python・保存済みファイル: `src/universe/shallow_screen.py` 行 73・365・392・430・438（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/residual_income.py` 行 54・56
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 578・865・1272（経由 `src/value/tanuki_valuation/calculator/residual_income.py::load_rotce_inputs`）
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/stock.html` 行 838
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/rotce.py::unregistered_latest_quarters`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/rotce.py::unregistered_latest_quarters`）
- テスト・保存済みファイル: `tests/test_residual_income.py` 行 117・122・124・144・154・161（経由 `src/value/tanuki_valuation/calculator/residual_income.py::load_rotce_inputs`）
- テスト・保存済みファイル: `tests/test_rotce.py` 行 345・350・365（経由 `common/sec_data/rotce.py::unregistered_latest_quarters`）
- テスト・保存済みファイル: `tests/test_shallow_screen.py` 行 42・45・47・67（経由 `src/universe/shallow_screen.py::deep_fingerprint`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（common/sec_data/rotce.py → docs/common/sec_data/rotce/_summary.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`
- 画面（経由（src/universe/shallow_screen.py → docs/value-monitor/universe_screen/data/shallow_summary.json））: `docs/value-monitor/universe_screen/index.html`

## 誰も読まないキー

この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち、テストを除くコード（.py・.js・.html。書き手のファイルを含む）に読みの形（`.key`・`['key']`〈代入でない〉・`.get('key')`）で出てこないもの。銘柄名・日付など小文字を含まないキーは除く。Pythonで`for k in d`・`d.items()`のように回して読むものは拾えないので、消す前にキーの名前でgrepする

- `annual_fill_max_days`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `dividends_per_share`（`common/sec_data/ttm/{T}_ttm_series.json`）: これから作る: [[STAGE-V2-ROLLOUT-1]]（定義v2の資本の使い方。読み手は段C〈本番の部品での再検証〉と STAGE-V2-ROLLOUT-1 の切り替えで作る）
- `eps_basic`（`common/sec_data/data/{T}/{kind}_{key}.json`、`common/sec_data/ttm/{T}_ttm_series.json`）
- `equity_issuance_proceeds`（`common/sec_data/ttm/{T}_ttm_series.json`）: これから作る: [[STAGE-V2-ROLLOUT-1]]（定義v2の資本の使い方。読み手は段C〈本番の部品での再検証〉と STAGE-V2-ROLLOUT-1 の切り替えで作る）
- `finance_lease_payments`（`common/sec_data/ttm/{T}_ttm_series.json`）
- `financing_cash_flow`（`common/sec_data/ttm/{T}_ttm_series.json`）
- `first_quarter`（`docs/common/sec_data/rotce/{T}.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `gap_amount`（`common/sec_data/data/{T}/{kind}_{key}.json`）: 残す（監査用）: 取り込みの補正・突き合わせの印。『この年・四半期の値は補正されたか、どの補正か』を、rcc（report_consistency_check）の NG・WARN の原因調査や、PARSER-LAYER3 の段階の前後の比較のときに、人（Claude Code）が annual_{YYYY}.json・quarterly_{Q}.json を直接開いて読む
- `goodwill`（`common/sec_data/data/{T}/{kind}_{key}.json`、`docs/common/sec_data/rotce/_summary.json`、`docs/common/sec_data/rotce/{T}.json`）
- `investing_cash_flow`（`common/sec_data/ttm/{T}_ttm_series.json`）
- `lab`（`common/sec_data/data/{T}/cf_lines/{accn}.json`）: 残す（監査用）: 貸借・CF の行の出所（どの申告のどの行〈lab・role〉から作ったか）。TCE・CapEx の値が疑わしいとき、人（Claude Code）が bs_lines・cf_lines を開いて元の行を辿る
- `last_quarter`（`docs/common/sec_data/rotce/{T}.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `legacy_ciks_merged`（`common/sec_data/data/{T}/submissions.json`）: 残す（監査用）: 旧CIKを合併して取り込んだ銘柄の記録。取り込みの欠け・二重を調べるとき、人（Claude Code）が submissions.json を開いて読む
- `method_change_prev_missing`（`docs/common/sec_data/rotce/{T}.json`）
- `min_quarters`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `n_periods`（`common/sec_data/ttm/{T}_ttm_series.json`）
- `no_instance`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `nodim`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `option_exercise_proceeds`（`common/sec_data/ttm/{T}_ttm_series.json`）: これから作る: [[STAGE-V2-ROLLOUT-1]]（定義v2の資本の使い方。読み手は段C〈本番の部品での再検証〉と STAGE-V2-ROLLOUT-1 の切り替えで作る）
- `other_provenance`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `override_applied`（`common/sec_data/data/{T}/{kind}_{key}.json`）: 残す（監査用）: 取り込みの補正・突き合わせの印。『この年・四半期の値は補正されたか、どの補正か』を、rcc（report_consistency_check）の NG・WARN の原因調査や、PARSER-LAYER3 の段階の前後の比較のときに、人（Claude Code）が annual_{YYYY}.json・quarterly_{Q}.json を直接開いて読む
- `ptbv_pctl_max`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `ptbv_pctl_min`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `reference_only`（`docs/common/sec_data/rotce/_summary.json`、`docs/common/sec_data/rotce/{T}.json`）: 残す（確認用）: ROTCE が参考表示だけ（判定に使わない）の銘柄の印。ROTCE を判定に使う切り替え（STAGE-V2-ROLLOUT-1）のとき、人（Claude Code）が対象を確かめる
- `replace_marks`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `rich`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `role`（`common/sec_data/data/{T}/bs_lines/{accn}.json`、`common/sec_data/data/{T}/cf_lines/{accn}.json`）: 残す（監査用）: 貸借・CF の行の出所（どの申告のどの行〈lab・role〉から作ったか）。TCE・CapEx の値が疑わしいとき、人（Claude Code）が bs_lines・cf_lines を開いて元の行を辿る
- `rotce_pctl_max`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `rotce_pctl_min`（`docs/common/sec_data/rotce/_summary.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `rotce_series`（`docs/common/sec_data/rotce/{T}.json`）: 残す（監査用）: ROTCE・P/TBV のパーセンタイルの基準（何四半期の、どの系列で、どの範囲で出したか）。SOFI の『安い・高い』の判定（percentile.signal）を疑うとき、ROTCE の基準を変えた前後の比較のときに、人（Claude Code）が rotce/{T}.json・_summary.json を読む
- `sga_captured`（`common/sec_data/data/{T}/{kind}_{key}.json`）: 残す（監査用）: 取り込みの補正・突き合わせの印。『この年・四半期の値は補正されたか、どの補正か』を、rcc（report_consistency_check）の NG・WARN の原因調査や、PARSER-LAYER3 の段階の前後の比較のときに、人（Claude Code）が annual_{YYYY}.json・quarterly_{Q}.json を直接開いて読む
- `sga_total`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `shares_provenance`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `source_citation`（`common/sec_data/dimension_aggregate_registry.json`）
- `source_files`（`common/sec_data/data/{T}/bs_lines/{accn}.json`、`common/sec_data/data/{T}/cf_lines/{accn}.json`）: 残す（監査用）: 貸借・CF の行の出所（どの申告のどの行〈lab・role〉から作ったか）。TCE・CapEx の値が疑わしいとき、人（Claude Code）が bs_lines・cf_lines を開いて元の行を辿る
- `stock_issued_acquisitions`（`common/sec_data/ttm/{T}_ttm_series.json`）: これから作る: [[STAGE-V2-ROLLOUT-1]]（定義v2の資本の使い方。読み手は段C〈本番の部品での再検証〉と STAGE-V2-ROLLOUT-1 の切り替えで作る）
- `tce_first_val`（`docs/common/sec_data/rotce/{T}.json`）: 残す（監査用）: ROTCE の P/TBV の履歴の分母に使った『その期の最初の申告日までの TCE』（MULTIPLES-ADOPT-1 段4）。`ptbv`（読まれる値）の分母の時点を、人（Claude Code）が後から確かめるときに読む。再申告で `tce`（最新の値）と食い違う行が 1,226 行のうち 69 行ある
- `verification_command`（`common/sec_data/dimension_aggregate_registry.json`）: 残す（監査用）: dimension_aggregate_registry の登録の検証コマンド。新しい銘柄を登録する手順（register_ticker）や登録の見直しのとき、人（Claude Code）がこのコマンドをそのまま実行して確かめる

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `acquisition`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `acquistion`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `acre`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `appeal`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `business`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `business_combination`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `businesscombinations`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `case_filed`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `charge`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `claim`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `claimant`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `classAction`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `class_action_case`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `class_action_lawsuit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `companies`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `complaints`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `current_employees`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `current_litigation_m`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `day`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `decimal`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `defendant`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `derivative`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `derivativeInstrument`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `ecd`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `employee`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `employees`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `entity`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `entityName`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `exclusion_reason`（`config/cik_lookup.csv`）
- `extensionOption`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `ffd`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `formal_segments`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `former_employee`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `frame`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `individuals`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `instrument`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `insuranceCompany`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `insurance_company`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `integer`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `invest`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `investment`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `judicialCase`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `lawsuit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `lender`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `location`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `marketableSecurity`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `membership`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `modules`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `number`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `numberOfClassActions`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `numberOfCompany`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `numberOfSegment`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `numberOfSegments`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `operating_segment`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `operating_segments`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `patent`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `percentage`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `plaintiff`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `position`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `private_placement`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `pure`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `registration_note`（`config/cik_lookup.csv`）
- `reportableSegment`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reportable_segment`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reportable_segments`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reportable_unit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reportingUnit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reporting_Unit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reporting_unit`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `restaurant`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `result`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `retiree`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `reviewed`（`common/sec_data/data/{T}/{kind}_{key}.json`）
- `rotce_ttm_tce_avg`（`docs/common/sec_data/rotce/{T}.json`）
- `securities`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `security`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `segement`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `segments`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）
- `shareholder`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `shares_quarter_end`（`docs/common/sec_data/rotce/{T}.json`）
- `sqft`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `sqm`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `srt`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `store`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `stores`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `subsidiaries`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `survivor`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `tradingDay`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `trading_day`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `unit_Standard_item`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `upscale`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `usdPerShare`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `vote`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `votePerShare`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/{kind}_{key}.json`）
- `years`（`common/sec_data/data/{T}/company_facts.json`、`common/sec_data/data/{T}/company_facts_legacy_{CIK}.json`）

## ワークフローが自分で書く出力（.pyの外）

段階の.pyを動かすワークフローの中で、`$GITHUB_STEP_SUMMARY`に書く段。`.get()`で読むキーが、この段階のJSON（全ファイル）にあるか。

- `.github/workflows/Market_Data_Daily_Update.yml`（行 135・136・137・138・140・142）: `entries`（**無い**）
- `.github/workflows/SEC_Data_Update.yml`（行 135・136・137・138・144）: 
- `.github/workflows/Stonks_Silo_Update.yml`（行 75・76・77・78・87）: `overall_score`（**無い**）・`overall_verdict`（**無い**）・`tickers`（ある）
- `.github/workflows/TANUKI_VALUATION_Update.yml`（行 110・111・112・113・118）: `intrinsic_value_per_share`（**無い**）・`overall`（**無い**）・`validation`（**無い**）

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | SEC層か | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。SEC層のファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | SEC層を含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）

## 本番外のコード（scripts/analysis・browser_checks）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

### `scripts/analysis`（0ファイル・0行）

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト | 残す／消す／移す |
|---|---|---|---|---|---|---|

### `browser_checks`（2ファイル・1,812行）

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト | 残す／消す／移す |
|---|---|---|---|---|---|---|
| `check_dependency_map.py` | 460 | — | — | — | `tests/test_market_pulse_latest.py` | 残す（2026-10-20） |
| `check_macro_pulse.py` | 1,352 | — | — | — | `tests/test_check_macro_pulse_reference.py` | 残す（2026-10-20） |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 1件
  - `common/sec_data/update.py:99` _augment_unchanged_company_facts → `<?>/{T}/company_facts.json`
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 1件
  - `common/method_change.py:203` previous_output → `docs/common/sec_data/rotce/<?>`
