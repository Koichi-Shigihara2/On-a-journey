# TANUKI TAIL（src/tail）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`tail_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`docs/portfolio/tail/`・`docs/value-monitor/tanuki_valuation/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-22、Koichiさんの判断）。satellite_alerts.json だけを消し、ほかの出力はすべて残す（ctrl/{T}/index.json は画面の index.html が読む）。誰も読まないキー30もすべて残す（作った時点の記録で作り直せない）。画面に出していないレビューのキーは IDEAS_AND_WATCH.md の [[UI-STORY-REDESIGN-1]] に記録。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 20（ファイル 20・人が見るもの 0）／読み手0件 0／テストだけ 0／1件 4／2件以上 16／規則の二重 0（検出式 14種のうち。TAILのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 215（この段階の書き手あり 203・ほかの書き手あり 9・画面の中で作る値 3・**書き手なし 0**）／書き手があるのに誰も読まないキー **27**（今の書き手のコードに無いキー 16 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 8件／解決できた読み込み 36件＋ファイル名で当たった行 66件（7.3%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `common/method_change.py` 行 43（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `"tanuki": ("docs/value-monitor/tanuki_valuation/data", "{T}/latest.json"),`
- `scripts/method_change_scope.py` 行 89（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`）: `elif os.path.isfile(os.path.join(p, "latest.json")):`
- `scripts/method_change_scope.py` 行 90（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`）: `put(name, flatten(_read(os.path.join(p, "latest.json"))))`
- `scripts/method_change_scope.py` 行 199（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `p = os.path.join(src, t, "latest.json")`
- `src/universe/fear_regime.py` 行 136（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `dil = _jl(p / "latest.json").get("financial_health", {}).get("dilution_3yr_annual_pct")`
- `tools/sim/sim.py` 行 116（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `tickers = sorted(d for d in os.listdir(tanuki_dir) if os.path.isfile(os.path.join(tanuki_dir, d, "latest.json")))`
- `tools/sim/sim.py` 行 193（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `p = os.path.join(base, sub, ticker, "latest.json")`
- `tools/sim/sim.py` 行 205（`docs/portfolio/tail/data/ctrl/{T}/latest.json`）: `ts = sorted(t for t in os.listdir(d) if os.path.isfile(os.path.join(d, t, "latest.json")))`

## 消したもの（段階2、2026-10-22）

- `docs/portfolio/tail/data/satellite_alerts.json`: 削除（2026-10-22、Koichiさんの判断）。書き手（satellite_monitor.py、2026-09-23に削除）も読み手も無いファイルだけが残っていた（FINDINGS 2026-10-22）

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `/tmp/tail_commit_message.txt`<br>（0ファイル） | TANUKI_TAIL_Position_Writeの1回の書き込みのcommitの件名（同じワークフローの後の段が git commit -F で読む） | `workflow_write.py:main` | 1 | — | — | — | 残す（2026-10-22） |
| 1件 | `docs/portfolio/tail/data/ctrl/{T}/index.json`<br>（11ファイル） | 銘柄ごとにItem 4を取った四半期の一覧（quarters）。画面の index.html が最新の四半期を選ぶのに読む | `sec_ctrl_fetcher.py:main` | 1・テスト1 | portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-402 | 残す（2026-10-22） |
| 1件 | `docs/portfolio/tail/data/kpi/{T}_layer3.json`<br>（3ファイル） | 銘柄ごとの、決算の本文から取ったKPI（Layer3。XBRLに無い数値）。 | `text_kpi_extractor.py:extract_layer3` | 1・テスト1 | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | — | — | 残す（2026-10-22） |
| 1件 | `docs/portfolio/tail/data/rss_state.json`<br>（1ファイル） | SEC EDGARのRSSで見た銘柄ごとの最後の提出・確認の日時（新規提出・提出の遅れの判定に使う）。 | `edgar_rss_monitor.py:save_state` | 1 | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | — | AS-IS-403・AS-IS-404・AS-IS-405 | 残す（2026-10-22） |
| 2件以上 | `config/tail_kpi_map.json`<br>（1ファイル） | 銘柄ごとに監視するKPIとXBRLのタグの対応。kpi_proposer.py（手で動かす）が提案のうち照合を通ったものを書く | `kpi_proposer.py:update_tail_kpi_map` | 4・テスト1 | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | — | AS-IS-437・AS-IS-438・AS-IS-439・AS-IS-440・AS-IS-441 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/scenario/{T}/{sc_name}.json`<br>（33ファイル） | 銘柄ごとのシナリオ（bull/base/bear）のDCF。tail_dcf_bridge.py がレビューの stage2.scenarios（**AIの出力**）とLayer2のKPIから作る | `tail_dcf_bridge.py:generate_scenario_files` | 2 | portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-446 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/ctrl/{T}/latest.json`<br>（11ファイル） | 銘柄ごとの最新の10-QのItem 4（内部統制）の抜粋と判定。**AIの出力（Grok）**: item4_excerpt_ja（抜粋の和訳）。 | `sec_ctrl_fetcher.py:main` | 3・テスト4 | portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | — | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/ctrl/{T}/{Q}.json`<br>（51ファイル） | 銘柄・四半期ごとのItem 4の抜粋（latest.jsonと同じ中身の期ごとの控え）。**AIの出力**: item4_excerpt_ja。この型は{item_key}の型（mda・risk_factors・legal_proceedings）にも当たり、読み手が混ざる | `sec_ctrl_fetcher.py:main` | 3・テスト5 | portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-402 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/journal.json`<br>（1ファイル） | 売買・仮説の見直しの記録（判断の日誌）。画面の入力から書く（人の入力） | `workflow_write.py:register_journal` | 3・テスト1 | portfolio/tail/decision_log.html（直接）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-412・AS-IS-470 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>（11ファイル） | 銘柄ごとのXBRLのセグメント・KPIの四半期の値（Layer2）。TANUKI VALUATIONのセグメント成長率（segment_growth_xbrl.py）も読む。 | `xbrl_segment_fetcher.py:_write_layer2_output` | 8・テスト5 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・TANUKI TAILの画面（保有銘柄の監視） | — | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`<br>（11ファイル） | 銘柄ごとのKPIの提案。**AIの出力（Grok）**: proposed_kpis・rejected_kpis（却下はXBRLとの照合の結果）。kpi_proposer.py は手で動かす（CLAUDE_CODE_START.md「TANUKI TAIL 銘柄追加手順」。ワークフローは無い） | `kpi_proposer.py:propose_kpis`<br>`kpi_proposer.py:propose_kpis`<br>`kpi_proposer.py:propose_kpis` | 3・テスト3 | portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | — | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/positions/{T}_thesis.json`<br>（11ファイル） | 銘柄ごとの投資の仮説（エントリーの理由・条件・撤退の目安・監視するKPI）。画面の入力から書く（人の入力） | `workflow_write.py:register_position`<br>`workflow_write.py:confirm_kpis` | 4・テスト2 | portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（経由） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-455 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/positions_index.json`<br>（1ファイル） | TAILの保有・監視銘柄の一覧（positions）。画面の入力（Position Write）から書き、RSS Monitor・SEC Ctrl・Items・Market Pulse等が監視の対象に読む | `workflow_write.py:register_position` | 16・テスト5 | common/ticker-links.js（直接）<br>market-monitor/market-pulse/index.html（経由）<br>market-monitor/market-pulse/postmortem.html（経由）<br>portfolio/tail/decision_log.html（経由）<br>portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-469 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/prediction_history.json`<br>（1ファイル） | レビューの予想（AIの出力のKPIの予想）と実績の突合の履歴（予想の当たり外れ） | `prediction_tracker.py:main` | 3・テスト1 | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-506 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/review_queue.json`<br>（1ファイル） | 四半期のレビューを作る待ち行列（新規提出で積み、レビューを作ったら completed・古い期は superseded） | `edgar_rss_monitor.py:save_queue`<br>`quarterly_review_generator.py:save_queue` | 9・テスト4（1） | portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-394・AS-IS-406・AS-IS-407・AS-IS-408・AS-IS-409・AS-IS-410・AS-IS-481 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`<br>（53ファイル） | 銘柄・四半期ごとのレビュー。**AIの出力（Grok）**: stage1（健康度・推奨・理由等）・stage2（シナリオ〈bull/base/bear〉・KPIの予想等）・call2。grok_call1_success・grok_call2_success・stage2_json_valid はAIの呼び出しの結果の印、kpi_snapshot・layer3_snapshot・macro_snapshot は作った時点の入力の控え。レビューは対象の期にかかわらず作った時点の最新の財務で書かれる（[[TAIL-REVIEW-PERIOD-FILTER-1]]。06-06の一括生成の分は[[TAIL-REVIEW-BACKFILL-DATA-PERIOD-1]]、統合済み） | `quarterly_review_generator.py:generate_review` | 2・テスト2 | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | — | — | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/rss_fetch_status.json`<br>（1ファイル） | RSS Monitor の直近の全銘柄の実行で、取得に失敗した銘柄。ワークフローの最後の段（全銘柄の失敗は失敗にする）と System Health の [F] が読む | `edgar_rss_monitor.py:report_fetch_failures` | 3・テスト3（2） | portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | — | — | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/{item_key}/{T}/index.json`<br>（44ファイル） | 銘柄・項目ごとに取った期の一覧（periods）。型は ctrl/{T}/index.json にも当たり、読み手の1件（sec_ctrl_fetcher.py）は ctrl の分 | `sec_items_fetcher.py:_save_result` | 2・テスト2 | portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-469 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/{item_key}/{T}/latest.json`<br>（44ファイル） | 銘柄ごとの最新のMD&A・リスク要因・訴訟（item_key = mda・risk_factors・legal_proceedings）の抜粋。**AIの出力（Grok）**: excerpt_ja（和訳）。segment_outlook（MD&Aのセグメントの見通し）は2026-10-22に生成を止め、過去のファイルにだけ残る。型は ctrl/ にも当たる。 | `sec_items_fetcher.py:_save_result` | 5・テスト7 | portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-056・AS-IS-071 | 残す（2026-10-22） |
| 2件以上 | `docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`<br>（249ファイル） | 銘柄・期ごとのMD&A・リスク要因・訴訟の抜粋の控え。**AIの出力**: excerpt_ja（segment_outlook は2026-10-22に生成を止めた）。型は ctrl/ にも当たる | `sec_items_fetcher.py:_save_result` | 7・テスト10 | portfolio/tail/detail.html（直接）<br>portfolio/tail/index.html（直接） | 効く: TANUKI TAILの画面（保有銘柄の監視） | AS-IS-013・AS-IS-019・AS-IS-033・AS-IS-046・AS-IS-047・AS-IS-056・AS-IS-071・AS-IS-300・AS-IS-334・AS-IS-388・AS-IS-390・AS-IS-391・AS-IS-469・AS-IS-481 | 残す（2026-10-22） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|

## 読み手の内訳

### `/tmp/tail_commit_message.txt`（1件）
- 起動元: .github/workflows/TANUKI_TAIL_Position_Write.yml
- ワークフロー・保存済みファイル: `.github/workflows/TANUKI_TAIL_Position_Write.yml` 行 52

### `docs/portfolio/tail/data/ctrl/{T}/index.json`（1件）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Ctrl.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `quarters`(1)
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 1395
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 475

### `docs/portfolio/tail/data/kpi/{T}_layer3.json`（1件）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `fetched_at`(0)・`kpis`(1)・`layer3_complete`(0)・`not_found`(0)・`quarter`(2)・`ticker`(2)
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 128・131・1607・1817・1853（経由 `src/tail/quarterly_review_generator.py::load_layer3_kpi`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_layer3_kpi`）
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

### `docs/portfolio/tail/data/rss_state.json`（1件）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `ADBE`(0)・`APP`(0)・`AVGO`(0)・`CELH`(0)・`CRWV`(0)・`NVDA`(0)・`ONDS`(0)・`PLTR`(0)・`SOFI`(0)・`SOUN`(0)・`TSLA`(0)
- Python・保存済みファイル: `src/tail/edgar_rss_monitor.py` 行 41・318・630・672（経由 `src/tail/edgar_rss_monitor.py::load_state`）
- 画面（経由（src/tail/edgar_rss_monitor.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/edgar_rss_monitor.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

### `config/tail_kpi_map.json`（2件以上）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `ADBE`(0)・`APP`(0)・`AVGO`(0)・`CELH`(0)・`CRWV`(1)・`NVDA`(0)・`ONDS`(0)・`PLTR`(1)・`SOFI`(1)・`SOUN`(1)・`TSLA`(1)
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 66・117・357・712・741・814・826（経由 `src/tail/kpi_proposer.py::load_kpi_map`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 63・672・723・734・1119・1686・1817（経由 `src/tail/quarterly_review_generator.py::_load_tail_kpi_map`）
- Python・保存済みファイル: `src/tail/xbrl_segment_fetcher.py` 行 48・698・734（経由 `src/tail/xbrl_segment_fetcher.py::main`）
- ワークフロー・保存済みファイル: `.github/workflows/TANUKI_TAIL_KPI_Update.yml` 行 51
- テスト・保存済みファイル: `tests/test_xbrl_segment_fetcher_unit_label.py` 行 88・90・97・109・132（経由 `tests/test_xbrl_segment_fetcher_unit_label.py::TestTailKpiMapConfigConsistency._load_config`）
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`

### `docs/portfolio/scenario/{T}/{sc_name}.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `assumptions`(1)・`base_intrinsic_value`(2)・`current_price`(2)・`future_values`(2)・`generated_at`(2)・`kpi_current`(2)・`kpi_forecasts`(2)・`kpi_format`(2)・`kpi_layer1_keys`(2)・`quarter`(2)・`scenario`(1)・`ticker`(2)
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 360
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 1033

### `docs/portfolio/tail/data/ctrl/{T}/latest.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Ctrl.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `effective`(3)・`fetched_at`(3)・`filing_date`(5)・`form`(5)・`item4_excerpt`(3)・`item4_excerpt_ja`(2)・`material_weaknesses`(2)・`quarter`(2)・`report_date`(3)・`significant_deficiencies`(2)・`ticker`(4)
- Python・保存済みファイル: `common/system_health.py` 行 226・1581・1712（経由 `common/system_health.py::check_f_tail`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 126・128・153（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 895・1403
- テスト・保存済みファイル: `tests/test_event_marks.py` 行 159（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_rss_fetch_failure.py` 行 48（経由 `common/system_health.py::check_f_tail`）

### `docs/portfolio/tail/data/ctrl/{T}/{Q}.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Ctrl.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `effective`(3)・`fetched_at`(3)・`filing_date`(5)・`form`(5)・`item4_excerpt`(3)・`item4_excerpt_ja`(2)・`material_weaknesses`(2)・`quarter`(2)・`quarters`(2)・`report_date`(3)・`significant_deficiencies`(2)・`ticker`(4)
- Python・保存済みファイル: `common/system_health.py` 行 226・1581・1712（経由 `common/system_health.py::check_f_tail`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 126・128・153（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 895・1395・1402・1403・2436
- テスト・保存済みファイル: `tests/test_event_marks.py` 行 159（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 475
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_rss_fetch_failure.py` 行 48（経由 `common/system_health.py::check_f_tail`）

### `docs/portfolio/tail/data/journal.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_Position_Write.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `entries`(4)
- Python・保存済みファイル: `src/tail/workflow_write.py` 行 33
- JS・HTML・保存済みファイル: `docs/portfolio/tail/decision_log.html` 行 150
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 933
- テスト・保存済みファイル: `tests/test_tail_workflow_write.py` 行 28
- 画面（経由（src/tail/workflow_write.py → docs/portfolio/tail/data/positions/{T}_thesis.json））: `docs/portfolio/tail/detail.html`

### `docs/portfolio/tail/data/kpi/{T}_layer2.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_KPI_Update.yml・.github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `fetched_at`(1)・`kpis`(9)・`layer2_complete`(1)・`missing_kpis`(3)・`ticker`(11)
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 2126・2135・3542・3758（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`）
- Python・保存済みファイル: `src/tail/prediction_tracker.py` 行 47・50・82・153・189（経由 `src/tail/prediction_tracker.py::_load_layer2_actuals`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 119・123・1606・1817・1829・1853（経由 `src/tail/quarterly_review_generator.py::load_layer2_kpi`、`src/tail/tail_dcf_bridge.py::_load_layer2_kpi`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 105・108・206・337・349（経由 `src/tail/tail_dcf_bridge.py::_load_layer2_kpi`）
- Python・保存済みファイル: `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py` 行 199・203・251・335・360（経由 `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py::_load_layer2_kpi_series`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 3412（経由 `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py::_load_layer2_kpi_series`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 323
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 1371
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`）
- テスト・保存済みファイル: `tests/test_segment_growth_xbrl.py` 行 44・114・138・159・198・219・224・284・287・297（経由 `tests/test_segment_growth_xbrl.py::_write_layer2`）
- テスト・保存済みファイル: `tests/test_tail_kpi_preparation_check.py` 行 24（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_layer2_kpi`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/hypecore_history/{T}.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`（2件以上）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `generated_at`(1)・`proposed_kpis`(2)・`provisional_note`(0)・`rejected_kpis`(1)・`thesis_version`(0)・`ticker`(5)
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 2130・2206・2210・3542・3554・3758（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`、`common/sec_data/report_consistency_check.py::_check_kpi_rejected_proposals`）
- Python・保存済みファイル: `src/tail/text_kpi_extractor.py` 行 82・86・273・388・400（経由 `src/tail/text_kpi_extractor.py::load_proposal`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 2607
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_kpi_rejected_proposals`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_kpi_rejected_proposals`）
- テスト・保存済みファイル: `tests/test_tail_kpi_preparation_check.py` 行 24（経由 `common/sec_data/report_consistency_check.py::_check_kpi_fetch_failures`）

### `docs/portfolio/tail/data/positions/{T}_thesis.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_Position_Write.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `created_at`(0)・`entry_condition`(1)・`entry_date`(2)・`entry_price`(3)・`entry_story`(2)・`exit_condition`(1)・`exit_guide`(3)・`holding_period`(0)・`kpis`(4)・`status`(3)・`strategy_name`(1)・`thesis`(3)・`ticker`(6)・`type`(2)・`updated_at`(1)・`version`(2)
- Python・保存済みファイル: `src/tail/kpi_proposer.py` 行 106・110・699・814・826（経由 `src/tail/kpi_proposer.py::load_thesis`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 110・114・1605・1817・1829・1853（経由 `src/tail/quarterly_review_generator.py::load_thesis`、`src/tail/tail_dcf_bridge.py::_load_thesis`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 97・100・205・337・349（経由 `src/tail/tail_dcf_bridge.py::_load_thesis`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 301
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_thesis`）
- テスト・保存済みファイル: `tests/test_tail_workflow_write.py` 行 219
- 画面（経由（src/tail/kpi_proposer.py → docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json））: `docs/portfolio/tail/index.html`

### `docs/portfolio/tail/data/positions_index.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_Position_Write.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `positions`(11)
- Python・保存済みファイル: `common/ai_reference/bear_story_build.py` 行 290・319（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/filing_text/store.py` 行 59・65（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/risk_marks.py` 行 489（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 446・448（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1946・2019・2031・2125・2205・3526・3534・3542・3554・3758（経由 `src/tail/edgar_rss_monitor.py::get_excluded_positions`、`src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/system_health.py` 行 1284・1330・1375（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `scripts/filing_text_rebuild.py` 行 19（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 1592・1626・2010（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_page.py` 行 106・148・164（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/sector_rotation.py` 行 236・272（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `src/tail/edgar_rss_monitor.py` 行 39・252・289・295・613・614・672（経由 `src/tail/edgar_rss_monitor.py::get_excluded_positions`、`src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 39・216・235・297（経由 `src/tail/sec_ctrl_fetcher.py::load_tail_tickers`）
- Python・保存済みファイル: `src/tail/workflow_write.py` 行 32
- JS・HTML・保存済みファイル: `docs/common/ticker-links.js` 行 39
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 386
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 867
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- テスト・保存済みファイル: `tests/test_tail_kpi_preparation_check.py` 行 24（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- テスト・保存済みファイル: `tests/test_tail_sec_ctrl_fetcher.py` 行 26・81
- テスト・保存済みファイル: `tests/test_tail_workflow_write.py` 行 27
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/postmortem_page.py → docs/market-monitor/market-pulse/data/postmortem/index.json））: `docs/market-monitor/market-pulse/postmortem.html`
- 画面（経由（src/tail/workflow_write.py → docs/portfolio/tail/data/journal.json））: `docs/portfolio/tail/decision_log.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/portfolio/tail/data/prediction_history.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `ADBE`(0)・`APP`(1)・`AVGO`(0)・`CELH`(1)・`CRWV`(0)・`NVDA`(0)・`ONDS`(0)・`PLTR`(1)・`SOFI`(1)・`SOUN`(1)・`TSLA`(1)・`_updated_at`(1)
- Python・保存済みファイル: `src/tail/prediction_tracker.py` 行 31・162
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 62・1005・1638・1817・1853（経由 `src/tail/quarterly_review_generator.py::_load_past_predictions`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 924
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::_load_past_predictions`）
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`

### `docs/portfolio/tail/data/review_queue.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `queue`(9)
- Python・その場で計算: `common/sec_data/report_consistency_check.py` 行 2027（経由 `src/tail/quarterly_review_generator.py::load_queue`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 2027・3526・3758（経由 `src/tail/quarterly_review_generator.py::load_queue`）
- Python・保存済みファイル: `src/tail/edgar_rss_monitor.py` 行 42・331・631・672（経由 `src/tail/edgar_rss_monitor.py::load_queue`）
- Python・保存済みファイル: `src/tail/prediction_tracker.py` 行 73・81（経由 `src/tail/review_status.py::load_queue`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 58・986・1330・1563・1633・1710・1788・1829・1853（経由 `src/tail/quarterly_review_generator.py::load_queue`、`src/tail/review_status.py::load_queue`）
- Python・保存済みファイル: `src/tail/review_status.py` 行 27・49・107（経由 `src/tail/review_status.py::load_queue`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 87・200・337（経由 `src/tail/review_status.py::load_queue`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 307
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 961
- ワークフロー・保存済みファイル: `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` 行 55・73・99
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `src/tail/quarterly_review_generator.py::load_queue`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `src/tail/quarterly_review_generator.py::load_queue`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58・82・85・92・93・103・105・114・118（経由 `src/tail/quarterly_review_generator.py::load_queue`、`src/tail/review_status.py::load_queue`）
- テスト・保存済みファイル: `tests/test_tail_review_period_filter.py` 行 155・156・161（経由 `src/tail/review_status.py::load_queue`）

### `docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `backfilled`(2)・`backfilled_note`(2)・`call2`(2)・`data_as_of`(2)・`data_version`(1)・`filed_date`(1)・`generated_at`(2)・`grok_call1_success`(1)・`grok_call2_success`(1)・`kpi_snapshot`(1)・`layer1_complete`(1)・`layer2_complete`(1)・`layer2_missing_kpis`(1)・`layer3_snapshot`(1)・`macro_snapshot`(1)・`quarter`(4)・`stage1`(2)・`stage2`(2)・`stage2_json_valid`(1)・`thesis_version`(1)・`ticker`(4)・`transcript_available`(1)
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 1829・1853（経由 `src/tail/tail_dcf_bridge.py::_load_latest_review`）
- Python・保存済みファイル: `src/tail/tail_dcf_bridge.py` 行 89・91・200・337・349（経由 `src/tail/tail_dcf_bridge.py::_load_latest_review`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58・82・85・92・93・118（経由 `src/tail/tail_dcf_bridge.py::_load_latest_review`）
- テスト・保存済みファイル: `tests/test_tail_review_period_filter.py` 行 182
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

### `docs/portfolio/tail/data/rss_fetch_status.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_RSS_Monitor.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `checked_at`(3)・`failed`(4)・`tickers`(5)
- Python・その場で計算: `common/sec_data/report_consistency_check.py` 行 1946・2031・2125・2205（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・その場で計算: `src/market/market_pulse/sector_rotation.py` 行 236（経由 `src/tail/edgar_rss_monitor.py::get_monitored_tickers`）
- Python・保存済みファイル: `common/system_health.py` 行 231・244・246・1581・1712（経由 `common/system_health.py::_rss_fetch_failed`）
- Python・保存済みファイル: `src/tail/edgar_rss_monitor.py` 行 43・526・604・672（経由 `src/tail/edgar_rss_monitor.py::assert_fetched`）
- ワークフロー・保存済みファイル: `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` 行 141
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_rss_fetch_failed`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_rss_fetch_failed`）
- テスト・保存済みファイル: `tests/test_tail_rss_fetch_failure.py` 行 28・32・33・36・39・43・48（経由 `common/system_health.py::_rss_fetch_failed`、`src/tail/edgar_rss_monitor.py::assert_fetched`）
- 画面（経由（src/tail/edgar_rss_monitor.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/edgar_rss_monitor.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

### `docs/portfolio/tail/data/{item_key}/{T}/index.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Items.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `periods`(1)・`quarters`(2)
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 264・272・297（経由 `src/tail/sec_ctrl_fetcher.py::main`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 1395
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 475
- テスト・保存済みファイル: `tests/test_tail_sec_items_fetcher.py` 行 188・196・197

### `docs/portfolio/tail/data/{item_key}/{T}/latest.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Items.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accession`(4)・`changed`(3)・`effective`(4)・`excerpt`(2)・`excerpt_ja`(2)・`fetched_at`(3)・`filing_date`(7)・`form`(6)・`item4_excerpt`(3)・`item4_excerpt_ja`(2)・`item_key`(1)・`material_weaknesses`(3)・`period`(3)・`quarter`(3)・`report_date`(4)・`segment_outlook`(1)・`significant_deficiencies`(3)・`source`(3)・`ticker`(8)
- Python・保存済みファイル: `common/system_health.py` 行 226・1581・1712（経由 `common/system_health.py::check_f_tail`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 126・128・153・252・263・297（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`、`src/tail/sec_ctrl_fetcher.py::main`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 193・195・205・215・216・245・262・263・303・305・310（経由 `tools/sim/sim.py::_latest`、`tools/sim/sim.py::_tickers`、`tools/sim/sim.py::cmd_scope`）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 340
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 895・1403
- テスト・保存済みファイル: `tests/test_event_marks.py` 行 159（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 169
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_sim_tools.py` 行 16・25・26・36・37・38（経由 `tests/test_sim_tools.py::_put`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_rss_fetch_failure.py` 行 48（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_sec_items_fetcher.py` 行 186・202・225・226

### `docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`（2件以上）
- 起動元: .github/workflows/TANUKI_TAIL_SEC_Items.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `accession`(6)・`changed`(3)・`effective`(4)・`excerpt`(4)・`excerpt_ja`(4)・`fetched_at`(5)・`filing_date`(10)・`form`(6)・`item4_excerpt`(3)・`item4_excerpt_ja`(2)・`item_key`(3)・`material_weaknesses`(3)・`period`(6)・`periods`(2)・`quarter`(5)・`quarters`(5)・`report_date`(6)・`segment_outlook`(1)・`significant_deficiencies`(3)・`source`(4)・`ticker`(11)
- Python・保存済みファイル: `common/system_health.py` 行 226・1581・1712（経由 `common/system_health.py::check_f_tail`）
- Python・保存済みファイル: `scripts/method_change_scope.py` 行 131・138・171・253・262（経由 `scripts/method_change_scope.py::load_snapshot`）
- Python・保存済みファイル: `src/tail/sec_ctrl_fetcher.py` 行 126・128・153・252・262・263・264・272・297（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`、`src/tail/sec_ctrl_fetcher.py::main`）
- Python・保存済みファイル: `src/tail/sec_items_fetcher.py` 行 166・168・176・221・271・388・395（経由 `src/tail/sec_items_fetcher.py::_stored_period`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 174・178・182・193・195・205・215・216・245・262・263・301 ほか3（経由 `tools/sim/sim.py::_latest`、`tools/sim/sim.py::_tickers`、`tools/sim/sim.py::cmd_eps` ほか）
- JS・HTML・保存済みファイル: `docs/portfolio/tail/detail.html` 行 340
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 895・1395・1402・1403・2436
- テスト・保存済みファイル: `tests/test_event_marks.py` 行 159（経由 `src/tail/sec_ctrl_fetcher.py::_stored_latest`）
- テスト・保存済みファイル: `tests/test_fcf_notes_and_fv_year.py` 行 31・32・44・50・58・60（経由 `tests/test_fcf_notes_and_fv_year.py::_eps_dir`）
- テスト・保存済みファイル: `tests/test_output_inventory_check.py` 行 475
- テスト・保存済みファイル: `tests/test_reference_check.py` 行 24
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 169
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_rss_fetch_failure.py` 行 48（経由 `common/system_health.py::check_f_tail`）
- テスト・保存済みファイル: `tests/test_tail_sec_items_fetcher.py` 行 184・186・188・197・202・226
- テスト・保存済みファイル: `tests/test_tail_sec_items_unchanged.py` 行 88・90

## 画面の項目

画面（`docs/portfolio/tail/decision_log.html`・`docs/portfolio/tail/detail.html`・`docs/portfolio/tail/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `_updated_at`（`docs/portfolio/tail/data/prediction_history.json`）: 残す（記録）: 作り直せない。予想と実績の突合を最後に更新した時点
- `base_revenue`（`docs/portfolio/scenario/{T}/{sc_name}.json`）: 残す（記録）: 作り直せない。レビューを作った時点のシナリオDCFの入力（stage2.scenarios〈AIの出力〉から作った値）
- `business_model`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AI（Grok）が作った時点の出力（事業モデル・競争優位・経営・推奨理由）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `changed`（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`、`docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`）: 残す（記録）: 作り直せない。取得した時点の、前回の取得から本文が変わったかの印
- `competitive_advantage`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AI（Grok）が作った時点の出力（事業モデル・競争優位・経営・推奨理由）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `completed_at`（`docs/portfolio/tail/data/review_queue.json`）: 残す（記録）: 作り直せない。待ち行列の状態（いつ積み・終え・置き換えたか）
- `data_version`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。レビューを作った時点の入力の控え（後から入力が変わっても、そのレビューが何を見たかを残す）
- `fcf_adjustment`（`docs/portfolio/scenario/{T}/{sc_name}.json`）: 残す（記録）: 作り直せない。レビューを作った時点のシナリオDCFの入力（stage2.scenarios〈AIの出力〉から作った値）
- `filed_date`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。レビューを作った時点の入力の控え（後から入力が変わっても、そのレビューが何を見たかを残す）
- `grok_call1_success`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `grok_call2_success`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `kpi_snapshot`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。レビューを作った時点の入力の控え（後から入力が変わっても、そのレビューが何を見たかを残す）
- `last_checked`（`docs/portfolio/tail/data/rss_state.json`）: 残す（記録）: 作り直せない。RSS で銘柄を最後に確かめた時点（提出の遅れの判定の状態）
- `layer1_complete`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `layer2_missing_kpis`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `layer3_complete`（`docs/portfolio/tail/data/kpi/{T}_layer3.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `layer3_snapshot`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。レビューを作った時点の入力の控え（後から入力が変わっても、そのレビューが何を見たかを残す）
- `macro_score_at_action`（`docs/portfolio/tail/data/journal.json`）: 残す（記録）: 作り直せない。売買・見直しの判断をした時点の MACRO の点数（人の入力）
- `macro_snapshot`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。レビューを作った時点の入力の控え（後から入力が変わっても、そのレビューが何を見たかを残す）
- `management`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AI（Grok）が作った時点の出力（事業モデル・競争優位・経営・推奨理由）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `queued_at`（`docs/portfolio/tail/data/review_queue.json`）: 残す（記録）: 作り直せない。待ち行列の状態（いつ積み・終え・置き換えたか）
- `recommendation_reason`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AI（Grok）が作った時点の出力（事業モデル・競争優位・経営・推奨理由）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `rejection_reason`（`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`）: 残す（記録）: 作り直せない。KPIの提案を却下した理由（作った時点の XBRL との照合の結果）
- `review_path`（`docs/portfolio/tail/data/review_queue.json`）: 残す（記録）: 作り直せない。待ち行列の状態（いつ積み・終え・置き換えたか）
- `stage2_json_valid`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）
- `thesis_version`（`docs/portfolio/tail/data/journal.json`、`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`）: 残す（記録）: 作り直せない。レビューを作った時点の仮説の版（人の入力の版。後から仮説が変わっても、どの版で作ったかを残す）
- `transcript_available`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）: 残す（記録）: 作り直せない。AIの呼び出し・入力のそろい方の品質の印（作った時点の結果）。画面には出していない（[[UI-STORY-REDESIGN-1]]）

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `auto_fetchable`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `description`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `exit_threshold`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `extraction_hint`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `layer2_name`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `provisional_note`（`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`）
- `quote`（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`、`docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`）
- `related_exit_condition`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `segment_outlook`（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`、`docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`）
- `source`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `source_text`（`docs/portfolio/tail/data/reviews/{T}_{Q}_review.json`）
- `summary`（`docs/portfolio/tail/data/{item_key}/{T}/latest.json`、`docs/portfolio/tail/data/{item_key}/{T}/{Q}.json`）
- `superseded_at`（`docs/portfolio/tail/data/review_queue.json`）
- `superseded_reason`（`docs/portfolio/tail/data/review_queue.json`）
- `xbrl_dimension`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）
- `xbrl_member`（`docs/portfolio/tail/data/positions/{T}_thesis.json`）

### `docs/portfolio/tail/decision_log.html`（13項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `entries` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 154 | 残す（2026-10-22） |
| — | `from` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 114・163 | 残す（2026-10-22） |
| — | `health_score_at_action` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 192・192 | 残す（2026-10-22） |
| — | `key` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`<br>`docs/portfolio/tail/data/review_queue.json` | 130 | 残す（2026-10-22） |
| — | `ok` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 151 | 残す（2026-10-22） |
| — | `price` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 190・190 | 残す（2026-10-22） |
| — | `reason` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 204 | 残す（2026-10-22） |
| — | `shares` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 191・191 | 残す（2026-10-22） |
| — | `tags` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 193 | 残す（2026-10-22） |
| — | `ticker` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 163・174・200 | 残す（2026-10-22） |
| — | `timestamp` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 188 | 残す（2026-10-22） |
| — | `type` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 175・187・201 | 残す（2026-10-22） |
| — | `value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 117・171・172 | 残す（2026-10-22） |

### `docs/portfolio/tail/detail.html`（90項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `all` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 314・390・404 | 残す（2026-10-22） |
| / データの時点 | `backfilled` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 568・607・987・988 | 残す（2026-10-22） |
| 後付け | `backfilled_note` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 964 | 残す（2026-10-22） |
| DCFシナリオ | `base` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 629・638・647・800 | 残す（2026-10-22） |
| 現在 | `base_intrinsic_value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 654 | 残す（2026-10-22） |
| DCFシナリオ | `bear` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 629・638・647・800 | 残す（2026-10-22） |
| DCFシナリオ | `bull` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 629・638・647・800 | 残す（2026-10-22） |
| レビューデータなし | `call2` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 734 | 残す（2026-10-22） |
| 歴史的類比: ' + esc(ha.company) + ' | `company` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 755・757 | 残す（2026-10-22） |
| — | `components` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 376 | 残す（2026-10-22） |
| ⚠ 楽観バイアス警告 | `concerns` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 587 | 残す（2026-10-22） |
| — | `current_price` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 378・458・648 | 残す（2026-10-22） |
| — | `data` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 533・539 | 残す（2026-10-22） |
| / データの時点 | `data_as_of` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 567・567 | 残す（2026-10-22） |
| 該当する提出なし | `date` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 884 | 残す（2026-10-22） |
| — | `dir` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 340 | 残す（2026-10-22） |
| / データの時点 | `earnings_pending` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 381・570 | 残す（2026-10-22） |
| 有効 (Effective) | `effective` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 908・909 | 残す（2026-10-22） |
| — | `entry_condition` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 511・512 | 残す（2026-10-22） |
| 登録日: ' + esc(th.entry_date \|\| '–') + ' | `entry_date` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 516 | 残す（2026-10-22） |
| テーゼデータなし | `entry_price` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 494・494 | 残す（2026-10-22） |
| — | `entry_story` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 505・506 | 残す（2026-10-22） |
| エントリーストーリー進捗 | `entry_story_progress` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 763・763 | 残す（2026-10-22） |
| 出来事の記録がまだ無い | `events` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 356・879・880・880 | 残す（2026-10-22） |
| — | `excerpt` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 943 | 残す（2026-10-22） |
| — | `excerpt_ja` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 942 | 残す（2026-10-22） |
| — | `exit_condition` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 509・510 | 残す（2026-10-22） |
| — | `exit_distance` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 595 | 残す（2026-10-22） |
| 遠 | `exit_distance_reason` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 599 | 残す（2026-10-22） |
| — | `exit_guide` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 503・504 | 残す（2026-10-22） |
| / 提出日: | `filing_date` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 933・936・936 | 残す（2026-10-22） |
| マクロ環境の示唆 | `five_perspectives` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 768 | 残す（2026-10-22） |
| — | `form` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 885・902 | 残す（2026-10-22） |
| — | `from` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 261 | 残す（2026-10-22） |
| 現在 | `future_values` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 655 | 残す（2026-10-22） |
| — | `generated_at` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 566・566 | 残す（2026-10-22） |
| — | `health_score` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 429・461・561・610 | 残す（2026-10-22） |
| — | `historical_analogy` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 754 | 残す（2026-10-22） |
| 示唆: | `implication` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 760 | 残す（2026-10-22） |
| — | `intrinsic_value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 457 | 残す（2026-10-22） |
| — | `intrinsic_value_per_share` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 379 | 残す（2026-10-22） |
| Y1成長率 | `key` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`<br>`docs/portfolio/tail/data/review_queue.json` | 279・347・672・701 | 残す（2026-10-22） |
| — | `key_assumptions` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 709 | 残す（2026-10-22） |
| KPIデータなし | `kpi` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 326・529・531 | 残す（2026-10-22） |
| — | `kpi_current` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 805 | 残す（2026-10-22） |
| 1年後 | `kpi_forecasts` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 816・858・859 | 残す（2026-10-22） |
| — | `kpi_format` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 807 | 残す（2026-10-22） |
| — | `kpi_layer1_keys` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 806 | 残す（2026-10-22） |
| KPIデータなし | `kpis` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/journal.json` | 531 | 残す（2026-10-22） |
| ⏳ 決算の反映前 | `label` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 572・674・702・778 | 残す（2026-10-22） |
| マクロ環境の示唆 | `macro_implications` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 765・765 | 残す（2026-10-22） |
| 該当する提出なし | `marked` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 883・884 | 残す（2026-10-22） |
| 世の中の注目ポイント | `market_attention` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 764・764 | 残す（2026-10-22） |
| — | `match` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1103 | 残す（2026-10-22） |
| — | `material_weaknesses` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 915 | 残す（2026-10-22） |
| — | `next_kpis` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 601 | 残す（2026-10-22） |
| テーゼへの問いかけ | `next_review_focus` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 746 | 残す（2026-10-22） |
| — | `ok` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 302・308・316・324 | 残す（2026-10-22） |
| — | `operating_margin_terminal` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 706 | 残す（2026-10-22） |
| ⚠ 楽観バイアス警告 | `optimism_bias_warning` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 583・584 | 残す（2026-10-22） |
| その後: | `outcome` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 759 | 残す（2026-10-22） |
| — | `period` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 932 | 残す（2026-10-22） |
| — | `positions` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 390 | 残す（2026-10-22） |
| ⚠ 楽観バイアス警告 | `positives` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 586 | 残す（2026-10-22） |
| — | `quarter` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 315・318・541・541 | 残す（2026-10-22） |
| — | `queue` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 311 | 残す（2026-10-22） |
| — | `recommendation` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 430・462・562・979 | 残す（2026-10-22） |
| — | `revenue_growth_y1` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 703 | 残す（2026-10-22） |
| — | `revenue_growth_y2` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 704 | 残す（2026-10-22） |
| — | `revenue_growth_y3` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 705 | 残す（2026-10-22） |
| — | `risk_factors` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 710 | 残す（2026-10-22） |
| DCFシナリオ | `scenarios` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 366・629・629・629 | 残す（2026-10-22） |
| — | `significant_deficiencies` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 923 | 残す（2026-10-22） |
| 類似点: | `similarity` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 758 | 残す（2026-10-22） |
| — | `source` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 935・935 | 残す（2026-10-22） |
| — | `stage1` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 428・460・560・610 | 残す（2026-10-22） |
| — | `stage2` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 636・809 | 残す（2026-10-22） |
| ステータス: ' + esc(th.status \|\| '–') + ' | `status` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 312・347・366・397 | 残す（2026-10-22） |
| — | `strategy_name` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 508 | 残す（2026-10-22） |
| — | `summary` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 580・581・981・982 | 残す（2026-10-22） |
| — | `thesis` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 304・424・489・502 | 残す（2026-10-22） |
| — | `thesis_questions` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 741 | 残す（2026-10-22） |
| — | `ticker` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 312・315・400・400 | 残す（2026-10-22） |
| — | `title` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 298 | 残す（2026-10-22） |
| テーゼデータなし | `type` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 399・399・399・425 | 残す（2026-10-22） |
| — | `unit` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 544 | 残す（2026-10-22） |
| — | `upside_percent` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 380・456 | 残す（2026-10-22） |
| — | `url` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 885 | 残す（2026-10-22） |
| / データの時点 | `val` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 377・455・570・570 | 残す（2026-10-22） |
| — | `value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 264・347・347・366 | 残す（2026-10-22） |

### `docs/portfolio/tail/index.html`（112項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| 売上成長率 Y1/Y2/Y3 | `Y1_growth` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json` | 2196 | 残す（2026-10-22） |
| 売上成長率 Y1/Y2/Y3 | `Y2_growth` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json` | 2196 | 残す（2026-10-22） |
| 売上成長率 Y1/Y2/Y3 | `Y3_growth` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json` | 2196 | 残す（2026-10-22） |
| — | `accuracy` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1823 | 残す（2026-10-22） |
| — | `actual` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1830 | 残す（2026-10-22） |
| 0件選択 | `add` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1367・2081・2585・2601 | 残す（2026-10-22） |
| — | `all` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 872・882・906・908 | 残す（2026-10-22） |
| 売上成長率 Y1/Y2/Y3 | `assumptions` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2195・2200・2204・2208 | 残す（2026-10-22） |
| 自動取得可 | `auto_fetchable` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 2638 | 残す（2026-10-22） |
| — | `avg_cost` | ほかの書き手あり<br>`docs/portfolio/data/portfolio.json` | 999 | 残す（2026-10-22） |
| — | `backfilled` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1763・1775 | 残す（2026-10-22） |
| 後付け | `backfilled_note` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1721 | 残す（2026-10-22） |
| 1年後 | `base` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1164・1167・1175・1492 | 残す（2026-10-22） |
| 現在 | `base_intrinsic_value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2132・2139 | 残す（2026-10-22） |
| 1年後 | `bear` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1175・1492・1493・2111 | 残す（2026-10-22） |
| — | `brokers` | ほかの書き手あり<br>`docs/portfolio/data/portfolio.json` | 995 | 残す（2026-10-22） |
| 1年後 | `bull` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1175・1492・1493・2111 | 残す（2026-10-22） |
| — | `call2` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1686 | 残す（2026-10-22） |
| — | `components` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1018 | 残す（2026-10-22） |
| — | `concerns` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1635・1637・1742 | 残す（2026-10-22） |
| DCFデータなし | `current_price` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1020・1101・1102・1163 | 残す（2026-10-22） |
| KPIデータなし | `data` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 1454・2028・2038 | 残す（2026-10-22） |
| / データの時点: | `data_as_of` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1776・1776 | 残す（2026-10-22） |
| — | `date` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1138 | 残す（2026-10-22） |
| — | `description` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 2645 | 残す（2026-10-22） |
| — | `deviation_pct` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1822 | 残す（2026-10-22） |
| 有効 | `effective` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1127・1129・1530・1530 | 残す（2026-10-22） |
| — | `entries` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 937・996 | 残す（2026-10-22） |
| — | `entry_condition` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 2478・2555 | 残す（2026-10-22） |
| ⚠ KPI未設定 | `entry_date` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1226・1269・1316・1712 | 残す（2026-10-22） |
| — | `entry_price` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1100・1100・1227・1270 | 残す（2026-10-22） |
| 投資テーゼ | `entry_story` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1710・2537 | 残す（2026-10-22） |
| — | `events` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1136 | 残す（2026-10-22） |
| AI視点 | `exit_condition` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1273・1273・1694・2479 | 残す（2026-10-22） |
| ⚠ 楽観バイアス警告 | `exit_distance` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1147・1669・1749 | 残す（2026-10-22） |
| エグジット条件との距離感 | `exit_distance_reason` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1148・1670・1789 | 残す（2026-10-22） |
| AI視点 | `exit_guide` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1694・1711・2538 | 残す（2026-10-22） |
| EX閾値: | `exit_threshold` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 2648 | 残す（2026-10-22） |
| >取得日時: | `fetched_at` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 2427 | 残す（2026-10-22） |
| ' + esc(d.quarter \|\| '') + ' / 提出日: ' +  | `filing_date` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1535・2364 | 残す（2026-10-22） |
| レビュー予測 → | `forecast_target` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1837 | 残す（2026-10-22） |
| — | `from` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 770・1880 | 残す（2026-10-22） |
| 1年後 | `future_values` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1167・1174・1499・2140 | 残す（2026-10-22） |
| — | `generated_at` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1739・1739 | 残す（2026-10-22） |
| 指定された四半期のレビューが見つかりません。 | `health_score` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1087・1238・1238・1327 | 残す（2026-10-22） |
| — | `health_score_at_action` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1908・1908 | 残す（2026-10-22） |
| — | `holding_period` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 2480・2557 | 残す（2026-10-22） |
| — | `intrinsic_value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1556・1556 | 残す（2026-10-22） |
| — | `intrinsic_value_per_share` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1021 | 残す（2026-10-22） |
| ▶ Item 4 原文（English）を表示 | `item4_excerpt` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 2415・2422 | 残す（2026-10-22） |
| 有効 | `item4_excerpt_ja` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1532・1537・1537・2407 | 残す（2026-10-22） |
| — | `key` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json`<br>`docs/portfolio/tail/data/review_queue.json` | 816・824・1511・1513 | 残す（2026-10-22） |
| シナリオ根拠</div><div style= | `key_assumptions` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2229・2330 | 残す（2026-10-22） |
| — | `kpi_current` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2246 | 残す（2026-10-22） |
| — | `kpi_forecast_available` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1807 | 残す（2026-10-22） |
| 1年後 | `kpi_forecasts` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2245・2284・2285 | 残す（2026-10-22） |
| — | `kpi_format` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2248 | 残す（2026-10-22） |
| — | `kpi_layer1_keys` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2247 | 残す（2026-10-22） |
| KPIデータ読込中... | `kpis` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/journal.json` | 1221・1221・1449・2026 | 残す（2026-10-22） |
| 前提 | `label` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1138・2214・2318 | 残す（2026-10-22） |
| — | `marked` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1136 | 残す（2026-10-22） |
| — | `matchable` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1807 | 残す（2026-10-22） |
| — | `material_weaknesses` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 2370・2370・2371 | 残す（2026-10-22） |
| — | `name` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 2642 | 残す（2026-10-22） |
| — | `new_thesis` | 画面の中で作る値 | 2009 | 残す（2026-10-22） |
| 他' + conMore + '件 | `next_kpis` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1644・1752 | 残す（2026-10-22） |
| 読み込み中… | `ok` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 868・874・896・902 | 残す（2026-10-22） |
| — | `old_thesis` | 画面の中で作る値 | 2008 | 残す（2026-10-22） |
| 最終営業利益率 | `operating_margin` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 2208 | 残す（2026-10-22） |
| ⚠ 楽観バイアス警告 | `optimism_bias_warning` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1117・1648・1649・1649 | 残す（2026-10-22） |
| — | `positions` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 871・996 | 残す（2026-10-22） |
| — | `positives` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1634・1636・1741 | 残す（2026-10-22） |
| — | `predicted` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1829 | 残す（2026-10-22） |
| — | `predictions` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1816 | 残す（2026-10-22） |
| — | `price` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1906・1906・1999 | 残す（2026-10-22） |
| — | `proposed_kpis` | この段階の書き手あり<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2630・2693 | 残す（2026-10-22） |
| — | `q` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1619・1626 | 残す（2026-10-22） |
| KPIデータなし | `quarter` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 971・971・974・981 | 残す（2026-10-22） |
| 読み込み中… | `quarters` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 1400・1400・1400・2450 | 残す（2026-10-22） |
| — | `queue` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 965 | 残す（2026-10-22） |
| — | `rationale` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2221・2324 | 残す（2026-10-22） |
| — | `reason` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1920 | 残す（2026-10-22） |
| — | `recommendation` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1088・1239・1328・1563 | 残す（2026-10-22） |
| 関連: | `related_exit_condition` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 2649 | 残す（2026-10-22） |
| レビュー予測 → | `review_quarter` | この段階の書き手あり<br>`docs/portfolio/tail/data/prediction_history.json` | 1837 | 残す（2026-10-22） |
| — | `revised_item` | 画面の中で作る値 | 2007 | 残す（2026-10-22） |
| — | `risk_factors` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 2230・2331 | 残す（2026-10-22） |
| — | `scenario` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1807 | 残す（2026-10-22） |
| レビューデータなし | `scenarios` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2108 | 残す（2026-10-22） |
| — | `shares` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 999・1000・1000・1004 | 残す（2026-10-22） |
| — | `significant_deficiencies` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 2392・2392・2393 | 残す（2026-10-22） |
| ソース: | `source` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 2650 | 残す（2026-10-22） |
| 指定された四半期のレビューが見つかりません。 | `stage1` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1084・1237・1326・1561 | 残す（2026-10-22） |
| レビューデータなし | `stage2` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2107 | 残す（2026-10-22） |
| workflow_dispatch失敗 ( | `status` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 886・890・965・1052 | 残す（2026-10-22） |
| — | `strategy_name` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1290・1312・1585・2477 | 残す（2026-10-22） |
| — | `summary` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 1185・1655・1781 | 残す（2026-10-22） |
| — | `tags` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1909 | 残す（2026-10-22） |
| — | `tanuki_score` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1023 | 残す（2026-10-22） |
| — | `target` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1425・1949・2624 | 残す（2026-10-22） |
| ターミナル成長率 | `terminal_growth` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2204 | 残す（2026-10-22） |
| 投資テーゼ | `thesis` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 1312・1585・1709・2536 | 残す（2026-10-22） |
| 最終ログ: | `ticker` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 879・879・887・891 | 残す（2026-10-22） |
| ログ未登録 | `timestamp` | この段階の書き手あり<br>`docs/portfolio/tail/data/journal.json`<br>`docs/portfolio/tail/data/positions/{T}_thesis.json` | 944・954・1904 | 残す（2026-10-22） |
| 最終ログ: | `type` | この段階の書き手あり<br>`docs/portfolio/tail/data/ctrl/{T}/index.json`<br>`docs/portfolio/tail/data/ctrl/{T}/latest.json` | 945・1053・1064・1064 | 残す（2026-10-22） |
| — | `unit` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1459・2041 | 残す（2026-10-22） |
| — | `upside_percent` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 1022・1108・1109・1231 | 残す（2026-10-22） |
| — | `v` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 1605・1610・1611・1615 | 残す（2026-10-22） |
| 📝 判断ログ登録 — | `value` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 774・836・837・856 | 残す（2026-10-22） |
| — | `values` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/ctrl/{T}/index.json` | 885・889・995・1051 | 残す（2026-10-22） |
| 警戒: | `warning_threshold` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi/{T}_layer2.json` | 2647 | 残す（2026-10-22） |
| 加重成長率（使用値） | `weighted_growth` | この段階の書き手あり<br>`docs/portfolio/scenario/{T}/{sc_name}.json`<br>`docs/portfolio/tail/data/kpi_proposals/{T}_proposal.json` | 2200 | 残す（2026-10-22） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/portfolio/tail/decision_log.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| 共通テーマ。ページ内の<style>より前に読み、ページ側の :root の色を残す（NAV-LINK-INTEGRITY-1） | `entries`（この段階の書き手あり）<br>`from`（この段階の書き手あり）<br>`health_score_at_action`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`shares`（この段階の書き手あり）<br>`tags`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`timestamp`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |

### `docs/portfolio/tail/detail.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| 認証画面 | `from`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| アプリシェル（認証後に表示） | `all`（この段階の書き手あり）<br>`backfilled`（この段階の書き手あり）<br>`backfilled_note`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`bear`（この段階の書き手あり）<br>`bull`（この段階の書き手あり）<br>`call2`（この段階の書き手あり）<br>`company`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`concerns`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`data`（この段階の書き手あり）<br>`data_as_of`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`earnings_pending`（ほかの書き手あり）<br>`effective`（この段階の書き手あり）<br>`entry_condition`（この段階の書き手あり）<br>`entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`entry_story`（この段階の書き手あり）<br>`entry_story_progress`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`excerpt`（この段階の書き手あり）<br>`excerpt_ja`（この段階の書き手あり）<br>`exit_condition`（この段階の書き手あり）<br>`exit_distance`（この段階の書き手あり）<br>`exit_distance_reason`（この段階の書き手あり）<br>`exit_guide`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`five_perspectives`（この段階の書き手あり）<br>`form`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`health_score`（この段階の書き手あり）<br>`historical_analogy`（この段階の書き手あり）<br>`implication`（この段階の書き手あり）<br>`intrinsic_value`（この段階の書き手あり）<br>`intrinsic_value_per_share`（ほかの書き手あり）<br>`key`（この段階の書き手あり）<br>`key_assumptions`（この段階の書き手あり）<br>`kpi`（この段階の書き手あり）<br>`kpi_current`（この段階の書き手あり）<br>`kpi_forecasts`（この段階の書き手あり）<br>`kpi_format`（この段階の書き手あり）<br>`kpi_layer1_keys`（この段階の書き手あり）<br>`kpis`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`macro_implications`（この段階の書き手あり）<br>`marked`（この段階の書き手あり）<br>`market_attention`（この段階の書き手あり）<br>`match`（この段階の書き手あり）<br>`material_weaknesses`（この段階の書き手あり）<br>`next_kpis`（この段階の書き手あり）<br>`next_review_focus`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`operating_margin_terminal`（この段階の書き手あり）<br>`optimism_bias_warning`（この段階の書き手あり）<br>`outcome`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`positions`（この段階の書き手あり）<br>`positives`（この段階の書き手あり）<br>`quarter`（この段階の書き手あり）<br>`queue`（この段階の書き手あり）<br>`recommendation`（この段階の書き手あり）<br>`revenue_growth_y1`（この段階の書き手あり）<br>`revenue_growth_y2`（この段階の書き手あり）<br>`revenue_growth_y3`（この段階の書き手あり）<br>`risk_factors`（この段階の書き手あり）<br>`scenarios`（この段階の書き手あり）<br>`significant_deficiencies`（この段階の書き手あり）<br>`similarity`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`stage1`（この段階の書き手あり）<br>`stage2`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`strategy_name`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`thesis`（この段階の書き手あり）<br>`thesis_questions`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`title`（ほかの書き手あり）<br>`type`（この段階の書き手あり）<br>`unit`（この段階の書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`url`（この段階の書き手あり）<br>`val`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （区画を決められない） | `base_intrinsic_value`（この段階の書き手あり）<br>`future_values`（この段階の書き手あり）<br>`kpi_forecasts`（この段階の書き手あり） |  |

### `docs/portfolio/tail/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| ── Auth screen ── | `all`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`bear`（この段階の書き手あり）<br>`bull`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`effective`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`exit_distance`（この段階の書き手あり）<br>`exit_distance_reason`（この段階の書き手あり）<br>`from`（この段階の書き手あり）<br>`future_values`（この段階の書き手あり）<br>`health_score`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`marked`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`optimism_bias_warning`（この段階の書き手あり）<br>`positions`（この段階の書き手あり）<br>`recommendation`（この段階の書き手あり）<br>`stage1`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`value`（この段階の書き手あり）<br>`values`（この段階の書き手あり） |  |
| ── Decision Log link ── | `entries`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`timestamp`（この段階の書き手あり）<br>`type`（この段階の書き手あり） |  |
| ── Usage flow guide ── | `add`（この段階の書き手あり）<br>`all`（この段階の書き手あり）<br>`entry_condition`（この段階の書き手あり）<br>`entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`entry_story`（この段階の書き手あり）<br>`exit_condition`（この段階の書き手あり）<br>`exit_guide`（この段階の書き手あり）<br>`holding_period`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`positions`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`strategy_name`（この段階の書き手あり）<br>`thesis`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`timestamp`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`values`（この段階の書き手あり） |  |
| ── Detail Modal ─────────────────────────────────── | `Y1_growth`（この段階の書き手あり）<br>`Y2_growth`（この段階の書き手あり）<br>`Y3_growth`（この段階の書き手あり）<br>`accuracy`（この段階の書き手あり）<br>`actual`（この段階の書き手あり）<br>`add`（この段階の書き手あり）<br>`all`（この段階の書き手あり）<br>`assumptions`（この段階の書き手あり）<br>`backfilled`（この段階の書き手あり）<br>`backfilled_note`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`base_intrinsic_value`（この段階の書き手あり）<br>`bear`（この段階の書き手あり）<br>`bull`（この段階の書き手あり）<br>`call2`（この段階の書き手あり）<br>`concerns`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`data`（この段階の書き手あり）<br>`data_as_of`（この段階の書き手あり）<br>`deviation_pct`（この段階の書き手あり）<br>`effective`（この段階の書き手あり）<br>`entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`entry_story`（この段階の書き手あり）<br>`exit_condition`（この段階の書き手あり）<br>`exit_distance`（この段階の書き手あり）<br>`exit_distance_reason`（この段階の書き手あり）<br>`exit_guide`（この段階の書き手あり）<br>`fetched_at`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`forecast_target`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`health_score`（この段階の書き手あり）<br>`intrinsic_value`（この段階の書き手あり）<br>`item4_excerpt`（この段階の書き手あり）<br>`item4_excerpt_ja`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`key_assumptions`（この段階の書き手あり）<br>`kpi_current`（この段階の書き手あり）<br>`kpi_forecast_available`（この段階の書き手あり）<br>`kpi_forecasts`（この段階の書き手あり）<br>`kpi_format`（この段階の書き手あり）<br>`kpi_layer1_keys`（この段階の書き手あり）<br>`kpis`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`matchable`（この段階の書き手あり）<br>`material_weaknesses`（この段階の書き手あり）<br>`next_kpis`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`operating_margin`（この段階の書き手あり）<br>`optimism_bias_warning`（この段階の書き手あり）<br>`positives`（この段階の書き手あり）<br>`predicted`（この段階の書き手あり）<br>`predictions`（この段階の書き手あり）<br>`q`（ほかの書き手あり）<br>`quarter`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり）<br>`rationale`（この段階の書き手あり）<br>`recommendation`（この段階の書き手あり）<br>`review_quarter`（この段階の書き手あり）<br>`risk_factors`（この段階の書き手あり）<br>`scenario`（この段階の書き手あり）<br>`scenarios`（この段階の書き手あり）<br>`significant_deficiencies`（この段階の書き手あり）<br>`stage1`（この段階の書き手あり）<br>`stage2`（この段階の書き手あり）<br>`strategy_name`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`target`（この段階の書き手あり）<br>`terminal_growth`（この段階の書き手あり）<br>`thesis`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`unit`（この段階の書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`v`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`weighted_growth`（この段階の書き手あり） |  |
| ── Journal Modal ───────────────────────────────── | `target`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| entry / exit 追加項目 | `value`（この段階の書き手あり） |  |
| thesis_revision 追加項目 | `health_score`（この段階の書き手あり）<br>`new_thesis`（画面の中で作る値）<br>`ok`（この段階の書き手あり）<br>`old_thesis`（画面の中で作る値）<br>`price`（この段階の書き手あり）<br>`revised_item`（画面の中で作る値）<br>`shares`（この段階の書き手あり）<br>`stage1`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| ── KPI Setup Modal ──────────────────────────────── | `add`（この段階の書き手あり）<br>`auto_fetchable`（この段階の書き手あり）<br>`description`（この段階の書き手あり）<br>`exit_threshold`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`proposed_kpis`（この段階の書き手あり）<br>`related_exit_condition`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`target`（この段階の書き手あり）<br>`warning_threshold`（この段階の書き手あり） |  |
| （JSで作る要素 #core-tbody） | `entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`health_score`（この段階の書き手あり）<br>`kpis`（この段階の書き手あり）<br>`recommendation`（この段階の書き手あり）<br>`stage1`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`upside_percent`（ほかの書き手あり） |  |
| （JSで作る要素 #db-ctrl-zone） | `effective`（この段階の書き手あり）<br>`filing_date`（この段階の書き手あり）<br>`item4_excerpt_ja`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`quarter`（この段階の書き手あり）<br>`quarters`（この段階の書き手あり） |  |
| （JSで作る要素 #db-dcf-zone） | `all`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`bear`（この段階の書き手あり）<br>`bull`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`future_values`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`ok`（この段階の書き手あり） |  |
| （JSで作る要素 #db-kpi-zone） | `data`（この段階の書き手あり）<br>`kpis`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`quarter`（この段階の書き手あり）<br>`unit`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （JSで作る要素 #jnl-filter-ticker） | `from`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （JSで作る要素 #jnl-filter-type） | `health_score_at_action`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`shares`（この段階の書き手あり）<br>`tags`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`timestamp`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （JSで作る要素 #kpi-add-desc） | `value`（この段階の書き手あり） |  |
| （JSで作る要素 #kpi-add-exit） | `value`（この段階の書き手あり） |  |
| （JSで作る要素 #kpi-add-name） | `proposed_kpis`（この段階の書き手あり） |  |
| （JSで作る要素 #kpi-add-src） | `value`（この段階の書き手あり） |  |
| （JSで作る要素 #kpi-add-warn） | `value`（この段階の書き手あり） |  |
| （JSで作る要素 #sat-tbody） | `current_price`（この段階の書き手あり）<br>`entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`exit_condition`（この段階の書き手あり）<br>`strategy_name`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり） |  |
| （区画を決められない） | `all`（この段階の書き手あり）<br>`avg_cost`（ほかの書き手あり）<br>`base_intrinsic_value`（この段階の書き手あり）<br>`brokers`（ほかの書き手あり）<br>`components`（この段階の書き手あり）<br>`current_price`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`entry_condition`（この段階の書き手あり）<br>`entry_date`（この段階の書き手あり）<br>`entry_price`（この段階の書き手あり）<br>`exit_condition`（この段階の書き手あり）<br>`future_values`（この段階の書き手あり）<br>`holding_period`（この段階の書き手あり）<br>`intrinsic_value_per_share`（ほかの書き手あり）<br>`kpi_forecasts`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`positions`（この段階の書き手あり）<br>`quarter`（この段階の書き手あり）<br>`queue`（この段階の書き手あり）<br>`shares`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`strategy_name`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`values`（この段階の書き手あり） |  |

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | TAILか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。TAILのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | TAILを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）・AI（Grok）の呼び方（APIの宛先・再試行）（1）・比較・集計から外すレビュー（superseded・skipped_old・後付け・対象より後の期）（1）

## 本番外のコード（src/tail）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（12ファイル・6,206行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `edgar_rss_monitor.py` | 672 | `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | `common/sec_data/report_consistency_check.py`<br>`src/market/market_pulse/sector_rotation.py` | — | 7件 |
| `kpi_proposer.py` | 826 | — | `common/sec_data/report_consistency_check.py` | — | 1件 |
| `prediction_tracker.py` | 221 | `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | — | — | 3件 |
| `quarterly_review_generator.py` | 1,853 | `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | `common/sec_data/report_consistency_check.py` | — | 6件 |
| `review_status.py` | 121 | — | — | `src/tail/prediction_tracker.py`<br>`src/tail/quarterly_review_generator.py`<br>`src/tail/tail_dcf_bridge.py` | 2件 |
| `sec_ctrl_fetcher.py` | 297 | `.github/workflows/TANUKI_TAIL_SEC_Ctrl.yml` | — | `src/tail/sec_items_fetcher.py` | 3件 |
| `sec_items_fetcher.py` | 455 | `.github/workflows/TANUKI_TAIL_SEC_Items.yml` | — | — | 3件 |
| `tail_dcf_bridge.py` | 349 | `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | — | `src/tail/quarterly_review_generator.py` | 3件 |
| `text_kpi_extractor.py` | 400 | `.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | — | — | 1件 |
| `thesis_utils.py` | 48 | — | — | `src/tail/kpi_proposer.py`<br>`src/tail/quarterly_review_generator.py` | 0件 |
| `workflow_write.py` | 230 | `.github/workflows/TANUKI_TAIL_Position_Write.yml` | — | — | 1件 |
| `xbrl_segment_fetcher.py` | 734 | `.github/workflows/TANUKI_TAIL_KPI_Update.yml`<br>`.github/workflows/TANUKI_TAIL_RSS_Monitor.yml` | — | `src/tail/kpi_proposer.py` | 3件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
