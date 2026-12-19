# Portfolio（src/portfolio・docs/portfolio）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`portfolio_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/portfolio/index.html`・`docs/portfolio/tail/`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-23、Koichiさんの判断）。theme_config.json（config/・docs/）を消し、discover_config.json の各銘柄の themes を消した。history.json・portfolio.json・discover_config.json は残す（discover_config.json は後の [[HOLDINGS-SINGLE-SOURCE-1]] で削除）。history.json の合計9キーは日ごとの記録で作り直せないため残す（下の注記）。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 2（ファイル 2・人が見るもの 0）／読み手0件 0／テストだけ 0／1件 0／2件以上 2／規則の二重 0（検出式 12種のうち。Portfolioのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 39（この段階の書き手あり 18・ほかの書き手あり 21・画面の中で作る値 0・**書き手なし 0**）／書き手があるのに誰も読まないキー **5**（今の書き手のコードに無いキー 0 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 2件／解決できた読み込み 8件＋ファイル名で当たった行 10件（10.0%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `src/universe/fear_regime.py` 行 120（`docs/portfolio/data/history.json`）: `if not (p / "history.json").exists() or not (p / "score_history.json").exists():`
- `src/universe/fear_regime.py` 行 122（`docs/portfolio/data/history.json`）: `rows = sorted((r["date"][:10], r["upside_percent"], r["intrinsic_value_per_share"]) for r in _jl(p / "history.json")`

## 消したもの（段階2、2026-10-23）

- `docs/portfolio/data/theme_config.json`: 削除（2026-10-23、Koichiさんの判断）。元の config/theme_config.json も消し、Discover_Config_Sync.yml の写しと rcc の同期の確認（CHECK-32）の組も外した。docs/ の写しを読むのは CHECK-32 だけで、画面は読んでいなかった（画面の color・label は画面の中の PHASE_CFG の値）
- `docs/portfolio/data/discover_config.json（と元の config/discover_config.json・Discover_Config_Sync.yml・rcc の CHECK-32）`: 削除（2026-10-23、Koichiさんの判断、[[HOLDINGS-SINGLE-SOURCE-1]]）。保有の正を portfolio.json にし、画面は区分「保有中」を読まなくなった。区分の監視中・休眠とメモを読むコードは登録の検証（register_ticker.py の Step 6・registration_validator.py の P1-Step6・P4）のほかに無かった。休眠（BBAI）は cik_lookup.csv の status の dormant に移した

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 2件以上 | `docs/portfolio/data/history.json`<br>（1ファイル） | 日ごとの資産のスナップショット（snapshot.py が portfolio.json と common/market_data/daily の確定した終値〔株価・JPY=X〕から作って追記。株価の日付 price_date・古さ stale_days を持ち、取れない日の合計は null）。Portfolioの画面の推移が読む | `backfill_history_prices.py:main`<br>`snapshot.py:main` | 2・テスト1 | portfolio/index.html（直接） | 効く: Portfolioの画面 | — | 残す（2026-10-23） |
| 2件以上 | `docs/portfolio/data/portfolio.json`<br>（1ファイル） | 証券会社ごとの保有（銘柄・株数・取得単価・現金）。**コードの書き手は無い（人の入力）**: 管理のページ（2026-10-21に削除）の代わりに、CLAUDE_CODE_START.md「管理の操作の手順」の「ポートフォリオを変えて」でClaude Codeが直接編集する。最後の更新は2026-06-03。Portfolioの画面・snapshot.py・TAIL（取得単価・画面）・System Health（保有の無い監視銘柄）・Market Pulse（監視銘柄）が読む |  | 15・テスト12 | market-monitor/market-pulse/index.html（経由）<br>market-monitor/market-pulse/postmortem.html（経由）<br>portfolio/index.html（直接）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 保有銘柄の監視（TANUKI TAIL）・Portfolioの画面・TANUKI TAILの画面（保有銘柄の監視） | AS-IS-264・AS-IS-391・AS-IS-393・AS-IS-469 | 残す（2026-10-23） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|

## 読み手の内訳

### `docs/portfolio/data/history.json`（2件以上）
- 起動元: .github/workflows/TANUKI_Score_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `notes`(2)・`snapshots`(3)
- Python・保存済みファイル: `src/portfolio/backfill_history_prices.py` 行 19
- JS・HTML・保存済みファイル: `docs/portfolio/index.html` 行 215
- テスト・保存済みファイル: `tests/test_portfolio_price_source.py` 行 90

### `docs/portfolio/data/portfolio.json`（2件以上）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `brokers`(11)・`last_updated`(2)
- Python・保存済みファイル: `common/ai_reference/bear_story_build.py` 行 290・319・324（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `common/filing_text/store.py` 行 59・65（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `common/risk_marks.py` 行 489・493（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `common/sec_data/fetcher.py` 行 355・446・448（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `common/sec_data/report_consistency_check.py` 行 1938・1940・3534・3758（経由 `common/sec_data/report_consistency_check.py::_check_holdings_vs_theses`）
- Python・保存済みファイル: `common/system_health.py` 行 54・740・787・1284・1330・1375・1587・1603・1605・1607・1712（経由 `common/system_health.py::_portfolio_tickers`、`src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `scripts/filing_text_rebuild.py` 行 19・50（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 1592・1626・2008・2010・2034（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_page.py` 行 106・148・159・164・170（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `src/market/market_pulse/sector_rotation.py` 行 229・272（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- Python・保存済みファイル: `src/portfolio/snapshot.py` 行 18・23・151（経由 `src/portfolio/snapshot.py::main`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 61・365・1620・1817・1853（経由 `src/tail/quarterly_review_generator.py::get_avg_cost`）
- Python・保存済みファイル: `tools/sim/sim.py` 行 32・66・213・245・303（経由 `tools/sim/sim.py::holdings`）
- JS・HTML・保存済みファイル: `docs/portfolio/index.html` 行 212
- JS・HTML・保存済みファイル: `docs/portfolio/tail/index.html` 行 989
- テスト・保存済みファイル: `tests/test_bear_story.py` 行 89・93・96・99・104・105・106・109（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- テスト・保存済みファイル: `tests/test_check41_registration_ng.py` 行 89（経由 `common/sec_data/report_consistency_check.py::_check_holdings_vs_theses`）
- テスト・保存済みファイル: `tests/test_filing_text.py` 行 100・105（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- テスト・保存済みファイル: `tests/test_market_pulse_sector_rotation.py` 行 109
- テスト・保存済みファイル: `tests/test_registration_consistency_gate.py` 行 65・72・78・83（経由 `common/sec_data/report_consistency_check.py::_check_holdings_vs_theses`）
- テスト・保存済みファイル: `tests/test_report_consistency_check.py` 行 1624
- テスト・保存済みファイル: `tests/test_risk_marks.py` 行 89・91・95・187・190（経由 `src/market/market_pulse/sector_rotation.py::watch_tickers`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_portfolio_tickers`）
- テスト・保存済みファイル: `tests/test_sim_tools.py` 行 47・49（経由 `tools/sim/sim.py::holdings`）
- テスト・保存済みファイル: `tests/test_system_health_ticker_audit.py` 行 71・80・88・96・106・114・120・133・141・154・165・174 ほか6（経由 `common/system_health.py::_portfolio_tickers`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_portfolio_tickers`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::get_avg_cost`）
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/postmortem_page.py → docs/market-monitor/market-pulse/data/postmortem/index.json））: `docs/market-monitor/market-pulse/postmortem.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

## 画面の項目

画面（`docs/portfolio/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `cash_usd`（`docs/portfolio/data/history.json`）: 残す（記録）: 作り直せない。日ごとの資産の合計（snapshot.py がその日の株価・為替・保有で作る）
- `equity_usd`（`docs/portfolio/data/history.json`）: 残す（記録）: 作り直せない。日ごとの資産の合計（snapshot.py がその日の株価・為替・保有で作る）
- `total_cash_jpy`（`docs/portfolio/data/history.json`）: 残す（記録）: 作り直せない。日ごとの資産の合計（snapshot.py がその日の株価・為替・保有で作る）
- `total_equity_jpy`（`docs/portfolio/data/history.json`）: 残す（記録）: 作り直せない。日ごとの資産の合計（snapshot.py がその日の株価・為替・保有で作る）
- `total_pnl_jpy`（`docs/portfolio/data/history.json`）: 残す（記録）: 作り直せない。日ごとの資産の合計（snapshot.py がその日の株価・為替・保有で作る）

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

なし

### `docs/portfolio/index.html`（39項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `all` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 349 | 残す（2026-10-23） |
| — | `avg_cost` | この段階の書き手あり<br>`docs/portfolio/data/portfolio.json` | 326・422 | 残す（2026-10-23） |
| — | `base` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 383 | 残す（2026-10-23） |
| — | `brokers` | この段階の書き手あり<br>`docs/portfolio/data/history.json`<br>`docs/portfolio/data/portfolio.json` | 310 | 残す（2026-10-23） |
| — | `cash` | この段階の書き手あり<br>`docs/portfolio/data/portfolio.json` | 319・428・429・494 | 残す（2026-10-23） |
| — | `components` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 382・424 | 残す（2026-10-23） |
| — | `count` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/tickers.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 742 | 残す（2026-10-23） |
| — | `current_price` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 382・424 | 残す（2026-10-23） |
| — | `date` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 797 | 残す（2026-10-23） |
| — | `from` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json` | 180 | 残す（2026-10-23） |
| — | `funda_score` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 404・583 | 残す（2026-10-23） |
| — | `intrinsic_value_per_share` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 383・384 | 残す（2026-10-23） |
| — | `key` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 200 | 残す（2026-10-23） |
| 陶酔期 | `label` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 522・602・611・611 | 残す（2026-10-23） |
| — | `last_updated` | この段階の書き手あり<br>`docs/portfolio/data/portfolio.json` | 307・307 | 残す（2026-10-23） |
| メモ | `memo` | この段階の書き手あり<br>`docs/portfolio/data/portfolio.json` | 331・331・523・523 | 残す（2026-10-23） |
| — | `monthly` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 381・381・577・577 | 残す（2026-10-23） |
| — | `name` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/portfolio/tail/data/mda/ADBE/latest.json` | 429・491 | 残す（2026-10-23） |
| — | `positions` | この段階の書き手あり<br>`docs/portfolio/data/history.json`<br>`docs/portfolio/data/portfolio.json` | 323・422・423 | 残す（2026-10-23） |
| 株価の日付: 不明（取得できず） | `price_date` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 258・259 | 残す（2026-10-23） |
| 株価が取れない銘柄: | `price_missing` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 261・261 | 残す（2026-10-23） |
| — | `scenario_valuations` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 383 | 残す（2026-10-23） |
| — | `shares` | この段階の書き手あり<br>`docs/portfolio/data/history.json`<br>`docs/portfolio/data/portfolio.json` | 325・422・425 | 残す（2026-10-23） |
| — | `snapshots` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 296・787 | 残す（2026-10-23） |
| — | `stage_label` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 386・578・610 | 残す（2026-10-23） |
| 株価: | `stale_days` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 259・259 | 残す（2026-10-23） |
| — | `status` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 291・293・294 | 残す（2026-10-23） |
| — | `substage_label` | ほかの書き手あり<br>`docs/value-monitor/hypecore/data/AAPL_poc.json`<br>`docs/value-monitor/hypecore/data/ABBV_poc.json` | 387 | 残す（2026-10-23） |
| — | `tanuki_score` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json` | 403・575 | 残す（2026-10-23） |
| 仕込みゾーン候補（TANUKI SCORE BUY判定 × 早期フェーズ・未保有 | `ticker` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/portfolio/tail/data/ctrl/ADBE/latest.json` | 510・510・665・666 | 残す（2026-10-23） |
| — | `tickers` | ほかの書き手あり<br>`docs/market-monitor/market-pulse/data/latest.json`<br>`docs/value-monitor/hypecore/data/tickers.json` | 293 | 残す（2026-10-23） |
| — | `timing_score` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 405・584 | 残す（2026-10-23） |
| — | `total_assets_jpy` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 798 | 残す（2026-10-23） |
| — | `total_assets_usd` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 798 | 残す（2026-10-23） |
| — | `total_pnl_usd` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 798 | 残す（2026-10-23） |
| — | `upside_percent` | ほかの書き手あり<br>`docs/value-monitor/tanuki_valuation/data/AAPL/latest.json`<br>`docs/value-monitor/tanuki_valuation/data/ABBV/latest.json` | 385・582 | 残す（2026-10-23） |
| — | `usdjpy` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 297・297 | 残す（2026-10-23） |
| ドル円: | `usdjpy_date` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 260・260 | 残す（2026-10-23） |
| — | `value` | この段階の書き手あり<br>`docs/portfolio/data/history.json` | 184・291・293・294 | 残す（2026-10-23） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/portfolio/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| ── Auth screen ── | `from`（ほかの書き手あり）<br>`key`（ほかの書き手あり）<br>`value`（この段階の書き手あり） |  |
| ── Main content ── | `all`（ほかの書き手あり）<br>`avg_cost`（この段階の書き手あり）<br>`base`（ほかの書き手あり）<br>`brokers`（この段階の書き手あり）<br>`cash`（この段階の書き手あり）<br>`components`（ほかの書き手あり）<br>`count`（ほかの書き手あり）<br>`current_price`（ほかの書き手あり）<br>`funda_score`（ほかの書き手あり）<br>`intrinsic_value_per_share`（ほかの書き手あり）<br>`label`（ほかの書き手あり）<br>`last_updated`（この段階の書き手あり）<br>`memo`（この段階の書き手あり）<br>`monthly`（ほかの書き手あり）<br>`name`（ほかの書き手あり）<br>`positions`（この段階の書き手あり）<br>`price_date`（この段階の書き手あり）<br>`price_missing`（この段階の書き手あり）<br>`scenario_valuations`（ほかの書き手あり）<br>`shares`（この段階の書き手あり）<br>`snapshots`（この段階の書き手あり）<br>`stage_label`（ほかの書き手あり）<br>`stale_days`（この段階の書き手あり）<br>`status`（ほかの書き手あり）<br>`substage_label`（ほかの書き手あり）<br>`tanuki_score`（ほかの書き手あり）<br>`ticker`（ほかの書き手あり）<br>`tickers`（ほかの書き手あり）<br>`timing_score`（ほかの書き手あり）<br>`upside_percent`（ほかの書き手あり）<br>`usdjpy`（この段階の書き手あり）<br>`usdjpy_date`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| （JSで作る要素 #history-plotly） | `date`（この段階の書き手あり）<br>`snapshots`（この段階の書き手あり）<br>`total_assets_jpy`（この段階の書き手あり）<br>`total_assets_usd`（この段階の書き手あり）<br>`total_pnl_usd`（この段階の書き手あり） |  |

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | Portfolioか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。Portfolioのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | Portfolioを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）

## 本番外のコード（src/portfolio）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

### `src/portfolio`（1ファイル・104行）

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト | 残す／消す／移す |
|---|---|---|---|---|---|---|
| `backfill_history_prices.py` | 104 | — | — | — | `tests/test_portfolio_price_source.py` | 残す（2026-10-23） |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
