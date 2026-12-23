# 消せるものの洗い出し（2026-12-19）と、消したものの復元の手がかり

方法: ①`docs/architecture/output_inventory/*_layer.json` の13層の `outputs[]`（読み手 `readers`・`readers_compute`・画面 `screens`）を機械で絞った。②`vulture`（venv に入れた。common・src・scripts・tools・browser_checks・tests、信頼度60%以上）で候補を出し、`git grep -w` で他の参照（コード・ワークフロー・文書）を数えた。③git 管理の全 `.py`（テスト除く）を、ファイル名が他のコード・yml・sh・html・js に1度も出てこないかで調べた。④関数の本体が同じ形（AST が同じ）のものと、同名で3か所以上にあるものを調べた。行数は `wc -l`・関数の始めと終わりの行から。

## 1. 出力の一覧（CHECK-INV）で、読み手が System Health などの検査だけの出力

13層のうち該当は2か所だけ（読み手0件で画面も無いものは0件。`f3_zero_reader` の4名〈`spac_shell_detection_log`・`share_unit_fix_log`・`fields_missing`・`market_data_violations_log`〉は書き込みが既に削除済みで、残るのはコードの注記だけ）。

| 出力 | 読み手 | 実体 | 消した場合 | 影響 |
|---|---|---|---|---|
| `common/sec_data/data/{T}/bs_identity_violations_log.json`（7d で削除済み）・`fy_collision_log.json`・`fy_tag_mismatch_log.json`・`fye_boundary_collision_log.json`（各103ファイル） | `report_consistency_check.py`（rcc）の読み関数4つ＋CHECK-41系・`tests/test_check41_registration_ng.py`・`tests/test_registration_consistency_gate.py` | 計約 181 KB・412ファイル。書き手は `parser.py` | 書き込み（parser）と読み関数4つ・該当の検査・テスト2本の直し。コードで約 120〜180 行（読み関数＋検査の分岐＋書く側）＋データ412ファイル | rcc の検査（CHECK-41 の登録の整合）が弱くなる。**消すなら検査も同時に不要か決める**（Koichiさん・チャット側の判断）。parser の出力は変わるが、計算には使われていない |
| `common/_health_history.json`（1ファイル） | `system_health.py`・`health_history.py`・`System_Health.yml` | System Health 自身の履歴 | **消さない**。System Health の機能そのもの（検査だけが読み手で正しい） | — |

注: 上の行数は読み関数・分岐を数えた概算で、消す前の STEP 0 で数え直す。

## 2. どこからも呼ばれていない関数・モジュール（vulture＋動的・ワークフローの確認）

vulture の関数・メソッド候補は29（テストの補助関数含む、計 332 行）。`git grep` で確かめて分けた。

**消してよい見込み（コード・ワークフロー・動的な呼び出しのどれからも参照が無い）**

| 候補 | 行数 | 参照 | 影響する読み手・テスト |
|---|---|---|---|
| `common/sec_data/instance_reader.py::add_missing_filings` | 15 | 定義だけ | なし |
| `common/sec_data/fetcher.py::_get_latest_accn` | 15 | 文書の言及2のみ | なし |
| `common/sec_data/fetcher.py::SECFetcher.fetch_all` | 32 | 文書とインベントリの言及だけ（呼び出し元は無い） | なし。ワークフローは銘柄ごとの経路 |
| `common/sec_data/reader.py::get_annual`（22）・`get_quarterly_range`（29）・`get_eps_diluted`（6） | 57 | `common/sec_data/__init__.py` の使い方の例文（docstring）とインベントリだけ | なし。例文も書き直す |
| `common/sec_data/quarterly.py::_select_best_filing` | 6 | `fact_selection.py` の注釈の言及だけ | なし |
| `common/sec_data/registration_validator.py::count_warn` | 2 | 定義だけ | なし |
| `src/portfolio/snapshot.py::_nested_get` | 10 | 文書の言及だけ | なし |
| `src/value/adjusted_eps_analyzer/sector_classifier_v2.py::get_maturity_watch_items` | 9 | 文書の言及だけ | なし |
| `src/value/tanuki_valuation/pipeline.py::_load_hype_phase`（3）・`run_single`（2） | 5 | 文書・インベントリの言及だけ | なし |
| `src/tail/edgar_rss_monitor.py::get_core_tickers` | 20 | 文書の言及だけ（隣の関数のdocstringが比較に挙げている） | docstring の1文を直す |
| `src/market/market_pulse/collect_and_send.py::get_market_news` | 21 | 文書の言及だけ | 一覧の注記（`inventory_layers.py`）に名前が出る→作り直し |
| `browser_checks/check_macro_pulse.py::latest_known` | 8 | 定義だけ | なし |
| `scripts/inventory/inventory_analysis.py::importers` | 4 | 定義だけ | なし |
| `browser_checks/local_site.py::log_message` | 2 | `http.server` の上書き（呼ばれる。**消さない**。静かにする目的） | 誤検出 |
| 小計（誤検出を除く） | 約 204 行 | | |

**消してはいけない（vulture の誤検出）**: `resolve_prompts_path`・`resolve_growth_options_config_path`・`resolve_maturity_config_path`・`resolve_segment_config_path`（計 53 行）は `report_consistency_check.py` の `_CONFIG_LOADER_REGISTRY` が `getattr(mod, entry["func"])` で名前から呼ぶ（動的）。`pytest_collection_finish`・テストの補助関数10本（約 90 行）は pytest が呼ぶ。`log_message` は上のとおり。

vulture の変数の候補55（`stonks_silo/analyzer.py` の結果の辞書の代入13・定数 `OUTSTANDING_GAP_MARK`・`LABEL`・`STEP_DAYS` など）は、辞書に書いて画面・JSON が読むものや、テストが読む定数が多く、機械では決められない。**この洗い出しでは消せるとしない**（個別の STEP 0 が要る）。

**ファイル名がどこにも出てこない（コード・yml・sh・html・js の参照が0、またはテストだけ）12ファイル 1,614行**

| ファイル | 行数 | 参照の状態 | 見立て |
|---|---|---|---|
| `src/subport/fg_level2_extended.py` | 390 | 文書の言及（旧経路の一覧）だけ。テストも無い | 旧経路の検証用。TANUKI との関係は無い。`fg_level2`（F&G Level2 のトレーダー、テスト中）の関連なので **Koichiさんの確認が要る**。`run_backtest` が `backtest.py`・`fg_level2_backtest.py` と3か所に同形（410行） |
| `browser_checks/check_valuation_chart_basis.py` | 203 | 手で動かす確認（`browser_checks/README.md`・CHAT_RULES の手順が名指し）。テストが1本参照 | 手順の道具。消さない（README の手順ごと消すなら別）（2026-12-19 に削除） |
| `browser_checks/check_signal_consistency_section.py` | 185 | 文書の言及だけ（FINDINGS・BACKLOG_DONE） | 役目を終えた可能性。`check_ticker` が `report_consistency_check.py` と同名（別の検査）。**消す前に README の手順を確認**（2026-12-19 に削除） |
| `tools/judgment_log.py` | 145 | `tests/test_judgment_log.py` が読む。文書あり | 人の判断の記録の道具（HUMAN_JUDGMENT_LOG_STEP0）。使い道の確認が要る |
| `browser_checks/check_fear_regime.py` | 117 | BACKLOG・履歴の言及だけ | 役目を終えた可能性（2026-12-19 に削除） |
| `tools/sim/daily_bar_refresh_compare.py` | 114 | `tools/sim/README.md` が STEP 0 の道具として言及。テスト無し | **STEP 0 のためだけ**（下の3）（2026-12-19 に削除） |
| `src/portfolio/backfill_history_prices.py` | 104 | 文書とテスト1本。ワークフローは無い | 手で動かす穴埋め。履歴の回復用に残す価値あり |
| `browser_checks/check_eps_revision_mark.py` | 96 | BACKLOG・インベントリの言及 | 画面の確認（手で）。役目を終えた可能性（2026-12-19 に削除） |
| `browser_checks/check_tanuki_score_undetermined.py` | 86 | `browser_checks/README.md` に載る | 手順の道具（2026-12-19 に削除） |
| `tools/count_close.py` | 81 | 終業の数を数える道具（PROJECT_STATUS の手順）。テスト1本 | **消さない** |
| `scripts/filing_text_rebuild.py` | 50 | 文書（インベントリ）だけ | 12-17 の filing_text の作り直しの手順の道具。必要な間は残す |
| `tools/sim/revert_noise.py` | 43 | 手順書（CLAUDE_CODE_PROCEDURES）が名指し | **消さない** |

## 3. tools/sim・scripts の、STEP 0 のためだけに作った道具

| ファイル | 行数 | 役目 | 見立て |
|---|---|---|---|
| `tools/sim/daily_bar_refresh_compare.py` | 114 | DAILY-BAR-REFRESH の STEP 0（日足の取り直しの前後比較） | 済んだ件の比較。消してよい見込み。README の1行も消す（2026-12-19 に削除） |
| `scripts/analysis/daily_intraday_rows_scan.py` | 123 | DAILY-BAR-REFRESH の STEP 0（日足の暫定の行の走査） | 同上。CHAT_RULES・CLAUDE_CODE_START が言及するので文書の直しが要る（2026-12-19 に削除） |
| `scripts/analysis/market_pulse_redesign.py` | 478 | MARKET_PULSE_REDESIGN の分析（文書6本が言及） | 設計の根拠の再現用。設計が済んでいれば消せる。**文書の言及が多く確認が要る**（2026-12-19 に削除） |
| `scripts/method_change_scope.py` | 262 | 計算方法の変更の scope（手順書で使う）→**消さない** | — |
| `tools/sim/sim.py`・`annual_layer3_apply.py`・`regen_derived.py`・`revert_noise.py` | 447 | 計算方法の変更の標準の手順 | **消さない** |

STEP 0 専用で消せる見込み: 114＋123＋478＝**715 行**（テスト無し。影響する読み手は文書の言及だけ）。

## 4. 同じ形の写し

- 本体が完全に同じ（AST 一致、8行以上）: `common/macro_data/fetcher.py::_load_json` と `common/market_data/fetcher.py::_load_json`（9行）、`kpi_proposer.py`・`quarterly_review_generator.py`・`text_kpi_extractor.py` の `extract_json_from_response`（9行×3。消せるのは重複分 27 行）。
- 同名で3か所以上の関数（名前が同じなだけで中身が違うものが多い）: `extract_json_from_response`（4か所、`fcf_outlier_ai.py` にも）・`call_grok`（5か所：`bear_story_build.py`・`kpi_proposer.py`・`quarterly_review_generator.py`・`text_kpi_extractor.py`・`fcf_outlier_ai.py`。呼び出しは `common/external_api.py` 経由に寄せ済みで、残るのは薄い包みと見える。**各54行、寄せられる見込みは約 30 行**）・`get_cik`（3か所：`tickers.py`・`xbrl_segment_fetcher.py`・`extract_key_facts.py`、計46行）・`build_discord_message`（3か所 111行）・`run_backtest`（3か所 410行）・`_default_store`（3か所 24行）・`start_server`（browser_checks 3本、42行）。
- 12-15 の逆DCF・12-17 の内部統制の型（同じ判定が2か所にある）は、この洗い出しの機械の検査（本体の一致・同名）では**見つからなかった**。新しい規則の二重は `common/reverse_growth.py` と画面の JS のように **言語をまたぐ**と AST では拾えない。CHECK-INV-3 の検出式（`KNOWN_DUPLICATE_RULES` は空）が拾うのは登録した型だけなので、**登録の無い二重は人の目で探すしかない**（この洗い出しの限界）。
- `check_ticker`（4か所 868行）は同名で別の検査。`build`（15か所）・`load`・`write` も同名で別物。

## 5. 今週増えた機能で、読み手が画面に付いていないもの

| 機能 | 行数（コード） | データの出力 | 画面の読み手 | UI共通化のチャットへのメモ |
|---|---|---|---|---|
| `event_marks`（出来事の印） | `common/event_marks.py` 159 | `docs/common/event_marks/` | **付いている**（`stock.html`・`tail/detail.html`・`tail/index.html`） | 画面が付いているので不要（引き渡しの記録は未確認） |
| `postmortem` | `src/market/market_pulse/postmortem_*.py`（3本）＋夜の実行 | `docs/market-monitor/market-pulse/postmortem.html` | **付いている**（`postmortem.html`・`index.html`） | 画面が付いているので不要 |
| `risk_marks`（リスクの印） | `common/risk_marks.py` 495 | `docs/common/risk_marks/{T}.json`（27銘柄） | **付いていない**（`stock.html` に `risk_marks` の文字は無い） | `docs/architecture/RISK_MARKS_UI_MEMO.md`（読むキーと順番）を渡した状態。案Aで `risk_factor_changes`・`liquidity` が増えた分も同じメモに追記済み（`bear-a-1`）。画面は UI共通化のチャットの作業 |
| `bear_story`（弱気の筋書き） | `common/ai_reference/bear_story_build.py` 325 | `docs/common/ai_reference/bear_story/{T}.json`（保有11銘柄） | **付いていない** | `RISK_MARKS_UI_MEMO.md` の「bear_story」の節（置き場・保有銘柄だけ・AI の文である旨）と EXPECTATIONS_INVESTING_STEP0 §9-5・9-8 に書いた。UI共通化のチャットが読んだかは記録に無い |
| `filing_text`（開示の本文の保存） | `common/filing_text/` 600（extract 319・store 280） | `common/filing_text/` 配下（27銘柄・240本。画面は読まない前提の土台） | 画面は読まない（`risk_marks`・`text_kpi_extractor`・`bear_story` の材料） | 画面は不要。読み手は上記3つのコード |
| `reverse_growth`（逆算の成長率、`expectations`） | `common/reverse_growth.py` 184 | TANUKI の出力 | **付いている**（`stock.html` の expectations） | 画面が付いているので不要 |

読み手が画面に付いていないのは `risk_marks`・`bear_story` の2つ（どちらも同じメモ `RISK_MARKS_UI_MEMO.md` に書いてある）。どちらも判定・理論株価・funda には入っていない参考表示で、画面が付くまでデータが毎回作られ続ける（`risk_marks` は27銘柄・`bear_story` は保有11銘柄の Grok の呼び出しがある）。

## 6. 合計と上位

消せる見込みの行数（コード）:

| 区分 | 行数 | 備考 |
|---|---|---|
| 呼ばれない関数（確実） | 約 204 | 2の表の誤検出を除く |
| STEP 0 専用の道具 | 715 | 3の3本 |
| 同形の写し（本体が同じ）の重複分 | 約 27〜57 | `extract_json_from_response` 重複2つ・`_load_json` 1つ、`call_grok` の薄い包みの寄せ（任意） |
| rcc だけが読む検査用ログ4種（書き手＋読み手） | 約 120〜180 ＋ データ412ファイル | 検査の扱いの判断が先 |
| **合計（確実＋STEP 0 専用＋重複）** | **約 950〜980 行** | 判断が要るもの（`fg_level2_extended` 390・`check_*` 手順の道具 約 690・rcc のログ）を足すと約 2,100〜2,300 行（2026-12-19 に削除） |

上位5件（行数順、消してよい見込み・判断が要るものを分けて）:
1. `scripts/analysis/market_pulse_redesign.py` 478（設計の根拠の再現。文書6本の言及を直す）（2026-12-19 に削除）
2. `src/subport/fg_level2_extended.py` 390（Koichiさんの確認が要る）（2026-12-19 に削除）
3. `scripts/analysis/daily_intraday_rows_scan.py`＋`tools/sim/daily_bar_refresh_compare.py` 237（STEP 0 専用）（2026-12-19 に削除）
4. `common/sec_data/reader.py` の未使用3メソッド＋`fetcher.py::fetch_all`・`_get_latest_accn` 計 104
5. rcc だけが読む4つの検査ログ（約 120〜180 行＋データ412ファイル。検査の判断が先）

## 7. この洗い出しの限界

- vulture は動的な呼び出し（`getattr`・名前での登録・importlib・ワークフローの `python -c`）を知らない。確認済みの誤検出は上に書いた。
- ファイル名の参照は文字列検索なので、`importlib` で組み立てた名前は拾えない（ワークフローの yml・sh・html・js は検索した）。
- 同じ形の写しは Python の関数だけを調べた。言語をまたぐ写し（Python と画面の JS）と、設定ファイルどうしの写しは調べていない。
- 行数は概算の欄を除き `wc -l`・関数の範囲から。消す前に STEP 0 で影響を数え直す。

## 8. 消したもの（2026-12-19）と復元の手がかり

洗い出し（§1〜7）のあと、同日に a〜d と STEP 0 の道具を消した（e の SEC 層の検査ログ4種は消さず、`SEC-CHECK-LOGS-READER-1` を BACKLOG に登録）。**復元のしかた: `git show <最後にあった commit>:<パス> > <パス>`**。「最後にあった commit」は、そのファイルを最後に変更した commit（その commit の時点で中身がそのまま残っている）。消す直前の HEAD は `97361d3999`（このとき9ファイルとも存在を確認）。

### 8-1. 消したファイル（9本・1,792行）

| ファイル | 行数 | 最後にあった commit | 何のためだったか |
|---|---|---|---|
| `scripts/analysis/market_pulse_redesign.py` | 478 | `14b03af90f` | Market Pulse の設計書（MARKET_PULSE_REDESIGN.md）の分布の再計算。2026-10-20 は「残す」と決めたが、読み手は文書の言及だけだった（`stage_conclusions.py` は閾値を自分の定数で持つ）（2026-12-19 に削除） |
| `src/subport/fg_level2_extended.py` | 390 | `0a7e948726` | F&G第2水準戦略の拡張分析（Step A TQQQ のバックテスト・B 年別の分解・C 個別株〈NVDA・PLTR〉・D サマリー）。`fg_level2_backtest.py` は残る（2026-12-19 に削除） |
| `scripts/analysis/daily_intraday_rows_scan.py` | 123 | `a50e7b20dc` | DAILY-BAR-REFRESH の STEP 0（日足の暫定の行の走査）。`fetcher.py --repair-provisional` の入力を作る道具だった（2026-12-19 に削除） |
| `tools/sim/daily_bar_refresh_compare.py` | 114 | `8c0ec9f1c7` | DAILY-BAR-REFRESH の STEP 0（日足の取り直しの前後比較）（2026-12-19 に削除） |
| `browser_checks/check_valuation_chart_basis.py` | 203 | `862a831b12` | 銘柄ページ（stock.html）の理論株価（Rm基準）の図・感度表の値が latest.json と一致するかの確認（手で）（2026-12-19 に削除） |
| `browser_checks/check_signal_consistency_section.py` | 185 | `862a831b12` | stock.html の価格/IV 比の時系列・ERP・方向性突合の節が崩れず描画されるかの確認（STOCKHTML-SIGNAL-CONSISTENCY-SECTION-1①、手で）（2026-12-19 に削除） |
| `browser_checks/check_fear_regime.py` | 117 | `862a831b12` | 浅い段の一覧ページの「恐怖の局面」と Market Pulse の1行の確認（`fear_regime.json` そのまま／局面ありの差し替えの2通り、手で）（2026-12-19 に削除） |
| `browser_checks/check_eps_revision_mark.py` | 96 | `862a831b12` | TANUKI SCORE・VALUATION の `eps_revision_mark` の表示と latest.json との突き合わせ（手で）（2026-12-19 に削除） |
| `browser_checks/check_tanuki_score_undetermined.py` | 86 | `862a831b12` | 株価欠損で判定不能になった銘柄の TANUKI SCORE 画面の表示の確認（ADBE の latest.json をブラウザ側で差し替え、手で）（2026-12-19 に削除） |

`browser_checks/` の5本は、CLAUDE_CODE_START・CLAUDE_CODE_PROCEDURES・ワークフローのどれからも呼ばれていないために消した。残したのは `check_dependency_map.py`・`check_macro_pulse.py`（テストが読み込む）・`local_site.py`・`market_pulse_elements.py`。`check_valuation_chart_basis.py` は CHAT_RULES の事例が名前を挙げていたが、手順書からは呼ばれず、12-16 の時点で kaihatsu でも失敗していた（FINDINGS）。

### 8-2. 消した関数（13か所の関数・メソッド＝204行）

最後にあった commit はすべて `97361d3999`。

| 場所 | 消したもの |
|---|---|
| `common/sec_data/reader.py` | `SECReader.get_annual`・`get_quarterly_range`・`get_eps_diluted`（`__init__.py` の使い方の例も外した） |
| `common/sec_data/fetcher.py` | `SECFetcher.fetch_all`・`_get_latest_accn` |
| `common/sec_data/instance_reader.py` | `add_missing_filings` |
| `common/sec_data/quarterly.py` | `_select_best_filing` |
| `common/sec_data/registration_validator.py` | `count_warn` |
| `src/portfolio/snapshot.py` | `_nested_get` |
| `src/value/adjusted_eps_analyzer/sector_classifier_v2.py` | `get_maturity_watch_items` |
| `src/value/tanuki_valuation/pipeline.py` | `_load_hype_phase`・`run_single` |
| `src/tail/edgar_rss_monitor.py` | `get_core_tickers` |
| `src/market/market_pulse/collect_and_send.py` | `get_market_news`（RSS の一覧 `02_market_rss.txt` の読み手はこれだけだった。扱いは §8-4） |
| `browser_checks/check_macro_pulse.py` | `latest_known` |
| `scripts/inventory/inventory_analysis.py` | `importers` |

消さなかったもの（vulture の誤検出）: `resolve_prompts_path`・`resolve_growth_options_config_path`・`resolve_maturity_config_path`・`resolve_segment_config_path`（`report_consistency_check.py` の `_CONFIG_LOADER_REGISTRY` が名前で呼ぶ）。

### 8-3. 1か所に寄せた同じ形の写し

- `extract_json_from_response`（`src/tail` の kpi_proposer・quarterly_review_generator・text_kpi_extractor に同じ実装が3つ）→ `common/json_io.py` の1つ。3ファイルは import に替えた（呼び出し側は変わらない）。
- `_load_json`（`common/market_data/fetcher.py` と `common/macro_data/fetcher.py` に同じ実装が2つ）→ `common/json_io.py::load_json_or_default`。両ファイルは `_load_json` の名前のまま import（テストの呼び方は変わらない）。

### 8-4. 残したもの・残った後始末

- **残した（e）**: SEC 層の検査ログ4種（412ファイル）。BACKLOG `SEC-CHECK-LOGS-READER-1`（登録だけ）。
- **残した（誤検出）**: 設定を名前で呼ぶ4関数。`check_macro_pulse.py`・`check_dependency_map.py`（テストが読み込む）・`local_site.py`・`market_pulse_elements.py`。
- **後始末が残った**: `02_market_rss.txt`（Market Pulse の RSS の一覧）の読み手は削除した `get_market_news` だけだった。定数 `RSS_LIST_FILE`・`import feedparser`・ワークフローの feedparser の入れ込みが残る（FINDINGS 2026-12-19、型A）。

### 8-5. 前後比較（2026-12-19）

- 消す直前（`a7a940d07b`）と、公開後の TANUKI VALUATION（run 50434204372、success）の出力を、全101銘柄の `latest.json` で比べた。**理論株価・TANUKI SCORE・判定・funda・timing に変化0**。違いは `calculation_date`（実行時刻、101件）・`fcf_outlier` の AI の理由文（Grok の言い回し、37件）・インサイダー取引の件数と最新日（`insider_*`、9銘柄〈例 ANET〉・CIEN 1銘柄。SEC の新しい届出）だけ。method_change の印も付かなかった。
- 変わったファイルは TANUKI の出力（506ファイル、実行時刻と履歴の追記）だけで、ほかの層の出力は変わっていない。
- HypeCore・SEC・市場データは、削除したコードを実行しない（呼び手が無いことを確認済み）ため、今回は走らせていない。
- 数: Python 84,683行・206ファイル → 82,645行・197ファイル（`tools/count_close.py`、−2,038行・−9ファイル）。テスト 48,395行・254ファイルは変わらない。ゲート: pytest 3599 通過・skip 4、audit 0、rcc NG 0・WARN 233。
- rcc の WARN 232→234 の1件（今回の削除の前）: CHECK-68（文書のパスが無い）が、EXPECTATIONS_INVESTING_STEP0.md の179行の `common/ai_reference/bear_story/{T}.json`（実際の置き場は `docs/common/ai_reference/bear_story/`）を拾った。`cc888fced4` の時点では出ておらず、同じ文書を直した `f5eb4f0f6d`・`19355b422b` が入った後に出るようになった（どの行の直しが原因かまでは調べていない）。D&A の公開とは関係がない。もう1件は洗い出しの文書（CLEANUP_CANDIDATES）のパス1つ（直した）。

### 8-4. 消したデータ（2026-12-23、PARSER-LAYER3 段7d）

e の SEC 層の検査ログ4種（412本）は段7d で、書き手が今は作らない古いファイル（四半期 1,752・年次 36）と一緒に消した（計 2,200 本・2.33 MB。経緯は `PARSER_LAYER3_STAGE7D_STEP0.md`）。

- **最後にあった commit**: `a10dcbca46`（削除 commit の親。ここまでの履歴に全ファイルがある）。取り出し方: `git show a10dcbca46:common/sec_data/data/{T}/{ファイル名}`。
- **一覧の再現**: `layer3_files.build_ticker(T)` が今作る年次・四半期の集合に無い `annual_*.json`・`quarterly_*.json`（銘柄ごとに作って、ディスクにあるものと差を取る）と、`data/{T}/` の `bs_identity_violations_log.json`・`fy_collision_log.json`・`fy_tag_mismatch_log.json`・`fye_boundary_collision_log.json`。
- 検査ログの検査（CHECK-22・23・24）は 7c で廃止、CHECK-29 は `bs_identity.py` に移し済み。

### 8-5. 消したコード（2026-12-23、PARSER-LAYER3 段7e）

- **`common/sec_data/parser.py`（段7eで削除済み）（3,336行、SECParser）** と、parser のテスト 8 ファイル（`test_bs_entity_mixing`・`test_bs_field_cross_year_misselect`・`test_pl_field_cross_accn_alignment`・`test_total_liabilities_backfill`・`test_gross_profit_backfill`・`test_fy_tag_provenance`・`test_parser_merge_duration`・`test_parser_period_length_validated_fields`）、ほか 14 ファイルの parser のテスト 約 40 件。
- **取り出し方**: 最後にあった commit は `d13e85ec62`（この段の直前）。`git show d13e85ec62:common/sec_data/parser.py（段7eで削除済み）`、テストは `git show d13e85ec62:tests/test_xxx.py（段7eで削除済み）`。
- **移したもの**: 銘柄ごとの固定の表は `quarterly.py` から `common/sec_data/ticker_overrides.py` に（GOOGL・HEI・LOAR の固定と CPRT の現金の固定は外した）。タグ競合の検知は `revenue_tag_conflict_check.py` を Layer3 の側で作り直した。`fye_change_candidate_scan.py` は `fiscal_label` の検出キーを使う。
- **parser にだけあって移していないもの**: 旧会社名（`former_names`）の期間による BBAI・KULR・SPIR の判定（Layer3 は `val` の accn で足りる）、fy タグ・FY 衝突の検査（ログは 7d で削除）、`insurance_reserves`・`restricted_cash`（7d で作らないと決めた）。
