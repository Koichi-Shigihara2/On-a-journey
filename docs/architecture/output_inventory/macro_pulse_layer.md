# MACRO PULSE（src/market/macro_pulse・docs/market-monitor/macro-pulse）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`macro_pulse_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`src/market/macro_pulse/`・`docs/market-monitor/macro-pulse/index.html`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-23、Koichiさんの判断）。手で動かすスクリプト3つと修復のスクリプト1つ、05_events.csv の誰も読まない6列を消した。zq_price・zq_ticker（cuts_implied を作った時点の入力の記録）と 05_audit.py は残す（下の注記）。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 7（ファイル 6・人が見るもの 1）／読み手0件 0／テストだけ 0／1件 0／2件以上 6／規則の二重 6（検出式 16種のうち。MACRO PULSEのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 75（この段階の書き手あり 75・ほかの書き手あり 0・画面の中で作る値 0・**書き手なし 0**）／書き手があるのに誰も読まないキー **3**（今の書き手のコードに無いキー 0 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 0件／解決できた読み込み 29件＋ファイル名で当たった行 24件（0.0%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

## 消したもの（段階2、2026-10-23）

- `scripts/analysis/macro_events_sp500_asof_repair.py・src/market/macro_pulse/05_backfill_nfp_mom.py（と控えの 05_events.csv.bak_{datetime}）`: 削除（2026-10-23、Koichiさんの判断）。1回だけの修復・変換で適用済み（sp500_t0_asof は2026-10-04のM-3、NFPの前月比は2026-07-08の671c5cc0d6）。参照するテストも消した
- `src/market/macro_pulse/05_import_history.py`: 削除（2026-10-23、Koichiさんの判断）。CLAUDE_CODE_START.md・MACRO_PULSE_LOGIC_INVENTORY.md 等に履歴の作り直しに使う手順が無い（あるのは過去の実行・復旧の記録だけ）
- `05_events.csv の analysis・ret_t1・ret_t5・ret_t10・ret_t20・surprise_pct の列と書き込み`: 削除（2026-10-23、Koichiさんの判断）。誰も読まない（画面の COL の対応表にだけあった行も消した）。analysis は全行が空、ret_t* は sp500_t0・sp500_tN から、surprise_pct は surprise・consensus から作り直せる。05_main.py の --fill-returns・--recalc・新しい行の書き込みもやめた。点数・局面・比較バーの過去の点数・週次の解説の入力・recalc と fill-returns の結果は前後で同じ（消した列のほか）、check_macro_pulse.py は前後とも一致67・不一致5・判定不能1

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_events.csv`<br>（1ファイル） | 指標の発表ごとの行（実績・予想・サプライズ・その時点のFF金利・10Y-2Y・HY・VIX・S&P500とt+1/5/10/20の終値）。景気後退リスクの点数の元。過去の行は手で動かすスクリプトと修復のスクリプト（4つとも削除済み）も書いた | `05_main.py:save_events` | 3・テスト1 | market-monitor/macro-pulse/index.html（直接） | 効く: MACRO PULSE（景気後退リスクの点数・局面）・MACRO PULSEの画面 | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_fed_context.csv`<br>（1ファイル） | FRBの政策の局面とFF金利・1年金利・利下げの織り込み。**AIの出力（Grok）**: regime・dominant_concern・dominant_label・ai_reason（FOMCの声明から。Grokが使えないときは数値から決め〈_fallback_regime〉、regime_source に出典を書く） | `05_main.py:update_fed_context` | 4・テスト4 | market-monitor/macro-pulse/index.html（直接） | 効く: MACRO PULSE（景気後退リスクの点数・局面）・MACRO PULSEの画面 | AS-IS-205 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_indicator_schedule.csv`<br>（1ファイル） | 指標の発表の予定（週1回 update_schedule が作り直す）。手で入れる指標は actual 列に人が入力する | `05_main.py:ensure_schedule_csv`<br>`05_main.py:update_schedule` | 3 | market-monitor/macro-pulse/index.html（直接） | 効く: MACRO PULSE（景気後退リスクの点数・局面）・MACRO PULSEの画面 | AS-IS-240・AS-IS-242 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_liquidity.csv`<br>（1ファイル） | 流動性の指標の日次の行（M2・FRBのバランスシート・TGA・RRP・ネットの流動性・ステルス流動性の印・S&P500 等）。画面の流動性モニターと、TAILのレビュー（quarterly_review_generator.py）が読む | `05_main.py:update_liquidity_csv` | 6・テスト4 | market-monitor/macro-pulse/index.html（直接）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | 効く: 保有銘柄の監視（TANUKI TAIL）・MACRO PULSE（景気後退リスクの点数・局面）・MACRO PULSEの画面 | AS-IS-204 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_meta.json`<br>（1ファイル） | 流動性の更新の時刻（generated_at）。画面の最終更新の表示 | `05_main.py:update_liquidity_csv` | 2 | market-monitor/macro-pulse/index.html（直接） | 効く: MACRO PULSEの画面 | AS-IS-196 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/macro-pulse/data/05_weekly_analysis.csv`<br>（1ファイル） | 週次の点数・局面と解説。**AIの出力（Grok）**: summary・factor_analysis・watchpoints・indicator_comments（model は使ったモデル）。score・phase・score_change_1w・score_change_1m・indicator_deltas・surprise_alerts はPythonの計算。TAILのレビューも読む | `05_main.py:save_weekly_analysis` | 5・テスト3 | market-monitor/macro-pulse/index.html（直接）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由） | 効く: 保有銘柄の監視（TANUKI TAIL）・MACRO PULSE（景気後退リスクの点数・局面）・MACRO PULSEの画面 | — | 残す（2026-10-23） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|
| `Discord（DISCORD_WEB_HOOK）` | 手で入れる指標・実績の入っていない指標のリマインドと、FOMCの局面・週次のAIの解説の通知 | `05_main.py:send_discord` | .github/workflows/MACRO_PULSE_Update.yml |

## 読み手の内訳

### `docs/market-monitor/macro-pulse/data/05_events.csv`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 246・326・328・330・331・332（経由 `browser_checks/check_macro_pulse.py::read_csv`）
- Python・保存済みファイル: `src/market/macro_pulse/05_main.py` 行 50・526・848・1065・1558・2041・2734・2738・2752・2760・2769・2783 ほか1（経由 `src/market/macro_pulse/05_main.py::load_events`）
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 740
- テスト・保存済みファイル: `tests/test_macro_pulse_accuracy.py` 行 263・399（経由 `src/market/macro_pulse/05_main.py::load_events`）

### `docs/market-monitor/macro-pulse/data/05_fed_context.csv`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 246・326・328・330・331・332（経由 `browser_checks/check_macro_pulse.py::read_csv`）
- Python・保存済みファイル: `common/system_health.py` 行 164・1352・1448（経由 `common/system_health.py::check_d_actions`）
- Python・保存済みファイル: `src/market/macro_pulse/05_main.py` 行 52・781・1434・2093・2734・2760・2788・2792・2903（経由 `src/market/macro_pulse/05_main.py::get_financial_context`、`src/market/macro_pulse/05_main.py::refresh_fed_context_on_new_statement`、`src/market/macro_pulse/05_main.py::run_weekly_analysis`）
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 741
- テスト・保存済みファイル: `tests/test_macro_pulse_accuracy.py` 行 263・399（経由 `src/market/macro_pulse/05_main.py::run_weekly_analysis`）
- テスト・保存済みファイル: `tests/test_macro_pulse_logic.py` 行 527・538・557（経由 `src/market/macro_pulse/05_main.py::refresh_fed_context_on_new_statement`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_d_actions`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 298・306・438・451（経由 `common/system_health.py::check_d_actions`）

### `docs/market-monitor/macro-pulse/data/05_indicator_schedule.csv`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 246・326・328・330・331・332（経由 `browser_checks/check_macro_pulse.py::read_csv`）
- Python・保存済みファイル: `src/market/macro_pulse/05_main.py` 行 51・512・627・650・2734・2751・2756・2771・2903（経由 `src/market/macro_pulse/05_main.py::load_schedule`）
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 742

### `docs/market-monitor/macro-pulse/data/05_liquidity.csv`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- Python・保存済みファイル: `browser_checks/check_dependency_map.py` 行 62・123・307・408・457（経由 `browser_checks/check_dependency_map.py::expected_hollow_rally_trigger`）
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 246・326・328・330・331・332・1146・1284・1310（経由 `browser_checks/check_macro_pulse.py::derived_checks`、`browser_checks/check_macro_pulse.py::read_csv`）
- Python・保存済みファイル: `common/system_health.py` 行 1112・1149・1370・1448（経由 `common/system_health.py::_check_q`）
- Python・保存済みファイル: `src/market/macro_pulse/05_main.py` 行 54
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 341・360・1619・1828・1864（経由 `src/tail/quarterly_review_generator.py::load_macro_context`）
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 2458
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_q`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 298・306・438・451（経由 `common/system_health.py::_check_q`）
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_macro_context`）
- テスト・保存済みファイル: `tests/test_value_freshness.py` 行 124・128・139・142・144（経由 `common/system_health.py::_check_q`）
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

### `docs/market-monitor/macro-pulse/data/05_meta.json`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `generated_at`(2)
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 333
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 2459

### `docs/market-monitor/macro-pulse/data/05_weekly_analysis.csv`（2件以上）
- 起動元: .github/workflows/MACRO_PULSE_Update.yml
- Python・保存済みファイル: `browser_checks/check_dependency_map.py` 行 65・102・245・408・457（経由 `browser_checks/check_dependency_map.py::expected_weekly_score`）
- Python・保存済みファイル: `browser_checks/check_macro_pulse.py` 行 246・326・328・330・331・332（経由 `browser_checks/check_macro_pulse.py::read_csv`）
- Python・保存済みファイル: `src/market/macro_pulse/05_main.py` 行 53・1454・1559・2050・2063・2106・2734・2738・2760・2903（経由 `src/market/macro_pulse/05_main.py::load_weekly_analysis`）
- Python・保存済みファイル: `src/tail/quarterly_review_generator.py` 行 340・346・1619・1828・1864（経由 `src/tail/quarterly_review_generator.py::load_macro_context`）
- JS・HTML・保存済みファイル: `docs/market-monitor/macro-pulse/index.html` 行 743
- テスト・保存済みファイル: `tests/test_macro_pulse_accuracy.py` 行 263・399（経由 `src/market/macro_pulse/05_main.py::load_weekly_analysis`）
- テスト・保存済みファイル: `tests/test_score_history.py` 行 67
- テスト・保存済みファイル: `tests/test_tail_review_latest.py` 行 58（経由 `src/tail/quarterly_review_generator.py::load_macro_context`）
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/tail/quarterly_review_generator.py → docs/portfolio/tail/data/review_queue.json））: `docs/portfolio/tail/index.html`

## 画面の項目

画面（`docs/market-monitor/macro-pulse/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `fomc_date_source`（`docs/market-monitor/macro-pulse/data/05_fed_context.csv`）: 残す（監査用）: 判定した声明が予備（FOMCの予定のキャッシュ）のものか（cache）、予定のページから取れたもの（空）かの印。FOMCの予定のページが取れない日の後に、人（Claude Code）が regime の判定の元の声明を 05_fed_context.csv で確かめる（System Health [P] の『FOMCのキャッシュが古い』が出たとき）。[[FED-POLICY-PAGE-1]] で fomc_calendar.py を移すときは、新ページが声明の出どころを表示する読み手の候補
- `zq_price`（`docs/market-monitor/macro-pulse/data/05_fed_context.csv`）: 残す（記録）: 作り直せない。cuts_implied を作った時点の入力（1年の金利の取り方と値。後から取り方が変わっても、その行が何を見たかを残す）
- `zq_ticker`（`docs/market-monitor/macro-pulse/data/05_fed_context.csv`）: 残す（記録）: 作り直せない。cuts_implied を作った時点の入力（1年の金利の取り方と値。後から取り方が変わっても、その行が何を見たかを残す）

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

なし

### `docs/market-monitor/macro-pulse/index.html`（75項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `actual` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 862・882・914・2002 | 残す（2026-10-23） |
| — | `add` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1233・1566・1572・1576 | 残す（2026-10-23） |
| — | `ai_reason` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1087 | 残す（2026-10-23） |
| — | `analysis_date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2278・2278・2291・2293 | 残す（2026-10-23） |
| — | `basis` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2293 | 残す（2026-10-23） |
| — | `cmp` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1232・1232・1242・1260 | 残す（2026-10-23） |
| — | `consensus` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 863・864・2126・2126 | 残す（2026-10-23） |
| — | `current` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1212 | 残す（2026-10-23） |
| — | `cuts_implied` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1085 | 残す（2026-10-23） |
| 現在 | `date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 885・956・1118・1172 | 残す（2026-10-23） |
| — | `dir` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1233・1262・1434・1444 | 残す（2026-10-23） |
| — | `dominant_concern` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1086 | 残す（2026-10-23） |
| — | `dominant_label` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1086 | 残す（2026-10-23） |
| — | `easing_check` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2771 | 残す（2026-10-23） |
| — | `else` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1235・1241・1266 | 残す（2026-10-23） |
| — | `factor_analysis` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2336 | 残す（2026-10-23） |
| — | `fed_balance` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2518・2518 | 残す（2026-10-23） |
| — | `ff_current` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1083 | 残す（2026-10-23） |
| — | `flat_below` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1162 | 残す（2026-10-23） |
| — | `fomc_date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1089 | 残す（2026-10-23） |
| — | `from` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2939 | 残す（2026-10-23） |
| — | `generated_at` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2855・2855 | 残す（2026-10-23） |
| 前週比 | `h41_date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2638・2638・2656・2656 | 残す（2026-10-23） |
| — | `hy_spread` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2519・2519・2534・2535 | 残す（2026-10-23） |
| 指標名 | `indicator` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 830・884・1172・1565 | 残す（2026-10-23） |
| — | `indicator_comments` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2338 | 残す（2026-10-23） |
| 指標名:値:週差:月差;... | `indicator_deltas` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2355 | 残す（2026-10-23） |
| — | `indicators` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1309 | 残す（2026-10-23） |
| — | `inverted_below` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1162 | 残す（2026-10-23） |
| データなし | `key` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1309・1311・1428・1432 | 残す（2026-10-23） |
| 時点 ( | `kind` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2202・2243 | 残す（2026-10-23） |
| — | `known_at` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 889・889 | 残す（2026-10-23） |
| — | `m2_yoy_pct` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2530・2530・2530 | 残す（2026-10-23） |
| — | `m2_yoy_pctile` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2531・2531・2531 | 残す（2026-10-23） |
| — | `model` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2443 | 残す（2026-10-23） |
| 閾値の根拠: | `name` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1313・1377・1385・1391 | 残す（2026-10-23） |
| — | `net_liq_decline_weeks` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2719・2719 | 残す（2026-10-23） |
| — | `net_liq_wow_pct` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2654・2654・2654 | 残す（2026-10-23） |
| — | `net_liquidity` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2517・2517 | 残す（2026-10-23） |
| データ不足 | `phase` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1335・1335・1335・2291 | 残す（2026-10-23） |
| — | `points` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1210 | 残す（2026-10-23） |
| — | `recomputed` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1211 | 残す（2026-10-23） |
| — | `record_date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1017・1017 | 残す（2026-10-23） |
| LAYER 1 — FRB政策意図 | `regime` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1082・2785・2824 | 残す（2026-10-23） |
| — | `regime_source` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1088 | 残す（2026-10-23） |
| 発表予定日 | `release_date` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2099・2103 | 残す（2026-10-23） |
| — | `revised_actual` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv` | 896 | 残す（2026-10-23） |
| — | `revised_at` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv` | 897・897 | 残す（2026-10-23） |
| データ不足 | `score` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1233・1233・1235・1241 | 残す（2026-10-23） |
| — | `score_change_1m` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2340 | 残す（2026-10-23） |
| — | `score_change_1w` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2339 | 残す（2026-10-23） |
| — | `signal` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1262・1263・1266・1273 | 残す（2026-10-23） |
| (・) | `source` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1868 | 残す（2026-10-23） |
| — | `sp500_5d_pct` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2653・2653・2653 | 残す（2026-10-23） |
| — | `sp500_t0_asof` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1127 | 残す（2026-10-23） |
| データなし | `status` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1196・1208・2848・2853 | 残す（2026-10-23） |
| — | `stealth_absorb_weeks` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2718・2718 | 残す（2026-10-23） |
| — | `stealth_alert` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2720 | 残す（2026-10-23） |
| — | `stealth_signal` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2701 | 残す（2026-10-23） |
| — | `steps` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1197 | 残す（2026-10-23） |
| — | `summary` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2335 | 残す（2026-10-23） |
| — | `surprise` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 865 | 残す（2026-10-23） |
| — | `surprise_alerts` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2298 | 残す（2026-10-23） |
| — | `ticker_yc` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1197 | 残す（2026-10-23） |
| — | `tiers` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1231・1240・1259・1272 | 残す（2026-10-23） |
| — | `trend` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1233・1233・1233・1262 | 残す（2026-10-23） |
| — | `unit` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2685・2807 | 残す（2026-10-23） |
| — | `updated_at` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 891・1118・2443 | 残す（2026-10-23） |
| 再計算の参考値（今の基準）: <span style= | `value` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 927・1312・1312・1313 | 残す（2026-10-23） |
| — | `w` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1245・2398 | 残す（2026-10-23） |
| — | `watchpoints` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 2337 | 残す（2026-10-23） |
| ウェイト | `weight` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1314・1389 | 残す（2026-10-23） |
| — | `weight_total` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1319 | 残す（2026-10-23） |
| — | `x` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1232・1232・1232・1245 | 残す（2026-10-23） |
| — | `zq_rate` | この段階の書き手あり<br>`docs/market-monitor/macro-pulse/data/05_events.csv`<br>`docs/market-monitor/macro-pulse/data/05_fed_context.csv` | 1084 | 残す（2026-10-23） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/market-monitor/macro-pulse/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `date`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| Notices | `actual`（この段階の書き手あり）<br>`consensus`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`known_at`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`revised_actual`（この段階の書き手あり）<br>`revised_at`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`surprise`（この段階の書き手あり）<br>`updated_at`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`weight`（この段階の書き手あり）<br>`weight_total`（この段階の書き手あり） |  |
| FED Regime Bar | `ai_reason`（この段階の書き手あり）<br>`cuts_implied`（この段階の書き手あり）<br>`dominant_concern`（この段階の書き手あり）<br>`dominant_label`（この段階の書き手あり）<br>`ff_current`（この段階の書き手あり）<br>`fomc_date`（この段階の書き手あり）<br>`regime`（この段階の書き手あり）<br>`regime_source`（この段階の書き手あり）<br>`zq_rate`（この段階の書き手あり） |  |
| Ticker | `actual`（この段階の書き手あり）<br>`consensus`（この段階の書き手あり）<br>`current`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`flat_below`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`inverted_below`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`known_at`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`points`（この段階の書き手あり）<br>`recomputed`（この段階の書き手あり）<br>`revised_actual`（この段階の書き手あり）<br>`revised_at`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`sp500_t0_asof`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`steps`（この段階の書き手あり）<br>`surprise`（この段階の書き手あり）<br>`ticker_yc`（この段階の書き手あり）<br>`updated_at`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`weight`（この段階の書き手あり）<br>`weight_total`（この段階の書き手あり） |  |
| 💧 流動性モニター | `actual`（この段階の書き手あり）<br>`consensus`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`easing_check`（この段階の書き手あり）<br>`fed_balance`（この段階の書き手あり）<br>`from`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`h41_date`（この段階の書き手あり）<br>`hy_spread`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`known_at`（この段階の書き手あり）<br>`m2_yoy_pct`（この段階の書き手あり）<br>`m2_yoy_pctile`（この段階の書き手あり）<br>`net_liq_decline_weeks`（この段階の書き手あり）<br>`net_liq_wow_pct`（この段階の書き手あり）<br>`net_liquidity`（この段階の書き手あり）<br>`record_date`（この段階の書き手あり）<br>`regime`（この段階の書き手あり）<br>`revised_actual`（この段階の書き手あり）<br>`revised_at`（この段階の書き手あり）<br>`sp500_5d_pct`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`stealth_absorb_weeks`（この段階の書き手あり）<br>`stealth_alert`（この段階の書き手あり）<br>`stealth_signal`（この段階の書き手あり）<br>`surprise`（この段階の書き手あり）<br>`unit`（この段階の書き手あり）<br>`updated_at`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| ① 景気フェーズ判定 | `actual`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`phase`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`weight`（この段階の書き手あり）<br>`weight_total`（この段階の書き手あり） |  |
| スコア比較バー | `date`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| DESIGN-13: マクロサプライズバナー（週次更新） | `actual`（この段階の書き手あり）<br>`analysis_date`（この段階の書き手あり）<br>`basis`（この段階の書き手あり）<br>`consensus`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`factor_analysis`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`indicator_comments`（この段階の書き手あり）<br>`indicator_deltas`（この段階の書き手あり）<br>`known_at`（この段階の書き手あり）<br>`model`（この段階の書き手あり）<br>`phase`（この段階の書き手あり）<br>`revised_actual`（この段階の書き手あり）<br>`revised_at`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`score_change_1m`（この段階の書き手あり）<br>`score_change_1w`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`surprise`（この段階の書き手あり）<br>`surprise_alerts`（この段階の書き手あり）<br>`updated_at`（この段階の書き手あり）<br>`w`（この段階の書き手あり）<br>`watchpoints`（この段階の書き手あり） |  |
| AI週次解説（①の直後） | `analysis_date`（この段階の書き手あり） |  |
| ② 指標ヘルスバー | `actual`（この段階の書き手あり）<br>`cmp`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`else`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`tiers`（この段階の書き手あり）<br>`trend`（この段階の書き手あり）<br>`w`（この段階の書き手あり）<br>`x`（この段階の書き手あり） |  |
| score-history chart | `date`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| ③→④ 過去の後退局面との類似度 | `add`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| ⑤ 直近の動き | `actual`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり） |  |
| ⑥ 今後のスケジュール | `consensus`（この段階の書き手あり）<br>`indicator`（この段階の書き手あり）<br>`release_date`（この段階の書き手あり） |  |
| （JSで作る要素 #stealthLayer1） | `record_date`（この段階の書き手あり）<br>`regime`（この段階の書き手あり） |  |
| （区画を決められない） | `add`（この段階の書き手あり）<br>`cmp`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`else`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`tiers`（この段階の書き手あり）<br>`trend`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`x`（この段階の書き手あり） |  |

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | MACRO PULSEか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1074`<br>`src/value/hypecore/hypecore.py:1119` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。MACRO PULSEのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | MACRO PULSEを含む |
|---|---|---|---|
| Q4の逆算（年次−Q1〜Q3） | 3 | `common/sec_data/parser.py:2325`<br>`common/sec_data/q4_implied.py:191`<br>`common/sec_data/q4_implied.py:200`<br>`src/value/adjusted_eps_analyzer/extract_key_facts.py:678`<br>`src/value/adjusted_eps_analyzer/extract_key_facts.py:821`<br>`src/value/adjusted_eps_analyzer/extract_key_facts.py:849` | いいえ |
| 同じ期の値が複数あるときの選び方（提出日が最新のもの） | 9 | `common/sec_data/bs_lines.py:292`<br>`common/sec_data/bs_lines.py:311`<br>`common/sec_data/bs_lines.py:443`<br>`common/sec_data/cf_lines.py:457`<br>`common/sec_data/cf_lines.py:461`<br>`common/sec_data/cf_lines.py:471`<br>`common/sec_data/fact_selection.py:19`<br>`common/sec_data/fact_selection.py:35`<br>`common/sec_data/layer3_builder.py:1031`<br>`common/sec_data/layer3_builder.py:1254`<br>`common/sec_data/normalizer.py:168`<br>`common/sec_data/normalizer.py:431`<br>`common/sec_data/share_unit_fix.py:104`<br>`common/sec_data/split_adjust.py:156`<br>`src/tail/edgar_rss_monitor.py:220`<br>`src/tail/edgar_rss_monitor.py:411`<br>`src/value/adjusted_eps_analyzer/extract_key_facts.py:560` | いいえ |
| TTM（直近4四半期の合計）の作り方 | 3 | `common/sec_data/ttm_calculator.py:242`<br>`src/value/adjusted_eps_analyzer/pipeline.py:402`<br>`src/value/hypecore/hypecore.py:293` | いいえ |
| 理論株価の割安・割高の判定のしきい値（upsideの比較） | 5 | `docs/portfolio/index.html:650`<br>`docs/value-monitor/tanuki_score/index.html:358`<br>`docs/value-monitor/tanuki_score/index.html:617`<br>`docs/value-monitor/tanuki_score/index.html:1140`<br>`docs/value-monitor/tanuki_score/index.html:1364`<br>`docs/value-monitor/tanuki_valuation/index.html:468`<br>`docs/value-monitor/tanuki_valuation/stock.html:1108`<br>`docs/value-monitor/tanuki_valuation/stock.html:1176`<br>`docs/value-monitor/tanuki_valuation/stock.html:1177`<br>`src/value/tanuki_valuation/pipeline.py:590`<br>`src/value/tanuki_valuation/pipeline.py:592`<br>`src/value/tanuki_valuation/pipeline.py:594`<br>`src/value/tanuki_valuation/pipeline.py:864`<br>`src/value/tanuki_valuation/pipeline.py:877`<br>`src/value/tanuki_valuation/pipeline.py:897`<br>`src/value/tanuki_valuation/pipeline.py:899`<br>`src/value/tanuki_valuation/pipeline.py:971`<br>`src/value/tanuki_valuation/pipeline.py:972`<br>`src/value/tanuki_valuation/pipeline.py:973`<br>`src/value/tanuki_valuation/pipeline.py:974`<br>`src/value/tanuki_valuation/pipeline.py:1446`<br>`src/value/tanuki_valuation/pipeline.py:1473`<br>`src/value/tanuki_valuation/pipeline.py:1478`<br>`src/value/tanuki_valuation/pipeline.py:1524`<br>`src/value/tanuki_valuation/pipeline.py:1830`<br>`src/value/tanuki_valuation/pipeline.py:2008` | いいえ |
| β・WACCの作り方 | 3 | `src/value/tanuki_valuation/beta_fetcher.py:110`<br>`src/value/tanuki_valuation/calculator/wacc.py:47`<br>`src/value/tanuki_valuation/calculator/wacc.py:54`<br>`src/value/tanuki_valuation/data_fetcher.py:1194` | いいえ |
| FCFの基準の選び方・推定のフォールバック | 3 | `common/sec_data/reader.py:295`<br>`src/value/tanuki_valuation/calculator/adjustments.py:199`<br>`src/value/tanuki_valuation/data_fetcher.py:126`<br>`src/value/tanuki_valuation/data_fetcher.py:1178` | いいえ |

1か所だけのもの: データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・期の名前（四半期のラベル）の付け方（1）・成長率の上限・下限（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）・取引日（市場の営業日）の決め方（取引所の暦を直接読む所・手で書いた営業日の計算）（1）・景気後退リスクの点数（8指標の段階の点の合計）の計算（1）・指標ごとの段階の信号の表（しきい値）の定義（1）・FREDのAPIを直接呼ぶ所（系列の値・公表日）（1）・AI（Grok）のAPIの宛先の直書き（1）・JSONの書き込み（一時ファイル→置き換え）の実装（1）

## 本番外のコード（src/market/macro_pulse）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 名前を挙げたもの（`05_audit.py`）と、段階のフォルダの.pyのうちワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの

### `src/market/macro_pulse`（1ファイル・197行）

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト | 実行の記録・注記 | 残す／消す／移す |
|---|---|---|---|---|---|---|---|
| `05_audit.py` | 197 | — | — | — | `tests/test_macro_pulse_logic.py` | 手で動かす05_events.csvの監査（重複の行等、読むだけで書かない）。ワークフローからは呼ばれず、テストが重複の判定を使う。重複の判定の本体は2026-09-10に05_main.pyへ移した（f38aae4303） | 残す（2026-10-23） |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
