# 金利画面（src/market/rates・docs/market-monitor/rates）の出力の一覧

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`rates_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/market-monitor/rates/index.html`があれば「効く」
- 残す／消す: 金利画面の新設（2026-12-14、[[RATE-TURN-SCREEN-1]]）で足した段階

**件数**: 出力 4（ファイル 4・人が見るもの 0）／読み手0件 0／テストだけ 0／1件 1／2件以上 3／規則の二重 0（検出式 13種のうち。金利画面のファイルを含むもの 0）

**画面の項目**: 画面が読むキー 146（この段階の書き手あり 144・ほかの書き手あり 2・画面の中で作る値 0・**書き手なし 0**）／書き手があるのに誰も読まないキー **29**（今の書き手のコードに無いキー 5 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 0件／解決できた読み込み 1件＋ファイル名で当たった行 8件（0.0%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `docs/market-monitor/rates/data/macro_outlook_history.json`<br>（1ファイル） | ⑥の毎日の判定（利上げの残りの回数・利下げ条件の月）の記録。macro_outlook.py が積み、macro_outlook.json の changes（判定の変化）を作るのに読む | `macro_outlook.py:main` | 1 | — | — | — | 残す（2026-12-14） |
| 2件以上 | `docs/market-monitor/rates/data/credit.json`<br>（1ファイル） | 金利画面の区画「クレジット」のデータ（HY スプレッドの段〈平常・注意・警戒・危機〉と当たった条件・格付けごとの上乗せ金利と CCC−BB の差・HYG の前日比・週次の推移・過去の当たり方）。Macro_Data_Update が macro_outlook.py の後に credit_monitor.py で毎日作り直す（docs/architecture/CREDIT_MONITOR_STEP0.md） | `credit_monitor.py:main` | 2 | market-monitor/rates/index.html（直接） | 効く: 金利画面 | — | 残す（2026-12-14） |
| 2件以上 | `docs/market-monitor/rates/data/macro_outlook.json`<br>（1ファイル） | 金利画面の⑥ 物価と雇用の見通し（コアPCE・失業率の回帰の道筋・利上げの残りの回数と利下げ条件の月の3シナリオ・失業率が上がる危険と見張り）。Macro_Data_Update が rate_turn.py の後に macro_outlook.py で毎日作り直す。市場の予想は使わない（[[MACRO-OUTLOOK-1]]） | `macro_outlook.py:main` | 2 | market-monitor/rates/index.html（直接） | 効く: 金利画面 | — | 残す（2026-12-14） |
| 2件以上 | `docs/market-monitor/rates/data/rate_turn.json`<br>（1ファイル） | 金利画面のデータ（判断月の値・3計器の点灯と段階・SEP の中央値・声明の台帳と最新値の距離・道筋と履歴・過去の転換での成績）。Macro_Data_Update が系列の取得の後に rate_turn.py で毎日作り直す。FRED は呼ばず、保存した系列だけから作る | `rate_turn.py:main` | 3 | index.html（直接）<br>market-monitor/rates/index.html（直接） | 効く: 金利画面 | — | 残す（2026-12-14） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|

## 読み手の内訳

### `docs/market-monitor/rates/data/macro_outlook_history.json`（1件）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `entries`(1)
- Python・保存済みファイル: `src/market/rates/macro_outlook.py` 行 48

### `docs/market-monitor/rates/data/credit.json`（2件以上）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `as_of`(2)・`backtest`(2)・`easing`(2)・`etf`(2)・`gap`(2)・`generated_at`(2)・`history`(2)・`hits`(2)・`hy`(2)・`long`(2)・`low_quality_led`(2)・`ratings`(2)・`rules`(2)・`stage`(2)
- Python・保存済みファイル: `src/market/rates/credit_monitor.py` 行 38
- JS・HTML・保存済みファイル: `docs/market-monitor/rates/index.html` 行 592

### `docs/market-monitor/rates/data/macro_outlook.json`（2件以上）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `changes`(2)・`cycle`(1)・`generated_at`(2)・`hiking`(2)・`history_days`(1)・`inputs`(2)・`month`(2)・`months`(2)・`notes`(1)・`params`(1)・`scenarios`(2)・`timeline`(2)・`today`(2)・`unemployment`(2)
- Python・保存済みファイル: `src/market/rates/macro_outlook.py` 行 47
- JS・HTML・保存済みファイル: `docs/market-monitor/rates/index.html` 行 493

### `docs/market-monitor/rates/data/rate_turn.json`（2件以上）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `backtest`(2)・`changes`(2)・`complete_for_current_month`(2)・`gauges`(2)・`generated_at`(2)・`history`(2)・`judgement_month`(2)・`latest`(2)・`ledger`(2)・`lit_count`(2)・`market_daily`(2)・`meetings_ahead`(2)・`metrics`(3)・`path`(2)・`policy`(2)・`sahm`(2)・`sep`(2)・`stage`(3)・`stance`(3)・`turns`(2)
- Python・保存済みファイル: `src/market/rates/rate_turn.py` 行 33
- JS・HTML・保存済みファイル: `docs/index.html` 行 260
- JS・HTML・保存済みファイル: `docs/market-monitor/rates/index.html` 行 433

## 画面の項目

画面（`docs/market-monitor/rates/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `actual_end`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `bands`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `core_cpi_yoy`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: evaluate_ledger が、台帳（config/fomc_stance_ledger.json）の条件の indicator の名前で選んで読む
- `cpi_yoy`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: evaluate_ledger が、台帳（config/fomc_stance_ledger.json）の条件の indicator の名前で選んで読む
- `curve_positive`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `cut_lag`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `cut_month`（`docs/market-monitor/rates/data/macro_outlook_history.json`）: 残す（動的な読み）: macro_outlook.py の history_changes が、判定の種類の名前（hikes・cut_month）をループで渡して読む
- `cut_real`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `cycle`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `dp6`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `dp6_stop`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `ff_effective`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `frbus`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `gap_negative`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `history_days`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `insurance`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `last_hike`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `none`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: 金利画面の renderBacktest が S[k] の形（キーを変数で渡す）で読む
- `one`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: 金利画面の renderBacktest が S[k] の形（キーを変数で渡す）で読む
- `params`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `pce_target`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `rise`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `rmse`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `sep_longer_run_ff`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `side`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（確認用）: 物価と雇用の動きの判定の言葉だけの部分。tests/test_rate_turn.py（テスト）が読む。画面は text を読む
- `target_upper`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `u_band`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `u_not_rising`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `u_watch`（`docs/market-monitor/rates/data/macro_outlook.json`）

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `m12`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `m24`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `statement_url`（`docs/market-monitor/rates/data/rate_turn.json`）
- `status`（`docs/market-monitor/rates/data/rate_turn.json`）
- `summary`（`docs/market-monitor/rates/data/rate_turn.json`）

### `docs/market-monitor/rates/index.html`（146項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| 利上げへの転換 | `all` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 424 | 残す（2026-12-14） |
| ← 利下げ側 | `applies` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 410 | 残す（2026-12-14） |
| ハイイールドの上乗せ金利 | `as_of` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 411・521 | 残す（2026-12-14） |
| — | `backtest` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 415・510 | 残す（2026-12-14） |
| r.stage === 'normal').hit}%、全体では %）。下げの合 | `base` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 416・519・550 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `changes` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 357 | 残す（2026-12-14） |
| HYG（ETF）の前日比 | `chg1d` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 525 | 残す（2026-12-14） |
| HYG（ETF）の前日比 | `chg4w` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 525 | 残す（2026-12-14） |
| — | `cls` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 267・513・513 | 残す（2026-12-14） |
| 今月分の材料（雇用統計など）がまだそろわないため、前の月で判定しています | `complete_for_current_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 257 | 残す（2026-12-14） |
| 条件 | `conditions` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 391・391 | 残す（2026-12-14） |
| — | `core_cpi` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311 | 残す（2026-12-14） |
| コアPCE | `core_pce` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・317・372・379 | 残す（2026-12-14） |
| コアPCE | `core_pce_yoy` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 378・379 | 残す（2026-12-14） |
| 利上げ：あと回、まで（上限 ） | `count` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 450・459・468・468 | 残す（2026-12-14） |
| コアPCE | `cpi` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・317 | 残す（2026-12-14） |
| 水準 % 超 | `crisis` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 546・574・575 | 残す（2026-12-14） |
| 利上げへの転換 | `cut` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 422・422・450・450 | 残す（2026-12-14） |
| 13週の変化 | `d13` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 522・531・532・534 | 残す（2026-12-14） |
| 水準 % 超 | `d13_alert` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 546 | 残す（2026-12-14） |
| 区分 | `d13_bb` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 536 | 残す（2026-12-14） |
| 区分 | `d13_ccc` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 536 | 残す（2026-12-14） |
| 水準 % 超 | `d4_caution` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 547 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `dR` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 355・355・355・355 | 残す（2026-12-14） |
| HYG（ETF）の前日比 | `date` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 525 | 残す（2026-12-14） |
| — | `dgs2` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 411 | 残す（2026-12-14） |
| — | `diff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 370 | 残す（2026-12-14） |
| — | `dir` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 263・338 | 残す（2026-12-14） |
| 判定しない | `distance` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 393・393 | 残す（2026-12-14） |
| コアPCE前年比の変化 | `dp` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 353・360 | 残す（2026-12-14） |
| 失業率（3か月平均）の変化 | `du` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 354・360 | 残す（2026-12-14） |
| — | `early` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 553・553 | 残す（2026-12-14） |
| — | `ease` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 554・554・554・554 | 残す（2026-12-14） |
| 高い水準から25%以上縮み、落ち着き始めています（参考）。 | `easing` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 517 | 残す（2026-12-14） |
| — | `end` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 416 | 残す（2026-12-14） |
| — | `entries` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 401・434 | 残す（2026-12-14） |
| HYG（ETF）の前日比 | `etf` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 525・525・525・525 | 残す（2026-12-14） |
| — | `events` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 446 | 残す（2026-12-14） |
| 年 | `ff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 372・373 | 残す（2026-12-14） |
| 年 | `ff_upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 467 | 残す（2026-12-14） |
| — | `first_fire` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 552・552・552 | 残す（2026-12-14） |
| 水準 % 超 | `from_low_caution` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 547 | 残す（2026-12-14） |
| へ | `gap` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 278・280・282・289 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `gauges` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 355・357・402 | 残す（2026-12-14） |
| — | `generated_at` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 255・256 | 残す（2026-12-14） |
| 政策金利（上限） | `gs2` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・318 | 残す（2026-12-14） |
| 利上げへの転換 | `hike` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 422 | 残す（2026-12-14） |
| — | `hiking` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 449 | 残す（2026-12-14） |
| 格付けごとの値は、毎日の保存が始まったばかりで、まだ線を引けません。 | `history` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 309・560・580・583 | 残す（2026-12-14） |
| r.stage === 'normal').hit}%、全体では %）。下げの合 | `hit` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 519・519・548・548 | 残す（2026-12-14） |
| 状態 | `hits` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 418・526・526 | 残す（2026-12-14） |
| — | `hold_weeks` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 515・550 | 残す（2026-12-14） |
| — | `holding` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 515 | 残す（2026-12-14） |
| — | `hy` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 510・562 | 残す（2026-12-14） |
| 格付けごとの値は、毎日の保存が始まったばかりで、まだ線を引けません。 | `id` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 583・583 | 残す（2026-12-14） |
| — | `inputs` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 446 | 残す（2026-12-14） |
| 失業率（3か月平均）の変化 | `jobs` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 354 | 残す（2026-12-14） |
| — | `judgement_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 256 | 残す（2026-12-14） |
| 高い水準から25%以上縮み、落ち着き始めています（参考）。 | `key` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 446・447・447・511 | 残す（2026-12-14） |
| 利上げ：あと回、まで（上限 ） | `last` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 450・459・459・482 | 残す（2026-12-14） |
| 長期 | `latest` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 374・392・392 | 残す（2026-12-14） |
| 条件 | `latest_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 392 | 残す（2026-12-14） |
| 状態 | `lead_1_3` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 419 | 残す（2026-12-14） |
| 状態 | `lead_3_6` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 419 | 残す（2026-12-14） |
| 以下 | `ledger` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 386 | 残す（2026-12-14） |
| 水準 % 超 | `level_alert` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 546・575 | 残す（2026-12-14） |
| いまは利上げの局面ではありません。 | `lights` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 452 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `lit` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 273・404・404・452 | 残す（2026-12-14） |
| への転換 | `lit_count` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 271・400 | 残す（2026-12-14） |
| 52週の最低から | `lo52` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 523・523 | 残す（2026-12-14） |
| 52週の最低から | `lo52_at` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 523 | 残す（2026-12-14） |
| 低い方から %目（〜） | `long` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 532・534・534 | 残す（2026-12-14） |
| 長期 | `longer_run` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 373・373・376 | 残す（2026-12-14） |
| 広がりは低い格付けに偏っています（CCC以下の広がりが BB の3倍以上）。 | `low_quality_led` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 516 | 残す（2026-12-14） |
| 政策金利 | `lower` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 270 | 残す（2026-12-14） |
| — | `market` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 426・426 | 残す（2026-12-14） |
| ← 利下げ側 | `market_daily` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 409 | 残す（2026-12-14） |
| へ | `max` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 283・284・311・343 | 残す（2026-12-14） |
| 区分 | `max_at` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 536 | 残す（2026-12-14） |
| の会合 | `meeting` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 370・388 | 残す（2026-12-14） |
| — | `meetings_ahead` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 265 | 残す（2026-12-14） |
| 判定しない | `met` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 393・393 | 残す（2026-12-14） |
| — | `metrics` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 268・349 | 残す（2026-12-14） |
| — | `mid` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 370 | 残す（2026-12-14） |
| へ | `min` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 283・284・402・536 | 残す（2026-12-14） |
| 区分 | `min_at` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 536 | 残す（2026-12-14） |
| — | `miss` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 554 | 残す（2026-12-14） |
| へ | `month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 280・289・298・321 | 残す（2026-12-14） |
| 政策金利（上限） | `months` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 309・311・321・330 | 残す（2026-12-14） |
| への転換 | `name` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 271・337・405・531 | 残す（2026-12-14） |
| コアPCE | `natural` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・317・462 | 残す（2026-12-14） |
| 利上げはいつ終わるか | `neutral_real` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 458・459・488 | 残す（2026-12-14） |
| — | `next_dir` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 263・399・399 | 残す（2026-12-14） |
| — | `next_year` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 370 | 残す（2026-12-14） |
| — | `next_year_ff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 370 | 残す（2026-12-14） |
| クレジットのデータを読み込めませんでした | `open` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 599 | 残す（2026-12-14） |
| へ | `p` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 278・280・282・289 | 残す（2026-12-14） |
| — | `path` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 277 | 残す（2026-12-14） |
| 年 | `pce` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 372 | 残す（2026-12-14） |
| ごろ上昇が止まる | `pce_turn` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 457・483 | 残す（2026-12-14） |
| 1997年以降の中での位置: 低い方から %目（いまより低かった週の割合）。 | `pct` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 528・531・532・534 | 残す（2026-12-14） |
| 利上げ：あと回、まで（上限 ） | `peak_upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 450・459・461 | 残す（2026-12-14） |
| — | `period` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 550 | 残す（2026-12-14） |
| 政策金利 | `policy` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 270・270・369 | 残す（2026-12-14） |
| コアPCE前年比の変化 | `price` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 353 | 残す（2026-12-14） |
| — | `rate` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 415・415 | 残す（2026-12-14） |
| 1997年以降の中での位置: 低い方から %目（いまより低かった週の割合）。 | `ratings` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 529・583 | 残す（2026-12-14） |
| いまは利上げの局面ではありません。 | `real_rate` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 453・459 | 残す（2026-12-14） |
| 年 | `rows` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 372・374・511・519 | 残す（2026-12-14） |
| （いま ） | `rule` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 526・552・554 | 残す（2026-12-14） |
| 水準 % 超 | `rules` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 515・546・546・546 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `sahm` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 273・273・273・409 | 残す（2026-12-14） |
| — | `scenarios` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 446・446・447・447 | 残す（2026-12-14） |
| — | `sep` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 369 | 残す（2026-12-14） |
| いまは利上げの局面ではありません。 | `series` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 453・453・463・469 | 残す（2026-12-14） |
| 水準 % 超 | `share` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 548・548 | 残す（2026-12-14） |
| — | `signals` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 415 | 残す（2026-12-14） |
| FRBの姿勢 | `since` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 269・524・531・532 | 残す（2026-12-14） |
| r.stage === 'normal').hit}%、全体では %）。下げの合 | `stage` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 263・510・511・519 | 残す（2026-12-14） |
| FRBの姿勢 | `stance` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 263・263・269・388 | 残す（2026-12-14） |
| — | `start` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 416 | 残す（2026-12-14） |
| 声明を読む | `statement_url` | ほかの書き手あり<br>`docs/market-monitor/rates/data/rate_turn.json` | 387・387 | 残す（2026-12-14） |
| 姿勢と条件はまだ書いていません。「失業率が4.2%以下の間は利上げ姿勢」のような | `status` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 389・433・493・592 | 残す（2026-12-14） |
| いまは利上げの局面ではありません。 | `stop` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 454 | 残す（2026-12-14） |
| 姿勢と条件はまだ書いていません。「失業率が4.2%以下の間は利上げ姿勢」のような | `summary` | ほかの書き手あり<br>`docs/market-monitor/rates/data/rate_turn.json` | 390・390 | 残す（2026-12-14） |
| — | `table` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 448 | 残す（2026-12-14） |
| 政策金利（上限） | `target` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・318 | 残す（2026-12-14） |
| — | `text` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 268・350 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `threshold` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 273・355・357・392 | 残す（2026-12-14） |
| — | `timeline` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 446 | 残す（2026-12-14） |
| ごろ | `today` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 469 | 残す（2026-12-14） |
| へ | `turn` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 280・280・295・297 | 残す（2026-12-14） |
| 政策金利（上限） | `turns` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 321・419・419・424 | 残す（2026-12-14） |
| 直近5年 | `type` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 344 | 残す（2026-12-14） |
| へ | `u` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 280・289・354 | 残す（2026-12-14） |
| 物価が下がるのを待ってからの利下げ（予防型）になる見込み | `unemp` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 463・463・467 | 残す（2026-12-14） |
| コアPCE | `unemployment` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・317・372・373 | 残す（2026-12-14） |
| — | `up26` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 554 | 残す（2026-12-14） |
| 政策金利 | `upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 270 | 残す（2026-12-14） |
| へ | `ustar` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 280 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `value` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json`<br>`docs/market-monitor/rates/data/macro_outlook.json` | 273・327・327・375 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `vector` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 355・357・426・426 | 残す（2026-12-14） |
| — | `vs_mid` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 411 | 残す（2026-12-14） |
| — | `weeks` | この段階の書き手あり<br>`docs/market-monitor/rates/data/credit.json` | 560・562・586 | 残す（2026-12-14） |
| — | `words` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 268・349 | 残す（2026-12-14） |
| 年 | `year` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 372・377・379・463 | 残す（2026-12-14） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/market-monitor/rates/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `all`（この段階の書き手あり）<br>`applies`（この段階の書き手あり）<br>`as_of`（この段階の書き手あり）<br>`backtest`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`changes`（この段階の書き手あり）<br>`chg1d`（この段階の書き手あり）<br>`chg4w`（この段階の書き手あり）<br>`cls`（この段階の書き手あり）<br>`complete_for_current_month`（この段階の書き手あり）<br>`conditions`（この段階の書き手あり）<br>`core_cpi`（この段階の書き手あり）<br>`core_pce`（この段階の書き手あり）<br>`core_pce_yoy`（この段階の書き手あり）<br>`count`（この段階の書き手あり）<br>`cpi`（この段階の書き手あり）<br>`crisis`（この段階の書き手あり）<br>`cut`（この段階の書き手あり）<br>`d13`（この段階の書き手あり）<br>`d13_alert`（この段階の書き手あり）<br>`d13_bb`（この段階の書き手あり）<br>`d13_ccc`（この段階の書き手あり）<br>`d4_caution`（この段階の書き手あり）<br>`dR`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`dgs2`（この段階の書き手あり）<br>`diff`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`distance`（この段階の書き手あり）<br>`dp`（この段階の書き手あり）<br>`du`（この段階の書き手あり）<br>`early`（この段階の書き手あり）<br>`ease`（この段階の書き手あり）<br>`easing`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`etf`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`ff`（この段階の書き手あり）<br>`ff_upper`（この段階の書き手あり）<br>`first_fire`（この段階の書き手あり）<br>`from_low_caution`（この段階の書き手あり）<br>`gap`（この段階の書き手あり）<br>`gauges`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`gs2`（この段階の書き手あり）<br>`hike`（この段階の書き手あり）<br>`hiking`（この段階の書き手あり）<br>`history`（この段階の書き手あり）<br>`hit`（この段階の書き手あり）<br>`hits`（この段階の書き手あり）<br>`hold_weeks`（この段階の書き手あり）<br>`holding`（この段階の書き手あり）<br>`hy`（この段階の書き手あり）<br>`id`（この段階の書き手あり）<br>`inputs`（この段階の書き手あり）<br>`jobs`（この段階の書き手あり）<br>`judgement_month`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`last`（この段階の書き手あり）<br>`latest`（この段階の書き手あり）<br>`latest_month`（この段階の書き手あり）<br>`lead_1_3`（この段階の書き手あり）<br>`lead_3_6`（この段階の書き手あり）<br>`ledger`（この段階の書き手あり）<br>`level_alert`（この段階の書き手あり）<br>`lights`（この段階の書き手あり）<br>`lit`（この段階の書き手あり）<br>`lit_count`（この段階の書き手あり）<br>`lo52`（この段階の書き手あり）<br>`lo52_at`（この段階の書き手あり）<br>`long`（この段階の書き手あり）<br>`longer_run`（この段階の書き手あり）<br>`low_quality_led`（この段階の書き手あり）<br>`lower`（この段階の書き手あり）<br>`market`（この段階の書き手あり）<br>`market_daily`（この段階の書き手あり）<br>`max`（この段階の書き手あり）<br>`max_at`（この段階の書き手あり）<br>`meeting`（この段階の書き手あり）<br>`meetings_ahead`（この段階の書き手あり）<br>`met`（この段階の書き手あり）<br>`metrics`（この段階の書き手あり）<br>`mid`（この段階の書き手あり）<br>`min`（この段階の書き手あり）<br>`min_at`（この段階の書き手あり）<br>`miss`（この段階の書き手あり）<br>`month`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`natural`（この段階の書き手あり）<br>`neutral_real`（この段階の書き手あり）<br>`next_dir`（この段階の書き手あり）<br>`next_year`（この段階の書き手あり）<br>`next_year_ff`（この段階の書き手あり）<br>`open`（この段階の書き手あり）<br>`p`（この段階の書き手あり）<br>`path`（この段階の書き手あり）<br>`pce`（この段階の書き手あり）<br>`pce_turn`（この段階の書き手あり）<br>`pct`（この段階の書き手あり）<br>`peak_upper`（この段階の書き手あり）<br>`period`（この段階の書き手あり）<br>`policy`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`rate`（この段階の書き手あり）<br>`ratings`（この段階の書き手あり）<br>`real_rate`（この段階の書き手あり）<br>`rows`（この段階の書き手あり）<br>`rule`（この段階の書き手あり）<br>`rules`（この段階の書き手あり）<br>`sahm`（この段階の書き手あり）<br>`scenarios`（この段階の書き手あり）<br>`sep`（この段階の書き手あり）<br>`series`（この段階の書き手あり）<br>`share`（この段階の書き手あり）<br>`signals`（この段階の書き手あり）<br>`since`（この段階の書き手あり）<br>`stage`（この段階の書き手あり）<br>`stance`（この段階の書き手あり）<br>`start`（この段階の書き手あり）<br>`statement_url`（ほかの書き手あり）<br>`status`（この段階の書き手あり）<br>`stop`（この段階の書き手あり）<br>`summary`（ほかの書き手あり）<br>`table`（この段階の書き手あり）<br>`target`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`threshold`（この段階の書き手あり）<br>`timeline`（この段階の書き手あり）<br>`today`（この段階の書き手あり）<br>`turn`（この段階の書き手あり）<br>`turns`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`u`（この段階の書き手あり）<br>`unemp`（この段階の書き手あり）<br>`unemployment`（この段階の書き手あり）<br>`up26`（この段階の書き手あり）<br>`upper`（この段階の書き手あり）<br>`ustar`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`vector`（この段階の書き手あり）<br>`vs_mid`（この段階の書き手あり）<br>`weeks`（この段階の書き手あり）<br>`words`（この段階の書き手あり）<br>`year`（この段階の書き手あり） |  |
| （区画を決められない） | `dir`（この段階の書き手あり）<br>`month`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`turns`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |

## ワークフローが自分で書く出力（.pyの外）

段階の.pyを動かすワークフローの中で、`$GITHUB_STEP_SUMMARY`に書く段。`.get()`で読むキーが、この段階のJSON（全ファイル）にあるか。

- `.github/workflows/Macro_Data_Update.yml`（行 95・96・98）: 

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | 金利画面か | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。金利画面のファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | 金利画面を含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）・投下資本の作り方（純資産＋有利子負債−現金の式・長期債務を別の期で代用しない決め方）（1）

## 本番外のコード（src/market/rates）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（4ファイル・1,151行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `json_io.py` | 54 | — | `src/market/macro_pulse/05_main.py`<br>`src/market/rates/credit_monitor.py`<br>`src/market/rates/macro_outlook.py`<br>`src/market/rates/rate_turn.py`<br>ほか3 | `common/ai_reference/bear_story_build.py`<br>`common/event_marks.py`<br>`common/health_history.py`<br>`common/macro_data/fetcher.py`<br>ほか4 | 1件 |
| `credit_monitor.py` | 258 | `.github/workflows/Macro_Data_Update.yml` | — | — | 1件 |
| `macro_outlook.py` | 471 | `.github/workflows/Macro_Data_Update.yml` | — | — | 1件 |
| `rate_turn.py` | 368 | `.github/workflows/Macro_Data_Update.yml` | — | `src/market/rates/macro_outlook.py` | 2件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
