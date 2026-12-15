# 金利画面（src/market/rates・docs/market-monitor/rates）の出力の一覧

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`rates_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`docs/market-monitor/rates/index.html`があれば「効く」
- 残す／消す: 金利画面の新設（2026-12-14、[[RATE-TURN-SCREEN-1]]）で足した段階

**件数**: 出力 3（ファイル 3・人が見るもの 0）／読み手0件 0／テストだけ 0／1件 1／2件以上 2／規則の二重 1（検出式 11種のうち。金利画面のファイルを含むもの 0）

**画面の項目**: 画面が読むキー 145（この段階の書き手あり 140・ほかの書き手あり 5・画面の中で作る値 0・**書き手なし 0**）／書き手があるのに誰も読まないキー **6**（今の書き手のコードに無いキー 5 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 0件＋ファイル名で当たった行 0件／解決できた読み込み 1件＋ファイル名で当たった行 5件（0.0%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `docs/market-monitor/rates/data/macro_outlook_history.json`<br>（1ファイル） | ⑥の毎日の判定（利上げの残りの回数・利下げ条件の月）の記録。macro_outlook.py が積み、macro_outlook.json の changes（判定の変化）を作るのに読む | `macro_outlook.py:main` | 1 | — | — | — | 残す（2026-12-14） |
| 2件以上 | `docs/market-monitor/rates/data/macro_outlook.json`<br>（1ファイル） | 金利画面の⑥ 物価と雇用の見通し（コアPCE・失業率の回帰の道筋・利上げの残りの回数と利下げ条件の月の3シナリオ・失業率が上がる危険と見張り）。Macro_Data_Update が rate_turn.py の後に macro_outlook.py で毎日作り直す。市場の予想は使わない（[[MACRO-OUTLOOK-1]]） | `macro_outlook.py:main` | 2 | market-monitor/rates/index.html（直接） | 効く: 金利画面 | — | 残す（2026-12-14） |
| 2件以上 | `docs/market-monitor/rates/data/rate_turn.json`<br>（1ファイル） | 金利画面のデータ（判断月の値・3計器の点灯と段階・SEP の中央値・声明の台帳と最新値の距離・道筋と履歴・過去の転換での成績）。Macro_Data_Update が系列の取得の後に rate_turn.py で毎日作り直す。FRED は呼ばず、保存した系列だけから作る | `rate_turn.py:main` | 2 | market-monitor/rates/index.html（直接） | 効く: 金利画面 | — | 残す（2026-12-14） |

### 人が見るもの（Step Summary・Discord）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|

## 読み手の内訳

### `docs/market-monitor/rates/data/macro_outlook_history.json`（1件）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `entries`(1)
- Python・保存済みファイル: `src/market/rates/macro_outlook.py` 行 48

### `docs/market-monitor/rates/data/macro_outlook.json`（2件以上）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `changes`(2)・`cycle`(2)・`generated_at`(2)・`hiking`(2)・`history_days`(2)・`inputs`(2)・`month`(2)・`months`(2)・`notes`(2)・`params`(2)・`scenarios`(2)・`timeline`(2)・`today`(2)・`unemployment`(2)
- Python・保存済みファイル: `src/market/rates/macro_outlook.py` 行 47
- JS・HTML・保存済みファイル: `docs/market-monitor/rates/index.html` 行 575

### `docs/market-monitor/rates/data/rate_turn.json`（2件以上）
- 起動元: .github/workflows/Macro_Data_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `backtest`(2)・`changes`(2)・`complete_for_current_month`(2)・`gauges`(2)・`generated_at`(2)・`history`(2)・`judgement_month`(2)・`latest`(2)・`ledger`(2)・`lit_count`(2)・`market_daily`(2)・`meetings_ahead`(2)・`metrics`(2)・`path`(2)・`policy`(2)・`sahm`(2)・`sep`(2)・`stage`(2)・`stance`(2)・`turns`(2)
- Python・保存済みファイル: `src/market/rates/rate_turn.py` 行 33
- JS・HTML・保存済みファイル: `docs/market-monitor/rates/index.html` 行 391

## 画面の項目

画面（`docs/market-monitor/rates/index.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `core_cpi_yoy`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: evaluate_ledger が、台帳（config/fomc_stance_ledger.json）の条件の indicator の名前で選んで読む
- `cpi_yoy`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: evaluate_ledger が、台帳（config/fomc_stance_ledger.json）の条件の indicator の名前で選んで読む
- `cut_month`（`docs/market-monitor/rates/data/macro_outlook_history.json`）: 残す（動的な読み）: macro_outlook.py の history_changes が、判定の種類の名前（hikes・cut_month）をループで渡して読む
- `none`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: 金利画面の renderBacktest が S[k] の形（キーを変数で渡す）で読む
- `one`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（動的な読み）: 金利画面の renderBacktest が S[k] の形（キーを変数で渡す）で読む
- `side`（`docs/market-monitor/rates/data/rate_turn.json`）: 残す（確認用）: 物価と雇用の動きの判定の言葉だけの部分。tests/test_rate_turn.py（テスト）が読む。画面は text を読む

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `m12`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `m24`（`docs/market-monitor/rates/data/macro_outlook.json`）
- `statement_url`（`docs/market-monitor/rates/data/rate_turn.json`）
- `status`（`docs/market-monitor/rates/data/rate_turn.json`）
- `summary`（`docs/market-monitor/rates/data/rate_turn.json`）

### `docs/market-monitor/rates/index.html`（145項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| — | `actual_end` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 440 | 残す（2026-12-14） |
| 利上げへの転換 | `all` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 382・541・541 | 残す（2026-12-14） |
| ← 利下げ側 | `applies` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 368 | 残す（2026-12-14） |
| — | `as_of` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 369 | 残す（2026-12-14） |
| — | `backtest` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 373 | 残す（2026-12-14） |
| SEP 政策金利 | `bands` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 486・489・501・502 | 残す（2026-12-14） |
| — | `base` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 374 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `changes` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 315・549 | 残す（2026-12-14） |
| 今月分の材料（雇用統計など）がまだそろわないため、前の月で判定しています | `complete_for_current_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 215 | 残す（2026-12-14） |
| 条件 | `conditions` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 349・349 | 残す（2026-12-14） |
| — | `core_cpi` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269 | 残す（2026-12-14） |
| コアPCE | `core_pce` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・275・330・337 | 残す（2026-12-14） |
| コアPCE | `core_pce_yoy` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 336・337 | 残す（2026-12-14） |
| ごろ | `count` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 414・415・415・444 | 残す（2026-12-14） |
| コアPCE | `cpi` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・275 | 残す（2026-12-14） |
| 見張り： | `credit6` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 542・542 | 残す（2026-12-14） |
| 見張り： | `curve` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 542 | 残す（2026-12-14） |
| 長短金利は逆転していない | `curve_positive` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 538 | 残す（2026-12-14） |
| 利上げへの転換 | `cut` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 380・380・411・411 | 残す（2026-12-14） |
| 回${x.last ? ' | `cut_lag` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 522・563 | 残す（2026-12-14） |
| 利下げ条件 実質% | `cut_real` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 474・474・475・522 | 残す（2026-12-14） |
| — | `cycle` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 554 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `dR` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 313・313・313・313 | 残す（2026-12-14） |
| 実効FF金利 | `date` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 424・549・556 | 残す（2026-12-14） |
| — | `dgs2` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 369 | 残す（2026-12-14） |
| — | `diff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 328 | 残す（2026-12-14） |
| — | `dir` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 221・296 | 残す（2026-12-14） |
| 判定しない | `distance` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 351・351 | 残す（2026-12-14） |
| コアPCE前年比の変化 | `dp` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311・318 | 残す（2026-12-14） |
| → あと回${x.last ? | `dp6` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 445 | 残す（2026-12-14） |
| 利上げ局面ではないため、政策金利は据え置きのままとして計算しています。 | `dp6_stop` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 443・556 | 残す（2026-12-14） |
| 失業率（3か月平均）の変化 | `du` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 312・318 | 残す（2026-12-14） |
| — | `end` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 374 | 残す（2026-12-14） |
| への転換を指す計器は 本。色のついた範囲に入ると点灯します。 | `entries` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 359・392・577 | 残す（2026-12-14） |
| — | `events` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 439 | 残す（2026-12-14） |
| 年 | `ff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 330・331・472・472 | 残す（2026-12-14） |
| 実効FF金利 | `ff_effective` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 424・424 | 残す（2026-12-14） |
| 最後の利上げ | `ff_upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 472・479・500・513 | 残す（2026-12-14） |
| 値は改定後のデータで、当時の速報値ではありません。ショック（関税・原油など）や景 | `frbus` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 562 | 残す（2026-12-14） |
| 回 | `from` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 549 | 残す（2026-12-14） |
| へ | `gap` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 236・238・240・247 | 残す（2026-12-14） |
| 失業率が自然失業率より低い | `gap_negative` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 537 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `gauges` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 313・315・360 | 残す（2026-12-14） |
| — | `generated_at` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 213・214 | 残す（2026-12-14） |
| 政策金利（上限） | `gs2` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・276 | 残す（2026-12-14） |
| 利上げへの転換 | `hike` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 380 | 残す（2026-12-14） |
| ・ | `hikes` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 556 | 残す（2026-12-14） |
| — | `hiking` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 410・555 | 残す（2026-12-14） |
| — | `history` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 267 | 残す（2026-12-14） |
| まだ変化はありません（毎日の判定を 日分記録しています。指標が出るたびに計算し直 | `history_days` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 550 | 残す（2026-12-14） |
| 状態 | `hits` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 376 | 残す（2026-12-14） |
| 利下げ条件に届くのはごろ（中心） | `inputs` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 420 | 残す（2026-12-14） |
| 値は改定後のデータで、当時の速報値ではありません。ショック（関税・原油など）や景 | `insurance` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 563 | 残す（2026-12-14） |
| 失業率（3か月平均）の変化 | `jobs` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 312 | 残す（2026-12-14） |
| — | `judgement_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 214 | 残す（2026-12-14） |
| 利上げ局面ではないため、政策金利は据え置きのままとして計算しています。 | `key` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 408・430・430・431 | 残す（2026-12-14） |
| 回 | `kind` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 549・549・549 | 残す（2026-12-14） |
| → あと回${x.last ? | `last` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 415・444・444・521 | 残す（2026-12-14） |
| 最後の利上げ | `last_hike` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 479・479 | 残す（2026-12-14） |
| 長期 | `latest` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 332・350・350 | 残す（2026-12-14） |
| 条件 | `latest_month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 350 | 残す（2026-12-14） |
| 状態 | `lead_1_3` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 377 | 残す（2026-12-14） |
| 状態 | `lead_3_6` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 377 | 残す（2026-12-14） |
| 以下 | `ledger` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 344 | 残す（2026-12-14） |
| — | `lights` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 535 | 残す（2026-12-14） |
| コアPCE | `lines` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 487・490・490 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `lit` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 231・362・362・539 | 残す（2026-12-14） |
| への転換 | `lit_count` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 229・358 | 残す（2026-12-14） |
| 長期 | `longer_run` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 331・331・334 | 残す（2026-12-14） |
| 政策金利 | `lower` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 228 | 残す（2026-12-14） |
| 失業率が +pt 以上上がる確率 | `m12` | ほかの書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json` | 540・541・541 | 残す（2026-12-14） |
| 失業率が +pt 以上上がる確率 | `m24` | ほかの書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json` | 540・541 | 残す（2026-12-14） |
| — | `market` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 384・384 | 残す（2026-12-14） |
| ← 利下げ側 | `market_daily` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 367 | 残す（2026-12-14） |
| の会合 | `meeting` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 328・346 | 残す（2026-12-14） |
| — | `meetings_ahead` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 223 | 残す（2026-12-14） |
| 判定しない | `met` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 351・351 | 残す（2026-12-14） |
| — | `metrics` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 226・307 | 残す（2026-12-14） |
| — | `mid` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 328 | 残す（2026-12-14） |
| へ | `month` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 238・247・256・279 | 残す（2026-12-14） |
| 政策金利（上限） | `months` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 267・269・279・288 | 残す（2026-12-14） |
| コアPCE | `natural` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・275・492・503 | 残す（2026-12-14） |
| 中立の実質金利 | `neutral_real` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 425 | 残す（2026-12-14） |
| — | `next_dir` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 221・357・357 | 残す（2026-12-14） |
| — | `next_year` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 328 | 残す（2026-12-14） |
| — | `next_year_ff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 328 | 残す（2026-12-14） |
| 回${x.last ? ' | `notes` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 522・530・562・563 | 残す（2026-12-14） |
| へ | `p` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 236・238・240・247 | 残す（2026-12-14） |
| ・ | `pace` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 556 | 残す（2026-12-14） |
| 利上げ局面ではないため、政策金利は据え置きのままとして計算しています。 | `params` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 443・474・474・475 | 残す（2026-12-14） |
| — | `path` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 235 | 残す（2026-12-14） |
| 年 | `pce` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 330 | 残す（2026-12-14） |
| コアPCE | `pce_target` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 487 | 残す（2026-12-14） |
| 物価の上昇が止まる | `pce_turn` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 480・480 | 残す（2026-12-14） |
| → あと回${x.last ? | `peak_upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 415・444・521 | 残す（2026-12-14） |
| 政策金利 | `policy` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 228・228・327 | 残す（2026-12-14） |
| コアPCE前年比の変化 | `price` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 311 | 残す（2026-12-14） |
| — | `rate` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 373・373・536・536 | 残す（2026-12-14） |
| → あと回${x.last ? | `real_rate` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 445・472・479・500 | 残す（2026-12-14） |
| 失業率が +pt 以上上がる確率 | `rise` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 540 | 残す（2026-12-14） |
| — | `risk` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 535 | 残す（2026-12-14） |
| 中段の帯は過去の検証での誤差の目安（1年 ±${T.rmse.core_pce[ | `rmse` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 529・529・529・530 | 残す（2026-12-14） |
| 年 | `rows` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 330・332 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `sahm` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 231・231・231・367 | 残す（2026-12-14） |
| 回 | `scenario` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 549・549 | 残す（2026-12-14） |
| 止める実質 | `scenarios` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 408・429・439・439 | 残す（2026-12-14） |
| SEP 政策金利 | `sep` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 327・485・488・493 | 残す（2026-12-14） |
| 中立の実質金利 | `sep_longer_run_ff` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 425 | 残す（2026-12-14） |
| — | `series` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 439 | 残す（2026-12-14） |
| — | `signals` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 373 | 残す（2026-12-14） |
| いまの姿勢 | `since` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 227 | 残す（2026-12-14） |
| — | `stage` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 221 | 残す（2026-12-14） |
| いまの姿勢 | `stance` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 221・221・227・346 | 残す（2026-12-14） |
| — | `start` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 374 | 残す（2026-12-14） |
| 失業率が自然失業率より低い | `state` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 537・537・537・538 | 残す（2026-12-14） |
| 声明を読む | `statement_url` | ほかの書き手あり<br>`docs/market-monitor/rates/data/rate_turn.json` | 345・345 | 残す（2026-12-14） |
| 姿勢と条件はまだ書いていません。「失業率が4.2%以下の間は利上げ姿勢」のような | `status` | ほかの書き手あり<br>`docs/market-monitor/rates/data/rate_turn.json` | 347・391・575 | 残す（2026-12-14） |
| ・ | `step` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 556 | 残す（2026-12-14） |
| → あと回${x.last ? | `stop` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 445・445・445・445 | 残す（2026-12-14） |
| 姿勢と条件はまだ書いていません。「失業率が4.2%以下の間は利上げ姿勢」のような | `summary` | ほかの書き手あり<br>`docs/market-monitor/rates/data/rate_turn.json` | 348・348 | 残す（2026-12-14） |
| 年12月 | `table` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 513 | 残す（2026-12-14） |
| 政策金利（上限） | `target` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・276・432 | 残す（2026-12-14） |
| 実効FF金利 | `target_upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 424 | 残す（2026-12-14） |
| — | `text` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 226・308 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `threshold` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 231・313・315・350 | 残す（2026-12-14） |
| 読み方 | `timeline` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 439・527 | 残す（2026-12-14） |
| 回 | `to` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 549 | 残す（2026-12-14） |
| — | `today` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 440 | 残す（2026-12-14） |
| へ | `turn` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 238・238・253・255 | 残す（2026-12-14） |
| 政策金利（上限） | `turns` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 279・377・377・382 | 残す（2026-12-14） |
| 直近5年 | `type` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 302・540・540・541 | 残す（2026-12-14） |
| へ | `u` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 238・247・312 | 残す（2026-12-14） |
| 見張り： | `u6` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 542・542 | 残す（2026-12-14） |
| 下段の帯は：1年 ±${num(T.rmse.unemp[ | `u_band` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 530 | 残す（2026-12-14） |
| 失業率が自然失業率より低い | `u_not_rising` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 537 | 残す（2026-12-14） |
| 失業率 | `u_watch` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 490・490 | 残す（2026-12-14） |
| コアPCE（予想） | `unemp` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 473・473・489・489 | 残す（2026-12-14） |
| コアPCE | `unemployment` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 269・275・330・331 | 残す（2026-12-14） |
| 政策金利 | `upper` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 228 | 残す（2026-12-14） |
| へ | `ustar` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 238 | 残す（2026-12-14） |
| 失業率が直近の最低から % 上がり、サーム則の目安（%）を超えています。 | `value` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 231・285・285・333 | 残す（2026-12-14） |
| 合わせた強さ（目安の金利の変化） | `vector` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 313・315・384・384 | 残す（2026-12-14） |
| — | `vs_mid` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 369 | 残す（2026-12-14） |
| — | `words` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 226・307 | 残す（2026-12-14） |
| 年 | `year` | この段階の書き手あり<br>`docs/market-monitor/rates/data/macro_outlook.json`<br>`docs/market-monitor/rates/data/macro_outlook_history.json` | 330・335・337・513 | 残す（2026-12-14） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/market-monitor/rates/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `actual_end`（この段階の書き手あり）<br>`all`（この段階の書き手あり）<br>`applies`（この段階の書き手あり）<br>`as_of`（この段階の書き手あり）<br>`backtest`（この段階の書き手あり）<br>`bands`（この段階の書き手あり）<br>`base`（この段階の書き手あり）<br>`changes`（この段階の書き手あり）<br>`complete_for_current_month`（この段階の書き手あり）<br>`conditions`（この段階の書き手あり）<br>`core_cpi`（この段階の書き手あり）<br>`core_pce`（この段階の書き手あり）<br>`core_pce_yoy`（この段階の書き手あり）<br>`count`（この段階の書き手あり）<br>`cpi`（この段階の書き手あり）<br>`credit6`（この段階の書き手あり）<br>`curve`（この段階の書き手あり）<br>`curve_positive`（この段階の書き手あり）<br>`cut`（この段階の書き手あり）<br>`cut_lag`（この段階の書き手あり）<br>`cut_real`（この段階の書き手あり）<br>`cycle`（この段階の書き手あり）<br>`dR`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`dgs2`（この段階の書き手あり）<br>`diff`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`distance`（この段階の書き手あり）<br>`dp`（この段階の書き手あり）<br>`dp6`（この段階の書き手あり）<br>`dp6_stop`（この段階の書き手あり）<br>`du`（この段階の書き手あり）<br>`end`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`ff`（この段階の書き手あり）<br>`ff_effective`（この段階の書き手あり）<br>`ff_upper`（この段階の書き手あり）<br>`frbus`（この段階の書き手あり）<br>`gap`（この段階の書き手あり）<br>`gap_negative`（この段階の書き手あり）<br>`gauges`（この段階の書き手あり）<br>`generated_at`（この段階の書き手あり）<br>`gs2`（この段階の書き手あり）<br>`hike`（この段階の書き手あり）<br>`hikes`（この段階の書き手あり）<br>`hiking`（この段階の書き手あり）<br>`history`（この段階の書き手あり）<br>`history_days`（この段階の書き手あり）<br>`hits`（この段階の書き手あり）<br>`inputs`（この段階の書き手あり）<br>`insurance`（この段階の書き手あり）<br>`jobs`（この段階の書き手あり）<br>`judgement_month`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`last`（この段階の書き手あり）<br>`last_hike`（この段階の書き手あり）<br>`latest`（この段階の書き手あり）<br>`latest_month`（この段階の書き手あり）<br>`lead_1_3`（この段階の書き手あり）<br>`lead_3_6`（この段階の書き手あり）<br>`ledger`（この段階の書き手あり）<br>`lights`（この段階の書き手あり）<br>`lines`（この段階の書き手あり）<br>`lit`（この段階の書き手あり）<br>`lit_count`（この段階の書き手あり）<br>`longer_run`（この段階の書き手あり）<br>`lower`（この段階の書き手あり）<br>`m12`（ほかの書き手あり）<br>`m24`（ほかの書き手あり）<br>`market`（この段階の書き手あり）<br>`market_daily`（この段階の書き手あり）<br>`meeting`（この段階の書き手あり）<br>`meetings_ahead`（この段階の書き手あり）<br>`met`（この段階の書き手あり）<br>`metrics`（この段階の書き手あり）<br>`mid`（この段階の書き手あり）<br>`month`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`natural`（この段階の書き手あり）<br>`neutral_real`（この段階の書き手あり）<br>`next_dir`（この段階の書き手あり）<br>`next_year`（この段階の書き手あり）<br>`next_year_ff`（この段階の書き手あり）<br>`notes`（この段階の書き手あり）<br>`p`（この段階の書き手あり）<br>`pace`（この段階の書き手あり）<br>`params`（この段階の書き手あり）<br>`path`（この段階の書き手あり）<br>`pce`（この段階の書き手あり）<br>`pce_target`（この段階の書き手あり）<br>`pce_turn`（この段階の書き手あり）<br>`peak_upper`（この段階の書き手あり）<br>`policy`（この段階の書き手あり）<br>`price`（この段階の書き手あり）<br>`rate`（この段階の書き手あり）<br>`real_rate`（この段階の書き手あり）<br>`rise`（この段階の書き手あり）<br>`risk`（この段階の書き手あり）<br>`rmse`（この段階の書き手あり）<br>`rows`（この段階の書き手あり）<br>`sahm`（この段階の書き手あり）<br>`scenarios`（この段階の書き手あり）<br>`sep`（この段階の書き手あり）<br>`sep_longer_run_ff`（この段階の書き手あり）<br>`series`（この段階の書き手あり）<br>`signals`（この段階の書き手あり）<br>`since`（この段階の書き手あり）<br>`stage`（この段階の書き手あり）<br>`stance`（この段階の書き手あり）<br>`start`（この段階の書き手あり）<br>`state`（この段階の書き手あり）<br>`statement_url`（ほかの書き手あり）<br>`status`（ほかの書き手あり）<br>`step`（この段階の書き手あり）<br>`stop`（この段階の書き手あり）<br>`summary`（ほかの書き手あり）<br>`table`（この段階の書き手あり）<br>`target`（この段階の書き手あり）<br>`target_upper`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`threshold`（この段階の書き手あり）<br>`timeline`（この段階の書き手あり）<br>`today`（この段階の書き手あり）<br>`turn`（この段階の書き手あり）<br>`turns`（この段階の書き手あり）<br>`type`（この段階の書き手あり）<br>`u`（この段階の書き手あり）<br>`u6`（この段階の書き手あり）<br>`u_band`（この段階の書き手あり）<br>`u_not_rising`（この段階の書き手あり）<br>`u_watch`（この段階の書き手あり）<br>`unemp`（この段階の書き手あり）<br>`unemployment`（この段階の書き手あり）<br>`upper`（この段階の書き手あり）<br>`ustar`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`vector`（この段階の書き手あり）<br>`vs_mid`（この段階の書き手あり）<br>`words`（この段階の書き手あり）<br>`year`（この段階の書き手あり） |  |
| （区画を決められない） | `bands`（この段階の書き手あり）<br>`changes`（この段階の書き手あり）<br>`core_pce`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`dir`（この段階の書き手あり）<br>`ff_upper`（この段階の書き手あり）<br>`from`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`month`（この段階の書き手あり）<br>`months`（この段階の書き手あり）<br>`natural`（この段階の書き手あり）<br>`real_rate`（この段階の書き手あり）<br>`scenario`（この段階の書き手あり）<br>`to`（この段階の書き手あり）<br>`turns`（この段階の書き手あり）<br>`unemp`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |

## ワークフローが自分で書く出力（.pyの外）

段階の.pyを動かすワークフローの中で、`$GITHUB_STEP_SUMMARY`に書く段。`.get()`で読むキーが、この段階のJSON（全ファイル）にあるか。

- `.github/workflows/Macro_Data_Update.yml`（行 91・92・94）: 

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
| 成長率の上限・下限 | 2 | `src/value/tanuki_valuation/calculator/segment_growth_xbrl.py:122`<br>`src/value/tanuki_valuation/calculator/segment_growth_xbrl.py:123`<br>`src/value/tanuki_valuation/fcf_swing.py:18` | いいえ |

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）

## 本番外のコード（src/market/rates）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（3ファイル・866行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `json_io.py` | 27 | — | `src/market/macro_pulse/05_main.py`<br>`src/market/rates/macro_outlook.py`<br>`src/market/rates/rate_turn.py` | `common/health_history.py`<br>`common/macro_data/fetcher.py`<br>`common/market_data/calendar_universe.py`<br>`common/market_data/fetcher.py`<br>ほか1 | 1件 |
| `macro_outlook.py` | 471 | `.github/workflows/Macro_Data_Update.yml` | — | — | 1件 |
| `rate_turn.py` | 368 | `.github/workflows/Macro_Data_Update.yml` | — | `src/market/rates/macro_outlook.py` | 2件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 0件
