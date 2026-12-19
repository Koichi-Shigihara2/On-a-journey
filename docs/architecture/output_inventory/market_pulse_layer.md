# Market Pulse（src/market/market_pulse・docs/market-monitor/market-pulse）の出力の一覧（段階1の下書き）

[[OUTPUT-INVENTORY-CHECK-1]]の段階1。`scripts/inventory/build_output_inventory.py`がASTとgrepで作った一覧で、手で直さない（作り直すときはスクリプトを実行する）。機械が読む形は`market_pulse_layer.json`。「何か」の欄だけは人・AIの注記（スクリプトの`ANNOTATIONS`）で、空なら書き手の関数名を見る。

- 読み手の数: その出力のファイルを読む本番のコードのファイルの数（テストを除く。ワークフロー・JS・HTMLを含む）。「その場で計算」は、ファイルを読まずに同じ中身を関数で作り直す読み手のファイルの数
- 画面: 直接（docs/のページがそのファイルを読む）と経由（読み手のPythonのファイル〈呼び出しを3段までたどった箇所を含む〉がdocs/に書くファイルを読むページ。推定。経由の元は「読み手の内訳」）
- 投資判断: 読み手（その場で計算を含む、テストを除く）に`src/value/tanuki_valuation/`・`src/value/tanuki_score/`・`src/value/hypecore/`・`src/tail/`・`src/market/market_pulse/`・`docs/market-monitor/market-pulse/index.html`があれば「効く」
- 残す／消す: 段階2の判断（2026-10-23、Koichiさんの判断）。手で動かすスクリプト4つを消し、出力はすべて残す。sp500_tickers.json・nyse_holidays.json は市場データ層・MACRO PULSE との二重で、R-A の終わりの見直し（論点⑤）で扱う。誰も読まないキー48は残す（下の注記）。スクリプトの`DECISIONS`に写す。消したものは下の「消したもの」に記録だけ残す

**件数**: 出力 13（ファイル 12・人が見るもの 1）／読み手0件 0／テストだけ 0／1件 2／2件以上 10／規則の二重 0（検出式 21種のうち。Market Pulseのファイルを含むもの 0）

**画面の項目**: 画面が読むキー 252（この段階の書き手あり 247・ほかの書き手あり 5・画面の中で作る値 0・**書き手なし 0**）／書き手があるのに誰も読まないキー **56**（今の書き手のコードに無いキー 14 は数えない）

**止める条件**（1割）: 書き手が外にもある・書き手のパスを決めきれない 0＋0件（0.0%）、読み方を決めきれない読み込み 2件＋ファイル名で当たった行 4件／解決できた読み込み 29件＋ファイル名で当たった行 42件（7.8%）→ 当たらない

読み手の照合（2026-10-21から）: ファイル名で当たった行は、その行のパスを組み立て（os.path.join・f文字列・Path の /・モジュールの定数・JS の + と定数・ワークフローの代入）までたどって解決し、出力のパスの型と全体で照合する。同じ名前の別のフォルダのファイルを読む行・ファイル名を比べるだけの行は読み手にしない。ワークフローの cp・rsync で写したファイルを読む行は、元の出力の読み手とする

フォルダを決めきれない行（ファイル名で当たった行）:
- `common/method_change.py` 行 43（`docs/market-monitor/market-pulse/data/latest.json`）: `"tanuki": ("docs/value-monitor/tanuki_valuation/data", "{T}/latest.json"),`
- `scripts/method_change_scope.py` 行 199（`docs/market-monitor/market-pulse/data/latest.json`）: `p = os.path.join(src, t, "latest.json")`
- `src/market/market_pulse/headlines_store.py` 行 182（`${RUNNER_TEMP}/headlines_pending.json`）: `PENDING_NAME = "headlines_pending.json"   # GitHub Actions の一時のフォルダ（RUNNER_TEMP、同じ job の段で共有）に置く`
- `src/universe/fear_regime.py` 行 136（`docs/market-monitor/market-pulse/data/latest.json`）: `dil = _jl(p / "latest.json").get("financial_health", {}).get("dilution_3yr_annual_pct")`

## 消したもの（段階2、2026-10-23）

- `src/market/market_pulse/backfill_implb.py・backfill_implc.py・backfill_stage_conclusions.py・backfill_tech_pulse.py`: 削除（2026-10-23、Koichiさんの判断）。手で動かす一過性の付け足し・補完で適用済み（implb は eb6cf8d98d〈2026-10-01〉、implc は 01634073a9・747936b56c〈2026-10-09〉、stage_conclusions は 59406c6131・14b03af90f〈2026-09-30〉、tech_pulse は 140ce1877c〈2026-05-03〉・c50a9f3ded〈2026-05-21〉）。ワークフロー・ほかのコード・テストからの参照は無かった。過去の記録（BACKLOG_DONE.md・MARKET_PULSE_REDESIGN.md の経緯）は残す

## 出力（読み手0件 → テストだけ → 1件 → 2件以上）

| 区分 | 出力（パスの型） | 何か | 書き手 | 読み手の数（その場で計算） | 画面 | 投資判断 | 定義 | 残す／消す |
|---|---|---|---|---|---|---|---|---|
| 1件 | `docs/market-monitor/market-pulse/data/market_data.csv`<br>（1ファイル） | market_data.json の指標を平らにした1日1行（指標_value 等）。**AIの出力（Grok）**: summary 列（judgment 列は summary から取り出す） | `collect_and_send.py:save_data_to_json_and_csv`<br>`collect_and_send.py:save_data_to_json_and_csv` | 1 | market-monitor/market-pulse/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気） | AS-IS-386 | 残す（2026-10-23） |
| 1件 | `src/market/market_pulse/02_market_rss.txt`<br>（1ファイル） | 市況のニュースを取るRSSの一覧（Google Newsの検索7本）。**コードの書き手は無い（人の手で書く静的なファイル）**。collect_and_send.py の get_market_news が読む |  | 1 | market-monitor/market-pulse/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `${RUNNER_TEMP}/headlines_pending.json` | その回の見出しの積み足しの入力（items・訳と判定・取得の時刻・回・配信元の結果）。GitHub Actions の一時のフォルダに置き、同じ job のheadlines_push.py が push の衝突のときに見出しのファイルをリモートの版に戻してから積み足し直すのに読む（commit しない。手元では書かない） | `headlines_store.py:save_pending` | 2 | — | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/breadth_data.json`<br>（1ファイル） | S&P500の構成銘柄の騰落・新高値・新安値・50日線の上の割合（breadth_calculator.py）。collect_and_send.py が読んで market_data.json に写す | `breadth_calculator.py:save_breadth` | 4 | market-monitor/market-pulse/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気） | AS-IS-334 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>（52ファイル） | 見出しの日ごとの積み足し（記事の時刻の米国東部の日付で1ファイル。題名・時刻・リンク・出典・also_in・title_updates、夜の回の訳・判定と、取得の記録 fetches）。書き手は headlines_store.py の accumulate（6時間ごとの Market_Pulse_Headlines.yml と夜の Market Pulse の回）。読み手は System Health の [N]（fetches の最新が12時間より古ければ⚠️、24時間より古ければ🔴）。大きく動いた日の事後分析の材料H（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③）の入力。merge=ours にしない（push の衝突は headlines_push.py が積み足し直す） | `headlines_store.py:accumulate` | 2・テスト4 | — | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`<br>（4ファイル） | 大きく動いた日の原因の仮説（**AIの出力（Grok）**、参考表示。判定に使わない）。書き手は postmortem_hypotheses.py の write（夜の Market Pulse の回が材料を作った日に1回だけ。過去の日は --date）。読み手は同じファイルの run_nightly（保存した内容から Discord の1行を作る）と画面 postmortem.html（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ④） | `postmortem_hypotheses.py:write` | 4 | market-monitor/market-pulse/index.html（経由）<br>market-monitor/market-pulse/postmortem.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/intraday/{date_et}.json`<br>（90ファイル） | 10本（^GSPC・^IXIC・^VIX・^TNX・DX-Y.NYB・CL=F・GC=F・HYG・ES=F・NQ=F）の5分足の日ごとの保存（ETの日付で1ファイル、銘柄ごとにt〈HH:MM ET〉・o・h・l・c・v の列の配列、整形なし、取れなかった銘柄は missing）。書き手は intraday_store.py の update（夜の Market Pulse の回。直近10取引日のうち無い日・足りない日だけ取り直す）。読み手は System Health の [O]（直近の取引日のファイルが無ければ⚠️）。大きく動いた日の事後分析の材料M・X（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③）の入力。Yahooの5分足は今日から60日（暦日）で消えるため残す | `intraday_store.py:update` | 2・テスト3 | — | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/latest.json`<br>（1ファイル） | market_data.json の最新のエントリだけ（同じ書き手 save_data_to_json_and_csv が、履歴と一緒に毎回書く）。最新だけを読む所（TANUKI SCORE の画面・TANUKI のパイプライン・ポートフォリオのスナップショット・System Health・検査）が、履歴ぜんぶ（5MB超）の代わりに読む。最新以外のエントリの sector_rotation.trail は履歴に複製しない（日足から作り直せる）。common/market_pulse_data.py | `collect_and_send.py:save_data_to_json_and_csv` | 11・テスト5 | portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（直接）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（直接）<br>value-monitor/hypecore/index.html（直接）<br>value-monitor/stonks-silo/index.html（直接）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（直接）<br>value-monitor/tanuki_valuation/stock.html（直接） | 効く: 理論株価・判定（TANUKI VALUATION） | AS-IS-056・AS-IS-071 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/market_data.json`<br>（1ファイル） | 1日1エントリの市況（指標・センチメント・F&G・Tech Pulse・資金の流れ・クレジット・8段階の結論・天気・data_quality 等）。画面が読む。**AIの出力（Grok）**: summary・haiku（comments_history は2026-11-27に書くのをやめた。画面が前のエントリの summary から作る）（judgment は summary から取り出す）、headlines の items の title_ja・market と translation・relevance。2026-09-26からの再設計（MARKET_PULSE_REDESIGN.md、実装A〜C）で足したキー: stage_conclusions・weather・data_quality・ai_facts・hindenburg・sector_rotation・semis_m7・commodity_fx・watch_list・headlines・calendar・futures | `collect_and_send.py:save_data_to_json_and_csv` | 10・テスト7 | market-monitor/market-pulse/index.html（直接）<br>portfolio/index.html（経由）<br>portfolio/tail/detail.html（経由）<br>portfolio/tail/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/adjusted_eps_analyzer/stock.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（直接）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: 理論株価・判定（TANUKI VALUATION）・Market Pulse（市況の判定・8段階の結論・天気）・Market Pulseの画面 | AS-IS-300・AS-IS-388・AS-IS-390 | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/materials/{date_et}.json`<br>（13ファイル） | 大きく動いた日（S&P500かNASDAQが±2σ）の事後分析の材料 M・X・C・E・H（各項目にID、欠けは missing）。書き手は postmortem_materials.py の write（夜の Market Pulse の回が起動した日だけ。過去の日は --date）。読み手は System Health の [S]（起動した日のファイルが無ければ⚠️）。画面 postmortem.html と仮説（postmortem_hypotheses.py）が読む（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③〜⑤） | `postmortem_materials.py:write` | 4 | market-monitor/market-pulse/index.html（経由）<br>market-monitor/market-pulse/postmortem.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気） | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/postmortem/index.json`<br>（1ファイル） | 大きく動いた日の一覧（画面の日付の選択）と、Market Pulse のトップの1行（banner）。書き手は postmortem_page.py。読み手は画面 index.html・postmortem.html | `postmortem_page.py:_write` | 4 | market-monitor/market-pulse/index.html（直接）<br>market-monitor/market-pulse/postmortem.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気）・Market Pulseの画面 | — | 残す（2026-10-23） |
| 2件以上 | `docs/market-monitor/market-pulse/data/postmortem/{date_et}.json`<br>（14ファイル） | 大きく動いた日のページの付け足し（保有の銘柄の当日の変化率、T+1・T+5 の指数・米10年債・11業種のETF）。書き手は postmortem_page.py（夜の回。過去の日は --date）。読み手は画面 postmortem.html | `postmortem_page.py:_write` | 4 | market-monitor/market-pulse/index.html（直接）<br>market-monitor/market-pulse/postmortem.html（直接）<br>value-monitor/adjusted_eps_analyzer/index.html（経由）<br>value-monitor/hypecore/detail.html（経由）<br>value-monitor/hypecore/index.html（経由）<br>value-monitor/stonks-silo/index.html（経由）<br>value-monitor/tanuki_score/index.html（経由）<br>value-monitor/tanuki_valuation/index.html（経由）<br>value-monitor/tanuki_valuation/stock.html（経由） | 効く: Market Pulse（市況の判定・8段階の結論・天気）・Market Pulseの画面 | — | 残す（2026-10-23） |

### 人が見るもの（Step Summary・Discord・メール）

| 出力 | 何か | 書き手 | 起動元のワークフロー |
|---|---|---|---|
| `メール（GMAIL_PASSWORD・GMAIL_USER）` | その日の市況の判定・AIの見解のGmailへの送信（自分あて） | `collect_and_send.py:send_email` | .github/workflows/Market_Pulse_Update.yml |

## 読み手の内訳

### `docs/market-monitor/market-pulse/data/market_data.csv`（1件）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 26
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `src/market/market_pulse/02_market_rss.txt`（1件）
- 起動元: ワークフローから書き手を呼ぶ参照が見つからない
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 18
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `${RUNNER_TEMP}/headlines_pending.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Headlines.yml・.github/workflows/Market_Pulse_Update.yml
- Python・保存済みファイル: `src/market/market_pulse/headlines_push.py` 行 114・148・152（経由 `src/market/market_pulse/headlines_store.py::load_pending`）
- Python・保存済みファイル: `src/market/market_pulse/headlines_store.py` 行 200・203

### `docs/market-monitor/market-pulse/data/breadth_data.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- Python・保存済みファイル: `browser_checks/check_dependency_map.py` 行 71・176・368・411・460（経由 `browser_checks/check_dependency_map.py::expected_hindenburg_active`）
- Python・保存済みファイル: `browser_checks/market_pulse_elements.py` 行 44
- Python・保存済みファイル: `src/market/market_pulse/breadth_calculator.py` 行 29
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 27・232・379・1907・1967（経由 `src/market/market_pulse/collect_and_send.py::_load_latest_breadth`）
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/market-monitor/market-pulse/data/headlines/{date_et}.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Headlines.yml・.github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `date_et`(3)・`fetches`(4)・`items`(5)
- Python・保存済みファイル: `common/system_health.py` 行 1024・1591・1712（経由 `common/system_health.py::_check_n`）
- Python・保存済みファイル: `src/market/market_pulse/headlines_store.py` 行 71・72
- テスト・保存済みファイル: `tests/test_market_pulse_headlines_push.py` 行 206
- テスト・保存済みファイル: `tests/test_market_pulse_headlines_store.py` 行 289・299・303・309・314・321（経由 `common/system_health.py::_check_n`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_n`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_check_n`）

### `docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `called`(1)・`date_et`(3)・`dropped`(2)・`hypotheses`(3)・`insufficient`(2)・`model`(1)・`model_insufficient`(0)・`note`(3)・`prompt_version`(0)・`reason`(3)・`usage`(1)
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 2028・2034（経由 `src/market/market_pulse/postmortem_hypotheses.py::_load`、`src/market/market_pulse/postmortem_hypotheses.py::path_for`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_hypotheses.py` 行 204・216・249・251・259・270・271・275・282（経由 `src/market/market_pulse/postmortem_hypotheses.py::_load`、`src/market/market_pulse/postmortem_hypotheses.py::path_for`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_page.py` 行 133・139・149・159・165・170（経由 `src/market/market_pulse/postmortem_hypotheses.py::path_for`）
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/postmortem.html` 行 157
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/market-monitor/market-pulse/data/intraday/{date_et}.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `date_et`(2)・`interval`(1)・`missing`(3)・`tickers`(4)・`tz`(2)
- Python・保存済みファイル: `common/system_health.py` 行 1068・1071・1080・1098・1593・1712（経由 `common/system_health.py::_check_o`、`common/system_health.py::_intraday_missing_days`）
- Python・保存済みファイル: `src/market/market_pulse/intraday_store.py` 行 92・94
- テスト・保存済みファイル: `tests/test_market_pulse_intraday_store.py` 行 240・246・253・256・260（経由 `common/system_health.py::_check_o`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_o`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_check_o`）

### `docs/market-monitor/market-pulse/data/latest.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `ai_facts`(0)・`asset_flow`(0)・`basis`(2)・`buy_checklist`(5)・`calendar`(2)・`commodity_fx`(0)・`credit`(1)・`data_freshness`(2)・`data_quality`(4)・`date`(10)・`fear_greed`(6)・`futures`(0)・`haiku`(0)・`headlines`(1)・`hindenburg`(1)・`indicators`(2)・`judgment`(0)・`sector_rotation`(2)・`semis_m7`(0)・`sentiment`(1)・`stage_conclusions`(0)・`summary`(3)・`take_profit_checklist`(1)・`tech_pulse`(0)・`watch_list`(5)・`weather`(0)
- Python・保存済みファイル: `browser_checks/check_dependency_map.py` 行 146・156・173・333・355・368・411（経由 `common/market_pulse_data.py::load_latest`）
- Python・保存済みファイル: `common/market_pulse_data.py` 行 21・37
- Python・保存済みファイル: `common/system_health.py` 行 1141・1155・1597・1712（経由 `common/system_health.py::_check_q`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 646・878・1215（経由 `common/market_pulse_data.py::load_latest`）
- JS・HTML・保存済みファイル: `docs/value-monitor/adjusted_eps_analyzer/index.html` 行 308
- JS・HTML・保存済みファイル: `docs/value-monitor/hypecore/detail.html` 行 408
- JS・HTML・保存済みファイル: `docs/value-monitor/hypecore/index.html` 行 198
- JS・HTML・保存済みファイル: `docs/value-monitor/stonks-silo/index.html` 行 496
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 291
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/index.html` 行 618
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_valuation/stock.html` 行 859
- テスト・保存済みファイル: `tests/test_market_pulse_latest.py` 行 38・40・42・44・46・76・79・82（経由 `common/market_pulse_data.py::load_latest`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 332・348・364・396・421・979・1489・1518・1588・1607・1634・1653 ほか11（経由 `common/market_pulse_data.py::load_latest`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::_check_q`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::_check_q`）
- テスト・保存済みファイル: `tests/test_value_freshness.py` 行 137・141・152・155・157（経由 `common/system_health.py::_check_q`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`

### `docs/market-monitor/market-pulse/data/market_data.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- Python・保存済みファイル: `browser_checks/check_dependency_map.py` 行 68・146・156・173・333・355・368・401・411・414・450・460（経由 `browser_checks/market_pulse_elements.py::load_entries`、`common/market_pulse_data.py::load_latest`）
- Python・保存済みファイル: `browser_checks/market_pulse_elements.py` 行 41・149・340・818・922（経由 `browser_checks/market_pulse_elements.py::load_entries`）
- Python・保存済みファイル: `common/market_pulse_data.py` 行 20・46
- Python・保存済みファイル: `common/system_health.py` 行 161・1579・1712（経由 `common/system_health.py::check_d_actions`）
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 25・563・592・611・679・1913・1923・1926・1935・1999（経由 `src/market/market_pulse/collect_and_send.py::_load_div_history`、`src/market/market_pulse/collect_and_send.py::_load_prev_tech_pulse_score`、`src/market/market_pulse/collect_and_send.py::_load_recent_entries` ほか）
- Python・保存済みファイル: `src/universe/fear_regime.py` 行 51・72・80・116・122・133・136・143・174・191・234・236 ほか5（経由 `src/universe/fear_regime.py::_jl`）
- Python・保存済みファイル: `src/value/tanuki_valuation/pipeline.py` 行 646・878・1215（経由 `common/market_pulse_data.py::load_latest`）
- Python・保存済みファイル: `tools/judgment_log.py` 行 106・130（経由 `src/universe/fear_regime.py::_jl`）
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/index.html` 行 1474
- JS・HTML・保存済みファイル: `docs/value-monitor/tanuki_score/index.html` 行 292
- テスト・保存済みファイル: `tests/test_fear_regime.py` 行 51・76（経由 `src/universe/fear_regime.py::_jl`）
- テスト・保存済みファイル: `tests/test_judgment_log.py` 行 20（経由 `src/universe/fear_regime.py::_jl`）
- テスト・保存済みファイル: `tests/test_market_pulse_headlines_push.py` 行 98・106・207
- テスト・保存済みファイル: `tests/test_market_pulse_latest.py` 行 38・40・42・44・46・79・82（経由 `common/market_pulse_data.py::load_latest`）
- テスト・保存済みファイル: `tests/test_pipeline_logic.py` 行 332・348・364・396・421・979・1489・1518・1588・1607・1634・1653 ほか11（経由 `common/market_pulse_data.py::load_latest`）
- テスト・保存済みファイル: `tests/test_sec_freshness.py` 行 505（経由 `common/system_health.py::check_d_actions`）
- テスト・保存済みファイル: `tests/test_system_health_workflow_monitor.py` 行 308・316・448・461（経由 `common/system_health.py::check_d_actions`）
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/tickers.json））: `docs/portfolio/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/detail.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/portfolio/tail/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/value/tanuki_valuation/pipeline.py → docs/value-monitor/tanuki_valuation/data/{T}/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/stock.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/market-monitor/market-pulse/data/materials/{date_et}.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `C`(3)・`E`(3)・`H`(3)・`M`(3)・`X`(3)・`calls`(1)・`contribution_check`(2)・`date_et`(3)・`missing`(4)・`prev_date_et`(2)・`trigger`(3)
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 2022・2028（経由 `src/market/market_pulse/postmortem_materials.py::path_for`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_hypotheses.py` 行 246・270・282（経由 `src/market/market_pulse/postmortem_materials.py::path_for`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_materials.py` 行 380・396・414・428（経由 `src/market/market_pulse/postmortem_materials.py::path_for`）
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/postmortem.html` 行 156
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/market_data.json））: `docs/market-monitor/market-pulse/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/market-monitor/market-pulse/data/postmortem/index.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `banner`(2)・`days`(3)
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 2034（経由 `src/market/market_pulse/postmortem_page.py::run_nightly`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_page.py` 行 76・96・104・133・139・147・148・149・159・161・164・165 ほか1（経由 `src/market/market_pulse/postmortem_page.py::_load`、`src/market/market_pulse/postmortem_page.py::main`、`src/market/market_pulse/postmortem_page.py::run_nightly`）
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/index.html` 行 1502
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/postmortem.html` 行 169
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

### `docs/market-monitor/market-pulse/data/postmortem/{date_et}.json`（2件以上）
- 起動元: .github/workflows/Market_Pulse_Update.yml
- 最上位のキー（括弧はキーの名前が出てくる読み手のファイルの数）: `banner`(2)・`date_et`(3)・`days`(3)・`follow`(2)・`holdings`(2)・`holdings_listed_on`(2)
- Python・保存済みファイル: `src/market/market_pulse/collect_and_send.py` 行 2034（経由 `src/market/market_pulse/postmortem_page.py::run_nightly`）
- Python・保存済みファイル: `src/market/market_pulse/postmortem_page.py` 行 76・96・103・104・133・139・147・148・149・159・161・164 ほか2（経由 `src/market/market_pulse/postmortem_page.py::_load`、`src/market/market_pulse/postmortem_page.py::main`、`src/market/market_pulse/postmortem_page.py::run_nightly` ほか）
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/index.html` 行 1502
- JS・HTML・保存済みファイル: `docs/market-monitor/market-pulse/postmortem.html` 行 158・169
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/adjusted_eps_analyzer/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/detail.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/hypecore/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/stonks-silo/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_score/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/index.html`
- 画面（経由（src/market/market_pulse/collect_and_send.py → docs/market-monitor/market-pulse/data/latest.json））: `docs/value-monitor/tanuki_valuation/stock.html`

## 画面の項目

画面（`docs/market-monitor/market-pulse/index.html`・`docs/market-monitor/market-pulse/postmortem.html`）のJSが読むキー（`.key`・`?.key`・`['key']`。この段階のJSONか、ページが読むJSONにあるキー、またはsnake_caseのもの）。書き手は、この段階の書き手のコードが書くキー（データに今無くても）と、この段階の出力のJSON（全ファイル、入れ子8段まで）のキーのうち今の書き手のコードにあるもの、ページが読む.jsonの文字列で照合したdocs/のJSONのキーで判定する（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）。画面の言葉は、その行と前の3行の日本語の文字列（推定）。

### 書き手なし（画面が読むのに、今の書き手のコードにもどのJSONにも無いキー）


### 書き手があるのに誰も読まないキー（この段階のJSONのキーで、書き手のファイルとテストを除くコードに読みの形で出てこない）

- `ad_ratio`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `ai_facts`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `base_n`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `breadth_date`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `distribution`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `divergence_vs_sp`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `earnings_tickers`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `false`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。その日の見出しの「市況と関係あり」の判定（Grok）の件数
- `frb`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `fred`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `fred_daily`（`docs/market-monitor/market-pulse/data/market_data.json`）: 廃止（11-28）。過去のエントリに残るだけで、新しいエントリには出ない
- `hy_bond`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `ig_bond`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `interval`（`docs/market-monitor/market-pulse/data/intraday/{date_et}.json`）: 残す（確認用）: 5分足ファイルの間隔の記録。人（Claude Code）が intraday ファイルの形〈間隔・時間帯〉を確かめるとき
- `ivw_minus_ive_pt`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `jpx`（`docs/market-monitor/market-pulse/data/market_data.json`）: 廃止（11-28）。過去のエントリに残るだけで、新しいエントリには出ない
- `mcclellan_negative`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `median_pct`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `missing_tickers`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `momentum_lag_weeks`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `names`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `new_by_date`（`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`）: 残す（確認用）: 見出しの積み足しの記録（最初に見た時刻・題の更新・日別の新しい件数）。見出しの積み足しの確認手順で、人（Claude Code）が新しい見出し・題の更新の件数を確かめる
- `new_highs`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `new_lows`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `nh_le_2x_nl`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `nh_nl`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `nh_nl_both_2_2pct`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `one_month_ago`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `one_week_ago`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `prev_close`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `prev_date`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `ratio_weeks`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `raw_change_percent`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `risk_avg_pct`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `rsp_spy_divergence`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `safe_avg_pct`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `seen_at`（`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`）: 残す（確認用）: 見出しの積み足しの記録（最初に見た時刻・題の更新・日別の新しい件数）。見出しの積み足しの確認手順で、人（Claude Code）が新しい見出し・題の更新の件数を確かめる
- `sentiment_label`（`docs/market-monitor/market-pulse/data/market_data.csv`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `sentiment_score`（`docs/market-monitor/market-pulse/data/market_data.csv`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `sox_date`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `sp500_ma200`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `sp500_ma_dev`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `sp500_uptrend_50d`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `stage1_vix`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `stage3`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `stage4`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `std_pct`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`、`docs/market-monitor/market-pulse/data/postmortem/index.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `stocks_ahead_of_base_date`（`docs/market-monitor/market-pulse/data/breadth_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `threshold_sigma`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `true`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。その日の見出しの「市況と関係あり」の判定（Grok）の件数
- `ultra_short`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `us_close`（`docs/market-monitor/market-pulse/data/market_data.json`）: 廃止（11-28）。過去のエントリに残るだけで、新しいエントリには出ない
- `vix_level`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `vxn_available`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）
- `window`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）: 残す（確認用）: 事後分析の材料の、起動の判定と取得の記録（しきい値・標準偏差・期間・取得の回数・名前・取れなかった銘柄）。夜の回の確認手順（手順69）で、人（Claude Code）が材料の中身を確かめる
- `zscore`（`docs/market-monitor/market-pulse/data/latest.json`、`docs/market-monitor/market-pulse/data/market_data.json`）: 残す（記録）: 作り直せない。段階の結論の根拠の値とその日に取った値（過去の日の分は取り直せない。Market Pulse の再設計〔[[UI-STORY-REDESIGN-1]]〕の入力）

### 今の書き手のコードに無いキー（古いファイル・古いエントリに残るだけ。誰も読まないキーに数えない）

データのキーのうち、書き手のコード（書き手の .py・それを import する呼び出し元・それらが import する .py）に文字列として出てこないもの。書くのをやめて履歴のスナップショット・古いエントリに残るキーや、取得元のデータをそのまま写したキー（SEC の単位・次元の名前等）

- `accepted_prediction_tokens`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `audio_tokens`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `backfilled_at`（`docs/market-monitor/market-pulse/data/market_data.json`）
- `etf_change_percent`（`docs/market-monitor/market-pulse/data/market_data.json`）
- `expected_by_kind`（`docs/market-monitor/market-pulse/data/market_data.json`）
- `image_tokens`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `model_insufficient`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `num_sources_used`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `open_source`（`docs/market-monitor/market-pulse/data/materials/{date_et}.json`）
- `prompt_version`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `raw_change`（`docs/market-monitor/market-pulse/data/market_data.json`）
- `rejected_prediction_tokens`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `text_tokens`（`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json`）
- `threshold_pt`（`docs/market-monitor/market-pulse/data/market_data.json`）

### `docs/market-monitor/market-pulse/index.html`（184項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| データ取得不可 | `above` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1346・1347・1351・1351 | 残す（2026-10-23） |
| 点検しない（F&G ${f!=null?Math.round(f): | `action` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1183・1184 | 残す（2026-10-23） |
| データ取得不可 | `active` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1370・1371・1373 | 残す（2026-10-23） |
| VIX指数 | `ad_line` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 672 | 残す（2026-10-23） |
| VIX指数 | `ad_ratio_5d` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 672・919・919・941 | 残す（2026-10-23） |
| — | `add` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 786・948・1088 | 残す（2026-10-23） |
| VIXの短期と中期（9日と30日） | `advances` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 916・916・916・941 | 残す（2026-10-23） |
| シグナル | `as_of` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1059・1095・1209・1211 | 残す（2026-10-23） |
| 今日 | `asset_flow` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1397・1437・1450・1458 | 残す（2026-10-23） |
| — | `banner` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1503 | 残す（2026-10-23） |
| 最新値 | `bar_time_utc` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1168 | 残す（2026-10-23） |
| 件数不足 | `base_up_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056・1056 | 残す（2026-10-23） |
| 判定の基準を変更 | `basis` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 970・970・1096 | 残す（2026-10-23） |
| セクター | `benchmark` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1095・1095・1096 | 残す（2026-10-23） |
| VIX指数 | `breadth` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・672・672・672 | 残す（2026-10-23） |
| — | `buy_checklist` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1181・1294 | 残す（2026-10-23） |
| 銘柄 | `calculated` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129・1129 | 残す（2026-10-23） |
| — | `calendar` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1172 | 残す（2026-10-23） |
| 米10年債 | `change` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 761・761 | 残す（2026-10-23） |
| セクター | `change_5d_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1095・1095・1095 | 残す（2026-10-23） |
| 米10年債 | `change_bp` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 761 | 残す（2026-10-23） |
| セクター | `change_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1095・1095・1095 | 残す（2026-10-23） |
| 米10年債 | `change_percent` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 762・1231・1231 | 残す（2026-10-23） |
| 期待する終値日（実行時点で取引が終わった直近のNYSE取引日）: | `checked_at` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1211・1211 | 残す（2026-10-23） |
| S&P500の出来高÷前営業日の出来高と、前日比 | `chg_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 897・897・897 | 残す（2026-10-23） |
| — | `commodity_fx` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1110 | 残す（2026-10-23） |
| — | `components` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1016・1018・1181・1245 | 残す（2026-10-23） |
| VIX指数 | `contango` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 906 | 残す（2026-10-23） |
| 最新値 | `contract` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1168 | 残す（2026-10-23） |
| 米10年債 | `contract_roll` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 765 | 残す（2026-10-23） |
| リスクオフの度合い | `credit` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 813・814・815・816 | 残す（2026-10-23） |
| データ取得不可 | `current` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1358・1359・1361 | 残す（2026-10-23） |
| )[k]?.expected?`（期待 ）`:"")):expProv[k]?` | `data_freshness` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1210 | 残す（2026-10-23） |
| — | `data_quality` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 750・1189・1198・1205 | 残す（2026-10-23） |
| }時点の値） | `date` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 713・736・770・771 | 残す（2026-10-23） |
| 該当なし | `date_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1175・1504 | 残す（2026-10-23） |
| 該当なし | `date_local` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1175 | 残す（2026-10-23） |
| — | `days` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 714・714・945・945 | 残す（2026-10-23） |
| VIXの短期と中期（9日と30日） | `declines` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 916・941 | 残す（2026-10-23） |
| 恐怖の局面（F&G | `deep` | ほかの書き手あり<br>`docs/value-monitor/universe_screen/data/fear_regime.json` | 1497 | 残す（2026-10-23） |
| スコア構成指標 | `desc` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 900・1433 | 残す（2026-10-23） |
| スコア構成指標 | `detail` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 900・1283 | 残す（2026-10-23） |
| 指標 | `diff_percent` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1232・1232 | 残す（2026-10-23） |
| 件数不足 | `diff_pt` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |
| — | `divergence` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1075 | 残す（2026-10-23） |
| 日付 | `end_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1176 | 残す（2026-10-23） |
| 日 | `entries` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 718・900・1094・1113 | 残す（2026-10-23） |
| — | `error` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1238 | 残す（2026-10-23） |
| 記録なし | `events` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1174 | 残す（2026-10-23） |
| セクター | `excluded` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1095 | 残す（2026-10-23） |
| 期待する基準日 ${kindLabel? | `expected` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 752・752・1209・1209 | 残す（2026-10-23） |
| 今日の結論 | `expected_close_date` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1193・1193・1211・1487 | 残す（2026-10-23） |
| すべて最新 | `expected_provisional_elements` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1208 | 残す（2026-10-23） |
| f+(v.failed_reasons?.[f]==='stale'?'（更新停 | `failed` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1136・1136 | 残す（2026-10-23） |
| f+(v.failed_reasons?.[f]==='stale'?'（更新停 | `failed_reasons` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1136 | 残す（2026-10-23） |
| VIX指数 | `fear_greed` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・730・982・993 | 残す（2026-10-23） |
| x.title_ja)?'日本語の見出しはAI（Grok）による訳で、下の小さな | `fetched_at` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1150・1158・1168・1176 | 残す（2026-10-23） |
| リスクオン | `fg` | ほかの書き手あり<br>`docs/value-monitor/universe_screen/data/fear_regime.json` | 662・662・662・662 | 残す（2026-10-23） |
| 点検しない（F&G ${f!=null?Math.round(f): | `fg_score` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1181・1182・1245・1295 | 残す（2026-10-23） |
| 記録なし | `flowing` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1128 | 残す（2026-10-23） |
| )[k]?.expected?`（期待 ）`:"")):expProv[k]?` | `freshness` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 750・1209・1209 | 残す（2026-10-23） |
| — | `futures` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1166 | 残す（2026-10-23） |
| VIX指数 | `gold` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 664・664・664 | 残す（2026-10-23） |
| 件数不足 | `guide` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |
| 段階1の区分×VIX水準 | `headline_signal` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1048・1051 | 残す（2026-10-23） |
| — | `headlines` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1142 | 残す（2026-10-23） |
| 銘柄 | `held` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129 | 残す（2026-10-23） |
| シグナル | `history_from` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1059 | 残す（2026-10-23） |
| — | `holidays` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1473 | 残す（2026-10-23） |
| 件数不足 | `horizon` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056・1056・1056 | 残す（2026-10-23） |
| 銘柄 | `hype_phase` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129・1129 | 残す（2026-10-23） |
| — | `index` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 807 | 残す（2026-10-23） |
| VIX指数 | `indicators` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・672・731・759 | 残す（2026-10-23） |
| 現在: % \| 90日最高値: ${c.max_90d?? | `is_contracting` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1363 | 残す（2026-10-23） |
| 同限月 | `is_fallback` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 769・1425・1450 | 残す（2026-10-23） |
| 取得できず | `items` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1144・1150・1159・1168 | 残す（2026-10-23） |
| 不明 | `judgment` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 682・1476・1476 | 残す（2026-10-23） |
| 米10年債 | `key` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 759・761・762・771 | 残す（2026-10-23） |
| 判定: SOXはS&amp;P500との差±1.0pt、M7は±0.5ptで「け | `keys` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 1088・1115・1211 | 残す（2026-10-23） |
| 日本の取引日（Yahooの日足の終値は翌日以降に入る） | `kind` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 751・1175 | 残す（2026-10-23） |
| 不明 | `label` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 682・714・785・805 | 残す（2026-10-23） |
| 一部前営業日 | `line` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 840・840・1192・1193 | 残す（2026-10-23） |
| f+(v.failed_reasons?.[f]==='stale'?'（更新停 | `link` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1138 | 残す（2026-10-23） |
| 記録なし | `m7_members` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1113・1113・1115・1115 | 残す（2026-10-23） |
| 判定: SOXはS&amp;P500との差±1.0pt、M7は±0.5ptで「け | `m7_missing` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1115・1115 | 残す（2026-10-23） |
| 均等加重 | `m7_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 780・780・780・1114 | 残す（2026-10-23） |
| 前日比 | `m7_vs_sp500_pt` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1114 | 残す（2026-10-23） |
| — | `market` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1161・1162 | 残す（2026-10-23） |
| データ取得不可 | `max_90d` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1359・1359・1361 | 残す（2026-10-23） |
| VIX指数 | `mcclellan_oscillator` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 672・923・923 | 残す（2026-10-23） |
| 件数不足 | `mean_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |
| 限月乗り換え日 | `method` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 766・767 | 残す（2026-10-23） |
| 記録なし | `momentum` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1094・1094・1095・1099 | 残す（2026-10-23） |
| 件数不足 | `n` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |
| 件数不足 | `n_indep` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056・1056 | 残す（2026-10-23） |
| セクター | `name` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1098・1118・1168 | 残す（2026-10-23） |
| リスクオン | `ndq` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/postmortem/index.json` | 663・664・664・664 | 残す（2026-10-23） |
| 市場の広がり | `new_highs_52w` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 941 | 残す（2026-10-23） |
| 市場の広がり | `new_lows_52w` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 941 | 残す（2026-10-23） |
| VIX指数 | `nh_nl_diff` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 672・920・920・941 | 残す（2026-10-23） |
| — | `ok` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 1473・1493・1502 | 残す（2026-10-23） |
| 古い | `old` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 754・754・1360 | 残す（2026-10-23） |
| 取得できず: ${escHtml(dq.unavailable.join( | `old_elements` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 750・1200・1200・1209 | 残す（2026-10-23） |
| — | `old_stages` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1189 | 残す（2026-10-23） |
| — | `on` | ほかの書き手あり<br>`docs/value-monitor/universe_screen/data/fear_regime.json` | 1494 | 残す（2026-10-23） |
| — | `outcomes` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1054 | 残す（2026-10-23） |
| 件数不足 | `p10_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056・1056 | 残す（2026-10-23） |
| — | `passed` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1274 | 残す（2026-10-23） |
| 市場の広がり | `pct_above_200ma` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 941・941 | 残す（2026-10-23） |
| 市場の広がり | `pct_above_50ma` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 925・925・941・941 | 残す（2026-10-23） |
| ❌ 警戒 | `point` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1277・1277・1380 | 残す（2026-10-23） |
| )}（確認3つのうちつ） | `points` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1184 | 残す（2026-10-23） |
| }時点の値） | `provisional` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 771・774 | 残す（2026-10-23） |
| 取得できず: ${escHtml(dq.unavailable.join( | `provisional_elements` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1200・1209 | 残す（2026-10-23） |
| 暫定（） | `provisional_kind` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 774・774・775・775 | 残す（2026-10-23） |
| 取得できず（取得時刻から時間以内の見出しが無い） | `published_utc` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1147・1159 | 残す（2026-10-23） |
| 取得できず（取得時刻から時間以内の見出しが無い） | `publisher` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1147・1147 | 残す（2026-10-23） |
| — | `qqq_vs_spy_20d` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1018 | 残す（2026-10-23） |
| セクター | `quadrant` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1095・1095・1129 | 残す（2026-10-23） |
| — | `rating` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 993 | 残す（2026-10-23） |
| セクター | `ratio` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1095・1099 | 残す（2026-10-23） |
| スコア構成指標 | `raw` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 900 | 残す（2026-10-23） |
| 以降の直近20営業日）`:""} | `reason` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1077・1190 | 残す（2026-10-23） |
| 最新値 | `region` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1168・1168・1175 | 残す（2026-10-23） |
| — | `relevance` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1161 | 残す（2026-10-23） |
| — | `risk_off_score` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 814・816 | 残す（2026-10-23） |
| 同限月 | `roll_suspect` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/market_data.json` | 767 | 残す（2026-10-23） |
| 銘柄 | `rows` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129 | 残す（2026-10-23） |
| 市場の広がり | `rsp_spy_divergence_20d_avg` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 921・921・941・941 | 残す（2026-10-23） |
| 今日の結論 | `rule` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1193 | 残す（2026-10-23） |
| 反発 | `rule_text` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1076・1077・1077・1305 | 残す（2026-10-23） |
| VIX指数 | `score` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・672・728・730 | 残す（2026-10-23） |
| 判定の基準を変更 | `sector_benchmark` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 970・1096 | 残す（2026-10-23） |
| 銘柄 | `sector_etf` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129・1129・1129 | 残す（2026-10-23） |
| 銘柄 | `sector_name` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129 | 残す（2026-10-23） |
| — | `sector_rotation` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1088・1092 | 残す（2026-10-23） |
| 記録なし | `sectors` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1088・1094 | 残す（2026-10-23） |
| — | `semis_m7` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 778・1110 | 残す（2026-10-23） |
| VIX指数 | `sentiment` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・672・672・672 | 残す（2026-10-23） |
| 恐怖の局面（F&G | `shallow` | ほかの書き手あり<br>`docs/value-monitor/universe_screen/data/fear_regime.json` | 1497 | 残す（2026-10-23） |
| }時点の値） | `short` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 760・771 | 残す（2026-10-23） |
| 件数不足 | `signal` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056・1067・1074・1074 | 残す（2026-10-23） |
| 記録なし | `signals` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1047・1053 | 残す（2026-10-23） |
| 恐怖の局面（F&G | `since` | ほかの書き手あり<br>`docs/value-monitor/universe_screen/data/fear_regime.json` | 1497 | 残す（2026-10-23） |
| 傾き: 上向き | `slope_up` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1348・1351 | 残す（2026-10-23） |
| 取得できず（取得時刻から時間以内の見出しが無い） | `source` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1147 | 残す（2026-10-23） |
| 前日比 | `sox_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 779・779・1114 | 残す（2026-10-23） |
| — | `sox_value` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 779・779 | 残す（2026-10-23） |
| 前日比 | `sox_vs_sp500_pt` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1114 | 残す（2026-10-23） |
| 前日比 | `sp500_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1114 | 残す（2026-10-23） |
| — | `stage_conclusions` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 839・1046・1189・1215 | 残す（2026-10-23） |
| 日付 | `start_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1176 | 残す（2026-10-23） |
| 恐怖の局面（F&G | `state` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 1494・1494・1497・1497 | 残す（2026-10-23） |
| 最新値 | `status` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 750・1161・1168・1199 | 残す（2026-10-23） |
| 判定の基準を変更 | `step_rules` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 970 | 残す（2026-10-23） |
| — | `sub_scores` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 889 | 残す（2026-10-23） |
| AIの見解 | `summary` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 845・855・855・856 | 残す（2026-10-23） |
| 値 | `symbol` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 1118 | 残す（2026-10-23） |
| — | `tags` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1215 | 残す（2026-10-23） |
| 銘柄 | `tail` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129 | 残す（2026-10-23） |
| — | `take_profit_checklist` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1244 | 残す（2026-10-23） |
| 銘柄 | `tanuki_score` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129・1129 | 残す（2026-10-23） |
| VIX指数 | `tech_pulse` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 732・981・1031・1075 | 残す（2026-10-23） |
| 限月乗り換え日 | `text` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 766・771・779・780 | 残す（2026-10-23） |
| 銘柄 | `ticker` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1129・1129・1422・1433 | 残す（2026-10-23） |
| 該当なし | `time_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1175・1175 | 残す（2026-10-23） |
| 該当なし | `time_jst` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1175・1175 | 残す（2026-10-23） |
| f+(v.failed_reasons?.[f]==='stale'?'（更新停 | `title` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1139・1139・1175 | 残す（2026-10-23） |
| f+(v.failed_reasons?.[f]==='stale'?'（更新停 | `title_ja` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1139・1139・1150 | 残す（2026-10-23） |
| 同限月 | `to` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 767 | 残す（2026-10-23） |
| 図に出すセクター: | `trail` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1099・1099・1099 | 残す（2026-10-23） |
| 確認3つのうち | `trigger_held` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1336 | 残す（2026-10-23） |
| 点検しない（F&G ${f!=null?Math.round(f): | `triggered` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1182 | 残す（2026-10-23） |
| 取得できず: ${escHtml(dq.unavailable.join( | `unavailable` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1200・1200 | 残す（2026-10-23） |
| 件数不足 | `up_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |
| VIX指数 | `value` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 672・672・743・743 | 残す（2026-10-23） |
| S&P500の出来高÷前営業日の出来高と、前日比 | `vol_ratio` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 897 | 残す（2026-10-23） |
| — | `vxn_latest` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1016 | 残す（2026-10-23） |
| （計算日: —） | `watch_list` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1126 | 残す（2026-10-23） |
| 不明 | `weather` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 682・682・1190・1193 | 残す（2026-10-23） |
| スコア構成指標 | `weight` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 900・900 | 残す（2026-10-23） |
| 以降の直近20営業日）`:""} | `window_start` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1077・1077 | 残す（2026-10-23） |
| — | `x` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 966・966・1102 | 残す（2026-10-23） |
| 件数不足 | `z` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 1056 | 残す（2026-10-23） |

### `docs/market-monitor/market-pulse/postmortem.html`（68項目）

| 項目（画面の言葉、推定） | 元のキー | 書き手 | 行 | 投資判断に使っているか（残す／消す） |
|---|---|---|---|---|
| セクター | `C` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 87・90 | 残す（2026-10-23） |
| この時間帯の経済指標・FRBの予定・寄与上位の決算は無い。 | `E` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 96・98 | 残す（2026-10-23） |
| 見出しは無い。 | `H` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 105・106・108 | 残す（2026-10-23） |
| 指数・項目 | `M` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 75 | 残す（2026-10-23） |
| 資産 | `X` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 80 | 残す（2026-10-23） |
| — | `all` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 155 | 残す（2026-10-23） |
| 確からしさ | `confidence` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 113 | 残す（2026-10-23） |
| 高→中: | `confidence_lowered` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 118・118 | 残す（2026-10-23） |
| 銘柄 | `contribution_check` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 91 | 残す（2026-10-23） |
| セクター | `contribution_pt` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 87・90 | 残す（2026-10-23） |
| 合わない点: | `counter` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 117 | 残す（2026-10-23） |
| の引け。当日の終値からの変化） | `date` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 143 | 残す（2026-10-23） |
| この時間帯の経済指標・FRBの予定・寄与上位の決算は無い。 | `date_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 98・156・157・158 | 残す（2026-10-23） |
| （暫定） | `day_change` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 81 | 残す（2026-10-23） |
| ・NASDAQ | `days` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 170・171・173・173 | 残す（2026-10-23） |
| 条件を満たさず捨てた仮説 | `dropped` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 128・128・128 | 残す（2026-10-23） |
| 捨てた理由: | `dropped_reason` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 119・119 | 残す（2026-10-23） |
| 決算 | `eps_actual` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 99 | 残す（2026-10-23） |
| 決算 | `eps_estimate` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 99 | 残す（2026-10-23） |
| セクター（ETF） | `etf` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 148 | 残す（2026-10-23） |
| 根拠（材料の中身） | `evidence` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 116・116 | 残す（2026-10-23） |
| その後（T+1・T+5） | `follow` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 141 | 残す（2026-10-23） |
| — | `has_hypotheses` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 157 | 残す（2026-10-23） |
| 銘柄 | `holdings` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 133・135・135 | 残す（2026-10-23） |
| 保有の一覧は | `holdings_listed_on` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 134 | 残す（2026-10-23） |
| この日の仮説は作っていない。 | `hypotheses` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 127 | 残す（2026-10-23） |
| 根拠（材料の中身） | `id` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 116 | 残す（2026-10-23） |
| 合わない点: | `ids` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 117 | 残す（2026-10-23） |
| 指数・項目 | `index` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 75 | 残す（2026-10-23） |
| 寄与の合計 | `index_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 92 | 残す（2026-10-23） |
| 指数・金利 | `indexes` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 146 | 残す（2026-10-23） |
| この日の仮説は作っていない。 | `insufficient` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 126 | 残す（2026-10-23） |
| （暫定） | `intraday` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 81 | 残す（2026-10-23） |
| 指数・項目 | `item` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 75 | 残す（2026-10-23） |
| セクター | `kind` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 87・90・99・100 | 残す（2026-10-23） |
| 材料の欠け | `material` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 162 | 残す（2026-10-23） |
| 日足が無い: | `missing` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 135・135・162・162 | 残す（2026-10-23） |
| （暫定） | `name` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 81・146・148 | 残す（2026-10-23） |
| ）・NASDAQ | `ndq` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/postmortem/index.json` | 161・161・171 | 残す（2026-10-23） |
| — | `ok` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json` | 70 | 残す（2026-10-23） |
| （暫定） | `overnight` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 81 | 残す（2026-10-23） |
| 指数・項目 | `pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 75・90・133・146 | 残す（2026-10-23） |
| 合わない点: | `point` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 117 | 残す（2026-10-23） |
| （暫定） | `provisional` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 81 | 残す（2026-10-23） |
| この日の仮説は作っていない。 | `reason` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 126・126・162 | 残す（2026-10-23） |
| 指数・金利 | `retrace_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 146・146 | 残す（2026-10-23） |
| 銘柄 | `rows` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 133 | 残す（2026-10-23） |
| セクター | `sector` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 87・90 | 残す（2026-10-23） |
| セクター（ETF） | `sectors` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 148 | 残す（2026-10-23） |
| 指数・項目 | `share_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 75・75 | 残す（2026-10-23） |
| 寄与の合計 | `shares_as_of` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 92 | 残す（2026-10-23） |
| ）・NASDAQ | `sigma` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 161・161 | 残す（2026-10-23） |
| 前の取引日の引けから当日の引けまで | `source` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 108 | 残す（2026-10-23） |
| ）・NASDAQ | `spx` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/materials/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/postmortem/index.json` | 161・161・171 | 残す（2026-10-23） |
| — | `status` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/breadth_data.json`<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json` | 70 | 残す（2026-10-23） |
| 寄与の合計 | `sum_pt` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 92 | 残す（2026-10-23） |
| 時刻が合わない: | `summary` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 115 | 残す（2026-10-23） |
| 決算 | `surprise_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 99 | 残す（2026-10-23） |
| 根拠（材料の中身） | `text` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 66・116 | 残す（2026-10-23） |
| 銘柄 | `ticker` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 90・133 | 残す（2026-10-23） |
| 指数・項目 | `time_et` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 75・98・108 | 残す（2026-10-23） |
| 時刻が合わない: | `time_mismatch` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 114・114 | 残す（2026-10-23） |
| 決算 | `title` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 99・108 | 残す（2026-10-23） |
| 米10年債利回り | `tnx_bp` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 147 | 残す（2026-10-23） |
| ・NASDAQ | `trigger` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 160・171・171 | 残す（2026-10-23） |
| 資産 | `unit` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 80・80 | 残す（2026-10-23） |
| ・NASDAQ | `value` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 171・174・175 | 残す（2026-10-23） |
| 銘柄 | `weight_pct` | この段階の書き手あり<br>`docs/market-monitor/market-pulse/data/headlines/{date_et}.json`<br>`docs/market-monitor/market-pulse/data/hypotheses/{date_et}.json` | 90 | 残す（2026-10-23） |

## 画面の区画

HTMLの`<!-- 見出し -->`の行で区切った区画ごとに、画面が読むキー。キーを読むJSの行から、同じ関数の中で近く（前後15行）に出てくる要素のid（`getElementById`・`querySelector('#…')`）を探し、そのidがある区画に入れた（関数の中に無ければ、その関数を呼ぶ行で探す。2段まで。推定）。「投資判断に使っているか」はKoichiさんが決める欄（空）。

### `docs/market-monitor/market-pulse/index.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `above`（この段階の書き手あり）<br>`active`（この段階の書き手あり）<br>`as_of`（この段階の書き手あり）<br>`banner`（この段階の書き手あり）<br>`buy_checklist`（この段階の書き手あり）<br>`change`（この段階の書き手あり）<br>`change_bp`（この段階の書き手あり）<br>`change_percent`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`contract_roll`（この段階の書き手あり）<br>`credit`（この段階の書き手あり）<br>`current`（この段階の書き手あり）<br>`data_quality`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`date_et`（この段階の書き手あり）<br>`deep`（ほかの書き手あり）<br>`detail`（この段階の書き手あり）<br>`error`（この段階の書き手あり）<br>`expected`（この段階の書き手あり）<br>`expected_close_date`（この段階の書き手あり）<br>`fear_greed`（この段階の書き手あり）<br>`fg`（ほかの書き手あり）<br>`fg_score`（この段階の書き手あり）<br>`freshness`（この段階の書き手あり）<br>`gold`（この段階の書き手あり）<br>`holidays`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`is_contracting`（この段階の書き手あり）<br>`is_fallback`（この段階の書き手あり）<br>`judgment`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`m7_pct`（この段階の書き手あり）<br>`max_90d`（この段階の書き手あり）<br>`method`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`ndq`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`old`（この段階の書き手あり）<br>`old_elements`（この段階の書き手あり）<br>`on`（ほかの書き手あり）<br>`passed`（この段階の書き手あり）<br>`point`（この段階の書き手あり）<br>`provisional`（この段階の書き手あり）<br>`provisional_elements`（この段階の書き手あり）<br>`provisional_kind`（この段階の書き手あり）<br>`risk_off_score`（この段階の書き手あり）<br>`roll_suspect`（この段階の書き手あり）<br>`rule_text`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`semis_m7`（この段階の書き手あり）<br>`sentiment`（この段階の書き手あり）<br>`shallow`（ほかの書き手あり）<br>`short`（この段階の書き手あり）<br>`since`（ほかの書き手あり）<br>`slope_up`（この段階の書き手あり）<br>`sox_pct`（この段階の書き手あり）<br>`sox_value`（この段階の書き手あり）<br>`stage_conclusions`（この段階の書き手あり）<br>`state`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`tags`（この段階の書き手あり）<br>`take_profit_checklist`（この段階の書き手あり）<br>`tech_pulse`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`to`（この段階の書き手あり）<br>`trigger_held`（この段階の書き手あり）<br>`unavailable`（この段階の書き手あり）<br>`value`（この段階の書き手あり） |  |
| ① メーター | `score`（この段階の書き手あり）<br>`sentiment`（この段階の書き手あり） |  |
| ① メーター2つ横並び | `components`（この段階の書き手あり）<br>`fear_greed`（この段階の書き手あり）<br>`qqq_vs_spy_20d`（この段階の書き手あり）<br>`rating`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`tech_pulse`（この段階の書き手あり）<br>`vxn_latest`（この段階の書き手あり） |  |
| ② 関連指標バー | `ad_ratio_5d`（この段階の書き手あり）<br>`advances`（この段階の書き手あり）<br>`breadth`（この段階の書き手あり）<br>`chg_pct`（この段階の書き手あり）<br>`contango`（この段階の書き手あり）<br>`declines`（この段階の書き手あり）<br>`desc`（この段階の書き手あり）<br>`detail`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`mcclellan_oscillator`（この段階の書き手あり）<br>`new_highs_52w`（この段階の書き手あり）<br>`new_lows_52w`（この段階の書き手あり）<br>`nh_nl_diff`（この段階の書き手あり）<br>`pct_above_200ma`（この段階の書き手あり）<br>`pct_above_50ma`（この段階の書き手あり）<br>`raw`（この段階の書き手あり）<br>`rsp_spy_divergence_20d_avg`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`sentiment`（この段階の書き手あり）<br>`sub_scores`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`vol_ratio`（この段階の書き手あり）<br>`weight`（この段階の書き手あり） |  |
| ③ 折れ線グラフ | `action`（この段階の書き手あり）<br>`ad_line`（この段階の書き手あり）<br>`ad_ratio_5d`（この段階の書き手あり）<br>`add`（この段階の書き手あり）<br>`as_of`（この段階の書き手あり）<br>`asset_flow`（この段階の書き手あり）<br>`bar_time_utc`（この段階の書き手あり）<br>`base_up_pct`（この段階の書き手あり）<br>`basis`（この段階の書き手あり）<br>`benchmark`（この段階の書き手あり）<br>`breadth`（この段階の書き手あり）<br>`buy_checklist`（この段階の書き手あり）<br>`calculated`（この段階の書き手あり）<br>`calendar`（この段階の書き手あり）<br>`change_5d_pct`（この段階の書き手あり）<br>`change_pct`（この段階の書き手あり）<br>`change_percent`（この段階の書き手あり）<br>`checked_at`（この段階の書き手あり）<br>`commodity_fx`（この段階の書き手あり）<br>`components`（この段階の書き手あり）<br>`contract`（この段階の書き手あり）<br>`credit`（この段階の書き手あり）<br>`data_freshness`（この段階の書き手あり）<br>`data_quality`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`date_et`（この段階の書き手あり）<br>`date_local`（この段階の書き手あり）<br>`days`（この段階の書き手あり）<br>`desc`（この段階の書き手あり）<br>`diff_percent`（この段階の書き手あり）<br>`diff_pt`（この段階の書き手あり）<br>`divergence`（この段階の書き手あり）<br>`end_et`（この段階の書き手あり）<br>`entries`（この段階の書き手あり）<br>`events`（この段階の書き手あり）<br>`excluded`（この段階の書き手あり）<br>`expected`（この段階の書き手あり）<br>`expected_close_date`（この段階の書き手あり）<br>`expected_provisional_elements`（この段階の書き手あり）<br>`failed`（この段階の書き手あり）<br>`failed_reasons`（この段階の書き手あり）<br>`fear_greed`（この段階の書き手あり）<br>`fetched_at`（この段階の書き手あり）<br>`fg_score`（この段階の書き手あり）<br>`flowing`（この段階の書き手あり）<br>`freshness`（この段階の書き手あり）<br>`futures`（この段階の書き手あり）<br>`guide`（この段階の書き手あり）<br>`headline_signal`（この段階の書き手あり）<br>`headlines`（この段階の書き手あり）<br>`held`（この段階の書き手あり）<br>`history_from`（この段階の書き手あり）<br>`horizon`（この段階の書き手あり）<br>`hype_phase`（この段階の書き手あり）<br>`index`（この段階の書き手あり）<br>`indicators`（この段階の書き手あり）<br>`is_fallback`（この段階の書き手あり）<br>`items`（この段階の書き手あり）<br>`judgment`（この段階の書き手あり）<br>`key`（この段階の書き手あり）<br>`keys`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`label`（この段階の書き手あり）<br>`line`（この段階の書き手あり）<br>`m7_members`（この段階の書き手あり）<br>`m7_missing`（この段階の書き手あり）<br>`m7_pct`（この段階の書き手あり）<br>`m7_vs_sp500_pt`（この段階の書き手あり）<br>`market`（この段階の書き手あり）<br>`mcclellan_oscillator`（この段階の書き手あり）<br>`mean_pct`（この段階の書き手あり）<br>`momentum`（この段階の書き手あり）<br>`n`（この段階の書き手あり）<br>`n_indep`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`nh_nl_diff`（この段階の書き手あり）<br>`old_elements`（この段階の書き手あり）<br>`old_stages`（この段階の書き手あり）<br>`outcomes`（この段階の書き手あり）<br>`p10_pct`（この段階の書き手あり）<br>`points`（この段階の書き手あり）<br>`provisional_elements`（この段階の書き手あり）<br>`provisional_kind`（この段階の書き手あり）<br>`published_utc`（この段階の書き手あり）<br>`publisher`（この段階の書き手あり）<br>`quadrant`（この段階の書き手あり）<br>`ratio`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`region`（この段階の書き手あり）<br>`relevance`（この段階の書き手あり）<br>`risk_off_score`（この段階の書き手あり）<br>`rows`（この段階の書き手あり）<br>`rule`（この段階の書き手あり）<br>`rule_text`（この段階の書き手あり）<br>`score`（この段階の書き手あり）<br>`sector_benchmark`（この段階の書き手あり）<br>`sector_etf`（この段階の書き手あり）<br>`sector_name`（この段階の書き手あり）<br>`sector_rotation`（この段階の書き手あり）<br>`sectors`（この段階の書き手あり）<br>`semis_m7`（この段階の書き手あり）<br>`sentiment`（この段階の書き手あり）<br>`signal`（この段階の書き手あり）<br>`signals`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`sox_pct`（この段階の書き手あり）<br>`sox_vs_sp500_pt`（この段階の書き手あり）<br>`sp500_pct`（この段階の書き手あり）<br>`stage_conclusions`（この段階の書き手あり）<br>`start_et`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`step_rules`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`symbol`（この段階の書き手あり）<br>`tail`（この段階の書き手あり）<br>`tanuki_score`（この段階の書き手あり）<br>`tech_pulse`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`time_et`（この段階の書き手あり）<br>`time_jst`（この段階の書き手あり）<br>`title`（この段階の書き手あり）<br>`title_ja`（この段階の書き手あり）<br>`trail`（この段階の書き手あり）<br>`triggered`（この段階の書き手あり）<br>`up_pct`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`watch_list`（この段階の書き手あり）<br>`weather`（この段階の書き手あり）<br>`window_start`（この段階の書き手あり）<br>`x`（この段階の書き手あり）<br>`z`（この段階の書き手あり） |  |
| （区画を決められない） | `add`（この段階の書き手あり）<br>`fetched_at`（この段階の書き手あり）<br>`items`（この段階の書き手あり）<br>`link`（この段階の書き手あり）<br>`provisional`（この段階の書き手あり）<br>`provisional_kind`（この段階の書き手あり）<br>`published_utc`（この段階の書き手あり）<br>`title`（この段階の書き手あり）<br>`title_ja`（この段階の書き手あり） |  |

### `docs/market-monitor/market-pulse/postmortem.html`

| 区画 | 元のキー（書き手の有無） | 投資判断に使っているか |
|---|---|---|
| （ページの先頭） | `C`（この段階の書き手あり）<br>`E`（この段階の書き手あり）<br>`H`（この段階の書き手あり）<br>`M`（この段階の書き手あり）<br>`X`（この段階の書き手あり）<br>`all`（この段階の書き手あり）<br>`contribution_check`（この段階の書き手あり）<br>`contribution_pt`（この段階の書き手あり）<br>`date`（この段階の書き手あり）<br>`date_et`（この段階の書き手あり）<br>`day_change`（この段階の書き手あり）<br>`days`（この段階の書き手あり）<br>`dropped`（この段階の書き手あり）<br>`eps_actual`（この段階の書き手あり）<br>`eps_estimate`（この段階の書き手あり）<br>`etf`（この段階の書き手あり）<br>`follow`（この段階の書き手あり）<br>`has_hypotheses`（この段階の書き手あり）<br>`holdings`（この段階の書き手あり）<br>`holdings_listed_on`（この段階の書き手あり）<br>`hypotheses`（この段階の書き手あり）<br>`index`（この段階の書き手あり）<br>`index_pct`（この段階の書き手あり）<br>`indexes`（この段階の書き手あり）<br>`insufficient`（この段階の書き手あり）<br>`intraday`（この段階の書き手あり）<br>`item`（この段階の書き手あり）<br>`kind`（この段階の書き手あり）<br>`material`（この段階の書き手あり）<br>`missing`（この段階の書き手あり）<br>`name`（この段階の書き手あり）<br>`ndq`（この段階の書き手あり）<br>`ok`（この段階の書き手あり）<br>`overnight`（この段階の書き手あり）<br>`pct`（この段階の書き手あり）<br>`provisional`（この段階の書き手あり）<br>`reason`（この段階の書き手あり）<br>`retrace_pct`（この段階の書き手あり）<br>`rows`（この段階の書き手あり）<br>`sector`（この段階の書き手あり）<br>`sectors`（この段階の書き手あり）<br>`share_pct`（この段階の書き手あり）<br>`shares_as_of`（この段階の書き手あり）<br>`sigma`（この段階の書き手あり）<br>`source`（この段階の書き手あり）<br>`spx`（この段階の書き手あり）<br>`status`（この段階の書き手あり）<br>`sum_pt`（この段階の書き手あり）<br>`surprise_pct`（この段階の書き手あり）<br>`ticker`（この段階の書き手あり）<br>`time_et`（この段階の書き手あり）<br>`title`（この段階の書き手あり）<br>`tnx_bp`（この段階の書き手あり）<br>`trigger`（この段階の書き手あり）<br>`unit`（この段階の書き手あり）<br>`value`（この段階の書き手あり）<br>`weight_pct`（この段階の書き手あり） |  |
| （区画を決められない） | `confidence`（この段階の書き手あり）<br>`confidence_lowered`（この段階の書き手あり）<br>`counter`（この段階の書き手あり）<br>`dropped_reason`（この段階の書き手あり）<br>`evidence`（この段階の書き手あり）<br>`id`（この段階の書き手あり）<br>`ids`（この段階の書き手あり）<br>`point`（この段階の書き手あり）<br>`summary`（この段階の書き手あり）<br>`text`（この段階の書き手あり）<br>`time_mismatch`（この段階の書き手あり） |  |

## FINDINGS 2026-10-15 の読み手0件の6種（F3）

| 名前 | Market Pulseか | この一覧の出力 | 書かれている場所（grep） |
|---|---|---|---|
| `spac_shell_detection_log` | いいえ（後の段階） | — | — |
| `share_unit_fix_log` | いいえ（後の段階） | — | — |
| `low_base_effect` | いいえ（後の段階） | — | `src/value/hypecore/hypecore.py:1090`<br>`src/value/hypecore/hypecore.py:1135` |
| `fields_missing` | いいえ（後の段階） | — | — |
| `maturity_monitor` | いいえ（後の段階） | — | `src/value/adjusted_eps_analyzer/pipeline.py:21` |
| `market_data_violations_log` | いいえ（後の段階） | — | — |

## 規則が2か所以上にあるもの

検出式（定義の書き方の型）は人が決め、場所はgrepで出した。同じ式に当たるファイルが2つ以上なら二重。Market Pulseのファイルを含むものだけでなく全部を示す。

| 規則 | ファイル数 | 場所 | Market Pulseを含む |
|---|---|---|---|

1か所だけのもの: Q4の逆算（年次−Q1〜Q3）（1）・同じ期の値が複数あるときの選び方（提出日が最新のもの）（1）・データの古さ・遅れの判定（期末からの日数が上限を超えたか）（1）・TTM（直近4四半期の合計）の作り方（1）・前年同期の探し方（期末の差で探す。行の位置で4つ前を取らない）（1）・期の名前（四半期のラベル）の付け方（1）・理論株価の割安・割高の判定のしきい値（upsideの比較）（1）・成長率の上限・下限（1）・β・WACCの作り方（表・範囲・決め方・式の定義）（1）・FCFの平均の取り方（採用した系列の平均）（1）・今の株価が織り込む成長率の逆算（理論株価と同じ式で解く。割り引きのない1段の式を別に持たない）（1）・EPSの分母の株式数（期間の利益＝期間の加重平均の株式数〈最大EPSはEPS ANALYZERのTTMの値、無ければ今の株式数〉・1株あたりの理論株価・時価総額＝今の完全希薄化後の株式数）（1）・取引日（市場の営業日）の決め方（取引所の暦を直接読む所・手で書いた営業日の計算）（1）・暫定の足の判定（日足の確定時刻・暫定かどうか・暫定の種類を決める関数）（1）・S&P500の構成銘柄の一覧の取り方（取得元を直接読む所）（1）・景気後退リスクの点数（8指標の段階の点の合計）の計算（1）・指標ごとの段階の信号の表（しきい値）の定義（1）・FREDのAPIを直接呼ぶ所（系列の値・公表日）（1）・AI（Grok）のAPIの宛先の直書き（1）・JSONの書き込み（一時ファイル→置き換え）の実装（1）・休場日（祝日）の一覧の作り方（1）

## 本番外のコード（src/market/market_pulse）

参照: ワークフロー（ファイル名・モジュール名が出てくるもの）／ほかのコード（importか、ファイル名・モジュール名の文字列。同じフォルダは別欄）／テスト

候補: 段階のフォルダの.pyのうち、ワークフロー・ほかのコード・同じフォルダのどれからも呼ばれないもの（名前を挙げた候補は無い）

候補は0件。見たファイル（14ファイル・5,364行）はどれも、ワークフロー・ほかのコード・同じフォルダのどれかから呼ばれる:

| ファイル | 行数 | ワークフロー | ほかのコード | 同じフォルダ | テスト |
|---|---|---|---|---|---|
| `breadth_calculator.py` | 444 | `.github/workflows/Market_Pulse_Update.yml` | — | `src/market/market_pulse/collect_and_send.py` | 2件 |
| `collect_and_send.py` | 2,057 | `.github/workflows/Market_Pulse_Update.yml` | — | — | 16件 |
| `futures_snapshot.py` | 60 | — | — | `src/market/market_pulse/collect_and_send.py` | 2件 |
| `headlines_fetch.py` | 46 | `.github/workflows/Market_Pulse_Headlines.yml` | — | — | 2件 |
| `headlines_push.py` | 152 | `.github/workflows/Market_Pulse_Headlines.yml`<br>`.github/workflows/Market_Pulse_Update.yml` | — | — | 2件 |
| `headlines_store.py` | 215 | — | — | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/headlines_fetch.py`<br>`src/market/market_pulse/headlines_push.py` | 2件 |
| `intraday_store.py` | 189 | — | — | `src/market/market_pulse/collect_and_send.py` | 1件 |
| `market_calendar.py` | 227 | — | — | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/postmortem_materials.py` | 3件 |
| `news_headlines.py` | 288 | — | `browser_checks/market_pulse_elements.py` | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/headlines_fetch.py` | 2件 |
| `postmortem_hypotheses.py` | 282 | — | — | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/postmortem_page.py` | 1件 |
| `postmortem_materials.py` | 428 | — | `common/system_health.py` | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/postmortem_hypotheses.py`<br>`src/market/market_pulse/postmortem_page.py` | 1件 |
| `postmortem_page.py` | 170 | — | — | `src/market/market_pulse/collect_and_send.py` | 1件 |
| `sector_rotation.py` | 317 | — | `common/filing_text/store.py` | `src/market/market_pulse/collect_and_send.py`<br>`src/market/market_pulse/postmortem_page.py`<br>`src/market/market_pulse/stage_conclusions.py` | 5件 |
| `stage_conclusions.py` | 489 | — | — | `src/market/market_pulse/collect_and_send.py` | 5件 |

## 止める条件の内訳

- `outputs_with_writer_outside_layer`: 0件
- `unresolved_write_sites`: 0件
- `python_read_sites_unresolved_in_files_mentioning_sec_data`: 2件
  - `src/market/market_pulse/postmortem_hypotheses.py:216` _load → `<?>`
  - `src/market/market_pulse/postmortem_page.py:76` _load → `<?>`
