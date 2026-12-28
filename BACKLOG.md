# On-a-journey — 改善バックログ（全システム）

最終更新: 2026-12-28（ANNUAL-BASIS-GENERATION-1 の案1〔5%〕を公開。[[TANUKI-RD-ADDBACK-REMOVE-1]]・[[TANUKI-DISC-OPS-QUARTERLY-MEASURE-1]]・[[TANUKI-DISC-OPS-REFERENCE-IV-1]] を登録。アクティブ33件）

最終更新: 2026-12-27（終業の整合: 12-26〜27 の公開分の「push 前」の記述を push 済みに直した。[[LAYER3-RETENTION-ANCHOR-1]] を登録。アクティブ30件。コード変更なし）

最終更新: 2026-12-26（ANNUAL-BASIS-GENERATION-1 の案1を実装して push〔`7b25863ce9`、WDC・NVT・APP は確認済み。本番の TANUKI の確認待ち〕。質の高い成長株の3回目〔UBER・DUOL・VEEV・PATH・GE〕を登録した記録。GE の基準の混在〔分社前後〕を新規登録: [[ANNUAL-BASIS-GENERATION-1]]〈高、MELI・FIG の登録より先〉・[[CHECK-41-YFINANCE-REVENUE-ROW-1]]。コード変更なし）

最終更新: 2026-11-22（極端な相場で見つかった問題を登録: [[PORTFOLIO-PRICE-WEEKLY-STALE-1]]〈高〉・[[HYPECORE-MARKET-WIDE-DRAWDOWN-1]]・[[MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1]]。[[MARKETPULSE-REVIEW-EPIC-1]]の3-aに影響範囲を追記。コード変更なし）

最終更新: 2026-11-22（[[MARKETPULSE-REVIEW-EPIC-1]]を新規登録〈MARKET PULSEの点検結果、優先度1〜3の子項目〉。コード変更なし）

最終更新: 2026-11-22（[[UNIVERSE-TWO-TIER-1]]を新規登録〈登録の範囲を深い段と浅い段の2段に分ける、Koichi決定〉。[[EVENT-RISK-UNMODELED-1]]にガバナンスの印を追記。コード変更なし）

最終更新: 2026-11-22（チャットの買いの検討で見つかった欠点と方針を登録: [[TANUKI-GUIDANCE-REVISION-BLIND-1]]・[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]]・[[EXPECTATIONS-INVESTING-EPIC-1]]・[[FEAR-REGIME-CANDIDATE-SCREEN-1]]・[[EVENT-RISK-UNMODELED-1]]・[[EARNINGS-REFLECTION-LAG-1]]・[[BANK-ACL-MACRO-SIGNAL-1]]・[[UNIVERSE-REBALANCE-2026Q4-1]]。あわせて[[STONKS-DEFICIT-REALITY-EPIC-1]]の着手条件と②の置き場所を修正。コード変更なし）

最終更新: 2026-11-22（[[STONKS-DEFICIT-REALITY-EPIC-1]]の修正: ②を[[DEFICIT-QUALITY-ADOPT-1]]からEPICの中へ移し、同項目を手順37で閉じられる状態に戻した。着手条件を公開・確認の行列〈手順34〜37・39 → Dailyの取り消しの原因 → 手順33 → TANUKI-SHARESの公開〉の後に変更。コード変更なし）

最終更新: 2026-11-22（[[STONKS-DEFICIT-REALITY-EPIC-1]]を新規登録〈①資金の持ちの流出を四半期TTMに・②黒字化予測の評価損益除外は[[DEFICIT-QUALITY-ADOPT-1]]へ追記・③MD&A本文の保存・④開示本文のリスクの印〉。発見は保有のSOUNの10-Q/8-Kの確認。コード変更なし）

最終更新: 2026-08-12（`[[MACRODATA-LAYER-CONSTRUCTION-1]]`: 本番消費者
2ファイル（`05_main.py`・`collect_and_send.py`）を`common.macro_data.
reader`経由へ全面切替し**完成**。MIGRATION_CHECKLIST.md Step1〜3に
従い実施。Step1（洗い出し）で想定リストになかった2箇所
（`refresh_monthly_indicators()`・`update_fed_context()`）と、grepパターン
（`Fred(`/`fred_latest(`）では検出できなかった`_load_sp500_cache()`の
`fred.get_series()`直接呼び出しを追加発見。重複3系列
（`BAMLH0A0HYM2`・`T10Y2Y`・`VIXCLS`）は`reader.get_latest()`への集約で
解消。単一最新値だけでは機能を維持できない5箇所（NFP前月比・VXN
MA50・HYスプレッド90日min/max・DGS3MO前日比・S&P500複数日履歴）は
`reader.get_series()`（期間指定）を使用（依頼の`get_latest()`一本化
方針から実装上必要な範囲でのみ逸脱、詳細を明記）。Step2（値突合）で
18項目全て完全一致（差分0件）を実測確認。Step3（grep最終確認）で
`Fred(`・`fred_latest(`等の直接呼び出しが両ファイルとも0件であることを
確認。リトライ・指数バックオフロジックも削除（`fred_release_dates()`
は別API表面のため対象外・維持）。`tests/test_macro_pulse_logic.py`の
関連7件をmonkeypatch方式に更新。pytest全体771 passed / 2 known-failed。
PROJECT_STATUS.md・SYSTEM_MAP.mdも同時更新）

最終更新: 2026-08-12（`[[MACRODATA-LAYER-CONSTRUCTION-1]]`:
`.github/workflows/Macro_Data_Update.yml`（毎日UTC10:00・
workflow_dispatch対応）を新設し定期取得ワークフローが稼働開始。
GitHub Actions側のworkflow_dispatchを直接トリガーする手段がセッション
環境になかったため、同一エントリポイントをローカルで実FRED_API_KEY
実行し代替検証。25系列中24系列成功（更新レコード合計94,909件）、
`FTSD`のみFRED API上に系列が実在せず失敗（`[[MACRODATA-FTSD-SERIES-
ID-INVALID-1]]`新規登録）。`macro_data_violations_log.json`の警告
255件は全て実在する経済事象・近ゼロ交差によるorder-of-magnitude
jump検知でありデータ品質問題なしと判断。副次発見として日次cronが
毎回全期間履歴を再取得する非効率な設計も判明
（`[[MACRODATA-FULL-HISTORY-DAILY-REFETCH-1]]`新規登録）。05_main.py・
collect_and_send.pyは今回も変更していない。PROJECT_STATUS.md・
SYSTEM_MAP.mdも同時更新）

最終更新: 2026-08-12（`[[MACRODATA-LAYER-CONSTRUCTION-1]]`:
`common/macro_data/fetcher.py`/`reader.py`本体を実装（**構築中**）。
`fetch_series`/`update_series`/`fetch_all_series`（fredapiクライアント
のモジュールレベル一元化・リトライ3回＋指数バックオフ・保存前検証2項目
＋`macro_data_violations_log.json`）・`get_latest`/`get_series`/
`get_value_as_of`・25系列分の`series_meta.json`を実装。新規テスト
`tests/test_macro_data_fetcher.py`・`tests/test_macro_data_reader.py`
（計43件）を追加、pytest全体771 passed / 2 known-failedで回帰なしを
確認。今回のスコープは新規モジュール構築のみで、`05_main.py`・
`collect_and_send.py`側の本番消費者切替（重複3系列解消含む）・GitHub
Actionsワークフロー新設・過去データ一括投入（フェーズ2）はいずれも
今回変更していない（次段階）。PROJECT_STATUS.md・SYSTEM_MAP.mdも
同時更新。詳細は`[[MACRODATA-LAYER-CONSTRUCTION-1]]`参照）

最終更新: 2026-08-12（セッション終了時ブラッシュアップ。遡って
`[[MACRODATA-LAYER-CONSTRUCTION-1]]`（`common/macro_data/`新設、
FRED統合層）をマスター追跡エントリとして正式登録（`[[MARKETDATA-
LAYER-CONSTRUCTION-1]]`と同型。投資調査サマリー・新規発見4件への
リンク・次セッション着手順序を記載）。前回投資調査で言及していたが
未登録のまま参照していたことが本ブラッシュアップで判明したための
訂正登録。あわせて`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`エントリ内の
「次セッションでの着手順序」を`[[MACRODATA-LAYER-CONSTRUCTION-1]]`
参照に更新。実装コード変更なし）

最終更新: 2026-08-12（`common/macro_data/`新設事前調査（FRED消費者洗い出し、
`MIGRATION_CHECKLIST.md`Step1相当）で発見した新規4件を登録（記録のみ、
実装なし）。優先度：中に`[[MACRODATA-AS-IS-DUPLICATION-UNDERCOUNT-1]]`
（`INPUT_DATA_TOBE.md`記載の`BAMLH0A0HYM2`重複取得「3箇所」は実際には
`get_financial_context()`を含む4箇所、`T10Y2Y`・`VIXCLS`にも同型の
未記載重複あり）・`[[MACRODATA-SCHEDULED-SILENT-GAP-CSCICP-USALOL-1]]`
（現行`INDICATOR_CONFIG`から削除済みの2系列の残存`scheduled`行が
サイレントにactual欠落を起こす疑い、実データ確認が着手条件）、
優先度：低に`[[MACRODATA-FTSD-MISSING-FROM-INVENTORY-1]]`（`FTSD`が
24系列台帳に未掲載）・`[[MACRODATA-IMPORT-HISTORY-CONFIG-DRIFT-1]]`
（`05_import_history.py`の独自`FRED_INDICATORS`辞書が現行
`INDICATOR_CONFIG`と2系列分乖離）を登録。実装コード変更なし）

最終更新: 2026-08-12（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`着手順序6-2:
`backfill_tech_pulse.py`（QQQ/SPY取得）切替が**完了**。前提作業として
`reader.py`へ`get_price_series_as_of(symbol, as_of_date, days)`を新規
追加（任意過去基準日起点のトレイリングウィンドウ取得、共通実装
`_price_series_ending_at()`へ`get_price_series()`ともリファクタ）した
上で本体切替。「実行時点で1回だけ取得し全エントリで使い回す」旧設計
思想は維持。51件のmissingエントリ全件で`--dry-run`実行・旧実装との
`tp_score`/`tp_label`突合を実施し、`_tp_label()`バケット判定のクロス
0件を確認。pytest全体は728 passed（既知失敗2件はTEST-STALE-IV-1、
無関係）。**これにより着手順序6は周辺ツール2/2（全数完了）、着手順序
4〜6（本番消費者8＋診断ツール2＋周辺ツール2の全12ファイル）が完了し、
`common/market_data/`構築プロジェクト自体が完了**。詳細・検証結果は
BACKLOG_DONE.md「2026-08-12（完了）」`[[MARKETDATA-LAYER-CONSTRUCTION-1]]
着手順序6-2`参照（コミット`4a864bc1c`）

最終更新: 2026-08-12（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`着手順序6-1:
`extract_key_facts.py`（株式数フォールバック④）切替が**完了**。
yfinance直接呼び出し（`.info.get('sharesOutstanding') or
.get('impliedSharesOutstanding')`）を`reader.get_attributes()`経由
（`shares_outstanding`優先→`implied_shares_outstanding`フォールバック、
既存優先順位パターン維持）に置換。V（該当フォールバックの実例銘柄）で
切替後コードを実際に発動させ、切替前のキャッシュ値と完全一致を確認。
EPS Analyzer対象101銘柄をキャッシュ済みquarterly.jsonで走査した結果、
fallback④該当はV 1件のみと判明（他100銘柄は影響なし）。pytest全体は
721 passed（既知失敗2件はTEST-STALE-IV-1、無関係）。これで着手順序6は
周辺ツール2ファイル中1ファイル完了（1/2）、残るは`backfill_tech_pulse.py`
（`reader.py`への新規API追加が前提と判明済み）のみ。詳細・検証結果は
BACKLOG_DONE.md「2026-08-12（完了）」`[[MARKETDATA-LAYER-CONSTRUCTION-1]]
着手順序6-1`参照（コミット`212454681`）

最終更新: 2026-08-12（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`着手順序5-2:
`score_verifier.py`切替が**完了**。前提作業として`reader.py`へ
`get_price_on_or_after(symbol, date)`を新規追加（date以降5日ウィンドウで
先頭値を採用、旧`fetch_price_after()`と同じクエリ形状をdaily/層に対して
再現）。`fetch_price_after()`をyfinance直接呼び出しから同API経由に置換。
`Score_Verifier.yml`の依存インストールも`pip install -r requirements.txt`
へ更新。ライブA/Bテスト（RKLB/ZS各3サンプル）で旧実装との価格・日付特定
ロジック完全一致を確認、実データ全102銘柄でscore_verifier.py実行が
例外なく完走することを確認済み。これで診断ツール2/2（`audit.py`・
`score_verifier.py`）とも切替完了、本番消費者8＋診断ツール2の
全10ファイルが切替完了。残るは着手順序6（周辺ツール2ファイル）のみ。
詳細・検証結果はBACKLOG_DONE.md「2026-08-12（完了）」
`[[MARKETDATA-LAYER-CONSTRUCTION-1]]着手順序5-2`参照（コミット
`2668f3aaf`・`bc0f6fb24`）

最終更新: 2026-08-11（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`着手順序5-1:
`audit.py`（β乖離監査・カナダ企業判定）切替完了。`attributes/`へ
`country`フィールドを新規追加し、両判定ともyfinance直接呼び出しから
`reader.get_attributes()`経由に切替（設計確定事項6の方針通り）。
`SEC_Data_Audit.yml`の依存インストールも`pip install -r requirements.txt`
へ更新。副次発見: 旧`SEC_Data_Audit.yml`はyfinance未導入のためカナダ判定が
本番自動実行で常に無音スキップされ事実上死んでいたが、今回の切替で
実際に機能するようになった。残る5-2`score_verifier.py`は、`reader.py`へ
任意過去日点参照API（`get_price_on_or_after`相当）の新規追加が前提と
判明し次点保留。詳細はBACKLOG_DONE.md「2026-08-11（完了）」着手順序5-1・
`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`エントリ参照）

最終更新: 2026-08-11（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`: `fetcher.py`・
`reader.py`新設と定期実行ワークフロー2件（Daily/Weekly Update）を実装、
続けて本番消費者8ファイル（`beta_fetcher.py`・`data_fetcher.py`・
`valuation_fetcher.py`・`pipeline.py`・`collect.py`・`collect_and_send.py`・
`breadth_calculator.py`・`hypecore.py`）**全数の切替が完了**。うち
`hypecore.py`は前提作業3件（daily/バックフィルを`start="2021-01-01"`へ
拡張・attributes/へ7フィールド追加・analyst_history/へearnings_history・
recommendations_historyの2系統追加）を要する最複雑の消費者だった。
一連の作業で発見した副次課題を`[[MARKETDATA-CWAN-FROZEN-DATA-
SUSPECT-1]]`・`[[MARKETDATA-SP500-SCRAPE-INVALID-TICKERS-1]]`・
`[[MARKETDATA-VIX9D-DATA-GAP-1]]`・`[[STONKS-SILO-CLI-TICKERS-
SHADOW-1]]`として登録。誤って「バグ」登録した`[[MARKETDATA-DAILY-
UNADJUSTED-PRICE-DIVIDEND-DRIFT-1]]`（daily/層のauto_adjust=False
〈未調整終値〉と旧実装のauto_adjust=True〈調整済み終値〉の乖離）は、
事実確認調査の結果「旧実装の調整済み終値使用の方が技術指標としては
元々不適切だった」と判明したため訂正・クローズ（対応不要で確定）。
次は着手順序5（診断ツール2ファイル`score_verifier.py`・`audit.py`の
切替）。詳細はBACKLOG_DONE.md「2026-08-11（完了）」および
`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`エントリ参照）

最終更新: 2026-08-08（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`の未決定
事項9件を全件最終確定。1.営業日連続性保証〈pandas_market_calendars
新規依存採用〉2.fetched_at付与 3.書き込みアトミック化〈tempfile→
os.replace()〉4.層またぎ再計算禁止〈reader.pyドキュメント明記〉
5.保存前検証〈時価総額乖離許容率=相対2%または絶対$1,000,000の
大きい方、52週高安は日次バッチ時点のみ、失敗時は警告フラグ付き保存、
market_data_violations_log.json〉6.audit.pyとの役割分担〈内部整合性
ゲートvs外部妥当性監視、両方維持〉7.twoHundredDayAverageは非保存・
アナリスト目標株価コンセンサスはattributes/へ 8.workflow_run連鎖
トリガー採用 9.NETCASH-DUAL-CALC-1とは独立並行進行、の内容で確定。
着手順序を「fetcher.py→reader.py→本番消費者→周辺ツール」の4段階に
更新（設計判断ステップを解消により削除）。実装コード変更・データ
再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（セッション終了時ブラッシュアップ。「次セッション
での着手順序」欄を全面再構成し、1〜5を`[[MARKETDATA-LAYER-
CONSTRUCTION-1]]`の未決定事項9件確認→`fetcher.py`→`reader.py`→本番
消費者→周辺ツールの具体的5段階に、6を本線外課題群（優先度中の
AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1・優先度低のLayer3関連10件）に
整理。`common/macro_data/`着手はmarket_data完了後の継続タスクとして
注記。実装コード変更なし）

最終更新: 2026-08-07（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`の「未決定
事項」に、`EXTRACTION_DESIGN_PRINCIPLES.md`3原則照合投資調査（チャット
記録）の結果である追加6項目（営業日連続性保証・`fetched_at`付与・
書き込みアトミック化・層またぎ再計算の禁止・保存前恒等式検証＋
`market_data_violations_log.json`・`audit.py`との役割分担）を追記。
着手順序を「6項目の設計確定」を最初のステップとして追加した5段階に
更新。実装コード変更・データ再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`を新規登録
（本来は事前調査着手時点で登録すべきだったが未登録のまま3回の投資
調査を実施していたため遡って正式登録）。3回の投資調査サマリー
（12ファイル使用実態・3区分分類・`fetcher.py`/`reader.py`実装設計）
と、設計確定事項（保存構造・API設計、`.info`取得方式案C採用、
TANUKI VALUATION/STONKS SILOの株価を取引時間中リアルタイムから前日
終値ベースへ仕様変更、`audit.py`の`reader.py`経由切替）を記録。
未決定事項3件（`twoHundredDayAverage`等の格納先・`workflow_run`連鎖
トリガーの適用範囲・`[[NETCASH-DUAL-CALC-1]]`との関係整理）と着手
順序（`fetcher.py`→`reader.py`→本番消費者→周辺ツール）を明記。
実装コード変更・データ再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（`common/market_data/`新設事前調査で発見した
`[[MARKETDATA-AS-IS-AUDIT-PY-OMITTED-1]]`（優先度：低）を登録。
`INPUT_DATA_AS_IS.md` 1-B節の「11ファイル」調査が`src/`配下のみを
対象としており、`common/sec_data/audit.py`（β乖離監査、
`SEC_Data_Audit.yml`経由で本番稼働中）を見落としていたと判明。
`INPUT_DATA_AS_IS.md`本体は別途12ファイルへ訂正。実装コード変更・
データ再生成なし（BACKLOG登録＋ドキュメント訂正のみ）。

最終更新: 2026-08-07（フェーズE（`normalized/`廃止）の着手不可判定を
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`（マスター追跡エントリ）に反映。
フェーズD最終状況：Step2-1〜2-4（①〜④主要4消費者パイプライン）完了、
Step2-5（⑤stock.html＋診断・補助スクリプト7件）は切替対象ほぼ存在
せず実質完了、保留中だった2判断（`fetcher.py`選択思想・stock.html
公開パイプライン）はいずれも現状維持・着手見送りで確定。
`fetcher.py`・`dcf_validity_checker.py`・stock.htmlが`normalized/`
またはparser.py系データへの依存を意図的に継続する恒久的例外として
残るため、フェーズE（`normalized/`完全廃止）は着手不可と判定し、
`normalized/`はこの3系統向けに存続する設計とすることを記録。
CLAUDE_CODE_START.mdのフェーズD進捗欄も、フェーズD実質完了・次の
優先タスクは新DB構築プロジェクトの他フェーズ（`common/market_data/`・
`common/macro_data/`新設）への移行検討である旨に更新。実装コード
変更・データ再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（stock.htmlのLayer3切替着手要否投資調査結果を
反映。`[[STOCKHTML-LAYER3-PUBLISH-PIPELINE-MISSING-1]]`（優先度：低、
Layer3ストア公開パイプライン未整備が着手ブロッカー、技術コストは
低いが現状実害ゼロのため見送り）・`[[STOCKHTML-YTD-FILTER-BUG-
SUSPECT-1]]`（優先度：低、JS側`getQ()`のis_ytd未除外は構造的リスク
だが105銘柄×5フィールド全数実測で現状未発現と確認）を新規登録。
`[[SCHEMA-NORMALIZED-ISSUES-1]]`⑥DAフォールバック欠如に、今回の
実測データ（105銘柄中30銘柄・約29%でDAフィールド空、MSFT/TSLA/
GOOGL/AVGO等主要銘柄含む）を追記。実装コード変更・データ再生成なし
（BACKLOG登録のみ）。

最終更新: 2026-08-07（`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-
MISMATCH-1]]`の対応方針を確定。案2（Layer3切替を見送り、`fetcher.py`・
`dcf_validity_checker.py::check_c_data_jump()`とも`data/annual_*.json`
直読みを継続）を採用し、優先度を高→低に格下げ（対応不要、記録のみ・
恒久的な例外扱い、BACKLOG.md「優先度：低」セクションへ移動）。採用
理由：Layer3の「filed日最新優先」は修正再表示の正誤を区別できない
不確実な方式である一方、parser.pyの「own-year優先」は実績ある一貫
した基準のため、正確性の確実性を犠牲にしてまで統一する理由がない。
本決定により前提条件が消滅した`[[LAYER3-STONKS-SPAC-EARLY-YEAR-
GAP-1]]`をクローズしBACKLOG_DONE.mdへ移動。CLAUDE_CODE_START.mdの
フェーズD進捗欄も本決定を反映するよう更新。実装コード変更・データ
再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（フェーズD Step2-4（HypeCore）実装完了。
`hypecore.py::fetch_quarterly_fundamentals()`のnormalized/参照を
SEC EDGAR Layer3（`layer3_builder.py::build_ticker_store()`/
`get_quarterly_series()`）経由に切替。104銘柄全数比較で事前調査の
予測（差分銘柄数6/104：ASTS/CEG/CWAN/DDOG/RCAT/BROS）と完全一致、
ASTS/RCAT/DDOGの`determine_stage()`再確認でもステージ判定差分ゼロを
再確認。report_consistency_check.py NG=0・WARN=78件（不変）、pytest
505 passed/2 known failed（既知のみ）。完了記録は`[[SEC-EDGAR-LAYER-
DESIGN-PHASE-D-STEP2-4]]`としてBACKLOG_DONE.mdへ記録。
`[[HYPECORE-SUBSTAGE-LAYER3-UNVERIFIED-1]]`（優先度：低）も登録。
「次セッションでの着手順序」欄を更新：①フェーズD Step2-5（⑤stock.html
フロントエンド＋診断・補助スクリプト7件、主要4消費者パイプライン
完了に伴う残る最後のフェーズD対象）②`[[LAYER3-FETCHER-SELECTION-
PHILOSOPHY-MISMATCH-1]]`（Step2-2で保留中のSTONKS SILO fetcher.py
設計判断、並行して選択可能）③フェーズE（`normalized/`廃止、Step2-5
完了後）の3項目を明記。

最終更新: 2026-08-07（フェーズD Step2-4（HypeCore）事前調査（読み取り
専用）を反映。`hypecore.py::fetch_quarterly_fundamentals()`は
`reader.py`共通アクセサのみでnormalized/を参照（独自インライン実装
なし）、対象母集団は104銘柄（`hypecore=true`、ほぼ全銘柄ユニバース）
と確認。104銘柄全数のLayer3事前差分シミュレーションでRevenue 2/104
（ASTS/RCAT、既知パターン）・NetIncome 4/104（CEG/CWAN/DDOG/BROS、
うちDDOGはLayer3側が異常な30日フラグメントを正しく除外する改善を
実測）・OCF 0/104差分ゼロを確認。差分がpoc.json表示（2024年以降）に
及ぶASTS/RCAT/DDOGの3銘柄について`determine_stage()`を実際に実行し
ステージ判定への影響ゼロ（32ヶ月×3銘柄すべて一致）を確認。substage
（別ロジック、rev_yoy/eps_surprise直接参照）は範囲外として
`[[HYPECORE-SUBSTAGE-LAYER3-UNVERIFIED-1]]`（優先度：低）で記録。
実装コード変更・データ再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（フェーズD Step2-3（TANUKI TAIL）実装完了。
`quarterly_review_generator.py`・`tail_dcf_bridge.py`の
normalized/参照をSEC EDGAR Layer3（`layer3_builder.py::
build_ticker_store()`/`get_quarterly_series()`/`get_latest_
quarterly()`）経由に個別切替。10銘柄全数比較で差分ゼロ、
report_consistency_check.py NG=0・WARN=78件（不変）、pytest 505
passed/2 known failed（既知のみ）。完了記録は`[[SEC-EDGAR-LAYER-
DESIGN-PHASE-D-STEP2-3]]`としてBACKLOG_DONE.mdへ記録。「次セッション
での着手順序」欄をフェーズD Step2-4（④HypeCore）に更新。STONKS SILO
の`fetcher.py`（年次データ）切替は`[[LAYER3-FETCHER-SELECTION-
PHILOSOPHY-MISMATCH-1]]`の設計判断待ちのまま並行して選択肢として
残置（Step2-4着手前に対応してもよい）。

最終更新: 2026-08-07（フェーズD Step2-3（TANUKI TAIL）着手前の使用実態
調査（読み取り専用）を反映。`quarterly_review_generator.py`・
`tail_dcf_bridge.py`はいずれも`reader.py`共通アクセサ（独自インライン
実装なし）のみでnormalized/を参照しており、対象母集団は105銘柄でも
STONKS SILOの25銘柄でもなく、実データが存在する3銘柄（PLTR/SOFI/
TSLA、ポジション登録10銘柄中）と訂正。10銘柄×5フィールド全数の
Layer3事前差分シミュレーションで差分ゼロを確認した一方、
`[[LAYER3-SHARESDILUTED-TAG-GAP-1]]`の対応がpipeline.py限定実装で
あり本2ファイルの`get_latest_quarterly()`直接呼び出しには及ばないため
`[[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]`（優先度：低、現状実害なし）
を新規登録。TANUKI TAIL独自の「Layer3」用語（AI KPI抽出、SEC EDGAR
Layer3とは別概念）との衝突に注意する旨も記録。実装コード変更・データ
再生成なし（BACKLOG登録のみ）。

最終更新: 2026-08-07（フェーズD Step2-2（STONKS SILO）実装完了。
`financial_trend_calculator.py`のnormalized/参照をLayer3
（`layer3_builder.py::get_field_entries()`）経由に切替（`fetcher.py`は
`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`の対応方針決定待ちで
現状維持、`analyzer.py`は変更不要と確認済み）。25銘柄全数比較で25/25
銘柄に差分が生じたが、パーセンタイル母集団の連鎖効果・GrossProfit
バックフィル改善・AVAV/ESTCのYoY計算停止解消（good side effect、
normalized/側に`q4_implied.py`集約以前の旧世代`fp:"implied"`ラベルが
残存していたことが原因と判明）・RCATの既知パターンのみで、いずれも
許容範囲・改善方向と確認。`SUB_FIELDS`（SM/SBC）が`compute_vectors()`
から現状呼び出されていない未使用の定数と判明したため
`[[FINTREND-SM-JOBY-NONE-1]]`に補足を追記。完了記録は
`[[SEC-EDGAR-LAYER-DESIGN-PHASE-D-STEP2-2]]`としてBACKLOG_DONE.mdへ
記録。report_consistency_check.py NG=0・WARN=78件（不変）、pytest 505
passed/2 known failed（既知のみ）。「次セッションでの着手順序」欄を
更新。

最終更新: 2026-08-07（フェーズD Step2-2（STONKS SILO）着手前の使用実態
調査（読み取り専用）を反映。`financial_trend_calculator.py`・
`fetcher.py`・`analyzer.py`の実装・25銘柄（`stonks_silo=true`）全数の
Layer3事前差分シミュレーション結果から、新規課題4件を登録:
`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`（優先度：高。
fetcher.pyの年次データ選択思想がLayer3〈filed日最新優先〉とparser.py
〈own-year優先〉で異なり、単純差替えでPL/CF系年次データのほぼ全セルが
変わることをAVAV実測で確認。フェーズD Step2-2完了の前提条件）・
`[[LAYER3-STONKS-SPAC-EARLY-YEAR-GAP-1]]`（優先度：中、①の対応方針
決定後に再評価）・`[[FETCHER-PY-BS-FIELDS-DEAD-KEYS-1]]`（優先度：低、
Layer3移行と無関係の既存デッドコード）・`[[FINTREND-SM-JOBY-NONE-1]]`
（優先度：低、`[[SCHEMA-NORMALIZED-ISSUES-1]]`②の既知帰結）。調査時、
依頼文の「105銘柄」前提が誤りで実際の消費範囲は25銘柄（`stonks_silo=
true`）のみと訂正した。実装コード変更・データ再生成なし（BACKLOG登録
のみ）。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-06（Layer3統一方針への文書横断整合性確認・修正。
`SEC_EDGAR_LAYER_DESIGN.md`フェーズD（Layer3統合）と
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`が5消費者の移行先（Layer3 vs
data/）で1ヶ月弱食い違ったまま併存していた問題を発見し、本エントリの
対応方針・残タスクをフェーズD方向に統一。分岐の経緯を記録として追記。
`INPUT_DATA_TOBE.md`2-A章の保持構造案に、実際の統合先が`store_v2/`
（Layer3）である旨の位置づけ注記を追加。`FIELD_DEFINITIONS.md`に
TANUKI TAIL側「Layer3」（AI KPI抽出）との用語衝突を記録。以前チャット
上言及のみで未登録だった`[[PARSER-MERGED-TAG-MIXING-RISK-1]]`
（`parser.py::_extract_values_merged()`のタグ混入リスク疑い）を正式
登録（優先度：低）。`CHAT_RULES.md`に再発防止のためのルール3件
（文書横断整合性チェック・根拠のない懸念提示の禁止・確定済み方針の
独自変更禁止）を新設。本セッション追加分が旧セッション（2026-08-05）
の日付表記をそのまま引き継いでいた5箇所を2026-08-06へ訂正。
`PROJECT_STATUS.md`の残タスク記述も同様にLayer3方向へ修正。「次
セッションでの着手順序」欄を更新。実装コード変更・データ再生成なし
（ドキュメントのみ）。機能コミット・BACKLOG更新コミットとも同一
コミットで実施、push済み。

最終更新: 2026-08-05（新DB構築プロジェクト フェーズ1 Step1、
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`対応の一環として`data/
quarterly_{FYQ}.json`のpl/cf/shares区分のYTD→単一四半期(SA)修正を
実装。normalized/→data/統合の事前調査4段階を通じて、`quarterly_*.json`
がXBRL申告のYTD累積値のまま保存されていた（約65〜66%のエントリが
該当）ことが判明し、`quarterly.py::_classify_period()`・
`normalizer.py::_ytd_to_quarterly()`（normalized/側で実績のある
ロジック）を再利用する統一アルゴリズムを`parser.py::
parse_company_facts()`に実装した。手作業シミュレーションが
`parser.py`本体のタグ選定ロジックを正確に再現できず誤った結果を
出したため、実際の`parser.py`関数への直接実装＋メモリ上比較方式に
切り替えて検証し、その後の実書き込み・全105銘柄再パース結果と完全
一致することを確認。annual側は無変化（1,441ファイル横断比較で差分
0件）、report_consistency_check.py NG=0・WARN=78件（不変）、
pytest 497 passed/2 known failed確認。残タスクは新設アクセサ実装・
5本番消費者のnormalized/→data/切り替え。詳細はBACKLOG_DONE.md
「2026-08-05（完了）」参照。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（`[[SCHEMA-NORMALIZED-ISSUES-1]]`④SharesBasic概念
不一致の実害調査完了（読み取り専用）。normalized/側の「SharesBasic」
フィールドはリポジトリ全体で消費者ゼロの死んだフィールドと確認、
data/側の`shares_basic`は`reader.py::get_diluted_shares()`の
異常値フォールバックとしてのみ限定的に参照されると判明。結論として
④自体による実害はなし・normalized/→data/統合の障害にはならないと
確定し、`[[SCHEMA-NORMALIZED-ISSUES-1]]`④の優先度を中→低に格下げ。
副次発見として、フォールバックが現在実際に発火しているONDS・LOARの
2銘柄で、shares_basic自体も同じ桁の異常値を持ち救済不能な疑いが
判明したため`[[ONDS-LOAR-SHARES-SCALE-SUSPECT-1]]`として新規登録
（記録のみ、実装なし）。

最終更新: 2026-08-05（新DB構築プロジェクト フェーズ1 Step1: SEC EDGAR
統合、`[[SECDATA-STORAGE-FRAGMENTATION-1]]`対応の一環として
`common/sec_data/raw/`を削除した。全消費者洗い出し（Step1調査）で
`raw/{TICKER}_quarterly_raw.json`が`quarterly.py`の書き込み専用出力
であり、リポジトリ全体で読み込み側が一切存在しない実質デッドコードと
確認済み。削除前の最終確認（Step0）で`.github/workflows/
SEC_Data_Update.yml`に想定外の参照（`git add common/sec_data/raw/ ||
true`）を新規発見し、これも含めて削除する方針をユーザーに確認の上で
実施。`quarterly.py`の書込処理削除・既存105ファイル（約16MB）削除・
`update.py`のimport整理・`SEC_Data_Update.yml`の該当行削除・
`contracts.py`/`audit.py`のコメント整理を実施。全105銘柄フローズン
検証（`build_raw_table()`+`normalize()`再実行）でnormalized/出力に
`generated_at`タイムスタンプ以外の実質的な差分がないことを確認（検証用の
タイムスタンプ差分は復元しコミット対象から除外）。
`report_consistency_check.py --fail-on-ng`でNG=0（WARN=78件、既存と
不変）、pytest 497 passed/2 known failed（既知）を確認。残タスクは
normalized/→data/統合のみ（別途設計セッション）。「次セッションでの
着手順序」欄を更新。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（[[AVGO-2015-DATA-THIN-1]]原因調査完了（読み取り
専用）。SEC EDGAR一次情報の決算期比較（現行CIK・真の前身候補CIK
1441634はいずれも10月末〜11月初決算、`cik_history.json`登録済みの
旧CIK 1054374は12月31日決算）により、AVGOの旧CIK登録が無関係な買収先
企業（Broadcom Corporation、2016年にAvago Technologies社に買収され
Broadcomへ社名変更）を指している疑いが判明。2006-2014年の「AVGO」
年次データがAvago自身ではなくBroadcom Corpの実績を表している可能性が
あり、2015年欠落はこの誤りの副産物と確認。真の前身企業CIK 1441634
「Avago Technologies LTD」は2016-02-08にForm 15-12B提出で消滅して
おり`cik_history.json`に未登録のまま。実害は現時点でゼロと確認済み
（growth_sanity・roe_10yr_avgとも窓が届く範囲外、fixed_registry.json
はAVGO 2016/2017のみ登録済みで無関係）。原因確定により
`[[AVGO-2015-DATA-THIN-1]]`をクローズし、`[[AVGO-CIK-HISTORY-WRONG-
LEGACY-CIK-1]]`として新規登録（優先度：高、着手条件: 新DB構築フェーズ
1完了後または実害発生時まで保留）。対応方針3案（旧CIK差し替え・
現状維持＋警告・2006-2014年データ削除）を記録、実装は未実施。「次
セッションでの着手順序」欄を更新。コミット・push未実施
（ユーザー確認待ち）。

最終更新: 2026-08-05（[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]
Stage 3b実装完了。SCCO(2010-2019)のgross_profit、RDW(2020)・
ASTS(2020)のBS恒等式修正後の値（total_assets/total_liabilities/
stockholders_equity）を`fixed_by: manual_verification`で
`fixed_registry.json`へ登録した（3銘柄・計12エントリ）。

**登録前確認（SCCO）**: annual_2010.json〜annual_2019.jsonを実測し、
gross_profit値・revenue-cost_of_revenue逆算差分が前回のStage 3調査
時点から不変であることを確認。BACKLOG.md（未完了側）をgrepしたが
SCCOのgross_profit・当該年度に関するOPEN課題は見つからなかった
（唯一の関連言及は既にクローズ済みエントリ内の過去スナップショット
記述）。**新たな発見**: SCCO(2010)は`is_own_data=False`（同一accnの
2011年10-K比較列由来）であり、以前の報告「2010-2019は全年度is_own_
data=True」は不正確だったと判明。ただし`derived`キーはなし（直接タグ
値）であり、genuine定義差の対象母集団として妥当と判断し登録対象に
含めた。

**fields_snapshot特定（RDW/ASTS）**: 依頼は「一時的持分に対応する
実際のフィールド名」の特定を求めていたが、実ファイル確認の結果、
`bs_identity_violations_log.json`のextra_components（一時的持分の値）
は検証専用ロジックがraw XBRLから都度算出するのみで、annual_{year}.json
への書き戻しは一切行われない設計と確認した。したがってfields_snapshot
はStage 2のHEI/LRCX/TSLA/XOMと同じ`total_assets`/`total_liabilities`/
`stockholders_equity`の3項目とした。

**検証結果**: 全105銘柄フローズン再パースで新規12件を含め無変化
（`bs_identity_violations_log.json`10銘柄分の既知の非決定的キー順序
差分のみ発生、復元しコミット対象から除外）。CHECK-31試験発火:
SCCO(2015)を意図的に改変→NG-31検知→復元後NG=0に復帰を確認。
`report_consistency_check.py --fail-on-ng`でNG=0（WARN=78件、既存と
不変）。pytest 497 passed/2 known failed（既知）を確認。「次セッション
での着手順序」欄を更新。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（ASTS(2020) BS恒等式残差$150,596,928を解消。
Step 0でannual_2020.json実測により残差額が前回報告時点から不変と確認
した上で着手。Step 1の全105銘柄机上シミュレーションで、RDWと同じ
「フォールバック機構への追加」案を試したところ、ASTSでは既存の
MinorityInterestのcross-accn一致（$2,490,000）に本タグが後乗せされ
diff=-$2,490,000という不正確な合算（許容誤差内で見かけ上resolvedに
なるだけ）が生じることが判明。一方`_BS_IDENTITY_ALLOWLIST`への無条件
追加案はown-accn一次パスのみでdiff=0の厳密一致となることを確認し、
**RDWとは異なり主許可リストへの無条件追加を採用**
（`TemporaryEquityValueExcludingAdditionalPaidInCapital`は簿価系の
測定基準であり、RDW型のRedemptionValue〈測定基準が異なる開示専用
タグ〉とは性質が異なるため）。全105銘柄シミュレーションで他に影響
したのはFRSH(2020)のみ（解消済み年度に名目値$0.0001が追加一致するのみ、
実質影響なしと確認）。全105銘柄フローズン再パースでASTS/FRSH以外に
差分なし、`report_consistency_check.py`でASTS(2020)分のWARN-29解消・
全体NG=0（ASTS(2019)は別問題として存続）、pytest 497 passed/2 known
failed（既知）を確認。
`[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]`の「②許可リスト拡張で対応
可能」2件（RDW/ASTS）が両方解消。ASTS(2020)のTA/TL/SE等は今後
fixed_registry.json Stage 3登録候補になりうる旨を`[[SEC-DATA-REDESIGN-
OPERATIONAL-POLICY-1]]`へ申し送り（今回は未登録）。「次セッションでの
着手順序」欄を更新。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（RDW(2020) BS恒等式残差$120,314,578を解消。
`_BS_IDENTITY_FALLBACK_ONLY_TAG`を複数タグ対応（`_BS_IDENTITY_
FALLBACK_ONLY_TAGS`）へ拡張し、`RedeemableNoncontrollingInterest
EquityCommonRedemptionValue`を追加（`_BS_IDENTITY_ALLOWLIST`への
無条件追加ではなく、HEI型と同じ安全側のフォールバック機構を採用）。
Step 1で全105銘柄・全既知違反年度の机上シミュレーションを実施し、
無条件追加案・フォールバック追加案の両方でRDW(2020)のみが解消し他104
銘柄・RDW自身の他年度（2019/2021含む）に影響がないことを確認してから
実装。全105銘柄フローズン再パースでRDW(2020)以外に差分なし、
`report_consistency_check.py`でRDW単体WARN=0・全体NG=0、pytest
497 passed/2 known failed（既知）を確認。
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]の「②許可リスト拡張で対応可能」
はASTS(2020)のみ残存。RDW(2020)のTA/TL/SE等は今後fixed_registry.json
Stage 3登録候補になりうる旨を申し送り（今回は未登録）。「次セッション
での着手順序」欄を更新。コミット・push未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]
Stage 3a実装完了。Stage 3準備調査（BACKLOG_DONE.md各エントリの訂正・
新規登録2件）で特定した対象年度に基づき、MO(2016-2025)・PM(2016-2017)の
gross_profit、LLY(2007-2025)のcapital_expenditure・free_cash_flow・
fcf_method・finance_lease_payments_appliedの計3銘柄・31銘柄×年度
エントリを`fixed_by: manual_verification`で`fixed_registry.json`へ
登録した。

MO/PMは10-K原本のExciseAndSalesTaxesタグ突合によるgenuine業界定義差
確認（Stage 2以前のBACKLOG_DONE.md記載）＋Stage 3調査での対象年度実測を
根拠とする。PMは従来「10年連続」との誤認があったが2016-2017の2年度のみが
対象と訂正済み。LLYはタグフォールバック選定ロジック転換
（コミット`14862976f`）のgit diff直接確認を根拠とし、従来「2023-2025のみ」
という想定を2007-2025全19年度に訂正済み。SCCO(2010-2019)は今回のStage 3a
の対象外（別途対応）。

**検証結果**: 全105銘柄フローズン再パースで新規31件を含め無変化
（`bs_identity_violations_log.json`10銘柄分の既知の非決定的キー順序
差分〈[[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]〉のみ発生、復元し
コミット対象から除外）。CHECK-31試験発火: LLY(2023)を意図的に改変→NG-31
検知→復元後NG=0に復帰を確認。`report_consistency_check.py --fail-on-ng`
でNG=0（WARN=79件、既存と同水準）。pytest 497 passed/2 known failed
（既知の[[TEST-STALE-IV-1]] MSFT/NVDA、新規回帰なし）。

**残タスク**: SCCO(2010-2019)のfixed_registry登録（今回スコープ外）・
RDW(2020)の許可リスト拡張実装・MRVL/AVGO/DELL旧CIK分の個別確認・
AVGO(2015)原因調査・BBAI/RKLB/SOFI/VRT/ONDSグループの検討。「次セッション
での着手順序」欄を更新。コミット未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]
Stage 2実装完了。taxonomy属性①〜⑧該当58銘柄のうち、過去の個別バグ
調査（BACKLOG_DONE.md）とSEC EDGAR一次情報照合（companyconcept API
直接照合）の両方で正しさが確定済みの12銘柄・17銘柄×年度エントリを
`fixed_by: manual_verification`で`fixed_registry.json`へ登録した:
HEI(2020)/LRCX(2012)/TSLA(2018)/XOM(2023)（会計恒等式TA=TL+SE全タグ
網羅確認）、AVGO(2016 revenue・net_income／2017 revenue・
operating_income、SEC EDGAR companyconcept API accn
0001730168-18-000084と完全一致確認）、RCAT(2024
stock_based_compensation)、ELF(2015/2016、10-K原本Selected Financial
Data表と一致確認)、FICO(2019/2020)・CPRT(2019/2020)・LITE(2019)の
revenue（365日正規年次値へのフローズン入力比較検証）、GOOGL(2012/2013、
revenue/operating_income/research_and_development/selling_and_
marketing/gross_profit、SEC EDGAR accn 0001288776-15-000008と完全
一致確認。selling_and_marketingはGOOGL固有のMarketingAndAdvertising
Expenseタグ規約との整合性も確認）、SPIR(2025 net_income・
operating_cash_flow、10-K MD&A一次情報と一致確認)。

**登録前検証で2件を対象外に確定（判定: 対応不要・既に是正済みのため
凍結対象なし）**: VRT(2016)/net_income・SPIR(2020)/long_term_debtは、
候補リスト作成時点のBACKLOG_DONE.md記述（前者は
`[[PERIOD-LENGTH-VALIDATION-GAP-1]]`実装時点、後者は
`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`登録時点の記述）を根拠にしていたが、
本Stage 2実装の登録前検証でannual_{year}.jsonの実ファイルを直接確認した
ところ、**現在は対象フィールド自体が存在しない**と判明した:
- **VRT(2016)/net_income**: annual_2016.jsonの`pl`セクションが完全に空
  （`{}`）。VRT(2016)はSPACシェル期（Vertivと合併前のGS Acquisition
  Holdings Corp）で、PERIOD-LENGTH-VALIDATION-GAP-1完了時点では値が
  存在した可能性が高いが、後続の`[[SPAC-STUB-PERIOD-VERIFICATION-1]]`
  調査で「stockholders_equity/operating_cash_flowのみ残存」と再確定され、
  その過程でPL系フィールドがNone化・削除されたとみられる（両タスクの
  完了日はいずれも2026-08-02で近接しており、実行順序の記録は本セッション
  時点では追跡できていない）。
- **SPIR(2020)/long_term_debt**: annual_2020.jsonの`bs`セクションに
  キー自体が存在しない。`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`段階2
  （2026-08-01）で該当値$26,645,000が誤った値としてNone化済みであり、
  そもそも凍結すべき正しい値が存在しない。

いずれも**Stage 3（保留・要追加調査）ではなく、この時点で「対応不要」
として判定完了**する。もし将来これらのフィールドに値が再度現れた場合
（例: 候補タグ拡充によるVRT(2016)のPL復旧、RDW(2020)と同型の許可リスト
拡張がSPIR(2020)にも適用された場合等）、その時点で改めてfixed_registry
登録の要否を検討する。

**教訓**: BACKLOG_DONE.mdの記述はその投稿時点のスナップショットであり、
同一領域で後続の別タスク（本件はいずれも同日2026-08-01/02の別エントリ）
が実行されると記述と実データが乖離しうる。fixed_registry登録のような
「値そのものを対象にした」作業では、BACKLOG_DONE.mdの記述を根拠として
そのまま信用せず、登録直前に必ず実ファイル（annual_{year}.json）で
対象フィールドの現存を確認する工程を欠かせない。一般化の要否（
`MIGRATION_CHECKLIST.md`または`EXTRACTION_DESIGN_PRINCIPLES.md`への
反映）は次回セッション終了時のブラッシュアップで検討する（今回は
記録のみ）。

**検証結果**: 全105銘柄フローズン再パースで新規21件を含め無変化
（`bs_identity_violations_log.json`9銘柄分の非決定的キー順序差分〈既知の
[[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]〉のみ発生、復元しコミット
対象から除外）。CHECK-31試験発火: RCAT(2024)を意図的に改変→NG-31検知
→復元後NG=0に復帰を確認。`report_consistency_check.py --fail-on-ng`で
NG=0（WARN=79件、既存と同水準）。pytest 497 passed/2 known failed
（既知の[[TEST-STALE-IV-1]] MSFT/NVDA、新規回帰なし）。

**残タスク: Stage 3**（対象年度・フィールドの追加特定が必要な保留分）:
RDW(2020)〈[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]で別途未解決の残差
$120,314,578が判明、要RedeemableNoncontrollingInterestEquityCommon
RedemptionValue加算〉、MO/PM/SCCO〈gross_profit genuine定義差は確定済み
だが対象年度リストの明示が必要〉、MRVL/AVGO/DELL旧CIK拡張分（MRVL
2007-2018・AVGO 2006-2014・DELL 2007-2013、フィールド別の詳細特定が
必要）、LLY（capital_expenditureの正確な対象年度特定）、BBAI/RKLB/SOFI/
VRT/ONDS（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1で解消済みだが
None化されたBSフィールド名の特定が必要）。「次セッションでの着手順序」欄
を更新。コミット未実施（ユーザー確認待ち）。

最終更新: 2026-08-05（[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]
Stage 1実装完了。fixed_registry.jsonフィックス機構を実データで実測・
実登録した。taxonomy属性①〜⑧非該当銘柄を実測した結果47銘柄（属性
該当58銘柄、前回見積「約55銘柄」から上方修正）、既存チェックゲート
（registration_validator.py・report_consistency_check.py CHECK-1〜29・
revenue_tag_conflict_check.py）全通過の絞り込みを経て**Stage 1最終候補
26銘柄・372銘柄×年度エントリ**を確定・実登録した（revenue_tag_
conflict_check.pyのD&A/S&M系警告は`SEC_DATA_BUG_TAXONOMY.md` #19の
既知誤検知パターンと判断し除外対象から除外、TDYは真のrevenue系競合
`[[REVENUE-TAG-PRIORITY-FRAGILE-1]]`のためStage1から除外）。
`parser.py`（`_apply_fixed_registry_freeze()`、差分適用方式）・
`utils.py`（`compute_snapshot_hash()`）・`report_consistency_check.py`
（CHECK-31/WARN-31、NG化）を実装し、全105銘柄再パースでフィックス対象
372エントリ含め無変化を確認、CHECK-31の発火・復元も確認、pytest
497 passed/2 known failed（既知）、NG=0を確認。機能コミット
`7d7c63faf`。pushは保留、コミットのみ。Stage 2〜3（属性該当58銘柄の
段階的フィックス）が残タスク。「次セッションでの着手順序」欄を更新）

最終更新: 2026-08-03（[[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-
MISSELECT-1]]の全105銘柄横断スキャン結果を反映（チャット記録、読み取り
のみ）。不一致は1249年度中13件（1.04%）のみと判明。真のバグは
CRM(2011)・VRT(2017)の2件、CWAN(2023)は構造的に必然（cross-accn、
値は正しい可能性が高い）、9件（ELF/LITE/QBTS/TSLA/BKNG2009/HON/
V2008/DOCN/LYFT）はメタデータのみ不一致で実害なし、CAKE(2009)・
LITE(2014)は別種の異常（total_liabilities欠損、本バグとは無関係）。
根本原因を`_collect_own_data_instant()`のフィールド独立抽出設計と
`_resolve_bs_entity_mixing()`の「本人データaccnが単一」前提の限界と
特定（EXTRACTION_DESIGN_PRINCIPLES.md原則2の新実例）。実害確認:
CRM(2011)は現在の10年ROEトレイリング窓外のため実害なし、VRT(2017)は
窓内のため現在進行形の実害可能性あり（winsorize仕様により影響は限定的
と推測、実測は未実施）。対応方針2案（VRT型・CRM型）を記録し、VRT型
から着手する方針を確定。登録・更新のみ、実装は未着手。

最終更新: 2026-08-03（[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]残り13件の
個別調査結果を反映（チャット記録、読み取りのみ）。①genuine（対応不要）
2件（BKNG2011/2012、Redeemable NCIがFairValue基準のみで簿価タグが
存在しないため既存の許可リスト設計方針と整合的に対応不要と確定）・
②許可リスト拡張で対応可能2件（ASTS2020のTemporaryEquityValue
ExcludingAdditionalPaidInCapital加算・RDW2020のRedeemableNoncontrolling
InterestEquityCommonRedemptionValue、HEI型フォールバックと同型の別タグ名
パターン）・③要さらなる確認7件（PLTR2019・CART2023-2025・V2008・
CELH2025・ASTS2019）に分類。調査の過程でCRM(2011)・VRT(2017)の2件が
CHECK29の対象外（NCI/一時的持分タグ不足ではなく、stockholders_equity
抽出自体が別年度・別filingの無関係な値を誤って採用している独立した
parser.pyバグ）と判明し、[[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-
MISSELECT-1]]（優先度：高、新規）として分離登録。「次セッションでの
着手順序」欄を更新。登録・更新のみ、実装は未着手。

最終更新: 2026-08-03（BACKLOG.md統合作業。同一種類の作業をまとめられる
3グループを統合（実装・修正は行わず記録整理のみ）。①normalized/スキーマ
問題群6件（SCHEMA-STDEBT-COVERAGE-GAP-1・SCHEMA-SM-SGA-CONFLATION-1・
SCHEMA-LTDEBT-DOUBLECOUNT-RISK-1・SCHEMA-SHARESBASIC-CONCEPT-MISMATCH-1・
SCHEMA-NORMALIZED-ANNUAL-NAMING-MISMATCH-1・SCHEMA-DA-FALLBACK-MISSING-1）
を`[[SCHEMA-NORMALIZED-ISSUES-1]]`へ統合。②不要ファイル判定待ち4件
（PHASE1-SCAN-CLEANUP-1・BACKFILL-HISTORY-CLEANUP-1・QUALITY-CHECKER-
CLEANUP-1・REPORT-TXT-PARSER-CLEANUP-1）を`[[DEAD-CODE-AUDIT-BATCH-1]]`
へ統合（STALE-SUBPORT-CLEANUP-1は判定基準がリポジトリ外の別システム
〈AutoTrade〉の参照確認を要し、他4件の「grep確認→未使用なら削除」という
共通基準と異なるため統合対象から除外し、既存エントリのまま残置）。
③銘柄リスト重複読み込み3件（SYSHEALTH-CIK-DEDUP-1・TAIL-CIK-LOOKUP-
DEDUP-1・TICKER-SOURCE-CONFIG-DUP-1）を`[[TICKER-LOADING-
UNIFICATION-1]]`へ統合。いずれも旧ID参照を「(旧XXX)」形式で各箇条書きに
残置し、`SEC_EDGAR_LAYER_DESIGN.md`・`layer3_builder.py`等の外部からの
旧ID言及の追跡可能性を維持。DESIGN-8の既知のID重複（8-3/8-4が同一
`[DESIGN-8]`タグを共有）も確認し、`[DESIGN-8-3]`/`[DESIGN-8-4]`へ表記
訂正（他ファイルからの`[[DESIGN-8]]`参照が皆無であることを確認済みの
ため実質的な参照断絶リスクなし）。BACKLOG_DONE.mdの8-1/8-2/8-5/8-6
（完了済み）も同型のID共有パターンを持つが、今回のスコープ外のため
未対応のまま。コミットのみ、pushは保留。

最終更新: 2026-08-03（[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]実装
完了。CHECK29の本人データ〈own-accn〉限定照合に、cross-accnフォール
バック（同一end_dateの他filingへ探索範囲を拡張）を実装。M&A・組織再編
直後、一時的持分が当該年度自身の10-Kには存在せず後続filingの比較列
としてのみ開示されるケース（COHR2022/2023・CRWV2024・VRT2018）を解消。
実装過程の最初の版で、既存の正しい解消結果を壊す回帰5件（SOUN2021・
PM2010/2011・TSLA2020/2021・HEI2014・FCX2015、いずれも「別タグ族での
同額重複計上」または「own-accnのみで既に完成していた解への不要な追加」
が原因）を検知し、コミット前に復元。2段階ガード
（①ベースゲート: own-accnのみで恒等式が厳密に一致する場合はフォール
バック自体をスキップ、②重複値ガード: 候補値が既にmatched済みの値と
同額の場合は不採用）を再設計し、全105銘柄・全156エントリの網羅的な
before/after比較で回帰5件の再発防止・意図した4件の解消・TSLA(2016)の
精度改善（1件、既存判定は不変）を確認してからコミット。WARN-29は
17件/11銘柄→13件/9銘柄に減少。annual_YYYY.json等の実データは無変更
（検知専用ロジックのため）。pytest 497 passed/2 known failed（既知・
無関係）。機能コミット`b63be0026`・データ再生成コミット`05e7f853d`。
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]の残件を15件→13件に更新。
「次セッションでの着手順序」欄を更新。pushは保留、コミットのみ。

最終更新: 2026-08-03（[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]の長期的構造
対応（パイプライン統合）の設計調査結果を反映（チャット記録、読み取り
のみ）。当初「parser.py⇔layer3_builder.pyの2パイプライン問題」という
認識を訂正し、`update.py`内で3つの独立生成パス（①parser.py→
annual_*.json、②quarterly.py→normalizer.py→normalized/*.json、
③layer3_builder.py→ttm_calculator.py→ttm/*.json）が並存する構造であり、
SEC_EDGAR_LAYER_DESIGN.mdが既に「3スキーマ併存」として認識済みの既知
課題の一部だったと確定。重複ロジック棚卸しの結果、parser.py側の安全
ロジックの大半（BS系バックフィル等）はTTM出力対象外フィールドで移植
不要と判明し、真に問題になりうるスコープは「FLOW型フィールドの本人
データ優先判定」のみに縮小。統合案A（完全統合・新DB構築フェーズ相当）・
案B（部分統合・個別バグ修正1〜2件相当）・案C（運用チェック継続）を
再評価し、実害ゼロ確定・スコープ限定・新DB構築フェーズD以降の射程・
既存の個別重複許容先例を根拠に案C（運用チェック継続、統合作業は
着手しない）を推奨として確定。着手条件を「案Bのトリガー（TTM anchor
範囲内×FLOW型フィールドの実害発生）」「案A/Bのトリガー（新DB構築
フェーズD着手時）」の2条件保留に更新。登録・更新のみ、実装は未着手。

最終更新: 2026-08-02（セッション終了処理。BACKLOG.md/BACKLOG_DONE.mdの
クロスリファレンス整合性を確認（本セッションでクローズした7件
〈[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]・[[GOOGL-FACT-
OVERRIDE-SEQUENCING-BUG-1]]・[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]・
[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]・[[TTM-CALC-QUARTER-CONTIGUITY-
UNCHECKED-1]]・[[KULR-CAPEX-TTM-STUB-ENTRY-CONTAMINATION-1]]〉が
BACKLOG.mdに残存していないこと、双方向の[[...]]参照が機能していることを
確認済み。DESIGN-8・UI-DISCOVER-1のID重複は本セッション以前からの既知の
構造的経緯のため今回は対応せず記録のみ）。作業ツリークリーン確認済み。
「次セッションでの着手順序」欄を最終整理（[[TTM-DATA-DRIFT-BEHIND-
PIPELINE-1]]を①に、以降指定順で再構成、[[XBRL-UNIT-SCALE-MISMATCH-
DETECTION-1]]はリストから除外）。PROJECT_STATUS.mdのcommon/sec_data/
統合フェーズ1備考欄・更新日も、セッション最終盤の構造的発見
（layer3_builder.pyとparser.pyの独立パイプライン問題）を反映して更新。
登録・整理のみで実装は未着手）。

最終更新: 2026-08-02（[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]の影響実測
結果を反映（チャット記録、読み取りのみ）。7件の既知修正
（[[PERIOD-LENGTH-VALIDATION-GAP-1]]・[[SPAC-SHELL-BS-ENTITY-
MIXING-1]]・[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]・
[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・[[GOOGL-FACT-OVERRIDE-
SEQUENCING-BUG-1]]・[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]・
[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]）について、TANUKI VALUATION・
STONKS SILOいずれも現在進行形の実害はゼロと確定。BS項目・shares系は
TTM出力（FLOW_FIELDS）に構造的に含まれず消費経路もannual_*.json直接
参照のため無関係、その他は対象年度が現在のTTM anchor範囲（2021〜2022年
始まり）の外のため無関係、STONKS SILOはTTM/layer3を一切参照しない独立
パイプラインのため無関係、と確認。ただし2つの独立パイプラインが同期
しない構造的脆弱性自体は温存されているため、優先度を「高」→「中」に
引き下げつつエントリは残置。短期的運用対応・長期的構造対応の2案を記録。
「次セッションでの着手順序」欄を更新。登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]の内容を確定
（チャット記録、読み取りのみ）。GitHub Actions APIでワークフロー実行
履歴を確認した結果、`SEC Data Update`ワークフロー自体は正常稼働中
（毎週日曜success、無効化なし）で、単なる週次発火タイミングの問題と
判明。一方、より深刻な構造的発見: `common/sec_data/ttm/`を生成する
`layer3_builder.py`は`parser.py`（annual_YYYY.json生成）とは完全に
独立した別実装のパイプラインであり、`fact_overrides.json`も読み込まず
`_resolve_bs_entity_mixing()`等annual側の主要ロジックも実装されていない
ことを確認。結果、本セッションの修正（[[PERIOD-LENGTH-VALIDATION-
GAP-1]]・[[SPAC-SHELL-BS-ENTITY-MIXING-1]]・[[TOTAL-LIABILITIES-
FALLBACK-TAG-DESIGN-FLAW-1]]・[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・
[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]・[[COHR-SHARES-DILUTED-UNIT-
SCALE-BUG-1]]・[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]）はワークフローが
正常実行されてもTTM系列には反映されない（唯一の例外は
[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]、ttm_calculator.py自体への
実装のため次回実行で全105銘柄に自動反映）。対応方針を確定: まずTANUKI
VALUATION・STONKS SILOの実消費への影響を実測確認してから、大規模な
layer3_builder.pyへの個別移植の要否・優先度を判断する。「次セッション
での着手順序」欄を更新。登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]を新規登録
（優先度：高）。[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]実装検証時に
発見した「common/sec_data/ttm/配下が2026-07-26生成のまま、以降の
layer3_builder.py/q4_implied.py〈2026-07-30〉・parser.py〈2026-08-02〉
側のパイプライン修正に追従せず陳腐化している」という事象について、
既存BACKLOG.md/BACKLOG_DONE.mdに独立登録がないことをgrepで確認した
うえで新規登録した。PEP実測（SG&A約9.5%差）・`.github/workflows/
SEC_Data_Update.yml`（毎週日曜自動実行の既存ワークフローの存在、なぜ
2026-07-26以降ttm/が更新されていないかは未確認）を記載。対応方針は
未定、まず陳腐化の実際の範囲（何銘柄・何フィールド）とワークフロー
実行履歴の確認調査が必要。「次セッションでの着手順序」欄を更新。登録
のみ、実装は未着手）。

最終更新: 2026-08-02（[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]実装
完了。`ttm_calculator.py`に`_last4_is_contiguous()`（合計スパン305-425日・
隣接ギャップ±10日）を新設し`calc_ttm_series()`のlast4選定直後に挿入
（機能コミット`e2892a91f`）。実装中に、eps_basic/eps_dilutedを対象外
とする除外を実装し忘れ99/105銘柄が誤って影響を受ける不具合を発見し
即座に是正（`CONTIGUITY_CHECK_EXEMPT_FIELDS`追加）。該当18銘柄のTTM
系列を再生成（データコミット`426b4fa2f`、対象外の87銘柄は無変化を
確認の上で意図的に据え置き）。`pipeline.py`試験実行によりRCAT・KULRの
IV影響を実測しΔIV=$0を確定（`FCF外れ値`検知時の代替推定オーバーライドが
fcf_avgの値によらず同一の理論株価を出力するため、当初見立てていた
「約20%改善がIVに反映される」は誤りと訂正）。FROGはTTM系列を維持し
投資適格性の結論に変化なし。report_consistency_check.py NG=0・
pytest 519 passed/2 known failedを確認。[[TTM-CALC-QUARTER-CONTIGUITY-
UNCHECKED-1]]・[[KULR-CAPEX-TTM-STUB-ENTRY-CONTAMINATION-1]]をいずれも
BACKLOG_DONE.mdへ移動。「次セッションでの着手順序」欄を更新。pushは
保留、コミットのみ）。

最終更新: 2026-08-02（[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]の実装前
最終シミュレーション完了（チャット記録、読み取り・オフラインシミュレー
ションのみ）。重要な設計上の発見: 「不完全な四半期の代わりに古い代替
4四半期を探索する」設計は、KULRで試験実装した結果、正規四半期を巻き
添えで飛ばし約6ヶ月古いデータを現在時点のものとして無自覚に混入させる
危険な挙動が判明したため不採用とし、単純に`quarters_used=0`とする保守的
設計を採用確定。該当18銘柄中FCF自体に変化が生じるのはRCAT・KULR・FROGの
3銘柄のみ、他87銘柄・PEP等の正当ケースで新規誤検知なしを最終確認。
重要な訂正: KULR・RCATともにTTM系列の完全点数不足で年次実績への完全
フォールバックが発生することが判明し、KULRのfcf_avgは約20%改善
（前回試算2.7%より大幅に大きい）・RCATは約59%改善（既報告の34〜55%
過小評価の枠組みより大きい変化、ただしΔIV=$0の結論は別経路のオーバー
ライドにより引き続き有効と推定）。実装設計を確定（calc_ttm_series()内
last4選定直後に連続性チェックを挿入、既存のTTM-QUARTERS-CHECK-1と自然に
統合）。[[KULR-CAPEX-TTM-STUB-ENTRY-CONTAMINATION-1]]は本実装で自動解消
される旨を追記。「次セッションでの着手順序」欄を更新。登録・更新のみ、
実装は未着手）。

最終更新: 2026-08-02（[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]の105
銘柄横断スキャン完了（チャット記録、読み取りのみ）。eps_basic/eps_diluted
は既知・実害なしの仕様のため対象外と確定。除外後18銘柄が該当し、①RCAT型
（標準タグの一時的空白、既報告・ΔIV=$0で確定済み）②タグ切り替え・段階的
移行型（5銘柄、FCF中核フィールド非該当）③本人データ側の異常エントリ型
（新規発見、KULR/FROG）の3タイプに分類。KULRは開始日欠落の異常エントリ
（$2,000,000）がcapital_expenditureに混入し、2024年度で約10.8倍・2023
年度で約30%過大、fcf_avgが約2.7%変化する現在進行形の実害を確認し
[[KULR-CAPEX-TTM-STUB-ENTRY-CONTAMINATION-1]]として新規登録（優先度：
高）。FROGは同型だが影響僅少。対応方針の実現可能性を確認: 「合計スパン
305〜425日」「隣接四半期間ギャップ±10日以内」の統一チェックで3タイプ
全てを検知できることを確認、個々の四半期長は判定基準に含めない（PEP等
の正当な決算暦特性を誤検知しないため）。実装前には全母集団シミュレー
ションが必要。「次セッションでの着手順序」欄を更新。登録・更新のみ、
実装は未着手）。

最終更新: 2026-08-02（[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]実装完了。
`fact_overrides.json`にCOHR(2009-2011)のshares_diluted/shares_basic
（単位スケール補正、値は事前確定済み）を追加（機能コミット`82e25d92d`）。
GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1で確立済みの`_apply_fact_overrides()`
がそのまま機能し、コード変更は不要と確認。COHR再生成（データコミット
`3896f7393`）でshares_diluted/basicを3年度とも是正、net_income/eps系は
無変化、NI≈EPS×Sharesの恒等式が1%未満の誤差で成立するようになったことを
確認（修正前は約1000倍の乖離）。105銘柄フローズン入力比較でCOHR以外は
0件差分、report_consistency_check.py NG=0・WARN 81件（変化なし）、
pytest 519 passed/2 known failed（既知・無関係）を確認。TANUKI VALUATION
（get_diluted_shares()は直近1年度のみ参照）・STONKS SILO（COHRは
stonks_silo=falseで追跡対象外）いずれも影響なしと確定。同エントリを
BACKLOG_DONE.mdへ移動。「次セッションでの着手順序」欄を更新。pushは
保留、コミットのみ）。

最終更新: 2026-08-02（[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]の実装前
最終確認（チャット記録、読み取り・オフラインシミュレーションのみ）完了。
既存の恒等式ベース安全網（`_backfill_total_liabilities_via_identity()`・
[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]）との相互作用リスクは
なし（BS項目とshares項目でフィールド集合が重ならず構造的に相互作用
経路が存在しない）と確認、前回懸念したWMT(2014)型のすり抜けもガード
条件により正しく除外されることを確認。ガード適用後の全母集団シミュ
レーションで該当・変化するのはCOHR(2010)のshares_diluted/basicの2
フィールドのみと最終確定。実装方針を確定: [[COHR-SHARES-DILUTED-
UNIT-SCALE-BUG-1]]の`fact_overrides.json`個別上書き（3年度とも1回で
解決）を実装対象とし、tie-break変更（ソースコード変更）は当面見送る
（2010年度1件しか解決せずfact_overrides側で重複解決される・現時点で
COHR以外に該当する実ケースがゼロと確定しコストに見合う価値が現状ない
ため。ガード条件の設計自体は破棄せず将来の予防的対応として保留）。
着手条件を更新。登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（セッション終了処理。BACKLOG.md/BACKLOG_DONE.mdの
クロスリファレンス整合性を確認（本セッションでクローズした5件
〈[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]・[[GOOGL-FACT-
OVERRIDE-SEQUENCING-BUG-1]]・[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]〉が
BACKLOG.mdに残存していないこと、双方向の[[...]]参照が機能していることを
確認済み。DESIGN-8・UI-DISCOVER-1のID重複はいずれも本セッション以前から
存在する既知の構造的経緯（DESIGN-8はサブタスク8-1〜8-6の共有ベースID、
UI-DISCOVER-1は同一IDの別タスクへの再利用）であり、本セッションの作業
とは無関係のため今回は対応せず記録のみ）。作業ツリークリーン確認済み。
「次セッションでの着手順序」欄を最終整理（[[XBRL-UNIT-SCALE-MISMATCH-
DETECTION-1]]を①に、[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]は密結合の
ため①内に統合表示）。PROJECT_STATUS.mdのcommon/sec_data/統合フェーズ1
備考欄・更新日も本セッション後半の完了項目を反映して更新。登録・整理の
みで実装は未着手）。

最終更新: 2026-08-02（[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]の全母集団
シミュレーション（チャット記録、読み取り・オフラインシミュレーションの
み）の結果、当初提起した「tie-break条件を新しいfiling優先に単純変更
する」という方針は不採用と確定。31銘柄・124件で値が変化し、確実な改善は
COHRの2件のみで、残り122件は改悪（VZ(2008)純利益が黒字$6,428M→赤字
-$2,193Mに反転等）・改悪疑い（SOUN/KULRのSPAC実体混同、HON/FCX/HEIの
restatement・株式分割調整）が大半。WMT(2014)では既存の恒等式ベース
安全網が偶発的にすり抜け[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-
FLAW-1]]型のバグを別経路で復活させかねない相互作用リスクも発見。
「同符号かつ比が10のべき乗値」というガード条件を適用すると124件中
COHRの2件のみが該当することを確認し、ガード条件付き介入として
[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]に統合・実装方針を追記。
[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]は「解消・統合」として
BACKLOG_DONE.mdへ移動。「次セッションでの着手順序」欄を更新。登録・
統合のみ、実装は未着手）。

最終更新: 2026-08-02（[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]の対応方針を
確定（チャット記録、読み取り・オフラインシミュレーションのみ）。COHR個別の
是正は`fact_overrides.json`個別上書き（GOOGLと同型）に確定、値は2009年度
60,164,000/59,334,000・2010年度61,504,000/60,304,000・2011年度
63,612,000/62,211,000（shares_diluted/basic）。「後続filing優先」への
一般設計変更は不採用（2011年度は本人データ優先ロジックが他銘柄で正しく
機能しており巻き添えリスク大、2009年度はそもそも後続filingに正しい値が
存在せず解決しない）。調査過程で2件を新規分離登録: 本人データ不在時に
複数比較年度再掲が競合すると最も古いfilingが勝つ未文書化tie-break欠陥
[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]（優先度：中〜高、COHR2010で実証）、
同一タグ・同一期間の値が複数filing間で10のべき乗単位（1000倍等）で乖離
する場合を検知する汎用チェック提案[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]
（優先度：中、105銘柄試験適用で18銘柄・126件を検出）。「次セッションでの
着手順序」欄を更新。登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]実装完了。
影響範囲確認（チャット記録、読み取り・オフラインシミュレーションのみ）で
fact_overrides.json対象がGOOGL(2012/2013)限定であること、逆算バックフィル
との重複入力がrevenueのみ（→gross_profit逆算にのみ影響）であることを確認
した上で、案A（`_apply_fact_overrides()`を全逆算バックフィルより前に移動）
を採用して実装（機能コミット`ba8628198`）。extracted[field]["annual"]
[year]構造への書き込みに作り直し、`_parse_raw_data()`内で抽出直後・
`_backfill_total_liabilities_via_identity()`/`_backfill_gross_profit_
from_revenue_cogs()`より前で実行するよう変更。GOOGL再生成（データコミット
`dd6fba1a1`）でgross_profitを是正（2012: $32,999M→$28,863M、2013:
$37,832M→$33,526M）。105銘柄フローズン入力比較でGOOGL(2012/2013)以外は
0件差分・全19年次/51四半期も他の変化なしを確認。report_consistency_
check.py NG=0・WARN 81件（変化なし）、pytest 519 passed/2 known failed
（MSFT/NVDA、既知・無関係）を確認。TANUKI VALUATIONはgross_profitを参照
しておらずSTONKS SILOの追跡対象にもGOOGLは含まれないため影響なしと確定。
同エントリをBACKLOG_DONE.mdへ移動。「次セッションでの着手順序」欄を更新。
pushは保留、コミットのみ）。

最終更新: 2026-08-02（[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]
の残る3種（GP≠Revenue−COGS・OI>GP・NI≠EPS×Shares）の分類調査結果
（チャット記録、読み取りのみ）を反映し、同エントリを「分類調査完了・
後継タスクへ引き継ぎ」としてBACKLOG_DONE.mdへ移動しクローズ。GOOGL
(2012/2013)のGP≠Revenue−COGSは`fact_overrides.json`によるrevenue手動
補正が`_backfill_gross_profit_from_revenue_cogs()`より後段で実行される
シーケンシングバグと確定し[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]
（優先度：中〜高）として新規登録。LMT(18/19年度)のOI>GPは同一accn・
非derivedの安定パターンから①genuine（設計スコープ外、対応不要）と確定。
COHR(2009-2011)のNI≠EPS×Sharesは、COHR自身のFY2011 10-Kが
shares_dilutedを実際の1/1000でタグ付けしていた本人データ側の単位
スケール申告誤りと確定し[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]
（優先度：中）として新規登録。「次セッションでの着手順序」欄を更新。
登録・クローズのみ、実装は未着手）。

最終更新: 2026-08-02（[[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]を
新規登録（優先度：低）。CHECK29のHEI・ONDS実装検証時、PM銘柄の
`bs_identity_violations_log.json`でキー順序のみが実行のたびに非決定的に
変化する現象を発見（Python `frozenset`のハッシュランダム化が原因と推定、
値・resolved状態は完全に同一で実害なし）。登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]のHEI・
ONDS型を実装完了。CHECK29の許可リストに`TemporaryEquityRedemption
Value`（CarryingAmount系タグ不在時のフォールバック限定）・
`RedeemableNoncontrollingInterestEquityCarryingAmount`のSUPERSEDES
ルールを追加（機能コミット`a910afef2`）。全105銘柄で再検証し156件中
133件→139件が解消（HEI×5・ONDS×1）、副次的にFCX(2013)も改善、他99
銘柄・既存133件・COHR型2件・残り15件のresolved状態は維持を確認。
annual_YYYY.json等は無変更、pytest 497 passed/2 known failed、
WARN 83→81件（-2）を確認。「次セッションでの着手順序」欄を更新。
BACKLOG更新コミットは機能コミットとは別）。

最終更新: 2026-08-02（[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]の個別調査
（COHR・HEI・ONDS優先、チャット記録、読み取りのみ）完了。3件とも
①genuineと確定（②タグ選定バグに分類されるものはなし）。COHR(2022/2023)
はCHECK29の「本人データ限定」照合という設計方針そのものが原因で検知
不可能な構造的限界と判明し[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-
EQUITY-1]]として別スコープで新規登録（優先度：中）。HEI(2009-2013)は
TemporaryEquityRedemptionValueをCarryingAmount系タグ不在時のフォール
バックとして許可リストに追加すれば対応可能と判明。ONDS(2023)は
CHECK29自体のSUPERSEDESルール不備（自己申告）と判明、既存ルールと
同型の拡張で対応可能。残る20件（PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/
VRT/RDW）は未着手のまま。「次セッションでの着手順序」欄を更新。調査・
登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]
実装完了。会計恒等式TA=TL+SE(+NCI+一時的持分)検証をOR条件フォールバック
方式（許可リスト方式のタグ選定）でparser.py・report_consistency_
check.py（CHECK-29/WARN-29）に実装（機能コミット`bd91000f0`）。全105銘柄
で検証し156件中133件が拡張形で解消・23件が未解消（事前シミュレーションと
完全一致）、既存1,085件への新規誤検知なし、annual_YYYY.json等の既存
データ値は無変更（新規bs_identity_violations_log.json 105件のみ追加）、
pytest 497 passed/2 known failed、WARN 70→83件（純増13件、全てWARN-29）を
確認。同エントリをBACKLOG_DONE.mdへ移動し、[[CHECK29-UNRESOLVED-23-MIXED-
CAUSES-1]]（着手条件充足）・[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-
MISSING-1]]（TA=TL+SE分の対応完了を反映、残る3種の分類調査は未着手のため
存置）を更新。「次セッションでの着手順序」欄を更新。BACKLOG更新コミットは
機能コミットとは別）。

最終更新: 2026-08-02（[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]
実装前シミュレーション完了（チャット記録、読み取り・オフライン試算のみ）。
当初想定した「TA=TL+SE+NCI+TemporaryEquityへの拡張」を無条件適用する
設計は、既存の正しい1,085件のうち33件（VZ最大-$56.6B・WMT・KO・AVGO・
LLY・AMD・ASTS・BROS・CAKE）で新規誤検知を生む重大な危険があると実証。
「TA=TL+SEが不一致の場合のみNCI・一時的持分を試すOR条件フォールバック
方式」・許可リスト方式のタグ選定に設計を確定。この設計で156件中133件
（85.3%）が解消見込みと判明し、残る23件を
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]として新規登録（優先度：中）。
検知専用ログフォーマット・report_consistency_check.py側の実装方法・
実装コストの再評価も反映。「次セッションでの着手順序」欄を更新。設計
確定・登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[HEI-LRCX-TA-TLSE-UNEXPLAINED-RESIDUAL-1]]根本原因
調査完了（チャット記録、読み取りのみ）。登録時は「バグ・未特定の会計
恒等式不整合」としたが、対象accn・end_dateの全XBRLタグを機械的に網羅する
手法で再調査した結果、HEI(2020)は`TemporaryEquityCarryingAmountIncluding
PortionAttributableToNoncontrollingInterests`（前回未チェックの別名
タグ）、LRCX(2012)は`TemporaryEquityCarryingAmountAttributableToParent`
（候補には含めていたが確認スクリプトの表示件数制限で該当年度分を見落とし）
で、いずれもTA=TL+SE+NCI+TemporaryEquityが完全一致することを確認。
「誤登録・訂正のうえクローズ（原因は①genuine、探索範囲不足による誤判定
だった）」としてBACKLOG_DONE.mdへ移動。追加でTSLA・XOMもサンプル確認し
完全一致を確認したことで、累計10銘柄が例外なく①genuineに分類され、
[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]のTA=TL+SE違反156件は
ほぼ全件が①genuineへ収束する見込みが高いと判明。同エントリへ追加調査
結果・確定対応方針を追記。「次セッションでの着手順序」欄を更新。訂正・
クローズ・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]
のTA=TL+SE違反156件・分類調査完了（チャット記録、読み取りのみ）。持続性
区分（単年度28銘柄・2年度5銘柄・3年度以上17銘柄）を確定。8銘柄のサンプル
確認で6銘柄（FCX/BROS/RKLB/GTLB/COHR/ONDS）が①genuine（NCI・一時的持分の
未捕捉、設計スコープ外）と確定、156件の過半数が①に該当する見込みと判明。
HEI・LRCXの2銘柄はNCI等を含めても解消しない未特定の不整合と判明し
[[HEI-LRCX-TA-TLSE-UNEXPLAINED-RESIDUAL-1]]として新規登録（優先度：
中〜高）。恒等式検証の対応方針を「TA==TL+SE+NCI+一時的持分」の拡張形で
確定。「次セッションでの着手順序」欄を更新。分類調査・登録のみ、実装は
未着手）。

最終更新: 2026-08-02（`docs/architecture/new_data_platform/
EXTRACTION_DESIGN_PRINCIPLES.md`を新規作成。common/sec_data/抽出
アーキテクチャの俯瞰的脆弱性分析で判明した5バグの教訓（期間の妥当性・
フィールド間整合性・会計恒等式の3原則）を、これから新設する
`common/market_data/`・`common/macro_data/`向けに一般化。
`MIGRATION_CHECKLIST.md`と同型の位置づけの独立文書。
[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]・[[CHECK29-
ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]から本文書への参照を追記。
CHAT_RULES.mdの「新DB構築プロジェクトの進捗管理」節・PROJECT_STATUS.md
のcommon/market_data/・common/macro_data/行にも参照を追記。作成・登録
のみ、実装は未着手）。

最終更新: 2026-08-02（common/sec_data/抽出アーキテクチャの俯瞰的脆弱性
分析完了（チャット記録、読み取りのみ）。本セッションで発見した5バグ
（[[PERIOD-LENGTH-VALIDATION-GAP-1]]・[[TOTAL-LIABILITIES-FALLBACK-TAG-
DESIGN-FLAW-1]]・[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・[[SPAC-SHELL-
BS-ENTITY-MIXING-1]]・[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]）が
「候補プールから単純な新しさ基準で1つを確定し、他フィールド・他期間・
会計上の制約とは一切照合しない」という共通の設計的欠陥に帰着すると判明。
105銘柄への機械的予備スキャンでTA≠TL+SE違反156件（50銘柄）・GP≠Revenue−
COGS違反43件（9銘柄、GOOGL(2012/2013)は新規発見）・OI>GP違反22件（LMT
単独、新規発見）・NI≠EPS×Shares違反67件（31銘柄、COHRに単位スケール
バグの疑い）を確認。[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]
（優先度：高、分類調査未着手）・[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-
LAYER-1]]（優先度：高、横断検証レイヤー新設提案）を新規登録。「次
セッションでの着手順序」欄を更新。登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-
UNCHECKED-1]]根本原因調査完了（チャット記録、読み取りのみ）。当初の懸念
（継続/非継続タグの取り扱いミス）ではなく、`ttm_calculator.py::
calc_ttm_series()`が採用四半期の日付連続性を検証しない一般的な設計欠陥が
根本原因と判明。RCATでは標準タグの空白（継続/非継続分割開示と決算期変更が
重なった約11ヶ月間）により、2023年7〜10月・10月〜2024年1月の四半期が
`ttm_end=2025-03-31`・`2026-03-31`の両方に重複使用され、現在の
fcf_5yr_avg（-40,185,008.5）・fcf_2yr_avg（-50,540,837.0）が正しい値
（試算：約-53,985,212・約-78,141,244）より34〜55%過小評価と確定。ただし
IVへの影響は現時点でΔIV=$0（revenue floor＋EPSベース推定オーバーライド
が吸収、将来業績改善時に顕在化しうる潜在リスクの留保付き）。他銘柄
（HON/AVAV/TER）への現時点の実害なしと確認。優先度を「高→中」に訂正し、
根本原因（ticker非依存の一般的欠陥）を
[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]として新規登録（優先度：
中〜高）。「次セッションでの着手順序」欄を更新。登録・更新のみ、実装は
未着手）。

最終更新: 2026-08-02（[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]パターンB実装前
シミュレーション完了（チャット記録、読み取り・オフライン試算のみ）。RCATの
本番FCF計算がreader.py::get_fcf_5yr_avg()（年次ファイルベース）を使わず、
data_fetcher.py::_select_fcf_source()がTTM系列
（common/sec_data/ttm/RCAT_ttm_series.json）を優先採用する設計と判明。
TTM系列は四半期10-Qの集計であり年次10-Kの継続/非継続事業分割タグ問題の
影響を受けず既に完全な値を持つため、年次パーサー側のパターンB実装では
RCATのfcf_base_used・DCF・tanuki_score・Classificationは一切変化しない
（ΔIV=$0と試算確認）ことが判明し、優先度を「高→低」に訂正。副次的に
発見したTTM系列生成ロジック側の継続/非継続タグ扱い未検証の問題を
[[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]として新規登録
（優先度：高）。「次セッションでの着手順序」欄を更新。訂正・登録のみ、
実装は未着手）。

最終更新: 2026-08-02（[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-
GAP-1]]TANUKI VALUATION実害確認調査完了（チャット記録、読み取りのみ）。
25銘柄中24銘柄（AAPL/MSFT/TSLA/XOM/CAT/ABBV等を含む）は該当年度がすべて
現在の直近5年窓（2021-2026年）の外にあり実害なしと確定、優先度を「高→
中」に訂正。RCAT単独については、前回（[[FETCHER-10KT-10QT-FORM-
EXCLUSION-1]]）の「成長率決定には影響しない」という限定的確認だけでの
「実害なし」結論を訂正し、`reader.py::get_fcf_5yr_avg()`が実質2021-2023年
の3年平均になっておりDCFのFCFベース値計算に構造的な実害があることを確認、
[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]として新規登録（優先度：高）。「次
セッションでの着手順序」欄を更新。登録・訂正のみ、実装は未着手）。

最終更新: 2026-08-02（[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]根本原因
調査完了（チャット記録、読み取りのみ）。RCATのoperating_cash_flow欠落は
標準タグ`NetCashProvidedByUsedInOperatingActivities`がFY2024フィリングから
継続/非継続事業の分割タグに置き換わったことが原因と確定。105銘柄横断
スキャンで25銘柄該当（AAPL/MSFT/TSLA/XOM/CAT/ABBV等の主力銘柄を含む）する
候補タグ設計欠陥と判明し、`operating_cash_flow`はTANUKI VALUATIONのDCF/
FCF計算に直結するため実害の可能性が高いと判断。「原因確定・スコープ拡大・
統合」としてBACKLOG_DONE.mdへ移動し、
[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]として新規登録
（優先度：高）。「次セッションでの着手順序」欄を更新。登録のみ、実装は
未着手）。

最終更新: 2026-08-02（[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]案③実装完了。
`report_consistency_check.py`にCHECK-28（WARN-28）を新規追加（コード
`1fd44fc0a`）し、company_facts.json上のform=10-KT/10-QTのaccnが
`accn_to_reportdate`に未登録の場合を検知（検知のみ、自動修正なし）。全105
銘柄実行でRCATにWARN-28が2件発火（10-KT・**新規発見**の10-QT
〈2019年、RCAT第1回目の決算期変更由来〉）、他104銘柄で誤検知なし、WARN数
68→70件、NG=0維持。pytest 519 passed/2 known failed。データファイルは
無変更（検知のみ）。案1（relevant_forms追加+バケツ再設計）は見送り確定の
まま、BACKLOG_DONE.mdへ全文移動。「次セッションでの着手順序」欄を更新。
pushは保留、コミットのみ）。

最終更新: 2026-08-02（[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]対応方針を
確定（チャット記録、読み取りのみ）。案1（relevant_forms追加+バケツ再設計）
は見送り。RCAT own-data 10-K・10-KTがSEC自身により両方ともfy=2024と
タグ付けされており真正のバケツキー衝突が発生すること、旧12ヶ月データの
再配置先がないこと、複数消費者の改修が必要になることを確認し、コストが
当初想定より高いと判明。実害は確認済みでゼロ・対象は105銘柄中RCAT1銘柄
限定のため、案3（`report_consistency_check.py`への新規WARN追加のみ）を
採用方針として確定。トリガー条件（RCAT再変更または他銘柄での実害確認）
発生時に案1を再検討する旨を着手条件に明記。副産物として発見した
STONKS SILOのfpラベル脆弱性（fetcher.py側とは独立）を
[[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]として新規登録（優先度：
低〜中）。登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]案b実装
完了。`_align_cost_of_revenue_to_revenue_period()`を新規追加し、
revenue・cost_of_revenueが異なるaccnから独立採用され、かつ数学的矛盾
（revenue−cost_of_revenue≠gross_profit）が現に存在する年度についてのみ、
revenueと同一accn・同一期間の候補で矛盾が厳密に解消する場合に限り置換
（コード`b756021f6`＋安全性修正`9616e8058`・データ`7c94c6f95`）。
**実装検証時に重大な副作用を発見**（初回実装が矛盾のない年度＝GOOGL
(2008)/HON(2008)/SCCO(2009/2010)まで誤って書き換える巻き添え、
gross_profit未確定〈derived前〉年度との比較が原因）し、ゲート条件強化で
是正。最終的に対象はLRCX(2010)の1件のみ、全105銘柄フローズン入力比較で
無変化を確認、report_consistency_check.py NG=0（WARN=68件）、pytest
513 passed/2 known failed。CRM(2013)・JNJ(2017)・MRVL(2017)・ONDS(2017)
は案b単独では未解決のまま残存（案aの対応が必要な可能性）。エントリは
全件解決していないためBACKLOG.mdに残置し、実装結果・残存部分を明記。
「次セッションでの着手順序」欄を更新。pushは保留、コミットのみ）。

最終更新: 2026-08-02（[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]対応方針を
全面改訂（チャット記録、全母集団シミュレーション結果）。案a（候補タグ追加）
・案c（2タグ合算）とも単純適用は既存の正しい値を壊す重大な副作用を確認
（案aはLLY/FCX/CAT/ABBV等で新規劣化10件、案cはENTG/TERで2倍計上・CAT等
6件で破壊）、ゲート条件込みの再設計が必要として保留。案d（revenue側優先
順位変更）は105銘柄202件スキャンで大半がgenuine定義差と判明し不採用確定。
案b（同一accn優先）を採用方針とし、CRM型検知のため期間一致までの精密化
が必要と明記。着手条件に「ゲート条件を伴わない実装は行わないこと」を追加。
登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]内容確定
（チャット記録、読み取りのみ）。残り6銘柄（AMD/BSY/KO/LRCX/ONDS/RMBS）を
個別調査した結果、全6銘柄が②タグ選定バグと確定（①genuine定義差は0件）。
確定9銘柄（AMD/BSY/CRM/JNJ/KO/LRCX/MRVL/ONDS/RMBS）の根本原因を4サブ
パターン（(a)候補タグ完全欠落・(b)クロスaccn/期間不整合・(c)複数タグの
合算漏れ・(d)同一filing内での類似タグ誤選択）に整理。net_income/
operating_income等主要フィールドへの波及なしと確認し、当初想定した重い
「同一期間強制」設計変更は不要と判明、軽量な個別候補タグ拡張（案a・c）
優先の対応方針に更新。着手条件（6銘柄個別確認）を充足済みとして削除。
登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（セッション終了処理。「次セッションでの着手順序」欄を
最終整理（①PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1 ②FETCHER-10KT-10QT-
FORM-EXCLUSION-1 ③RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1 ④LITE-COGS-
DA-TAG-UNMERGED-1 ⑤HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1
⑥ELF-ROE10YR-RECALC-PENDING-1 ⑦REPORT-CONSISTENCY-GROSSPROFIT-COGS-
CHECK-MISSING-1 ⑧STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1〈クローズ
済み、コード整理のみ将来検討〉の8件）。2026-08-01〜02セッション全体
（gross_profit調査発端の一連の作業）の完了・クローズ・新規登録サマリを
記録。BACKLOG整合性チェック実施、クロスリファレンス双方向・重複なしを
確認。クローズ・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-
SCCO-1]]個別調査完了（チャット記録、読み取りのみ）。MO・PM・SCCOの3銘柄
を「①genuine定義差、確定・対応不要」としてクローズしBACKLOG_DONE.mdへ
移動（PM/MOはExciseAndSalesTaxesタグ、SCCOはDepreciationDepletionAnd
Amortizationタグが検出diffと完全一致することを10-K原本相当の生データ
突合で確認）。CRM/JNJ/MRVLで確定した「revenue/cost_of_revenue/gross_
profitが異なるaccn・会計年度から独立採用される」設計欠陥を
[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]として新規登録（優先度：中〜
高、[[SPAC-SHELL-BS-ENTITY-MIXING-1]]と同種のフィールド間整合性問題、
残り6銘柄は要個別確認）。LITEのCOGS由来償却費タグ未合算を
[[LITE-COGS-DA-TAG-UNMERGED-1]]として新規登録（優先度：低〜中）。
「次セッションでの着手順序」欄を更新。登録・クローズのみ、実装は未着手）。

最終更新: 2026-08-02（[[SPAC-STUB-PERIOD-VERIFICATION-1]]個別調査完了
（チャット記録、読み取りのみ）。11銘柄・12ティッカー年度すべてで現状の
処理が妥当と確認。SPAC系6銘柄（ASTS/IONQ/JOBY/RKLB/SOFI/SPIR）はBSが
SPAC本体の自己データ（Nasdaq上場要件由来の$5,000,00X型自己資本）、
PL/CFは後年filingの正しい12ヶ月比較列と確認（340-380日フィルタが単純に
None化するだけでなく、正しい代替値を自動的に拾い上げていたことが判明）。
SOUN(2020)・APGE(2022)・NOW(2010/2011)も現状妥当と確認（NOW(2010)の
BS一部欠落は原因未特定だが実害軽微につき注記のみ）。RCAT(2012)は
own-dataで充実、D&A「1日間」エントリはval=0のXBRLタグ付けミスと特定し
実害ゼロと確認。VRT(2016)は当初の記載理由（Emersonスピンオフ）が
事実誤認と判明し、実際はSPAC〈GS Acquisition Holdings Corp〉自身の
設立初年度スタブと訂正（データ自体は正確、実害はほぼゼロ）。
「解消（実害なし、現状の処理は妥当）」としてBACKLOG_DONE.mdへ移動。
「次セッションでの着手順序」欄を更新。クローズ・訂正のみ、実装は未着手）。

最終更新: 2026-08-02（[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]TANUKI
VALUATION/STONKS SILO実害確認調査結果を反映（チャット記録、読み取りのみ）。
TANUKI VALUATIONは実害なし（RCATのgrowth rateはsegment_weighted手動設定が
優先されannual_YYYY.jsonの年度系列・fcf_listを一切参照しないため）。
STONKS SILOは一時的な実害を確認（financial_trend_calculator.py::
_calc_yoy_change()のfpラベル完全一致照合が、8ヶ月しか離れていない新旧
"Q4"を誤って比較しchange_pct=-152.2%という歪んだシグナルを生成していた
可能性、実際に関数実行し数値確認済み）が、データ蓄積により現在は自然解消
済みと確認。優先度を「高→中」に訂正。副産物として発見した
[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（RCATのoperating_cash_flow
完全欠落、10-KT除外バグとは別原因の疑い）を新規登録（優先度：中）。
「次セッションでの着手順序」欄を更新。登録・更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]根本原因
調査完了（チャット記録、読み取りのみ）。3段階目の決算期変更は存在せず、
直近10-Kの12月/4月両クラスタ同時出現はSEC開示規則（Regulation S-X
Article 3-06等）による比較列表示の正常な挙動、era別anchor不一致も対称
探索設計により無害と確認。「解消（実害なし、当初の懸念は誤りだったと
確認）」としてBACKLOG_DONE.mdへ移動。調査中に発見した別種の実害
（RCATの決算期変更移行期スタブ8ヶ月分〈2024-05-01〜2024-12-31〉が
annual_YYYY.jsonから完全欠落。根本原因はfetcher.pyのrelevant_formsに
10-KT・10-QTが含まれずis_own_data判定が恒常的にFalseになるticker非依存の
設計欠落）を[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]として新規登録
（優先度：高）。「次セッションでの着手順序」欄を更新。クローズ・新規登録
のみ、実装は未着手）。

最終更新: 2026-08-02（[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]
実装完了。`SECParser._backfill_total_liabilities_via_identity()`を新規
追加し、貸借対照表恒等式逆算（total_assets − stockholders_equity）で
278件のtotal_liabilitiesをバックフィル（コード`ee46018b2`・データ
`11d75b2c0`）。278件全件で完全一致（許容誤差なし）、全105銘柄フローズン
入力比較で対象278件以外に変化なし、NVDA(2015)/RCAT(2023)で代替候補タグ
値ではなく逆算値が採用されていることを確認。derived provenanceに加え
逆算元データの本人データ有無を示すsource_is_own_dataを新設。
report_consistency_check.py NG=0（WARN=68件、変化なし）、pytest 504
passed/2 known failed（既知）。TANUKI VALUATION（growth.py・DCF/EV計算）
への影響なしを再確認。BACKLOG_DONE.mdへ全文移動。「次セッションでの
着手順序」欄を更新。pushは保留、コミットのみ）。

最終更新: 2026-08-02（[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]の
設計調査＋全母集団シミュレーション結果を反映（チャット記録、読み取り・
オフラインシミュレーションのみ）。278件の内訳をパターンA(恒常的欠如)
14銘柄238件・パターンB(過渡期欠如)8銘柄40件に確定。候補タグのフォール
スルー案は271件で代替候補が存在せずNone化にしかならないため不採用とし、
貸借対照表恒等式逆算（total_assets − stockholders_equity）によるバック
フィルを採用方針として確定（278件全件で計算可能・100%是正可能、
[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]①と同型パターン）。
安全性（既存の正しい値への影響ゼロ・負の自己資本10件でも意味を持つ）を
確認。実装時の留意点として、本人データでない基礎値に依存する11件を
明記。登録のみ、実装は未着手）。

最終更新: 2026-08-02（[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（KULR2019
単独）の根本原因調査完了（チャット記録、読み取りのみ）。原因を
`XBRL_MAPPING["total_liabilities"]`の2番目のフォールバック候補
`LiabilitiesAndStockholdersEquity`（定義上`Assets`と数学的に一致する
誤った代替タグ）と確定。105銘柄への予備スキャンでAMZN/GOOGL/MSFT/NVDA等
大型株を含む278件（銘柄年度）に及ぶ横断的な設計欠陥と判明したため、
[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]をクローズしBACKLOG_DONE.md
「2026-08-02（完了）」へ移動、[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-
FLAW-1]]として新規登録（優先度：高）。downstream影響調査により
Net_Debt/Total_Debt算出への直接汚染はないことを確認済み（`pipeline.py`
内の診断WARN専用の消費のみ）。「次セッションでの着手順序」欄を更新
（①TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1を筆頭に追加）。登録のみ、
実装は未着手）。

最終更新: 2026-08-02（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2実装完了・
BACKLOG_DONE.mdへ移動（段階1・段階2いずれも完了）。`fetcher.py`で
formerNames（法人名変更履歴）を既存レスポンスから追加取得・保存（新規API
コールなし）、`_resolve_bs_entity_mixing()`にformerNames区間一致による
新トリガー条件③'を追加（コード`1f6e95d92`・データ`43470bccf`）。SPIR(2020)
のlong_term_debtをformerNames一致（triggered_by="former_names_window"）で
新規検知・None化。BBAI/RDW/RKLB/SOFI/VRTは③'でも重複検知されるが結果不変
（冪等性を確認）。全105銘柄フローズン入力比較でSPIR以外に変化なし（RKLBの
2025年再法人化という「単純な改名」ケースでの誤検知なしを含む）。
`spac_shell_detection_log.json`を全105銘柄で新規生成。pytest 473 passed/
2 known failed、report_consistency_check.py NG=0（WARN=68件、変化なし）。
残り99銘柄のformerNamesは通常の週次自動更新で自然にバックフィルされる
設計（特別な一括再取得は未実施）。pushは保留、コミットのみ）。

最終更新: 2026-08-02（セッション終了処理。[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]をクローズしBACKLOG_DONE.mdへ移動（実害解消済み
〈STONKS SILO対象25銘柄で発火条件0件を確認〉、fetcher.py側のコード自体は
デッドコードとして残存・削除ではない旨を明記。コード整理はcommon/sec_data
統合フェーズ1到達時に別途検討）。「次セッションでの着手順序」欄を最終整理
（①SPAC-SHELL-BS-ENTITY-MIXING-1段階2 ②BS-ENTITY-MIXING-UNEXPLAINED-
ONDS-KULR-1 ③RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1 ④SPAC-STUB-PERIOD-
VERIFICATION-1 ⑤GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1
⑥HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1 ⑦ELF-ROE10YR-RECALC-
PENDING-1 ⑧REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1の8件）。
2026-08-01〜02セッションで完了6件・新規登録5件・訂正1件のサマリを記録）。

最終更新: 2026-08-02（[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]①
（本番書き戻し）実装完了・BACKLOG_DONE.mdへ移動。`SECParser._backfill_
gross_profit_from_revenue_cogs()`を新規追加し、標準タグから取得できない
gross_profitをrevenue-cost_of_revenue逆算値で埋め、`pl_provenance.
gross_profit.derived=True`を付与（コード`dc0507c27`・データ`65ddd0d6b`）。
Case A対象34銘柄342件で完全一致を確認、Case B残存49件・他71銘柄は無変化。
STONKS SILO fetcher.pyの重複自己修復ロジック（[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]）はSTONKS SILO対象25銘柄全体で発火条件が
0件になり実質デッドコード化したことを確認（同エントリのクローズ判断材料）。
TANUKI VALUATIONはannual_YYYY.jsonのgross_profitを一切参照しないため
IV・Classificationへの影響はゼロと確定。②（突合検算）は[[GROSSPROFIT-
COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]へ引き継ぎ済み。pushは保留、
コミットのみ）。

最終更新: 2026-08-02（[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]新規登録
（優先度：低。HON(2009)のgross_profit乖離が[[PERIOD-LENGTH-VALIDATION-
GAP-1]]是正後も残存、他8銘柄は全解消したのに対し既知パターンと異なる原因の
疑い）＋[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]の対象を
MO/PM/SCCOの3銘柄から14銘柄（AMD/BSY/CRM/JNJ/KO/LITE/LRCX/MO/MRVL/ONDS/
PM/RMBS/SCCO）へ拡大訂正。再スキャンでMO/SCCOが各10年連続の持続的乖離、
LITE(9年)・CRM(7年)という当初未記載の大規模クラスタが判明したことを反映。
登録・訂正のみ、実装は未着手）。

最終更新: 2026-08-02（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1実装完了。
`SECParser._resolve_bs_entity_mixing()`を新規追加し、「①複数accn混在・
②本人データaccnが単一に定まる・③現に数学的矛盾が確認できる・④アンカー
統一で実際に矛盾が解消する」の4条件を満たす年度に限定して単一accn強制を
適用（コード`80e51d2c2`・データ`c5e588474`）。条件④はKULR(2019)型の
巻き添えNone化を防ぐため実装中に追加。BBAI(2020)/RDW(2020)/RKLB(2020)/
SOFI(2020)/VRT(2019)/ONDS(2017)/KULR(2016)の7銘柄7年度で数学的矛盾を解消し、
全105銘柄フローズン入力比較で対象7件以外（矛盾のない56件・KULR(2019)・
SPIR(2020)含む）に変化がないことを確認。pytest 461 passed/2 known failed、
report_consistency_check.py NG=0（WARN=68件、変化なし）。優先度を高→中に
訂正（残る段階2はSPIR型の事前検知という予防的対応のため）。pushは保留、
コミットのみ）。

最終更新: 2026-08-02（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]対応方針設計調査結果
を反映。案A（単一accn強制）単独は105銘柄・87件シミュレーションで正常系56件
（41銘柄）を新たにNone化する副作用が判明し不採用と確定。段階1（複数accn混在
かつ数学的矛盾が既に確認されている場合のみ単一accn強制、新規データ取得
不要・副作用ゼロ）と段階2（SPIR型の事故的正しさを事前検知するSPAC合併疑い
機械的検知＝案B、submissions.jsonへのformerNames取得拡張が前提）の二段構成に
整理した。[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]をKULR(2019)単独の
課題に再定義（ONDS(2017)・KULR(2016)は段階1で副次的に解消見込みのため対象
除外。KULR(2019)のみcurrent_liabilities/total_liabilitiesが既に同一accn
〈entity混在ではない〉から採用されているにも関わらず矛盾しており、同一
filing内でのcandidate tag誤選択が原因と確定）。登録・訂正のみ、実装は
未着手）。

最終更新: 2026-08-02（[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]の優先度を
低〜中→中に訂正。ONDS(2017)・KULR(2016)・KULR(2019)の3件とも数学的矛盾＝
実害が確定済みであり「原因未特定」は優先度を下げる理由にならないこと、また
原因が[[SPAC-SHELL-BS-ENTITY-MIXING-1]]と異なりSPAC文脈に限定されない汎用的な
抽出ロジックの欠陥である可能性があり105銘柄全体への影響範囲が未確認である点を
理由とする。更新のみ、実装は未着手）。

最終更新: 2026-08-02（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]対象銘柄にSPIR(2020)を
明示追加（同一パターンだが数学的矛盾は未顕在化の"事故的な正しさ"。対応方針の
設計・検証範囲にBBAI/RDW/RKLB/SOFI/VRTと並べて含める）。[[BS-ENTITY-MIXING-
UNEXPLAINED-ONDS-KULR-1]]を新規登録（優先度：低〜中。ONDS(2017)・KULR(2016)・
KULR(2019)でSPACシェル型と一致しないBS混在＋数学的矛盾を確認。ONDS/KULR2016は
total_assets側の値がcurrent_assetsより著しく過小、KULR2019はtotal_liabilities
とcurrent_liabilitiesの食い違いで、いずれもSPAC実体混在とは異なりtotal_assets/
total_liabilities集計タグ自体の誤選択が疑われる。原因未特定・登録のみ、
実装は未着手）。

最終更新: 2026-08-01（[[SPAC-SHELL-BS-ENTITY-MIXING-1]]新規登録（優先度：高、
登録・調査のみ実装は未着手）＋[[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]訂正
（ELF/KULR除外・BBAI/RDWのPL/CF系は既にNone化済みと確認しクローズ扱いへ）。
[[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]個別調査で、BBAI/RDW 2020のBS系フィールドが
合併前SPACシェルと合併後本体の異なる法的実体から混在採用され、数学的に矛盾
する値（current_assets>total_assets等）が本番稼働中であることが判明。全105
銘柄横断スキャンでRKLB(2020)・SOFI(2020)・VRT(2019)にも同型の数学的矛盾を
確認、SPIR(2020)は同一パターンだが偶然矛盾していない状態を確認。ONDS(2017)・
KULR(2016/2019)は類似症状だがSPACパターンと一致せず別原因の可能性ありとして
対応方針検討の対象外に区分。BS系は期間長フィルタの対象外のため
[[PERIOD-LENGTH-VALIDATION-GAP-1]]では検知不可能だった独立した欠陥系統）。

最終更新: 2026-08-01（[[ELF-ROE10YR-RECALC-PENDING-1]]新規登録、登録のみで
TANUKI VALUATION側のコミット・反映は未実施。[[ELF-FISCAL-END-MONTH-
MISDETECTION-1]]完了時の試験実行で、ELF 2015-2018年度データ是正に伴い
ROE_avg(10yr)が7.0%→9.6%・Alpha_Premiumが0.29→0.40へ変化することを確認
〈TANUKI SCORE分類・Matrix Quadrant/Labelは不変〉。バグではなく是正済み
データに基づく期待された再計算結果のため、通常の定期更新サイクルでの
反映を待つ方針で優先度：中で登録）。

最終更新: 2026-08-01（[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②実装完了・
BACKLOG_DONE.mdへ移動。`detect_fiscal_anchor_clusters()`を新規追加し、
`determine_fiscal_year()`にextra_anchors引数を追加、SECParserの5つの
呼び出し箇所全てに配線した（コード`7c44ac266`）。全105銘柄でbucketing
比較を行い、変化があったのはELFのみ（RCAT/AVGO/MSCI/NOWは複数クラスタ
検出も実害ゼロ、単一クラスタの100銘柄は完全不変）を確認。前回除外していた
ELFのannual_2014-2019.jsonをフローズン入力で再生成し除外を解除（データ
`6d9c18b2f`）。2015-2018は真の暦年値に復旧、2014・2019（移行期）はPL/CF
系フィールドをNone化（BS項目は維持）。pytest 453 passed/2 known failed、
report_consistency_check.py NG=0（WARN=68件、変化なし）。TANUKI VALUATION
試験実行でIV/DCF/Growth_Rate（5年FCF窓）は無変化を確認したが、ROE_10yr_avg
（7.0%→9.6%）は変化することを検知（10年窓は2017-2019年度を含むため。
TANUKI SCORE分類は不変、この再生成自体は未実施・未コミット）。
ユーザー指示によりpushは保留、コミットのみ）。

最終更新: 2026-08-01（[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]新規登録、
登録のみで実装・調査は未着手。[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案②
シミュレーションの過程で、RCATの`detect_fiscal_anchor_date()`クラスタ分析が
直近10-K〈filed 2026-03-19〉を12月31日・4月30日の両クラスタに同時投票させて
いることを発見。RCATは既に決算期を2回変更済みとBACKLOG_DONE.mdに記載済みだが、
今回の重複は3段階目の移行が進行中の可能性を示唆する。現時点でbucketingへの
実害はゼロ〈月のみ比較フォールバックによる「事故的な正しさ」〉だが、将来の
データ追加で均衡が崩れるリスクがあるため優先度：中で登録）。

最終更新: 2026-07-31（[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]案①実装完了。
`detect_fiscal_end_month()`に`detect_fiscal_anchor_date()`と同一の340-380日
必須フィルタを追加し、四半期注記再掲載による得票汚染を除去（コミット
`96c42d8f0`）。全105銘柄で判定結果を新旧比較した結果、変化した銘柄は0件
（ELF/RCAT/AVGO含む全銘柄で不変）。事前見立て通り、この修正単独では
ELF（3月18票 vs 12月11票のまま）・RCAT（12月/(4,30)の食い違いのまま）・
AVGO（12月のままで真のFYE 10月末と不一致）いずれの誤判定も解消せず、
era別対応（案②）が根治に必須であることを実証的に確定した。ELFの
annual_2015〜2019.json 5ファイルは引き続き除外を維持。pytest 447 passed/
2 known failed、report_consistency_check.py NG=0（WARN=68件、変化なし）を
確認。[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]の「対応方針」を案①完了・
案②着手待ちに更新）

最終更新: 2026-07-31（[[FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1]]完了総括の
記録是正＋[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]統合タスク化、報告・登録のみ
実装は未着手）。[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]調査の過程で、
BACKLOG_DONE.mdの[[FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1]]完了総括
（「RCAT型決算期変更検知は解消済み」）が、実際の解決範囲（WARN-24による
検知・ログ記録層のみ、`_own_override_is_safe()`は無改修）より広いラベルで
表現されており、`_detect_fiscal_end_month()`/`_detect_fiscal_anchor_date()`
自体のera別対応（1銘柄が単一のfiscal_end_month/anchorしか持てないアーキ
テクチャ上の限界）は一貫して未着手のまま残っていたことが判明。BACKLOG_DONE.md
のARCH-DATA-1クローズ根拠・冒頭changelog（本ファイル114行目付近）・
「次セッションでの着手順序」欄の2026-07-17〜18付けブロックに訂正注記を追加。
[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]を、ELF単独ではなくRCAT
（2026-07-17から未着手のまま持ち越し）・AVGO（[[PERIOD-LENGTH-VALIDATION-
GAP-1]]で背景要因として既発見）を含む統合タスクとして再定義（優先度：高、
IDは変更せず内容を拡張）。

最終更新: 2026-07-31（[[PERIOD-LENGTH-VALIDATION-GAP-1]]実装完了。
`_extract_single_key()`（gross_profit等9フィールド）・`_extract_values_merged()`
（revenue/S&M/D&A）双方に340-380日の期間長フィルタを追加し、全105銘柄の
annual_YYYY.jsonをフローズン入力で再生成（コード`e3723b3eb`・データ
`d6d404016`）。実際に値が変化したのは28銘柄・194フィールドエントリで、AVGO
revenue 2016/2017の是正値($13,240M/$17,636M)は10-K原本と完全一致。
pytest 446 passed/2 known failed（既知のみ）、report_consistency_check.py
NG=0（WARN 71→68件に減少、新規WARNなし）を確認。STONKS SILOの自己修復
ロジック・TANUKI VALUATIONの直近5年窓への影響も個別確認済み（RCAT 2024の
stock_based_compensationのみ現役銘柄で該当、軽微な是正）。検証過程でELF
固有の別バグ（fiscal_end_month自動検出誤り）を発見しELF分5ファイルは
本コミットから除外、[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]として新規登録。
[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]の着手条件は充足（対応方針
決定・実装は別タスク）。詳細はBACKLOG_DONE.md「2026-07-31（完了）」参照）

最終更新: 2026-07-31（[[PERIOD-LENGTH-VALIDATION-GAP-1]]の追加シミュレーション
（`MERGE_ALL_TAGS_FIELDS`側revenue/selling_and_marketing/depreciation_and_
amortizationの3フィールド）結果を反映（登録・確認のみ、実装・データ再生成は
未実施）。OK約3,487件・b:改善13件（AVGO revenue 2016/2017の是正後値$13,240M/
$17,636Mが10-K原本値と完全一致）・c:新規欠損化12件を確認。対応スコープを
`_extract_single_key()`経由9フィールドに加えこの3フィールドにも拡大し、
tie-breakを候補単一時も含めた無条件340-380日フィルタへ変更する方針を確定。
新規発見のVRT 2016(revenue)・RCAT 2012(depreciation_and_amortization)を
[[SPAC-STUB-PERIOD-VERIFICATION-1]]に追加（9銘柄→11銘柄）。また
2026-07-12完了済み[[SEC-TAG-FICO-CPRT-1]]のFICO/CPRT/LITEについて、無条件
フィルタ適用後もregressionが発生しないことを実コード・実データで個別確認済み
（FICO全18年度・CPRT全17年度・LITE全13年度、合計48年度すべて340-380日の
範囲内で維持）。

最終更新: 2026-07-31（[[PERIOD-LENGTH-VALIDATION-GAP-1]]の全母集団オフライン
シミュレーション結果を反映（登録・訂正のみ、実装・データ再生成は未実施）。
105銘柄×9フィールドで実コード（`_detect_fiscal_end_month()`・
`_detect_fiscal_anchor_date()`・`determine_fiscal_year()`）を読み取り専用で
実行し、現状OK約9,700件・b:改善53件・c:新規欠損化138件を確認。対応方針
（`_extract_single_key()`への340-380日フィルタ追加）の安全性（既存の正しい
約9,700件には影響しない設計）を確認し、同エントリの「対応方針」を確定扱いに
更新。新規発見のMRVL(gross_profit)・COHR/INTU(cost_of_revenue、INTUは
12年連続)を影響範囲に追加。
[[SPAC-STUB-PERIOD-VERIFICATION-1]]からRCAT 2024(stock_based_compensation)
を訂正削除（「決算期変更に伴う正当なスタブ期」との推定が誤りと判明、実際は
正しい年次代替値が存在する[[PERIOD-LENGTH-VALIDATION-GAP-1]]側のb:改善
ケースだったため、対象9銘柄に変更）。

最終更新: 2026-07-31（[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]の調査から
派生した横断調査（登録のみ、実装は未着手）。新規登録6件:
[[PERIOD-LENGTH-VALIDATION-GAP-1]]〈優先度：高。parser.pyのFLOW型フィールド抽出
（`_extract_values_best_candidate()`→`_extract_single_key()`経路）に期間長検証が
構造的に欠落しており、AVGO revenue/net_income/operating_income(2016/2017)・
gross_profit9銘柄(TDY/AVGO/CPRT/ABBV/CAT/FICO/HEI/HON/KLAC)で四半期値が年次値
として誤採用されていたことを確認。2026-07-12 [[SEC-TAG-FICO-CPRT-1]]の対症療法
（revenue等3フィールド限定のtie-break追加）では根本原因が未解消だったことも確定〉・
[[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]〈優先度：高、要個別調査。BBAI/RDW/ELF/KULRで
同一年度内にフィールドごと異なる期間長が混在、predecessor/successor期間混在の疑い〉・
[[SPAC-STUB-PERIOD-VERIFICATION-1]]〈優先度：中。ASTS/IONQ/JOBY/RKLB/SOFI/SOUN/
SPIR/APGE/NOW/RCATの非365日期間データは正当なスタブ期の可能性が高く要個別確認〉・
[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]〈優先度：低〜中。MO/PM/SCCO
の年次同士の乖離は会計上の定義差の疑い〉・
[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]〈優先度：低。gross_profit
逆算ロジックの3箇所重複〉・
[[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]〈優先度：低〜中。
gross_profit/cost_of_revenue整合性の常設監査項目が存在しない〉。
既存[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]の着手条件に
[[PERIOD-LENGTH-VALIDATION-GAP-1]]解消を前提として追記。次回セッション筆頭候補は
[[PERIOD-LENGTH-VALIDATION-GAP-1]]）

最終更新: 2026-07-30（common/sec_data統合フェーズA〜D準備セッション。
[[TTM-PASCALCASE-KEY-STALE-1]]〈Phase C移行によるPascalCase→snake_case
キー不一致バグ、RICEスコア100/100銘柄・FCFフォールバック94/100銘柄への
本番影響を修正〉・[[LAYER3-SGA-Q4-MISSING-1]]〈SGA/cost_of_revenueのQ4
逆算・欠落四半期逆算スコープ漏れ、42銘柄・171四半期影響を修正、
newfield_q4_cutoff_check.py新設〉・[[LAYER3-TTM-REGRESSION-NEWFIELD-
BLINDSPOT-1]]〈TTM回帰比較スクリプトの新規フィールド検証漏れ〉・
[[DOCS-SECDATA-NORMALIZED-DIR-STALE-1]]〈TANUKI TAIL/stock.htmlが参照する
docs/common/sec_data/normalized/の2ヶ月超陳腐化、週次自動同期を追加〉・
[[SEGMENT-FETCHER-DUPLICATE-ORPHAN-1]]〈segment_fetcher.py重複統合〉・
[[LAYER3-COGS-ASTS-LRCX-RECOVERABLE-FOLLOWUP-1]]〈ASTS/LRCXのcost_of_
revenue欠落を一次情報で個別裏取りし両銘柄とも回収不可能と確定、
副産物として`layer3_builder.py::_get_concept_units()`に名前空間対応
コードを追加〉・[[STONKS-SILO-COGS-DEAD-FALLBACK-1]]〈デッドな代替キー
参照削除、副次的にfalsy-zeroバグ(RXRX)も解消〉・[[JNJ-RD-TAG-PRIORITY-1]]
〈research_and_development候補タグ優先順位誤りをSEC EDGAR 10-K原本裏取り
の上で修正、adjustments.py R&D資本化調整の不適用という現在進行形の実害を
解消〉を完了。新規登録・未着手:
[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]・
[[LAYER3-COGS-STRUCTURAL-GAP-16TICKERS-1]]・
[[LAYER3-VISA-EPS-TAG-MISSING-1]]・[[LAYER3-GA-STANDALONE-TAG-UNMAPPED-1]]・
[[LAYER3-CONFIG-RD-TAG-PRIORITY-1]]〈JNJ-RD-TAG-PRIORITY-1と同一の誤りが
config/sec_concept_definitions.json側に残存〉。詳細は各エントリ・
BACKLOG_DONE.md参照。CHAT_RULES.mdへ運用原則2件を追記
〈「バグが0にならなければ次に進まない」・「新セッション開始時は渡された
資料を全文確認する」〉）

最終更新: 2026-07-23（AS-IS/TO-BE設計セッション〈RETROSPECTIVE_2026-07-22.md・
FIELD_DEFINITIONS.md全10フェーズ・CONCEPT_PARAMETER_VARIATIONS.md・
INPUT_DATA_AS_IS.md/TOBE.md〉で発見された未対応事象を一括起票。優先度高
11件〈net_cash/net_income二重計算・stock.html CapEx符号バグ・MACRO PULSE
truthy判定バグ・RECESSION RISK SCORE閾値不一致・Hollow Rally恒久不発火・
Portfolio二重保持・risk_free_rateハードコード・moat_score部分欠損・FCF
CAGR経過年数未補正・Bear/Bull符号反転〉・中19件・低9件、計39件を新規
登録。既存BACKLOG.mdとの重複は確認済みで該当なし。詳細は各エントリの
「発見」欄の根拠ドキュメント参照）

最終更新: 2026-07-22（[[FCF-DIVERGENCE-SIGN-GUARD-1]]実装完了。
divergence_ratio（estimated_fcf/raw_fcf）が符号・境界を無視することで
生じる乖離検知漏れを2段階で解消：第1段階はraw_fcf>0×estimated_fcf<0
の符号反転ガード（コミット`f6201ae04a4e242bbda2014b0f71ca2ef42911b6`）、
第2段階はraw_fcf<=0×estimated_fcf>0の対称ケース（コミット
`99014218b676fa4e36e4babefaf9ce407cac8ba4`）。いずれも既存の閾値判定
（>=2.0/>=5.0）とは独立に無条件で警告を生成する設計とし、回帰テスト
計6件・全100銘柄フローズン入力比較で既存データへの影響なしを確認済み。
FCF-CONVRATE①③（sector未収録銘柄・Damodaran NIベース設計の構造的
脆弱性）を調査し、対象53銘柄中49銘柄でPolicy Bの強制丸めが支配的で
TANUKI SCORE Classificationには無関係と判明したため、根本修正は
見送り現状維持と決定。ARCH-DATA-1をゼロベース棚卸しし、SEC正規化
3段階設計は既に全完了済み（RCAT型決算期変更検知も引き継ぎ先で解消済み）
であることを再確認するとともに、BACKLOG_DONE.md内でStage1/2/3の
完了記録が本体エントリと重複していた問題を解消（コミット
`0316b90f2badd5797a9b3409e0880dd7d98da9fc`）。CHAT_RULES.mdへ教訓3件を
追記: 独立ガード追加時の全象限（符号・境界の組み合わせ）事前洗い出し、
新規発見事象はBACKLOG.md起票を実装依頼に先行させる運用徹底、入力精度
向上に着手する前に下流の丸め・ゲート条件（Policy A/B等）への影響を
安価に確認する。）

最終更新: 2026-07-20（同日2回目: BACKLOG.md/BACKLOG_DONE.md整合性修正。
ARCH-DATA-1・FY52WEEK-BS-NULL-SILENT-1（+統合済みのFY52WEEK-BS-
INSTANT-FACT-1）の2件をクローズしBACKLOG_DONE.mdへ完全移動——ARCH-DATA-1は
3段階設計+残課題④まで全完了、唯一残っていたRCAT型決算期変更検知は
[[FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1]]へ引き継がれ完了済みと確認
（※2026-07-31追記: この完了はWARN-24による検知・ログ記録層のみを指す。
`_detect_fiscal_end_month()`等の抽出ロジック自体のera別対応は含まれておらず、
[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]調査で未解消と再確認した）。
FY52WEEK-BS-NULL-SILENT-1はPhase A・Phase B Stage1-3・Phase C全完了
（Stage2=FY52WEEK-BS-STI-OVERRIDE-DESIGN-1・Stage3=FY52WEEK-BS-
FADEOUT-FALLBACK-1、いずれも完了・分離先タスクへ相互参照済み）。
ANOMALY-PATTERN-CATALOG-1の型C実例（NVDA）・FCF-CONVRATE-DESIGN-LIMIT-1
の発見した別問題（FRSH validator誤FAIL）を、それぞれ対応完了タスクへの
参照に更新。PREVENT-5・TICKER-AUDIT-1にQUALITY-GATES-EPIC-1への統合
マッピング済みである旨を追記（二重実装防止）。DESIGN-15の着手条件
「ARCH-DATA-1完了」を充足済みとして反映。詳細はBACKLOG_DONE.md
「[ARCH-DATA-1]」「[FY52WEEK-BS-NULL-SILENT-1]」参照）

最終更新: 2026-07-13（同日2回目: セッション終了時ブラッシュアップ。
Phase 3a完了後に追加で完了した4件——TICKER-DIRECT-ACCESS-GUARD-1
（FLAG-CONSUMER-AUDIT-2/3再発防止CIガード新設・全リポジトリスキャンで
発見したtail_dcf_bridge.pyのtanukiフラグ検証漏れを同日中に修正）・
ASTS-SHARES-OSCILLATION-1（diluted_shares_used往復変動の恒久修正。
影響範囲が調査時点推定の3銘柄から新旧比較でCART/CEG/BROS/GEV/XOM/CONを
加えた9銘柄に拡大、副次発見のBROS Up-C組織再編前四半期をEPS-UPC-
PREREORG-1として分離登録）・WARN12-COHR-ONDS-1（根本原因がfact競合型
バグではなくSEC自動更新とTANUKI VALUATION再生成の生成順序のズレ〈約20
時間の陳腐化窓〉と判明、構造的ギャップをWORKFLOW-SEC-TANUKI-GAP-1として
新規登録）・HYPECORE-DASHBOARD-COUNT-BUG-1（index.htmlのticker数表示
修正、他8箇所の横展開確認で同型バグなしと確認）——を反映。前回
ブラッシュアップの教訓（「次セッションでの着手順序」欄の陳腐化）を踏まえ、
同日中の完了分もその場で同欄に反映し、次回候補をFLAG-THRESHOLD-DESIGN-1
筆頭に更新した。他の確認項目（BACKLOG_DONE.md記録の正確性・git status
のクリーン状態）はいずれも問題なし）

最終更新: 2026-07-13（セッション終了時ブラッシュアップ。ARCH-DATA-1の棚卸し
調査でQUALITY-GATES-EPIC-1のゲート1/ゲート2への統合マッピングを確認し、
Phase 3前提整理として[[ARCH-DATA-1-PREP-1]]（TAG-DEFS-UNIFY-1クローズ・
SOFI-DATA-1のLTDebt恒久修正〈2026-06-24の手動パッチが自動再生成で巻き戻って
いたことを発見・ticker_restrictionsによる恒久修正に切替〉・audit.py UP-C
検知・バグA/Bスコープ判断〈同日中に既に別コミットで解消済みと判明〉）を完了。
続けてPhase 3a（Gate2本体第一段階: `common/sec_data/contracts.py`新設。
FinancialEntry/EntryProvenance/FCFSeriesで規約A・B・③を型化し、
quarterly.py/normalizer.py/data_fetcher.pyのjson.dump()直前・fcf_list生成
箇所に検証を配線）を完了。全105銘柄で新旧比較（git stash、ネットワーク
未使用）し値の差分0件・TTMReader系メソッドの新旧比較も差分0件を確認。
pytest 302 passed/2 known failed。Phase 3b（独立実装4ファイルのreader.py
統合・規約C/Dの型化）・GATE2-READER-FCFLIST-1（reader.py::get_fcf_list()の
順序規約が未検証のまま残存）を新規登録。セッション終了時ブラッシュアップで
「次セッションでの着手順序」欄が2026-07-11以降更新されていなかった陳腐化を
発見し2026-07-12・07-13分を追記、SYSTEM_MAP.mdにcontracts.pyの記載漏れを
発見し追記、SOFI-DATA-1の旧完了エントリに巻き戻り発見の相互参照を追記。
他の確認項目（BACKLOG_DONE.md記録の正確性・git statusのクリーン状態）は
いずれも問題なし）

最終更新: 2026-07-12（同日13回目: セッション終了時ブラッシュアップ。
BACKLOG.md内QUALITY-GATES-EPIC-1エントリの陳腐化した中間ポインタ
（「次はPhase 2」、Phase 2a〜2b-3完了後も残置）を削除。
CLAUDE_CODE_START.mdに2件追記——①`if __name__ == "__main__":`ブロックを
持つスクリプト変更時はpytestに加え実機直接実行を必須化
（HYPECORE-SAVE-INDEX-NAMEERROR-1の教訓）、②cik_lookup.csvの4フラグを
参照するスクリプトの必須パターン（全銘柄一括取得は統一アクセサ経由、
CLI引数明示指定時も同フラグで検証、FLAG-CONSUMER-AUDIT-2/3の教訓）。
SYSTEM_MAP.mdの「銘柄振り分けの正本」セクションが本日の統一アクセサ導入・
CLI引数フラグ検証追加前の記述のまま陳腐化していたため全面更新
（`eps=true`が「バッチ実行に使われない」という誤記述を含む）。加えて
`extract_key_facts.py`が`common/sec_data/`ツリーの一部であるかのような
誤解を招く配置を訂正し、独立パイプラインである旨とfact選定ロジック統一
（SPLIT-AUTO-CHECK-1）を明記。他の確認項目（BACKLOG_DONE.md記録の正確性・
git statusのクリーン状態）はいずれも問題なし）

最終更新: 2026-07-12（同日12回目: HYPECORE-SAVE-INDEX-NAMEERROR-1を緊急対応
（優先度：高）で完了。`src/value/hypecore/hypecore.py::_save_tickers_index()`
の関数定義位置を`if __name__ == "__main__":`ブロックより前へ移動し、
2026-07-09 21:54以降3日間続いていたNameErrorを解消。GitHub Actionsの
"Run HypeCore Pipeline"失敗により"Commit and push"ステップがスキップされ、
週次自動更新が沈黙的に空振りしていた本番障害を解消。実機実行
（`python hypecore.py PLTR`）でNameErrorが発生せず終了コード0・
tickers.json自己再生成（updated_at最新化・103銘柄一致維持）を確認。
副次発見のdocs/index.html側の形式不一致バグを
[[HYPECORE-DASHBOARD-COUNT-BUG-1]]として新規登録。詳細はBACKLOG_DONE.md参照）

最終更新: 2026-07-12（同日11回目: HYPECORE-ZS-EPS-STALE-1完了。
実装前提の再確認で、RKLBはhypecore=true（前回セッションでの調査ミスにより
hypecore=falseと誤登録していた）と判明したためRKLB分は対応不要と判断・
訂正。ZSはeps=falseを確認済みのため`docs/value-monitor/adjusted_eps_analyzer/data/ZS/`
のみ削除。実機検証で発見した`hypecore.py::_save_tickers_index()`の既存
NameErrorバグ（`__main__`ブロック内の呼び出しが関数定義より前にあるため
常に失敗）を[[HYPECORE-SAVE-INDEX-NAMEERROR-1]]として新規登録。詳細は
BACKLOG_DONE.md参照）

最終更新: 2026-07-12（同日10回目: FLAG-CONSUMER-AUDIT-3・STALE-REPORT-CLEANUP-1
完了。hypecore.py --batch/単体指定・catalyst.py --ticker・
adjusted_eps_analyzer/pipeline.py --ticker の3箇所で、FLAG-CONSUMER-AUDIT-2と
同型（CLI引数明示指定時のフラグ検証バイパス）の構造的ギャップを発見・修正
（_filter_hypecore_tickers()・_filter_eps_tickers()を新設）。
dcf_validity_checker.pyの同型ギャップは読み取り専用診断ツールのため意図的に
未修正と判断。RKLB・ZS双方のTANUKI VALUATION残存ファイル（report.txt・
latest.json・history.json・history/）を削除（score_history.jsonは過去実績
データとして保持）。副次発見をHYPECORE-ZS-EPS-STALE-1として新規登録。
詳細はBACKLOG_DONE.md参照）

最終更新: 2026-07-12（同日9回目: QUALITY-GATES-EPIC-1 Phase 2b-3完了。
[[SPLIT-AUTO-CHECK-1]]の実害確認調査で根本原因がsplit_history.yaml未登録では
なくEPS Analyzer独自パイプライン`extract_key_facts.py`のfact選定ロジック不整合
（SEC-TAG-FICO-CPRT-1と同型のfact競合パターン）と判明し、選定ロジックを
「filed日最新優先」に統一する根本修正を実施。全105銘柄で新旧比較し11銘柄の
株数系列異常是正を確認。残存する構造的ギャップを[[SPLIT-REALTIME-GAP-1]]、
副次発見のASTS異常変動を[[ASTS-SHARES-OSCILLATION-1]]として新規登録。
詳細はBACKLOG_DONE.md参照）

最終更新: 2026-07-12（同日6回目: FLAG-CONSUMER-AUDIT-2完了。
report_consistency_check.py::run_checks()・stonks-silo/pipeline.py::run()・
score_verifier.pyの残る3消費者に統一アクセサ（tickers.get_tanuki_tickers()/
get_stonks_silo_tickers()）ベースのフラグ検証を適用し、ZS-TICKERS-LEAK-1で
発見した構造的ギャップを解消。横展開未確認事項をFLAG-CONSUMER-AUDIT-3として
新規登録。詳細はBACKLOG_DONE.md参照）

最終更新: 2026-07-12（同日5回目: QUALITY-GATES-EPIC-1のゲート1を
「取得時データ検証（検知のみ）」から「複数ソース自動照合・自動補正」に
設計修正。単一ソース依存の思考停止だったと認識し、検知止まりではなく
自動補正までをスコープに含めるようPhase 2の説明も更新。ゲート2・3は
「検知」ではなく「予防設計」（型による構造的な間違え防止）であることを
明示する注記を追加。詳細は本セクション末尾の「追記（2026-07-12 同日5回目）」参照）

最終更新: 2026-07-12（同日4回目: QUALITY-GATES-EPIC-1のPhase 1
（全テスト実行化・WARN確認済み台帳導入）が完了。CLAUDE_CODE_START.mdのStep 2を
test_pipeline_logic.py単体からtests/全体実行に変更、config/warn_acknowledged.json
新設・report_consistency_check.pyにannotate_warn()/load_warn_ledger()追加。
次はPhase 2（ゲート1: 取得時データ検証）。詳細は本セクション末尾の
「追記（2026-07-12 同日4回目）」参照）

最終更新: 2026-07-12（同日3回目: QUALITY-GATES-EPIC-1（バグ根絶に向けた
5段階品質ゲート導入）を優先度：最高で新規登録し、既存タスク（ARCH-DATA-1・
REGISTER-FLOW-REDESIGN-1・PREFLIGHT-CHECK-1・PREVENT-5・TICKER-AUDIT-1・
LLY-CAPEX-STALE-1等）をゲート0〜4配下の統合マッピングとして整理。
TEST-IV-FORMULA-ALPHA-1とTEST-STALE-IV-1の重複登録を発見しTEST-STALE-IV-1に
統合（優先度は低→中に格上げ）、TEST-IV-FORMULA-ALPHA-1は削除。
詳細は本セクション末尾の「追記（2026-07-12 同日3回目）」参照）

最終更新: 2026-07-11（セッション最終ブラッシュアップ: PREVENT-5・TICKER-AUDIT-1・
TICKER-SOURCE-UNIFY-1・REGISTER-FLOW-REDESIGN-1・PREFLIGHT-CHECK-1
（いずれも優先度：中）が「## 優先度：低」セクション配下に誤配置されていた
構造的不整合を修正し「## 優先度：中」セクション末尾へ移動。全55項目のID・
本文を保持したまま再配置したことを検証済み。銘柄リスト参照の一元化調査を
実施しTICKER-SOURCE-UNIFY-1を新規登録。registration_validator.py・
adjusted_eps_analyzer/pipeline.pyのmonitor_tickers.yaml誤参照2件を確定、
common/sec_data/tickers.pyが既存の未活用統一ユーティリティであることを特定。
REGISTER-FLOW-REDESIGN-1にP1/P4の同時導入経緯（git履歴確認）・
system_health.py日次アラート見落としを追記、TICKER-AUDIT-1・
CIK-ORPHAN-FLAGS-1・PREFLIGHT-CHECK-1に相互参照追記）

追記（2026-07-11 同日中）: TICKER-SOURCE-UNIFY-1の対応方針1・2
（adjusted_eps_analyzer/pipeline.py・registration_validator.pyの
monitor_tickers.yaml誤参照2件）をコミット`ba2cfef42`で修正・完了。
対応方針3（他呼び出し箇所のtickers.py経由統一）は未着手のため
エントリはBACKLOG.mdに残置。REGISTER-FLOW-REDESIGN-1の対応方針1も
同一修正のため完了注記を追記、CIK-ORPHAN-FLAGS-1に本修正で新規検出
されるようになったBXの追記を反映。

追記（2026-07-11 同日3回目）: TICKER-SOURCE-UNIFY-1の対応方針3
（tanuki_valuation/pipeline.py・stonks-silo/pipeline.py・
common/screening配下2スクリプトの計4ファイル）をコミット`b41b447d6`で
完了。横断調査でhypecore.pyが既に移行済みと判明したため訂正を反映
（「1箇所のみ採用」の記述を「2箇所」に修正）。対応方針1・2・3すべて完了・
残作業なしとなったが、エントリの完全クローズはKoichiさんの判断待ちのため
保留。新規発見のcommon/sec_data/config.py重複ユーティリティ問題を
TICKER-SOURCE-CONFIG-DUP-1として新規登録。

追記（2026-07-11 同日4回目）: TICKER-SOURCE-UNIFY-1は対応方針1・2・3すべて
完了・残作業なしとなったため、エントリ全文（対応方針1・2・3の完了注記・
検証結果セクションを含む）をBACKLOG.mdからBACKLOG_DONE.mdへ完全移動した。
移動に伴い、BACKLOG.md内で本エントリを参照していた他エントリ
（CIK-ORPHAN-FLAGS-1・TICKER-AUDIT-1・REGISTER-FLOW-REDESIGN-1・
PREFLIGHT-CHECK-1・TICKER-SOURCE-CONFIG-DUP-1）のリンク表記を
「[[TICKER-SOURCE-UNIFY-1]]（完了・BACKLOG_DONE.md参照）」に更新し、
リンク切れの体裁を解消した。

追記（2026-07-11 同日5回目）: BX（Blackstone Inc.）の登録抹消（コミット
`8dde36fdc`、cik_lookup.csv 1行＋関連SECデータ73件削除）をBACKLOGに反映。
[[CIK-ORPHAN-FLAGS-1]]のBX該当箇所を解消済みに更新（ENBは未解消のまま残置）、
REGISTER-FLOW-REDESIGN-1の分類記載のBXを取り消し線で解消済み表示に更新、
BACKLOG_DONE.md内のEPS-BX-1に対象消滅の追記、BX完全削除自体を新規
BACKLOG_DONE.mdエントリとして記録。TANUKI-FIN-2（JPM・GS対象）にBXの
記載はなく対応不要と確認済み。

追記（2026-07-11 同日6回目）: GROWTH-FLOOR-VERDICT-1（コミット`8df1f1172`）が
完了したため、エントリ全文（実装着手前調査・実装完了・検証結果を含む）を
BACKLOG.mdからBACKLOG_DONE.mdへ完全移動した。同じ2026-07-10格上げ組の
[[DCF-REL-SYNC-1]]に状況更新（GROWTH-FLOOR-VERDICT-1完了・本タスクは未着手のまま
残置）を追記。

追記（2026-07-11 同日7回目・セッション最終ブラッシュアップ）: [[DCF-REL-SYNC-1]]
実装検討を進め、以下を実施：①Policy Bの`transient_found`/`action`取り違えバグを
発見・分離し[[TANUKI-POLICYB-FIX-1]]として先行修正・完了（コミット`327982770`）、
②`FCFOutlierResult`に`deviation_pct`フィールドを追加しreport.txt表示に反映
（コミット`b5c91180d`。当初追加した200%安全弁は対象母集団0件と判明し削除・
シンプル化）、③調査過程で新規発見した[[FCF-OUTLIER-QUAL-1]]（一過性費用の
説明妥当性の定性評価・優先度未定）・[[SECTOR-FCF-RATE-BROKEN-1]]（FCF実力推定の
sector取得経路破損・優先度中）を新規登録。DCF-REL-SYNC-1本体は
「Policy Bのexcluded分岐の扱い」「Policy A未カバー範囲（ENTG/RMBS等）への対応」
の2点が未決着のまま次回セッション持ち越し。

追記（2026-07-11 同日8回目）: DCF-REL-SYNC-1「Policy A未カバー範囲」の調査を
進め、ENTG/RMBSはEPS Analyzerデータ未生成によるstale状態（再生成のみで解消）と
判明する一方、真に構造的な未カバー範囲（BKNG: BUY・乖離36%未説明、RBRK: 241%
乖離）を新規発見し[[POLICYB-GATE-FIX-1]]として分離・修正・完了（コミット未反映の
場合はBACKLOG_DONE.md参照）。修正過程で「floor_applied>0でもfcf_estimation.applied
=Trueなら実際のDCFはconversion-rate推定値を使う」という別の回帰リスク
（BROS/CEG/SOFI/SPIR型）も発見し同時に修正済み。全銘柄再生成・pytest 131件・
report_consistency_check NG=0を確認済み。横断調査で新たに
[[GROWTH-SANITY-CLASS-SYNC-1]]（growth_sanity.verdictとClassification未連動、
MO/LOAR/XOMのFLOOR_HIT_REVIEW）を優先度：高で新規登録。

追記（2026-07-11 同日9回目）: DCF-REL-SYNC-1の未決着点①（Policy Bの`excluded`分岐の
扱い）を再調査した結果、POLICYB-GATE-FIX-1でPolicy Bの呼び出しゲートが変わったことで
`excluded`分岐が副次的に到達可能になっていたと判明（AMZN/COHRの2銘柄で実際に機能）。
当初確定していた「デッドコードとして簡略化」の方針は撤回し現状維持に訂正した上で、
DCF-REL-SYNC-1本体を**完全クローズ**しBACKLOG.mdからBACKLOG_DONE.mdへ全文移動した
（未決着点①②とも解消済みのため）。移動に伴い、BACKLOG.md内で本エントリを参照していた
他エントリ（GROWTH-SANITY-CLASS-SYNC-1・FCF-OUTLIER-QUAL-1・SECTOR-FCF-RATE-BROKEN-1）
のリンク表記を「[[DCF-REL-SYNC-1]]（完了・BACKLOG_DONE.md参照）」に更新した。

追記（2026-07-11 同日10回目・セッション最終）: POLICYB-GATE-FIX-1の3コミットを
push（コンフリクトなし）。[[GROWTH-SANITY-CLASS-SYNC-1]]実装前調査中に
`calculate_fcf_cagr()`のCAGR計算式符号反転バグを発見し[[GROWTH-CAGR-SIGN-1]]
として分離・修正・コミット（`b09757ee5`/`41c95bf3d`）。MO/XOMのIV急変動を
一次データで追跡した結果、TTM系列構築時の四半期完全性チェック不足
（全105銘柄中94銘柄でfcf_list_rawへ不完全TTM値が混入）を発見し
[[TTM-QUARTERS-CHECK-1]]として優先度：高で新規登録。GROWTH-CAGR-SIGN-1の
全銘柄再生成は同タスクの対応方針確定まで保留。
完了済み項目は BACKLOG_DONE.md にアーカイブ

追記（2026-07-12）: [[TTM-QUARTERS-CHECK-1]]（案1・quarters_used>=4フィルタ）と
[[GROWTH-CAGR-SIGN-1]]（保留中だった全銘柄再生成）を完了し、両エントリを
BACKLOG_DONE.mdへ移動した。実装過程でCRWV/CONの計算失敗（TTM点数が年次実績
より少ないのに優先され`min_fcf_years`未満でエラー）を自己誘発・同一タスク内で
修正（`_select_fcf_source()`新設）。105銘柄フルバッチ再生成完了（成功100/
失敗0）。Classification変化14銘柄・fcf_outlier.detected変化13銘柄・
growth_sanity.verdict変化5銘柄（詳細はBACKLOG_DONE.md参照）。
[[GROWTH-SANITY-CLASS-SYNC-1]]にMOのfloor_hit再発の状況更新を追記。
副産物として発見した[[LLY-CAPEX-STALE-1]]（LLY CapEx四半期取得バグ）・
[[TEST-IV-FORMULA-ALPHA-1]]（test_iv_formula.pyのALPHA-REDESIGN-1後未更新、
MSFT/NVDA既存2件失敗）を優先度：中で新規登録。

追記（2026-07-12 同日2回目）: [[GROWTH-SANITY-CLASS-SYNC-1]]の設計を再検討し、
「verdictをClassificationに丸めて反映する」単発対応は不採用と判断。
信頼性が崩れうる段階を段階0（データ完全性）・段階1（成長率算出）・
段階2（FCF/DCF計算）の3段階に整理した上で、各段階の「信頼できない」事象を
可視化前に「解消可能（バグ）」と「構造的に解消不能」へ切り分ける方針を
新たに追加し、[[TRUST-SUMMARY-EPIC-1]]として優先度：高で新規登録した
（実装は未着手、次回セッションで設計方針を固めてから着手）。
[[GROWTH-SANITY-CLASS-SYNC-1]]は本EPICの段階1担当として位置づけを更新。

追記（2026-07-12 同日3回目）: セッション振り返り議論で、過去1ヶ月の主要バグが
共通して「発見手段が別作業中の偶然」に依存し機械的ゲートが存在しないことが
根本原因と判明したため、[[QUALITY-GATES-EPIC-1]]（バグ根絶に向けた5段階品質
ゲート：ゲート0登録適格性・ゲート1取得時データ検証・ゲート2正規化契約・
ゲート3計算式検証・ゲート4出力整合＋回帰）を優先度：最高で新規登録した。
[[ARCH-DATA-1]]・[[REGISTER-FLOW-REDESIGN-1]]・[[PREFLIGHT-CHECK-1]]・
[[PREVENT-5]]・[[TICKER-AUDIT-1]]・[[LLY-CAPEX-STALE-1]]等の既存タスクを
ゲート0〜4配下の統合マッピングとして整理し、[[TRUST-SUMMARY-EPIC-1]]は
本EPIC完了後の再評価対象（Phase 5）と位置づけた。

同日中に[[TEST-IV-FORMULA-ALPHA-1]]（本日新規登録）と[[TEST-STALE-IV-1]]
（2026-07-02発見・先行登録済み）が同一バグの重複登録であることが判明したため、
先行するTEST-STALE-IV-1を正式エントリとして残し優先度を低→中に格上げ、
TEST-IV-FORMULA-ALPHA-1は削除した。

追記（2026-07-12 同日4回目）: [[QUALITY-GATES-EPIC-1]]のPhase 1
（即時・低コスト施策）が完了した。CLAUDE_CODE_START.mdのStep 2・
「よく使うコマンド」内pytest実行の2箇所をtest_pipeline_logic.py単体から
tests/全体実行に変更（既知例外[[TEST-STALE-IV-1]]のMSFT/NVDAを明記、
全体実行で新規失敗なしを確認：204 passed/2 known failed）。
report_consistency_check.pyにWARN確認済み台帳機能を追加し、
`config/warn_acknowledged.json`に既知WARN3件（ELF WARN-10、MO/XOM WARN-20）を
事前登録。未登録WARNは`[🆕未確認 WARN-N ...]`と強調表示されるようになった
（既存の非ブロッキング動作は維持）。単体テスト10件追加、全件パス。
次はPhase 2（ゲート1）に進む。

追記（2026-07-12 同日5回目）: セッション振り返りの議論で、[[QUALITY-GATES-EPIC-1]]
ゲート1の設計思想に問題があったことが判明した。「外部データは不確実だから
検知しかできない」という前提は、SEC EDGARという単一ソースへの依存を
無自覚に前提していた思考停止であり、独立した複数ソース（yfinance等）と
機械的に突合すれば、多くのケースは「検知して人間に投げる」のではなく
「取り込む前に自動で弾く・補正する」構造にできると整理し直した。ゲート1を
「取得時データ検証（検知のみ）」から「複数ソース自動照合・自動補正」に
名称・内容とも修正し、タグ取得ミス（KLAC/FICO/CPRT型）・同一値の使い回し
（LLY型CapEx欠損）・株式分割見逃しの3パターンを自動補正対象として明記。
Phase 2の説明も「取得時検証6項目の実装」から「複数ソース自動照合・
自動補正の実装（検知止まりではなく自動補正までをスコープに含める）」に
更新した。

あわせて、ゲート2（正規化契約）・ゲート3（計算式検証）は外部データの
不確実性への対処ではなく自分たちのコード内の規約違反を対象とする
「予防設計」（型による構造的な間違え防止）であり、実行時の検知を行う
ゲート1とは性質が異なることを明示する注記を追加した。

---

## 📌 このバックログの読み方（2026-06-19 統合で追加）

前回までのバックログは個別バグ・個別画面の課題を1件1項目で並列管理しており、
94件超まで肥大化していた。分析の結果、その多くが少数の**横断的パターン**に
起因することが判明したため、今回以下の方針で再構成した。

1. **「個別画面の表示崩れ」90件以上 → 6つの横断課題（EPIC）に統合**
   個別チケットは各EPICの「対象一覧」に格下げし、EPIC単位で一括対応する。
   1件ずつ直すと作業コストが線形に積み上がるが、共通コンポーネント化すれば
   1回の実装で全画面に波及する。
2. **「個別バグ」は引き続き個別管理**（データ不整合・計算ロジック誤り等、
   汎用化できない性質のもの）
3. **アーキテクチャ課題（ARCH-DATA-1 / BUG-SCORE-SYNC-1根本解決）を「高」に格上げ**
   個別バグの多くがこの2つに起因しており、先送りするほど利息が複利で積み上がる
   技術的負債である。詳細は下部「開発方針メモ」参照。

---

## 優先度：高

（[[DUPLICATE-RULES-ZERO-EPIC-1]]は2026-12-10、終わりの条件〈2026-12-10 時点の検出式で二重0・読み手の決まっていない出力0〉を満たして完了、BACKLOG_DONE.md「2026-12-10（完了）」参照。続きの TTM の窓〈profitability・rotce〉は 2026-12-11 に ID -6 で公開済み、FINDINGS.md の行は「済」）

（[[MACRODATA-FRED-IMPORT-PATH-1]]は2026-11-01、次回の確認手順16の確認〈Macro Data Update 成功25件・System Health ✅・MACRO PULSEとMarket PulseのFREDの日付〉で完了、BACKLOG_DONE.md「2026-11-01（完了）」参照）

---

（[[OUTPUT-INVENTORY-CHECK-1]]〈R-A〉は2026-10-23、11層の段階1〜3と終わりの見直しが済んで完了、BACKLOG_DONE.md「2026-10-23（完了）」参照）
（[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]〈R-E1〉は2026-10-23、取引日・休場日・暫定の足・S&P500の構成銘柄をcalendar_universe.pyにまとめて完了、BACKLOG_DONE.md「2026-10-23（完了）」参照）
（[[HOLDINGS-SINGLE-SOURCE-1]]は2026-10-23、保有の正をportfolio.jsonにしdiscover_config.jsonを消して完了、BACKLOG_DONE.md「2026-10-23（完了）」参照。本番の画面の目視はCLAUDE_CODE_START.mdの次回の確認手順12）

（[[SEC-FETCH-CACHE-MTIME-CI-1]]は2026-10-10、submissionsで新しい提出を検知してcompany_factsを取り直す方式に変更して完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[SYSHEALTH-CRONRUNS-GUARD-CANCELLED-1]]は2026-10-12、本番の実行・画面で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[SYSHEALTH-CRONRUNS-NEVER-RUN-1]]は2026-10-14、本番の実行で確認して完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[TICKER-EXCEPTION-LEDGER-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[MARKETPULSE-CALENDAR-ECON-FETCH-1]]は2026-11-03、次回の確認手順17の3項目を11-03 06:33 JSTのエントリで満たして完了、BACKLOG_DONE.md「2026-11-03（完了）」参照）

---

（[[FCF-DEFINITION-SINGLE-SOURCE-1]]は2026-11-04、段5cの公開と段5d〈parserの四半期・normalizedのCapExを書かない〉で段1〜5すべて済、BACKLOG_DONE.md「2026-11-04（完了）」参照）

---

（[[SYSHEALTH-SEVERITY-MISMATCH-1]]は2026-11-03、KoichiさんがDiscordの本文を確かめて（次回の確認手順2）完了、BACKLOG_DONE.md「2026-11-03（完了）」参照）

---

（[[TAIL-CTRL-WEEKLY-NOOP-POSITIONS-INDEX-1]]は2026-10-14、本番の実行で確認して完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[MACRO-PULSE-SLOT-ROWS-1]]は2026-10-28、本番の確認で完了、BACKLOG_DONE.md「2026-10-28（完了）」参照）

---

（[[EPS-SILENT-TICKER-FAILURE-1]]は2026-10-19、本番の確認で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[SEC-XOM-CIK-HOLDING-REORG-1]]は2026-10-14、本番の実行で確認して完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]は2026-10-19、本番の確認で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[LAYER3-RETENTION-PERIOD-1]]は2026-10-19、確認で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[LAYER3-TAG-SELECTION-WINDOW-DEPENDENT-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[TTM-STALE-QUARTER-IN-WINDOW-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[NORMALIZED-FALLBACK-WINDOW-DEPENDENT-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[LAYER3-STALE-LATEST-VALUE-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[GROWTH-SANITY-CONTINUITY-1]]は2026-11-06、段1・段2を実装・公開済みで完了、BACKLOG_DONE.md「2026-11-06（完了）」参照）

---

### [LAYER3-RETENTION-ANCHOR-1] Layer3 の保持期間の起点を「今日」から「銘柄の最新の決算期末」に替える（日付が進むだけで NG-31 が出る問題の根治）
**型・処置:** 修正（値は変えない。ファイルの範囲は古い期が増えうる）
**優先度:** 高
**分類:** SEC データ基盤（Layer3・保持期間）。[[LAYER3-RETENTION-PERIOD-1]] の続き
**登録日:** 2026-12-27
**着手条件:** なし（Koichi 決定 2026-12-27。12-27 の 21:00 JST より前に push。理論株価・判定が1銘柄でも変われば止める）

#### 内容
- `quarterly.py::_process_entries` が「今日 − 年数×365日」で四半期・年次を切るため、日付が進むだけで古い期が外れ、CHECK-31（NG-31）が保存済みファイルとの不一致を出す。NG は手元の push だけでなく TANUKI・Stonks Silo・EPS の自動公開も止める（12-29 の朝から次の日曜まで止まる見込みだった。FINDINGS.md の NG-31 の行）
- **規則（全銘柄共通・例外なし）**: 起点 = その銘柄の company_facts の 10-K・10-Q の報告期末のうち最新の日。銘柄ごとに1つ（タグごとに求めない）。表紙の日付（dei）と提出日より後の期末は使わない。起点を求める関数は `retention.py::retention_anchor` の1か所。年数（QUARTERLY_YEARS・ANNUAL_YEARS）は変えない。起点が求められないときは今日に戻さずエラー（`RetentionAnchorError`）
- 入口は `build_raw_table`（quarterly.py）と `build_ticker_store`（layer3_builder.py）の2つ。中の `_process_entries` は `anchor_scope` で決まった起点を読む
- **今日（today）を読む箇所の洗い出し〔2026-12-27〕**:

| 箇所 | 決定 | 理由 |
|---|---|---|
| `quarterly.py::_process_entries` の切り日（四半期7年・年次14年） | **替えた**（起点＝銘柄の最新の決算期末） | 日付が進むだけで古い期が外れ、NG-31 が出ていた本体 |
| `quarterly.py` の `_selection_entries`（選び直しの判定用の5年・6年） | 起点だけ替わる（同じ `_process_entries` を通る） | 判定の窓も日付で動いていた。年数は変えない |
| `quarterly.py::earliest_filed_by_period`（100年） | 替えない（期間で切らない扱い） | 切らないので起点が要らない。first_filed の最小を取るだけ |
| `layer3_builder.py` の `_process_entries` 呼び出し（2か所） | 入口の `anchor_scope` に任せる | 起点を1か所で決め、中では引数で運ばない |
| `instance_reader.py:269` の `_in_gap_window`（入らない提出を読む窓） | 替えない | 取得側の窓で、足した行は `instance_facts.json` に残り company_facts に入る。Layer3 の出力は company_facts だけから作られ、日付に依らない。窓の外の古い穴は取らないだけで、すでに取ったものは消えない。company_facts の無い取得前の銘柄では起点を求められない |
| `bs_identity.py:382`・`layer3_files.py:373` | すでに「その銘柄の最新の年」基準 | 今日を読んでいない |
| `q4_implied.py:285`（会計年度の期末が今日より先なら Q4 を作らない） | 替えない | 保持期間ではなく、まだ終わっていない年度を作らないための時刻の確認 |
| `registration_validator.py:56`・`fetcher.py`（ファイルの古さ）・`freshness.py` | 替えない | 保持期間ではない（登録の検査・キャッシュの鮮度・遅れ日数）。今日が意味を持つ |

- **実装〔2026-12-27〕**: `retention.py` に `retention_anchor`（起点を求める1か所。dei・提出日より後の期末は除く。求められなければ `RetentionAnchorError`）・`cutoffs`・`anchor_scope`・`current_anchor`。`_process_entries` は起点が決まっていなければ今日に戻さずエラー。テストは `tests/test_retention_anchor.py`〔15件。日付を 12-27〜2028-01-01 の7通りに進めた別プロセスで、AAPL の raw table と Layer3 store が同じ値になること、新しい四半期が入ったときだけ範囲が1四半期動くこと、起点が無いときのエラー〕。入口を通らず内部の関数を直に呼ぶ既存のテストは `tests/conftest.py` の既定で起点を今日にそろえた（`no_default_anchor` の印で外せる）
- **前後の比較〔2026-12-27、全124銘柄〕**: 理論株価・判定・スコア・推奨成長率の変化 **0**（TANUKI 122銘柄、sim の chain 前後）。HypeCore の `_poc.json` 124 は全部同一〔stage を含む〕。TANUKI の出力の差は CAKE の `moat_score` の 0.4258→0.4259 だけ〔成分の丸め。判定・理論株価は同じ〕。EPS・Stonks Silo は同じ Layer3 の store を読むので、store の前後で比べた〔build_ticker_store を 今日の起点＝従来 と 新しい起点で比較〕: 追加された期 800・消えた期 0・値が変わった既存の期 34〔AAPL・LITE・WDC ほか4銘柄。いずれも従来の窓の端の四半期〈2019-12〜2020-09 の YTD の差し引きの材料が窓の外だった〉で、読み手が使う直近の範囲の外〕。ファイル: 年次・四半期 新しい期 17〔annual 1・quarterly 16〕・既存の期のファイルの変化 11〔窓の端の2020年の四半期。欠けていた値が入る。既存の値が変わったのは AAPL・LITE・LRCX・WDC の2020年の四半期の4ファイル〔LRCX の D&A 16.2M→64.7M など。窓の端で差し引きの材料が欠けていた値〕〕・normalized 46・ttm 2〔RCAT の最古の点に四半期が1つ増え、WDC の最古に近い点の買い戻しが 0 から欠けに〕。ほか200ファイルは丸め・時刻だけで戻した

### [ANNUAL-BASIS-GENERATION-1] 年次の売上 CAGR と FCF の5点平均が、分社の前後の基準で混ざる（GE の理論株価 103.73 は低めに出る既知の問題）
**型・処置:** 修正（method_change が要る）
**優先度:** 高
**分類:** TANUKI VALUATION（成長率・FCF の基準）。[[BASIS-GENERATION-TTM-1]] の考え方を年次の系列へ広げる
**登録日:** 2026-12-26
**着手条件:** **次の作業。[[UNIVERSE-REBALANCE-2026Q4-1]] の MELI・FIG の登録より先に行う**（Koichi 決定 2026-12-26）。STEP 0〔調査だけ〕は 2026-12-26 に始めた

#### 内容
- GE の理論株価 103.73 は、分社前の基準の年が成長率と FCF に混ざるため**低めに出ている。既知の問題として、直すまで残す**。判定〔HOLD〕と帯〔割高〕は、直した場合でも変わらない見込み〔2026-12-26 の GE の latest.json で確認〕。
- **a. 分社前の基準の混在〔影響あり〕**: ①売上の年次の並び〔十億ドル〕2020 79.6・2021 74.2・2022 76.6〔分社前に提出〕・2023 35.3・2024 38.7・2025 45.9〔分社後〕。3年 CAGR −15.7%・5年 CAGR −10.4%。負は 0 に切り上げて平均に入り、TTM の伸び〔+19.6%〕の上限も 10% に下げる。推奨成長率 `recommended_g`〔逓減の終点〕は 5.2%。2022 年を組み替え後〔29,139M〕に置くと 3年 CAGR +16.3%・`recommended_g` 11.7%。②FCF の5点平均〔TTM の9月末〕は 7,992／6,656／6,700／6,864／**1,371**百万ドルで、最古の 1,371 は 2022-09-30 の TTM〔売上 61.6B、分社前の基準〕。外した4点の平均 7,053 は 5点平均 5,917 より 19% 高い。同じ5点でも `profitability.json` の FCF の点〔6,420／5,411／2,285 など〕と値が違う〔層によって基準の世代が違う〕。
- **b. FY2025 の営業利益が取れない〔影響あり、値は推定〕**: GE は営業利益の XBRL タグが無く、再構成も妥当性ガードで不採用〔WARN-35〕。Moat Score から ROIC が除かれ〔n_present 2〕、粗利率と FCF マージンだけで 0.349、成長期間は 5年。ROIC が入ると 6〜7年になりうる〔ROIC 約25%で6年、約40%で7年。GE の実際の ROIC は営業利益が無く不明。25% は概算〕。`profitability.json` も TTM 営業利益 null・収益の段階「区分なし」。
- **理論株価への影響の大きさ**〔DCF を再現して計算。現状の 103.73 は完全に再現〕: 現状 103.73／成長率だけそろえる〔終点 11.7%〕118.89〔+14.6%〕／FCF だけ 2022 の点を外す 125.60〔+21.1%〕／両方 143.68〔+38.5%〕。b は成長期間 6年で 109.57〔+5.6%〕・7年で 115.47〔+11.3%〕、a と合わせて 128.32〜138.02。現在株価 360.12 に対し最大でも upside 約 −60%で、帯は「割高」のまま。funda_score〔今 25〕は再計算しないと分からない。
- **案1〔次の作業〕**: 年次の売上 CAGR と FCF の5点平均の基準をそろえる。各年を「最新の提出の値」で作る〔WARN-64 の「今」の値〕か、分社の前後を世代で分ける〔[[BASIS-GENERATION-TTM-1]] と同じ考え方〕。HON の分社後の基準の混在〔案A、12-25〕と同じ型。**同じずれのある銘柄の一覧と、直した場合の理論株価・判定の変化〔全銘柄の前後比較〕を先に出す**〔STEP 0。実装はその報告の後〕。method_change が要る〔ID は実装のときに足す〕。
- **案1 実装済み〔2026-12-26、push 済み。`7b25863ce9`。WDC・NVT・APP の前後の値は Koichi が確認済み〕**: 規則〔`common/sec_data/basis_generation.py`〕=①組み替えの日 R〔basis_mix の②きっかけの最新の申告から③の連鎖でさかのぼった提出日。四半期のきっかけが無く年次の売上だけが組み替わった NVT 型は年次の組み替えの申告から。今の4四半期が混在していなくても出す〕、②年次の売上は各年について Layer3 の今の値の申告が R 以降ならその値に置き換え、R より前か Layer3 に無い年は外す、③FCF の TTM の点は4四半期〔売上・営業CF・CapEx〕のどれかの申告が R より前なら外す、④点が3点に足りなければ営業CF・CapEx の年次の値の申告がどちらも R 以降の年だけの年次 FCF〔`fcf.free_cash_flow`〕、それでも3点に足りなければ理論株価を出さない〔HON と同じ扱い・WATCH 固定。Funda_Score は通常どおり。古い基準の混ざった年次の一覧には切り替えない〕。画面〔stock.html〕に「組み替えの基準をそろえて計算しています」と外した年・点を出し、理論株価を出さないときは理由〔`basis_mix.detail`・`basis_recast_pending.label`〕を出す。latest.json の新しいキーは `basis_generation`。method_change に ANNUAL-BASIS-GENERATION-1 を scope 7銘柄で記録〔次の TANUKI の公開で🛠が出る〕。テストは `tests/test_basis_generation.py` 25件。
- **後続の直し〔2026-12-26、push 済み〕**: 理論株価が None のときの扱い〔TAIL のレビューのプロンプトとシナリオは 0 に置き換えず「理論株価なし（理由）」、System Health の必須フィールド欠損は `basis_recast_pending` の印がある HON・APP を数えない、理由の注の点の数を実際の数に〕。`common/iv_withheld.py`・`tests/test_iv_withheld_none.py` 16件。
- **APP の理論株価を早く戻せるかの調べ〔2026-12-26、試算のみ・直していない〕**: ①FY2023・FY2024 の営業CFは申告が 2026-02-19 で R 以降。外れた理由は CapEx〔PaymentsToAcquirePropertyPlantAndEquipment の申告が 2025-02-27 で止まっている〕だけ。②FY2025 の 10-K の原文: 営業CFは 1,061.5M〔FY2023〕・2,099.0M〔FY2024〕・3,971.1M〔FY2025〕で、**全期間が継続事業と非継続事業〔売却した Apps 事業〕の合算**〔元の申告と同じ値で、組み替えられていない〕。CapEx はキャッシュフロー計算書に行が無く、MD&A の表に 4.246M〔FY2023〕・4.776M〔FY2024〕・0.473M〔FY2025〕〔Layer3 の FY2025 の 0 は「行が無い」ためで、本当のゼロではない。営業CFの 0.01% 未満〕。③「CapEx が営業CFの 1% 未満なら CapEx の申告が古くてもその年を使う」を置くと、APP だけが変わる〔組み替えのある8銘柄の年次の一覧のうち。FY2023 0.40%・FY2024 0.23%〕: 年次が FY2023〜FY2025 の3点になり理論株価が 639.96〔乖離 +26.6%・割安の帯・WATCH〔BUY の条件の timing 50 に届かず 35〕・推奨成長率 39.2%・基数 3.03B〕で戻る〔案1の前は 871.28・BUY〕。**ただしこの3点の営業CFは Apps を含み、売上は含まない**〔FCF マージン 57〜72% に高く出る〕ので、基準の世代をそろえる目的に反する。例外を置くなら、先に営業CFが継続事業か〔非継続事業の営業CFの開示〕を見る必要がある。純粋な継続事業の TTM の点は 2026-09-30 の1点だけで、3点そろうのは 2028 年11月ごろ。**例外は置かない案を推す**〔FINDINGS 2026-12-26 の2行〕。
- **営業CFの基準の調べ〔2026-12-26、8銘柄・原文と XBRL で確認〕**: 継続事業だけ＝GE〔4,609／5,817／8,543M〕・NVT〔422.2／501.0／649.0M〕・HON〔4,459／5,112／6,075M〕〔投資CFに非継続事業の行があり、`ocf_basis` が継続事業のタグを使う〕。合算＝**WDC**〔Sandisk を含む。「非継続事業のキャッシュフローは分けていない」と原文〕・**APP**〔Apps を含む〕。非継続が無い＝HWM。影響が小さい＝APLD〔非継続は Ekso だけで純損失 1.0M、営業CFの約1%〕。RCAT は総額のタグが FY2024 以降に無く、継続事業のタグだけ〔直した: `317cbb2f40`〕。**WDC −4.6%〔276.83→264.09、HOLD・割高のまま〕と APP 586.55〔+16.0%、割安、WATCH〕は、非継続事業の営業CFを間接法で見積もった目安**〔純損益＋減価償却＋SBC＋設備投資から。開示された値ではない〕で、反映していない。
- **直す案の比較〔2026-12-26〕**: A=例外を置いて APP を戻す〔CapEx が営業CFの 1% 未満なら申告が古くても使う。APP だけ 639.96 に戻るが、Apps を含む営業CFで売上は含まず、基準の世代をそろえる目的に反するので置かない〕／B=**印だけ出す**〔営業CFに売却・分社の事業を含む期を画面と report に出す。値は変えない〕／C=非継続事業の営業CFを見積もって差し引く〔開示が無く見積もりの誤差が理論株価に入る〕／D=該当の点を落とす〔WDC・APP で点が足りなくなり理論株価が出なくなる〕。**B を選んだ理由**: 開示されていない値を作らず、A〜D のどれより影響の読み違いが小さい。判断は表示で読み手に渡す。
- **印（案B）実装済み〔2026-12-26、push 済み。`6185cb2dd5`〕**: `common/sec_data/disc_ops_ocf.py`〔規則はここ1か所〕・`config/disc_ops_revenue_text.json`〔タグが無い銘柄の 10-K の本文の売上と出典〕・latest.json の `ocf_includes_discontinued`・stock.html の黄色の枠・report.txt の「営業CFに非継続事業を含む ⚠️」の行。**表示だけ**で、全120銘柄の前後で理論株価・スコア・判定・推奨成長率の差は 0〔差は calculation_date・iv_move の時刻と新しいキーだけ〕。**決めた基準〔Koichi 2026-12-26〕**: ①計算に使っている FCF の点ごとに、点の窓〔点の日付の365日前〜その日〕と重なる非継続事業の期を日数で按分して測り、**1点でも 5% 以上**なら印。重ならない期は対象にしない〔DELL の 2022-10-28 の点は窓の始まりが分社の翌日で外れる〕。②大きさは**売上**〔非継続事業の売上 ÷（連結の売上＋非継続事業の売上）。タグ DisposalGroupIncludingDiscontinuedOperationRevenue、無ければ config の 10-K の本文の値〕。売上が分からないときだけ非継続事業の純損益 ÷ 営業CF〔絶対値、売却益・損は税引後のタグがあれば除く〕。③同じ申告に非継続事業の営業CF・投資CFの行がある期は対象外〔営業CFが継続事業の値のため。AMD・GE・HON・NVT〕。同じ期は最新の申告の値〔組み替えで 0 に直された年の古い10-Qを拾わない。APLD〕。活動の終わりは、同じ年の10-Qの累計の値が年次と同じになる最初の四半期の末〔無ければ期末〕。④銘柄名での例外は無い。**印が付いた銘柄と期〔使っている点〕**: APP＝年次 FY2023 44%・FY2024 32%・FY2025 10%〔Apps、含む期は 2023-01-01〜2025-06-30〕／WDC＝FY2023 49%・FY2024 51%・FY2025 31%〔Sandisk、2022-07-02〜2025-06-27〕／JNJ＝TTM 2022-10-02 16%・2023-10-01 14%〔Kenvue、2021-01-04〜2023-10-01〕／SNPS＝TTM 2022-10-31 8%・2023-10-31 9%・2024-10-31 7%〔Software Integrity、2021-11-01〜2024-10-31〕。印が付かない: AVGO〔売上の約1.7%〕・APLD〔Ekso の売上 385千ドル、2026-08 期 2,597千ドル〕・AMD〔営業CFが継続事業の値。ZT Systems の非継続事業の売上は 10-K に開示が無い〕・DELL〔重ならない〕。**出典**: APP FY2025 10-K 注記〔Apps の売上 1,441／1,485／641M〕・WDC FY2025 10-K 注記3〔Sandisk の売上 6,063／6,686／4,361M、「非継続事業のキャッシュフローは分けていない」〕・SNPS FY2024 10-K 注記3〔Software Integrity の売上 465.8／524.6／468.7M、MD&A「連結キャッシュフローは Software Integrity を含む」〕・JNJ はタグ〔15.0B／15.0B／10.0B〕・APLD FY2026 10-K・2026-08 期 10-Q の Ekso の注記。画面は stock.html の黄色の枠〔例: WDC「FCFの点 2024-06-28: 非継続事業の売上の割合 約51%（含む期: …）」〕。
- **前提を確かめてから使う値の注意の印を出した〔2026-12-26〜27、MELI・FIG の登録で見つかった3つの型。表示だけ・値は変えない〕**: `common/sec_data/premise_marks.py` の1か所。条件は3つ〔銘柄名の例外なし〕: ①R&D資本化の足し戻し ÷ FCFの基準 が 50%以上、②投資CFの貸出の増加〔直近の10-Kの正味〕÷ 直近の年次FCF が 25%以上、③理論株価 ÷ 株価 が 3倍以上〔「誤りではなく前提を確かめてから使う」の書き方〕。印は latest.json の `premise_marks`〔当たった条件の数字つきの文〕→ stock.html の黄色い枠・report.txt の「確認 ⚠️」行。全122銘柄の前後比較〔変更前の commit と同じデータで両方回した〕は理論株価・スコア・判定・推奨成長率の差0〔差は calculation_date だけ〕。印が付いた銘柄: ①＝COHR・IONQ・JOBY・RCAT・S・SOUN★・FIG〔7〕、②＝MELI〔62%。INTU は貸出の正味が約0.3Bで対象外、SOFI は理論株価なし〕、③＝FIG 9.4倍・SMCI 5.1・HUBS 4.9・LYFT 4.4・PAYS 4.3・MELI 4.3・NVDA★ 3.9・DUOL 3.5・TEAM 3.4・FRSH 3.3・TTD 3.3〔11〕。前回の報告と一致。**限界**: ②は保存してある cash flow の行が投資の部だけのため、貸出の増加が投資CFにある型しか拾えない〔預り金の増加が営業CFに入る型は機械では拾えない。PAYS・DASH は下の調べ〕。
- **注意の印の用語解説と MELI・FIG の公開〔2026-12-27、Koichi 決定〕**: 既存の `data-info`→`docs/common/glossary.json` に4キー〔`premise_fcf_base`・`premise_rd`・`premise_loan`・`premise_multiple`〕を足した。stock.html の印の枠は、各行の先頭に kind ごとの見出し〔R&Dの足し戻し／貸出の増加／株価の3倍以上〕を付けて ⓘ を当て、枠の見出しの行に「FCFの基準とは」を置いた〔見出しは `PREMISE_KIND_HEAD` の1か所、銘柄名の分岐なし。`tests/test_premise_marks.py` が3つの kind すべての見出しと glossary のキーを固定〕。FIG・MELI・印の無い MSFT の3画面で ⓘ の表示と390px幅で枠が崩れないことを確認〔MSFT は枠なし〕。MELI・FIG の登録〔26b8b4469c〕・印〔4c7224ad50〕・記録〔a5cabf9b6f〕・用語解説を12-27に push。NG-31 の3ファイルは作り直しの値にそろえて解消。**確認待ち**: 次の本番の TANUKI で FIG・MELI の判定が変わり〔登録時の値は EPS データが出る前〕、印が出るか。
- **②の調べ: R&D資本化〔`calculator/adjustments.py::capitalize_rd`、v8.2、2026-05-16 の commit 43fdd8dadb〕を直すかの材料〔2026-12-27。直していない〕**: 式は「調整＝当年R&D − 過去2〜3年のR&Dの平均」を FCF に足す〔3倍超の過去年は外れ値で除く〕。導入の理由は docs・BACKLOG になく、コードのコメント〔「R&Dを費用ではなく投資として扱い、FCFの過小評価を補正」〕だけ。①株式報酬の二重の足し戻し: 営業CFは株式報酬を足し戻し〔FIG FY2025 の営業CF 250.7M に株式報酬 1,364.1M を足し戻し済み〕、資本化する R&D〔FY2025 1,029.7M〕にも株式報酬 697.7M〔FY2024 511.3M〕が入る。調整 571.8M のうち 441.1M が株式報酬の増分由来〔現金のR&Dだけにすると調整は 130.7M〕。株式報酬は FCF のどこでも引いていない〔fcf_composition は表示だけ〕。②成長の二重計上: 現金のFCFは現金のR&Dをすでに引いている。調整は「成長のためのR&D〔当年−過去平均〕は継続しない」と見て足すが、その基準に売上の伸びから出した成長率を7年掛け、終価〔FIG は理論株価の約80%〕でも永続する。定常〔R&D成長3.5%〕での調整は R&D の約6.6%〔FIG なら 68M〕で、実際は 55.5%〔572M〕。FIG の理論株価に占める調整の寄与は 91.17〔69%〕。**全登録銘柄122の3通り〔今のまま／現金のR&Dだけ〔株式報酬の R&D 分は 総額×R&D÷営業費用 で按分した試算〕／資本化なし〕**: IV が変わるのは 75／81 銘柄、判定か帯が変わるのは22銘柄: ALAB・AMAT・BSY・CRWV★・DDOG・JOBY・META・RCAT・SITM・SOUN★・ZETA・DOCN・FLYW・FROG・SNPS・ORCL・CRDO・WDC・SNOW・MDB・DASH・ABNB。保有: SOUN★ は今 4.53 割安圏 WATCH → 現金のR&D・なし とも 1.64 割高 SELL、CRWV★ は 今 11.02 SELL → 現金 3.94 SELL・なし −27.32 UNDETERMINED。AVGO・NVDA・TSLA・PLTR・ONDS・CELH・SOFI・ADBE・APP は判定・帯が変わらない。3段階逓減の SMCI・NVDA も含めて回した〔SMCI は R&D 調整0〕。FIG は 133.08 → 66.4〔現金〕→ 41.9〔なし〕。**お勧め**: 現金のR&Dだけにするのは二重計上の半分〔株式報酬〕だけを直す。成長の二重計上は残るので、足し戻しをやめて〔資本化なし〕かつ必要なら別の方法で「成長のためのR&D」を扱うのが筋。どちらも規則の変更で、値が動く銘柄が75〜81、判定か帯が変わる銘柄が22あるため、チャット側の判断待ち。
- **④の調べ: 預り金・カード残高が営業CFに入る銘柄〔2026-12-27、10-Kの原文。直していない〕**: **PAYS は Paysign〔Paysafe ではない〕**。営業CFに顧客カード預り金〔Customer card funding〕の増減が入る〔FY2025 +31.9M・FY2024 +19.0M・9M2026 +57.6M・9M2025 −1.0M。TTM 2026-09 は +90.5M、2025-09 は +10.3M〕。TTM の FCF 125.1M・9.9M から除くと 34.7M・−0.3M で、基準〔直近2年平均〕は 67.5M → 17.2M。理論株価 67.60 → 17.53、判定 BUY〔割安圏 +332.8%〕→ WATCH〔割安 +12.3%〕〔試算。古い3点は除いていない〕。**ABNB**: 預り金の増減は財務CFで営業CFに入らない〔影響なし〕。**DASH**: 営業CFの「未払費用」に Dasher・加盟店への未払金の増加 567M〔FY2025、営業CF 2,431M の23%、買収で入った残高を含む上限〕。按分で除いた試算 220.53 → 165.62〔WATCH のまま〕。支払処理業者に置いた資金〔Funds held at payment processors〕は資産側で営業CFを −113M している。**UBER**: 顧客の預り金は営業CFに無い。保険の準備金の増加 2,660M〔営業CFの26%〕が入る〔別の型。LYFT も同型〕。按分で除いた試算 137.25 → 100.54〔HOLD のまま〕。
- **印の漏れを登録のときに気づく仕組みを検討する〔2026-12-26 追加〕**: 非継続事業の売上のタグが無く、本文の売上も `config/disc_ops_revenue_text.json` に無い銘柄は、純損益 ÷ 営業CF だけで測るため、売却益・損を除けないと印が漏れることがある〔APLD の分類損のように税引後のタグが無い場合。売上で測れば付く銘柄が付かない〕。新規登録〔Step 1〜8 の `register_ticker.py`〕で、その銘柄の company_facts に非継続事業の純損益があり同じ申告に非継続事業のキャッシュフローの行が無い期があれば、売上のタグ・config の有無を確かめ、無ければ「本文の売上を足すか決める」と止める／WARN にする形を検討する。規則の変更ではなく入力データの漏れの検出。
- **案1（非継続事業を5%以上含む点を外す）〔2026-12-28、実装して push（SNPS は理論株価なしで公開、Koichi 決定）〕**: WDC は出さない・WATCH、SNPS 450.04→出さない（WATCH のまま）、JNJ 98.37→107.11、APLD は点が1つ外れる（値は変化なし）、保有11銘柄は変化なし。公開の値は次の TANUKI の実行から。`config/disc_ops_revenue_text.json` は消した版。詳細は `docs/architecture/OCF_DISC_OPS_AND_RD_STEP0.md` §4。
- **JNJ・SNPS の影響の目安〔2026-12-26、試算のみ・値に反映していない〕**: WDC と同じやり方〔非継続事業の営業CFの見積もり＝純損益（売却益を除く）＋減価償却＋SBC〔開示があれば〕、設備投資は開示値、点の窓との重なりで按分して FCF の点から差し引く〕。**WDC 276.83→264.09（−4.6%）／JNJ 98.37→93.63（−4.8%、HOLD・割高のまま、乖離 −61.8%→−63.7%）／SNPS 450.04→450.49（+0.1%、WATCH のまま）**。JNJ の見積もりは SBC が開示されないため入れず〔営業CFの見積もりがやや小さい〕、Kenvue の営業CFが実際は大きければ差は広がる。SNPS は Software Integrity の営業CFの見積もりが年 94〜103M で連結の営業CFの約6〜7%、FCF の5年平均では −3%〔1,756→1,699M〕だが、基準が直近2年平均で 2026 年の大きな値が効き、理論株価はほぼ動かない。いずれも目安で、会社が開示した値ではない。
- **APP の FY2026 の 10-K が出たら〔2027年2月ごろ〕確認する**: ①FY2024 の `PaymentsToAcquirePropertyPlantAndEquipment` が再申告されて申告日が R〔2025-08-06〕以降になったか〔FY2025 の 10-K では再申告されなかった〕。②理論株価が自動で戻ったか。今の規則では FY2026 の 10-K で新基準の年次の点は 2点〔FY2025・FY2026〕で、3点そろうのは FY2027 の 10-K〔2028年2月ごろ〕、TTM の3点は 2028年11月ごろ。FY2024 の CapEx が再申告されていれば、FY2024〜FY2026 の3点がそろい、2027年2月に戻る可能性がある。戻っていた場合も、その3点の営業CFは Apps を含むことを画面で確かめる。
- **前後比較〔120銘柄、Grok なしの同じ手順で HEAD と実装後を比較。想定の8銘柄以外の差0・HWM も差0〕**: GE 103.73→148.13〔+42.8%〕HOLD・割高のまま・推奨成長率 5.2%→15.6%・FCF 5→3点／WDC 136.09→276.83〔+103.4%〕**TRIM→HOLD**・割高のまま・推奨成長率 5.6%→24.0%・FCF 5→4点〔年次の新基準〕／NVT 64.00→86.44〔+35.1%〕**TRIM→HOLD**・割高のまま・推奨成長率 14.3%→19.0%・FCF 5→3点／APP 871.28→**出さない**〔基準がそろう FCF が1点〕**BUY→WATCH 固定**・推奨成長率 29.3%→39.2%／RCAT 4.82→3.85〔−20.1%〕WATCH のまま・推奨成長率 55.4%→17.2%／APLD −7.80→−7.31 UNDETERMINED のまま・推奨成長率 55.9%→50.0%・FCF 5→3点〔年次の新基準〕／HON 出さないまま〔推奨成長率 2.4%→2.7%〕。**保有銘柄は APP〔MONEX〕だけ**〔WDC・NVT・GE・RCAT・APLD・HON・HWM は保有なし〕。
- **実装前の確認の結果**: GE の推奨成長率 11.7%〔前回の試算〕と 15.6%〔試作・実装〕の違い＝前回は2022年だけ組み替え後にし、2020・2021年〔75.8B・56.5B〕は今の値でも**中間の基準〔分社の前の基準〕**のまま5年 CAGR −9.6% を残していた。実装は2021年以前を外し 2022〜2025 の4年〔29.1B・35.3B・38.7B・45.9B、すべて今の基準〕で3年 CAGR +16.3%、5年 CAGR は4年しか無く出ない。**15.6% が正しい**〔11.7% は基準の混ざった試算〕。APLD の申告日 2026-10-07 は今日〔2026-12-26〕より前〔2026年8月期 Q1 の 10-Q〕で、未来と見たのは誤り。組み替えの日 2025-10-09 は売上 Q1 FY25 の 60.7M→34.8M〔−42.6%〕を組み替えた10-Q で、2026-01-08・2026-07-29・2026-10-07 の申告と91日・202日・70日の間隔〔220日以内〕でつながる連鎖の最初の日で妥当。
- **残り**: 本番の公開〔push 後の TANUKI〕で scope 7銘柄に🛠が出ること、APP の画面に理由が出ること、案3〔営業利益の代替〕は案1の後に検討、MELI・FIG の登録は WDC・NVT・APP の確認と push の後。
- **案3〔案1の後に検討〕**: 営業利益の代替〔税引前利益と支払利息から作る、または ROIC を別の指標で補う〕。b の影響を直す。案1の前後比較の結果を見てから決める。

#### 投資判断への影響
あり（GE の理論株価が低め。分社のある銘柄に同じずれがある可能性）

#### 規模の見込み
中

---


### [TANUKI-RD-ADDBACK-REMOVE-1] R&D 資本化の足し戻しをやめるか
**型・処置:** 修正（method_change が要る）
**優先度:** 高
**分類:** TANUKI VALUATION（FCF の基準）
**登録日:** 2026-12-28
**着手条件:** **Koichi の判断待ち（2027年1月4日以降）**。実装しない

#### 内容
- STEP 0〔2026-12-28、`docs/architecture/OCF_DISC_OPS_AND_RD_STEP0.md` §2・§3〕: 研究開発費を資産とみなすと利益と投資が同じ額だけ増え、FCF は変わらない。勧めは「全部やめる」〔足し戻し・注意の印①・画面と report の説明・RICE の「R&D資本化想定」〕。
- 試算〔2026-12-28 時点の値。実装のときは取り直す〕: 理論株価が変わる81・判定が変わる16。保有の SOUN が WATCH→SELL、CRWV が SELL→判定不能。

## 優先度：中（こなれてきたら対応）

### [TANUKI-DISC-OPS-QUARTERLY-MEASURE-1] 非継続事業の割合の測り漏れ（年次の最初の申告がすでに組み替え後の年）
**型・処置:** 修正（method_change が要る）
**優先度:** 中
**分類:** TANUKI VALUATION（FCF の基準、`common/sec_data/disc_ops_ocf.py`）
**登録日:** 2026-12-28
**着手条件:** **2027年1月4日以降、[[TANUKI-RD-ADDBACK-REMOVE-1]] と一緒に扱う**。実装しない

#### 内容
- 年次の最初の申告がすでに組み替え後の年は、連結売上の「最初の値 − 最新の値」が 0 になる。その年の四半期ごとの差を足して測る。
- APP 2025: Q1 が 1,484→1,159M。約6%（今は 2.5% で対象外）。WDC FY2025: Q1（4,095→2,212M）・Q2（4,285→2,409M）の差で約28%（今は 14.6%）。

### [TANUKI-DISC-OPS-REFERENCE-IV-1] 基準のそろった点が2点の銘柄に、参考値を出すか（表示の検討）
**型・処置:** 検討（表示）
**優先度:** 中
**分類:** TANUKI VALUATION（画面・report）
**登録日:** 2026-12-28
**着手条件:** **2027年1月4日以降、[[TANUKI-RD-ADDBACK-REMOVE-1]] と一緒に扱う**。実装しない

#### 内容
- 基準のそろった FCF の点が2点の銘柄（今の SNPS、将来の APP）は理論株価を出していない。参考値を出すかを決める。

### [CYCLICAL-GROWTH-BASE-YEAR-1] 景気循環の銘柄で、不況の底の年が起点になると売上CAGRと推奨成長率が高く出る（WDC の 24.0% など）

**登録: 2026-12-26（優先度: 中）**

**症状:** 売上CAGR（3年・5年）は起点の年と終点の年の2点で決まるため、起点が景気循環の底だと「底からの回復」がそのまま成長率になる。WDC は ANNUAL-BASIS-GENERATION-1 案1 で分社前の年を外した結果、年次の売上が FY2023 6.26B・FY2024 6.32B・FY2025 9.52B・FY2026 12.92B の4点になり、3年CAGR〔FY2023→FY2026〕が 27.4%、TTM の伸び 43.0%〔上限で 37.35%〕と合わせた推奨成長率が 24.0%〔前は 5.6%〕、理論株価が 136.09→276.83 になった〔判定 TRIM→HOLD〕。FY2023 は HDD の不況の底で、FY2024 とほぼ同じ売上。5年CAGRは4点しかなく出ない。

**共通の課題:** メモリ・半導体・製造装置・HDD・素材・エネルギーなど景気循環の銘柄は、起点の年次第で CAGR が上下に大きくぶれる。逆に、ピークが起点なら低く出る〔WDC の案1の前の 5年CAGR −5.3%〕。規則は銘柄ごとの例外ではなく、循環の銘柄に共通の形で考える。**どの銘柄が当たるかはまだ調べていない**〔MU・WDC・LRCX・AMAT・KLAC・TER・ENTG などが候補〕。

**案の候補（決めていない）:** ①起点の年が売上の山と谷の間のどこかを、年次の売上の最大・最小に対する位置で見て、底〔最大の例えば 60% 未満〕なら重みを下げる、②CAGR の起点を、直近の山〔または循環の1周期の平均〕にして、谷から山への戻りを成長に数えない、③循環の銘柄は、売上の伸びの代わりに通期の中央値や循環調整後の水準〔売上の10年平均など〕を使う、④推奨成長率に、起点の位置が底であることの注意を画面に出すだけにする〔値は変えない〕。

**着手条件:** Koichi が WDC の前後の値を確認した後〔済〕。案を選ぶ前に、全銘柄で CAGR の起点が底の年かどうかを機械的に洗い出し〔試算のみ〕、影響の大きさを出す。

---

### [CHECK-41-YFINANCE-REVENUE-ROW-1] CHECK-41（revenue の yfinance 突合）が全銘柄で実行されていない可能性（Yahoo の応答に `Total Revenue` の行が無い）
**型・処置:** 調査・修正
**優先度:** 中
**分類:** 整合性チェック（common/sec_data/report_consistency_check.py の CHECK-41、登録の Step 7.5）
**登録日:** 2026-12-26
**着手条件:** [[ANNUAL-BASIS-GENERATION-1]] の後

#### 内容
- 2026-12-26 の登録の Step 7.5 で DUOL・PATH の「CHECK-41 の revenue 突合が実行されませんでした」が出た。再実行しても同じ。yfinance の `Ticker.income_stmt` の行に `Total Revenue` が無く〔`Operating Revenue`・`Cost Of Revenue` はある〕、HUBS でも同じ＝**取得元の項目名が変わった**とみられ、**全銘柄で CHECK-41 の revenue 突合が実行されていない可能性**がある〔日次・週次の CI でも〕。
- 取得元の項目の見直しが要る〔`_get_yf_financial_value()` の `yf_row_label`、revenue→`"Total Revenue"`。`Operating Revenue` への切り替え、または両方を試す〕。見直す前に、`Operating Revenue` が SEC の年次の売上と同じ定義か〔DUOL +0.19%・+0.17%、PATH 0.00%〕を全銘柄で確かめる。
- 実行されなかったときに、登録の昇格を止めない現在の設計〔⚠️の表示だけ〕のままでよいかも、あわせて決める。

#### 投資判断への影響
なし（検査の抜け）

#### 規模の見込み
小

---


### [STONKS-DEFICIT-REALITY-EPIC-1] STONKS SILOの判定が赤字企業の実態とずれる（資金の持ちの流出が年次・黒字化の予測に現金を伴わない評価損益・開示本文を見ていない）。保有のSOUNで確認
**①公開済み（2026-11-26、ID `STONKS-DEFICIT-REALITY-EPIC-1-1`、scope 17銘柄、`f7b9d04284`）:** 資金の持ちの流出を直近4四半期（TTM）に。理論株価・判定・funda・stageの変化0。SOUN 24.2→19.3か月・IONQ SAFE→WATCH（総合 PROMISING 70.7）・SOFIは対象外（金融）。①の確認は2026-11-28に合格（手順47、記録は`CLAUDE_CODE_START_HISTORY.md`）。**②公開済み（2026-11-28、ID `STONKS-DEFICIT-REALITY-EPIC-1-2`、scope 1銘柄〔SOUN〕、`3bc782822d`）:** 黒字化の予測から現金を伴わない評価損益・減損を除く。SOUN PREDICTED 2026→TOO_FAR 2030（総合 10x_CANDIDATE 78.2のまま）、理論株価・判定・funda・stageの変化0。確認は手順55（11-30朝）。③④は残す
**型・処置:** 型A（入力の時点・定義のずれ）＋新機能（開示本文の印）・段階的
**優先度:** 中
**分類:** STONKS SILO / `src/value/stonks_silo/analyzer.py`・`common/profitability.py`・`src/tail/sec_items_fetcher.py`・TANUKIの`computed_runway_months`
**登録日:** 2026-11-22
**①②のSTEP 0の結果（2026-11-25）:** `docs/architecture/STONKS_DEFICIT_REALITY_STEP0.md`。①は流出が年次（現金は四半期）で期末がずれている。規則案＝Layer3の直近4四半期の営業CF−設備投資を1か所の関数にして STONKS・TANUKI の両方が呼ぶ。SOUNは24.2→19.3か月（原本の約18〜19か月と一致）・SAFE→WATCH、IONQも SAFE→WATCH（総合は10x_CANDIDATE→PROMISING）、TANUKIはSOFIだけ新しく12か月未満（funda 100→70、金融の扱いを決める）。理論株価・stageは変わらない。②は条件付き対価・減損のXBRLタグの許可リストで足し戻す案で、予測が変わるのはSOUN（0.72四半期・R² 0.696 → 15.0四半期・R² 0.964）・RKLB・S。STONKSの総合・TANUKIの判定は変わらない。method_changeは①②とも要。順は①→②。決めてほしいこと(a)〜(f)あり。**登録だけで、実装は許可されていない**
**③④のSTEP 0の結果（2026-11-27）:** `docs/architecture/STONKS_DEFICIT_REALITY_STEP0.md` §6。対象は24銘柄（STONKS 17∪保有9）。③は`common/filing_text/`に2節だけ・直近8四半期・初回最大96書類（TAILの3項目が同じ書類を3回取っているのも1回に）。④は、内部統制は今の`sec_ctrl_fetcher.py`（正規表現だけ・保有9の10-Qだけ）を24銘柄・10-Kに広げる／going concernはXBRLに無く本文の定型文（AI不要）／人員削減はXBRLに出るのが遅くSOUNの27%も無いので8-K Item 2.05（`submissions`の`items`、追加リクエスト0）／ATMは標準タグで他の増資と分けられずAI（Grok）が要る。ATMは`share_count_change`（3年の実績）と混ぜず、時価総額比で並べて表示（funda・理論株価に入れない）。試しは保存済みの`ctrl/`で SOUN・CRWV が内部統制の印、SOUNは8-K・ATMの経路だけが拾える。**SEC本文は未取得**（`SEC_USER_AGENT_EMAIL`が無く実測は未）。決めてほしいこと(a)〜(f)あり。**登録だけで、実装は許可されていない**
**④-3（8-K の `items` の保存と人員削減の印、2026-12-16）:** [[EVENT-RISK-UNMODELED-1]] の実装で済む（`common/event_marks.py` が 8-K 2.05 を印にする。同じものを別に作らない）
**着手条件:** 公開と確認の行列（手順34〜37・39 → Dailyの取り消しの原因 → 手順33 → [[TANUKI-SHARES-SINGLE-SOURCE-1]]の公開とその次の定時の確認）の後、かつ [[UNIVERSE-REBALANCE-2026Q4-1]] の削除の後。①②は値（results.json・latest.json）を変えるので、それまで読み取りの調査も始めない
**発見:** 2026-11-22 チャット（STONKSの登録銘柄から早く黒字化しそうな銘柄を選ぶ→SOUNのFCF悪化の理由→2026/Q3の10-Qを読む→倒産リスク、の流れで判明）
**経緯:** STONKS SILOとprofitability.jsonはSOUNを「資金の持ち24か月」「約0.72四半期後に黒字化（R² 0.696）」としていた。10-Q（0001840856-26-000028、2026-11-09提出）と8-K（2026-11-05）で確認した実態は、営業CFのTTMが−109.5M→−117.9Mで4四半期続けて悪化（−21.9→−26.3→−33.7→−36.0）、現金207.6Mで資金の持ちは約18〜19か月、営業利益は条件付き対価（買収のアーンアウト）の評価損益で大きく振れる（2025/Q1 +128.1M、9か月2026で評価益67.1M）。会社の目標は調整後EBITDAの黒字化を2027年後半、人員の27%削減（現金の費用16〜19M）、株式売出し枠の残り300M、内部統制のmaterial weaknessあり

#### ① [1/4] 資金の持ちの流出を四半期のTTMにする（不具合・最初に直す）
- 現状: 現金は`get_runway_cash()`（四半期優先）だが、流出は`_analyze_runway()`で最新の年次（`records[latest_year]["cf"]`）の営業CF・設備投資を使う。期末から時間が経つほど、流出が加速している銘柄の資金の持ちが長く出る（SOUN 24か月 対 約18〜19か月）
- やること: 流出をLayer3の四半期の直近4四半期（営業CF＋設備投資）にする。STEP 0でTANUKIの`computed_runway_months`の流出側の基準も調べ、同じ規則にそろえる（片方だけ直さない）
- 確認: STONKSの24銘柄とTANUKIの資金の持ちの前後の一覧、判定（SAFE等）が変わる銘柄の列挙。method_changeへの登録の要否を判断する

#### ② [2/4] 黒字化の予測から、現金を伴わない評価損益を除く（common/profitability.py）
**② 公開済み・確認済み（2026-12-01）:** 公開 2026-11-28（ID `STONKS-DEFICIT-REALITY-EPIC-1-2`、scope 1銘柄〔SOUN〕、`3bc782822d`）。2回目の確認（11-30 午後〜12-01 朝）は全部合格: 印が付かない・SOUN `TOO_FAR` 2030・AVAV `NO_TREND`・82銘柄の funda・stage の変化0（理論株価の変化は ADSK だけで日曜の新しい 10-Q）・本番の画面の文言・`expected_by_kind` の廃止・Daily と下流4つ success。記録は `docs/history/CLAUDE_CODE_START_HISTORY.md`。③④は残す
- [[DEFICIT-QUALITY-ADOPT-1]]（2026-11-19公開済み）の部品の後続の改良。同項目は手順37で閉じてよい
- **営業利益に含まれる、現金を伴わない評価損益で回帰が歪む。** 保有のSOUNは2026-11-05にR² 0.393で「見込み不明」だったが、2026-11-19の`profitability.json`ではR² 0.696・0.72四半期で「黒字化目前」に戻った。営業利益が条件付き対価（アーンアウト）の評価損益で振れる（2025/Q1 +128.1M、2025/Q4 +42.6M、9か月2026で評価益67.1M）一方、営業CFは4四半期続けて悪化（−21.9→−26.3→−33.7→−36.0M）しており、10-Qの実態（会社の目標は2027年後半に調整後EBITDA黒字）と合わない。決めること（Koichi）: (a) 営業利益から評価損益のタグ（BusinessCombinationContingentConsideration系）を除く、(b) 回帰の軸を営業CFの率にする、(c) 両方を出して食い違いを印にする。STEP 0で、評価損益のある銘柄が98銘柄中いくつか、タグが取れるかを調べる

#### ③ [3/4] MD&Aの本文を保存する（設計の拡張）
**公開済み（2026-12-17、`fab4609b52`。ブランチ `filing-text-1`）:** `common/filing_text/`（`extract.py`＝切り出し、`store.py`＝取得と保存）。10-K・10-Q は MD&A とリスク要因の2節＋法的手続きの抜粋を直近8本、DEF 14A は全文を直近1本。対象は STONKS SILO ∪ 保有・TAIL（今は27銘柄、240本、gzip 13MB）。取得は週1の SEC_Data_Update（submissions の同じ応答）と TAIL の SEC Items、本番の読み手は TAIL の3項目と System Health [T]。理論株価・判定の変化0（101銘柄）。公開後の確認＝最初の日曜の SEC_Data_Update と月曜の TAIL SEC Items の回で、取得の失敗0・[T] ✅・TAIL の3項目が変わらないこと。詳しくは `STONKS_DEFICIT_REALITY_STEP0.md` §6-7
- 現状: `sec_items_fetcher.py`は本文を最大60,000文字取得するが、保存するのは`section_text[:2000]`だけで、MD&Aでは冒頭の定型文（将来見通しの注意書き・会社概要）だけが残る。対象は保有銘柄（TAIL）だけで、STONKSの銘柄は無い
- やること: 結果の説明（Results of Operations）と資金（Liquidity and Capital Resources）の節を保存する。対象をSTONKSの銘柄にも広げるか、共通部品（フェーズG）にするかを決める
- 本文の保存の対象に **DEF 14A** も足す（[[EVENT-RISK-UNMODELED-1]] の本文が要る印〈関連当事者・親族・議決権〉の材料。`EVENT_RISK_STEP0.md` §6-4、2026-12-16 決定）
- 決めること（Koichi）: 保存の場所（TAILの下 か common の下）、対象銘柄の範囲

#### ④ [4/4] 開示本文からリスクの印を立てる（新機能・参考表示のみ）。**この EPIC の残りは④だけ（①②③は公開済み）**
- 対象: 事業継続の疑義（going concern）、内部統制のmaterial weakness、人員削減・再編（8-K）、株式売出し枠（ATM）の残りと四半期の売却額
- **データの側は公開済み（2026-12-17、ブランチ `filing-risk-marks-1`）。この EPIC は④のデータの側までで済。残りは別項目（画面＝UI 共通化のチャットが `docs/architecture/RISK_MARKS_UI_MEMO.md` を読んで作る、ATM の金額＝Grok の許可後）:** `common/risk_marks.py` → `docs/common/risk_marks/{T}.json`（疑義・内部統制の欠陥・ATM の有無。金額なし）。人員削減は `event_marks` のまま（二重なし）。内部統制の判定は `risk_marks.assess_controls` の1か所（TAIL の ctrl もこれを呼ぶ。CHECK-INV-3 に検出式を登録済み）。本番の読み手は System Health [U]。**画面は `RISK_MARKS_UI_MEMO.md` を UI 共通化のチャットに渡す**。残り＝ATM の金額（Grok の許可が要る）。詳しくは `STONKS_DEFICIT_REALITY_STEP0.md` §6-8
- 原則: AIや規則での抜き出しは参考表示にとどめ、判定・理論株価の計算には入れない（FCF-OUTLIER-QUAL-1と同じ）
- ATMの残りは[[DILUTION-DEFINITION-UNIFY-1]]の希薄化（定義v2の増資÷時価総額）とのつなぎ方を決める
- 決めること（Koichi）: 表示する画面（STONKSのみ か TANUKI TAILも）、印の種類

#### 進める順番
行列の後に ①→②→③→④。①②は計算方法の変更の手順（scope・印）で1つずつ公開する

#### 投資判断への影響
今あり。保有のSOUN（資金の持ちを長く、黒字化を近く見せている）。CRWVなどFCFが構造的赤字の銘柄も同じ型の可能性

#### 規模の見込み
①小〜中、②中（DEFICIT-QUALITY-ADOPT-1に含む）、③中、④中〜大

---

（[[TANUKI-GUIDANCE-REVISION-BLIND-1]]は2026-12-10、確認に合格して完了、BACKLOG_DONE.md「2026-12-10（完了）」参照）
（[[EXPECTATIONS-INVESTING-EPIC-1]]は2026-12-18、①②③ 済で完了、BACKLOG_DONE.md「2026-12-18（完了）」参照）
---

### [FEAR-REGIME-CANDIDATE-SCREEN-1] F&Gが10未満でも候補が少ない。絶対的な割安さだけで判定するため、質の高い成長株はいつも割高と出る
**状態（2026-12-14）: 手順64 合格**（最初の週末は土曜の回〔12-13 05:18Z、run 49070930834〕で判定。`as_of` 2026-12-13・W50 の行・`state` は 12-11 の F&G 24.1 で局面なし・`check_fear_regime.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表） 24/24。日曜 13:30Z の定時の回は確認の時点で起動していない）。残りは局面が出た日の確認と前向きの評価（`judgments` がたまってから）
**型・処置:** 新機能
**優先度:** 中
**分類:** TANUKI SCORE / Market Pulseとの連携
**登録日:** 2026-11-22
**発見:** 2026-11-22 チャット（F&G 9.6のExtreme Fearで週明けに買う株を検討し、On-a-journeyの出力を外部の決算・ニュースと突き合わせた）
**着手条件:** 上の行列の後

**進捗（2026-12-11）:** 案1で実装（ブランチ fear-regime）。規則は src/universe/fear_regime.py の定数1か所、出力は universe_screen/data/fear_regime.json（画面）と fear_regime_log.json（毎週の記録・HUMAN-JUDGMENT-LOG-1 と同じ形）。Portfolio Snapshot Update に continue-on-error で追加。表示は浅い段の一覧の「恐怖の局面」と Market Pulse の1行。経緯: docs/architecture/FEAR_REGIME_SCREEN_STEP0.md。前向きの評価は記録がたまってから（30・60・90日後のS&P500超過）

#### 内容
- 2026-11-21（F&G 9.6）のBUYは19銘柄で、確認するとソフトウェアの多くは見通しの悪化による下落だった
- 試算（チャット側、手元）: 割安度が5月以降の自分の推移の上位10% ＋ IVの30日の変化±10%以内 ＋ ファンダ70以上 ＋ 希薄化high未満 → 11銘柄（VRT・RMBS・SCCO・KLAC・TER・ALAB・NET・NVDA・AMAT・ADBE・INTU）。TRIMの半導体装置・AIインフラが自分の過去で最も安い水準に出た
- 方針の「乖離率の推移を重視」に沿う。F&Gが閾値を下回ったときに出す
- 候補には外部の材料の確認が要る（INTUは確認で見送り）ので、[[TANUKI-GUIDANCE-REVISION-BLIND-1]]と組で考える

#### 投資判断への影響
あり（Extreme Fearのときの候補の数と質）

#### 規模の見込み
中

---

### [EVENT-RISK-UNMODELED-1] 経営体制・訴訟・規制の出来事を評価していない
**型・処置:** 調査
**優先度:** 低
**分類:** TANUKI TAIL・HypeCore
**登録日:** 2026-11-22
**発見:** 2026-11-22 チャット（F&G 9.6のExtreme Fearで週明けに買う株を検討し、On-a-journeyの出力を外部の決算・ニュースと突き合わせた）
**着手条件:** [[STONKS-DEFICIT-REALITY-EPIC-1]] ③（`filing_text`）の後

**STEP 0（2026-12-16、読み取りと試算）:** `docs/architecture/EVENT_RISK_STEP0.md`（決定は末尾の「決定（2026-12-16）」）
**状態（2026-12-16、公開・本番で確認済み）:**
- **済:** 提出の一覧から取れる出来事の印（NT 10-K/10-Q・8-K 4.01/4.02/2.05/1.03/3.01・CEO/CFO の 5.02）。`common/event_marks.py`、`docs/common/event_marks/`、TAIL の一覧・個別と VALUATION 個別の表示、Discord（保有の公開日以後の提出だけ）、内部統制の 10-K Item 9A（`2d1eb40945`。試算 `docs/architecture/EVENT_MARKS_TRIAL_2026-12-16.csv`、101銘柄の印は本番と一致）
- **残り:** 本文が要る3つ（関連当事者取引・親族・議決権の比）。`filing_text`（[[STONKS-DEFICIT-REALITY-EPIC-1]] ③。DEF 14A を対象に足す）の後。訴訟・輸出規制などの下の「内容」の残りもここ

#### 内容
- NVDA: 11/12のCEO辞任、集団訴訟、11/19からの輸出規則（東南アジア5か国・遠隔利用の許可）がどこにも出ない
- 8-Kの項目（役員の異動・重要な訴訟など）を印として出せるかを調べる。[[EXPECTATIONS-INVESTING-EPIC-1]]の③と取り方を共通にする
- 2026-11-22追記: ガバナンスの印も対象にする。出身や文化ではなく、SECの開示から機械的に取れる信号で見る: 関連当事者取引（10-K Item 13。経営者の親族の会社との取引の額）、経営陣・取締役への親族の参加、議決権の集中（複数の種類の株など）、監査法人の交代・辞任、内部統制の重要な欠陥（SOUNで確認）、決算書類の提出の遅れ。例: SMCI（CEOの親族の会社との取引、提出の遅れと一時上場廃止、SECとの和解、監査法人の辞任）

#### 投資判断への影響
あり

#### 規模の見込み
中

---

（[[EARNINGS-REFLECTION-LAG-1]]は2026-12-10、確認に合格して完了、BACKLOG_DONE.md「2026-12-10（完了）」参照）
---

### [EARNINGS-PENDING-8K-202-1] earnings_pending に 8-K 2.02 の日付を渡すか
**型・処置:** 調査
**優先度:** 低
**分類:** TANUKI VALUATION（決算の反映待ちの印）
**登録日:** 2026-12-16
**着手条件:** [[EVENT-RISK-UNMODELED-1]] の実装の公開の後

#### 内容
- `common/earnings_pending.py` は 8-K Item 2.02 の提出日があれば優先して使う設計（`item_202_dates`）だが、手元に無かった。[[EVENT-RISK-UNMODELED-1]] で submissions の `items` を読むようになったので渡せる
- 渡すと決算の反映待ちの印の出方が変わる。STEP 0 で、全銘柄で印がいつ付き・いつ外れるかの前後を試算してから決める（登録だけ。実装していない）

#### 投資判断への影響
あり（印の出方）

#### 規模の見込み
小

---

### [BANK-ACL-MACRO-SIGNAL-1] 銀行の貸倒引当金の増減から、銀行が6か月〜1年先の景気をどう見ているかを読み、MACRO PULSEに還元する
**型・処置:** 新機能
**優先度:** 中
**分類:** 銘柄の登録・Layer3・MACRO PULSE
**登録日:** 2026-11-22
**発見:** 2026-11-22 チャット（F&G 9.6のExtreme Fearで週明けに買う株を検討し、On-a-journeyの出力を外部の決算・ニュースと突き合わせた）
**着手条件:** 上の行列の後

#### 内容
- **統合（2026-12-11）: IDEAS の `BANK-CREDIT-ALLOWANCE-OUTLOOK-1`（2026-10-19、Koichi の希望）を本項目に統合した。** 目的: 銀行を何銘柄か登録し、貸倒引当金の残高の推移から銀行の景気の見方（先行き6か月〜1年）を読む。Layer3には貸倒引当金の残高・繰入額・償却額・貸出残高の項目が無く（parser.py には満期保有債券の引当後の簿価のタグだけ）、SEC層に足す。2020年からの CECL で引当金は将来の予想損失を見込んで積むので目的に合う。銀行は DCF に向かないため理論株価の対象とは別の組として持ち、結果は MACRO PULSE の指標の1つとして出す。新しい銘柄の登録の前に [[MARKETDATA-DAILY-HISTORY-POLICY-1]]（済）が必要だった
- 2026-10-19の希望（基盤の整備の後）。登録: JPM・BAC・WFC・C・USB・PNC（[[UNIVERSE-REBALANCE-2026Q4-1]]）
- Layer3に貸倒引当金の残高・繰入額・正味貸倒額を追加（XBRLのタグは登録前に確認）
- MACRO PULSEの整理し直し（3か月後の景気後退を予測する画面）の先行指標に組み込む
- 株主資本DCF（TANUKI-FIN-2）とは独立。融資・預金型の金融（SOFI・銀行・HOOD・AFRM等）はTANUKI-FIN-2までTANUKIの判定は参考外とし、ROTCE・P/TBV・正味貸倒率で見る。決済・手数料型（V・MA・PYPL・FLYW・PAYS）はFCF型DCFのまま

#### 投資判断への影響
あり（SOFIの比較・景気の先行指標）

#### 規模の見込み
中〜大

---

（[[NAV-LINK-INTEGRITY-1]]は2026-10-17、実装・push済みで完了、BACKLOG_DONE.md「2026-10-17（完了）」参照）

---

（[[CHECK-REFERENCE-DEFINITION-1]]は2026-11-05、次回の確認手順23の2回目〈11-05のSystem Healthで[J]が✅〉で完了、BACKLOG_DONE.md「2026-11-05（完了）」参照）

---

（[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]は2026-11-04、次回の確認手順17の追加の本番の確認で完了、BACKLOG_DONE.md「2026-11-04（完了）」参照）

---

（[[METHOD-CHANGE-PUBLISH-TIMING-1]]は2026-11-03、手順21の2回目〈[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段1の残りの公開〉でHypeCoreの印も確かめて完了、BACKLOG_DONE.md「2026-11-03（完了）」参照）

---

（[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]は2026-11-05、次回の確認手順26・27〈[P]が✅・ROTCE・ubuntu-26.04〉で完了、BACKLOG_DONE.md「2026-11-05（完了）」参照。残りの確認は手順25〈11-08、B1・B2の最初の取得〉と手順26の`fomc_date_source`〈11-07〉）

---

（[[NAV-MOBILE-1]]は2026-10-29、実装・push済みで完了、BACKLOG_DONE.md「2026-10-29（完了）」参照）

---

（[[NAV-LINK-AUDIT-CI-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TAIL-REVIEW-BACKFILL-DATA-PERIOD-1]]は2026-10-19、[[LAYER3-FIRST-FILED-DATE-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[RICE-WARNINGS-ALWAYS-TRUE-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[SEC-GATE-PER-TICKER-NG-BLOCKS-ALL-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[METHOD-CHANGE-LAYER3-EARLY-PUBLISH-1]]は2026-10-19、[[METHOD-CHANGE-PUBLISH-TIMING-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[HYPECORE-TANUKI-CIRCULAR-DEP-1]]は2026-10-19、[[METHOD-CHANGE-PUBLISH-TIMING-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[DISCOVER-CONFIG-DUAL-MGMT-1]]は2026-08-15実装完了、BACKLOG_DONE.md
「2026-08-15（完了）」参照）

---

（[[JNJ-XOM-PM-FLOOR-RISK-1]]は2026-09-26、report_consistency_check.pyのCHECK-52〈候補1件以下〉・CHECK-53〈floor発動×raw FCF CAGR負〉による自動検知に置き換えてクローズ、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[TAIL-SEC-ITEMS-1]]は2026-09-13、TANUKI TAIL全10銘柄への展開完了
（うちAPGEはrisk_factors/mdaの2項目のみ既知のギャップあり、
[[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]]として別途新規登録）によりクローズ、
BACKLOG_DONE.md「2026-09-13（完了）」参照。TAIL-SEC-ITEMS-APGE-
WHITESPACE-1自体も2026-09-16に方針Y実装で解消済み、
BACKLOG_DONE.md「2026-09-16（完了）」参照）

---

（[[MACRODATA-SCHEDULED-SILENT-GAP-CSCICP-USALOL-1]]は2026-09-13、
`05_indicator_schedule.csv`から該当7行を削除し実装完了、
BACKLOG_DONE.md「2026-09-13（完了）」参照）

---

（[[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]は2026-10-14、本番の実行で確認して完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[MARKETDATA-FUTURES-ROLL-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[MARKETDATA-DAILY-CLOSE-NONE-PERMANENT-1]]は2026-09-26、保存側・reader・TANUKIの修正と既存行の取り直し・再生成で完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[MARKETPULSE-BREADTH-MIXED-DATES-1]]は2026-09-26に完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[MARKETPULSE-TECHPULSE-QQQ-NULL-1]]は2026-09-26に完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[MARKETPULSE-HYG-LQD-DATE-MIX-1]]は2026-09-26に完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]は2026-10-29、本番の確認で完了、BACKLOG_DONE.md「2026-10-29（完了）」参照）

---

（[[MACRO-PULSE-FOMC-REGIME-INVALID-1]]は2026-10-29、本番の確認で完了、BACKLOG_DONE.md「2026-10-29（完了）」参照）

---

（[[CHECK-DEPMAP-HOLLOW-RALLY-STALE-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[MARKETDATA-FUTURES-BACKFILL-ROWS-1]]は2026-10-20、確認で完了、BACKLOG_DONE.md「2026-10-20（完了）」参照）

---

（[[TANUKI-MAXEPS-NI-SOURCE-1]]は2026-10-12、本番の実行・画面で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[TANUKISCORE-PER-FORWARD-MIX-1]]は2026-10-12、本番の実行・画面で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[TANUKISCORE-FCF-COL-FLOOR-1]]は2026-10-11、本番の画面でFCF列が✗17・△床1・✓78になったことを確認して完了、BACKLOG_DONE.md「2026-10-11（完了）」参照）

---

（[[ROTCE-PTBV-1]]は2026-10-11、参考表示の本体を完了として移設、残りの観察は[[ROTCE-TCE-COMPONENT-TAG-GAPS-1]]へ、BACKLOG_DONE.md「2026-10-11（完了）」参照）

---

（[[ROTCE-QUARTERLY-ANNUALIZED-1]]は2026-10-11、四半期の年率と比較用ROTCE（TTM）・会社発表の表示を本番で確認して完了、BACKLOG_DONE.md「2026-10-11（完了）」参照）

---

（[[LAYER2-SHARES-UNIT-THOUSANDS-1]]は2026-10-12、本番の実行・画面で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[STONKS-DATA-ASOF-MISSING-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-HEATMAP-FQ-LABEL-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-RUNWAY-CELL-AMBIGUOUS-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-PATHSCORE-WITHOUT-ESTIMATE-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-BREAKEVEN-BASIS-UNLABELED-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[EPS-SUMMARY-GHOST-ROWS-1]]は2026-10-12、本番で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[EPS-INDEX-STALE-PERIOD-UNMARKED-1]]は2026-10-12、本番で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[CIK-REORG-DETECTION-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[HYPECORE-STAGE-TIMESCALE-1]]は2026-11-06、定義v2の確定（段A〜C）で完了、BACKLOG_DONE.md「2026-11-06（完了）」参照。切り替えは[[STAGE-V2-ROLLOUT-1]]）

---

（[[EPS-SHARES-BASIS-MISMATCH-1]]は2026-10-30、本番の確認で完了、BACKLOG_DONE.md「2026-10-30（完了）」参照）

---

（[[VALUATION-MULTIPLES-HISTORY-COMMON-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[SECTOR-MASTER-UNIFY-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[DEFICIT-QUALITY-COMMON-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[LAYER3-CAPITAL-ALLOCATION-FIELDS-1]]は2026-10-19、[[STAGE-V2-ROLLOUT-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[STAGE-LIFECYCLE-LABEL-MIXUP-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

### [STAGE-V2-ROLLOUT-1] HypeCoreのstageの定義v2を並行して計算し、監視・ワークフローの連鎖を組み直して、1機能ずつ切り替える
**型・処置（2026-10-19 束ね）:** 型—（機能の追加）・残す（定義v2の束の受け皿（`PROJECT_STATUS.md`「次の作業」））
**優先度:** 中
**分類:** 切り替え / HypeCore（`hypecore.py`・`_poc.json`）とstageを読む全処理（[[HYPECORE-STAGE-TIMESCALE-1]]のB-1の表）
**登録日:** 2026-10-14
**着手条件:** 済（定義v2の確定 2026-11-06、[[HYPECORE-STAGE-TIMESCALE-1]]の段A〜C）。以前の記載（2026-11-05 改）: [[HYPECORE-STAGE-TIMESCALE-1]]の段C（本番の部品での再検証）の後。（2026-10-14 終業の記載: 定義v2の確定と共通の部品4件の完了の後。共通の部品は[[HYPECORE-STAGE-TIMESCALE-1]]の段Bに移した）
**発見:** HypeCoreのstageの定義v2（`docs/architecture/HYPECORE_STAGE_DEFINITION_V2.md` §6）

#### 内容
- **進める順（2026-11-06、定義v2の確定の後）**:
  ① **実装済み（記録開始 2026-11-06）** `common/stage_v2.py` → `docs/common/stage_v2/{T}.json`（2022-01〜前の月末、生の判定・持続の条件の後のstage・根拠・判定不能の理由・同じ月の今の定義）。段Cの試算の最終の形と全98銘柄・5,684か月で一致。作り直しはSEC_Data_UpdateとMarket Data Weeklyの倍率の履歴の後、新しい銘柄はregister_tickerのStep 1.9。並行計算: 定義v2のstageを今の定義と並べて毎月（月末）記録する（`stage_v2`として保存、公開の値・各機能が読むstageは変えない）。寄せる件4つ（[[SECTOR-MASTER-ADOPT-1]]・[[DEFICIT-QUALITY-ADOPT-1]]・[[DILUTION-DEFINITION-UNIFY-1]]・[[MULTIPLES-ADOPT-1]]）を待たずに始める（定義v2は共通の部品を直接読む）
  ② 12か月の並びの評価: 後の段階（S3・S4）の12か月の超過リターンの並びを、並行計算を始めた月からの記録で2027-11ごろに評価する（切り替えの条件にはしない。§0でS3・S4を売りの判断に使うなら根拠は6か月の並び）
     評価の物差し（チャット側の決定 2026-11-06）: 今の定義のstage・定義v2のstage（並行計算）・TANUKI SCOREの判定を、score_verifierの30・60・90日後リターンと、並行計算の12か月で、**同じ物差し（S&P500に対する超過）**で比べる
     参考（2026-11-06、チャット側の集計。2026-06〜の生のリターン・重複あり、超過ではない）: 今の定義の90日後の中央値は 期待拡大期 +1.0%・陶酔期 −0.8%・期待剥落期 +2.2%（剥落期→SELLは先の値動きと逆向きの可能性）、SCOREの判定は BUY +10.1%・HOLD +2.8%・WATCH +3.6%・TRIM −5.2%・PASS −29.5%（SELLは90日後6件で評価できない）
  ③ 切り替えで決めるもの: §0の判断での使い道、消化と安定のTANUKI SCOREでの点数、TRIM・SELLの条件（定義v2 §6の表。番号の比較をやめ名前で書く）
  ④ Vの株数（Layer3に株数が無く倍率が作れず全月判定不能）
- 進め方: (1) `stage_v2`として並行して計算・保存し、各機能は今のstageを読んだまま (2) 数週間比べる (3) `MIGRATION_CHECKLIST.md`の手順で1機能ずつ切り替える（表示→通知→SCORE）。`_poc.json`に版の番号を持たせる
- 切り替えで決め直すもの（§6の表）: SCOREのtiming（S0・S5・安定の点数）、TRIM・SELL（番号の比較をやめ名前で条件を書く）、ナラティブトラップ（S4を含めるか）、HypeCoreのsubstage（SCOREの「底」の並べ替え）、
  HypeCoreの画面（色・絞り込み・遷移の確率）、`dcf_validity_checker.py`（状態の数）、`score_watcher.py`・~~`daily_pick.py`~~（2026-10-20削除）・`sector_rotation.py`・PORTFOLIO（ラベル）、TANUKIの履歴（版の番号と過去の再計算）
- 更新の順番: HypeCoreをSTONKS SILO（赤字の質）とMarket Data Weekly（業種）のあとに動かす（`UPDATE_SCHEDULE.md`の連鎖の組み直し）
- 監視: System Healthにstageの鮮度、`report_consistency_check.py`にCHECK（判定不能の割合、S0→S3のような飛び越し）。stageの出力に価格の日付・財務の提出日を持たせ、SECの取り込みの遅れの印を引き継ぐ
- テスト: どんな入力の組み合わせでも必ずどれかの段階に入ること

#### 新しい銘柄の登録への組み込み（2026-10-14追記、定義v2 §6）
- 共通の部品は1銘柄を追加する経路を持ち、登録の手順から呼ぶ。登録の時点で、取れる範囲の過去のstageも作る
- 当てはまる収益の段階・業種の区分が無い銘柄（銀行・保険・REIT・バイオ等）は「判定不能（区分なし）」と出し、中立の値で埋めない
- `registration_validator.py`が登録の時点で知らせる（区分なし・履歴不足〈上場12か月未満〉・共通の部品の欠け）。今のP1〜P7に新しい項目を足す
- 対象の銘柄が増えるため、定義v2の検証（§7）は四半期ごとにやり直す

#### 登録の手順との対応（2026-10-14の調査、読み取りのみ）
今の手順（`common/registration/register_ticker.py`のdocstringと`CLAUDE_CODE_START.md`「新規銘柄登録時の必須手順」）:

| 手順 | 中身 | 実行 |
|---|---|---|
| Step 0 | カナダ企業チェック（yfinanceのcountry） | 手動 |
| Step 0.5 | `cik_lookup.csv`にstatus=provisioning・CIK・4フラグ・登録日・経緯を記録 | 手動 |
| プリフライト | `preflight_check.py`（上場3年未満・直近の書類が20-F等・収益のタグ不在）。警告だけで止めない | 自動 |
| Step 1 | `update.py TICKER`（company_facts→annual・normalized・Layer3・TTM） | 自動 |
| Step 2 / 2.5 | β（`beta_fetcher.py`）/ Software_Systemの区分（一時停止、10-Kで判断） | 自動 / 一時停止 |
| Step 3 / 3.5 | TANUKI VALUATIONの`pipeline.py`（tanuki=true）/ セグメントの確認（一時停止） | 自動 / 一時停止 |
| Step 4 | `audit.py --check-beta`（止めない） | 自動 |
| Step 5 / 5b | HypeCore（hypecore=true、`_poc.json`の有無で判定）/ EPS Analyzer（eps=true） | 自動 |
| Step 7 | `monitor_tickers.yaml`（Step 6〈`discover_config.json`〉は2026-10-23に削除、[[HOLDINGS-SINGLE-SOURCE-1]]） | 自動 |
| Step 7.5 | `report_consistency_check.py --ticker T --include-provisioning --include-yfinance-checks --fail-on-ng`（NGで昇格を止める） | 自動 |
| Step 8 | `registration_validator.py`（NG=0なら`--target-status`へ昇格） | 自動 |
| Step 8.5 | 対象システム横断チェック（4フラグ・segment_config・rpo_config・TAIL・monitor_tickers・EPSのチェックリスト） | 手動 |

今の手順に無いもの: 日足の過去分の取り込み（[[MARKETDATA-DAILY-HISTORY-POLICY-1]]）、STONKS SILO（赤字の質）、market_dataの属性（業種。週次のMarket Data Weeklyを待つ）。

定義v2 §6の共通の部品の入れどころ（案）:

| 共通の部品 | 入れる手順 | 理由 |
|---|---|---|
| 法人再編の確認（[[CIK-REORG-DETECTION-1]]） | Step 0.5の後・Step 1の前（プリフライトに足す） | CIKが違うと以降の取得が全部ずれる。`cik_lookup.csv`のCIKと`company_tickers.json`を照合する |
| Layer3の最初の提出日・保持期間（[[LAYER3-FIRST-FILED-DATE-1]]・[[LAYER3-RETENTION-PERIOD-1]]） | Step 1（`update.py`の中） | `update.py`はもともと1銘柄で動き、一括と同じ関数を通る。新しい経路は要らない |
| 日足の過去分（2021-01か上場日の遅い方から） | Step 1の後・Step 2の前（新しい手順） | Step 2のβ・Step 5のHypeCoreがmarket_dataを読む前に揃える |
| 業種のマスター・景気循環株の区分（[[SECTOR-MASTER-UNIFY-1]]） | Step 2の前後（Step 2.5と同じく業種を決める場所） | 区分なし（判定不能）の判定もここ。週次の属性の更新を待たない |
| 赤字の質・黒字化の見込み（[[DEFICIT-QUALITY-COMMON-1]]） | Step 4の後・Step 5の前（新しい手順） | stonks_silo=falseの銘柄でも計算する |
| 倍率の履歴（[[VALUATION-MULTIPLES-HISTORY-COMMON-1]]） | Step 5の前（上の後） | 日足・Layer3・業種・赤字の質が揃ってから作る |
| 一次データ（配当・増資、[[LAYER3-CAPITAL-ALLOCATION-FIELDS-1]]） | Step 1（Layer3に加われば自動で入る） | 同上 |
| 過去のstageの計算 | Step 5（HypeCoreの中、hypecore=trueだけ） | 登録の時点で取れる範囲の過去を作る |
| 区分なし・履歴不足・部品の欠けの知らせ | Step 8（`registration_validator.py`の新しい項目） | 昇格の前に人が見る |
| 確認の項目 | Step 8.5のチェックリストに1行足す | 手動の横断確認 |

#### 方針
依存: [[VALUATION-MULTIPLES-HISTORY-COMMON-1]]・[[SECTOR-MASTER-UNIFY-1]]・[[DEFICIT-QUALITY-COMMON-1]]・[[LAYER3-CAPITAL-ALLOCATION-FIELDS-1]]・[[LAYER3-FIRST-FILED-DATE-1]]・[[LAYER3-RETENTION-PERIOD-1]]・[[CIK-REORG-DETECTION-1]]と定義v2の確定（[[HYPECORE-STAGE-TIMESCALE-1]]）。関連: [[STAGE-LIFECYCLE-LABEL-MIXUP-1]]・[[HYPECORE-RECOMMENDATION-DUPLICATE-1]]・[[TANUKI-RECOMMENDED-G-HYPECORE-ORPHAN-1]]・[[MARKETDATA-DAILY-HISTORY-POLICY-1]]。実装しない

#### 一時停止（2026-10-14、Koichi了承）
Layer3の保持期間（[[LAYER3-RETENTION-PERIOD-1]]）・日足の履歴（[[MARKETDATA-DAILY-HISTORY-POLICY-1]]）・最初の提出日（[[LAYER3-FIRST-FILED-DATE-1]]）を先に片づけるため、定義v2の作業を一時停止する（今公開している理論株価の計算にかかわるため。バグ0の原則）

---

### [LAYER3-QUARTERLY-KNOWN-ERRORS-1] Layer3 の四半期の純利益に誤りが5件ある（上場前の SPAC の期間・同じ Q3 の二重・決算期の変更・年次と Q1〜Q3 の世代の混在）
**型・処置（2026-12-07）:** 型B（Layer3 の値の誤り）・登録のみ（実装しない。DUPLICATE-RULES-ZERO-EPIC-1 の間は新しい改善を行わない決まりのため、EPIC の後・またはチャット側の指示で着手）
**優先度:** 低（直近の TTM・IV・判定に届かない）
**分類:** SEC 層 / `common/sec_data/layer3_builder.py`・`q4_implied.py`
**登録日:** 2026-12-07
**発見:** 2026-12-07 段4a の試算（`tools/sim/step0_rule1_q4_compare.py --all`（段4a の後に削除。最後の版は 03d7df93c0^ にある）の差75件を company_facts の原値と1件ずつ突き合わせ）

#### 内容
- 5件（net_income の四半期。いずれも TTM 系列の 2021 年の点にだけ入り、直近の点〔2025〜2026〕には届かない）:
  - JOBY 2020-12-31 Q4: Layer3 −44.3、正しくは −33.9（年次 −114.2 − 9か月 −80.3）。上場前の SPAC（Reinvent）の期間 −63.9 が混ざる
  - RKLB 2020-12-31 Q4: Layer3 −12.3、正しくは −19.0（年次 −55.0 − 9か月 −36.06）。上場前の SPAC（Vector）の期間 −12.34 が混ざる
  - AVAV 2021-04-30 Q4: Layer3 20.8、正しくは 11.0（年次 23.34 − 9か月 12.37）。同じ Q3 が 2021-01-30・01-31 の2つの期末で入り、年次−Q1〜Q3 の合計が崩れる
  - RCAT 2024-04-30 Q4: Layer3 −5.9。決算期の変更（4月末→12月末）で暦年の四半期〔2024-03-31〕が旧会計年度の Q3〜Q4 と重なる
  - RCAT 2023-04-30 Q4: Layer3 −11.4、最新の値で揃えると −12.4。年次に最初の 10-K の値（−27.1）、Q1〜Q3 に最新の値を使い世代が混ざる
- 印（2026-12-07、段4a）: この5期には Layer3 の既存の印 `val_suspect="known_error"`（値は変えない）を付けた。台帳は `common/sec_data/val_guard.py::KNOWN_ERRORS`（銘柄＋期末日＋項目、各行にこの項目の ID）。EPS ANALYZER は Layer3 の印を `val_guard.get_suspect` で受け取って `quarterly.json` の `val_suspect` に出す（quarterly_bs と同じ関数。Q4 の `quarterly_*.json` は無いので quarterly_bs には出ない）。**この項目で直したら、台帳の行を消す**（5行）
- 同じ試算の小さな差: AVAV の4期（2020-01-25・2020-10-31・2021-10-30・2022-01-29）は Layer3 が YTD 差、会社の90日の直接値と 0.02〜0.05M ずれる。a と同じ扱いで印は付けない

#### 着手のときに確かめること
- TANUKI の TTM 系列（`common/sec_data/ttm/{T}_ttm_series.json`、6点）の**過去の点**の読み手を grep で洗い出す（チャート・stage_v2・倍率の履歴など）。読み手があれば、上の5件が出る点（JOBY・RKLB の 2021-09、AVAV の 2021-07 など）の影響を試算する

#### 投資判断への影響
現状なし（直近の点に届かない。過去の点の読み手は未確認）

#### 規模の見込み
小〜中

---


### [OUTPUT-INVENTORY-COMMON-LAYER-1] 出力の一覧（CHECK-INV）に`common/`直下の出力の段階が無く、画面が読むキーに書き手が無い場合も検査していない
**型・処置（2026-11-11 束ね）:** 型A・型E・根治策
**優先度:** 中
**分類:** 出力の一覧 / `scripts/inventory/build_output_inventory.py`・rcc CHECK-INV
**登録日:** 2026-11-11
**着手条件:** なし（登録のみ）
**発見:** FINDINGS 2026-11-06（commonの出力）・2026-11-03（stock.htmlの書き手の無い7キー）（束ね: `docs/architecture/BUNDLING_2026-11-11.md`）。**登録だけで、実装は許可されていない**

#### 内容
- 束ねた行: (1) `config/sector_master.json`・`docs/common/profitability.json`・`docs/common/multiples/{T}.json`・`docs/common/stage_v2/{T}.json`（2026-11-05〜06）がどの段階にも入らず、読み手0件・誰も読まないキーの検査の外にある (2) TANUKIの`stock.html`の836〜934行が読む7キー（`adj_net_income`・`conversion_rate`・`divergence_ratio`・`divergence_warning`・`ma_addback_detected_but_not_applied`・`ma_addback_excluded`・`rate_is_sector_default`）は今の書き手のコードに無く、古い履歴にだけ残る（転換率方式の廃止等）
- 方針: CHECK-INVにcommonの段階を足す。「画面が読むキーに書き手が無い」も検査（NG）にする。7キーを読む表示は消す
- 関連: [[OUTPUT-INVENTORY-CHECK-1]]（完了済み）・[[CHECK-REFERENCE-DEFINITION-1]]（書き手のコードが正）・[[STAGE-V2-ROLLOUT-1]]

#### 投資判断への影響
なし（今は読み手が無いことを各モジュールの説明文に書いている。7キーの欄は出ない）

#### 規模の見込み
小〜中
- **common直下の段階を実装済み（2026-11-27）**: `--layer common`（`LAYER_EXCLUDE`で`common/sec_data`・`market_data`・`macro_data`を重ねない）。出力8（`config/sector_master.json`・`split_price_ledger.json`・`monitor_tickers.yaml`・`docs/common/profitability.json`・`sector_class.json`・`multiples/{T}.json`・`stage_v2/{T}.json`・System HealthのDiscord）、ファイルを書かない部品17（`earnings_pending`・`guidance_gap`・`reverse_growth`・`handset_growth`・`shares_base`・`dilution`のキーの読み手と、`value_freshness`・`step_rules`・`market_pulse_data`・`method_change`・`fetch_failure`・`external_watch`・`external_api`・`reference_check`・`stonks_target`・`yfinance_utils`・`system_health`の呼ぶ所）を`PART_OUTPUTS`の表で出し、CHECK-INV-7（部品が無い・呼ぶ所が無いはNG、読み手の無いキーが新しくできたらWARN）。手で動かすスクリプト2つ（`common/screening/`の`--output`）は`MANUAL_CLI_WRITERS`。読み手0件の出力は無い。読み手のいないキー（誰も読まないキー54・部品のキー4〈`earnings_source`・`updated`・`age_days`・`estimates_fetched_at`〉）は消さず「残す」と理由を書いた（`sector_master.json`のrulesは定数の写しで読み手が無い→FINDINGS）。`filing_text`は未実装のため対象外。market_dataの`latest.json`はMarket Pulseの段階の出力に入っている。rcc NG 0・WARN 181のまま。**残り**: `stock.html`の書き手なし7キー（`adj_net_income`・`conversion_rate`・`divergence_ratio`・`divergence_warning`・`ma_addback_detected_but_not_applied`・`ma_addback_excluded`・`rate_is_sector_default`）を読む表示の削除（TANUKIの画面の変更なので別に。書き手なしのキーが新しくできたらINV-5がNG）
- 2026-11-11 直し済み（`bb99b0ffb5`）: 一覧の`json_keys`・`json_parents`がリストの100件超で先頭50・末尾50件しか見ず、日付つきのリスト（`market_data.json`）が増えるたびに古い件にだけ残るキー（`roll_suspect`）が窓から外れてNG-INV-5が出た。全件のキーの和集合にし、キーの控えの名前をfile_keys_v2.jsonに上げた（rcc NG 1→0、件数が増えても結果が変わらないテスト）

---

（[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]は2026-12-10、確認に合格して完了、BACKLOG_DONE.md「2026-12-10（完了）」参照）
---

### [TEST-ISOLATION-GUARD-1] テストが実データ・今日の日付・外部の通信に依っていて、日付が進むと失敗し（2028・2029年）、新しい段を足すと本物の取得・書き込みが動く
**型・処置（2026-11-11 束ね）:** 型C・型A・根治策
**優先度:** 低
**分類:** テスト基盤 / `tests/conftest.py`
**登録日:** 2026-11-11
**着手条件:** なし（登録のみ。2028-01-01までに）
**発見:** FINDINGS 2026-11-03の2行（2028・2029年に失敗）・2026-11-05（登録のテスト）（束ね: `docs/architecture/BUNDLING_2026-11-11.md`）。**登録だけで、実装は許可されていない**

#### 内容
- 束ねた行: (1) `tests/test_conditional_tags_and_stale_latest.py`が実データを読み、最新期が「今から何年以内」の範囲にある前提で、時刻を2028-01-01に進めると失敗する (2) Layer3・EPSの固定データのテスト17本（`test_eps_analyzer_*`・`test_extract_key_facts_*`・`test_layer3_shares_non_additive.py`・`test_tag_fallback_selection.py`等）が固定データの期末・申告日が「今から何年以内」から外れると失敗し、時刻を2029-01-01に進めると失敗する (3) 登録の手順のテスト2本（`test_register_ticker_preflight.py`・`test_registration_consistency_gate.py`）が新しい段（Step 1.5・1.6）を差し替えておらず、ゲートの途中で本物のyfinanceの取得とリポジトリのファイルへの書き込みが動いた（直し済み`9dbb2fa974`）
- 方針: conftestで「今日」を固定する仕組みと、リポジトリのデータのフォルダへの書き込み・外部への通信を禁止する仕組み（新しい段を足したとき差し替えの漏れが失敗として出る）
- 確認の道具: scratchpadのtime-machine（時刻を進めてtests全体を回す）

#### 投資判断への影響
なし（2028年からpytestのゲートが止まる。ゲートが止まると全ての変更が止まる）

#### 規模の見込み
小〜中

---

### [METHOD-CHANGE-NOTICE-ACCURACY-1] 計算方法の変更の通知（🛠）の内訳が誤る: 古い形の印・試算のEPSが公開のEPSと食い違う
**型・処置（2026-11-11 束ね）:** 型C・根治策
**優先度:** 低
**分類:** 通知 / `config/method_change.json`・`scripts/method_change_scope.py`・`score_watcher`
**登録日:** 2026-11-11
**着手条件:** なし（登録のみ）
**発見:** FINDINGS 2026-11-03の2行（古い形の印・試算のEPSの食い違い）（束ね: `docs/architecture/BUNDLING_2026-11-11.md`）。**登録だけで、実装は許可されていない**
**照合と一部実装（2026-11-27、`docs/architecture/METHOD_CHANGE_NOTICE_AUDIT_2026-11-27.md`）:** 11-16〜11-26の公開（PARSER段1〜UPSIDE・STONKS ①）の通知を、`score_watcher`の再生で照合: 変化205件のうち🛠は29件、**内訳の誤りは0件**（「残り」は29件とも+0.0、scopeの試算と公開の差は3,659項目で1件〈METの`timing_score`、株価依存〉）。BACKLOGの2つの型はこの期間には起きていない（古い形の件は2026-11-02までの9件だけ・EPSが動く公開が無かった）が、止める仕組みが無かった。直した（通知の表示と形の検査だけ）: `validate_changes`（古い形は11-02まで・新しい形の形・重複。`method_change_scope.py --write`が検査）、ファンダの「残り」を「試算と公開の違い（相場ではない）」に、乖離率の「残り」に試算と公開の理論株価の差を添える。**残り**: scopeを作る試算のEPSを公開の値にそろえる（手順に1行）

#### 内容
- 束ねた行: (1) `config/method_change.json`の古い形（`{id, date}`）の印`QUARTERLY-BASIS-MIX-1`で、11-02のTANUKI SCOREの通知4通の変化がすべて🛠の下に入った（Q3の10-Q・相場による変化を含む）。古い形で新しい件を足すことを止める仕組みが無い (2) EPSが動く計算方法の変更で、手元の試算のEPS（SEC・Grok・Alpha Vantageを呼ばない）が公開のEPSと14銘柄で食い違い、scopeのbefore→afterと「計算方法の分／残り」が誤る（FCF-DEFINITION-SINGLE-SOURCE-1-3のSOUN: 「60→50／残り −15」、実際は60→35の全部が計算方法の分）
- 方針: `method_change.json`の形の検査を足す（新しい形`{id,committed_at,scope}`以外を足せない）。scopeのEPSは公開の値を使う
- 関連: [[METHOD-CHANGE-PUBLISH-TIMING-1]]（移設済み）・[[FCF-DEFINITION-SINGLE-SOURCE-1]]

#### 投資判断への影響
なし（通知の見出し・内訳だけ。値は正しい）

#### 規模の見込み
小

---

（[[TAIL-REVIEW-PERIOD-FILTER-1]]は2026-10-30、実装・push済みで完了、BACKLOG_DONE.md「2026-10-30（完了）」参照）

---

（[[MARKETDATA-DAILY-HISTORY-POLICY-1]]は2026-10-26、決まり・登録の手順・9銘柄の取り込みで完了、BACKLOG_DONE.md「2026-10-26（完了）」参照）
---

（[[FCX-CAPEX-2026Q2-MISSING-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[LAYER3-LATEST-FILING-TAG-DROP-1]]は2026-10-14、実装・push済みで完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

### [UNIVERSE-REBALANCE-2026Q4-1] 登録銘柄の入れ替え（削除→データの修正→登録）
**型・処置:** 運用
**優先度:** 中
**分類:** 全サブシステム（CLAUDE_CODE_START.md Step 8.5）
**登録日:** 2026-11-22
**着手条件:** 上の行列の後。削除は[[STONKS-DEFICIT-REALITY-EPIC-1]]の①より前
**削除済み（2026-11-23）:** 削除の14銘柄（KULR・QBTS・SPIR・BBAI・RDW・RXRX・FCX・SCCO・XOM・PEP・PM・MO・VZ。**ONDS は 2026-12-11 保有のため登録に戻した**〈下記〉）を`cik_lookup.csv`の`status=retired`にし、専用のデータ・設定のキーを消した（試算: 残る82銘柄の理論株価・判定の変化0）。市場データ（`common/market_data/`）はFCX・MO・PEP・PM・VZ・XOMがS&P500の構成銘柄で全S&P500が取得対象のため残す。STONKSの対象は24→17（BBAI・KULR・ONDS・QBTS・RDW・RXRX・SPIR）。**修正（HON・ASTS）・登録は残る**ので本件は閉じない。確認は`CLAUDE_CODE_START.md`手順41

#### 内容
- 削除（Koichi決定）: KULR・QBTS・SPIR・BBAI・RDW（投資対象の水準に達していない。ONDS も当初は削除の一覧にあったが、2026-12-11 保有のため登録に戻した〈2026-12-03 に500株取得〉）、RXRX・FCX・SCCO・XOM（機能が構造的に働かない）、PEP・PM・MO・VZ（守り株のうち役割が重なる。KO・JNJ・CAKE・WMTは景気後退期の指標として残す）
- データを直して残す: HON（分社。[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]と一緒に）、ASTS（**2026-12-24 に済**: 営業利益・TTM の期末・収益の段階〈赤字〉・種類株の分母〈B・C を足す。3.30→2.54〉。決定は `TANUKI_SHARES_STEP0.md` 末尾。BROS は OpCo の持分単位を XBRL から足す）
- 登録の順: 銀行（[[BANK-ACL-MACRO-SIGNAL-1]]）とAI投資の確認用 → 景気指標を兼ねる銘柄 → その他。数銘柄ずつ、定時の実行の合間に
  - AI投資の確認用: ORCL・ANET・MU・SMCI・CRDO・PWR・ETN・MPWR・BE・FIX・MTZ・POWL・NVT・CIEN・WDC・SMTC・APLD
  - 景気指標を兼ねる: ADP・LOW・WYNN
  - 質の高い成長株: CRWD・PANW・SNOW・MDB・WDAY・TEAM（2026-12-25 に登録済み）・HUBS・TTD・NFLX・UBER・DASH・ABNB・DUOL・MELI・VEEV・FIG・PATH（残り11銘柄）
  - 金融: MA・AXP・PYPL・HOOD・COIN・AFRM・UPST・IBKR・SCHW・CHYM・HNGE・OSCR
  - ヘルスケア・消費・防衛・電力: ISRG・VRTX・REGN・UNH・TMO・DXCM・HIMS・COST・MCD・CMG・NKE・LULU・RTX・NOC・GD・KTOS・NEE・NRG・BWXT・GE（分社後の期間の扱いを先に決める）
  - STONKS向け: OKLO・SMR・ACHR・TEM・RGTI・LUNR・RIVN・AUR・SYM・SERV・OUST
  - 最初の決算書類の後: ANT・SPCX・AMBQ
  - 20-Fの可能性があり要確認: SHOP・NBIS・ARM・CLS・MNDY・GLBE・ONON・BLSH
- 2026-12-11 に登録した（保有のため）: ONDS（登録に戻した）・AVGO（旧CIKは 1649338〔FY2016・17〕・1441634〔FY2009〜15〕の2段で `cik_history.json` に登録。以前の 1054374 は別の会社〔Broadcom Corp〕で誤り）
- 2026-12-11 に登録した（AI投資の確認用、1回目〔6銘柄〕）: ORCL（3セグメント）・ANET・MU（4セグメント。FY2026 の売上が前年の3.6倍のため暫定の成長率は0.10）・SMCI・CRDO・PWR（2セグメント）。セグメントの成長率は直近の通期の実績の伸び（0.20上限）の暫定値で、Koichi の見直し待ち。既存84銘柄の理論株価・判定の変化0、浅い段の要約から5銘柄を外した（CRDO は S&P500 外）。2回目（登録済み）: ETN（5セグメント）・MPWR・BE・FIX（2）・MTZ（5〔Other を除く4で設定〕）・POWL。BE は TTM の営業利益が黒字（567百万ドル）のため STONKS SILO の規則（赤字の持続）では対象外。3回目（登録済み。AI投資の確認用の17銘柄は完了）: NVT（2セグメント）・CIEN（4）・WDC（1）・SMTC（3）・APLD（2。HPC は前年がほぼ0で成長率は暫定0.20）。APLD は赤字（TTM営業利益 −58百万ドル）で STONKS SILO の対象。**要確認**: SMTC は最新期の営業CF・設備投資が未取得（WARN-63、DCF信頼性LOW→WATCH）・fyキー競合（WARN-22/23）、APLD は会計恒等式（WARN-29・2025）・株式数の単位（WARN-59・2021）・PS（WARN-10）の WARN が未確認のまま
- ゲート3種（2026-12-12、登録3回の後の状態＋見立ての記録の追加。kaihatsu 66f8bd4ab2 の上）: pytest 3394 通過・失敗1・skip 4（`tests/ src/subport/day_trade/test_logic.py`、915秒。失敗は BACKLOG 追加で件数の行が24のままだったこと→25に直して通過）、rcc NG 0・WARN 212、audit NG 0・WARN 212
- rcc の WARN 172→212 の内訳（2026-12-12、基準は 133bde4dc0 の同じ rcc。pytest 全件の再実行 3401 通過・失敗0・skip 4）: 増42・減2。**新しく登録した17銘柄の分が40件**（APLD 11・WDC 7・NVT 6・SMTC 5・MU 4・CRDO 2・SMCI 2・ETN 1・MPWR 1・MTZ 1。ONDS・AVGO の増は0）。残りの増2は一覧の WARN-INV-6/6b（既存の層）、減2は PAYS WARN-50・ONDS WARN-51。40件のうち 34件は既に確認済みの型（WARN-64 年次の組み替え18〔WDC 7・NVT 6・APLD 2・SMTC 2・MPWR 1〕、WARN-21/44 段差型急変12〔MU・CRDO・SMCI・APLD。実際の急成長〕、WARN-35 再構成2〔ETN・MTZ〕、WARN-40 DCF検証 APLD・WARN-50 SMCI IV過大）、未確認6件は APLD（WARN-59 株式数の単位 2021・WARN-29 会計恒等式 2025・WARN-10 PS異常値）と SMTC（WARN-63 最新期の営業CF・設備投資が未取得・WARN-22/23 fyキー）。**データの誤り・取りこぼしの疑い**: SMTC WARN-63、APLD WARN-59・29・10（確認が要る）、SMTC・ONDS・WDC の D&A（FINDINGS・STEP 0）。**既知の型（台帳の対象）**: WARN-64・21・44・35・22/23・40・50。直していない
- BE が STONKS SILO の対象に入らない理由（2026-12-12 確認）: 対象は common/stonks_target.py の規則（TTM営業利益の符号を持続の条件に通した最後の状態が赤字、金融業種は除く）だけで決まる。BE は profitability.json の4か月末（2026-08〜11）がすべて黒字（TTM営業利益 +567百万ドル・率14.8%、ttm_end 2026-09-30）、業種は Industrials で金融ではない→規則どおり対象外。APLD・ONDS は4か月末とも赤字で対象。規則を変える話ではない
- 2026-12-24 に登録した（景気指標を兼ねる）: ADP・LOW・WYNN（Step 8.5 の手順。20-F でなく10-K・米国。SIC は 7374・5211・7011）。ADP は報告セグメント2つ〈Employer Services 14,831.4／PEO Services 7,128.1百万ドル、FY2026〉・WYNN は4つ〈Wynn Palace・Wynn Macau・Las Vegas Operations・Encore Boston Harbor、FY2025〉を `segment_config.json` に暫定の成長率（直近の通期の実績の伸び。ADP 0.07／0.07、WYNN 0.04／−0.04／0.00／−0.01）で設定、LOW は1つ（Other の FBM・ADG は報告セグメントでない）で設定なし。3銘柄とも TTM 営業利益が黒字（4か月末すべて）なので、`common/stonks_target.py` の規則で STONKS の対象外。TAIL は保有でないので登録しない。理論株価は ADP 205.59・LOW 128.81・WYNN −7.82。既存101銘柄の理論株価・判定の変化0（前後の連鎖 TANUKI→HypeCore→TANUKI。保有11銘柄も0）。rcc は NG 0・WARN 207→210: 新しい銘柄の分は WYNN の WARN-40〔理論株価が負。純債務 9.2B が事業価値 約 82/株を上回る。台帳に登録〕1件、残り2件は登録の1銘柄の実行の印〔WARN-INV-6 の `last_partial_run_at`〈_freshness.json〉・`method_change_prev_missing`〈HypeCore の出力〉。次の定時の SEC Data Update・HypeCore で消える〕。セグメントの成長率は Koichi の見直し待ち
- 2026-12-25 に登録した（質の高い成長株、1回目〔6銘柄〕）: CRWD・PANW・SNOW・MDB・WDAY・TEAM（Step 8.5 の手順。6銘柄とも10-K・米国〈TEAM は yfinance の country が Australia だが10-Kを提出する米国の登録会社〉。報告セグメントは6銘柄とも1つ〈10-K原文で確認、`segment_review.json` に引用〉のため `segment_config.json` の設定なし＝暫定の成長率なし・Koichi の見直し待ちに足すものなし）。種類株は12-24 の決定どおり: WDAY〈A 210M・B 47M〉・TEAM〈A 169.6M・B 94.1M〉の B 株は経済的な権利が A と同じ〈10-K: 配当・清算の権利は同一〉で、加重平均株数が両クラスを含むため追加なし〈shares_note なし〉。CRWD は B が A に自動転換済みで1クラス。既存の銘柄の理論株価・判定の変化0〈登録の前後に全銘柄をTANUKI→HypeCore→TANUKIで回して比較。104銘柄で理論株価0・判定0〉。rcc の WARN 211→221（+10、すべて新6銘柄）: WARN-51 STONKS対象 3〈CRWD・SNOW・MDB。赤字で対象、次の Stonks Silo Update で results.json に入る〉・WARN-64 年次の組み替え 5〈CRWD 4・WDAY 1。未確認〉・WARN-26 BS項目遷移 1〈CRWD short_term_investments。未確認〉・WARN-21 Revenue段差 1〈SNOW 2021→2022 592M→1,219M。未確認〉。確認済みの台帳には足していない）
- 2026-12-25 に登録した（質の高い成長株、2回目〔5銘柄〕）: HUBS・TTD・NFLX・DASH・ABNB（Step 8.5 の手順。5銘柄とも10-K・米国・12月期。報告セグメントは5銘柄とも1つ〔10-K原文を `segment_review.json` に引用〕のため `segment_config.json` の設定なし。NFLX は10対1の分割〔8-K 2025-11-14、accn 0001065280-25-000450〕を `config/split_history.yaml` に追加〔Layer3 の四半期の EPS が2024Q1〜Q3 は分割前・2025Q1以降は分割後で混在していたため。EPS ANALYZER の四半期の株数は43.4〜44.0億株でそろった〕。既存の銘柄の理論株価・判定の変化0〔登録の前後に全110銘柄を TANUKI→HypeCore→TANUKI で回して比較。保有11銘柄も0〕。新5銘柄の理論株価・判定〔連鎖の試算〕: HUBS 793.72 BUY・TTD 50.57 HOLD・NFLX 62.07 HOLD・DASH 220.53 WATCH・ABNB 269.74 BUY。5銘柄ともセグメントは General の1つで、成長率は規則の値ではなく推奨成長率〔recommended_g〕で決まる。規則の値（参考）: HUBS 0.155〔実績 0.2012・予想 0.1087・32人〕・ABNB 0.1177〔0.111・0.1243・42人〕・TTD 0.20〔上限〕・NFLX 0.1575・DASH 0.20〔上限〕。TTD・NFLX・DASH は yfinance のアナリスト予想が取れておらず実績だけの値。rcc の WARN 220→230〔+10: 新銘柄の分 8 = HUBS WARN-64 年次の組み替え4・WARN-26 短期債務の遷移1、ABNB WARN-64 2・WARN-45 CapEx 段差1。ほか WARN-INV-6/6b の method_change_prev_missing・last_partial_run_at 2〜3件は既存の層の出力のキーで本件と無関係〕。STONKS SILO は4銘柄とも黒字のため対象外の見込み〔次の Stonks Silo Update で確認〕。MU の上書きの理由に FY2026 の10-K〔accn 0000723125-26-000023〕の原文の根拠を書いた。次の回は 2026-12-26 に登録済み〔下の行〕。残りは MELI・FIG だが、[[ANNUAL-BASIS-GENERATION-1]] の後）
- 2026-12-26 に登録した（質の高い成長株と GE、3回目〔5銘柄〕）: UBER・DUOL・VEEV・PATH・GE（Step 8.5 の手順。commit 33fd7e8786、push 済み）。5銘柄とも米国〔yfinance の country〕・10-K。報告セグメント〔10-K 原文を `segment_review.json` に引用〕: DUOL・VEEV・PATH は1つで設定なし、UBER は3つ〔Mobility 29,670／Delivery 17,248／Freight 5,099百万ドル、FY2025〕、GE は2つ〔Commercial Engines & Services 33,314／Defense & Propulsion Technologies 10,554百万ドル〕を `segment_config.json` に設定〔growth は表示用で成長率は規則が決める〕。理論株価〔連鎖の試算〕: UBER 137.25・DUOL 594.73・VEEV 269.49・PATH 26.11・GE 103.73〔GE は HOLD・割高、funda 25〕。浅い段の要約から GE・UBER・VEEV を外した〔n 436→433〕。既存銘柄の出力ファイルに変更なし〔TANUKI→HypeCore→TANUKI の全銘柄の前後比較は今回は回していない。次の定時の連鎖で確認〕。ゲート: pytest 3617 通過・失敗0・skip 5、rcc NG 0・WARN 229→243、audit exit 0。**WARN の内訳〔+14、登録前の a9af95ee0e と今の同じ rcc の差、減0〕**: ①GE の WARN-64 年次の組み替え10件〔Revenue 2020〜2023・NetIncome 2021・2022・OCF 2020〜2023〕・WARN-35 営業利益取得不可〔FY2025〕・WARN-21 Revenue 段差〔2022 76,555M→2023 35,348M〕＝**分社の影響**〔2023-01 GE HealthCare・2024-04 GE Vernova。初回の提出と今の値で基準が違う〕。確かめた結果は下の [[ANNUAL-BASIS-GENERATION-1]]。②UBER の WARN-29 会計恒等式が4年度〔2019・2020・2022・2023〕で成立しない＝**原因は未確認**。③WARN-INV-6 `method_change_prev_missing`〔HypeCore〕1件＝登録の1銘柄の実行の印。この印を持つ `_poc.json` は5つで、UBER・DUOL・VEEV・PATH・GE と一致した〔前例どおり。**確認: 次の定時の HypeCore の後に、5ファイルから消えたか**〕。**CHECK-41 の revenue 突合**: 登録の Step 7.5 で DUOL・PATH は「実行されなかった」と出た。原因は取得元で、Yahoo の income_stmt に `Total Revenue` の行が無い〔`Operating Revenue` はある。HUBS でも同じ＝全銘柄で実行されていない可能性〕→ [[CHECK-41-YFINANCE-REVENUE-ROW-1]]。DUOL・PATH は 10-K の売上と手で突き合わせて一致〔DUOL 1,037,589／748,024、PATH 1,610,572／1,429,664千ドル。yfinance の Operating Revenue との差は +0.19%・+0.17%・0.00%・0.00%〕。
- 2026-12-26 に登録した（質の高い成長株、最後の回〔2銘柄〕）: MELI・FIG（Step 8.5 の手順。登録だけの commit、push 済み。`08cfd711a8`）。年次の売上は10-K〔MELI FY2025 28,893百万ドル、FIG FY2025 1,055.788百万ドル〕と一致。**MELI**〔10-K・Uruguay〔yfinance の country〕・12月期〕: ASC 280 の報告セグメントは地理で4つ〔Brazil 15,201／Mexico 6,475／Argentina 5,962／Other Countries 1,255、合計 28,893百万ドル〕で `segment_config.json` に設定。理論株価 6,578.80〔乖離 +330%、HOLD、funda 25〕、TTM 5点・基準は直近2年平均 10.43B、成長率 0.20。金融事業の扱い: sector_master は `financial=False`〔Consumer Cyclical・SIC 7389〕で今の規則どおり。**気になる点**: 営業CF 12,116M〔FY2025〕が純利益 1,997M の6倍で、貸出の元本の増加 6,659M は**投資CF**〔`IncreaseDecreaseInPrincipalLoansReceivableNet`〕に、貸倒引当 3,091M は営業CFに足し戻されるため、FCF 10,773M は貸出の伸びを引いていない〔引くと約 4,114M〕。SOFI 型〔貸出が営業CFを赤字にする〕の逆で、FCF が大きく出る側。規則は変えていない〔報告のみ〕。**FIG**〔10-K・米国・12月期、2025年7月上場〕: formal segment は1つで設定なし。理論株価 133.08〔乖離 +842%、PASS、funda 10〕。年次3点〔FY2023 1,041M・FY2024 −68M・FY2025 243M〕・TTM 系列なし〔点が足りない〕・基準は直近1年 243M・成長率 0.353。**気になる点**: FY2023 の FCF は Adobe の合併の解約金 $1.0B〔その他の収益〕を含む一過性〔基準は直近1年なので使われないが5年平均 405M に入る〕。FY2025 の株式報酬 1,364M には上場時の累積費用 975.7M〔一回限り〕が入り、RSU の純額決済の源泉税 499.8M〔FY2024 418.1M〕は財務CFで、FCF に入らない。点が3点ちょうどで、理論株価が出る今の規則どおり。既存銘柄の理論株価・判定・スコアの出力ファイルに差なし。
- 2026-12-24 の確認〔データを直して残す2件。段7〈PARSER-LAYER3〉の後〕: **ASTS**（2026-12-24 に営業利益も株数も直した〈段7f・種類株の分母〉）: 営業利益は四半期の pretax 法（年次と同じ規則）を `layer3_builder` に足し、`docs/common/profitability.json` の TTM の期末が 2021-03-31 → 2026-09-30 になった（ASTS は申告が OperatingIncomeLoss を 2021Q1 でやめ、売上総利益の行が無い）。株数は2026-12-24に直した〈決定は TANUKI_SHARES_STEP0.md 末尾。以下は直す前の記録〉: 理論株価の分母 300.1M は Class A の加重平均だけで、表紙の合計 390.1M（A 300.7M・B 11.2M・C 78.2M）の B・C 計 89.4M（22.9%）が入らない。10-Q の純損失のうち非支配持分への按分が 39.4M/171.8M＝22.9% で B・C の割合と一致する（Up-C: B・C は同数の持分単位と対で A に交換できる）ので、会社全体の損益に対する理論株価を A だけで割ると約30%高く出る。`TANUKI_SHARES_STEP0.md` に「B・C をどう扱うかは別の判断」とあり決定が無いため直していない（決めるのは Koichi さん: B・C を分母に入れる〈全クラス〉か、A だけのまま印で出すか。入れる場合は PLTR〈A・B・F〉・SOUN〈A・B〉の扱いも同じ規則に）。**HON** は一部だけ。分割の比（2026-06-29 の 1:2、`split_price_ledger.json` は status mismatch）は台帳にある。残り: TTM の FCF が 2026-09-30 で 1,274M（前年同期 6,526M）と組み替えの前後で混在し（`basis_mixed: true`）、理論株価 25.21 の FCF の基準はこの混在した値。分社後の期間の基準の揃えは未実施
- 登録しない: TSM・ASML・NVO・SPOT・NU・PONY・RZLV・GRRR・POET（20-F等）、EDIT（創薬）、SHEL（資源）、VWAV・ASPI・BLND

#### 規模の見込み
大（銘柄数が多い。1回ごとに全銘柄の検証）

---


### [HUMAN-JUDGMENT-LOG-1] Koichi の短期の見立てを記録し、システムの判定と30・60・90日後のリターンで比べる
**型・処置:** 新機能（案2＝記録だけ先に始める）
**優先度:** 低
**分類:** 共通の部品・記録（tools/judgment_log.py）
**登録日:** 2026-11-06（IDEAS_AND_WATCH.md から移設 2026-12-12）
**着手条件:** 評価と画面は**最初の30日の結果が出る 2027-01 上旬**に作る（それまで作らない）
**決定（Koichi、2026-12-12）:** 案2（記録だけ先に始める）。向きは買い（long）・売り（sell）・見送り（avoid）の3つ。同じ銘柄・30日以内は最初の1件だけ数える。過去の見立ては `human:koichi:retro` で足す
**進捗（2026-12-12）:** `tools/judgment_log.py`（`add`・`list`）と記録 `docs/value-monitor/judgment_log/data/judgment_log.json`（形は fear_regime_log.json の judgments と同じ）。入りの株価・S&P500・F&G・その日のシステムの判定は自動で埋め、行に固定する。数えない行は `counts_in_eval=false`（記録を足すたびに全行で付け直す）。遡及の5行: 2026-11-21 AVGO 買い・2026-11-22 INTU・CRM・NOW 見送り（見通しの悪化による下落）・2026-12-03 ONDS 買い。AVGO・ONDS は登録が 2026-12-11 のため、その日のシステムの判定は無し（system: null）。11-21・11-22 は週末で、入りの値と F&G は直前の営業日（11-20）。経緯: docs/architecture/HUMAN_JUDGMENT_LOG_STEP0.md

#### 内容（作る残り、2027-01 上旬）
- 評価: `counts_in_eval` の行ごとに 30・60・90日後の銘柄の値上がり率・S&P500 の値上がり率・その差（超過。売りは符号を反転、見送りは「持っていたら」の超過）。システムの判定と向きが違った見立てだけの成績も別に出す。恐怖の局面の候補（fear_regime:*）と同じ表に並べる。各向き 20 件未満は「参考」と明記し勝率を出さない
- 画面: 小さい別ページ（docs/value-monitor/judgment_log/）。記録 JSON を読むだけ。評価の計算は Python の1か所（`evaluate()`）
- 以降の見立ては Koichi が1行で言い、Claude Code が `judgment_log.py add` で記録する

#### 規模の見込み
小

---

### [UNIVERSE-TWO-TIER-1] 登録の範囲を2段に分ける（深く見る段＋広く浅く見る段）
**状態（2026-12-14）: 手順63 合格**（定時は schedule の遅れで起動せず、手で実行〔run 49173978620〕。浅い段は ok 445・failed 0・`deep_unchanged: true`・849秒。深い段の除外 58）。残りは中型株の追加と、進捗の「残り」の項目

**型・処置:** 設計の決定・新機能
**優先度:** 中
**分類:** 銘柄の範囲・共通の部品・全サブシステム
**登録日:** 2026-11-22
**決定（Koichi、2026-11-22）:** この方向で進める
**着手条件:** 公開と確認の行列の後。[[UNIVERSE-REBALANCE-2026Q4-1]]の登録（数銘柄ずつ）の流れと統合して設計する
**動機:** 世間に誤解されている掘り出し物は、多くの人が見ている銘柄（今の登録銘柄・ニュース）からは出にくく、数字の条件から機械的に洗い出す方が向く。ただし登録を単純に広げると、銘柄ごとの例外対応で「バグ0」の運用が回らなくなる

#### 内容
- 深く見る段: 今の登録銘柄（入れ替え後で約80〜100）。TANUKI・STONKS・HypeCore・TAILのすべて、個別設定（セグメント・RPO等）あり。不具合は今どおり「バグ0」
- 広く浅く見る段: S&P500＋中型株指数など約900。SECの標準の項目と株価だけで機械的に計算できる指標（成長率・利益率・FCF・希薄化・倍率・自分の過去と比べた割安さ等）。個別設定なし。異常な値は直さず印を付けて除外
- 浅い段で網にかかった銘柄だけを深い段に昇格する
- 前提として決めること: (1) 浅い段には「バグ0」を適用しないとCHAT_RULES.mdに明記する (2) 浅い段専用の計算は作らず、共通の部品（Layer3・倍率の部品・profitability）をそのまま使う
- 影響の洗い出し: SECの取得の量（10件/秒以下）、GitHub Actionsの実行時間、リポジトリの容量、出力の一覧（CHECK-INV）とrccの範囲。対象の一覧はMarket Pulseの`sp500_tickers.json`が使える
- [[FEAR-REGIME-CANDIDATE-SCREEN-1]]（Extreme Fearのときの候補抽出）は浅い段を対象にすると効果が大きいので、組で設計する

#### 進捗（2026-12-11）
- STEP 0（`docs/architecture/UNIVERSE_TWO_TIER_STEP0.md`）→ 決定（銘柄ごとのデータを残さない・まず S&P500・Weekly の後段・案A・検査3つ）→ 実装して S&P500 の456銘柄で公開（`src/universe/shallow_screen.py`・`docs/value-monitor/universe_screen/`・Market Data Weekly の後段に `continue-on-error`）。欠けた指標には理由（定義上・業種として対象外・取れない）を付け、一覧ページは条件で絞るとき「判定できない」の欄に分ける。FCF 利回りの欠けは cf_lines の追加取得で 64 銘柄中 30 が埋まる（+7分）
- **残り**: 中型株（MDY の397銘柄。S&P500 で役に立つと分かってから）／FEAR-REGIME の条件を浅い段の一覧の絞り込みとして出す（funda・IV は昇格後）／〈済〉CHAT_RULES に「浅い段にはバグ0を適用しない」を明記（2026-12-11）

#### 投資判断への影響
あり（候補の母集団が広がる）

#### 規模の見込み
大

---

### [HYPECORE-MARKET-WIDE-DRAWDOWN-1] 市場全体の急落で、HypeCore の stage と TANUKI SCORE が売り寄りに振れる
**型・処置:** 型A（定義のずれ）・調査から
**優先度:** 中
**分類:** HypeCore・TANUKI SCORE / `src/value/hypecore/hypecore.py`・`src/value/tanuki_valuation/pipeline.py`
**登録日:** 2026-11-22
**発見:** 2026-11-22 チャット（F&G 9.6の極端な相場で、画面の数字を実際の終値・外部の情報と突き合わせた）
**着手条件:** 上の行列の後
**関連:** [[FEAR-REGIME-CANDIDATE-SCREEN-1]]、[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]]

#### 内容
- 11/21 の TANUKI SCORE は全98銘柄中 TRIM 26・BUY 19（F&G 9.6 の日）
- TRIM は「funda≥50、upside<−30%、HypeCore の stage≥3」（`pipeline.py`）。stage は株価の絶対値（ピーク比・MA200乖離・RSI・3か月の値動き）で決まり（`hypecore.py` `determine_stage`、S4の条件C・D）、市場全体の下落と個別の期待剥落を区別しない。下落で stage 2→4 に移った割高な銘柄が機械的に TRIM になる（例：CDNS・TDY が HOLD→TRIM）。SELL（tech）も同じ（FCX が HOLD→SELL）
- TANUKI SCORE は毎日の株価と、週1回の HypeCore の stage（11/21の判定は11/18終値ベース）を組み合わせている
- 直す案：stage の判定に市場（SPY または業種ETF）と比べた相対の下落を使う／市場全体の急落の局面（VIX・F&Gの帯）では TRIM・SELL（tech）に注記または保留
- 軽微：`_calc_timing` は F&G<30 で一律+40（9.6でも29でも同じ）
- 影響範囲：TANUKI SCORE、score_history、Market Pulse の監視銘柄の表、TAIL
- 点検して問題なし（記録）: TANUKI の本体の IV は割引率10%・Rf 4.3%の固定で、10年債の1日の変動（−14bp）は IV に入らない／STONKS SILO は11/20終値で更新済み／TANUKI TAIL は株価で警告を出す作りではない

#### 投資判断への影響
今あり（市場全体の急落で売りの判定が増える）

#### 規模の見込み
中

---

### [MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1] MACRO PULSE の S&P500 の1日遅れと、FRB の局面の判定の揺れ
**型・処置:** 型A（入力の時点のずれ）・不具合
**優先度:** 中
**分類:** MACRO PULSE / `05_liquidity.csv`・`05_fed_context.csv`
**登録日:** 2026-11-22
**発見:** 2026-11-22 チャット（F&G 9.6の極端な相場で、画面の数字を実際の終値・外部の情報と突き合わせた）
**着手条件:** 上の行列の後
**関連:** [[BANK-ACL-MACRO-SIGNAL-1]]
**段の切り替わりの部分（2026-11-27）:** [[MARKETPULSE-REVIEW-EPIC-1]]の順4で実装済み（`SIGNAL_STEPS`の22境目を直線補間L=3・局面は週次の前の行から2ptの幅・`05_weekly_analysis.csv`に`basis`列・スコア推移のグラフに基準の変更の線。境目の幅は連続性の物差し〈LIPSCHITZ_MAX=10〉から出す。直近197日で局面の切替7→5・往復2→1）。AIの説明のずれは順2で済み。**残り**: ミシガンの手入力の仕組み・8指標の取り込みの遅れの点検
**日付・鮮度の部分（2026-11-27）:** [[MARKETPULSE-REVIEW-EPIC-1]]の順1で実装済み（`common/value_freshness.py`。`05_liquidity.csv`に`sp500_asof`・`hy_spread_asof`を記録、System Health [Q]が判定）。S&P500はFREDのSP500系列が1営業日遅れで公表されるため、値は変えず日付を残して鮮度で見る。局面の判定の揺れ（同じ声明でBALANCEDとTIGHTENING）は[[FED-POLICY-PAGE-1]]の影響範囲に残る

#### 内容
- `05_liquidity.csv` の S&P500 が1日遅れ：11/20 の行が 7,175.83（＝11/19終値）、11/19 の行が 7,323.63（＝11/18終値）。`sp500_5d_pct` も1日古い。土曜（11/21）の行が11/20の行の複製
- `05_fed_context.csv`：同じ FOMC 声明（10/28）を、10/28 の記録は BALANCED（次の一手へのシグナルなし）、11/07 の記録は TIGHTENING（利上げ方向を示唆）と判定。入力が同じなのに Grok の再分析で局面が変わる。11/07 の記録は 11/22 に更新されたが `record_date` は 11/07 のまま
- 軽微：AI の文章が月次の指標（フィラデルフィア連銀製造業指数 −14.6）を「週差」と書く
- 直す案：S&P500 の取得日を終値日に揃え、日付を保存／同じ FOMC 声明の判定は初回の結果に固定する（再分析しない、または再分析で変わったら記録して知らせる）
- 点検して問題なし（記録）: MACRO PULSE の景気スコア（27→33、踊り場）は HY スプレッド+0.32 とフィラデルフィア連銀 −14.6 で説明がつく

#### 投資判断への影響
あり（S&P500の水準・FRBの局面の読み違い）

#### 規模の見込み
小〜中

---

### [FED-POLICY-PAGE-1] 政策金利の専用ページを新設し、MACRO PULSE の金利見通しの表示を移す
**型・処置:** 型A（表示の題と中身のずれ）＋新機能・段階的
**優先度:** 中
**分類:** MACRO PULSE / 新ページ（政策金利）・`05_fed_context.csv`・`05_events.csv`・`fomc_calendar.py`・流動性の判定（stealthLayer1）
**登録日:** 2026-11-27
**着手条件:** [[MARKETPULSE-REVIEW-EPIC-1]]・画面の要望④と一緒
**関連:** [[MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1]]（同じ10/28の声明が BALANCED と TIGHTENING に分かれた）・[[MACROPULSE-RECESSION-SCORE-STEPS-1]]
**登録だけで、実装は許可されていない**
**STEP 0（読み取りだけ、2026-11-28）:** `docs/architecture/FED_POLICY_PAGE_STEP0.md`（ZQ をやめた理由・取得元の候補〈Kalshi・yfinance の各限月〉・今のデータの流れ・影響を受ける所）。①金利見通しの表示と②政策金利の専用ページは、この1項目で扱う（①は②で解消する前提。急がない。MACRO PULSE の整理〈画面の要望④〉と一緒）。**Kalshi は使わない**（Developer Agreement で、取得したデータの保存は自分の取引のためだけ・書面の同意なしの第三者との共有の禁止。公開サイトでの表示は共有にあたる）。取得元の候補は yfinance の FF 金利先物の各限月に絞る（各限月の欠け・更新の遅れの確認は着手するとき）

#### MACRO PULSE の今の表示の問題
- 「1Y EXPECTED FF」に DGS1 をそのまま使っており、題と中身がずれる（1年先の金利ではなく、今後1年の平均＋国債の上乗せ）
- ベーシス（FF 金利と国債の差）が未補正で、利上げの回数を約1回多く見積もる可能性
- 「−2.98回」の小数2桁は過剰な精度
- 取れないときの値 `ff_current=3.625` が手書き（今の政策金利は 3.75-4.00%）
- 変数名が `zq_*` のまま（ZQ 先物は廃止済み）
- Grok の局面の判定に DGS1・`cuts_implied` を入れていて、同じ10/28の声明が BALANCED と TIGHTENING に分かれた原因の可能性

#### 方針（Koichi 決定 2026-11-22）
- MACRO PULSE は景気後退の予測に特化し、政策金利は専用ページへ切り出す。**新ページが作る側、MACRO PULSE は読む側**
- 新ページの中身: 市場の織り込み（会合ごとの確率・期待金利の経路・最初の変更の時期）、FRB の見通し（ドットチャート・声明の文言の変化）、織り込みを動かす材料（CPI・PCE・雇用・指標の予定）。独自の予想はしない
- 目的: 金利の織り込みと実際の経路のずれで買い（シナリオを崩す一番の要因は織り込み以上の利上げ）、利下げの織り込みの出尽くしと、それが景気後退によるものかで売り（サテライトの銘柄が対象。コアはテーゼの崩壊のときだけ）
- 新ページの完成時に、サテライトの TAIL の `exit_condition` へ「利下げ局面での売り」を加えるかを検討する（CRWV は当面売らない）

#### 難所・影響・負荷
- 会合ごとの確率の取得元: CME FedWatch は無料 API なし。候補は yfinance の FF 金利先物の各限月だけ（Kalshi は規約上使えない。決定 2026-11-28）。**過去に ZQ 先物をやめた理由を先に確かめる**
- 影響の範囲（着手時に洗い出す）: `05_fed_context.csv` の regime を読む流動性の判定（stealthLayer1）、`05_events.csv` の regime・`cuts_implied`、`fomc_calendar.py` と声明の AI 分析
- 負荷: ワークフローと System Health の監視が1つ増える。最初は読み取りの調査（取得元・データの流れ）から

#### 規模の見込み
中〜大

---

### [MACROPULSE-INDICATOR-BACKTEST-1] MACRO PULSE の指標ごとのバックテスト（指標の特異値と、その後の景気後退・株価暴落の関連）
**STEP 0・決定（2026-12-12）:** `docs/architecture/MACROPULSE_BACKTEST_STEP0.md`（後退が主・窓12か月・定義Aが主。§12 は ALFRED の再試算。次は STEP 1＝成績の1行→合成スコアの成績→境目の見直し）
**型・処置:** 新機能（登録のみ。実装しない）
**優先度:** 中
**分類:** MACRO PULSE / `src/market/macro_pulse/`・`common/macro_data/`
**登録日:** 2026-12-11
**発見:** Koichi の希望（2026-12-11。原文は下。Koichi が示した文面に直した〔2026-12-11〕）
**着手条件:** 順番（FEATURE_WISHLIST_2026-12.md「決めた順番」）の 2 の先頭。他の MACRO PULSE の項目より先

#### 内容（Koichi の原文）
MACRO PULSE の採用指標ごとに、指標単独で特異値を示した時点と、その後の景気後退入り・株価暴落の時期との関連をバックテストして表示したい（Koichi、2026-12-11）。

設計のときに決めること: 特異値の定義（しきい値を越えた時点か、過去分布での外れか）、景気後退の日付（NBER）、暴落の定義（下落率と期間）、見る先の期間、当たり・空振り・見逃しの数と先行期間の分布の出し方、データが取れる期間が指標ごとに違うことの扱い。

MACRO PULSE を景気後退の予測に特化させる方針（2026-11-22）と同じ方向なので、その整理と組で考える。

- 関連: [[MACRO-PULSE-THRESHOLD-PERCENTILE-1]]（BACKLOG_DONE）・[[MACROPULSE-RECESSION-SCORE-STEPS-1]]・[[MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1]]・[[BANK-ACL-MACRO-SIGNAL-1]]

#### 投資判断への影響
あり（MACRO PULSE の景気後退リスクの根拠になる）

#### 規模の見込み
中〜大

---

### [MACROPULSE-RECESSION-SCORE-STEPS-1] 景気後退リスクの複合スコアの段の切り替わり・AI の説明のずれ・ミシガンの手入力の仕組みが動いていない
**型・処置:** 型A（判定の急変・説明と計算のずれ）＋仕組みの片付け
**優先度:** 中
**分類:** MACRO PULSE / `05_main.py` の `_compute_current_score`・`SIGNAL_STEPS`、`index.html` の `computeCurrentScore`、`05_weekly_analysis.csv`、`05_indicator_schedule.csv`
**登録日:** 2026-11-27
**着手条件:** [[MARKETPULSE-REVIEW-EPIC-1]]・画面の要望④と一緒
**関連:** [[MACRO-PULSE-THRESHOLD-PERCENTILE-1]]（BACKLOG_DONE。境目の位置をパーセンタイルで決める案は2026-10-04に不採用。今回は切り替わりの急さの問題）
**登録だけで、実装は許可されていない**

**状況（2026-11-28）:** 下の3つのうち、**段の切り替わりは解消済み**（[[MARKETPULSE-REVIEW-EPIC-1]] 順4: 22境目の直線補間L=3・局面は前の週から2ptの幅。確認は手順51④＝次の週次の後）、**AIの説明のずれは実装済み・確認待ち**（順2: 各指標の点数・寄与をAIに渡す。確認は手順49⑤）。**残るのはミシガンの手入力の仕組みの片付けと、8指標の取り込みの遅れの点検**（方針は下の「勧め」。画面に『確定値・約1か月遅れ』と出す）。新しい項目は登録しない（この項目に含まれる）

#### 内容
- **段の切り替わり**: 境目すれすれの動きで局面が入れ替わる。11/14→11/21 で 27→33（拡張→踊り場、境目30）。主因は HY スプレッドが 3.5% を0.02超えたこと（+3.75）と、住宅着工許可が 1,300 を5千件下回ったこと（+2.5）。境目の幅（ヒステリシス）か直線補間を検討する
- **AI の説明が計算と合わない**（`05_weekly_analysis.csv`）: 寄与0のフィラデルフィア連銀・失業保険申請を理由に挙げる。AI に各指標の点数と寄与を渡していない
- **ミシガン大学の消費者信頼感の速報値の手入力の仕組みが動いていない**: `05_indicator_schedule.csv` の101行がすべて `input_method=FRED` で、manual の行が0。手入力を促す Discord 通知が一度も出ていない。そのためミシガンは常に約1か月遅れの確定値（FRED の注記: データ元の要請で1か月遅れ）
- 勧め: 遅れを受け入れ、画面に「確定値・約1か月遅れ」と出し、使われていない手入力の仕組みと古い説明（`05_main.py` の「手入力: ISM」）を片付ける。公式サイトからの自動取得は、利用条件の確認が前提
- 8指標すべての取り込みの遅れ（`known_at` と発表日の差）も点検する

**2026-12-02 実施（残りの片付けと点検。値は変えない）:** ①手入力の仕組みを消した: `05_main.py` の `remind_manual_indicators`・`remind_missing_actuals`・`_PRELIM_TO_OBS_MONTH`・`fetch_event_row` の `override_actual`（予定表の `actual` 列を読む経路）・`--remind` フラグと `do_remind`・指標設定の `discord_remind`（12か所、全指標 False 固定で読み手なし）・冒頭の「手入力: ISM」の説明、ワークフロー `MACRO_PULSE_Update.yml` の「手入力リマインダー」の段と `remind` の選択肢、テスト1件（手入力の速報）。予定表（`05_indicator_schedule.csv`）の `input_method` 列と `actual` 列は残す（全101行 FRED。`actual` が入っているのは 2026-03-13 のミシガン1行だけで、もう読まれない）。②画面（MACRO PULSE の指標カードと一覧）のミシガンに「確定値・約1か月遅れ」と出した。③**MACRO PULSE の出力が前後で同じ**: 旧・新の `05_main.py` で `current`（11-28・11-29・12-01 のスコア・局面・各指標）・`recomputed` の末尾・全12指標の `fetch_event_row` を比べて一致（current score 37）。④8指標の取り込みの遅れ（下表。`05_events.csv` の `known_at`〔書いた時刻〕と観測日の差、`known_at_source=written` の直近12件まで。観測日は月次の指標では観測月の1日）:

| 指標（画面の key） | 観測日の置き方 | 観測日→取り込みの日数（中央値／最大） | 発表日（予定表）との差 | 備考 |
|---|---|---|---|---|
| Yield Curve 10Y-2Y（yc） | 日次 | 2／2 | — | FRED の日次（1営業日遅れ＋週末） |
| HY Spread（hy） | 日次 | 2／4 | — | 同上。FRED の遅れは1〜3営業日（[Q] は3営業日まで古いにしない、2026-12-01） |
| Initial Claims 4W MA（claims） | 週（土曜） | 6／7 | 発表日の 1〜2 日後 | 木曜の発表→翌日に取り込み |
| Philadelphia Fed Manufacturing（philly） | 月の1日 | 17／19 | — | 月の第3木曜の発表（件数2。直近が少ない） |
| Chicago Fed National Activity（cfnai） | 月の1日 | 57／60 | — | 翌月下旬の発表（月末から約4週）。8指標で一番遅い |
| Building Permits（cbcc2） | 月の1日 | 49.5／50 | 発表日の 1〜2 日後 | 翌月中旬の発表（件数2） |
| Michigan Consumer Sentiment（cbcc） | 月の1日 | 55.5／60 | 発表日（速報）の 8〜22 日後 | **FRED は確定値のみ・約1か月遅れ**（速報は入らない）。画面に表示済み |
| Sahm Rule（sahm） | 月の1日 | 37／37 | — | 雇用統計の後（件数1） |

月次の指標は `written` の件数が少ない（10月以降の自動の取り込みだけ。それ以前の行は `alfred`・`estimated` の復元）ので、中央値は目安。**判断**: 遅れは仕様（ミシガン・CFNAI・住宅着工許可が約1〜2か月遅れ）で、スコアの入力に使うときは「その時点で分かっていた値」（`known_at`）で組む（実装済み）。公式サイトからの速報の自動取得は利用条件の確認が前提で、今は入れない。**この項目の残りは無い**（段の切り替わり・AI の説明・手入力の片付け・遅れの点検が済み）。確認は手順49⑤・51④（MACRO の週次の後）。

#### 規模の見込み
小〜中

---

### [STONKS-PROFITABILITY-ADJUSTED-DISPLAY-1] STONKS 画面の黒字化予測の欄に、報告値の営業利益（TTM）と調整後の営業利益を並べて出す
STONKS 画面の黒字化予測の欄に、報告値の営業利益（TTM）と調整後の営業利益（評価損益・減損を除いたもの）を並べて出す。予測年が動いた理由を画面で分かるようにする（例: SOUN の黒字化予測が 2026 → 2030 に動いたのは、条件付き対価の公正価値の変動 −151.7M を除いたため）。
**型・処置:** 表示の追加（判定・理論株価・funda・stage は変えない）
**優先度:** 中
**分類:** STONKS SILO の画面 `docs/value-monitor/stonks-silo/index.html`・`docs/common/profitability.json` の `ttm_operating_income`（報告値）と `ttm_operating_income_adjusted`（調整後。[[STONKS-DEFICIT-REALITY-EPIC-1]] ②で追加）・`noncash_adjustment`（status・種類別・足し戻しの額）
**登録日:** 2026-11-28
**着手条件:** [[STONKS-DEFICIT-REALITY-EPIC-1]] ②の2回目の確認（手順55）の後。表示の実装は登録の日はしない
**発見:** 2026-11-28 rcc の INV-6（`ttm_operating_income_adjusted` を読む所が無い）。読み手＝この項目の画面

### [EPS-REVISION-OUTLOOK-MARK-1] EPS予想の改定（上方・下方）を、見通しの悪化の印として個別銘柄の画面と BUY チェックリストに出す
**状態（2026-12-12）: 公開済み・評価待ち**（先に効くかの評価は2027-02 の決算シーズンの後。浅い段への印は未対応）
EPS 予想の改定（上方・下方）を、見通しの悪化の印として個別銘柄の画面と BUY チェックリストに出す。11-22 の買いの検討で、INTU・CRM・NOW の見通しの悪化が TANUKI の数字に出なかった欠点への対応。GUIDANCE（成長率−アナリスト予想の差）の表示と並べて、整合する出し方にする。
**型・処置:** 表示の追加（判定・理論株価・funda・stage は変えない。出し方は着手時の STEP 0 で決める）
**優先度:** 中
**分類:** 市場データ層（`common/market_data/fetcher.py` の `eps_revisions`）・`common/guidance_gap.py`・TANUKI の個別銘柄の画面（stock.html）・BUY チェックリスト
**登録日:** 2026-11-28
**関連:** [[TANUKI-GUIDANCE-REVISION-BLIND-1]]（案1で成長率−予想の差と、改定の件数〈30日〉を表示済み。今は次の会計年度〈+1y〉の30日の件数だけを読む）
**今ある材料（2026-11-28 に確かめた）:** `attributes/{T}.json` の `estimates.eps_revisions` に、期間 `0y`・`+1y` の `up_30d`・`down_30d`・`up_7d`・`down_7d`（件数）を保存している。読まれているのは `+1y` の30日の2つだけで、7日の2つ（`up_7d`・`down_7d`）は読み手が無い（出力の一覧の INV-6b に「これから作る：この項目」と注記）。yfinance は `eps_revisions` で `0q`・`+1q` の改定の件数も返すが、今は保存していない（INTU の `0q` は30日で上方2・下方19）。**改定の幅**は `eps_trend`（現在・7日前・30日前・60日前・90日前の EPS 予想。INTU の `0q` は 4.17→3.20）で取れるが、これも保存していない。**STEP 0（2026-11-28）:** `docs/architecture/EPS_REVISION_OUTLOOK_STEP0.md`。取れる項目（`eps_revisions`・`eps_trend`、4期間、82銘柄中81銘柄で全項目・欠けは CIX のみ）・INTU・CRM・NOW・NVDA の並べ・GUIDANCE／TANUKI-GUIDANCE-REVISION-BLIND-1／BUY チェックリストとの関係・容量（今の保存を広げて約50KB・履歴を足して約0.8MB/年）。**分かったこと**: 4銘柄では、**印は下落の後に追って出る**（INTU・NOW）か、出ない（CRM・NVDA は予想 EPS が上がっている）。目的は「確認（遅れて追う）」と書くのが正直で、先行性を測るには**週1の履歴の保存を先に始める**必要がある。BUY チェックリストは Market Pulse の市場全体の判定で個別銘柄の項が無い。**決めてほしいこと**は §5（目的・規則 B/D・出し先・0q の決算での切り替わり）。
**決定（2026-11-28、Koichi）:** ①**規則B**: 当四半期の予想 EPS が30日前比 −5% 以下、**または**、正味の改定（上−下）が −3件以下かつ予想 EPS が −2% 以下。②**目的**は「見通しの悪化の確認（遅れて追う印）」。**予測とは書かない**。③**出し先**: `stock.html` の GUIDANCE のブロックの下に「EPS 予想の改定」の行、TANUKI SCORE に1列。**BUY チェックリストには出さない**。④**表示の実装は、履歴の保存が回り始めた後**。**履歴の保存（2026-11-28 実装）**: Market Data Weekly の属性の取得に乗せ、`attributes/{T}.json` の `estimates` に `eps_revisions`（4期間・7日30日の上げ・下げ）・`eps_trend`（4期間・現在・7・30・60・90日前）・`period_ends`（4期間の期末日。導出）・`fiscal`（元の決算期の日付）を保存し、`common/market_data/estimates_history/{T}.json` に週1行を積む（追記だけ・同じ日付は足さない。`market_data.json` には入れない）。初回は 11-28 の値で 84銘柄中 83銘柄（CIX は Yahoo に無い）。RKLB の 0q だけ Yahoo に値が無い。**0q の切り替わり**: 当四半期 0q・次の四半期 +1q は決算を発表すると1四半期進む。**変化（30日前比・正味の改定）は、同じ期末日 `end` の間でだけ計算する。期末日が替わった回は「切り替わり」として比べない**（期末日は `mostRecentQuarter`+3か月から導出するので、週ベースの会計期〈KO など〉は ±数日の近似。同じ期末日の間だけ比べる決まりなので影響しない）。**STEP 1 で確かめること**: ①`eps_revisions` と `eps_trend` の時点のずれ（NOW: 下げの件数は30日と7日で同じなのに、予想 EPS は7日前の時点で既に下がっていた）と、件数の数え方（いつの改定を何日まで数えるか）。②履歴が貯まってから、期末日が替わる回の扱い・欠け（RKLB の 0q など）。**評価の時期**: 先に効くか（印が下落の前に出るか）の評価は、**次の決算シーズン（2027年2月ごろ）を過ぎてから、貯まった履歴で行う**（今の履歴は 11-28 の1行だけ。`eps_trend` の過去の4点で、保存の前の90日ぶんは参考に見られる）。
**進捗（2026-12-11、Koichi の依頼で実装・公開）:** 判定は `common/eps_revision_mark.py` の1か所（規則B。恐怖の局面 `src/universe/fear_regime.py` も同じ関数）。TANUKI VALUATION の pipeline が `latest.json` に `eps_revision_mark` を書く（表示だけ。理論株価・判定・funda・stage は変えない。他のキーの変化0 を84銘柄で確認）。出し先: `stock.html` の GUIDANCE の下の行・TANUKI SCORE の「EPS改定」列・BUY の分類カードの印（**11-28 の決定③「BUY には出さない」を、12-11 の Koichi の指示で変更**）。印あり12・なし71・確認できない1（CIX）。Playwright は `browser_checks/check_eps_revision_mark.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表）。**残り**: 先に効くかの評価は2027-02 の決算シーズンの後（履歴が貯まってから）。浅い段への印は、属性の取得の対象が監視銘柄だけのため未対応

（[[DAILY-BAR-REFRESH-1]]は2026-12-10、実装・公開済みで完了、BACKLOG_DONE.md「2026-12-10（完了）」参照）

## 優先度：低（アイデア段階）

（[[MARKETDATA-DAILY-ROW-WRITE-1]]は2026-11-04、次回の確認手順24の本番の確認で完了、BACKLOG_DONE.md「2026-11-04（完了）」参照）

### [MACRO-OUTLOOK-1] 金利画面の⑥「物価と雇用の見通し」（利上げの残りの回数・利下げ条件の月）
**型・処置:** 新機能
**優先度:** 中
**分類:** `docs/market-monitor/rates/index.html`（⑥）・`src/market/rates/macro_outlook.py`・`tests/test_macro_outlook.py`・`common/macro_data/series_meta.json`（DFF・T10Y3M・BAA10Y を追加）
**登録日:** 2026-12-15
**着手:** Koichi「過去のFRBの動き方や足許の経済指標の動きから判定して欲しい」「進めて良い」（2026-12-15）。ブランチ `macro-outlook-1`（Koichi さんが画面を見てから kaihatsu へ）
**関連:** [[RATE-TURN-SCREEN-1]]

#### 最初の版
- 市場の予想は使わない（Koichi さんの判断）。コアPCE・失業率の目標回帰（1986-04〜、切片なし）、過去の利上げの止まり方（実質金利 ≧ 中立＋{−0.3, +0.1, +0.6}、かつコアPCEの6か月変化 ≦ +0.1）、FRB/US の弾性値
- 2026-12-15 の値: 利上げはあと 低め1回（2027-03、4.50%）・中心2回（〜2027-06、4.75%）・高め4回（〜2027-12、5.25%）。利下げ条件 低め=2029-12までに無し・中心 2028-12・高め 2027-12。コアPCE 2027-10 ≈2.95・2028-10 ≈2.63。失業率 +0.5pt の割合 全部 23%/37%・いまの型 8%/38%
- 毎日の判定を `docs/market-monitor/rates/data/macro_outlook_history.json` に積み、画面の「判定の変化」に出す
- 画面は1枚の図（同じ月の軸に 政策金利と実質金利／コアPCE／失業率 の3段、実績は実線・予想は点線）とシナリオの切り替え。Koichi「予想を一体的に見せられないか、失業率は予想なし？」（2026-12-15）を受けて、失業率にも予想（自然率回帰＋FRB/US の利上げの効き目 +0.05pt/回、誤差 1年 ±1.0・2年 ±1.75・3年 ±2.2）と年末の表を足した。中心の年末: 2027 FF上限4.75・実質1.69・コアPCE2.90・失業率4.2／2028 4.75・2.01・2.58・4.4／2029 4.75・2.21・2.41・4.4

#### 残り
1. 速報値（ALFRED）での検証。いまの RMSE の幅は改定後の値での検証
2. 2019年型の予防的な利下げはとらえない（画面に注記）

### [RATE-TURN-SCREEN-1] 金利画面（利上げ・利下げの転換の近さ）を作り、改善していく
**型・処置:** 新機能・段階的
**優先度:** 中
**分類:** 新しい画面 `docs/market-monitor/rates/index.html`・`src/market/rates/rate_turn.py`・`config/fomc_stance_ledger.json`・`common/macro_data/series_meta.json`
**登録日:** 2026-12-14
**着手:** Koichi「一旦作って改善していこう」（2026-12-14）。最初の版はブランチ `rate-turn-screen-1`
**関連:** [[FED-POLICY-PAGE-1]]（市場の織り込み・MACRO PULSE からの移設。この画面は同じ③金利の層に入るが、移設は含まない）

#### 最初の版でできたこと
- FRED の14系列を `series_meta.json` に足し、全期間を取得（2026-12-14）。毎日の Macro_Data_Update が続きを取り、その後に `rate_turn.py` が画面のデータを作り直す
- 3計器（物価と雇用の動き・市場の予想・当局の見通し）の点灯の数で段階を出す。日付の予測は出さない。2026-12 は点灯0本・利上げ姿勢の現状維持

#### 設計（Claude Doc の STEP 0）から変えたこと
- **SEP のコアPCE は `JCXFEMD`**。設計にあった `PCECTPIMD` は総合の PCE（FRED の題名で確認、2026-12-14）。設計の「コアPCEは26年3.7%」は総合の値で、コアは3.3%
- **検証の成績は設計の数字を再現できない**: 2計器がそろって点灯した月の12か月以内の転換は62%（84か月中52）、何も見ない場合は33%（439か月中145）〔2026-12-14 の実測、`backtest()`〕。設計は47%・29%。転換点14回・2026-12 の各値・「3〜6か月前に点灯 8/14」は一致した。画面には計算した値を出し、食い違いも書いた
- 当局の計器の境目は ±0.125%。SEP は小数1桁に丸めて公表されるため、境目0だと丸めの差（4.1 と 4.125）で点灯する

#### 残り
1. 声明の台帳 `config/fomc_stance_ledger.json` に、直近の会合の姿勢と条件を書く（いまはひな形1件）
2. ナビ・HOME へのリンク — 済（2026-12-16 公開。`ORPHAN_ALLOWED` の行も消した）
3. SEP の過去の回を ALFRED から取り、当局の計器の成績を確かめる。あわせて速報値での検証
4. 設計の47%・29%との食い違いの原因（設計のときの検証コードが手元に無い）

（[[TANUKI-PIPELINE-HANG-1]]は2026-12-18、Pipeline の段に timeout-minutes 40 で完了、BACKLOG_DONE.md「2026-12-18（完了）」参照）

---

（[[COMMON-PATH-GUARD-1]]は2026-11-03、実装・push済み（`7c3f0c5744`・`9515653377`）で完了、BACKLOG_DONE.md「2026-11-03（完了）」参照）

---

（[[PORTFOLIO-TABLE-OVERFLOW-1]]は2026-10-29、実装・push済みで完了、BACKLOG_DONE.md「2026-10-29（完了）」参照）

---

（[[PORTFOLIO-MEMO-COLUMN-WRAP-1]]は2026-10-28、実装・push済みで完了、BACKLOG_DONE.md「2026-10-28（完了）」参照）

---

（[[DOCS-README-STALE-1]]は2026-10-19、削除で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[DAILY-PICK-RICE-SCORE-MISSING-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[DOC-BROKEN-REFS-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[CHAT-RULES-CASE-NUMBER-DUP-1]]は2026-10-19、捨てる、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[HYPECORE-RECOMMENDATION-DUPLICATE-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TANUKI-RECOMMENDED-G-HYPECORE-ORPHAN-1]]は2026-10-19、削除で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[OPTIONS-OI-ACCUMULATION-1]]は2026-10-19、[[STAGE-V2-ROLLOUT-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TANUKI-INSIDER-ZERO-VS-NODATA-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[EPS-TTM-PERIOD-ORDER-REVERSED-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[EPS-TICKERS-HTML-PERIOD-LABEL-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[EXTERNAL-TRIGGER-SPURIOUS-2150-DISPATCH-1]]は2026-10-19、捨てる、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TAIL-DETAIL-SEC-ITEMS-PATH-MISMATCH-1]]は2026-10-14、本番の実行で確認して完了、BACKLOG_DONE.md「2026-10-14（完了）」参照）

---

（[[CHECK-DEPMAP-ENTRY-VS-REWRITTEN-DAILY-1]]は2026-10-19、捨てる、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[EXTERNAL-TRIGGER-MARKETPULSE-RECHECK-1]]は2026-10-19、初回の束ねでIDEAS_AND_WATCH.mdへ移した）

---

（[[MACRO-PULSE-THRESHOLD-PERCENTILE-1]]は2026-10-19、捨てる、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[DAILYPICK-TANUKI-CURRENT-PRICE-KEY-1]]は2026-09-26に完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[MARKETPULSE-INFO-MODAL-WEIGHTS-STALE-1]]は2026-09-26に完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[SEGMENT-KPI-NARRATIVE-EXTRACTION-FUTURE-IDEA-1]]は数値KPI抽出構想
→「MD&A原文のセグメント別成長見通し定性要約」（10銘柄パイロット、
2026-09-18完了）→ MD&A原文に将来向き定量ガイダンスが存在しないと
判明したため方針転換し、XBRLセグメント売上からの決定論的算出（案①）
へ最終確定・第1陣7銘柄実装完了（2026-09-18）。拡張候補3件は
[[SEGMENT-XBRL-GROWTH-EXPANSION-CANDIDATES-1]]（IDEAS_AND_WATCH.md へ移動）参照。
BACKLOG_DONE.md「2026-09-18（完了）」参照）

---

（[[DUPONT-TTM-FIELD-CASE-MISMATCH-1]]は2026-08-27実装完了(PascalCase→
snake_caseキー修正、全3実消費箇所で正常化を確認)、BACKLOG_DONE.md
「2026-08-27（完了）」参照）

---

（[[KPI-FETCHER-SEGMENT-SOURCE-ORPHANED-1]]は2026-08-27、誤った前提
〈XBRL会計セグメントデータ〉で設計された機能と判明したため残骸を撤去、
BACKLOG_DONE.md「2026-08-27（完了）」参照）

---

（[[PARSER-MERGED-PARTIAL-CONCEPT-TAG-1]]は2026-09-26、年次D&Aの確認後にreport_consistency_check.pyのCHECK-55による自動検知に置き換えてクローズ、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[SPLIT-HISTORY-REGISTRATION-GAP-DETECT-1]]は2026-09-26、CHECK-54の実装と未登録分割27件の登録で完了、BACKLOG_DONE.md「2026-09-26（完了）」参照）

---

（[[STONKS-HERO-DISCOVER-LABEL-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[STONKS-MONEY-FORMAT-SIGN-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[STONKS-SURVIVAL-PANEL-DASH-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-TANUKI-BADGE-404-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[SEC-UPDATE-SUMMARY-HEADER-ORDER-1]]は2026-10-19、確認で完了、BACKLOG_DONE.md「2026-10-19（完了）」参照）

---

（[[LAYER3-QUARTERLY-FP-FILING-LABEL-1]]は2026-10-19、[[LAYER3-FIRST-FILED-DATE-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[STONKS-BREAKEVEN-GAAP-ACHIEVED-HIDDEN-1]]は2026-10-10実装完了、BACKLOG_DONE.md「2026-10-10（完了）」参照）

---

（[[STONKS-SUMMARY-GAAP-REASON-RAW-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]は2026-10-19、[[LAYER3-FIRST-FILED-DATE-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[TANUKI-BETA-BASIS-FIELDS-UNLABELED-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[SBC-TAG-STOCKOPTIONPLAN-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[ROTCE-PREFERRED-CONVERTIBLE-TAG-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[ROTCE-TCE-COMPONENT-TAG-GAPS-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[EPS-INDEX-MINOR-1]]は2026-10-12、本番で確認して完了、BACKLOG_DONE.md「2026-10-12（完了）」参照）

---

（[[EPS-AI-ANALYSIS-ERROR-SILENT-1]]は2026-10-19、[[OUTPUT-INVENTORY-CHECK-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[LAYER3-DUPLICATE-QUARTER-ONE-DAY-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

（[[LAYER3-CUSTOM-TAG-MIGRATION-1]]は2026-10-19、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]に統合、BACKLOG_DONE.md「2026-10-19（初回の束ね）」参照）

---

## システム全体バックログ（TANUKI VALUATION以外）

### 【Stonks Silo】
- 現状: 26銘柄・results.json更新済み

### 【Moomoo API】
- [ ] β自動計算（SPY日次リターンからbeta_config.jsonを自動更新）
- [ ] advance/decline比率収集（MACRO PULSE向け）
      ※ Market Pulse向けの二極化検知はRSP/SPY乖離・A-Dライン・マクラレンオシレーターで
        2026-06-22に実装済み（[[MP-BREADTH-2]]、BACKLOG_DONE.md参照）。本項目はMACRO PULSE向けの残タスク。
- [ ] CANSLIM候補スクリーニングリスト（US株対象）
- [ ] 資金フロー（大口/小口）表示
- [ ] 決算ウォッチ用プレ/アフターマーケットデータ

【Moomoo API Skill 移行】※2026-06-07以降着手
- 背景: moomoo証券が2026年4月にリリースしたClaude Code向けSkillパック
  自然言語指示で発注・バックテスト・戦略変更が可能
  現在の手製trader.pyと基本アーキテクチャ（ローカルPC+OpenD）は同じ
- 前提: signal.jsonの蓄積データ（2026-04-04〜）でバックテストを実施してから移行判断
- 手順:
  ① Claude CodeにMoomoo API Skillをインストール・動作確認
  ② 蓄積済みsignal.jsonデータ（約62件）でF&G Level2×TQQQ戦略をバックテスト
  ③ 結果が良好なら手製trader.pyをAPI Skillに移行
- 懸念: OpenDのローカルPC起動が前提。2026-07-10の時点ではAutoTrade運用のためOpenDが
  常時起動しており、この制約は実質的に解消済みとしていたが、2026-10-26にAutoTradeを停止し、
  OpenDの常時起動の前提は無くなった（SYSTEM_MAP.md「AutoTrade/OpenD運用前提」）。
  この項目に着手するときは、OpenDを別に起動する手順が要る。
  起動しても、PC自体の停止・再起動（ハードウェア障害・停電・OS更新等）で連携は止まる
- 参考: https://www.moomoo.com/ja/community/feed/moomoo-api-skills-now-unlocked-ai-becomes-a-24-7-116413328916486

【SCREEN-2STAGE-1】二段階スクリーニング運用（構想）
- 背景: moomoo AIによる価格・出来高ベースのテクニカルスクリーニング
  （移動平均線順序・52週高値位置・RSI等）は取得できるが、
  ミネルヴィニ条件に必要なRS Rating・EPS/売上成長率の加速は
  moomoo単体では評価できないことが判明（2026-07-02）
- 想定運用: ①moomooで価格モメンタム側を粗くスクリーニング
  →②On-a-Journey登録後、既存の四半期系列データ
  （TANUKI VALUATIONのnormalized/series_q等）を使い、
  EPS/売上成長率が直近四半期で加速しているかを事後確認する
- 目的: 「それっぽい」スクリーニングから、ミネルヴィニ条件に
  近い精度への引き上げ
- 実装イメージ: 既存の四半期系列から成長率加速判定を行う
  軽量スクリプト（新規 or 既存パイプラインへの追加関数）。
  詳細設計は未着手
- 優先度: 低（構想段階、着手時期未定）

### 【TANUKI TAIL】
- 残タスク: データパス統一（優先度低）
- ~~EWM楽観バイアス係数~~ → TAIL-EWM-1としてB案（現状維持）でクローズ済み（2026-06-26）

### 【情報収集支援システム】
- ~~カタリスト×割安検知（価格下落+空売り比率+カタリスト接近）~~ → CATALYST-1として実装完了（2026-06-25）
- [ ] テック/市場ブレークスルーニュース分類
- [ ] NEWS_API_KEY + Grok使用、yfinance/FMP連携

### 【Market Pulse】
- [ ] 予測バックテスト表示

---

## 設計相談メモ（未着手）

（[[REPORT-TXT-CAPM-IV-MISSING-1]]は2026-08-27実装完了（8フィールド
全対応）、BACKLOG_DONE.md「2026-08-27（完了）」参照）

---

## システム設計の基本思想（2026-05-31）

### On-a-journeyの本質的な目的

このシステムは「情報表示ツール」ではなく
「投資仮説の構築・検証を支援するツール」である。

長期投資家の本質的な行動サイクル：
  仮説を立てる
  → ポジションを取る（仮説への賭け）
  → 仮説を検証し続ける
  → 仮説が崩れたら撤退・正しければ保有継続

各システムの位置づけ：
  TANUKI VALUATION：
    「この企業は本質的にXXXドルの価値がある」
    という仮説を数値化するツール
  HypeCore：
    「今市場はどの程度の期待を織り込んでいるか」
    という仮説を検証するツール
  MACRO PULSE・Market Pulse：
    「仮説が成立する外部環境か」を確認するツール
  EPS Analyzer：
    「企業が仮説通りに実行しているか」を
    四半期ごとに検証するツール
  Discover：
    「次の有望な仮説候補を発掘する」ツール

この思想に基づき、全ての新機能開発において
「仮説の構築・検証にどう貢献するか」を
設計判断の基準とする。

---

## 開発方針メモ（2026-06-19 統合時に追加）

### 今回の統合で見えた3つの教訓

**1. 表示系の個別バグは「症状」であり「病気」ではない**
凡例不足・ヘッダー不統一・列はみ出しの3カテゴリで合計36件、
全アクティブ課題の4割近くを占めていた。これらは個別に直すと
1件あたり小さな工数でも、画面数×指標数で掛け算的に増え続ける。
共通コンポーネント化（EPIC-LEGEND-1/EPIC-HEADER-1/EPIC-LAYOUT-1）に
先行投資すれば、今後の新機能開発でも「説明を書き忘れる」「ヘッダーが
バラバラになる」という再発自体を構造的に防げる。

**2. アーキテクチャ課題は「優先度：中」に埋もれると複利で効いてくる**
ARCH-DATA-1とBUG-SCORE-SYNC-1（→ARCH-SCORE-SYNC-1に改名）は
どちらも「個別バグ修正の繰り返しコスト」を生み出す根本原因であるにも
関わらず、これまで「個別バグの掃討が落ち着いてから」という消極的な
着手条件で塩漬けにされていた。直近1ヶ月の修正ログを読むと、
両者に起因するバグ修正だけで全体の半分近くを占めている。
今回「高」に格上げし、次の同種バグが出た時点で着手する条件に変更した。

**3. 「N/A」「–」の表示規約が画面ごとにバラバラ**
TSCORE-DISP-1/2、SILO-DISP-1/2、MP-DISP-4は同じ症状（空値の意味不明）。
EPIC化はしなかったが、どこかのタイミングで「空値表示規約」を
一度ドキュメント化し、site-nav.js的な共通JSに寄せることを推奨する。

**4. 個別タスク中に発見した構造的問題はその場でBACKLOG化する**
2026-06-21のセッションで、PORT-LOGIC-1実装中にARCH-PORTFOLIO-DUP-1を、
MACRO-BUG-1修正中にMACRO-COMPUTE-DUP-1を、それぞれ作業の副産物として
発見しBACKLOG登録した。個別タスクの調査・実装過程で見つかった「これは
ARCH-SCORE-SYNC-1と同種の問題では」という気づきを記憶やメモに留めず、
気づいた時点でBACKLOG.mdに登録することを標準動作とする。

### 次セッションでの着手順序（提案）

**（2026-08-08更新〈`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`未決定事項
9件の最終確定に伴う再更新〉。以下が最新の優先順位。旧「本線
（2026-08-05更新）」以下は`common/sec_data`統合フェーズD着手前
〈normalized/→data/統合案〉時点の古い計画のため陳腐化・参照時は
本節を優先すること）**

**1. `fetcher.py`新設**（`.history()`・`.download()`呼び出しの一元化、
`pandas_market_calendars`依存追加含む。`[[MARKETDATA-LAYER-
CONSTRUCTION-1]]`の未決定事項9件は2026-08-08に全件確定済みのため、
設計判断ステップは不要）

**2. `reader.py`新設**（API群の実装: `get_latest_price`・
`get_price_series`・`get_ma_deviation`・`get_attributes`・
`get_analyst_events`・`get_calendar`・`get_index_series`・
`get_sp500_constituents_prices`）

**3. 本番消費者8ファイル＋診断ツール2ファイルの段階的切替**
（`pipeline.py`・`data_fetcher.py`・`beta_fetcher.py`・`hypecore.py`・
`valuation_fetcher.py`・`collect_and_send.py`・
`breadth_calculator.py`・`collect.py`＋`score_verifier.py`・
`audit.py`。TANUKI VALUATION本体から、フェーズDと同様の優先順位を
検討）

**4. 周辺ツール2ファイルの切替**（`backfill_tech_pulse.py`・
`extract_key_facts.py`）

（上記1〜4完了後、新DB構築プロジェクト フェーズ1の残りコンポーネント
として`common/macro_data/`新設〈FRED統合層、`INPUT-A-024〜047`対応、
`INPUT_DATA_TOBE.md` 2-C参照、investigate未着手〉に着手する。着手前に
`docs/architecture/new_data_platform/EXTRACTION_DESIGN_PRINCIPLES.md`
を必ず確認すること）

**5. （本線外）本セッション・前セッションで蓄積した課題群**:

- **優先度中**: `[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]`対応（AVGOの
  旧CIK登録が無関係な買収先企業Broadcom Corporationを指している疑い。
  対応方針3案〈旧CIK差し替え・現状維持＋警告・2006-2014年データ
  削除〉を検討・実装。着手条件: 新DB構築フェーズ1〈SEC EDGAR統合〉
  実質完了により充足済み）
- **優先度低**（Layer3関連課題群、一覧化。いずれも着手条件「なし」
  または実害発生時まで保留）:
  - `[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`（fetcher.py・
    dcf_validity_checker.pyの年次データ選択思想不一致、案2で決着済み・
    恒久的例外）
  - `[[STOCKHTML-LAYER3-PUBLISH-PIPELINE-MISSING-1]]`（stock.htmlの
    Layer3切替、公開パイプライン未整備のため着手見送り）
  - `[[STOCKHTML-YTD-FILTER-BUG-SUSPECT-1]]`（stock.html JS側の
    is_ytd未除外、実データでは未発現）
  - `[[HYPECORE-SUBSTAGE-LAYER3-UNVERIFIED-1]]`（detect_substage()の
    Layer3切替影響が未検証）
  - `[[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]`（TANUKI TAILの
    eps_diluted計算、Q4タイミング依存の構造的リスク）
  - `[[FETCHER-PY-BS-FIELDS-DEAD-KEYS-1]]`（fetcher.pyの_BS_FIELDS
    デッドコード、Layer3移行とは無関係の既存バグ）
  - ~~`[[PARSER-MERGED-TAG-MIXING-RISK-1]]`~~（2026-09-25クローズ: 仮説の型は
    実データで0件。別原因の部分概念タグ混入を`[[PARSER-MERGED-PARTIAL-CONCEPT-
    TAG-1]]`〈優先度低〉として登録、BACKLOG_DONE.md参照）
  - `[[LAYER3-SNPS-STALE-TAG-PRIORITY-1]]`（SNPS FY2022 Revenue、
    Layer3候補タグ優先順位が修正再表示を拾えない構造的リスク）
  - `[[LAYER3-SM-SGA-SEPARATION-NONE-FALLOUT-1]]`（2026-09-05に旧
    FINTREND-SM-JOBY-NONE-1〈financial_trend_calculator.pyのSM
    フィールドJOBY None化〉と旧LAYER3-ROIC-WACC-NONE-4TICKERS-1
    〈COHR/LLY/JNJ/KLACのROIC-WACC比率None化〉を統合。いずれもSM/SGA
    概念分離の帰結という同一の根本原因）

---

**旧・本線（2026-08-05更新、新DB構築プロジェクト フェーズ1 Step1: SEC EDGAR統合、CHAT_RULES.md「本線逸脱防止」参照。陳腐化・参照不要）:**
0-A. ~~`[[SECDATA-STORAGE-FRAGMENTATION-1]]` Step1: 全消費者洗い出し~~
     ✅ 2026-08-05完了（raw/normalized/ttm/data/company_facts.json・
     EPS Analyzer/TANUKI TAIL独自経路の全消費者を実ファイルで確認）
0-B. ~~raw/削除（デッドコード除去）~~ ✅ 2026-08-05完了（詳細後述）
0-C. ~~`data/quarterly_{FYQ}.json` pl/cf/shares区分のYTD→単一四半期(SA)修正~~
     ✅ 2026-08-05完了（事前調査でpl/cf/shares区分が従来XBRL申告のYTD
     累積値のまま保存されていたと判明〈約65〜66%のエントリが該当〉。
     quarterly.py::_classify_period()・normalizer.py::_ytd_to_quarterly()
     を再利用する統一アルゴリズムをparser.py::parse_company_facts()に
     実装し、全105銘柄を実再パース。annual側は無変化（1,441ファイル
     横断比較で差分0件）、report_consistency_check.py NG=0・WARN=78件
     （不変）、pytest 497 passed/2 known failed確認。RCAT 2016Q3の
     SBC1件のみ四半期キー自体が消滅しファイル未上書きという別要因の
     残存を発見・`[[RCAT-2016Q3-ORPHANED-QUARTERLY-FILE-1]]`として
     記録。詳細はBACKLOG_DONE.md参照）
1. **新設アクセサの実装**: `reader.py::get_quarterly_series()`/
   `get_latest_quarterly()`相当のdata/quarterly_*.json版（フィールド
   単位の時系列抽出関数）。前回調査で未着手と判明済み
2. **5本番消費者のnormalized/→data/切り替え**: financial_trend_
   calculator.py・quarterly_review_generator.py・tail_dcf_bridge.py・
   hypecore.py・pipeline.py内5用途。フィールド名変換
   （PascalCase→snake_case）・`[[SCHEMA-NORMALIZED-ISSUES-1]]`①〜⑥の
   残り論点（②SM/SGA概念混同の設計判断・⑤ファイル名混在等）の解消方法
   確定を含む。詳細な論点整理は別途設計セッションで実施
3. **normalized/廃止**: 上記1・2完了後、全消費者がdata/へ移行済みと
   確認した上で実施（raw/削除と同じ手順: 全消費者洗い出し→Step0最終
   確認→削除）

**本線外・優先度中（2026-08-05更新、CHAT_RULES.md「本線逸脱防止」参照）:**
4. `[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]`対応（旧CIK登録が無関係な
   買収先企業Broadcom Corpを指している疑い。対応方針3案〈差し替え/
   現状維持+警告/削除〉を検討・実装。着手条件成立まで保留）
   + MRVL/AVGO/DELL旧CIK拡張分の年度×フィールド単位の個別確認
   （AVGO分は上記の対応方針確定後に着手する方が効率的。MRVL/DELL分は
   先行して着手可）
   + `[[SPAC-SHELL-MAINTAINED-FIELDS-FREEZE-CONSIDERATION-1]]`の検討
   ※ SCCO(2010-2019)のfixed_registry.json登録は2026-08-05
   Stage 3bで完了済み（gross_profit、10エントリ）。以前の依頼文に
   残タスクとして記載されていたが、現状確認の結果既に完了と判明。

**本線外・優先度低（2026-08-05更新）:**
5. `[[ONDS-LOAR-SHARES-SCALE-SUSPECT-1]]`（shares_basic単位スケール
   異常の疑い、記録のみ）
   + `[[RCAT-2016Q3-ORPHANED-QUARTERLY-FILE-1]]`（RCAT 2016Q3の
   quarterly_*.jsonが新ロジックで未上書きのまま残存、記録のみ）

**バグ修正（優先）:**
1. ~~ALPHA-REDESIGN-2: stock.htmlのα乗算残存・説明文修正~~ ✅ 2026-06-26完了
2. ~~STAGE0-STOCK-1: stock.htmlでstage=0が非表示~~ ✅ 2026-06-26完了
3. ~~HYPE-INF-1: poc.jsonにInf値混入（ASTS/JOBY）~~ ✅ 2026-06-26完了

**データ補完（コマンド実行のみ）:**
4. ~~SEC-CTRL-2: tailの内部統制データ8銘柄一括生成~~ ✅ 2026-06-26完了
5. ~~CATALYST-DATA-1: catalyst.py --allで全94銘柄初回投入~~ ✅ 2026-06-26完了

**機能・設定修正:**
6. ~~HYPE-FLAG-1: CSGP/ZSのcik_lookupフラグ設定~~ ✅ 2026-06-26完了
7. ~~HYPE-ENB-1: ENBのhypecore=false修正~~ ✅ 2026-06-26完了
8. ~~DISCOVER-THEMES-1: macro_themes_history.json初回生成~~ ✅ 2026-06-26完了

**本日追加完了（未予定だったが実施）:**
9. ~~TAIL-SAT-CORE-1: satelliteモーダルをcore同等6タブ構成に変更~~ ✅ 2026-06-26完了

※ 2026-06-26完了: EVAL-3・TANUKI-ENB-1・SILO-UX-1・MP-ASSETFLOW-UI-1・
  TANUKI-ROE-2（部分）・SS-1（クローズ）
※ 2026-06-26横断調査・バグ調査実施: PREVENT-1〜5・各バグ・設定不整合をBACKLOG登録済み
※ 2026-06-27完了: CN-ENB-1・RKLB-CLEANUP-1・PICK-DUP-1・TTM-NULL-1・STONKS-DIV-1（ガード確認+テスト追加）・PREVENT-1・PREVENT-2・PREVENT-3・SEC-CTRL-1（パス変更・Grok翻訳・マイグレーション）
※ 2026-07-01完了: STOCK-GLOSSARY-1・PREVENT-4・QBITconfig孤立エントリ削除・DUPONT-COLOR-1・EPS-BX-1・EXTREME-FEAR-1
※ 2026-07-03完了: ARCH-DATA-1-YTD（AMZN固有の追加回帰バグA・B発見・修正含め全101銘柄ロールアウト完了。副産物としてTEST-STALE-IV-1を登録）
※ 2026-07-08完了: MACRO-NFP-HIST-1（NFP過去履歴370件を水準→前月比に一括変換）・
  TTM-NULL-1（calc_ttm_series()内の見落とし箇所を追加修正、2026-06-27対応時の残存分）・
  STONKS-DIV-1（再調査の結果ガード済みと再確認、L625の回帰テスト追加）・
  BACKLOG-DEDUP-CHECK-1（BACKLOG.md/BACKLOG_DONE.md間ID重複の全数チェック、削除対象なしと判定）
※ 2026-07-09完了: TAIL-DCF-TABIDX-1（DCFタブindex不一致修正）・
  新規銘柄5件登録（RMBS/ENTG/TER/KLAC/LRCX）・PARSER-ENTG-COMPYEAR-1・
  XBRL-TAG-KLAC-1・CHECK-QREV-FYE-1（パーサーバグ3件根本修正、
  副産物としてXBRL-TAG-KLAC-1-FOLLOWUPを登録）
※ 2026-07-10: サテライト投資候補91銘柄への前提妥当性チェック展開に伴い、
  新規バグ・課題16件超を登録（GROWTH-SOURCE-LABEL-1・SEC-TAG-FICO-CPRT-1・
  STALE-REPORT-CLEANUP-1・CIK-ORPHAN-FLAGS-1・DESIGN-16等）。精査の結果
  GROWTH-FLOOR-VERDICT-1・DCF-REL-SYNC-1を「中」→「高」へ格上げ、
  ARCH-DATA-1-CONSOLIDATE-1を完了クローズ、RICE-INTEGRATE-1/MULTI-1に
  相互参照を追記。common/screening/にdcf_validity_checker.py・
  report_txt_parser.pyを正式格納。CHAT_RULES.mdに確認プロセス適用範囲・
  銘柄スクリーニング標準フローを追記。この結果、次に着手可能な
  優先度：高の項目はGROWTH-FLOOR-VERDICT-1・DCF-REL-SYNC-1・ARCH-DATA-1
  （着手条件成立済み・ただし難易度高）の3件（BACKTEST-SCORE-1は
  着手条件未達のため2026年10月以降まで対象外）。
※ 2026-07-11: SYSTEM_MAP.md全体像の実態調査を実施し出力先パス誤記5件を修正、
  銘柄振り分けの正本（cik_lookup.csv）セクションを新設。monitor_tickers.yaml
  同期漏れ6件（APGE/RMBS/ENTG/TER/KLAC/LRCX）を修正し、同6銘柄のEPS Analyzer
  データ生成（Step 5b）も実施。新規銘柄登録プロセスの構造診断を行い
  REGISTER-FLOW-REDESIGN-1を登録、続く銘柄リスト参照の横断調査で
  TICKER-SOURCE-UNIFY-1（根本課題）を登録。セッション終了時ブラッシュアップで
  PREVENT-5・TICKER-AUDIT-1・TICKER-SOURCE-UNIFY-1・REGISTER-FLOW-REDESIGN-1・
  PREFLIGHT-CHECK-1（いずれも優先度：中）の「## 優先度：低」への誤配置を
  「## 優先度：中」へ修正。
  **次セッションの筆頭候補は[[TICKER-SOURCE-UNIFY-1]]**（既存関数
  `common/sec_data/tickers.py`を呼ぶだけで直せる低コスト・低リスク対応。
  確定済みバグ2件: `registration_validator.py`のP1デフォルトスキャン・
  `adjusted_eps_analyzer/pipeline.py::run()`）。着手後、余力があれば
  [[REGISTER-FLOW-REDESIGN-1]]の残り対応方針（status列拡張・
  オーケストレーション化等、コスト高）に進む。

※ 2026-07-12: TICKER-SOURCE-UNIFY-1対応方針1〜3を完了しBACKLOG_DONE.mdへ
  全文移動。QUALITY-GATES-EPIC-1（バグ根絶に向けた5段階品質ゲート）を
  優先度：最高で新規登録し、Phase 1（BACKLOG重複統合・pytest全体実行化・
  WARN台帳導入）・Phase 2a（タグフォールバック選定ロジック統一、
  common/sec_data/tag_definitions.py新設）・Phase 2b-1（TTM鮮度チェック）・
  Phase 2b-2（段差型急変検知統合）・Phase 2b-3（EPS Analyzer fact選定ロジック
  統一）を同日中に完了。副産物としてSEC-TAG-FICO-CPRT-1・LLY-CAPEX-STALE-1・
  GROWTH-CAGR-SIGN-1（CAGR計算式符号反転バグ）・TTM-QUARTERS-CHECK-1・
  SPLIT-AUTO-CHECK-1等の個別バグを多数発見・修正。HYPECORE-SAVE-INDEX-
  NAMEERROR-1（3日間沈黙していた本番障害）を緊急対応で完了。詳細は
  BACKLOG_DONE.md「2026-07-12（完了）」セクション参照。
※ 2026-07-13: ARCH-DATA-1の棚卸し調査を実施し、QUALITY-GATES-EPIC-1の
  ゲート1/ゲート2への統合マッピングを確認。Phase 3前提整理として
  [[ARCH-DATA-1-PREP-1]]（TAG-DEFS-UNIFY-1クローズ・SOFI-DATA-1のLTDebt
  恒久修正〈2026-06-24の手動パッチが自動再生成で巻き戻っていたことを発見〉・
  audit.py UP-C検知・バグA/Bスコープ判断〈既に解消済みと判明〉）を完了。
  続けてPhase 3a（Gate2本体第一段階: `common/sec_data/contracts.py`新設。
  FinancialEntry/EntryProvenance/FCFSeriesで規約A・B・③を型化し、
  quarterly.py/normalizer.py/data_fetcher.pyに検証を配線）を完了。
  全105銘柄で新旧比較し値の差分0件を確認済み。詳細はBACKLOG_DONE.md
  「2026-07-13（完了）」セクション参照。
  ~~次セッションの候補: ①ASTS-SHARES-OSCILLATION-1 ②WARN12-COHR-ONDS-1・
  HYPECORE-DASHBOARD-COUNT-BUG-1 ③FLAG-THRESHOLD-DESIGN-1
  ④GATE2-PHASE3B-1~~ → ①②は同日中に完了（下記追記参照）。

追記（2026-07-13 同日2回目・セッション終了時ブラッシュアップ）:
上記候補のうち①[[ASTS-SHARES-OSCILLATION-1]]・②[[WARN12-COHR-ONDS-1]]・
[[HYPECORE-DASHBOARD-COUNT-BUG-1]]を全て完了。加えて予定外だった
[[TICKER-DIRECT-ACCESS-GUARD-1]]（FLAG-CONSUMER-AUDIT-2/3の再発防止CI
ガード新設、`tests/test_no_direct_ticker_access.py`）も完了し、同ガードで
発見した`tail_dcf_bridge.py`のtanukiフラグ検証漏れを修正した。

- ASTS-SHARES-OSCILLATION-1: 調査時点の推定（ASTS/AVAV/RCATの3銘柄）から
  恒久修正の全105銘柄新旧比較で影響範囲がCART/CEG/BROS/GEV/XOM/CONを
  加えた**9銘柄に拡大**。副次発見のBROS 2021-03-31（Up-C組織再編前
  四半期）の妥当性を一次情報で確認し[[EPS-UPC-PREREORG-1]]として分離登録
- WARN12-COHR-ONDS-1: 根本原因はfact競合型バグではなく、**SEC自動更新
  （日曜21:00 JST）とTANUKI VALUATION再生成（平日23:05 JST）の生成順序の
  ズレ**（約20時間の陳腐化窓）と判明。pipeline.py再実行のみで解消し、
  この構造的ギャップ自体を[[WORKFLOW-SEC-TANUKI-GAP-1]]として新規登録
- TICKER-DIRECT-ACCESS-GUARD-1: 全リポジトリスキャンでcik_lookup.csv直接
  パース12ファイル・ルートディレクトリlistdir直接スキャン5ファイルを検出・
  許可リスト化。うち3件の既存直し漏れ（`phase1_scan.py`・
  `backfill_history.py`は一回限りスクリプトの疑い、`tail_dcf_bridge.py`は
  同日中に修正）を発見し、後者2件は[[PHASE1-SCAN-CLEANUP-1]]・
  [[BACKFILL-HISTORY-CLEANUP-1]]として登録。副次発見の軽微な重複実装2件
  （[[SYSHEALTH-CIK-DEDUP-1]]・[[TAIL-CIK-LOOKUP-DEDUP-1]]）も登録

**次セッションの候補（優先順位の所感）**:
① [[FLAG-THRESHOLD-DESIGN-1]]（優先度：未定・4フラグの機械判定基準を
Koichiさんに複数案提示して確定させる設計セッション。他タスクの前提に
なりうるため筆頭候補）に進む。
② 余力があれば[[GATE2-PHASE3B-1]]（優先度：中・独立実装4ファイルの
reader.py統合＋規約C/Dの型化、規模見積もりから）・
[[GATE2-READER-FCFLIST-1]]（優先度：中・reader.py::get_fcf_list()の
順序規約未検証）・[[EPS-UPC-PREREORG-1]]（優先度：中・Up-C組織再編前
四半期のAdjusted EPS算入方針）・[[WORKFLOW-SEC-TANUKI-GAP-1]]
（優先度：中・SEC更新とTANUKI VALUATION更新のworkflow連携）のいずれかに
着手する。
③ 優先度：低の軽量クリーンアップ4件（[[PHASE1-SCAN-CLEANUP-1]]・
[[BACKFILL-HISTORY-CLEANUP-1]]・[[SYSHEALTH-CIK-DEDUP-1]]・
[[TAIL-CIK-LOOKUP-DEDUP-1]]、いずれも陳腐化確認・重複実装解消の軽微作業）
は手が空いた時に片付ける。
~~[[SPLIT-REALTIME-GAP-1]]~~ ✅ 2026-07-20完了（NVDA+新規発見AVGO/CPRT/
WMT/LRCX/CELH/TSLA〈8銘柄〉・KLAC事前登録、RCAT除外。詳細はBACKLOG_DONE.md参照）。
（[[DATA-JUMP-CHECK-GENERALIZE-1]]は2026-09-06実装完了・売上総利益/
CapExへ展開済み、BACKLOG_DONE.md参照。純利益/SBC向けの代替方式検討は
[[DATA-JUMP-CHECK-NETINCOME-SBC-1]]として分離登録。2026-09-26にIDEAS_AND_WATCH.md へ移動）

（ARCH-SCORE-SYNC-1は2026-06-20、TAIL-SEC-1/EPIC-LEGEND-1は2026-06-21、
EPIC-HEADER-1は2026-06-21、EPIC-LAYOUT-1グループA/グループBは2026-06-22、
EPIC-LAYOUT-1グループC（SILO-DISP-3）・MP-GAUGE-NEEDLE-1・MACRO-DISP-2は
2026-06-23に完了。BACKLOG_DONE.md参照）

追記（2026-07-14）: FLAG-THRESHOLD-DESIGN-1の検討過程で
[[POLICY-AB-TREND-BLIND-1]]（優先度：高、8銘柄影響）を新規発見。
フラグ判定基準の設計はPolicy A/Bの結果を前提にできないため、
本バグの修正をFLAG-THRESHOLD-DESIGN-1より先行して対応する方針とした。
副次発見として[[FCF-EPS-CONVRATE-SECTOR-1]]・[[TRANSIENT-EXPENSE-COVERAGE-1]]
（いずれも優先度：未定）も新規登録。

追記（2026-07-14 同日2回目）: POLICY-AB-TREND-BLIND-1の網羅調査完了後、
ラベル（DCF_Reliability表示）の実利用価値は限定的（DCF数値自体には
影響せず、外部AI評価時の見え方緩和が主目的）と整理されたため、
優先度を高→低に変更。修正方針〈直近2年連続黒字を主基準に上方乖離を
LOW対象から除外〉は確定済みのまま保留し、後日必ず着手する。
代わりにFCF数値自体に影響しうる[[FCF-EPS-CONVRATE-SECTOR-1]]・
[[TRANSIENT-EXPENSE-COVERAGE-1]]を優先度：高に格上げし、次の着手対象とする。

追記（2026-07-14 同日3回目）: TRANSIENT-EXPENSE-COVERAGE-1のAVAV/RDW調査
完了。両銘柄とも一過性費用の検出漏れ（M&A取引費用タグ不足）は実在するが、
悪化の主因は別（運転資本変動）と10-K原文で確認したため、この2銘柄に
関しては現状のFCF数値・DCF計算は正しいと判断しクローズ・BACKLOG_DONE.mdへ
移動。副次発見のタグ・カテゴリ設計の穴を[[MA-INTEGRATION-TAG-GAP-1]]として
新規登録（優先度は全銘柄への影響範囲調査後に確定）。

追記（2026-07-14 同日4回目）: FCF-EPS-CONVRATE-SECTOR-1（LITE/SITM）の
調査完了。独立バグではなく既存[[SECTOR-FCF-RATE-BROKEN-1]]の実害具体例と
判明したためクローズ・BACKLOG_DONE.mdへ移動。同バグの優先度を中→高に
格上げ（LITE/SITMでの実害確認による）。副次発見の2課題（LITEの業種
カテゴリ欠落・固定比率設計の限界）を[[FCF-CONVRATE-DESIGN-LIMIT-1]]として
分離登録（着手条件: SECTOR-FCF-RATE-BROKEN-1完了後）。

追記（2026-07-14 セッション終了時ブラッシュアップ）: 本日1〜4回目の
変更を踏まえ、次セッションの筆頭候補を更新する。

**次セッションの筆頭候補は[[SECTOR-FCF-RATE-BROKEN-1]]**（本日 中→高に
格上げ・LITE/SITMでの実害を実データで確認済み・対応方針①②が既に整理
済みで着手条件もなし）。案①（`core_calculator.py:244`のsector変数差し替え、
低コスト）から着手し、効果範囲（Financial Services判定改善のみか）を
確認した上で案②（`damodaran_industry`連携、本格対応）の要否を判断する
のが妥当。

[[POLICY-AB-TREND-BLIND-1]]は優先度：高→低に変更済みだが、修正方針
〈直近2年連続黒字を主基準に上方乖離をLOW対象から除外〉は確定済みのまま
のため、余力があれば並行着手も可能（他タスクをブロックしない独立作業）。

[[FLAG-THRESHOLD-DESIGN-1]]は本日の議論でゴールを再整理した
（エントリ本文の「議論の要旨」追記参照）ものの、基準案の具体的な数値は
未確定のまま。[[POLICY-AB-TREND-BLIND-1]]の実装（優先度は下がったが
未着手）がstonks_silo判定基準の材料に影響するため、着手順序としては
SECTOR-FCF-RATE-BROKEN-1・POLICY-AB-TREND-BLIND-1の後が妥当。

新規登録の[[MA-INTEGRATION-TAG-GAP-1]]・[[FCF-CONVRATE-DESIGN-LIMIT-1]]
はいずれも優先度：未定（前者は全銘柄影響調査後、後者はSECTOR-FCF-RATE-
BROKEN-1完了後に再評価）のため、今回の筆頭候補には含めない。

追記（2026-07-14 実装完了）: [[SECTOR-FCF-RATE-BROKEN-1]]を実装・完了し
BACKLOG_DONE.mdへ全文移動した。①`core_calculator.py`のbeta_config.json
読み込みパス誤りを`data_fetcher.py::_load_beta_config()`呼び出しに統一、
②Damodaran公式データセット`indname.xls`への直接照合でtanuki=true97銘柄
（100銘柄中、CIX/MO/PMの3銘柄は対応キー不存在のため対応する省略キーが
なく据え置き）に`beta_config.json`の`sector`を新規付与、③既存
`TICKER_INDUSTRY_OVERRIDES`のうちテストデータと判明した8件
（HON/TDY/KULR/META/AMZN/NET/CIX/BKNG）+ CRWV（既存値がindname.xlsと
不一致と判明）をindname.xls実態値に修正。全105銘柄再生成・
report_consistency_check NG=0・pytest 309 passed（既知の2件除く）を確認済み。
副次課題[[FCF-CONVRATE-DESIGN-LIMIT-1]]の着手条件（本タスク完了）が
成立したため、次回セッションで再評価可能な状態になった。
これでSECTOR-FCF-RATE-BROKEN-1発の一連の調査・実装
（FCF-EPS-CONVRATE-SECTOR-1・MA-INTEGRATION-TAG-GAP-1・
FCF-CONVRATE-DESIGN-LIMIT-1・POLICY-AB-TREND-BLIND-1を含む）が一区切り。
次セッションの筆頭候補は[[FCF-CONVRATE-DESIGN-LIMIT-1]]（着手条件成立・
残存する8/114カバレッジ不足への対応方針検討）または
[[POLICY-AB-TREND-BLIND-1]]（修正方針確定済みで着手可能・優先度は低だが
軽量な独立作業）のいずれか。

追記（2026-07-14 セッション終了時ブラッシュアップ・2回目）:
[[SECTOR-FCF-RATE-BROKEN-1]]をコミット`3df6f4da2`（core_calculator.pyの
beta_config.json読み込みパス誤り修正＋indname.xls直接照合による
全銘柄sector一括付与＋TICKER_INDUSTRY_OVERRIDESテストデータ8件修正）・
`9e03134ad`（全105銘柄再生成）で完了・push済みであることを最終確認。
CIX/MO/PMの3銘柄は対応するDamodaran分類（Office Equipment & Services /
Tobacco）に対応する省略キーがSECTOR_TO_DAMODARANに存在しないため
sector未設定のまま残存するが、いずれも`fcf_conversion_config.json`の
8分類に該当しないため実害はない（default 0.70のまま、回帰でもない）。

次セッションの筆頭候補：
① [[FCF-CONVRATE-DESIGN-LIMIT-1]]（着手条件〈SECTOR-FCF-RATE-BROKEN-1完了〉
成立済み。LITEの`fcf_estimation.sector`が`Telecom_Equipment`に正しく設定
されたが該当カテゴリがないため`conversion_rate`はdefault(0.70)のまま
残存することを実データで確認済み。fcf_conversion_config.jsonのカテゴリ
拡張方針を検討）
② [[POLICY-AB-TREND-BLIND-1]]（優先度：低・修正方針〈直近2年連続黒字を
主基準に上方乖離をLOW対象から除外〉確定済みのまま。他タスクをブロック
しない軽量な独立作業のため余力があれば並行着手も可）

追記（2026-07-14 [[FCF-CONVRATE-DESIGN-LIMIT-1]] キー名不一致修正）:
上記①の着手として、まず`estimate_fcf_from_eps()`のconversion_rate基準
（純利益ベースであることを実装確認・確定）とダモドラン公式データ
（oifcff.xls、94業種）との整合性を調査したところ、想定していた
「LITEに対応するカテゴリが1つ足りない」以上に根が深い問題を発見した：
`fcf_conversion_config.json`の8カテゴリキー名が`config/beta_config.json`
のsector表記（Damodaran taxonomy準拠の略称）と文字列不一致で、
Software_Internet・Semiconductor以外の6カテゴリが該当銘柄0件＝
事実上デッドコード化していた。この6カテゴリのキー名リネーム
（数値は無変更）を実装し、38銘柄（TSLA/LMT他Aerospace_Defense6銘柄/
KO・PEP・CELH/SOFI・V・MSCI・FLYW・PAYS/ADBE・CRM・NOW・PLTR等
Software_System 23銘柄）で新たに非defaultレートが適用されるように
なったことを新旧比較で確認、pytest回帰なし（既知のMSFT/NVDA 2件除く）。
**ただし本修正はconfig側のキー名変更のみで、影響を受ける38銘柄の
`latest.json`/`report.txt`（本番データ）は未再生成のまま**——次回
再生成の要否・タイミングをKoichiさんと要確認。

次セッションの筆頭候補：
① 上記38銘柄の`pipeline.py`再実行・`report_consistency_check.py`
   NG=0確認・本番データコミットの要否判断（未実施のまま残っている）
② [[FCF-CONVRATE-DESIGN-LIMIT-1]]の残課題3点（LITE/SITM型のカテゴリ
   自体の欠如、固定比率設計の限界、EBIT(1-t)→純利益変換ロジック不在）
   ——優先度・対応方針は未定のまま
③ `Software_System`にリネームしたことで新規に対象となった23銘柄への
   レート0.80の妥当性検証（Azure型インフラ企業を想定した設計だが
   対象は汎用エンタープライズソフトウェア全般に拡大したため）

追記（2026-07-14 [[FCF-CONVRATE-DESIGN-LIMIT-1]] Software_Systemグループ分割実装完了）:
上記③の検証として23銘柄（IOT・QBTS/RBRK/S/SOUN除く18銘柄）の直近5年
実績（生FCF/調整済み純利益比率）を検証し、成熟ライセンス型（グループA、
平均≈1.00）とSaaS型（グループB、平均≈1.61）の二極化を確認。
`Software_System_Mature`/`Software_System_SaaS`の2カテゴリへ分割し、
18銘柄のsectorを実績ベースで確定した。新規銘柄向けには前受収益比率
（DR/Rev、閾値0.40）による暫定判定ロジック（`beta_fetcher.py
--classify-software-system`）と、実績蓄積後にpipeline.py実行のたびに
純関数として再判定する自己補正ロジック（`check_software_system_
reclassification()`、config書き換えなし・determine_fcf_base()と同設計
思想）を実装。全105銘柄で新旧比較・pytest・report_consistency_check
（NG=0）を確認済み。

このタスクの過程で[[VALIDATOR-IVPS-MISMATCH-1]]（validator.pyの
pt_shares_consistencyチェックが検証時と最終保存時で異なるIVを比較して
いる疑い、本タスクとは無関係の既存バグ）を新規発見・登録した。

次セッションの筆頭候補：
① [[VALIDATOR-IVPS-MISMATCH-1]]の影響範囲調査（WARN/FAILになっている
   銘柄の全件洗い出し）——DCF_Reliability表示の信頼性に関わるため
② [[FCF-CONVRATE-DESIGN-LIMIT-1]]残課題1〜3（LITE/SITM型のカテゴリ
   自体の欠如、固定比率設計の限界、EBIT(1-t)→純利益変換ロジック不在）
   ——優先度・対応方針は依然未定
③ 前受収益比率による暫定判定ロジックの分離精度（約78%）を踏まえ、
   新規銘柄登録が発生した際に実際にIOT型（境界近傍）のケースが
   出た場合の運用確認（テストケースがまだ実データで発生していない）

追記（本日セッション終了時ブラッシュアップ）: VALIDATOR-IVPS-MISMATCH-1
（主因: validator.pyがALPHA-REDESIGN-1のalpha非乗算式に未追随、
副因: _save_resultでのvalidation再実行漏れ）を対応①②で修正・完了
（コミット03b855b54・3d0f1de43・26328aab5）。全100銘柄で新旧比較し
pt_shares_consistency pass 36→100/100、overall PASS 34→69・WARN
64→30・FAIL 2→1を確認。report_consistency_check NG=0・pytest
309 passed（既知2件除く）。

派生課題2件を登録・優先度確定（コミットa6555e3b0）:
- [[REPORT-ALPHA-STALE-1]]（優先度：中〜高・pipeline.py:1478-1510の
  report.txt REPORT-6ブロックが廃止済みalpha乗算式のまま、DCF構成要素の
  自己完結性が崩れている実害あり・未着手）
- [[ALPHA-CAP-HARDCODE-1]]（優先度：低・実害なしと確認済み・
  validator.pyのformula_verification誤警告のみ）

次セッションの筆頭候補：
① [[REPORT-ALPHA-STALE-1]]（実害あり・優先度中〜高・未着手）
② [[FCF-CONVRATE-DESIGN-LIMIT-1]] 残課題1〜3（持ち越し中）
③ [[POLICY-AB-TREND-BLIND-1]]（優先度低・軽量な独立作業）
④ [[ALPHA-CAP-HARDCODE-1]]（優先度低・手が空いた時に）

追記（2026-07-15 [[REPORT-ALPHA-STALE-1]]完了）: 事前調査（読み取り専用）で
`pipeline.py:1478-1510`（REPORT-6ブロック）に加え、同ファイル内の
Definition固定テキスト2箇所（`[3.TANUKI VALUATION]`セクションの
`P_t = DCF_v0 × (1+Alpha) + ...`説明文、`[7.HYPECORE]`セクションの
`Alpha: ... added to IV`説明文）にも同型の陳腐化を追加発見したため、
これら3箇所を一括してスコープに含めて実装・完了した（コミット
`581a93d28`コード修正・`59ae5b6c6`全100銘柄再生成）。ADBE/NVDAで
Equity_Value ÷ Shares_Used = Intrinsic_Valueの式が成立することを手計算で
確認済み。report_consistency_check NG=0・pytest 309 passed（既知2件除く）。
横展開調査でscenarios.py/sensitivity.py/adjustments.py/validator.py/
stock.htmlはいずれも実害なしと確認済み（詳細はBACKLOG_DONE.md
「2026-07-15（完了）」セクション参照）。

これにより次セッションの筆頭候補を更新する：
① [[FCF-CONVRATE-DESIGN-LIMIT-1]] 残課題1〜3（LITE/SITM型のカテゴリ
   自体の欠如、固定比率設計の限界、EBIT(1-t)→純利益変換ロジック不在。
   着手条件成立済み・持ち越し中）
② [[POLICY-AB-TREND-BLIND-1]]（優先度：低・修正方針〈直近2年連続黒字を
   主基準に上方乖離をLOW対象から除外〉確定済み。他タスクをブロック
   しない軽量な独立作業）
③ [[ALPHA-CAP-HARDCODE-1]]（優先度：低・実害なしと確認済み・
   validator.pyのformula_verification誤警告のみ・手が空いた時に）

追記（2026-07-15 [[FCF-CONVRATE-DESIGN-LIMIT-1]]残課題2・3を
[[TRUST-SUMMARY-EPIC-1]]へ統合）: 残課題2（固定比率設計がサイクル変動
銘柄を表現できない構造的限界）・残課題3（EBIT(1-t)ベース→純利益ベース
変換ロジック不在）をTRUST-SUMMARY-EPIC-1のFCF/DCF信頼性層スコープへ
統合し、FCF-CONVRATE-DESIGN-LIMIT-1エントリからは削除（移設注記を追記）。
FCF-CONVRATE-DESIGN-LIMIT-1には残課題1（LITE/SITM型カテゴリ欠如。
LITE/SITM型カテゴリ追加の調査を別途依頼済み・報告待ち）・残課題4
（IOT等判定保留）・残課題5（暫定判定精度78%）のみ残置。

これにより次セッションの筆頭候補を更新する：
① [[FCF-CONVRATE-DESIGN-LIMIT-1]]残課題①（LITE/SITM型カテゴリ追加、
   調査依頼発行済み・報告待ち）
② [[TRUST-SUMMARY-EPIC-1]]（②③統合後の設計検討・優先度：高で未着手のまま）
③ [[POLICY-AB-TREND-BLIND-1]]（優先度：低・軽量な独立作業）
④ [[ALPHA-CAP-HARDCODE-1]]（優先度：低）

追記（2026-07-15 [[FCF-CONVRATE-DESIGN-LIMIT-1]]残課題①をTRUST-SUMMARY-EPIC-1へ統合）:
残課題①（LITE/SITM型カテゴリ欠如）の調査完了。SITMは既に解決済み
（beta_config.jsonのsector確定済み）、LITE単体の追加対応は残課題③と
同根の問題（EBIT(1-t)→純利益変換ロジック不在）のため見送りと判断。
加えて調査中にLITE以外44銘柄（うち33銘柄がfcf_estimation.applied=Trueで
default(0.70)使用中、乖離大: LITE 4.33倍・SPIR 8.65倍・LLY 1.92倍等）の
sector未収録という同型の広範なギャップを新規発見したため、個別対応では
なくTRUST-SUMMARY-EPIC-1のFCF/DCF信頼性層スコープへ統合。
FCF-CONVRATE-DESIGN-LIMIT-1エントリからは残課題①を削除し移設注記を追記、
残課題4（IOT等判定保留）・残課題5（暫定判定精度78%）のみ残置。

これにより次セッションの筆頭候補を更新する：
① [[TRUST-SUMMARY-EPIC-1]]（優先度：高・②③・残課題①統合後の
   設計検討、未着手）
② [[POLICY-AB-TREND-BLIND-1]]（優先度：低・軽量な独立作業）
③ [[ALPHA-CAP-HARDCODE-1]]（優先度：低）
④ [[FCF-CONVRATE-DESIGN-LIMIT-1]]（残課題4・5のみ残置・優先度未定
   のまま待機）

追記（2026-07-15 [[ARCH-DATA-1]]残課題①完了）: 計算層への重複実装
一本化（暦年グルーピング・BS項目同一時点原則）を完了（コミット
`4e4629a3b`・`60d44b2d8`）。調査の過程でV（Visa）の表示乖離（約$1.56B）・
SOUN（LTDebt誤除外）の2件の実害を発見・是正した（いずれもIntrinsic_Value・
TANUKI SCORE分類には影響なし）。残課題②（EPS Analyzer経路のスコープ判断）を
[[EPS-ANALYZER-NORMALIZE-SCOPE-1]]として分離登録。残課題③（パターン判定
ロジックの実装）は依然未着手。

これにより次セッションの筆頭候補を更新する：
① [[ARCH-DATA-1]]残課題③（パターン判定ロジックの実装、PREFLIGHT-CHECK-1と
   共有設計・今回洗い出したパターン一覧を材料に設計）
② [[EPS-ANALYZER-NORMALIZE-SCOPE-1]]（優先度未定・スコープ判断待ち）
③ [[TRUST-SUMMARY-EPIC-1]]（段階0の可視化検討はARCH-DATA-1①③の進捗を
   踏まえて再開）
④ [[POLICY-AB-TREND-BLIND-1]]（優先度：低・軽量な独立作業）

追記（2026-07-15 [[ARCH-DATA-1]]残課題③完了・revenue系タグ競合検知）:
当初想定していたPREFLIGHT-CHECK-1と共有する汎用パターン判定カタログ構想は
精度未検証のリスクが高いと判明したため見送り、revenue系タグ競合の実データ
検知（`common/sec_data/revenue_tag_conflict_check.py`新設、`update.py`の
Step1完了直後に配線）に最小スコープを絞って実装した（コミット
`f05cae0ba`）。SOFI・IONQの既知ケースを正しく再現することを確認し、全100
銘柄実行でPM・AVGO・DELL等の新規候補タグ競合を発見（詳細・対応要否は
[[REVENUE-TAG-CONFLICT-SCAN-1]]に分離登録）。副次的に未使用の
`quality_checker.py`を発見し[[QUALITY-CHECKER-CLEANUP-1]]として登録。
PREFLIGHT-CHECK-1エントリにも見送りの経緯を追記済み。

これにより次セッションの筆頭候補を更新する：
① [[TRUST-SUMMARY-EPIC-1]]（段階0の可視化検討を再開。ARCH-DATA-1残課題
   ①③が完了しFCF/DCF信頼性層〈段階2〉統合も済んだため、段階0側の
   前提が揃った状態）
② [[EPS-ANALYZER-NORMALIZE-SCOPE-1]]（優先度未定・スコープ判断待ち）
③ [[POLICY-AB-TREND-BLIND-1]]（優先度：低・軽量な独立作業）
④ [[QUALITY-CHECKER-CLEANUP-1]]（優先度：低・未使用コードの削除要否判断）

追記（2026-07-15 [[FY52WEEK-BUCKET-MISPLACE-1]]新規登録・実装は見送り）:
[[REVENUE-TAG-CONFLICT-SCAN-1]]で新規発見したAVGO/DELL/CAKE/ELFの
revenueタグ競合について、根本原因（52/53週会計年度企業で
`determine_fiscal_year()`の月判定により真の年次値が隣接年度バケツへ
系統的に押し出される）を特定した。duration filterによる最小修正
（誤った値→値なしの明示）を試行したが、①複数年度にわたる系統的な
ズレのため一部年度は隣接年度の値へのラベル誤りのまま横滑りするだけで
値なしにならない、②DELLの真のFY2019値自体がduration filterとは無関係な
別種のend_yearバケツ衝突により消失したまま、という2点から目的を
達成できないと判明。実装は復元・未コミットのまま
[[FY52WEEK-BUCKET-MISPLACE-1]]として根本修正の設計待ちで新規登録した
（growth_sanity実害はCAGR参照窓の外のため現時点でなしと確認済み）。
併せてTDY・ASTSの一次情報確認結果を[[REVENUE-TAG-PRIORITY-FRAGILE-1]]
として新規登録した。

これにより次セッションの筆頭候補を更新する：
① [[FY52WEEK-BUCKET-MISPLACE-1]]（優先度：高・根本修正の設計要）
② [[TRUST-SUMMARY-EPIC-1]]
③ [[EPS-ANALYZER-NORMALIZE-SCOPE-1]]
④ [[REVENUE-TAG-PRIORITY-FRAGILE-1]]
⑤ [[POLICY-AB-TREND-BLIND-1]]
⑥ [[QUALITY-CHECKER-CLEANUP-1]]

追記（2026-07-15 [[FY52WEEK-BUCKET-MISPLACE-1]]実装完了）:
submissions API（`reportDate==end_date`本人データ判定）による根本修正を
実装・全106銘柄のデータ再生成・検証まで完了し、BACKLOG_DONE.mdへ全文
移動した（コミット`b93daff80`〜`cd43b03cf`の5件、push済み）。当初10銘柄
に加え、実装過程で新規発見したfyタグ衝突8銘柄（CRM/FCX/WMT等）も解消。

実装過程で新規に2件（[[FY52WEEK-BS-INSTANT-FACT-1]]・
[[FY52WEEK-BS-NULL-SILENT-1]]、いずれも優先度：高・着手条件なし）と、
別原因のデータ欠損1件（[[MRVL-2019-2020-NULL-1]]、優先度：中〜低・
原因調査は別途依頼要）を新規登録した。

これにより次セッションの筆頭候補を更新する：
① [[FY52WEEK-BS-INSTANT-FACT-1]]（優先度：高・着手条件なし・instant
   fact〈BS項目〉向けの本人データ判定を今回のPL/CF項目向け実装と
   同型で再設計。対応方針は本文に明記済みで着手しやすい）
② [[FY52WEEK-BS-NULL-SILENT-1]]（優先度：高・着手条件なし・①と対になる
   構造的リスク。`or 0`パターンのNone検知＋明示的警告化。①の修正後も
   別原因のNone化全般に効くため、①と独立に着手可能）
③ [[TRUST-SUMMARY-EPIC-1]]（優先度：高・要設計・実装未着手の大規模EPIC。
   ①②はこのEPICが対象とする構造的リスクの具体事例のため、①②を先に
   片付けてから再開するのが妥当）
④ [[EPS-ANALYZER-NORMALIZE-SCOPE-1]]（優先度：未定だがスコープ判断のみの
   軽量タスク・着手条件は「次回セッションで方針判断してから」）
⑤ [[REVENUE-TAG-PRIORITY-FRAGILE-1]]（優先度：中〜低）
⑥ [[MRVL-2019-2020-NULL-1]]（優先度：中〜低・原因調査は別途依頼要）
⑦ [[QUALITY-CHECKER-CLEANUP-1]]（優先度：低）
⑧ [[POLICY-AB-TREND-BLIND-1]]（優先度：低・修正方針確定済みの軽量独立
   作業・他タスクをブロックしないため手が空いた時でも可）

追記（2026-07-16 [[FY52WEEK-BS-INSTANT-FACT-1]]事前調査②完了・ARCH-DATA-1へ統合）:
[[FY52WEEK-BS-INSTANT-FACT-1]]の安全弁ロジック設計調査（2回目）で、
`_own_override_is_safe`の安全弁条件2が12月決算企業で機能しない欠陥を
実データ（CDNS FY2015のtotal_assets/revenueがFY2014の値のまま誤って
保持されている実例）で確認した。個別パッチではなく、年次データ正規化を
「値の確定→決算アンカー日ベースの年度ラベル計算→XBRLタグとの突き合わせ
検証」の3段階で再設計する方針が固まったため、[[FY52WEEK-BS-INSTANT-FACT-1]]
は個別タスクとしてはクローズし[[ARCH-DATA-1]]へ統合、同時に[[ARCH-DATA-1]]
の優先度を「高」→「最高」に格上げした。副次発見として
[[CASH-TAG-MISSING-1]]（優先度：中、CAT/CPRT/ELF/GEV/HEIのcash_and_equivalents
欠落、52/53週バグとは無関係なタグ定義漏れ）を新規登録した。

これにより次セッションの筆頭候補を更新する：
①~~[[ARCH-DATA-1]]（3段階設計の実装着手・優先度：最高）~~
   ✅ ステージ1（値の確定）のみ2026-07-16完了。ステージ2・3は未着手
   （下記追記参照）
② [[QUALITY-GATES-EPIC-1]] Phase 3b（①と並行可）
③ [[FY52WEEK-BS-NULL-SILENT-1]]（①と独立着手可）
④ [[TRUST-SUMMARY-EPIC-1]]（①進捗待ちで据え置き）
⑤ [[POLICY-AB-TREND-BLIND-1]]（優先度：低・軽量な独立作業）
⑥ [[CASH-TAG-MISSING-1]]（優先度：中・新規）

追記（2026-07-16 [[ARCH-DATA-1]]ステージ1「値の確定」完了）:
10-K/A候補プール化・filed日タイブレーク・出所メタデータサイドカーを
実装・全105銘柄再生成完了（コミット`4587ee09e`・`ba9927676`）。事前
検証の185件・18銘柄と完全一致、pytest・report_consistency_check.py
とも変更前と同一水準を確認。DOCN/LYFT/QBTS/SPIRの個別確認では
TANUKI SCORE分類はいずれも不変（SPIRのみIntrinsic_Value_BASEが
+7.6%変化）。詳細は[[ARCH-DATA-1]]「残課題④」参照。

これにより次セッションの筆頭候補を更新する：
① [[ARCH-DATA-1]]ステージ2（年度ラベル計算のアンカー日ウィンドウ化）
② [[QUALITY-GATES-EPIC-1]] Phase 3b
③ [[FY52WEEK-BS-NULL-SILENT-1]]

追記（2026-07-17〜18 [[ARCH-DATA-1]]ステージ2・3完了／[[GATE2-PHASE3B-1]]
①②③-a③-b全完了）: 上記①②の両方が完了した。

[[ARCH-DATA-1]]はステージ2（アンカー日ウィンドウ方式。実装中にJNJ/TDY型
〈決算日が年境界12/31〜1/1を往復する52/53週企業〉で企業自身のfyタグと
矛盾する誤判定を新規発見し、循環クラスタリング方式（`_cluster_fiscal_
anchor_candidates()`）へ設計変更して解消）・ステージ3（fyタグ裏取り、
WARN-23新設。初版は`is_own_data`不問で4,434件・105銘柄という実用不能な
ノイズになったため`is_own_data=True`限定に設計変更）を完了し、
「値の確定→年度ラベル計算→裏取り」の3段階設計が全完了した（詳細は
[[ARCH-DATA-1]]「ステージ2完了」「ステージ3完了」参照）。

[[GATE2-PHASE3B-1]]（=[[QUALITY-GATES-EPIC-1]] Phase 3b）は①（4ファイル
のreader.py統合）・②（規約C、STOCK_FIELDS分類の網羅性契約）・③-a（規約D、
`GrowthVerdict`のEnum化）・③-b（規約D、`Classification`のEnum化）の
全項目を完了し、BACKLOG_DONE.mdへ全文移動した。②の実装検証で
STOCK_FIELDS/SHARES_FIELDS分類が構造的に本番未到達（`calc_ttm()`が
2026-05-07以降到達不能）という構造的問題を新規発見し[[TTM-STOCK-FIELDS-
DEAD-1]]として分離登録。③-bの事前調査でreport_txt_parser.pyの孤立モジュール
化・history.jsonのレガシーフィールド残存も新規発見し、それぞれ
[[REPORT-TXT-PARSER-CLEANUP-1]]・[[HISTORY-JSON-LEGACY-TANUKI-SCORE-1]]
として登録した（いずれも優先度：低）。

これにより次セッションの筆頭候補を更新する：
① [[ARCH-DATA-1]]残課題④（BS項目〈instant fact〉が本人データ判定の
   対象外のまま。CDNS型の実害〈修正済み〉と同根の未解消リスク）
② RCAT型決算期変更検知（企業が実際に決算期を変更したケースと単なる
   52/53週の測定誤差との区別。ARCH-DATA-1ステージ2のスコープ外として
   引き続き未着手）
   ※2026-07-31追記: この行の内容は現在も有効（未着手のまま）。
   [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]として2026-07-31に統合的に
   再登録した（ELF/RCAT/AVGOを対象とする統合タスク）。
③ [[FY52WEEK-BS-NULL-SILENT-1]]（優先度：高・着手条件なし。
   ①と独立に着手可能）
④ [[TRUST-SUMMARY-EPIC-1]]（優先度：高・要設計・実装未着手の大規模EPIC）
⑤ ~~WARN-23残り8銘柄（ADSK/AVAV/COHR/CRM/FCX/FICO/HON/WMT）の一次情報検証~~
   ✅ 2026-07-18完了。全10銘柄・12件でXBRL fyタグ側の誤りと確認、
   実害なし。詳細はARCH-DATA-1「WARN-23残り8銘柄の一次情報検証完了」参照
⑥ ~~[[TTM-STOCK-FIELDS-DEAD-1]]（方針判断のみの軽量タスク）~~
   ✅ 2026-07-18完了。対応方針(a)デッドコード削除を実施、
   BACKLOG_DONE.mdへ全文移動

追記（2026-07-21 FCF-CONVRATE①③調査完了・[[FCF-DIVERGENCE-SIGN-GUARD-1]]新規登録）:
これにより次セッションの筆頭候補を更新する：
① ~~[[FCF-DIVERGENCE-SIGN-GUARD-1]]（優先度：高・新規・実装コスト低）~~
   ✅ 2026-07-22完了（両方向の符号不一致を検知するよう2段階で実装。
   第1段階: raw_fcf>0×estimated_fcf<0の符号反転ガード
   〈f6201ae04a4e242bbda2014b0f71ca2ef42911b6〉。
   第2段階: raw_fcf<=0×estimated_fcf>0の対称ケース
   〈99014218b676fa4e36e4babefaf9ce407cac8ba4〉。
   回帰テスト計6件・100銘柄フローズン比較で影響なしを確認済み。
   詳細はBACKLOG_DONE.md参照）
② TRUST-SUMMARY-EPIC-1の①③②対応（2026-07-22調査で「②と同型に統合」
   という前回方針を撤回、3件に分けて設計し直す）:
   - ①: FCFEstimationResultに`rate_is_sector_default`等のフラグを追加し、
     機械的に検知・表示する設計（固定リスト不要）
   - ③: ticker単位の表示ではなく、fcf_conversion_config.json側に
     セクターカテゴリ単位の開発者向けメタ情報として持たせる設計
     （画面表示は変更しない）
   - ②表示不一致バグ（新規発見）: report.txtはfcf_estimation.applied=True
     前提でネストされているが、stock.htmlはticker集合の所属のみで判定し
     applied状態を見ないため、LITE等でapplied=Falseの間、両者の表示が
     食い違う。独立バグとして修正要（report.txt側の条件に合わせる方向を推奨）
   いずれも実装未着手

追記（2026-07-31 [[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]派生調査・
新規6件登録、登録のみで実装は未着手）:
これにより次セッションの筆頭候補を更新する：
① [[PERIOD-LENGTH-VALIDATION-GAP-1]]（優先度：高・新規。parser.pyのFLOW型
フィールド抽出〈`_extract_values_best_candidate()`→`_extract_single_key()`
経路〉に期間長検証が構造的に欠落しており、AVGO revenue/net_income/
operating_income(2016/2017)・gross_profit9銘柄で四半期値が年次値として
誤採用されていたことを確認済み。対応方針確定前に105銘柄×全FLOW型フィールドの
オフラインシミュレーションが必要）
② [[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]（優先度：高・要個別調査。BBAI/RDW/ELF/
KULRの10-K原本確認。①のシミュレーション精度に影響するため①と並行、または
①着手前に着手が望ましい）
③ 余力があれば[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]
（優先度：低〜中・MO/PM/SCCOの10-K原本確認）
④ [[SPAC-STUB-PERIOD-VERIFICATION-1]]・[[REPORT-CONSISTENCY-GROSSPROFIT-
COGS-CHECK-MISSING-1]]は①②の対応確定後（着手条件未達）。
[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]はcommon/sec_data統合
フェーズ進捗待ち（着手条件未達）。
[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]（本体）は①の解消が前提
のため、それまで着手保留。

追記（2026-07-31 [[PERIOD-LENGTH-VALIDATION-GAP-1]]実装完了）:
① ~~[[PERIOD-LENGTH-VALIDATION-GAP-1]]（優先度：高・全母集団シミュレーション
   〈9フィールド+revenue/S&M/D&A3フィールド〉→parser.py実装
   〈`_extract_single_key()`・`_extract_values_merged()`両方に340-380日
   フィルタ追加〉→全105銘柄フローズン入力再生成・検証まで完了）~~
   ✅ 2026-07-31完了（コード`e3723b3eb`・データ`d6d404016`。pytest 446 passed
   /2 known failed、report_consistency_check.py NG=0〈WARN 71→68件に減少〉。
   検証中にELF固有の別バグ（fiscal_end_month誤検出）を発見し
   [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]として新規登録、ELF分5ファイルは
   本コミットから除外。詳細はBACKLOG_DONE.md「2026-07-31（完了）」参照）。
これにより次セッションの筆頭候補を更新する：
~~① [[ELF-FISCAL-END-MONTH-MISDETECTION-1]]（優先度：高・新規。ELFの
   fiscal_end_month自動検出誤り〈3月と誤検出、実際は当該期間12月決算〉に
   よる年度ラベル一括ズレ。10-K原本で決算期変更の実態を確認してから設計）~~
   ✅ 2026-08-01完了（案②era別anchor対応を実装。コード`7c44ac266`・データ
   `6d9c18b2f`。全105銘柄でbucketing比較しELFのみ変化、RCAT/AVGO/MSCI/NOW
   は複数クラスタ検出も実害ゼロを確認。ELFのannual_2015-2018が真の暦年値に
   復旧、2014・2019（移行期）はPL/CF系フィールドをNone化。pytest 453
   passed/2 known failed、report_consistency_check.py NG=0〈WARN=68件、
   変化なし〉。詳細はBACKLOG_DONE.md「2026-08-01（完了）」参照。RCATの
   直近10-K重複投票は[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]として別途
   新規登録済み〈優先度：中、10-K原本確認は未着手〉。pushは保留、コミットのみ）
② [[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]（優先度：高・要個別調査。BBAI/RDW/ELF/
   KULRの10-K原本確認。ELFは①の案②実装で決算期変更自体は解消済みのため、
   本項目はELF 2015年の89日/333日フィールド分裂という別種の問題として
   引き続き要確認）
③ 余力があれば[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]
   （優先度：低〜中・MO/PM/SCCOの10-K原本確認）
④ [[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]（本体、着手条件は充足済み）
   の対応方針（①本番書き戻し／②突合検算ロジック追加）決定は、②の10-K確認
   結果を踏まえてから着手するのが望ましい。
⑤ [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中・新規。RCATの
   直近10-Kが12月31日・4月30日の両クラスタに同時投票、3段階目の決算期変更が
   進行中の可能性。10-K原本での個別確認が未着手）

追記（2026-08-02 [[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]個別調査〜
[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1完了、複数セッションにわたる進捗を
まとめて反映）:
~~② [[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]~~ ✅ 2026-08-01完了（BBAI/RDW/ELF/
   KULRを10-K原本で個別確認。ELF(2015)・KULR(2015)は対象外〈既に正しく
   処理済み〉と判明し除外、BBAI(2020)・RDW(2020)のPL/CF系は既に安全側に
   None化済みで追加対応不要と確認しクローズ扱いへ訂正。調査過程で新たに
   判明したBS系の実害を[[SPAC-SHELL-BS-ENTITY-MIXING-1]]として分離登録。
   詳細はBACKLOG_DONE.md「2026-08-01（完了）」参照）
~~[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1~~ ✅ 2026-08-02完了（コード
   `80e51d2c2`・データ`c5e588474`。BBAI(2020)/RDW(2020)/RKLB(2020)/
   SOFI(2020)/VRT(2019)/ONDS(2017)/KULR(2016)の7銘柄7年度で数学的矛盾を
   解消、全105銘柄フローズン入力比較で対象7件以外〈矛盾のない56件・
   KULR(2019)・SPIR(2020)含む〉に変化なしを確認。pytest 461 passed/
   2 known failed、report_consistency_check.py NG=0〈WARN=68件、変化
   なし〉。詳細は本ファイル該当エントリ参照）

これにより次セッションの筆頭候補を更新する：
① [[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2（優先度：中・新規着手候補。
   SPIR(2020)型の"事故的な正しさ"を事前検知するSPAC合併疑いの機械的検知
   〈案B〉。submissions.jsonへのformerNames〈法人名変更履歴〉取得・保存
   拡張がデータ取得層の前提条件として必要）
② [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（優先度：中。KULR(2019)
   単独の課題に再定義済み。current_liabilities/total_liabilitiesが既に
   同一accnから採用されているにも関わらず矛盾しており、同一filing内での
   candidate tag誤選択が原因と確定。タグそのものを10-K原本と突合する
   個別調査が未着手）
③ [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中。10-K原本での
   個別確認が未着手、①②と独立に着手可能）
④ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。ELF是正済みデータに伴う
   ROE_avg(10yr)の再計算未反映。TANUKI VALUATION通常の定期更新サイクルで
   自然解消見込みのため、優先度高の項目ではない）
⑤ 余力があれば[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]
   （優先度：低〜中・MO/PM/SCCOの10-K原本確認）
⑥ [[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]（本体、着手条件は
   充足済み）の対応方針（①本番書き戻し／②突合検算ロジック追加）決定は、
   ⑤の10-K確認結果を踏まえてから着手するのが望ましい。

追記（2026-08-02 [[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]①本番書き戻し
実装完了）:
~~⑥ [[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]~~ ✅ 2026-08-02完了
（①本番書き戻しを実装。コード`dc0507c27`・データ`65ddd0d6b`。標準タグから
gross_profitが取得できない年度のみrevenue-cost_of_revenue逆算値で埋め、
`pl_provenance.gross_profit.derived=True`を付与。Case A対象34銘柄342件で
完全一致・Case B残存49件は無変化を確認。STONKS SILO fetcher.pyの重複自己
修復ロジックが実質デッドコード化したことを確認〈[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]のクローズ判断材料〉。TANUKI VALUATIONへの
影響はゼロと確定。pytest 467 passed/2 known failed、report_consistency_
check.py NG=0〈WARN=68件、変化なし〉。②突合検算は[[GROSSPROFIT-COGS-
ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]へ引き継ぎ。詳細はBACKLOG_DONE.md
「2026-08-02（完了）」参照。副産物として[[HON-GROSSPROFIT-2009-RESIDUAL-
DISCREPANCY-1]]を新規登録・[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-
MO-PM-SCCO-1]]の対象を14銘柄へ拡大）
これにより次セッションの筆頭候補を更新する：
① [[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2（優先度：中。SPIR(2020)型の
   事前検知、submissions.jsonへのformerNames取得拡張が前提）
② [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（優先度：中。KULR(2019)
   単独、candidate tag誤選択の10-K原本突合が未着手）
③ [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中。10-K原本での
   個別確認が未着手、①②と独立に着手可能）
④ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期
   更新サイクルで自然解消見込み）
⑤ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは10年連続、LITE/CRMは新規大規模
   クラスタ。10-K原本確認が未着手）
⑥ 余力があれば[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：
   低・HON(2009)単独の10-K原本確認）

追記（2026-08-02 セッション終了処理。[[STONKS-SILO-FETCHER-GROSSPROFIT-
BACKFILL-DUP-1]]クローズ）:
~~[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]~~ ✅ 2026-08-02
クローズ（[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]①実装により、
STONKS SILO対象25銘柄全体で発火条件〈gross_profit=None かつ revenue/
cost_of_revenue両方present〉が0件になったことを確認。実害解消済みだが
fetcher.py側のコード自体は残存〈デッドコード化、削除ではない〉。コード
整理はcommon/sec_data統合フェーズ1到達時に別途検討。詳細はBACKLOG_DONE.md
「2026-08-02（完了）」参照）

**2026-08-01〜02セッションの完了サマリ**: [[PERIOD-LENGTH-VALIDATION-
GAP-1]]・[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]・[[SPAC-STUB-PERIOD-
FIELD-SPLIT-1]]・[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1・[[LAYER3-
GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]①・[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]の6件完了。新規登録:
[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]・[[ELF-ROE10YR-RECALC-
PENDING-1]]・[[SPAC-SHELL-BS-ENTITY-MIXING-1]]（段階2残存）・
[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（KULR2019単独に再定義）・
[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]。訂正:
[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（3銘柄→14銘柄へ
対象拡大）。

**次セッションでの着手順序（2026-08-02時点、優先度順に整理・最終版）**:
① [[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2（優先度：中・実害が現在進行形
   だった段階1は完了済み。SPIR(2020)型の"事故的な正しさ"を事前検知する
   SPAC合併疑いの機械的検知〈案B〉。submissions.jsonへのformerNames
   〈法人名変更履歴〉取得・保存拡張がデータ取得層の前提条件として必要）
② [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（優先度：中・KULR(2019)
   単独の課題に再定義済み。current_liabilities/total_liabilitiesが既に
   同一accnから採用されているにも関わらず矛盾しており、同一filing内での
   candidate tag誤選択が原因と確定。タグそのものを10-K原本と突合する
   個別調査が未着手）
③ [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中・RCATの直近10-Kが
   12月31日・4月30日の両クラスタに同時投票、3段階目の決算期変更が進行中の
   可能性。10-K原本での個別確認が未着手、①②と独立に着手可能）
④ [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
⑤ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
⑥ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑦ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・ELF是正済みデータに伴う
   ROE_avg(10yr)の再計算未反映。TANUKI VALUATION通常の定期更新サイクルで
   自然解消見込みのため、単独での緊急着手は不要。次回定期更新後に反映
   確認・クローズ）
⑧ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・gross_profit/cost_of_revenue整合性の常設監査項目が存在しない。
   ⑤⑥の10-K確認が概ね収束してから、再発防止のための常設WARN項目化を
   検討するのが望ましい）

追記（2026-08-02 [[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2実装完了）:
~~① [[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階2~~ ✅ 2026-08-02完了（コード
   `1f6e95d92`・データ`43470bccf`。fetcher.pyで既存レスポンスから
   formerNamesを追加取得〈新規APIコールなし〉、`_resolve_bs_entity_
   mixing()`にformerNames区間一致による新トリガー条件③'を追加。
   SPIR(2020)のlong_term_debtを新規検知・None化
   〈triggered_by="former_names_window"〉。BBAI/RDW/RKLB/SOFI/VRTは
   ③'でも重複検知されるが結果不変（冪等性を確認）。全105銘柄フローズン
   入力比較でSPIR以外に変化なし（RKLBの2025年再法人化という「単純な
   改名」ケースでの誤検知なしを含む）。spac_shell_detection_log.jsonを
   全105銘柄で新規生成。pytest 473 passed/2 known failed、
   report_consistency_check.py NG=0〈WARN=68件、変化なし〉。
   [[SPAC-SHELL-BS-ENTITY-MIXING-1]]は段階1・段階2ともに完了し
   BACKLOG_DONE.md「2026-08-02（完了）」へ全文移動。残り99銘柄の
   formerNamesは通常の週次自動更新で自然にバックフィルされる設計
   〈特別な一括再取得は未実施〉）
これにより次セッションの筆頭候補を更新する：
① [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（優先度：中・KULR(2019)
   単独、candidate tag誤選択の10-K原本突合が未着手）
② [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中・10-K原本での
   個別確認が未着手、①と独立に着手可能）
③ [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
④ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・④の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]根本原因調査
完了）:
~~① [[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]~~ ✅ 原因確定・
   [[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]へ統合しクローズ
   （BACKLOG_DONE.md「2026-08-02（完了）」へ移動）。KULR(2019)の矛盾は
   `XBRL_MAPPING["total_liabilities"]`の2番目のフォールバック候補
   `LiabilitiesAndStockholdersEquity`（定義上`Assets`と一致する誤った
   代替タグ）が原因と確定。予備スキャンで105銘柄中278件（AMZN/GOOGL/
   MSFT/NVDA等含む）に及ぶ横断的な設計欠陥と判明したため、KULR単独対応
   ではなく新規タスクへ統合。
これにより次セッションの筆頭候補を更新する（優先度順）：
① [[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]（優先度：高・新規。
   278件（銘柄年度）・AMZN/GOOGL/MSFT/NVDA等の大型株を含む候補タグ設計
   欠陥。対応方針（案A/案B）の設計調査・全母集団シミュレーションが未着手）
② [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中・10-K原本での
   個別確認が未着手、①と独立に着手可能）
③ [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
④ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・④の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]実装完了）:
~~① [[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]~~ ✅ 2026-08-02完了
   （コード`ee46018b2`・データ`11d75b2c0`。貸借対照表恒等式逆算
   〈total_assets − stockholders_equity〉によるtotal_liabilitiesバック
   フィルを実装。278件全件で完全一致（許容誤差なし）を確認、全105銘柄
   フローズン入力比較で対象278件以外に変化がないことを確認。
   report_consistency_check.py NG=0（WARN=68件、変化なし）、pytest 504
   passed/2 known failed（既知のMSFT/NVDA）。BACKLOG_DONE.md
   「2026-08-02（完了）」へ全文移動）。
これにより次セッションの筆頭候補を更新する（優先度順）：
① [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]（優先度：中・10-K原本での
   個別確認が未着手、他項目と独立に着手可能）
② [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
③ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
④ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑤ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑥ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]根本原因調査完了）:
~~① [[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]~~ ✅ 解消（実害なし、
   当初の懸念は誤りだったと確認）。3段階目の決算期変更は存在せず、直近
   10-Kの2クラスタ同時出現はSEC開示規則（Regulation S-X Article 3-06等）
   による比較列表示の正常な挙動と確認。era別anchor不一致も対称探索設計
   により計算結果に無害と確認。BACKLOG_DONE.md「2026-08-02（完了）」へ
   全文移動。調査から派生した実害（8ヶ月移行期データ完全欠落）は
   [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]として独立登録（優先度：高）。
これにより次セッションの筆頭候補を更新する（優先度順）：
① [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：高・新規。fetcher.pyの
   relevant_formsに10-KT・10-QTが含まれず、RCATの8ヶ月移行期データが
   annual_YYYY.jsonから完全欠落。対応方針確定にはまずTANUKI VALUATION
   計算経路への実害有無の確認が必要）
② [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
③ [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
④ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑤ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑥ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]実害確認調査完了）:
①の優先度を「高→中」に訂正（TANUKI VALUATIONは実害なし・STONKS SILOの
一時的実害はデータ蓄積により自然解消済みと確認。詳細はBACKLOG.md該当項目
参照）。副産物として[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]を新規
登録（優先度：中）。これにより次セッションの筆頭候補を更新する：
① [[SPAC-STUB-PERIOD-VERIFICATION-1]]（優先度：中・SPAC合併前・IPO前と
   見られる正当な非365日期間データ11銘柄の個別確認、10-K原本での裏取り
   未実施）
② [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
③ [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：中・現在進行形の実害は
   解消済み、将来同型の決算期変更を行う他銘柄が現れた場合の再発リスクとして
   監視対象。対応方針〈案1〜3〉未確定）
④ [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・新規。RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い。現時点で
   直接的な計算実害は未確認だが将来のOCF黒字転換時にfcf_list/DCFへ影響
   するリスク）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・②の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[SPAC-STUB-PERIOD-VERIFICATION-1]]個別確認完了）:
~~① [[SPAC-STUB-PERIOD-VERIFICATION-1]]~~ ✅ 解消（実害なし、現状の処理は
   妥当）。11銘柄・12ティッカー年度すべてで追加対応不要と確認。SPAC系
   6銘柄（ASTS/IONQ/JOBY/RKLB/SOFI/SPIR）はBSがSPAC本体の自己データ、
   PL/CFは後年filingの正しい12ヶ月比較列と確認。VRT(2016)は記載理由を
   訂正（Emersonスピンオフではなく、SPAC〈GS Acquisition Holdings
   Corp〉自身の設立初年度スタブと判明）。RCAT(2012)はown-dataで充実、
   D&A「1日間」エントリはval=0のタグ付けミスで実害ゼロと確認。
   BACKLOG_DONE.md「2026-08-02（完了）」へ全文移動。
これにより次セッションの筆頭候補を更新する：
① [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]（優先度：
   低〜中・対象14銘柄49件。MO/SCCOは各10年連続、LITE(9年)/CRM(7年)は
   新規発見の大規模クラスタ。10-K原本確認が未着手）
② [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：中・現在進行形の実害は
   解消済み、将来同型の決算期変更を行う他銘柄が現れた場合の再発リスクとして
   監視対象。対応方針〈案1〜3〉未確定）
③ [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い。現時点で
   直接的な計算実害は未確認だが将来のOCF黒字転換時にfcf_list/DCFへ影響
   するリスク）
④ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑤ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑥ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・①の10-K確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]
個別調査完了）:
~~① [[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]~~ ✅ 一部
   解消（MO/PM/SCCOの3銘柄は①genuine定義差、確定・対応不要としてクローズ。
   PM/MOはExciseAndSalesTaxesタグが検出diffと完全一致〈物品税込み収益vs
   税抜きベースのgross profitという業界標準〉、SCCOはDepreciationDepletion
   AndAmortizationタグが検出diffと完全一致〈D&A別建て表示という鉱業界
   標準〉。BACKLOG_DONE.md「2026-08-02（完了）」へ全文移動）。残り11銘柄
   は[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高、CRM/JNJ/
   MRVL確定3件＋AMD/BSY/KO/LRCX/ONDS/RMBS要確認6件）・
   [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中、LITE1件）へ新規分離
   登録。
これにより次セッションの筆頭候補を更新する：
① [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高・新規。
   revenue/cost_of_revenue/gross_profitが異なるaccn・会計年度から独立
   採用される設計欠陥。CRM/JNJ/MRVLで確定、残り6銘柄は要個別確認）
② [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：中・現在進行形の実害は
   解消済み、将来同型の決算期変更を行う他銘柄が現れた場合の再発リスクとして
   監視対象。対応方針〈案1〜3〉未確定）
③ [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い。現時点で
   直接的な計算実害は未確認だが将来のOCF黒字転換時にfcf_list/DCFへ影響
   するリスク）
④ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・新規。LITEのcost_of_
   revenueがCOGS由来償却費タグを未合算、タグ拡張で解消可能）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い。10-K原本確認が未着手）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・①の6銘柄確認が概ね収束してから常設WARN項目化を検討）

追記（2026-08-02 セッション終了処理、次セッションでの着手順序を最終整理）:
**2026-08-01〜02セッション全体のサマリ**: gross_profit調査（[[LAYER3-
GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]）を発端に、[[PERIOD-LENGTH-
VALIDATION-GAP-1]]・[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]・[[SPAC-
SHELL-BS-ENTITY-MIXING-1]]段階1/2・[[TOTAL-LIABILITIES-FALLBACK-TAG-
DESIGN-FLAW-1]]・[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]
（一部）・[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]・[[SPAC-STUB-PERIOD-
VERIFICATION-1]]・[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]の
完了・クローズが連鎖的に波及した。新規登録は
[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]（後に統合クローズ）・
[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]・[[FETCHER-10KT-10QT-
FORM-EXCLUSION-1]]・[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]・
[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・[[LITE-COGS-DA-TAG-
UNMERGED-1]]。詳細はBACKLOG_DONE.md「2026-08-01/02（完了）」参照。

**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高・CRM/JNJ/
   MRVLで確定、残り6銘柄〈AMD/BSY/KO/LRCX/ONDS/RMBS〉の個別確認→横断的
   設計変更の検討へ）
② [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：中・現在進行形の実害は
   解消済み、将来同型の決算期変更を行う他銘柄が現れた場合の再発リスクとして
   監視対象）
③ [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い）
④ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・①の6銘柄確認が概ね収束してから常設WARN項目化を検討）
⑧ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]案b実装完了）:
①の一部（案b）を実装完了。`_align_cost_of_revenue_to_revenue_period()`を
新規追加し、revenue・cost_of_revenueが異なるaccnから独立採用され、かつ
`revenue − cost_of_revenue ≠ gross_profit`という数学的矛盾が現に存在する
年度についてのみ、revenueと同一accn・同一期間のcost_of_revenue候補で
矛盾が厳密に解消する場合に限り置換する設計（コード`b756021f6`＋安全性
修正`9616e8058`・データ`7c94c6f95`）。**実装時の検証で発見した重大な
副作用**（初回実装が矛盾のない年度＝GOOGL(2008)/HON(2008)/SCCO(2009/2010)
まで誤って書き換える巻き添え）を、gross_profitがNone〈導出前〉の年度を
比較不能として除外するゲート条件の追加で是正した。結果、対象はLRCX(2010)
の1件のみとなり、それ以外は全105銘柄フローズン入力比較で無変化と確認。
report_consistency_check.py NG=0（WARN=68件）、pytest 513 passed/2 known
failed。CRM(2013)・JNJ(2017)・MRVL(2017)・ONDS(2017)は案b単独では未解決
のまま残存（案aの対応が必要な可能性）。エントリ自体は全件解決していない
ためBACKLOG.mdに残置し、実装結果・残存部分を本文に明記した
（BACKLOG_DONE.mdへの完全移動はしない）。
これにより次セッションの筆頭候補を更新する:
① [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]（優先度：中・現在進行形の実害は
   解消済み、将来同型の決算期変更を行う他銘柄が現れた場合の再発リスクとして
   監視対象）
② [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い）
③ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
④ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]残存分（優先度：中〜高・案a
   〈候補タグ拡張、AMD/KO/JNJ/MRVL等〉・案c〈2タグ合算、RMBS〉・案d
   〈BSY個別対応〉、いずれもゲート条件込みの再設計が必要）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・④の確認が概ね収束してから常設WARN項目化を検討）
⑧ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]対応方針確定）:
①の対応方針を確定。案1（relevant_forms追加+バケツ再設計）は見送り
（RCAT own-data 10-K・10-KTが両方ともSEC自身によりfy=2024とタグ付け
されており真正のバケツキー衝突が発生すること、複数消費者の改修が必要な
ことを確認しコストが当初想定より高いと判明）。案3（`report_consistency_
check.py`への新規WARN追加のみ）を採用方針として確定、実装は未着手。
トリガー条件（RCAT再変更または他銘柄での実害確認）発生時に案1を再検討。
副産物として[[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]を新規登録
（優先度：低〜中、fetcher.py側とは独立の別タスク）。
これにより次セッションの筆頭候補を更新する:
① [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い）
② [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]残存分（優先度：中〜高・案a
   〈候補タグ拡張、AMD/KO/JNJ/MRVL等〉・案c〈2タグ合算、RMBS〉・案d
   〈BSY個別対応〉、いずれもゲート条件込みの再設計が必要）
④ [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]案3実装（優先度：中・
   report_consistency_check.pyへの新規WARN追加、既存WARN-24との役割
   分担を明記した設計が確定済み）
⑤ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中・新規。
   _calc_yoy_change()への期間長妥当性チェック追加、緊急性なし）
⑥ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑦ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑧ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の確認が概ね収束してから常設WARN項目化を検討）
⑨ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]案③実装完了）:
~~④ [[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]案3実装~~ ✅ 2026-08-02完了
   （コード`1fd44fc0a`。`report_consistency_check.py`にCHECK-28
   〈WARN-28〉を新規追加、company_facts.json上のform=10-KT/10-QTのaccnが
   `accn_to_reportdate`に未登録の場合を検知〈検知のみ、自動修正なし〉。
   全105銘柄実行でRCATにWARN-28が2件発火（10-KT accn
   `0001641172-25-001892`・**新規発見**の10-QT accn
   `0001554795-19-000269`〈2019年、RCAT第1回目の決算期変更に伴う移行期
   四半期報告書〉）、他104銘柄で誤検知なし、WARN数68→70件（+2）、NG=0
   維持。pytest 519 passed/2 known failed。データファイルは無変更（検知
   のみ）。BACKLOG_DONE.md「2026-08-02（完了）」へ全文移動）。
これにより次セッションの筆頭候補を更新する:
① [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（優先度：中・RCATの
   operating_cash_flow欠落、継続/非継続事業タグ分割が原因の疑い）
② [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]残存分（優先度：中〜高・案a
   〈候補タグ拡張、AMD/KO/JNJ/MRVL等〉・案c〈2タグ合算、RMBS〉・案d
   〈BSY個別対応〉、いずれもゲート条件込みの再設計が必要）
④ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中・
   _calc_yoy_change()への期間長妥当性チェック追加、緊急性なし）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の確認が概ね収束してから常設WARN項目化を検討）
⑧ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]根本原因調査
完了）:
~~① [[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]~~ ✅ 原因確定・
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]へスコープ拡大・
   統合しクローズ（BACKLOG_DONE.md「2026-08-02（完了）」へ移動）。RCATの
   OCF欠落は標準タグ`NetCashProvidedByUsedInOperatingActivities`が
   FY2024フィリングから継続/非継続事業の分割タグに置き換わったことが原因
   と確定。105銘柄横断スキャンで**25銘柄該当**（AAPL/MSFT/TSLA/XOM/CAT/
   ABBV等の主力銘柄を含む）する候補タグ設計欠陥と判明し、`operating_
   cash_flow`はTANUKI VALUATIONのDCF/FCF計算に直結するため実害の可能性が
   高いと判断、新規タスクへ統合（優先度：高）。
これにより次セッションの筆頭候補を更新する:
① [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：高・
   新規。25銘柄該当、まずTANUKI VALUATION計算経路への実害有無の確認が
   必要）
② [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]残存分（優先度：中〜高・案a
   〈候補タグ拡張、AMD/KO/JNJ/MRVL等〉・案c〈2タグ合算、RMBS〉・案d
   〈BSY個別対応〉、いずれもゲート条件込みの再設計が必要）
④ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中・
   _calc_yoy_change()への期間長妥当性チェック追加、緊急性なし）
⑤ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑥ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑦ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の確認が概ね収束してから常設WARN項目化を検討）
⑧ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]
実害確認調査完了）:
①の優先度を「高→中」に訂正（25銘柄中24銘柄〈AAPL/MSFT/TSLA/XOM/CAT/ABBV
等を含む〉は該当年度がすべて現在の直近5年窓〈2021-2026年〉の外にあり実害
なしと確定。RCAT単独の実害は[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]として新規
独立登録〈優先度：高〉。RCATの`get_fcf_5yr_avg()`が実質2021-2023年の3年
平均になっており、真により大きな悪化を示す2024/2025年〈特に-$89.1M〉が
欠落していることを確認。前回〈[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]〉の
「成長率決定には影響しない」という限定的確認だけでの「実害なし」結論を
訂正）。
これにより次セッションの筆頭候補を更新する:
① [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：高・新規。RCATのDCF FCF
   ベース値計算に構造的な実害。[[OPERATING-CASH-FLOW-CONTINUING-
   DISCONTINUED-GAP-1]]のRCAT分〈パターンB〉解決が前提）
② [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中・LITEのcost_of_revenue
   がCOGS由来償却費タグを未合算、タグ拡張で解消可能）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]残存分（優先度：中〜高・案a
   〈候補タグ拡張、AMD/KO/JNJ/MRVL等〉・案c〈2タグ合算、RMBS〉・案d
   〈BSY個別対応〉、いずれもゲート条件込みの再設計が必要）
④ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中・
   RCAT以外の24銘柄は現在進行形の実害なし、過去年度のデータ品質向上として
   引き続き価値あり）
⑤ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中・
   _calc_yoy_change()への期間長妥当性チェック追加、緊急性なし）
⑥ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低・HON(2009)
   単独、既知パターンと異なる原因の疑い）
⑦ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中・TANUKI VALUATION通常の
   定期更新サイクルで自然解消見込み。次回定期更新後に反映確認・クローズ）
⑧ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中・③の確認が概ね収束してから常設WARN項目化を検討）
⑨ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低・
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理
   自体は将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 セッション終了処理、優先度順に並び順を最終整理）:
**2026-08-01〜02セッション全体のサマリ（gross_profit調査発端から2日間に
わたり波及した一連のデータ品質是正作業）**: [[PERIOD-LENGTH-VALIDATION-
GAP-1]]・[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]・[[SPAC-STUB-PERIOD-
FIELD-SPLIT-1]]・[[SPAC-SHELL-BS-ENTITY-MIXING-1]]段階1/2・[[TOTAL-
LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]・[[GROSSPROFIT-COGS-ANNUAL-
DEFINITION-GAP-MO-PM-SCCO-1]]（一部）・[[RCAT-TRIPLE-FISCAL-CHANGE-
SUSPECTED-1]]・[[SPAC-STUB-PERIOD-VERIFICATION-1]]・[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]・[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]・
[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]（[[OPERATING-CASH-FLOW-
CONTINUING-DISCONTINUED-GAP-1]]へ統合）・[[PL-FIELD-CROSS-ACCN-PERIOD-
MISMATCH-1]]案bが完了。次回最優先タスクは
[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（現在進行形のDCF計算実害）。
**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：高。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分
   〈パターンB〉解決が前提）
② [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCATパターンBの対応がRCAT-FCF-5YR-AVG-ACTUAL-3YR-1
   の前提）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
④ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑤ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑥ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑦ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑧ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑨ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理は
   将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]パターンB実装前
シミュレーション完了）:
①の優先度を「高→低」に訂正。RCATの本番FCF計算がreader.py::
get_fcf_5yr_avg()（年次ファイルベース）を使わず、data_fetcher.py::
_select_fcf_source()がTTM系列（common/sec_data/ttm/RCAT_ttm_series.json）
を優先採用する設計と判明。TTM系列は四半期10-Qの集計であり年次10-Kの
継続/非継続事業分割タグ問題の影響を受けず既に完全な値を持つため、
[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分（パターン
B）を年次パーサー側のみに実装してもRCATのfcf_base_used・DCF・
tanuki_score・Classificationは一切変化しない（ΔIV=$0と試算確認）。
副次的に発見したTTM系列生成ロジック側の継続/非継続タグ扱い未検証の問題を
[[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]として新規登録
（優先度：高。RCATの本番IV計算経路に直結するため、こちらを優先）。
これにより次セッションでの着手順序を更新する:
① [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：高・
   新規。TTM系列生成ロジックの継続/非継続タグ扱いが未検証、RCATの本番
   IV計算に直結する可能性）
② [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
③ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
④ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：高→低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される。単独での緊急対応は不要）
⑤ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑥ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑦ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑧ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑨ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑩ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理は
   将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]
根本原因調査完了）:
①の優先度を「高→中」に訂正。当初の懸念（継続/非継続タグの取り扱いミス）
ではなく、`ttm_calculator.py::calc_ttm_series()`が採用四半期の日付連続性
を検証しない一般的な設計欠陥が根本原因と判明。RCATでは標準タグの空白
（継続/非継続分割開示と決算期変更が重なった約11ヶ月間）により、2023年
7〜10月・10月〜2024年1月の四半期が`ttm_end=2025-03-31`・`2026-03-31`の
両方に重複使用され、現在のfcf_5yr_avg（-40,185,008.5）・fcf_2yr_avg
（-50,540,837.0）が正しい値（試算：約-53,985,212・約-78,141,244）より
34〜55%過小評価と確定。IVへの影響は現時点でΔIV=$0（revenue floor＋EPS
ベース推定オーバーライドが吸収。将来業績改善時に顕在化しうる潜在リスクの
留保付き）。他銘柄（HON/AVAV/TER）への現時点の実害なしと確認。根本原因
（ticker非依存の一般的欠陥）を[[TTM-CALC-QUARTER-CONTIGUITY-
UNCHECKED-1]]として新規登録（優先度：中〜高）。
これにより次セッションでの着手順序を更新する:
① [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高・新規。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   まず105銘柄横断スキャンから着手）
② [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
③ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：
   高→中。現時点のIV実害はゼロ、恒久対応は①側で行う）
④ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑤ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：高→低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される。単独での緊急対応は不要）
⑥ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑦ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑧ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑨ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑩ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑪ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、fetcher.py側の重複ロジックのコード整理は
   将来のcommon/sec_data統合フェーズ1到達時に検討）

追記（2026-08-02 セッション終了処理、優先度順に並び順を最終整理）:
本セッション（RCAT-FCF-5YR-AVG-ACTUAL-3YR-1パターンB実装前シミュレーション
→RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1根本原因調査、いずれも
読み取り専用の調査・BACKLOG登録のみ、実装なし）の結果を反映し、
**次セッションでの着手順序（2026-08-02時点、最終版）**を確定する:
① [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
② [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は①側で行う）
③ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
④ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑤ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑥ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑦ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑧ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑨ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑩ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑪ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 common/sec_data/抽出アーキテクチャの俯瞰的脆弱性分析
完了）:
本セッションで発見した5バグが共通の設計的欠陥（候補プールから新しさ
基準のみで値を確定し、他フィールド・他期間・会計恒等式と照合しない）に
帰着すると判明。105銘柄への機械的予備スキャンでTA≠TL+SE違反156件
（50銘柄）・GP≠Revenue−COGS違反43件（9銘柄、GOOGL(2012/2013)は新規
発見）・OI>GP違反22件（LMT単独、新規発見）・NI≠EPS×Shares違反67件
（31銘柄、COHRに単位スケールバグの疑い）を確認（詳細調査は未実施、件数
把握のみ）。[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]・
[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]を優先度：高で新規登録。
これにより次セッションでの着手順序を更新する:
① [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高・新規。
   予備スキャンで見つかった4種の違反〈TA≠TL+SE 156件・GP≠Revenue−COGS
   43件・OI>GP 22件・NI≠EPS×Shares 67件〉の分類調査〈bug/genuine差/
   対応不要〉が未着手）
② [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]（優先度：高・新規。
   横断的な会計恒等式検証レイヤーの新設提案。①の分類調査結果を踏まえて
   から実装に進むのが望ましい）
③ [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
④ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は③側で行う）
⑤ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑧ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑨ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑩ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑪ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑫ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑬ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]の
TA=TL+SE違反156件・分類調査完了）:
持続性区分（単年度28銘柄・2年度5銘柄・3年度以上17銘柄）を確定。8銘柄の
サンプル確認で6銘柄（FCX/BROS/RKLB/GTLB/COHR/ONDS）が①genuine（NCI・
一時的持分の未捕捉、設計スコープ外）と確定し、156件の過半数が①に該当する
見込みと判明。HEI・LRCXの2銘柄はNCI等を含めても解消しない未特定の不整合
（同一filing・同一accn内での恒等式不成立）と判明し
[[HEI-LRCX-TA-TLSE-UNEXPLAINED-RESIDUAL-1]]として新規登録（優先度：
中〜高）。恒等式検証の対応方針を「TA==TL+SE+NCI+一時的持分」の拡張形で
確定（許容誤差を広げるだけの対応はHEI・LRCX型の真の異常を隠蔽するため
不採用）。GP≠Revenue−COGS・OI>GP・NI≠EPS×Shares の3種の分類調査は未着手。
これにより次セッションでの着手順序を更新する:
① [[HEI-LRCX-TA-TLSE-UNEXPLAINED-RESIDUAL-1]]（優先度：中〜高・新規。
   NCI等を含めても解消しない同一filing内の恒等式不成立、原因未特定）
② [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]（優先度：高。
   横断的な会計恒等式検証レイヤーの新設提案。TA=TL+SE違反の分類調査結果
   〈①の設計方針〉を踏まえて実装可能な段階）
③ [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE違反の分類調査は完了、残る3種〈GP≠Revenue−COGS 43件・
   OI>GP 22件・NI≠EPS×Shares 67件〉の分類調査が未着手）
④ [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
⑤ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は④側で行う）
⑥ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑦ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[HEI-LRCX-TA-TLSE-UNEXPLAINED-RESIDUAL-1]]根本原因調査
完了）:
①の判定は誤りと判明。対象accn・end_dateの全XBRLタグを機械的に網羅する
手法で再調査した結果、HEI・LRCXともNCI・一時的持分タグ（前回見落とし
分）を含めればTA=TL+SEが完全一致することを確認。「誤登録・訂正のうえ
クローズ（原因は①genuine、探索範囲不足による誤判定だった）」として
BACKLOG_DONE.mdへ移動。追加でTSLA・XOMもサンプル確認し完全一致を確認、
累計10銘柄が例外なく①genuineに分類されたことで、TA=TL+SE違反156件は
ほぼ全件が①genuineへ収束する見込みが高いと判明（詳細は
[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]参照）。
これにより次セッションでの着手順序を更新する:
① [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]（優先度：高。
   横断的な会計恒等式検証レイヤーの新設提案。TA=TL+SE違反はほぼ全件
   ①genuineへ収束する見込みが確認され、「TA==TL+SE+NCI+一時的持分」の
   拡張形での実装可否判断が可能な段階）
② [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE違反の分類調査は完了、残る3種〈GP≠Revenue−COGS 43件・
   OI>GP 22件・NI≠EPS×Shares 67件〉の分類調査が未着手）
③ [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
④ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は③側で行う）
⑤ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑧ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑨ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑩ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑪ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑫ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑬ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]実装前
シミュレーション完了）:
無条件でNCI・一時的持分を加算する設計は、既存の正しい1,085件のうち33件
（VZ最大-$56.6B・WMT・KO・AVGO・LLY・AMD・ASTS・BROS・CAKE）で新規誤検知
を生む重大な危険があると実証。「TA=TL+SEが不一致の場合のみ拡張形を試す
OR条件フォールバック方式」・許可リスト方式のタグ選定に設計を確定し、
156件中133件（85.3%）が解消見込みと判明。残る23件を
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]として新規登録（優先度：中）。
これにより次セッションでの着手順序を更新する:
① [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]（優先度：高。設計
   確定済み、実装に着手可能な段階。OR条件フォールバック方式・許可リスト
   方式のタグ選定・検知専用ログ・CHECK-29実装方法まで確定済み）
② [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE違反の分類調査は完了、残る3種〈GP≠Revenue−COGS 43件・
   OI>GP 22件・NI≠EPS×Shares 67件〉の分類調査が未着手）
③ [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
④ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は③側で行う）
⑤ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑧ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑨ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中・新規。着手条件:
   ①CHECK29本体の実装後）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]実装
完了）:
会計恒等式TA=TL+SE(+NCI+一時的持分)検証をOR条件フォールバック方式・
許可リスト方式のタグ選定でparser.py（`_check_bs_identity_violations()`・
`bs_identity_violations_log.json`新設）・report_consistency_check.py
（CHECK-29/WARN-29）に実装（機能コミット`bd91000f0`）。全105銘柄で
オフライン再パースし156件中133件が拡張形で解消・23件が未解消となる
ことを事前シミュレーションと完全一致で確認。既存1,085件（正常ケース）
への新規誤検知なし（VZ/WMT/KO/AVGO/LLY/AMD/ASTS/BROS/CAKE個別確認済み）、
annual_YYYY.json等の既存データ値は無変更、pytest 497 passed/2 known
failed、WARN 70→83件（純増13件、全てWARN-29）を確認。同エントリを
「実装完了」としてBACKLOG_DONE.mdへ移動し、
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（着手条件充足、実測23件を
WARN-29で確認）を更新、[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-
MISSING-1]]にTA=TL+SE分の対応完了を反映（残る3種の分類調査が未着手の
ため本体はクローズせず存置）。
これにより次セッションでの着手順序を更新する:
① [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE分は対応完了、残る3種〈GP≠Revenue−COGS 43件・OI>GP 22件・
   NI≠EPS×Shares 67件〉の分類調査が未着手）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
④ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑤ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。着手条件充足済み。
   COHR・ONDS等の個別調査から着手可能）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑧ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑨ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑩ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑪ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑫ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑬ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]個別調査完了
〈COHR・HEI・ONDS優先〉）:
3件とも①genuineと確定（②タグ選定バグに分類されるものはなし）。
COHR(2022/2023)はCHECK29の「本人データ限定」照合という設計方針そのもの
が原因で検知不可能な構造的限界と判明し
[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]として別スコープで新規
登録（優先度：中）。HEI(2009-2013)はTemporaryEquityRedemptionValueを
CarryingAmount系タグ不在時のフォールバックとして許可リストに追加すれば
対応可能と判明。ONDS(2023)はCHECK29自体のSUPERSEDESルール不備
（RedeemableNoncontrollingInterestEquityCarryingAmount存在時に
...PreferredCarryingAmountを除外するルールの欠如、自己申告）と判明、
既存ルールと同型の拡張で対応可能。残る20件
（PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW）は未着手のまま。
これにより次セッションでの着手順序を更新する:
① [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE分は対応完了、残る3種〈GP≠Revenue−COGS 43件・OI>GP 22件・
   NI≠EPS×Shares 67件〉の分類調査が未着手）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
④ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑤ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。COHR・HEI・
   ONDS（8件）は原因確定済み・許可リスト拡張の実装待ち。残る15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉は個別調査未着手）
⑥ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中・新規。
   CHECK29の本人データ限定照合の設計方針拡張検討、該当は現時点でCOHR
   2件のみ）
⑦ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]のHEI・ONDS型
実装完了）:
CHECK29の許可リストに`TemporaryEquityRedemptionValue`（CarryingAmount系
タグ不在時のフォールバック限定）・`RedeemableNoncontrollingInterest
EquityCarryingAmount`のSUPERSEDESルールを追加（機能コミット
`a910afef2`）。全105銘柄で再検証し156件中133件→139件が解消（HEI×5・
ONDS×1）、副次的にFCX(2013)も改善。他99銘柄・既存133件・COHR型2件・
残り15件のresolved状態は維持を確認。WARN 83→81件（-2）。
これにより次セッションでの着手順序を更新する:
① [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE分は対応完了、残る3種〈GP≠Revenue−COGS 43件・OI>GP 22件・
   NI≠EPS×Shares 67件〉の分類調査が未着手）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
④ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑤ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   本人データ限定照合の設計方針拡張検討、該当は現時点でCOHR2件のみ）
⑥ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残る15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは⑤で別扱い）
⑦ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）

追記（2026-08-02 セッション終了処理、優先度順に並び順を最終整理）:
本セッション後半（[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]
実装〈会計恒等式TA=TL+SE検証レイヤー新設、機能コミット`bd91000f0`〉→
HEI・ONDS型許可リスト拡張〈機能コミット`a910afef2`〉、いずれも全105銘柄
検証・pytest/WARN数確認済み）の結果を反映し、
**次セッションでの着手順序（2026-08-02時点、最終版）**を確定する:
① [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]（優先度：高。
   TA=TL+SE以外の残る3種の分類調査が未着手: GP≠Revenue−COGS新規2件・
   OI>GP〈LMT〉・NI≠EPS×Shares〈COHR単位スケール疑い〉）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
④ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは③で別扱い）
⑤ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑮ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 [[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]の
残る3種の分類調査が完了し同エントリをクローズしたことを反映し、
次セッションでの着手順序を更新する:
**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]（優先度：中〜高。GOOGL
   (2012/2013)のgross_profitがfact_overrides.json適用順序バグで誤り、
   対応方針未定・他フィールド・他銘柄への波及有無も未調査）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
④ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
⑤ [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（優先度：中。COHR自身の
   FY2011 10-Kのshares_diluted単位スケール申告誤り、汎用の桁違い
   検知チェック新設も検討。105銘柄横断スキャン未着手）
⑥ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは④で別扱い）
⑦ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
⑧ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑨ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑩ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑪ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑫ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑬ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑭ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑮ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑯ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 [[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]実装完了を反映し、
次セッションでの着手順序を更新する）:
**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
② [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
③ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
④ [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（優先度：中。COHR自身の
   FY2011 10-Kのshares_diluted単位スケール申告誤り、汎用の桁違い
   検知チェック新設も検討。105銘柄横断スキャン未着手）
⑤ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは③で別扱い）
⑥ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は①側で行う）
⑦ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑮ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]の対応方針確定・
[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]・[[XBRL-UNIT-SCALE-MISMATCH-
DETECTION-1]]新規登録を反映し、次セッションでの着手順序を更新する）:
**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
② [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
③ [[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]（優先度：中〜高。本人データ
   不在時に複数比較年度再掲が競合すると最も古いfilingが勝つ未文書化
   tie-break欠陥、COHR(2010)で実証。105銘柄全体での該当範囲・実装前
   全母集団シミュレーションが未着手）
④ [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（優先度：中。対応方針確定済み
   〈fact_overrides.json個別上書き、値も確定〉、実装のみ残存）
⑤ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
⑥ [[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]（優先度：中。同一タグ・同一
   期間の値が複数filing間で10のべき乗単位で乖離する場合の汎用検知チェック
   新設提案、105銘柄試験適用で18銘柄・126件を検出済み・個別トリアージ未着手）
⑦ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは⑤で別扱い）
⑧ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は①側で行う）
⑨ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑩ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑪ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑫ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑬ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑭ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑮ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑯ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑰ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 [[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]の全母集団
シミュレーション結果を反映し、次セッションでの着手順序を更新する。
tie-break条件の広範な見直しは不採用と確定・[[XBRL-UNIT-SCALE-
MISMATCH-DETECTION-1]]へガード条件付き介入として統合したため、
③の位置から除去し繰り上げる）:
**次セッションでの着手順序（2026-08-02時点、最終版）**:
① [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
② [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
③ [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（優先度：中。対応方針確定済み
   〈fact_overrides.json個別上書き、値も確定〉、実装のみ残存）
④ [[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]（優先度：中。実装方式確定済み
   〈同符号かつ比が10のべき乗値のガード条件でtie-break新filing優先へ
   切り替え、対象は当面COHR2件〉。実装前に(a)既存の恒等式ベース安全網
   との相互作用再検証、(b)ガード適用後の全母集団再シミュレーションが
   必須）
⑤ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
⑥ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは⑤で別扱い）
⑦ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は①側で行う）
⑧ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑨ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑩ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑪ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑫ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑬ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑭ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑮ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑯ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 セッション終了処理、次セッションでの着手順序を最終整理）:
[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（fact_overrides.json個別対応）
と[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]（tie-break恒久対応）は
対象・実装タイミングが密結合のため①に統合表示する。
**次セッションでの着手順序（2026-08-02時点、セッション終了時最終版）**:
① [[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]（優先度：中。実装前最終確認
   完了・fact_overrides.json個別上書き〈2009-2011年度、値も確定済み〉の
   実装のみ残存。[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]のtie-break
   変更部分は、実装しても2010年度1件しか解決せずfact_overrides側で
   重複解決される・現時点で他に該当実ケースがゼロと確定したため、
   当面見送り〈将来の予防的対応として保留〉）
② [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]（優先度：中〜高。
   calc_ttm_series()の日付連続性チェック欠如、ticker非依存の一般的欠陥。
   105銘柄横断スキャンが未着手）
③ [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]（優先度：中。CHECK29の
   own-accn限定照合という設計方針そのものの緩和検討、該当は現時点で
   COHR2件のみ）
④ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り15件
   〈PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW〉が個別調査未着手。
   HEI・ONDSは実装完了・COHRは③で別扱い）
⑤ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   現時点のIV実害はゼロ、恒久対応は②側で行う）
⑥ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑦ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑧ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑨ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑩ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑪ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑫ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑬ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑭ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑮ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

追記（2026-08-02 セッション終了処理、次セッションでの着手順序を最終整理）:
**次セッションでの着手順序（2026-08-03時点、最終版）**:
① [[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]（優先度：中。layer3_builder.pyと
   parser.pyが同期しない構造的脆弱性は残存するが、既知7件の修正への
   現在進行形の実害はゼロと確定済み）
~~② [[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]~~ ✅ 2026-08-03完了
   （2段階ガード〈own-accnのみで厳密一致する場合はフォールバック自体を
   スキップするベースゲート＋重複値ガード〉を実装。COHR(2022/2023)・
   CRWV(2024)・VRT(2018)の4件を解消、実装過程で発見した回帰5件
   〈SOUN2021・PM2010/2011・TSLA2020/2021・HEI2014・FCX2015〉は
   ガードにより再発防止済みで検証済み。詳細はBACKLOG_DONE.md参照）
~~② [[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-MISSELECT-1]]~~ ✅ 2026-08-30完了
   （CRM型・VRT型を別々に修正、105銘柄シミュレーションで副次発見の
   AVAV(2020, rpo)も解消。詳細はBACKLOG_DONE.md参照）
③ [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]（優先度：中。残り13件の
   個別調査完了・①genuine2件〈BKNG2011/2012〉・②許可リスト拡張可能
   2件〈ASTS2020・RDW2020〉・③要さらなる確認7件〈PLTR/CART×3/V/CELH/
   ASTS2019〉に分類済み。CRM/VRT(2017)は②〈PARSER-STOCKHOLDERS-
   EQUITY-CROSS-YEAR-MISSELECT-1〉へ分離。次のアクションは②の許可
   リスト拡張実装、または③の個別方針確定）
④ [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]（優先度：中。
   [[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]実装完了によりRCAT分の
   根本原因は解消済みの可能性が高いが、本エントリ自体のクローズ判断は
   別途確認が必要なため未着手のまま残置）
⑤ [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]（優先度：中。
   24銘柄分は実害なし・RCAT分〈パターンB〉も年次パーサーのみでは
   IVへの実効果なしと判明）
⑥ [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]（優先度：中〜高。残存: 案a
   〈候補タグ拡張再設計〉・案c〈2タグ合算再設計〉・CRM/JNJ/MRVL/ONDS型の
   未解決分）
⑦ [[LITE-COGS-DA-TAG-UNMERGED-1]]（優先度：低〜中）
⑧ [[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]（優先度：低〜中）
⑨ [[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]（優先度：低。着手条件:
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]のRCAT分実装と
   同時に副次的効果として解消される見込み）
⑩ [[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]（優先度：低）
⑪ [[ELF-ROE10YR-RECALC-PENDING-1]]（優先度：中。TANUKI VALUATION定期更新
   で自然解消見込み）
⑫ [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]（優先度：
   低〜中）
⑬ [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]（優先度：低。
   クローズ済み〈実害解消済み〉、デッドコード整理は将来検討）
⑭ [[BS-IDENTITY-LOG-NONDETERMINISTIC-KEY-ORDER-1]]（優先度：低。
   bs_identity_violations_log.jsonのキー順序非決定性、実害なし）

**次セッションでの着手順序（2026-08-05時点、最終版）**:
① [[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]（優先度：高。Stage 1
   〈taxonomy属性①〜⑧非該当26銘柄・372エントリ〉は実装完了・push済み
   〈機能コミット`7c15b2a75`、詳細はBACKLOG_DONE.md参照〉。次はStage 2
   〈属性該当58銘柄のうちBACKLOG_DONE.mdで解消済み確認済みの年度、
   `fixed_by: manual_verification`で登録〉の対象リスト生成に着手する）
② 以下、2026-08-03時点リストから変更なし（上記①〜⑭を参照）:
   [[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]・[[PARSER-STOCKHOLDERS-EQUITY-
   CROSS-YEAR-MISSELECT-1]]・[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]・
   [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]・
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]・
   [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・
   [[LITE-COGS-DA-TAG-UNMERGED-1]]・[[STONKS-SILO-FP-LABEL-PERIOD-
   VALIDATION-1]]・[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]・[[HON-GROSSPROFIT-
   2009-RESIDUAL-DISCREPANCY-1]]・[[ELF-ROE10YR-RECALC-PENDING-1]]・
   [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]・
   [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]・[[BS-IDENTITY-
   LOG-NONDETERMINISTIC-KEY-ORDER-1]]

**次セッションでの着手順序（2026-08-06時点、最終版）**:
上記①[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]はStage 2〜3b（Stage
2・Stage 3準備・Stage 3a・RDW/ASTS BS恒等式修正・Stage 3bまで全て
実装完了、詳細はBACKLOG_DONE.md「2026-08-05（完了）」参照）につき
本リストから除外。Layer3統一方針の確定（2026-08-06投資調査）を受け、
以下を最優先とする:
~~1. `SEC_EDGAR_LAYER_DESIGN.md`フェーズD Step1: アクセサのラッパー化~~
   ✅ 2026-08-06完了（`layer3_builder.py::get_quarterly_series()`/
   `get_latest_quarterly()`を新設。`get_field_entries()`をそのまま
   呼ぶ薄いラッパー、シグネチャは`(store, field_name)`で既存
   `get_field_entries()`に統一。10フィールドのPascalCase→snake_case
   対応表を確定〈Revenue→revenue・OperatingIncome→operating_income・
   GrossProfit→gross_profit・RD→research_and_development・
   NetIncome→net_income・OCF→operating_cash_flow・
   CapEx→capital_expenditure・SM→selling_and_marketing・
   SBC→stock_based_compensation・SharesDiluted→shares_diluted〉。
   `get_lt_debt_from_normalized()`相当のLayer3版は見送り（BUG-
   NETDEBT-3のdata/annual側フォールバックであり、フェーズD Step2で
   TANUKI VALUATION本体を切り替える際に改めて要否判断する）。実データ
   （AAPL/CPRT/PEP/RCAT/CEG）でnormalized/経由の値と突合、AAPLは
   10/10フィールド完全一致・他4銘柄もselling_and_marketing以外は
   完全一致（乖離2件はいずれも既知課題`[[SCHEMA-NORMALIZED-ISSUES-1]]`
   ②・`[[LAYER3-GA-STANDALONE-TAG-UNMAPPED-1]]`由来と特定、新規bugでは
   ない）。既存消費者は無変更、pytest 505 passed/2 known failed（既知の
   `[[TEST-STALE-IV-1]]`のみ、新規8件追加分すべてpass）。詳細は
   BACKLOG_DONE.md参照
~~2. フェーズD Step2-1: TANUKI VALUATION本体切替（reader.py・
   pipeline.py）~~ ✅ 2026-08-06完了（事前バグ修正2件
   〈`[[LAYER3-CONFIG-RD-TAG-PRIORITY-1]]`・`[[LAYER3-ANNUAL-
   MISCLASSIFICATION-BBAI-1]]`〉→pipeline.py 6箇所をget_field_entries()
   経由に切替→100銘柄全数回帰確認、の順で実施。`get_lt_debt_v2`
   （`get_long_term_debt_latest()`）新規実装、Layer3優先方式を採用
   （RCAT/SPIR/CPRTのSEC EDGAR照合結果に基づく）。全数回帰で
   `roic_wacc_ratio`/`moat_roic`が4銘柄（COHR/LLY/JNJ/KLAC）で値→
   Noneに変化したが、SM/SGA概念混同問題の既知の帰結と特定し、
   ユーザー判断で現状維持を採用（`[[LAYER3-ROIC-WACC-NONE-
   4TICKERS-1]]`参照）。pytest 505 passed/2 known failed（既知）、
   report_consistency_check.py NG=0・WARN=78件（既存と不変）。詳細は
   BACKLOG_DONE.md参照
3. **次はフェーズD Step2-2**: STONKS SILO切替
   （financial_trend_calculator.py・fetcher.py・analyzer.py）
4. フェーズD Step2-3: TANUKI TAIL切替
   （quarterly_review_generator.py・tail_dcf_bridge.py）
5. フェーズD Step2-4: HypeCore切替
6. フェーズD Step2-5: stock.htmlフロントエンド＋診断・補助スクリプト
   7件切替
7. フェーズE: `normalized/`廃止
8. （本線外・優先度中）[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]対応
9. （本線外・優先度低）[[ONDS-LOAR-SHARES-SCALE-SUSPECT-1]]・
   [[RCAT-2016Q3-ORPHANED-QUARTERLY-FILE-1]]・
   ~~[[PARSER-MERGED-TAG-MIXING-RISK-1]]~~（2026-09-25クローズ、後続は
   [[PARSER-MERGED-PARTIAL-CONCEPT-TAG-1]]）・[[LAYER3-ANNUAL-
   MISCLASSIFICATION-NOW-RMBS-1]]・[[LAYER3-ANNUAL-MISCLASSIFICATION-
   MINOR-5TICKERS-1]]・[[LAYER3-SNPS-STALE-TAG-PRIORITY-1]]・
   ~~[[LAYER3-MOAT-ROIC-4TICKERS-NONE-1]]~~（2026-09-24陳腐化クローズ。
   4銘柄とも年次operating_incomeが存在しroic.pyは年次OIを優先するため
   TTM推定フォールバックは発火しておらず、ROIC-WACC比率・Moat Scoreは
   実測値で算出済み。BACKLOG_DONE.md「2026-09-24（完了）」参照）
10. 以下、2026-08-03時点リストから変更なし（上記の旧①〜⑭のうち
   Stage系を除く未完了分）: [[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]・
   [[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-MISSELECT-1]]・
   [[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]・
   [[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]・
   [[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]・
   [[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・
   [[LITE-COGS-DA-TAG-UNMERGED-1]]・[[STONKS-SILO-FP-LABEL-PERIOD-
   VALIDATION-1]]・[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]・[[HON-GROSSPROFIT-
   2009-RESIDUAL-DISCREPANCY-1]]・[[ELF-ROE10YR-RECALC-PENDING-1]]・
   [[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]・
   [[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]・[[BS-IDENTITY-
   LOG-NONDETERMINISTIC-KEY-ORDER-1]]

---

## セッション終了時ブラッシュアップ（2026-07-19）

**2026-07-18の完了内容**: [[ARCH-DATA-1]]残課題④・[[FYE-CHANGE-BOUNDARY-
COLLISION-BLIND-1]]新規登録・[[FY52WEEK-BS-NULL-SILENT-1]]Phase A完了・
WARN-23全10銘柄検証・[[TTM-STOCK-FIELDS-DEAD-1]]完了・
[[TRUST-SUMMARY-EPIC-1]]棚卸し再検証・[[FCF-ESTIMATE-SKIP-STABLE-1]]完了・
[[FCF-CONVRATE②]]可視化実装完了・[[SKIP-RISK-EVENTS-WIPE-1]]新規登録
（詳細はBACKLOG_DONE.md該当エントリ参照）。

**2026-07-19の完了内容**:
- [[FY52WEEK-BS-NULL-SILENT-1]] Phase B Stage1完了（BS4フィールド
  〈short_term_investments/long_term_debt/short_term_debt/rpo〉の
  absent銘柄179件を一次情報〈SEC EDGAR 10-K原本〉で個別確認し、①候補
  タグ欠落・②生涯フェードアウト・③真の構造的ゼロの3類型に分解。
  安全に解消できる57件（41銘柄）を`parser.py`のXBRL_MAPPINGへ標準タグ
  追加。BACKLOG_DONE.mdへ記録済み〈本体エントリはStage2/3が残るため
  BACKLOG.mdに残置〉。残るStage2/3を[[FY52WEEK-BS-STI-OVERRIDE-
  DESIGN-1]]・[[FY52WEEK-BS-FADEOUT-FALLBACK-1]]として新規登録
- [[GROWTH-SANITY-CLASS-SYNC-1]]完了（MOのfloor〈15%〉問題を解消。
  `growth_sanity.py::TICKER_INDUSTRY_OVERRIDES`にMO: "Tobacco"追加＋
  floor到達中かつindustry_g単独1件候補の場合のみ閾値を2件→1件へ緩和
  する限定的な条件緩和〈案B'〉を実装。事前に全37銘柄でシミュレーション
  し、LOARへの副作用がないことを確認してから実装〈この手法をCHAT_RULES.md
  「候補修正の全母集団シミュレーション」として明文化〉。MO以外への影響
  ゼロを全100銘柄比較で確認。BACKLOG_DONE.mdへ全文移動済み）。残る論点
  5件を新規登録: [[GROWTH-VERDICT-SEQUENCING-BUG-1]]・
  [[WST-SECTOR-MISCLASSIFICATION-1]]・[[JNJ-XOM-PM-FLOOR-RISK-1]]・
  [[GROWTH-STRUCTURAL-MISMATCH-CANDIDATES-1]]・
  [[JOBY-STATIC-GROWTH-HARDCODE-1]]
- [[GROWTH-VERDICT-SEQUENCING-BUG-1]]完了（growth_sanityのverdict/
  warnings・TANUKI SCOREのGROWTH_PREMIUM判定が、DCF再計算前の初期計算値
  を検証し続けるシーケンシングバグを根本修正。再計算〈条件付き発火〉
  成功後に`check_growth_sanity()`を採用値`recommended_g`で再実行し
  `verdict`/`warnings`/`signals`/`phase1_growth`/`floor_hit`を更新する
  方式で実装。全母集団シミュレーションで事前確認してから61銘柄を実データ
  再生成し、改善17件〈VZ: AGGRESSIVE→PLAUSIBLE含む〉・悪化3件
  〈ALAB/IONQ/RCAT、PLAUSIBLE→REVIEW。ハイパーグロース×成熟業種平均の
  構造的ミスマッチの正しい表面化と個別調査で確認済み・想定内〉・
  変化なし8件〈ASTS/BKNG/BROS/ELF/KULR/LLY/TER/XOM〉という結果を得た。
  TANUKI SCOREはCONのみGROWTH_PREMIUM→TRIMへ是正。
  `report_consistency_check.py` NG=0・pytest 377 passed（既知の
  MSFT/NVDA 2件除く）を確認。悪化3銘柄の個別調査で判明した副次発見
  〈RCATのsector誤分類、Electronics_General設定だがyfinance実態は
  Aerospace & Defense〉を[[RCAT-SECTOR-MISCLASSIFICATION-1]]として
  新規登録。BACKLOG_DONE.mdへ全文移動済み）
- [[ANOMALY-PATTERN-CATALOG-1]]新規登録（型A「候補集合＋freshness
  収束型」を確定〈実例: KLAC/TER/V/SOFI〉、型B「非分類BS・近似値
  許容型」は予約のみで実例なし。REGISTER-FLOW-REDESIGN-1・
  PREFLIGHT-CHECK-1と統合的に設計する方針。CLAUDE_CODE_START.md
  Step 0.5付近に実装までの暫定注意書きも追加）
- [[NVDA-STI-TAG-UNIDENTIFIED-1]]個別調査完了（$12.4B差額の正体は
  FY2026〈2026-01-25期〉に新規上場した投資先の株式評価額。従来型A
  〈ticker_restrictions単一タグ適用〉で解決できると見込んでいたが、
  債券タグ＋株式タグを合算しても実額と0.9%乖離し、かつ株式タグは
  当該10-K本体では未申告〈後続10-Qの比較開示でのみ登場〉と判明。
  型Aにも型Bにも該当しない新パターン「型C: 資産クラス変化・
  当年度未タグ化型」として整理したが、対応方針〈①近似値許容
  ②翌年度10-K待ち③当面None許容〉は未確定のまま次回持ち越し）
- [[BS-FIELD-NONE-TRANSITION-DETECT-1]]新規登録（NVDA調査の過程で、
  XBRLタグ申告停止による完全欠損を検知する仕組みがBS項目に一切
  存在せず、実例6件〈SOFI-DATA-1・AVGO型14銘柄・LLY-CAPEX-STALE-1・
  CASH-TAG-MISSING-1〈未解決〉・KLAC/TER/V・NVDA〉すべてが偶然発見
  だったと判明。「前年有値→当年None」遷移を検知するWARN-26案として
  登録。[[ANOMALY-PATTERN-CATALOG-1]]の予防側・[[FY52WEEK-BS-NULL-
  SILENT-1]] Phase B/Cと補完関係）

次セッションの筆頭候補（優先順・各項目の優先度欄を確認の上で確定）：
~~① [[GROWTH-VERDICT-SEQUENCING-BUG-1]]~~ ✅ 2026-07-19完了。
   growth_sanityのverdict/warnings・TANUKI SCORE判定を採用値ベースに
   根本修正、61銘柄再生成（改善17件・悪化3件・変化なし8件）。
   詳細はBACKLOG_DONE.md参照
~~① [[FY52WEEK-BS-STI-OVERRIDE-DESIGN-1]]~~ ✅ 2026-07-19完了
   （KLAC/TER/V/SOFIの4銘柄）。NVDAのみ[[NVDA-STI-TAG-UNIDENTIFIED-1]]
   として分離継続。詳細はBACKLOG_DONE.md参照
~~① [[NVDA-STI-TAG-UNIDENTIFIED-1]]~~ ✅ 2026-07-19完了（`cross_filing_tags`
   機構を新設し実装。$12.4B差額の正体〈FY2026新規上場投資先の株式評価額〉
   を、候補タグ合算の近似値〈実額比残差+0.9%〉で解消）。詳細は
   BACKLOG_DONE.md参照
~~② [[BS-FIELD-NONE-TRANSITION-DETECT-1]]~~ ✅ 2026-07-19完了
   （`report_consistency_check.py`へWARN-26新設、既知8件を
   `warn_acknowledged.json`へ事前登録。新規3件〈LLY/SCCO/SPIR〉は
   [[BS-FIELD-NEWLY-MISSING-2026-1]]として分離登録）。詳細は
   BACKLOG_DONE.md参照
~~③ [[FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1]]~~ ✅ 2026-07-19完了
   （WARN-24新設・`fye_change_candidate_scan.py`クラスタリングツール化。
   新規2件〈LITE/WST〉は[[FYE-BOUNDARY-COLLISION-UNCONFIRMED-1]]として
   分離登録）。詳細はBACKLOG_DONE.md参照
~~④ [[SKIP-RISK-EVENTS-WIPE-1]]~~ ✅ 2026-07-19完了（`_pre_existing_risk_events`
   スナップショットパターンで解消、単一コミット）。詳細はBACKLOG_DONE.md参照
~~⑤ [[WST-SECTOR-MISCLASSIFICATION-1]]~~・~~⑥ [[RCAT-SECTOR-MISCLASSIFICATION-1]]~~
   ✅ 2026-07-19完了（2件一括対応、`beta_config.json`のsector値修正のみ）。
   詳細はBACKLOG_DONE.md参照
~~⑦ [[FY52WEEK-BS-FADEOUT-FALLBACK-1]]~~ ✅ 2026-07-19完了（22銘柄）。
   除外3件（CSGP/KULR/RCAT）は[[BS-FIELD-FADEOUT-NONZERO-LAST-VALUE-1]]
   として分離継続。詳細はBACKLOG_DONE.md参照
~~⑧ [[SPLIT-REALTIME-GAP-1]]~~ ✅ 2026-07-20完了（NVDA+新規発見AVGO/CPRT/
   WMT/LRCX/CELH/TSLA〈8銘柄〉・KLAC事前登録、RCAT除外）。詳細はBACKLOG_DONE.md参照
~~⑨ [[GROWTH-STRUCTURAL-MISMATCH-CANDIDATES-1]]~~ ✅ 2026-07-20完了
   （HON: segment_config.json修正でAGGRESSIVE→PLAUSIBLE。残る14銘柄は
   FCF-CONVRATE②型の可視化注記を実装）。詳細はBACKLOG_DONE.md参照
   ~~[[FY-COLLISION-LOG-NONDETERMINISTIC-1]]~~ ✅ 2026-07-20完了（対象7銘柄
   AVAV/CAKE/COHR/CRM/FCX/FICO/HON、詳細はBACKLOG_DONE.md参照）
   ~~[[MRVL-2019-2020-NULL-1]]~~ ✅ 2026-07-20完了（実害なし・構造的境界特性と
   判明。詳細はBACKLOG_DONE.md参照。副次発見はCIK-DISCONTINUITY-OLDEST-YEAR-GAP-1
   として分離登録）
   ~~[[EPS-ANALYZER-NORMALIZE-SCOPE-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md
   参照（net_income共通化過程で41銘柄規模の潜在バグを発見・是正）
   ~~[[KO-SPIR-CF-CAUSE-UNCONFIRMED-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照
   ~~[[JOBY-STATIC-GROWTH-HARDCODE-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照
   ~~[[CWAN-SNPS-MA-DISTORTION-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照
   （対応方針を生FCF平均調整から買収・統合関連加算控除へ転換、47銘柄に一般適用）
   ~~[[CIK-DISCONTINUITY-OLDEST-YEAR-GAP-1]]~~ ✅ 2026-07-20完了。詳細は
   BACKLOG_DONE.md参照（複数CIK統合実装・汎用検知ロジックの登録フロー組み込み
   まで完了）
   ~~[[FCF-EST-DIRECTION-GUARD-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md
   参照（ENTGのSELL→WATCH是正含む21銘柄のIV精度改善）
   ~~[[FCF-EST-NET-BASIS-FIX-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照
   （ma_addback計算をnet_amount基準に統一、25銘柄のIV精度改善）
   ~~[[AMZN-DIVERGENCE-HIGH-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md
   参照（原因確定・対応不要、副次発見はAMZN-CONVRATE-OVERRIDE-REVIEW-1として
   分離登録）
   ~~[[FCF-EST-NOTE-DISPLAY-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照
   ~~[[FCF-OUTLIER-PREROUNDING-LOSS-1]]~~ ✅ 2026-07-20完了。詳細はBACKLOG_DONE.md参照

**着手条件未達のため次回候補から除外**: [[JNJ-XOM-PM-FLOOR-RISK-1]]
（優先度：中だが着手条件は「候補件数が実際に2件を下回った場合」。
現時点では監視対象として登録のみ、着手不可）

---

**2026-07-23時点の申し送り（AS-IS/TO-BE設計セッション終了時）**:
本日〜翌朝（2026-07-22〜23）のセッションで、全サブシステム監査・
AS-IS/TO-BE設計・499項目の完全定義（`FIELD_DEFINITIONS.md`）・一次データ層
のAS-IS/TO-BE設計（`INPUT_DATA_AS_IS.md`/`INPUT_DATA_TOBE.md`）を実施し、
発見事象**39件を本日新規登録**した（優先度高11件・中19件・低9件、上記
「次セッションの筆頭候補」欄より上に記載の各エントリ参照）。

**次セッションで着手可能な状態にあるもの、いずれも未着手**:
- 本日登録した39件（優先度高11件を筆頭候補とする。特に
  [[NETCASH-DUAL-CALC-1]]・[[NETINCOME-DUAL-PIPELINE-1]]は`TO_BE.md`⑫⑭群
  で統一定義まで確定済みのため実装コストが低い）
- `TO_BE_FINAL_LIST.md`・`TO_BE.md`（①〜⑯群）で確定した統一定義・重複解消・
  `NAMING_CONVENTIONS.md`の命名規則は、いずれもまだ実際のソースコードに
  反映されていない。本日の作業は一貫して「実装は行っていない、定義・
  分類の記録のみ」という範囲宣言のもとで進めたため、対応の実装着手は
  本セッション終了時点で全て次回以降に持ち越しとなっている
- [[FIVE-CATEGORY-RECLASSIFY-1]]（AS-IS-437〜441・404・057/058/060の
  5分類再判定）も同様に未着手

次セッションの筆頭候補は、上記39件のうち優先度高から、実データでの
実害が確認済みかつ統一定義が既に確定している[[NETCASH-DUAL-CALC-1]]・
[[NETINCOME-DUAL-PIPELINE-1]]を推奨する（着手条件の確認は各エントリ参照）。

---

追記（2026-07-24 [[CAPEX-SIGN-UNNORMALIZED-1]]・[[RICE-TTM-CAPEX-SUM-SIGN-1]]完了）:
~~[[CAPEX-SIGN-UNNORMALIZED-1]]~~・~~[[RICE-TTM-CAPEX-SUM-SIGN-1]]~~
✅ 2026-07-24完了（normalizer.py・ttm_calculator.py・STONKS SILO
fetcher.pyの3箇所にCapEx符号正規化を実装。影響銘柄5件
〈ALAB/APGE/INTU/KULR/ONDS〉のnormalized/・ttm/・TANUKI VALUATION
出力を再生成。詳細はBACKLOG_DONE.md「2026-07-24（完了）」参照）。

この完了により、[[SECDATA-STORAGE-FRAGMENTATION-1]]（優先度：中、
common/sec_data統合フェーズ1）の着手条件「[[CAPEX-SIGN-UNNORMALIZED-1]]
の対応方針確定」が満たされ、着手可能な状態になった（同タスクの
「対応方針」「着手条件」欄に反映済み）。ただし上記[[NETCASH-DUAL-CALC-1]]・
[[NETINCOME-DUAL-PIPELINE-1]]（優先度：高）を差し置く優先度ではないため、
次セッションの筆頭候補自体は変更しない。

---

### [RCC-CONDITIONAL-WARN-SPLIT-1] rcc の WARN の合計に、条件つきで出入りするもの（IV 過大の疑い・絞った実行のときだけのキー）が混ざる
**型・処置:** 型C（検査の数え方）・登録だけ（実装は許可されていない）
**優先度:** 低
**分類:** SEC層 / `common/sec_data/report_consistency_check.py`・`scripts/inventory/inventory_layers.py`
**登録日:** 2026-12-19
**発見:** `docs/architecture/PARSER_LAYER3_STAGE4_STEP0.md` §0（12-12〜12-19 の WARN の上下 213→233 の分け方）

#### 内容
- 条件つきの WARN（株価で出入りする WARN-50 IV 過大の疑い、絞った実行のときだけ書かれる `last_partial_run_at` のような読み手の無いキー）を、合計とは別の行に分けて出す
- 種類別の件数を日ごとに保存して比べ、「同じ種類の増減」と「新しい種類が出た」を区別する
- 出力の一覧が古い間だけ出る INV-2・INV-6 は、bot の commit の直後は「一覧が古い」と明示する案もある

#### 投資判断への影響
なし

#### 規模の見込み
小

---

### [Q4-IMPLIED-BASIS-MIX-1] Q4 の逆算と TTM の基準が、APLD のような部分的な組み替えで混ざる
**型・処置:** 調査
**優先度:** 低
**分類:** SEC層（Layer3・TTM）
**登録日:** 2026-12-23
**発見:** 2026-12-23 PARSER-LAYER3 段7c-2（b1 の試算で APLD の TTM 売上が 221.1M→274.7M に動いた）
**着手条件:** 先に [[LAYER3-QUARTERLY-KNOWN-ERRORS-1]] と一緒に見る

#### 内容
APLD のように Q1・Q2 だけ組み替えられ、9か月累計・年度は組み替え前の申告で、Q4 の逆算と TTM の基準が混ざる。案: Q4 は年度−同じ基準の9か月累計（同じ基準の9か月累計が無い期は逆算せず欠けにして印）。変えると全銘柄の Q4 と TTM に効くため、試算は本番の入口から取る。

#### 規模の見込み
中

---

### [SEGMENT-GROWTH-EXTRAPOLATION-GUARD-1] セグメント成長率の規則が「買収で増えた実績」「売上の基数が極小」を外挿しないようにする（規則の側で直す）
**型・処置:** 設計（STEP 0 から）
**優先度:** 低
**分類:** TANUKI VALUATION・SEC層（Layer3）
**登録日:** 2026-12-25
**発見:** `[[SEGMENT-GROWTH-RULE-1]]` の試算（CELH の実績 +85% は Alani Nu・Rockstar の買収、AVAV の +141% は BlueHalo の買収、JOBY の +39,000% は売上の基数が極小）
**着手条件:** `[[SEGMENT-GROWTH-RULE-1]]` の公開の後

#### 内容
買収の大きさ（取得の支払額・プロフォーマの売上など XBRL で取れるもの）や売上の基数の小ささを機械的に検出し、規則の「実績の伸び」を外挿しない（買収を除いた伸び・会社の見通し・アナリストの値に寄せる、または規則の対象外にする）。**今回の3銘柄（CELH・AVAV・JOBY）を例に、検出に使えるタグが Layer3 にあるかの確認から始める**。例の追加（2026-12-25）: DASH は Deliveroo（2025-10-02 取得）の売上 347百万ドルが FY2025 に入り（10-K accn 0001792789-26-000013）、プロフォーマの伸びは +23.0%（11,984→14,743百万ドル）、買収を除くと +24.7%（実績の平均 0.2605）。規則の値は上限 0.20 に当たるので買収の影響は出ていないが、上限が外れる値の銘柄では同じ型が効く（上限が隠している例）（`PaymentsToAcquireBusinessesNetOfCashAcquired`・`BusinessAcquisitionProFormaRevenue`・`BusinessCombinationRecognizedIdentifiableAssetsAcquiredAndLiabilitiesAssumedNet` 等、`growth_sanity.GROWTH_BASE_REVENUE_FULL` の基数の判定との重なり）。台帳の個別対応は3銘柄までとし、ほかの銘柄で同じ型が出たらこの件で直す。実装は許可が出てから。

#### 規模の見込み
中

---

### [STRUCTURAL-DEFICIT-NOTE-DISPLAY-1] 構造的赤字の「参考値」の注記が report.txt にしか出ていない（一覧・個別の stock.html・SCORE 画面に出す）
**型・処置:** 実装
**優先度:** 中
**分類:** TANUKI VALUATION（画面）・TANUKI SCORE
**登録日:** 2026-12-25
**発見:** 2026-12-25 JOBY の確認（セグメントの成長率の規則 `[[SEGMENT-GROWTH-RULE-1]]` の読み合いの後）
**着手条件:** 次の依頼（実装は許可が出てから）

#### 内容
- 2026-09-17 の決定（構造的赤字は理論株価を参考値にし、注記する。`BACKLOG_DONE.md`〈FCF-CONVRATE-LOWER-DIVERGENCE-1 STEP6 決定3〉・`docs/architecture/DEFICIT_QUALITY_STEP0.md` 71行）に対し、注記は report.txt（`pipeline.py` 2095〜2110行）にしか出ていない。一覧・個別の `stock.html` には `structural_deficit` を読むコードが無く、TANUKI SCORE 画面（`docs/value-monitor/tanuki_score/index.html`）は「✗」の印と「5年・2年平均FCFとも赤字」のマウスオーバーだけで「参考値」の文言が無い。
- 対象は `is_structural_deficit` が真の銘柄（2026-12-25 時点で cash_loss 型10: APLD・ASTS・AVAV・CRWV・IONQ・JOBY・ONDS・RCAT・SOFI・SOUN、ほか capex_profit 型の AMZN・COHR・ORCL・SMCI）。例: JOBY の理論株価 5.37 は売上 8% の下限（4.27百万ドル）から出た値で、注記なしで並んでいる。
- 直す: 構造的赤字の判定（`calculator/adjustments.py`）の結果を画面が読み、一覧・個別・SCORE 画面に report.txt と同じ文言の注記を出す（文言は1か所で定義）。
- 関連: `[[UI-STORY-REDESIGN-1]]`（画面のストーリー化、完了済み）の作り直し・`[[LENDING-MODEL-STRUCTURAL-DEFICIT-MISCLASS-1]]`（SOFI の件）。

#### 規模の見込み
小〜中

---
