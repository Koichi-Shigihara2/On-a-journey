# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-12 終業。12-11 の夜の追加は恐怖の局面〈手順64〉）

- BACKLOG.md のアクティブは **26件**（`^### [` の機械カウント）。rcc NG 0・WARN 172〔12-11 の実測。M:CEG を外し、手順55b は合格・履歴へ〕、pytest 3338件通過・失敗0・skip 4（kaihatsu `133bde4dc0`、12-11）。二重の規則（CHECK-INV-3 の検出器）は **0**（12-13 の実測）。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約5〜7分。長いので分けるときは`-k`で絞る）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`
- 2026-12-12（土、文書と試算だけ。kaihatsu のコード・データ・ワークフローは変えていない）: **決まったこと**（記録は `docs/architecture/`）: ①`UI_STORY_DESIGN.md` §8＝案A（ナビ・HOMEの並べ替えと前段の結論の帯）、層は ①地合い②景気③金利④候補⑤個別⑥保有、金利は独立の画面、閲覧の記録は取らない ②`MACROPULSE_BACKTEST_STEP0.md` §11・§12＝後退（NBER）が主・窓12か月・定義Aが主、ALFRED の再試算で改定の偏りは結論を覆さない（評価できる後退は1〜3回）、STEP 1 は 成績の1行→合成スコアの成績→境目の見直し ③`EXPECTATIONS_INVESTING_STEP0.md` §7・§8＝案A（WACC・10年・三段・3つの問い）、`required_growth_rf` と「金利感応度チェック」は①で置き換え ④`TANUKI_FCF_BASE_SWING_STEP0.md` §7＝規則は変えず、FCF の基準 ±30% または `CAGR_max` の段の変化の印を参考表示に出す。**順番**: 12-13 手順63・64 → 12-14 instance-gap-ttm-reach-1 の公開（ブランチ `instance-gap-ttm-reach-1`、merge・scope の作り直し・method_change の note・FCF 基準の印〈手順67〉の merge・SEC Data Update を手で1回）→ 12-15 手順65 → EXPECTATIONS ①。BACKLOG に TANUKI-FCF-BASE-SWING-1 登録済み（アクティブ26件のまま）。APLD WARN-29/59 を片付けた（5952555f93・b8b7194173）。rcc NG 0・WARN 212、pytest 3410・skip 4（kaihatsu `8724b76d57`）。
- 2026-12-11: 公開した（kaihatsu）: ①ONDS・AVGO を保有・登録・TAIL に追加（AVGO β 1.421 は beta_fetcher の回帰〔yfinance の beta が None のとき〕）②`SEC-COVER-MULTI-CLASS-1-1`（種類株の表紙を instance からクラスごとに合計・Up-C 型 ASTS・BROS は gap を出さず理由表示。21銘柄）③`SEC-JOINT-FILING-PARENT-FACTS-1-1`（CEG の9月期を instance から取り込み。理論株価 28.06→-38.62・理論株価0以下は UNDETERMINED〔iv_nonpositive〕）。手順55b 合格・台帳 M:CEG を外した。④score_watcher は iv_nonpositive への変化を通知（`SCORE-WATCHER-IV-NONPOSITIVE-1`）。どれもワークフローの結果は試算と一致。未公開のコードの置き場所は無し
- **運用の決まり（2026-12-11）: Market Data Daily を手で動かすのは米国の引け（21:00Z ごろ。冬時間。引けの20分後の21:20Z 以降）の後だけ。** 取引時間中に動かすと、その日の足が暫定（`_provisional`・途中の値）で保存される（12-10 は手順62 で 15:30Z に動かし、全577行が途中の値になった）。起動ガードは、暫定の行を「終値がそろっている」に数えていたため、引けの後の起動 3回（20:25Z 以降）がすべて cancelled になった。ガードは暫定を数えないよう直した（`common/market_data/daily_guard.py`）。暫定の行は `python scripts/analysis/daily_intraday_rows_scan.py --out X` → `python common/market_data/fetcher.py --repair-provisional X` で確定値にできる
- **未公開のコードの置き場所**: **無し**。段4a（EPS ANALYZER の純利益を Layer3 に、`fe79423c62`）と段4b（Q4 の逆算を `q4_implied.py` の1か所に、`5d6cd6cf60`）は 12-08 に公開し、手順58・59 に合格。PARSER-LAYER3は段3（年次）以降が残る
- 2026-12-10: DUPLICATE-RULES-ZERO-EPIC-1 の規則2（残りの bs_lines・cf_lines も）・4・8・9 を片付けた。規則4（HypeCore の売上TTMを共通の TTM `ttm_by_end`・`ttm_prior_year` から読む）は ID `DUPLICATE-RULES-ZERO-EPIC-1-4` で公開し、手順60 に合格（履歴へ移した）。二重の規則は **1**（4 TTM。残りは EPS ANALYZER の `calculate_ttm`〔位置で4つ前の窓〕）。EPIC の終わりの条件は未達
- 2026-12-10（夜）: DUPLICATE-RULES-ZERO-EPIC-1 の最後の束（前年同期の `prior_year_by_end` 1か所化・EPS の TTM を共通の `ttm_windows` に・stock.html の前年同期）を ID `DUPLICATE-RULES-ZERO-EPIC-1-5`（scope 25銘柄）で公開し、手順61 に合格（履歴へ移した）。**2026-12-10 時点の検出式の二重は 0**。続きの `profitability.ttm_series`・`rotce.py` の窓も 2026-12-11 に ID `DUPLICATE-RULES-ZERO-EPIC-1-6`（scope IONQ・RCAT・SOUN）で公開し手順62 に合格（履歴へ移した）。TANUKI VALUATION の Pipeline の47分止まり（12-10 03:34 UTC）は BACKLOG の TANUKI-PIPELINE-HANG-1 に登録のみ
- 2026-12-11: 保有を始めた2銘柄を反映。portfolio.json（Moomoo に ONDS 500株・AVGO 3株）、**ONDS を登録に戻した**（UNIVERSE-REBALANCE-2026Q4-1 の削除の一覧から外した）、**AVGO を登録**（旧 CIK は 1649338→1441634 の2段。以前の 1054374 は別の会社で誤り）、TANUKI TAIL に satellite で追加（テーゼは「（仮）」。最新の10-Q を pending でキューへ。次の RSS Monitor でレビューが出る）。手順33 済（履歴へ）。CEG の9月期は SEC の遅れではなく合同提出が子会社 CIK 側に載る件（⑫・FINDINGS）。AVGO の β は yfinance が None のためセクターの既定 1.2 のまま（週次の属性の取り直しで取れたら `beta_fetcher.py AVGO`）
- 2026-12-10: 手順41・43・44・45 合格（読み取り。履歴へ移した）。POINT-IN-TIME-HISTORY-INTEGRITY-1・EARNINGS-REFLECTION-LAG-1・TANUKI-GUIDANCE-REVISION-BLIND-1 を BACKLOG_DONE.md へ移設。UNIVERSE-REBALANCE-2026Q4-1 は登録の工程が残るため BACKLOG に残す
- 2026-12-10: 手順57 合格（②の2回目・②b。履歴へ移した）。DAILY-BAR-REFRESH-1 を BACKLOG_DONE.md へ移設。台帳 `auto_refresh` 0行、12-09 の足577本に `_fetched_at`、12-08 の足は値が動いた574本だけ更新
- 2026-12-09: 手順57 ② の2回目は565行で不合格→台帳の判定を直した（前の値を取った時刻で判定・`_fetched_at`・台帳1,133行を削除）。②は12-10 にもう一度
- 2026-12-08: 手順57 の①③〜⑦ 合格（②の2回目は12-09）。段4a・段4b を公開（二重の規則 5→4）。ADP 12-03 の日足を取り直し、TECH 12-02 は Yahoo の誤データで据え置き（台帳の R、review_by 12-16）
- 2026-12-07: 手順56 合格（履歴へ移した）。段2の束（古い経路・デッドコードの削除、構成から外れた5銘柄の `daily/`・`attributes/`・`analyst_history/` の退役）を公開。手順57（DAILY-BAR-REFRESH-1）を kaihatsu へ merge・push（確認は12-08）。段4a は試算・分類（EPS-Layer3 の差75件＝a66・b4・c5）・印の直しまでブランチで済み、未公開
- 2026-12-04: DAILY-BAR-REFRESH-1 を `daily-bar-refresh-1` で実装（毎回の Market Data Daily で直近2営業日の日足を取り直す。close が1%超違う行は上書きせず印・拒んだ記録。確定から24時間より後に動いた足だけ `_corrections` に理由 `auto_refresh`）。測定の結果は `docs/architecture/DAILY_BAR_REFRESH_STEP1.md`（high・low は引けの+6hで確定、volume は+24h）。PSKY ほか5銘柄の `daily/` の残りは FINDINGS（段2の束で退役）
- 2026-11-28: 手順47〜54のうち47・48・50・52〜54は合格〔49・51は MACRO の週次待ち〕。STONKS-DEFICIT-REALITY-EPIC-1 ② を公開（`3bc782822d`、手順55）
- 2026-11-30: 手順55a 合格・55b は ⑤⑦⑫ だけ残す（記録は履歴）。ENTG の [P] を台帳に登録（TANUKI・判定への影響なし）。TER の [P]（dup_period）は未確認
- 2026-11-30: DUPLICATE-RULES-ZERO-EPIC-1 の規則7（upside のしきい値）済。`pipeline.py` の `UPSIDE_BANDS`（30/10/0/-20）が唯一の置き場で、latest.json の `upside_band`（key・label・positive）を tanuki_score・tanuki_valuation・stock.html が読むだけ。82銘柄で timing_score・コメント・4画面の表示が前後同じ〔Playwright〕、計算方法の変更の手順には当たらない。二重 6→5。rcc WARN 192→176（11-28 の文書のパス9件に注記・市場データ層と SEC 層の一覧を作り直し）
- 2026-11-29: 手順55c 合格・MARKETPULSE-REVIEW-EPIC-1 を移設（アクティブ26件）。DUPLICATE-RULES-ZERO-EPIC-1 の MACRO PULSE の分（規則10・12・13・14とデッドコード）済、二重 11→7。規則11〔景気後退リスクの点数〕は案a（Python が `05_score_history.json` を書き、画面は読むだけ。線＝今の基準で再計算した参考値・点＝当時の記録）で完了、現在のカードも Python の `current` を読む形に。二重 11→6。手順55b に⑪〔11-30 の点の確認〕を追加
- 次の作業の順と注記は `PROJECT_STATUS.md` の「次の作業」が正
- **終業の数の行数は `python tools/count_close.py` の出力だけを使う**（範囲: git の追跡の `.py` から `venv/`・`tests/`・`test_*` を除く。`tools/` は含める。定義は `PROJECT_STATUS.md`「終業の数の数え方の固定」）
- 依頼文の見出しの【Opus】【Sonnet】に合わせて `/model` で切り替える（`CHAT_RULES.md`「モデルの使い分け」。付いていない依頼はOpus）
- 報告は20行以内（結論・変わった数・判定の変化・決めてほしいこと）。詳しい表はファイルに置き、場所だけ書く（`CHAT_RULES.md`「報告の形」）
- 範囲外の発見は直さず、BACKLOGにも入れず、`FINDINGS.md` に1行で記録する（`CHAT_RULES.md`「発見の溜め方と根治の判断」・事例41）。
  GitHubのscheduleは数時間遅れることがあるため、実行の有無は `gh run list` で先に確かめる

## 毎朝の確認（作業の最初に。2026-11-29 追加）

- **System Health の最新の結果を読む**: `common/_health_history.json`（`git pull` の後。System Health が毎日書く）の `problems` を読み、**🔴・🆕・3日以上続く ⚠️ を報告する**（`severity`＝2が🔴、`new`＝true が🆕、`streak_days`＞＝3 が続いている問題。`acknowledged` は数えない）。直さずに待つ問題は `config/system_health_acknowledged.json`（[P] は `config/external_change_acknowledged.json`）に理由と期限つきで登録する。仕組みは `common/health_history.py`（台帳に無い ⚠️ が3日続くと🔴に上がる。終了コードは🔴だけ1）。

## 次回の確認手順（未済のものだけ。日時〈JST〉の順。番号は前のまま〈BACKLOGが番号を参照するため〉）

済んだ手順・日付つきの確認の記録は `docs/history/CLAUDE_CODE_START_HISTORY.md`。各項目は「日時｜期限｜確認の手順」。

63. **浅い段（S&P500）の最初の定時の実行の確認**（`[[UNIVERSE-TWO-TIER-1]]`、2026-12-11 公開。`docs/architecture/UNIVERSE_TWO_TIER_STEP0.md`）
   - 日時: 2026-12-13（日）の Market Data Weekly（13:20 UTC＝22:20 JST）の後（scheduleは遅れるので `gh run list --workflow "Market Data Weekly Update"` で先に確かめる）
   - 期限: 2026-12-14
   - 確認の手順: ① Weekly が success で、ステップ「Shallow screen」も success ② `docs/value-monitor/universe_screen/data/shallow_run.json` の `generated_at` がその日・`ok` が約456・`failed` が少数・**`deep_unchanged: true`**・`elapsed_sec` が約1,400（2,400以内）③ その bot の commit が、Weekly 本体の出力と浅い段の3ファイル（`config/universe_shallow.json`・`docs/value-monitor/universe_screen/data/` の2つ）以外の深い段の出力を変えていない ④ 一覧ページ（ナビ「浅い段（S&P500）」）が開き、欠けの理由と「判定できない」の欄が出る
   - 中型株（MDY の397銘柄）は、S&P500 で役に立つと分かってから足す（先に足さない）。結果は BACKLOG の UNIVERSE-TWO-TIER-1 に書き、履歴へ移す

64. **恐怖の局面のステップの最初の週末の実行の確認**（`[[FEAR-REGIME-CANDIDATE-SCREEN-1]]`、2026-12-11 公開。`docs/architecture/FEAR_REGIME_SCREEN_STEP0.md`）
   - 日時: 手順63 と同じ日（2026-12-13〈日〉の Weekly の後）。12-12（土）・12-13（日）の Portfolio Snapshot Update（13:30 UTC の独立cron）の後。`gh run list --workflow "Portfolio Snapshot Update"` で先に確かめる
   - 期限: 2026-12-14
   - 確認の手順: ① 12-12・12-13 の Portfolio Snapshot Update が success で、ステップ「Fear regime candidates」も success ② `docs/value-monitor/universe_screen/data/fear_regime.json` の `generated_at`・`as_of` がその日 ③ `fear_regime_log.json` の `weeks` にその週（2026-W50）の行がある（局面でなければ `judgments` は増えない）④ 週末は新しい F&G が無いので `state.date` は金曜（12-11）のまま・`state.on` は金曜までの値（12-11 の 24.1 は25以下の1日目なので false）で正しい ⑤ 浅い段の一覧の「恐怖の局面」が開く（Playwright: `python browser_checks/check_fear_regime.py`）
   - 平日の確認（局面が出た日に）: 起動は TANUKI VALUATION の完了＝Market Pulse の更新の後なので、`state.date` がその日の営業日になっていること
   - 結果は BACKLOG の FEAR-REGIME-CANDIDATE-SCREEN-1 に書く。前向きの評価（30・60・90日後の S&P500 超過）は `judgments` がたまってから

66. **種類株の表紙の株数（SEC-COVER-MULTI-CLASS-STALE-1）の本番の確認**（`[[SEC-COVER-MULTI-CLASS-STALE-1]]`、2026-12-11 公開、ID `SEC-COVER-MULTI-CLASS-1-1`・21銘柄）
   - 日時: 2026-12-13（日）の SEC Data Update の後（手順63・64 と同じ日。`gh run list --workflow SEC_Data_Update.yml` で先に確かめる）
   - 期限: 2026-12-14
   - 確認の手順: ① `config/method_change.json` の `SEC-COVER-MULTI-CLASS-1-1` の scope の21銘柄（APP・ASTS・BROS・BSY・CRWV・DDOG・DELL・FLYW・FRSH・GOOGL・GTLB・HEI・IOT・META・NET・PLTR・RBRK・S・SOUN・TASK・ZETA。名前は scope から取る）の `components.shares_cover` の日付が最新の表紙の日付で、古い表紙（SOUN 2022-03-09 など）が出ていない ② Up-C 型の ASTS・BROS は `outstanding_gap_pct` が None で、理由 `wd_covers_part_of_classes` が表示される ③ 理論株価・判定の変化が scope（21銘柄）の外に出ていない
   - 合格したら BACKLOG の SEC-COVER-MULTI-CLASS-STALE-1 を BACKLOG_DONE.md へ移し、履歴へ記録する

67. **FCF の基準・成長の上限の印の公開**（`[[TANUKI-FCF-BASE-SWING-1]]`。ブランチ `fcf-base-swing-mark-1`〈`e3e1bb8627`〉。印の一覧はブランチの `docs/architecture/TANUKI_FCF_BASE_SWING_MARKS.md`）
   - 日時: 2026-12-14（月）。instance-gap-ttm-reach-1 の公開の中で行う。順は「instance-gap-ttm-reach-1 の merge → **このブランチを merge** → SEC Data Update を手で1回」
   - 期限: 2026-12-14
   - 確認の手順: ① instance-gap-ttm-reach-1 を merge した kaihatsu にこのブランチを merge（出力の一覧 `output_inventory/tanuki_layer.*` が衝突したら `python scripts/inventory/build_output_inventory.py --layer tanuki` で作り直す）② `tools/sim` で、このブランチの有無の前後の全銘柄の変化が0（時刻を除く）③ ゲート3種 → push ④ SEC Data Update を手で動かす（印は本番の実行で付く。SMTC は12-14、IOT・DELL は12-15。履歴の再生の印を差し込む処理は作らない）⑤ 後続の TANUKI VALUATION の後、SMTC の latest.json の `fcf_swing`（FCF の基準 87M→174M の想定）と stock.html の表示を確かめる

65. **instance-gap-ttm-reach-1 の公開後、IOT・DELL の 10-Q が入る日の確認**（`INSTANCE-GAP-ANY-AGE-1`（ブランチ `instance-gap-ttm-reach-1` の BACKLOG の項目。12-14 の merge で入る）。公開は 12-14〈手順63・64 の後〉。`docs/architecture/COMPANYFACTS_GAP_AND_MULTIPLES_TTM_STEP0.md` 5・6節）
   - 日時: 2026-12-15（火）朝。IOT・DELL の 10-Q（IOT 0001628280-26-077929・DELL 0001571996-26-000054、提出 12-08）は提出から7日たつ 12-15 に instance から読まれる（SEC が先に companyfacts へ入れていれば読まない）。`gh run list --workflow "SEC Data Update"` と TANUKI VALUATION・HypeCore の実行を先に確かめる
   - 期限: 2026-12-16
   - 確認の手順: ① SEC Data Update のログに `[IOT]`・`[DELL] instance から追加: 入らない提出` が出る（出ないときは companyfacts にその accn の売上の行がある）② `common/sec_data/ttm/` の最新が IOT 2026-10-31 売上 1,972.7M・DELL 2026-10-30 売上 179,129M ③ TANUKI の latest.json が試算どおり: IOT 理論株価 ≈28.4（FCF基準 ≈225M）・DELL ≈209.5（FCF基準 7.99B・成長率 7.7%・成長の妥当性 REVIEW）・`latest_period_missing` が消える。SMTC ≈41.8・APLD は −8.0 のまま ④ HypeCore: IOT の stage 4→3 ⑤ `config/method_change.json` の INSTANCE-GAP-ANY-AGE-1 の note どおり、IOT・DELL は 12-15 に動くため scope に入れていない（🛠 の印が付かない）。Discord の判定の変化の通知に IOT・DELL が「相場の変化」として出ることを確かめ、結果を BACKLOG の INSTANCE-GAP-ANY-AGE-1 に書いて移設する
   - ⑦ IOT・DELL の latest.json に `fcf_swing` の印が付き（想定: IOT は FCF の基準 107→225M、DELL は基準 5.16B→7.99B と CAGR_max 15%→50%）、Discord の通知文に「大きな動き（参考）」が出る
   - 動かないとき: 12-15 に instance が読まれない（age が7日に届かない・SEC が既に入れた）は問題ない。理論株価が試算と違うときは、前日までの株価・新しい提出の差かを `scripts/method_change_scope.py` の前後で切り分ける

29. **定義v2の後の段階（S3・S4）の12か月の並びの評価**（`[[STAGE-V2-ROLLOUT-1]]` ②、2026-11-06 記録開始 `common/stage_v2.py`）
   - 日時: 2027-11ごろ（並行計算の記録が12か月たまった後）
   - 期限: 2027-12-31
   - 確認の手順: `docs/common/stage_v2/{T}.json`の2026-11以降の月末の`stage`ごとに、その後12か月のS&P500に対する超過リターン（中央値）を出し、S3・S4が前の段階（S1・S0・消化）より下に来るかを見る（段Cは2022-01〜でS3・S4が0付近、2024-12〜で−0.214・−0.184）。件数も並べる。切り替えの条件にはしない（決定 2026-11-06）
   - 結果は`[[STAGE-V2-ROLLOUT-1]]`の②に書き、§0でS3・S4を売りの判断に使うかの材料にする

9. **TANUKI TAILのRSS Monitorの残り**（`[[TAIL-RSS-FALSE-NEW-FILING-1]]`・`[[TAIL-RSS-SECRET-NAME-1]]`、どちらも移設済み。残りは「RSS 取得エラー」の回だけ。ほかの経路は2026-10-19・10-23に確認済み〈BACKLOG_DONE.mdの「確認」の欄〉）
   - 日時: 平日の実行（cronは08:00 UTC＝17:00 JST。scheduleは数時間遅れるため`gh run list --workflow TANUKI_TAIL_RSS_Monitor.yml`で先に確かめる）の後
   - 期限: 起きた回（10-16・10-22の実行はRSS 取得エラー0件で、この経路は通っていない）
   - 確認の手順: 「RSS 取得エラー」が出た回のログで、その銘柄に「★ 新規提出」が出ず「新規提出の判定をしない」が出ている。確かめたら、BACKLOG_DONE.mdの2件の「確認」の欄に書き足す


## 決まりへの参照（本文は `CLAUDE_CODE_PROCEDURES.md` の同名の節）

| 知りたいこと | 節 |
|---|---|
| 作業の始め方（pull・現状確認・テスト・宣言）、運用の基本、STEP 0 の運用ルール | 「毎回の作業開始時に必ず実行すること」・冒頭の運用の基本 |
| ファイル変更の原則・調査での書き込みの注意・履歴JSONへの記録 | 「作業ルール」 |
| 計算方法（理論株価・判定・funda・stage・Layer3・TTM）を変えるとき（scope・派生ファイル・読み合い・印） | 「計算方法の変更の手順」 |
| 試算の共通の道具（前後の全銘柄比較・scope・変化の表） | `tools/sim/README.md` |
| 新規銘柄の登録・削除・TAILの銘柄追加 | 「新規銘柄登録時の必須手順」・「銘柄削除時の必須手順」・「TANUKI TAIL 銘柄追加手順」 |
| 管理の操作（ポートフォリオ・設定の編集をClaude Codeが代行） | 「管理の操作の手順」 |
| 作業完了時・月次・BACKLOG管理 | 「作業完了時のチェックリスト」・「月次メンテナンスタスク」・「BACKLOG管理ルール」 |
| HTMLを新規作成・移設・削除したとき | 「リンク整合性チェック」 |
| 外部AIレビューの誤指摘の予防・フロントエンドの調査順序 | 「重要ルール」の各節 |
| 決まり全般・過去の失敗事例 | `CHAT_RULES.md` |
