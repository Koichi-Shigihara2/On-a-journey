# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-08 終業）

- BACKLOG.md のアクティブは **25件**（`^### [` の機械カウント）。rcc NG 0・WARN 173〔12-08 の実測〕、pytest 3296件通過・失敗0・skip 4（段4b の公開の前の kaihatsu、12-08）。二重の規則（CHECK-INV-3 の検出器）は **1**（4 TTM。12-10 の実測）。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約5〜7分。長いので分けるときは`-k`で絞る）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`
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

29. **定義v2の後の段階（S3・S4）の12か月の並びの評価**（`[[STAGE-V2-ROLLOUT-1]]` ②、2026-11-06 記録開始 `common/stage_v2.py`）
   - 日時: 2027-11ごろ（並行計算の記録が12か月たまった後）
   - 期限: 2027-12-31
   - 確認の手順: `docs/common/stage_v2/{T}.json`の2026-11以降の月末の`stage`ごとに、その後12か月のS&P500に対する超過リターン（中央値）を出し、S3・S4が前の段階（S1・S0・消化）より下に来るかを見る（段Cは2022-01〜でS3・S4が0付近、2024-12〜で−0.214・−0.184）。件数も並べる。切り替えの条件にはしない（決定 2026-11-06）
   - 結果は`[[STAGE-V2-ROLLOUT-1]]`の②に書き、§0でS3・S4を売りの判断に使うかの材料にする

9. **TANUKI TAILのRSS Monitorの残り**（`[[TAIL-RSS-FALSE-NEW-FILING-1]]`・`[[TAIL-RSS-SECRET-NAME-1]]`、どちらも移設済み。残りは「RSS 取得エラー」の回だけ。ほかの経路は2026-10-19・10-23に確認済み〈BACKLOG_DONE.mdの「確認」の欄〉）
   - 日時: 平日の実行（cronは08:00 UTC＝17:00 JST。scheduleは数時間遅れるため`gh run list --workflow TANUKI_TAIL_RSS_Monitor.yml`で先に確かめる）の後
   - 期限: 起きた回（10-16・10-22の実行はRSS 取得エラー0件で、この経路は通っていない）
   - 確認の手順: 「RSS 取得エラー」が出た回のログで、その銘柄に「★ 新規提出」が出ず「新規提出の判定をしない」が出ている。確かめたら、BACKLOG_DONE.mdの2件の「確認」の欄に書き足す

55b. **残りの確認（⑫ CEG だけ）**（STONKS-DEFICIT-REALITY-EPIC-1 ② は 12-01 に済。⑤⑦ は 12-01、⑪ は 12-02 に合格・記録は履歴）
   - 日時: 2026-12-07（月）06:30 JST ごろ（12-06〈日〉の SEC_Data_Update〔cron 19:30 UTC〕とその後の連鎖の後。手順56と同じ朝に確かめる）
   - 期限: 2026-12-16（台帳 `M:CEG` の review_by。12-07 に 12-09→12-16 へ延長。再確認は 12-13 の SEC_Data_Update の後。なお [M] は提出から30日〔12-09〕で CRITICAL＝🔴になる）
   - ⑫**CEG の9月期が Layer3 に入ったか（未反映。12-06 の SEC_Data_Update の取り込みで再確認）**〔**2026-12-11 の読み取り: これは SEC の遅れではない**。9月期の10-Q は form 10-Q・accn 0001868275-26-000119（11-09）の1本で、Constellation Energy Generation LLC（CIK 1168165）との合同の提出。SEC の companyfacts は**この accn の事実を子会社の CIK 1168165 の側にだけ載せ**、CEG（1868275）の側には 12-11 になっても入っていない（6月期は 1868275 側にある）。別の accn・10-Q/A は無い。12-13 の取り込みでも入らない見込み。1168165 を使う案は不採用。親会社の instance から取る案を BACKLOG `[[SEC-JOINT-FILING-PARENT-FACTS-1]]` に登録〕: 11-30 の時点で `_freshness.json` の CEG は `SEC_LAG`（case b、提出 0001868275-26-000119・11-09）、`quarterly_2026Q3.json` 無し、TANUKI の `fcf_ttm_end` 2026-06-30・`earnings_pending` あり〔理論株価 $28.06・割安度 −88.2%・funda 65・timing 40 のまま〕。**台帳 `M:CEG`（review_by 2026-12-09）は外さない**（12-09 で CRITICAL＝台帳があっても🔴）。入っていれば、`quarterly_2026Q3.json` ができ `CEG_ttm_series.json` の最新の `ttm_end` が 2026-09-30・`fcf_ttm_end`＝2026-09-30・`earnings_pending` が無いことを確かめ、**理論株価・判定の前後を書き**、台帳 `M:CEG` を外す。合格: 入っている・前後を記録・台帳から外した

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
