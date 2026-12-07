# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-04）

- BACKLOG.md のアクティブは **27件**（`^### [` の機械カウント）。rcc NG 0・WARN 175〔12-04 の実測〕、pytest 3287件通過・失敗0・skip 4（`daily-bar-refresh-1` の最後の実行、12-04。kaihatsu の同じ数は次の終業で数え直す）。二重の規則（CHECK-INV-3 の検出器）は **5**。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約5〜7分。長いので分けるときは`-k`で絞る）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`
- **未公開のコードの置き場所**: **ブランチ `daily-bar-refresh-1` の1つ**（DAILY-BAR-REFRESH-1。最後のコミット `b731ad391c`。**kaihatsu には入れていない**。公開は手順56の合格の後〔手順57〕。試算: 本番の Yahoo に当てて668行を上書き・TANUKI の判定変化0〔82銘柄〕・HypeCore は月次の出来高の欄が62銘柄で小さく動く。指数〔`^`始まり・DX-Y.NYB〕の出来高は取り直さず、^NYA・^RUT の出来高は「無し」扱い）。PARSER-LAYER3 段2a＋2b は公開済み（2026-12-01 kaihatsu へ。確認は手順56〔12-07〕待ち）。Layer3の定義の列は2026-11-23に全部公開済み。記録は`BACKLOG_DONE.md`・各STEP 0・`docs/architecture/PUBLISH_REHEARSAL_2026-11.md`）。PARSER-LAYER3は段3（年次）以降が残る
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

33. **TANUKI-SHARES-SINGLE-SOURCE-1 の原本の確認（SECの取得）の残り**（TSLAの412Mは2026-11-23にチャット側で確認済み＝2025 CEO報酬の未確定の株423,743,904株・決定2のまま〈`TANUKI_SHARES_STEP0.md`末尾〉。公開の前提から外した）
   - 日時: 環境変数に`SEC_USER_AGENT_EMAIL`（定時と同じ連絡先。値は会話・文書・commitに書かない）を置いた回
   - 期限: なし（公開の後でよい）
   - 確認の手順: ASTS・PLTR・SOUNの表紙の発行済（クラスごと）、IONQ（yfinanceの implied 464.7 が表紙432.5より+7.5%の理由）。読み取りだけ・10件/秒以下。結果は`TANUKI_SHARES_STEP0.md`末尾に書く

41. **UNIVERSE-REBALANCE-2026Q4-1 の削除（14銘柄）の後、定時の実行で14銘柄が戻ってこないこと**（抹消は2026-11-23。`cik_lookup.csv`の`status=retired`・専用のデータ・設定を削除。市場データはS&P500の6銘柄〈FCX・MO・PEP・PM・VZ・XOM〉だけ残す）
   - 日時: 2026-11-24（火）06:30 JST ごろのTANUKI・Stonksの定時の実行の後（**11-24分は合格・確認済み**: 14銘柄は4つの一覧・専用のデータ・画面のデータに戻らず、市場データはS&P500の6銘柄だけ、HypeCoreのstageは削除の前後で84銘柄差0）。**残り: 日曜の連鎖（11-29）の後に1回**
   - 期限: 2026-11-25
   - 確認の手順: ①`tanuki_valuation/data/tickers.json`・`hypecore/data/tickers.json`・`stonks-silo/data/results.json`〈17銘柄〉・`adjusted_eps_analyzer/data/summary.json`に14銘柄が無い ②`docs/value-monitor/tanuki_valuation/data/{T}/`・`common/sec_data/data/{T}/`・`docs/common/multiples/{T}.json`が再び作られていない ③`common/market_data/`のFCX・MO・PEP・PM・VZ・XOM以外（KULR・QBTS・SPIR・BBAI・RDW・ONDS・RXRX・SCCO）が再び作られていない（`monitor_tickers.yaml`から外した） ④画面（tanuki_score・stonks-silo・hypecore・screening）に14銘柄が出ない。戻ってきたら止めて報告する

43. **POINT-IN-TIME-HISTORY-INTEGRITY-1 (4)（倍率の履歴の株数をas-ofに）の公開の後の確認**（公開は2026-11-25 kaihatsuへ`pit-4`を統合 `182a82a42d`・データ `5cde1fe3f3`。method_changeは登録しない〈理論株価・判定・stageは動かない〉）
   - 日時: 次のMarket Data Weekly（土曜）の定時の実行の後（2026-11-28 または 11-29）
   - 期限: 2026-12-01
   - 確認の手順: ①`docs/common/multiples/{T}.json`の直近12か月（2025-11以降）の`shares`が、公開の直後の値から動かない（動くのは新しい申告・日足の分だけ）②`current`の行・`docs/common/stage_v2/`の直近12か月のラベルが変わらない③NVDAの2021-01〜の株数が25.2B前後・CRWVの2025-11〜2026-02が497.886M（丸めた498Mに戻らない）。合格したら`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`をBACKLOG_DONE.mdへ移設する（(1)〜(4)が全部済む）

44. **EARNINGS-REFLECTION-LAG-1 案B（決算は反映前の印）の、日曜の取り込みの後の確認**（公開は2026-11-25 手動: TANUKI `45512330488`・`45515069025`。表示だけ・method_changeなし。理論株価・判定の変化0〔82銘柄〕。印が付いたのは2026-11-25の時点でNVDA〔11-18発表・Layer3は2026-07-26まで〕とCEG〔11-09発表・SEC_LAG〕）
   - 日時: 2026-11-30（月）06:30 JST ごろのTANUKI VALUATIONの定時の実行の後（11-29の日曜の`SEC_Data_Update`の後）
   - 期限: 2026-12-01
   - 確認の手順: ①日曜の取り込みで10-Qが入った銘柄（`_freshness.json`のREFRESHED）の`latest.json`の`earnings_pending.status`が`none`に戻り、`report.txt`の`Earnings_Pending`行・stock.htmlの見出し・TANUKI SCOREの行から消えている ②まだ提出の無い銘柄（NVDAが提出前なら）は印が残る ③新しい印が決算前の銘柄に付いていない（`earnings_date`が米国東部の今日以前。予定日が取れない銘柄は`no_date`で、report.txtに「付けられません」） ④理論株価・判定が前日と同じ（印のせいで動かない）⑤**取りこぼしが0**: 日曜（11-29）の Market Data Weekly の後、`attributes/{T}.json` の `calendar.last_earnings_date` が全82銘柄に入り（取れない銘柄は一覧にして報告）、`calendar.earnings_date`（予定日）が次の四半期へ進んだ銘柄（2026-11-25 の時点で AMAT・WMT）で、10-Qが未取り込みなら印が付いている（`earnings_pending.status=pending`）。2026-11-25 の修正（`771872fa0f`）で AMAT〈11-12 発表〉・WMT〈11-19 発表〉・DELL〈11-24 発表〉に印が付く見込み。合格したら`[[EARNINGS-REFLECTION-LAG-1]]`をBACKLOG_DONE.mdへ移設する

45. **TANUKI-GUIDANCE-REVISION-BLIND-1 案1（成長率と予想の差）の、次の Weekly の定時の後の確認**（公開は2026-11-25 手動: Market Data Weekly `45523880067`・TANUKI `45525203351`。表示だけ・method_changeなし。理論株価・判定の変化0〔82銘柄〕。81/82で値が入り、CIXだけ空欄）
   - 日時: 2026-11-30（月）06:30 JST ごろのTANUKI VALUATIONの定時の実行の後（11-29 日曜の Market Data Weekly の後）
   - 期限: 2026-12-01
   - 確認の手順: ①`attributes/{T}.json` の `estimates.fetched_at` が日曜の定時の時刻に更新されている（監視銘柄84のうち取れない銘柄は一覧にして報告。CIXが取れない理由を確認）②`latest.json` の `guidance_gap.status` が82銘柄で `ok` か `no_estimate`（理由つき）、`report.txt` に `Guidance_Gap` 行がある ③TANUKI SCOREの「成長率−予想(pt)」列で並べ替えられ、stock.htmlに行が出る ④理論株価・判定が前日と同じ。合格したら`[[TANUKI-GUIDANCE-REVISION-BLIND-1]]`をBACKLOG_DONE.mdへ移設する

55b. **残りの確認（⑫ CEG だけ）**（STONKS-DEFICIT-REALITY-EPIC-1 ② は 12-01 に済。⑤⑦ は 12-01、⑪ は 12-02 に合格・記録は履歴）
   - 日時: 2026-12-07（月）06:30 JST ごろ（12-06〈日〉の SEC_Data_Update〔cron 19:30 UTC〕とその後の連鎖の後。手順56と同じ朝に確かめる）
   - 期限: 2026-12-16（台帳 `M:CEG` の review_by。12-07 に 12-09→12-16 へ延長。再確認は 12-13 の SEC_Data_Update の後。なお [M] は提出から30日〔12-09〕で CRITICAL＝🔴になる）
   - ⑫**CEG の9月期が Layer3 に入ったか（未反映。12-06 の SEC_Data_Update の取り込みで再確認）**: 11-30 の時点で `_freshness.json` の CEG は `SEC_LAG`（case b、提出 0001868275-26-000119・11-09）、`quarterly_2026Q3.json` 無し、TANUKI の `fcf_ttm_end` 2026-06-30・`earnings_pending` あり〔理論株価 $28.06・割安度 −88.2%・funda 65・timing 40 のまま〕。**台帳 `M:CEG`（review_by 2026-12-09）は外さない**（12-09 で CRITICAL＝台帳があっても🔴）。入っていれば、`quarterly_2026Q3.json` ができ `CEG_ttm_series.json` の最新の `ttm_end` が 2026-09-30・`fcf_ttm_end`＝2026-09-30・`earnings_pending` が無いことを確かめ、**理論株価・判定の前後を書き**、台帳 `M:CEG` を外す。合格: 入っている・前後を記録・台帳から外した
56. **PARSER-LAYER3 段2a＋2b（四半期の CF・PL・EPS・株数・RPO を Layer3 の `val` に置き換え）の公開の後の確認**（公開は 2026-12-01 kaihatsu へ。ID `PARSER-LAYER3-SINGLE-SOURCE-1-2`・method_change は登録しない〈理論株価・判定・stage は動かない〉。置き換え 980セル・54銘柄、印は `split_basis_partial` 40・`recast_no_registered_split` 15・`val_suspect` 5・`layer3_zero_parser_nonzero` 2・`nonneg_layer3_negative` 2。試算は82銘柄・全項目の変化0。`docs/architecture/PARSER_LAYER3_STAGE2_STEP0.md` §2c）
   - 日時: 2026-12-07（月）06:30 JST ごろ（12-06〈日〉の SEC_Data_Update〔cron 19:30 UTC〕とその後の連鎖〈HypeCore → TANUKI〉の後。`gh run list --workflow SEC_Data_Update.yml` で成功を先に確かめる）
   - 期限: 2026-12-08
   - ①**置き換え済みの期が戻っていない**: 12-01 に置き換えた 980セルが、日曜の取り込み後も Layer3 の `val` と一致している（`python common/sec_data/quarterly_bs.py` を手元で実行して「置き換えたセル」が **0** か、増分が日曜に増えた四半期の分だけ）。合格: 既存の期の差 0
   - ②**新しい四半期のファイル**: 日曜に増えた `quarterly_*.json` の CF・PL・EPS・株数・RPO が Layer3 の `val` と一致し（`replace_from_layer3` が `splits` を渡して印を付ける）、印の種類が上の5種に収まる。合格: 不一致 0・新しい種類の印 0
   - ③**TANUKI・HypeCore**: 日曜後の TANUKI の `latest.json` で、理論株価・判定・funda・stage が、12-06 の前日との差が新しい決算の分だけ（`earnings_pending` が `none` に戻った銘柄）。合格: 置き換えが原因の変化 0（変化した銘柄は、新しい四半期か株価・F&G の動き）
   - ④rcc NG 0・`build_output_inventory.py --check` の出力の一覧が同じ。合格後、PARSER-LAYER3-SINGLE-SOURCE-1 の記録に「段2 済」と書く（段3〈年次〉以降が残るので閉じない）。**古い経路の削除（DUPLICATE-RULES-ZERO-EPIC-1 段2。`BACKLOG.md` の EPIC の段2・目安12-08）は、この確認が済んでから**

57. **DAILY-BAR-REFRESH-1（毎回の Daily で直近2営業日の日足を取り直す）の公開と確認**（ブランチ `daily-bar-refresh-1`〈`b731ad391c`〉。kaihatsu に入れるのは手順56の合格の後。method_change は登録しない〈理論株価・判定・stage は動かない。HypeCore の月次の出来高の欄は小さく動く〉。測定と案は `docs/architecture/DAILY_BAR_REFRESH_STEP1.md`・`DAILY_BAR_REFRESH_STEP0.md`）
   - 日時: **手順56 の合格の後**（12-07 の朝以降の平日。公開は `git merge --no-ff daily-bar-refresh-1`→ゲート→push。公開した次の Market Data Daily〔06:20 JST ごろ〕の後に確認）
   - 期限: 公開の翌日
   - ①**取り直しの数**: Daily の status に `refreshed_rows`・`refresh_ledger_rows`・`refresh_close_conflicts` が出る。合格: **`refresh_close_conflicts` が 0**（出れば該当の行〔`_refresh_close_conflict` の印〕を報告して止める）
   - ②**台帳の増え方**: `_corrections` の `auto_refresh` が、初回は約570行、2回目以降は **1日数十行以下**。合格: 2回目以降に数百行になっていない（なっていれば取り直しが毎回動いている）
   - ③**Daily の時間**: 成功の実行が 186〜217秒（11-19〜11-27）から数十秒の増加に収まる（約4分以内）。下流4つ（Market Pulse・Stonks Silo・TANUKI・Portfolio）が success
   - ④**指数の出来高**: `^GSPC`・`^IXIC` の出来高の欄が公開の前後で同じ（取り直しで書き換わらない）。`S&P500_volume_ratio`（`market_data.json`）が公開の前後で ±0.05 以内。**^NYA・^RUT は出来高なし**（`daily/` の出来高が 0 のまま、`reader` は `None`。^GSPC と同じ数字が入っていない）。**^RUT の出来高比が Market Pulse の判定・文面に出ていない**
   - ⑤**Distribution 判定**: Market Pulse の sub_scores `distribution` の点が公開の前後で同じ（出来高比が1.1を超えるか否かで動く。取り直しで偏っていない）
   - ⑥**HypeCore・TANUKI**: 公開の翌日の TANUKI の理論株価・判定・stage の変化が、取り直しが原因のもの 0（新しい決算・株価・F&G の動きは除く）。HypeCore の `volume_ratio_20d`・`vol_surge_6m` は小さく動いてよい
   - ⑦`_daily_rejected_overwrites.json` に指数の「出来高だけの差」が増えていない（他の欄が違う記録だけが残る）
   - 不合格のときは、`daily-bar-refresh-1` の merge を戻す（データの `auto_refresh` の行は残るので、必要なら `_corrections` の `auto_refresh` を `prev` で戻す）。合格後、`BACKLOG.md` の DAILY-BAR-REFRESH-1 を BACKLOG_DONE.md へ移設
58. **段4a（EPS ANALYZER の純利益を Layer3 に）の公開の後の確認**（ブランチ `eps-layer3-q4-stage4a`。ID `DUPLICATE-RULES-ZERO-EPIC-1-2`、`config/method_change.json` に scope 31銘柄・理由「会社の出し直しの反映」を登録済み。公開は手順57 の確認の合格の後）
   - 日時: 公開〔merge→ゲート→push。`committed_at` を公開の commit の時刻に入れ直す〕の翌日の Adjusted EPS Data Update の後
   - 期限: 公開の翌日
   - ①**EPS の前後**: EPS の `summary.json` と各銘柄の `quarterly.json` で、31銘柄の前後が試算（`.sim_out/sb`→`sa` の EPS）と一致する。31銘柄の外で EPS の値が変わった銘柄は 0
   - ②**印8件**（Layer3 の印3＋既知の誤り5）: EPS の `quarterly.json` の `val_suspect` が付くのは、Layer3 の印 `neighbor_outlier` の CELH 2021-06-30・2021-09-30・AVAV 2026-04-30 と、既知の誤り `known_error` の JOBY 2020-12-31・RKLB 2020-12-31・AVAV 2021-04-30・RCAT 2024-04-30・RCAT 2023-04-30 の8期だけ（`known_error` の5件は `[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]` で直したら `val_guard.py::KNOWN_ERRORS` から消す）
   - ③**TANUKI**: 理論株価・判定・funda の変化 0（AVAV の `components.per_adjusted_ttm` 58.93→40.49 だけ）。HypeCore の stage の変化 0
   - ④rcc NG 0。合格後、この手順を削除し、`step0_rule1_q4_compare.py`〔`tools/sim/README.md` の注記どおり〕を消せるか確かめる
   - 不合格のときは、段4a の merge を戻し、`config/method_change.json` の `DUPLICATE-RULES-ZERO-EPIC-1-2` の行を消す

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
