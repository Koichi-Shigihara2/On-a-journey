# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-15 終業。手順65 合格・EXPECTATIONS ① 公開・GROWTH_PREMIUM 廃止）

- BACKLOG.md のアクティブは **25件**（`^### [` の機械カウント）。rcc NG 0・WARN 232〔12-15 の実測。うち +23 は別セッションの rates 画面の `macro_outlook.json` のキー〕、pytest 3474件通過・失敗0・skip 4（12-16）、audit 0。二重の規則（CHECK-INV-3 の検出器）は **NG 0・WARN 0**（2026-12-16 の実測。台帳 `KNOWN_DUPLICATE_RULES` は全段階で空、`CAGR_MAX_SWING` は skip_line）。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約5〜8分。長いので分けるときは`-k`で絞る）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`
- 2026-12-16: fcf_swing を iv_move（理論株価 ±30% の動き＋内訳）に置き換えて公開（理論株価・判定の変化0、TANUKI VALUATION run 49722426249）。発火の確認は手順68
- 2026-12-16: PHASE2-CAP-NOT-APPLIED-1 を公開（案A。CRWV が 33.94→11.02・WATCH→SELL、ほかの変化0、TANUKI VALUATION run 49711775010）→ BACKLOG_DONE へ
- 2026-12-16: MARKETPULSE-MOVE-POSTMORTEM-EPIC-1（大きく動いた日の事後分析 ①〜⑤）を公開 → BACKLOG_DONE へ（アクティブ25件）。発火の確認は手順69
- 2026-12-16: GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1 を公開（案1。S が GROWTH_PREMIUM→TRIM、ほかの変化0、TANUKI VALUATION run 49547702818）→ BACKLOG_DONE へ（アクティブ26件）
- 2026-12-15: 手順65 合格（IOT 28.40・DELL 209.52）。EXPECTATIONS-INVESTING-EPIC-1 ① を公開（逆算 (a)(b)(c)・金利感応度チェック廃止。理論株価・判定の変化0）。GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1 を登録（アクティブ27件）
- 2026-12-14: `INSTANCE-GAP-ANY-AGE-1`（instance から足す条件・TTM の窓・Q4 の別名）と FCF の基準・成長の上限の印（手順67）を公開。SMTC 21.22→41.80（WATCH→TRIM）・印は SMTC だけ。最初の回は9銘柄に偽の印が付き同日に直した（CHAT_RULES 事例49）。2026-12-15: 手順65 合格（IOT 28.40・DELL 209.52、IOT・DELL に印、INSTANCE-GAP-ANY-AGE-1 移設）
- **運用の決まり（2026-12-11）: Market Data Daily を手で動かすのは米国の引け（21:00Z ごろ。冬時間。引けの20分後の21:20Z 以降）の後だけ。** 取引時間中に動かすと、その日の足が暫定（`_provisional`・途中の値）で保存される（12-10 は手順62 で 15:30Z に動かし、全577行が途中の値になった）。起動ガードは、暫定の行を「終値がそろっている」に数えていたため、引けの後の起動 3回（20:25Z 以降）がすべて cancelled になった。ガードは暫定を数えないよう直した（`common/market_data/daily_guard.py`）。暫定の行は `python scripts/analysis/daily_intraday_rows_scan.py --out X` → `python common/market_data/fetcher.py --repair-provisional X` で確定値にできる
- **未公開のコードの置き場所**: **無し**（12-15 終業。手順65 合格・EXPECTATIONS ① 公開・GROWTH_PREMIUM 廃止を kaihatsu に入れた。使い終えたブランチ instance-gap-ttm-reach-1・fcf-base-swing-mark-1・expectations-reverse-1・growth-premium-retire-1 は削除済み。残るブランチは別セッションの作業用〈macro-outlook-1・rate-turn-screen-1・rates-layout の worktree〉と古い過去の作業）
- 次の作業の順と注記は `PROJECT_STATUS.md` の「次の作業」が正
- **終業の数の行数は `python tools/count_close.py` の出力だけを使う**（範囲: git の追跡の `.py` から `venv/`・`tests/`・`test_*` を除く。`tools/` は含める。定義は `PROJECT_STATUS.md`「終業の数の数え方の固定」）
- 依頼文の見出しの【Opus】【Sonnet】に合わせて `/model` で切り替える（`CHAT_RULES.md`「モデルの使い分け」。付いていない依頼はOpus）
- 報告は20行以内（結論・変わった数・判定の変化・決めてほしいこと）。詳しい表はファイルに置き、場所だけ書く（`CHAT_RULES.md`「報告の形」）
- 範囲外の発見は直さず、BACKLOGにも入れず、`FINDINGS.md` に1行で記録する（`CHAT_RULES.md`「発見の溜め方と根治の判断」・事例41）。
  GitHubのscheduleは数時間遅れることがあるため、実行の有無は `gh run list` で先に確かめる

- 画面の撮影は `tmp_screens/`（`.gitignore` 済み）に置き、commit しない（2026-12-16）。

## 毎朝の確認（作業の最初に。2026-11-29 追加）

- **System Health の最新の結果を読む**: `common/_health_history.json`（`git pull` の後。System Health が毎日書く）の `problems` を読み、**🔴・🆕・3日以上続く ⚠️ を報告する**（`severity`＝2が🔴、`new`＝true が🆕、`streak_days`＞＝3 が続いている問題。`acknowledged` は数えない）。直さずに待つ問題は `config/system_health_acknowledged.json`（[P] は `config/external_change_acknowledged.json`）に理由と期限つきで登録する。仕組みは `common/health_history.py`（台帳に無い ⚠️ が3日続くと🔴に上がる。終了コードは🔴だけ1）。

## 次回の確認手順（未済のものだけ。日時〈JST〉の順。番号は前のまま〈BACKLOGが番号を参照するため〉）

済んだ手順・日付つきの確認の記録は `docs/history/CLAUDE_CODE_START_HISTORY.md`。各項目は「日時｜期限｜確認の手順」。

69. **大きく動いた日の事後分析の材料の、夜の回での確認**（`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]` ③④⑤、2026-12-16 公開。移設済み）
   - 日時: ①起動しない夜＝次の夜の回（12-17 朝）②発火待ち＝次に S&P500 か NASDAQ が ±2σ 動いた日の夜の回
   - 期限: ①12-18 ②起きた回
   - 確認の手順: ① `Market_Pulse_Update` のログに「事後分析の材料: {日付}: 起動しない（σ）」が出て、`docs/market-monitor/market-pulse/data/materials/` にファイルが増えていない（`[WARN] 事後分析の材料の作成に失敗` が無い）。② 同じログに「材料を作った（欠け n件・取得 12回以下）」が出て、その日の `materials/{日付}.json` が夜の回の commit に入り、夜の回が success で、次の System Health の [S] が ✅。`missing` の中身も読む。④: ②の同じ回で、ログに `[grok] 事後分析の仮説` が1回だけ出て（見出しも予定・決算も無ければ0回で「材料不足」）、Discord に「大きく動いた日 …｜AI の仮説（参考）…｜根拠 …」が1行届き、`data/hypotheses/{日付}.json` が commit に入る。`[WARN] 事後分析の仮説の作成に失敗` が無い。根拠の欄と仮説の文が食い違わないかを読む。⑤: 同じ回で `事後分析のページ: 起動日 N日・書いた [...]` が出て `data/postmortem/` が commit に入り、Market Pulse のトップに1行と「詳しく →」が出る。翌取引日の回で T+1、5取引日後の回で T+5 が書き足され、その後はトップの1行が消える。`[WARN] 事後分析のページの作成に失敗` が無い。①②④⑤を確かめたら、この手順を履歴へ移す

68. **理論株価の大きな動きの印と内訳（`iv_move`）の、本物の動きでの発火の確認**（`[[TANUKI-FCF-BASE-SWING-1]]`、2026-12-16 公開）
   - 日時: 発火待ち（理論株価が前回の公開から ±30% 以上動いた回。決算の時期なら数日で来る見込み）
   - 期限: 起きた回
   - 確認の手順: TANUKI VALUATION の後に `docs/value-monitor/tanuki_valuation/data/*/latest.json` の `iv_move` が null でない銘柄を探す。`parts` の合計＋`other` が `after − before` と一致し、`parts` が null でないこと。stock.html の欄に内訳が出ること。同じ run のログの「TANUKI SCORE 変化検知」に「大きな動き（参考）」の行（内訳つき）と「Discord通知: 送信完了」が出ること。次の実行で同じ印が2回通知されないこと。確かめたら、この手順を履歴へ移す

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
