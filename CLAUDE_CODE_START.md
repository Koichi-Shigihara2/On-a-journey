# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-19 終業）

- BACKLOG.md のアクティブは **25件**（`^### [` の機械カウント）。ゲート: pytest 3623件通過・失敗0・skip 4、audit 0、rcc NG 0・WARN 233（EXPECTATIONS の179行を直した後は 232 だったが、終業の回で bot のデータの分が1件増えた。原因は未調査）。二重の規則（CHECK-INV-3）は NG 0・WARN 0。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約6〜8分。長いので分けるときは`-k`で絞る）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`
- **12-19 に公開したもの**: ⓪PARSER-LAYER3 段6（案A。年次の保持14年・年次BSの Layer3 化・年次の粗利・SPAC の年を規則に・MPWR 買戻し。理論株価・判定の変化0、moat_score の変化87銘柄で scope の外0。読み合い合格。`[[PARSER-LAYER3-SPAC-YEAR-1]]` は BACKLOG_DONE へ。次は段7 の STEP 0〈AVGO 2016・2017 の純資産の原本・RPO の8セル・`get_lt_debt_from_normalized` の FINDINGS〉→SEC-CHECK-LOGS-READER-1→RCC-CONDITIONAL-WARN-SPLIT-1）①`[[LAYER3-DA-PARTIAL-CONCEPT-MRVL-1]]`（Layer3 の D&A の規則4・5・範囲。範囲は登録の一覧でなく機械的な判定 `da_range_includes_accretion`。scope 10銘柄、理論株価は FICO +2.3%・CEG +0.7%、判定の変化0、BACKLOG_DONE へ）②消せるものの削除（スクリプト9本＋関数13か所＋同形の写し2種＝約2,000行。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` §8）③`02_market_rss.txt`・`RSS_LIST_FILE` の削除。削除の後に9本のワークフローを手で動かして成功を確認（HypeCore・SEC Data Update・SEC Audit・Macro Data・TAIL RSS・Adjusted EPS・Portfolio Snapshot・Market Data Daily・Stonks Silo・Market Pulse）。1銘柄で動かした回の一覧ファイルは全銘柄の件数が減っていないことを確認済み（`method_change` の印だけ次の実行で落ちる〈予定の動き〉）。終業の数は `PROJECT_STATUS.md`
- **発火待ち**: 手順68（`iv_move`）・手順69 ②（±2σの夜）・**手順71**（12-20 の SEC Data Update・12-21 の TAIL の回の後に System Health [T]・[U] を見る）・**手順72**（Grok の使用量の記録、7本のワークフローの次の本番の実行。期限 12-22）
- **持ち場の分担**: **画面の作業はすべて UI共通化のチャット。このチャットは土台とデータ**（コード・保存・検査・出力の一覧。画面に出す部分は読み方のメモ〈例: `docs/architecture/RISK_MARKS_UI_MEMO.md`〉を渡す）。MACRO PULSE と金利の画面は**別のチャットが持つ**（このチャットでは直さない。worktree の `macro-outlook-1`・`rate-turn-screen-1`・`rates-*` と、ブランチ `feature/macro-pulse-*` も触らない）

- **運用の決まり（2026-12-11）: Market Data Daily を手で動かすのは米国の引け（21:00Z ごろ。冬時間。引けの20分後の21:20Z 以降）の後だけ。** 取引時間中に動かすと、その日の足が暫定（`_provisional`・途中の値）で保存される（12-10 は手順62 で 15:30Z に動かし、全577行が途中の値になった）。起動ガードは、暫定の行を「終値がそろっている」に数えていたため、引けの後の起動 3回（20:25Z 以降）がすべて cancelled になった。ガードは暫定を数えないよう直した（`common/market_data/daily_guard.py`）。暫定の行は `python scripts/analysis/daily_intraday_rows_scan.py（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表） --out X` → `python common/market_data/fetcher.py --repair-provisional X` で確定値にできる
- **未公開のコードの置き場所**: 今、このチャットの未公開のコードは無い（12-18 の分はすべて kaihatsu に入れ、ブランチ `parser-layer3-stage3` は消した）。AVGO・ONDS の TAIL の提案（Grok）は仮のテーゼ（`provisional_note`）なので、テーゼを本決めしたら `kpi_proposer.py` で作り直す。kaihatsu に入っていないコミットが残るブランチ（`parser-layer3-*`・`pit-4`・`sec-*`・`tanuki-*`・`deficit-quality-adopt-1`・`dilution-unify-1`・`stonks-runway-ttm` の一部）は、中身を確かめていないので残した
- **計算方法の変更は、通知の条件に当たらなければ Discord に 🛠 を出さない**（記録は `config/method_change.json` と各出力の印〈`method_change`〉。確認は印の件数・scope との一致・理論株価と判定の前後で行う。Discord で確認しない）
- 次の作業の順と注記は `PROJECT_STATUS.md` の「次の作業」が正（①PARSER-LAYER3 段4〈案B。`basis_mix.py` を年次に広げる STEP 0 から〉→ ②段5〜7 → ③`[[SEC-CHECK-LOGS-READER-1]]`〈rcc だけが読む検査ログ4種。検査が要るかを決めてから〉）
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

72. **Grok の使用量の記録（`common/ai_usage/`）の、Grok を呼ぶ7本のワークフローでの最初の本番の実行の確認**（`[[EXPECTATIONS-INVESTING-EPIC-1]]` 案B の記録の仕組み、2026-12-18 公開。EPIC は移設済み）
   - 日時: それぞれ次の本番の実行の後（毎日: `TANUKI VALUATION Daily Update`・`Market_Pulse_Update`・`MACRO_PULSE_Update`、平日 17:00 JST: `TANUKI TAIL RSS Monitor`、月曜: `TANUKI TAIL SEC Items Update`・`TANUKI TAIL SEC Ctrl Update`、`Adjusted_EPS_Data_Update` は次の回）
   - 期限: 12-22（月）。月曜の2本が間に合わなければ 12-23 まで
   - 確認: 各ワークフローについて `gh run list --workflow <名前> --limit 3` で次の本番の実行を選び、`gh run view <id> --log` で ①push の再試行（`push_with_retry.sh`）がぶつかって失敗していない ②その回で Grok を呼んだなら、`git log -3 --stat origin/kaihatsu` に `common/ai_usage/{YYYY-MM}/{ワークフロー名}.jsonl`（名前は `GITHUB_WORKFLOW` の英数字以外を `_` にしたもの。例 `TANUKI_TAIL_RSS_Monitor.jsonl`・`TANUKI_VALUATION_Daily_Update.jsonl`）の追記が入っている。Grok を呼ばない回はファイルが無くてよい（失敗ではない）
   - 合格: 7本それぞれで、Grok を呼んだ回に自分のファイルだけが commit され、push が成功している。ほかのワークフローのファイルを触っていない。`python scripts/ai_usage_summary.py` で本番の回の費用が集計できる
   - 不合格: push が衝突して失敗した・ファイルが commit されない・別のファイルに混ざった → 直さずに報告（その workflow の `git add` と `GITHUB_WORKFLOW` の名前を確かめる）

71. **開示の本文の保存とリスクの印の、最初の週次の回の確認**（`[[STONKS-DEFICIT-REALITY-EPIC-1]]` ③・④のデータの側、2026-12-17 公開）
   - 日時: ①12-20（日）の `SEC_Data_Update` の後 ②12-21（月）の `TANUKI_TAIL_SEC_Items`（10:20 JST）・`TANUKI_TAIL_SEC_Ctrl`（10:00 JST）の後
   - 期限: 12-22
   - 確認の手順: ① `gh run list --workflow SEC_Data_Update.yml` が success。ログの「開示の本文: 取得n・失敗0」が失敗0（新しい 10-Q・10-K・DEF 14A が無い銘柄は何も出ない）。commit に `common/filing_text/data/`・`docs/common/risk_marks/` が入るのは新しい提出があった銘柄だけ。② 翌日の System Health の `[T] FilingText`（決算の発表文〈保有の 8-K Exhibit 99.1〉の本数も出る）と `[U] RiskMarks` が ✅（**[U] は DEF 14A の分〈proxy。関連当事者・親族・議決権の集中。最新の委任状まで作ってあるか〉も同じ ✅ に含まれる**。detail に「銘柄:voting_control=controlled」などが並ぶ）（⚠️ の銘柄があれば `common/system_health.py` の詳細を読む。取り直しは次の SEC_Data_Update に任せる）。TAIL の SEC Items・SEC Ctrl は success で、ログに「開示の本文を取得」が出ない（保存から読む）。`docs/portfolio/tail/data/ctrl/` の差は新しい提出の銘柄だけ。確かめたら、この手順を履歴へ移す

69. **大きく動いた日の事後分析の材料の、夜の回での確認**（`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]` ③④⑤、2026-12-16 公開。移設済み）
   - 日時: （①は12-17に合格、履歴へ）②発火待ち＝次に S&P500 か NASDAQ が ±2σ 動いた日の夜の回
   - 期限: ②起きた回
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
| 手で動かす道具・関数を消したとき（復元の手がかり・削除の後のワークフローの確認） | 「ファイル削除・上書き前の必須確認」の末尾 |
| 外部AIレビューの誤指摘の予防・フロントエンドの調査順序 | 「重要ルール」の各節 |
| 決まり全般・過去の失敗事例 | `CHAT_RULES.md` |
