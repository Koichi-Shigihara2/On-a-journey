# Claude Code 作業開始テンプレート

> 2026-11-06 から細くした。**今の状態・未済の確認手順・決まりへの参照だけ**を置く（行数の上限は `tests/test_claude_code_start_thin.py`）。
> 日付つきの記録・件数の推移・済んだ手順は `docs/history/CLAUDE_CODE_START_HISTORY.md`。終業のまとめは `PROJECT_STATUS.md`。

## 今の状態（2026-12-25 終業）

- BACKLOG.md のアクティブは **30件**（`^### [` の機械カウント）。ゲート（12-26 登録3回目の push 時）: pytest **3617件通過**・失敗0・skip 5、audit exit 0、rcc NG 0・**WARN 243**〔登録前 229。+14 は GE 12・UBER 1・INV-6 の印 1〕。二重の規則（CHECK-INV-3）は NG 0・WARN 0。コマンド: `env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`（`PYTHONUTF8=1`。約6〜14分）＋`common/sec_data/audit.py`＋`report_consistency_check.py --fail-on-ng`。**3種が通ってから push する**（事例51）。**push の前の commit 漏れは pre-push フックが止める**（`scripts/git_hooks/pre-push`。`common/`・`src/`・`tests/`・`config/` の下に、commit されていない変更・未追跡の `.py`/`.json` があると push を止める。**新しく clone したら1回 `git config core.hooksPath scripts/git_hooks` を実行して入れる**。意図して残す変更があるときだけ `git push --no-verify`）
- **方針（2026-12-25 決定）**: TANUKI VALUATION は DCF の数字を比べる画面。ROTCE で比べたほうがよい業態（銀行・融資など）は、ROTCE ベースの評価を**併記**する（`latest.json` の `rotce_valuation`、stock.html の併記の欄、report.txt の [3b]）。**メインの理論株価・判定は DCF のまま**。併記の値を判定・SCORE・Discord に読ませない（`tests/test_residual_income.py` で固定）。金融は構造的赤字の判定から除き、SOFI は UNDETERMINED（`financial_fcf_na`）。
- **セグメントの成長率**: 規則で決める（`[[SEGMENT-GROWTH-RULE-1]]`、公開済み）。ORCL・MU・PWR・ADP・WYNN の「見直し待ち」は **閉じた**（12-25 確認: ORCL 0.20・PWR 0.1768・ADP 0.0691・WYNN 0.0463 は規則、MU 0.10 は台帳。設定ファイルの「暫定・見直し待ち」の文言は無し）。HON の分社後の FCF の基準混在は、12-25 に案A（世代がそろうまで TTM と理論株価を出さない）に決定済み・実装は `[[BASIS-GENERATION-TTM-1]]`（GE の登録は実装の後）
- **次の作業**: **ANNUAL-BASIS-GENERATION-1 の案1は実装して push 済み〔12-26、`7b25863ce9`〕。Koichi が WDC〔136→277、TRIM→HOLD〕・NVT〔64→86、TRIM→HOLD〕・APP〔871→理論株価を出さない、BUY→WATCH。保有〕の前後の値を確認済み**。次は、本番の TANUKI が走った後に scope 7銘柄の値と🛠の印が比較表どおりか確かめる〔下の発火待ち〕→ 案3〔営業利益の代替〕を検討 → **MELI・FIG の登録**〔Step 8.5〕。質の高い成長株は UBER・DUOL・VEEV・PATH・GE を12-26 に3回目で登録済み〔HUBS・TTD・NFLX・DASH・ABNB は12-25 の2回目、CRWD・PANW・SNOW・MDB・WDAY・TEAM は1回目〕。最後の回は MELI・FIG〔登録は Step 8.5 の手順、ANNUAL-BASIS-GENERATION-1 の後〕。その後に CHECK-41-YFINANCE-REVENUE-ROW-1 → Q4-IMPLIED-BASIS-MIX-1 → LAYER3-QUARTERLY-KNOWN-ERRORS-1 → METHOD-CHANGE-NOTICE-ACCURACY-1 → RCC-CONDITIONAL-WARN-SPLIT-1 → TEST-ISOLATION-GUARD-1（順は `PROJECT_STATUS.md` の「次の作業」）
- **発火待ち**: **LAYER3-RETENTION-ANCHOR-1 の本番確認**〔12-27 に push 済み。12-28 以降の rcc に NG-31 が日付で出ないこと〈LRCX など〉・次の SEC Data Update で Layer3 のファイルが従来と同じ範囲か古い期が増えるだけであること〕・**FIG・MELI の判定と印の本番確認**〔12-27 に MELI・FIG の登録・注意の印・用語解説を push 済み。次の本番の TANUKI で FIG・MELI の判定が変わり〔登録時の値は EPS データが出る前〕、`premise_marks` の印が FIG〔①R&D・③3倍〕・MELI〔②貸出・③3倍〕に出て、stock.html の枠に見出しと ⓘ が出るか〕・**ANNUAL-BASIS-GENERATION-1 案1 と印〔案B〕の本番確認**〔印〔`6185cb2dd5`・`0127016438`〕は12-26 に push 済み。次に本番の TANUKI が走ったら、APP・WDC・JNJ・SNPS の公開画面に黄色の枠〔営業CFに売却・分社した事業が含まれる点〕が出て、ほかの銘柄に出ず、値が変わらないか〕・**ANNUAL-BASIS-GENERATION-1 案1 の本番確認**〔push は12-26。次に本番の TANUKI が走ったら、APLD・APP・GE・HON・NVT・RCAT・WDC に🛠の印が付き、値が比較表に近いか〈GE 148.13・WDC 276.83・NVT 86.44・RCAT 3.85・APLD −7.31・APP は理論株価なしで WATCH 固定・HON は変わらず〉。相場で株価が動いた分は理論株価に響かない。印は次の2回目で消える〕・**APP の FY2026 の 10-K〔2027年2月ごろ〕**〔FY2024 の `PaymentsToAcquirePropertyPlantAndEquipment` が再申告されて申告日が R〔2025-08-06〕以降になったか、理論株価が自動で戻ったか。BACKLOG ANNUAL-BASIS-GENERATION-1 の最後の項目〕・**INV-6 の印**〔`method_change_prev_missing` が UBER・DUOL・VEEV・PATH・GE の `_poc.json` 5つから、次の定時の HypeCore の後に消えたか。残れば WARN-INV-6 の1件が続く〕・手順68（`iv_move`）・手順69 ②（±2σの夜）。手順72 は合格（履歴へ）
- **持ち場の分担**: **画面の作業はすべて UI共通化のチャット。このチャットは土台とデータ**（コード・保存・検査・出力の一覧。画面に出す部分は読み方のメモ〈例: `docs/architecture/RISK_MARKS_UI_MEMO.md`〉を渡す）。MACRO PULSE と金利の画面は**別のチャットが持つ**（このチャットでは直さない。worktree の `macro-outlook-1`・`rate-turn-screen-1`・`rates-*` と、ブランチ `feature/macro-pulse-*` も触らない）

- **運用の決まり（2026-12-11）: Market Data Daily を手で動かすのは米国の引け（21:00Z ごろ。冬時間。引けの20分後の21:20Z 以降）の後だけ。** 取引時間中に動かすと、その日の足が暫定（`_provisional`・途中の値）で保存される（12-10 は手順62 で 15:30Z に動かし、全577行が途中の値になった）。起動ガードは、暫定の行を「終値がそろっている」に数えていたため、引けの後の起動 3回（20:25Z 以降）がすべて cancelled になった。ガードは暫定を数えないよう直した（`common/market_data/daily_guard.py`）。暫定の行は `python scripts/analysis/daily_intraday_rows_scan.py（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表） --out X` → `python common/market_data/fetcher.py --repair-provisional X` で確定値にできる
- **未公開のコードの置き場所**: 今、このチャットの未公開のコードは無い。ブランチ `parser-layer3-stage7a`〜`7e`・`roic-period-mix-1`・`asts-fix-1` は kaihatsu に入っていたので消した。AVGO・ONDS の TAIL の提案（Grok）は仮のテーゼ（`provisional_note`）なので、テーゼを本決めしたら `kpi_proposer.py` で作り直す。kaihatsu に入っていないコミットが残るブランチ（`parser-layer3-stage2a`・`pit-4`・`sec-cover-multi-class-1`・`sec-instance-reader-1`・`tanuki-shares-single-source-1`）は、中身を確かめていないので残した
- **計算方法の変更は、通知の条件に当たらなければ Discord に 🛠 を出さない**（記録は `config/method_change.json` と各出力の印〈`method_change`〉。確認は印の件数・scope との一致・理論株価と判定の前後で行う。Discord で確認しない）
- 次の作業の順と注記は `PROJECT_STATUS.md` の「次の作業」が正（①`[[Q4-IMPLIED-BASIS-MIX-1]]` を `[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]` と一緒に STEP 0 から〈TTM・IV に届く唯一の件〉→ ②`[[METHOD-CHANGE-NOTICE-ACCURACY-1]]` → ③`[[RCC-CONDITIONAL-WARN-SPLIT-1]]` → ④`[[TEST-ISOLATION-GUARD-1]]`〈期限 2028-01-01〉）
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

   - 日時: 公開（ブランチを kaihatsu へ統合して push）の後の、最初の TANUKI → HypeCore → TANUKI の連鎖
   - 期限: その連鎖の回
   - 確認の手順: ① HON の `latest.json` が `basis_recast_pending` を持ち、`intrinsic_value_per_share` が null・`tanuki_score` が WATCH（`stock.html` に ⏸ の帯）。② Discord の 🛠 が scope の3銘柄（AMD・HON・NVT）と一致し、AMD の理論株価が 179.3→167.0（−6.9%）、NVT が 59.6→59.4。③ 判定の変化は0、保有11銘柄の変化は0。④ 2回目の実行で 🛠 の印が付かない。⑤ 新しいベースの通期の10-K（HON は FY2026、2027-02 頃）が出たら HON の理論株価が戻る（その回に確認）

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
