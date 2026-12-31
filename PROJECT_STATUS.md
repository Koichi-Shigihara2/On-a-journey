# PROJECT_STATUS.md — 新一次データベース構築プロジェクト進捗

作成日: 2026-07-23

**ワークフローの起動時刻・連鎖は `docs/architecture/UPDATE_SCHEDULE.md` を参照**（2026-09-30〜。以下の日付つきの記録にある起動時刻・連鎖の記述は当時のもので、現在の状態はUPDATE_SCHEDULE.mdが正）。

---

**セッションサマリー（本ファイルは新DB構築プロジェクト専用の進捗記録だが、
専用のCHANGELOG.mdが存在しないため`CHAT_RULES.md`の規定によりセッション
終了時ブラッシュアップのサマリーもここに記録する。新DB構築プロジェクト
自体とは無関係な話題であることに留意）**

**【本線】2026-11-28 から: `[[DUPLICATE-RULES-ZERO-EPIC-1]]`（二重実装の規則を0にする。0になったら機能の追加に入る）。段0＝11-29〜30 の手順55a・b・c の確認、段1＝12-01 の段2a の公開、段2＝段2a の確認の後に古い経路とデッドコードを消す、段3＝小さい種（6・5・3 は11-28 に済、二重 14→11）、段4〜6＝計算方法を変える段（段2a の公開・確認の後。MAC-11・MAC-20 は手順55c の後）。この EPIC の間は、新しい機能・改善・ゲートや手順の改善を行わない（事故を除く）。詳細は BACKLOG と `docs/architecture/DUPLICATE_RULES_AND_OLD_PATHS_2026-11-28.md`。下の番号の作業は、この本線に重ならない範囲で進める**
**2026-12-31 終業の追記**: 済: 貸出・預り金で FCF が膨らむ件を**別ブランチに実装**（[[TANUKI-FCF-CUSTODY-MONEY-1]]。**未公開のコードの置き場所: ブランチ `feature/fcf-custody-money`、commit `94f9f00146`、push 済み・未 merge**）。決定（Koichi）: BKNG と束ねた行は印だけ、INTU・TASK の印はこのまま、対の行が無くなった場合も「束ねられた対」。kaihatsu の公開の値は変えていない。

**次の作業の順**（1月4日の最初から）: ① 年末年始の自動更新が止まっていないかの確認 → ② R&D の足し戻しの廃止を決める（比較表は `docs/architecture/FCF_CUSTODY_MONEY_STEP0.md` §9.3）→ ③ 決まったら kaihatsu をブランチに取り込み、前後比較と `method_change` を作り直して公開 → ④ 測り漏れ・参考値・判定エラーの扱い（Koichi 判断）→ ANNUAL-BASIS-GENERATION-1 案3 → `[[CHECK-41-YFINANCE-REVENUE-ROW-1]]` → `[[Q4-IMPLIED-BASIS-MIX-1]]`

**終業の数**（`python tools/count_close.py`、コミット `26c1575bd2`）: Python 82,559行・209ファイル（tests・venv 除く、tools 含む）／テスト 48,176行・262ファイル。BACKLOG のアクティブ **34件**（DONE との ID の重複なし）。ゲート pytest **3722件通過**・失敗0・skip 9、audit exit 0、rcc NG 0・**WARN 259**。

**2026-12-28 終業の追記**: 済: **非継続事業を営業CFに5%以上含む FCF の点を外す**（ANNUAL-BASIS-GENERATION-1 案1、`f90e616349` を push。公開の値が変わるのは 12-29 朝の TANUKI から）。SNPS は **5% のまま理論株価なしで公開する**と決定（Koichi）。登録4件: `[[TANUKI-RD-ADDBACK-REMOVE-1]]`・`[[TANUKI-DISC-OPS-QUARTERLY-MEASURE-1]]`・`[[TANUKI-DISC-OPS-REFERENCE-IV-1]]`・`[[TANUKI-DISC-OPS-ERROR-SILENT-1]]`。EPS の24時間ガードと FIG の β は FINDINGS に記録。12-28 朝の本番で案1・案B の印・FIG と MELI・NG-31・INV-6・Layer3 の範囲を確認（`docs/history/CLAUDE_CODE_START_HISTORY.md`）。アクティブ **33件**（4件を登録、`[[LAYER3-RETENTION-ANCHOR-1]]` は本番の確認が済み BACKLOG_DONE へ）。

**次の作業の順**: ① 12-29 朝の確認（`CLAUDE_CODE_START.md` の発火待ち）→ ② 貸出・預り金・保険準備金で FCF が膨らむ件の STEP 0（試算と案だけ、公開の値は変えない）→ ③ 1月4日以降に Koichi が決める件（R&D の足し戻し、測り漏れ、参考値、判定エラーの扱い）→ ANNUAL-BASIS-GENERATION-1 案3（営業利益の代替）の検討 → `[[CHECK-41-YFINANCE-REVENUE-ROW-1]]` → `[[Q4-IMPLIED-BASIS-MIX-1]]`（`[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]` と一緒に STEP 0 から）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]` → `[[RCC-CONDITIONAL-WARN-SPLIT-1]]` → `[[TEST-ISOLATION-GUARD-1]]`。

**2026-12-27 終業の追記（12-26〜27 の公開分）**: 済: 質の高い成長株と GE の登録（UBER・DUOL・VEEV・PATH・GE、MELI・FIG。最後の回まで終わり）／**ANNUAL-BASIS-GENERATION-1 案1**（年次の売上・FCF の点の基準の世代をそろえる `7b25863ce9`、WDC・NVT・APP の前後の値は Koichi 確認済み）と後続の直し（理論株価が None のときの扱い）・**案B の印**（営業CFに売却・分社の事業を含む点。表示だけ）／継続事業のタグだけの期の営業CFの欠けの直し（`abfca0a0a0`、RCAT）／**注意の印**（R&D資本化・貸出・3倍以上。表示だけ、用語解説つき）／NG-31 の3ファイルの解消と **LAYER3-RETENTION-ANCHOR-1**（保持期間の起点を最新の決算期末に。理論株価・判定の変化0）／画面の用語とスマホ表示（HOME・market-monitor・TANUKI ほか。UI共通化のチャット）／THEME Pulse（SPAC の空き箱の週を除く・自動で見つけた箱）。

**次の作業の順**: ⓪ **売却した事業の扱いと R&D の足し戻し**（A は 2026-12-28 に実装して push、本番の TANUKI の後の確認が残る。B と測り漏れ・参考値の2件は1月4日以降。`docs/architecture/OCF_DISC_OPS_AND_RD_STEP0.md`）→ ① 本番の TANUKI の後の確認（`CLAUDE_CODE_START.md` の発火待ち）→ ② ANNUAL-BASIS-GENERATION-1 案3（営業利益の代替）の検討 → `[[CHECK-41-YFINANCE-REVENUE-ROW-1]]` → `[[Q4-IMPLIED-BASIS-MIX-1]]`（`[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]` と一緒に STEP 0 から）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]` → `[[RCC-CONDITIONAL-WARN-SPLIT-1]]` → `[[TEST-ISOLATION-GUARD-1]]`。**判断待ち（直していない）**: R&D資本化が株式報酬と成長を二重に数える件（判定か帯が変わるのは22銘柄の試算）・PAYS の営業CFに入る顧客カード預り金（FINDINGS 12-27）。

**終業の数**（`python tools/count_close.py`、コミット `0da87c645c`）: Python 82,499行・209ファイル（tests・venv 除く、tools 含む）／テスト 48,102行・262ファイル（12-25 の `081eda52d4` から +1,028行・+896行）。BACKLOG のアクティブ **30件**（DONE との ID の重複なし）。ゲート pytest **3708件通過**・失敗0・skip 5、audit exit 0、rcc NG 0・**WARN 253**。

**2026-12-25 終業の追記**: 済: BASIS-GENERATION-TTM-1・SEGMENT-GROWTH-RULE-1 の公開／質の高い成長株の登録（CRWD・PANW・SNOW・MDB・WDAY・TEAM、HUBS・TTD・NFLX・DASH・ABNB）／LENDING-MODEL 案1（金融を構造的赤字から除く、SOFI は UNDETERMINED、ほか114銘柄の変化0）／残余利益モデルの**併記**（`3bc0fb0170`。メインの理論株価・判定は DCF のまま、`rotce_valuation` を stock.html・report.txt に併記、判定・SCORE・Discord は読まない）／BACKLOG_DONE への移設2件（RESIDUAL-INCOME-MODEL-1 `07cf9b4eb1`・LENDING-MODEL-STRUCTURAL-DEFICIT-MISCLASS-1 `ef2f92a385`）。**未対応**: SOFI の stock.html に空の「🔴 検証失敗:」の欄（案1の副作用で理論株価が −359.72 の参考値になり validation が FAIL。FINDINGS の1行、表示のみ）。**次の作業**: UNIVERSE-REBALANCE-2026Q4-1 の UBER・DUOL・VEEV・PATH と GE → MELI・FIG。アクティブ26。ゲート pytest 3599・audit 0・rcc NG 0（WARN 229）。**終業の数**（`python tools/count_close.py`、コミット `081eda52d4`）: Python 81,471行・205ファイル（tests・venv 除く、tools 含む）／テスト 47,206行・257ファイル。

**2026-12-25 の追記（融資型の扱い）**: LENDING-MODEL は当面案1（金融は構造的赤字の判定から除き、FCF の DCF は参考値、SOFI は UNDETERMINED）を実装、本命の残余利益モデルは RESIDUAL-INCOME-MODEL-1（STEP 0 は docs/architecture/RESIDUAL_INCOME_STEP0.md）。

**2026-12-25 の追記（2回目）**: 質の高い成長株の2回目の5銘柄（HUBS・TTD・NFLX・DASH・ABNB）を登録（次の回: UBER・DUOL・VEEV・PATH と GE、最後に MELI・FIG）。5銘柄とも報告セグメントは1つ。NFLX は10対1の分割を split_history.yaml に追加。既存110銘柄の理論株価・判定の変化0。MU の上書きの理由に10-K の根拠を追記。

**2026-12-25 の追記**: 質の高い成長株の1回目の6銘柄（CRWD・PANW・SNOW・MDB・WDAY・TEAM）を登録（残り11銘柄: HUBS・TTD・NFLX・UBER・DASH・ABNB・DUOL・MELI・VEEV・FIG・PATH）。6銘柄とも報告セグメントは1つで、Koichi の見直し待ちは増えていない（ORCL・MU・PWR・ADP・WYNN のまま）。既存104銘柄の理論株価・判定の変化0、rcc WARN 211→221（新6銘柄の分10件、内訳は BACKLOG の UNIVERSE-REBALANCE-2026Q4-1）。commit 漏れの再発防止として pre-push フック（`scripts/git_hooks/pre-push`、入れ方は START）を足した。12-24 の22:05〜22:40（JST）に壊れた版で走ったワークフローは無く、公開版が壊れていた間〈21:14〜22:16 JST〉の実行も全 success。

**2026-12-24 終業の追記（次の作業の順）**: 機能追加に戻った。済: ADP・LOW・WYNN の登録（UNIVERSE-REBALANCE-2026Q4-1）・ASTS の営業利益（四半期の pretax 法）・収益の段階の規則（直近4点の傾き・古い TTM は区分なし。ASTS・ONDS は 赤字、MTZ は 区分なし）・**種類株の分母の決定**（経済的な持ち分は Class A に交換した株数に直して全部入れる、議決権だけの株は入れない。ASTS 3.30→2.54・BROS は OpCo の持分単位を XBRL の `CommonUnitOutstanding` から取って足す 16.11→12.51。PLTR・SOUN 変更なし、保有の変化0）・`test_macro_outlook.py` の期待値を系列から作る形に。公開は SEC Data Update→HypeCore→TANUKI の読み合いで試算どおり。**次の作業の順**: ① 質の高い成長株の17銘柄の登録（UNIVERSE-REBALANCE-2026Q4-1、CRWD・PANW・SNOW・MDB・WDAY・TEAM・HUBS・TTD・NFLX・UBER・DASH・ABNB・DUOL・MELI・VEEV・FIG・PATH。数銘柄ずつ）→ ② `[[Q4-IMPLIED-BASIS-MIX-1]]`（`[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]` と一緒に STEP 0 から）→ ③ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]` → ④ `[[RCC-CONDITIONAL-WARN-SPLIT-1]]` → ⑤ `[[TEST-ISOLATION-GUARD-1]]`。**Koichi の見直し待ち**: ORCL・MU・PWR・ADP・WYNN のセグメントの成長率（暫定）。**注意**: push の前に `git status` で add し忘れを見る（12-24 に shares_base.py の commit 漏れがあり、直した）。アクティブ24（増減なし）。

**終業の数（2026-12-24 終業〈種類株の分母の公開の後〉、`python tools/count_close.py` の出力、kaihatsu `503a416627`）**: Python **79,405行・197ファイル**／テスト **46,404行・250ファイル**（12-23 終業の 79,109行・197／46,165行・249 から +296行・+239行。足した分は四半期の pretax 法・収益の段階の2規則・種類株の分母・instance の持分単位）。二重の規則の検出器（CHECK-INV-3）は NG 0・WARN 0。rcc は NG 0・WARN 211、pytest 3512件通過・skip 4、audit 0。

**2026-12-23 終業の追記（次の作業の順）**: 済: **PARSER-LAYER3 を閉じた**（段7c-2・7d・7e。`parser.py` 3,336行と検査ログ4種・データ2,200ファイルを削除、銘柄ごとの固定は `ticker_overrides.py` へ。7e の公開は CPRT 23.21→24.35〈TRIM→HOLD〉・LOAR +0.15% だけで本番の入口の試算と一致、保有0変化）・ROIC-PERIOD-MIX-1・手順71。BACKLOG のアクティブは27→24件（PARSER-LAYER3-SINGLE-SOURCE-1・SEC-CHECK-LOGS-READER-1・ROIC-PERIOD-MIX-1 を BACKLOG_DONE へ）。FINDINGS は PARSER-LAYER3・ROIC 由来の12行を「済」に。次の作業の順（このチャットの持ち場＝土台とデータのうち、価格・判定に効くものから）: **①`[[Q4-IMPLIED-BASIS-MIX-1]]`（STEP 0 から）** — Q4 の逆算と TTM の基準が混ざる件で、直近の TTM・理論株価に届く唯一の件（段7c-2 の試算で APLD の TTM 売上が 221.1M→274.7M に動いた。全銘柄の Q4 と TTM に効くので試算は本番の入口から）。 **②`[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]`（①と同時に見る）** — 着手条件が①と一緒に見ること。現状は直近の点に届かず影響なしだが、四半期の純利益 5期の誤り（JOBY・RKLB・AVAV・RCAT）で①の規則と同じ Q4 の逆算に当たるため、別々に直すと二度手間。 **③`[[METHOD-CHANGE-NOTICE-ACCURACY-1]]`** — 値は正しいが、🛠 の内訳（古い形の印・試算の EPS と公開の EPS の食い違い）が誤る。計算方法の変更のたびに読む通知なので、①の公開の前に直しておくと確認が楽。 **④`[[RCC-CONDITIONAL-WARN-SPLIT-1]]`** — WARN の合計が条件つきで出入りし（今日 210→224→207）、「増えた原因」の調べに毎回手間がかかる。値には効かない。 **⑤`[[TEST-ISOLATION-GUARD-1]]`（期限 2028-01-01）** — 日付が進むとテストが落ちゲートが止まる。価格・判定には効かないが、期限があるので最後。 発火待ちは手順68・69 ②・72（`CLAUDE_CODE_START.md`）。

**終業の数（2026-12-23 終業〈段7e の公開の後〉、`python tools/count_close.py --rev d0d5e28a5f` の出力、kaihatsu）**: Python **79,109行・197ファイル**／テスト **46,165行・249ファイル**（段7e の直前 `d13e85ec62` は 82,450行・197／48,147行・256。**−3,341行・−1,982行**。12-19 終業の 82,817行から −3,708行。消した分は parser.py・parser のテスト・検査ログの読み関数）。二重の規則の検出器（CHECK-INV-3）は NG 0・WARN 0。rcc は NG 0・WARN 207、pytest 3495件通過、audit 0。

**2026-12-19 終業の追記（次の作業の順）**: 済: PARSER-LAYER3 段4（年次の PL・EPS・株数91セル、案B）・段5（年次の CF・5セル）・**段6（案A。年次の保持14年・年次BSの Layer3 化・年次の粗利・SPAC の年を規則に・MPWR 買戻し・古い年次ファイル301本の削除。理論株価・判定の変化0、moat_score の変化87銘柄で scope の外0。moat の粗利率は売上の重みの1つの読み方〈JOBY 2023 の歪みのため〉、売上・売上原価・粗利は同じ申告からまとめて置き換える。squash 1 commit `bc22e800be`、読み合い TANUKI 50488603116→HypeCore 50490236622→TANUKI 50490466689）**・`[[PARSER-LAYER3-SPAC-YEAR-1]]` を BACKLOG_DONE へ（台帳に VRT 2018 営業利益の1セルだけ残る）・`[[LAYER3-DA-PARTIAL-CONCEPT-MRVL-1]]`（Layer3 の D&A。範囲は登録の一覧をやめ機械的な判定に。scope 10銘柄、理論株価は FICO +2.3%・CEG +0.7% だけ、判定の変化0。公開の読み合い TANUKI→HypeCore→TANUKI で印は scope だけ・3回目は0）・消せるものの洗い出し（`CLEANUP_CANDIDATES_2026-12-19.md`）と削除（スクリプト9本・関数13か所・同形の写し2種、復元の手がかりは §8）・`02_market_rss.txt`／`RSS_LIST_FILE` の削除（FINDINGS 済）・EXPECTATIONS 179行のパス直し（rcc WARN 233→232）。削除の後に9本のワークフロー（HypeCore・SEC Data Update・SEC Audit・Macro Data・TAIL RSS・Adjusted EPS・Portfolio Snapshot・Market Data Daily・Stonks Silo・Market Pulse）を手で動かして全て成功。1銘柄で動かした回の一覧ファイルは全銘柄の件数が減っていない（`method_change` の印が次の実行で落ちるのは予定の動き）。**次の作業の順**: ① PARSER-LAYER3 段7（parser の廃止）の STEP 0（AVGO 2016・2017 の純資産が Layer3 で −13.6%・−12.5% になった原本の確認、RPO の8セル〈最新年度の理由〉、`reader.get_lt_debt_from_normalized` が最大の期末を取る件〈FINDINGS〉も見る）→ ② `[[SEC-CHECK-LOGS-READER-1]]`（rcc だけが読む検査ログ4種・412ファイル。検査が要るかを決めてから扱いを決める）→ ③ `[[RCC-CONDITIONAL-WARN-SPLIT-1]]`（rcc の WARN の合計に条件つきで出入りするものが混ざる）。決まりを2行足した（`CLAUDE_CODE_PROCEDURES.md` 末尾「手で動かす道具・関数を消すとき」）。アクティブ25（段6の公開と SPAC-YEAR-1 の移設で 26→25）。

**終業の数（2026-12-19 終業〈段6の公開の後〉、`python tools/count_close.py --rev 1d7c9c0574` の出力、kaihatsu）**: Python 82,817行・197ファイル／テスト 48,719行・256ファイル（同日の削除の後の `57065929d1` は 82,640行・197／48,395行・254。段6 の年次の粗利・shell_year_ends・moat_gross_margin で +177行、テスト +324行）。前の記録: （12-18 の 84,518行・206ファイルから −1,878行・−9ファイル。消した分が D&A の規則の追加より大きい。削除の直前 `97361d3999` は 84,683行・206ファイル、削除後の `a7a940d07b` は 82,645行・197ファイル）。

**2026-12-18 終業の追記（次の作業の順）**: 済: `text_kpi_extractor` を `filing_text` の読みに（MD&A の切り出しは1か所）・AVGO/ONDS の TAIL の KPI・DEF 14A の印（`proxy-marks-1`）・EXPECTATIONS-INVESTING-EPIC-1 ③（案A・案B。Grok 11回）・Grok の使用量の記録（`common/ai_usage/`）・TANUKI VALUATION の `timeout-minutes: 40`・PARSER-LAYER3 の段3（年次の定義の違い346セル、scope 28銘柄、理論株価は試算どおり9銘柄が動き判定の変化0、Discord 🛠 は通知の条件に当たらず出なかった）。決まりに1行: 計算方法の変更は通知の条件に当たらなければ 🛠 を出さない。発火待ちは手順68・69 ②・71（12-20 の SEC Data Update・12-21 の TAIL）・72（Grok の使用量の記録、期限 12-22）。**次の順: ① `[[LAYER3-DA-PARTIAL-CONCEPT-MRVL-1]]`（MRVL の年次の D&A が Layer3 でも原本より約10%小さい。DA-TAG-SELECTION-RULES-1 の規則1〜3との関係。同じ形の銘柄は着手のとき全銘柄で見る）→ ② PARSER-LAYER3 段4（案B。`basis_mix.py` を年次に広げる STEP 0 から。改訂718セル）→ ③ 段5〜7（段5 改訂の続き・段6 保持期間の延長・段7 parser の廃止）**。

**2026-12-17 終業の追記（次の作業の順）**: 済: 手順69 ①・70 合格。STONKS-DEFICIT-REALITY-EPIC-1 の③（開示の本文の保存 `common/filing_text/`。27銘柄・240本。MD&A・リスク要因・内部統制の節・DEF 14A）と④のデータの側（`common/risk_marks.py`＝疑義・内部統制の欠陥・ATM。System Health [T]・[U]）、TAIL の ctrl を保存の読みに（内部統制の判定は `assess_controls` の1か所）、節の切れ28節の直し（TAIL-ITEM-CROSSREF-CUT-1）。理論株価・判定の変化0。**画面の作業はすべて UI共通化のチャット**（このチャットは土台とデータ。④の画面は `docs/architecture/RISK_MARKS_UI_MEMO.md` を渡す）。発火待ちは手順68・69 ②、新しく手順71（12-20 の SEC Data Update・12-21 の TAIL の回で [T]・[U]）。**次の順: ① `text_kpi_extractor` の取得を `filing_text` の読みに寄せる**（FINDINGS の残りの1行。MD&A の切り出しの規則が2つある所。TAIL の KPI の出力が前後で変わらないことを確かめる）→ **② `[[EVENT-RISK-UNMODELED-1]]` の本文の印**（DEF 14A の関連当事者・親族・議決権。本文は `filing_text` の DEF 14A〈直近1件〉を読む。出力の一覧に「これから作る読み手」として書いてある）→ **③ `[[EXPECTATIONS-INVESTING-EPIC-1]]` ③**（弱気シナリオ。AI〈Grok〉を使うので、先に費用の見積もり〈回数×長さ〉を出して許可を取る。本文は `filing_text` のリスク要因・MD&A）。ATM の金額の抜き出し（AI）も同じ許可の話。
**2026-12-16 終業の追記（次の作業の順）**: 済: EVENT-RISK-UNMODELED-1（出来事の印）・TAIL の RSS Monitor の修正・PHASE2-CAP（CRWV 33.94→11.02・SELL）・`iv_move`・UI-STORY-REDESIGN-1 段階①・browser_checks の修正・MARKETPULSE-MOVE-POSTMORTEM-EPIC-1（③〜⑤を公開して完了）・DAILY-ENTRY-GAP-1・EXPECTATIONS ②・二重の規則の台帳の直し。発火待ちは手順68・69、12-17 朝に手順70（TAIL の CRWV）。MACRO PULSE・金利は別のチャットが持つ。**次の順: ① Market Pulse の残り**: ~~`[[MARKET-PULSE-NAV-SECTOR-VIEW-1]]` の②（セクター4象限の表示の選択）③（表の色）~~（2026-12-16 済、UI共通化の MARKET PULSE の見直し `b4b290671b` にまとめて公開。BACKLOG_DONE へ移した）→ `[[MARKETPULSE-SENTIMENT-BOUNDS-PIN-1]]` ほか（今は `IDEAS_AND_WATCH.md` にある。着手のときに BACKLOG へ戻す。「8指標のうち5つ以上の張り付きが月3日超」という着手の条件が書いてあるので、この順を優先するなら条件を外すと決めてから）→ **② STONKS の残り**: `[[STONKS-DEFICIT-REALITY-EPIC-1]]` の③（MD&A の本文の保存）④（開示の印。④-3 の人員削減は event_marks で済）・`[[STONKS-PROFITABILITY-ADJUSTED-DISPLAY-1]]`。
**2026-12-15 終業の追記（次の作業の順）**: 済: 手順65 合格（INSTANCE-GAP-ANY-AGE-1・DELL/IOT。12-14 公開）・EXPECTATIONS-INVESTING-EPIC-1 ① 公開（逆算 (a)(b)(c)・金利感応度チェック廃止、理論株価・判定の変化0）・GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1 公開（GROWTH_PREMIUM の判定を廃止、S だけ→TRIM、ほかの変化0、SCORE 画面のカードを消した）。未公開のコードの置き場所は無し。次の順: **① 二重の規則 `growth_bounds`・`ttm_sum` の確認**（12-15 の実測: `growth_bounds` は誤検出で WARN 1〔検出式と `KNOWN_DUPLICATE_RULES` の整理が要る。直す作業は別の依頼〕、`ttm_sum` は 0〔eps・stonks・macro_pulse 等の保存した一覧が古いだけ〕。FINDINGS 12-15 の2行）→ **② EXPECTATIONS ②**（`upside_context` と重なるかを先に確かめる）→ **③ 決めた順番の残り（EVENT-RISK → UI-STORY）**。
**2026-12-12 終業の追記（次の作業の順）**: 12-13 手順63・64 → **12-14 instance-gap-ttm-reach-1 の公開**（merge・scope を道具で作り直し・method_change に IOT・DELL の note・SEC Data Update を手で1回・TANUKI/HypeCore の公開・試算との一致〈SMTC≈41.8・APLD −8.0〉）→ 12-15 手順65（IOT・DELL の 10-Q が instance から読まれ理論株価が試算どおり動く）→ TANUKI-FCF-BASE-SWING-1 の印（`TANUKI_FCF_BASE_SWING_STEP0.md` §7）→ EXPECTATIONS-INVESTING-EPIC-1 ①（`EXPECTATIONS_INVESTING_STEP0.md` §7）→ UI_STORY 案A（`UI_STORY_DESIGN.md` §8）・MACRO PULSE のバックテスト STEP 1（`MACROPULSE_BACKTEST_STEP0.md` §11）。いずれも 12-14 の公開の後。
**次の作業（2026-12-08 終業 更新〈それまでは2026-12-07〉。上から順。確認の中身は CLAUDE_CODE_START.md「次回の確認手順」〈未済のものだけ〉が正）**:
済: 段4a（EPS の純利益を Layer3 に）・段4b（Q4 の逆算を1か所に）を 12-08 に公開（手順58・59 合格）。二重の規則は **4**（2 提出日の選び方・4 TTM・8 β/WACC・9 FCF の基準）
1. **12-09（水）依頼5**: 手順57 の②の2回目（`auto_refresh` が1日数十行以下。合格なら DAILY-BAR-REFRESH-1 を BACKLOG_DONE.md へ）と CEG（`M:CEG` は 12-09 に30日で CRITICAL。Layer3 に入るのが段2 ⑥ の完了条件。手順55b ⑫、取り込みの再確認は 12-13 の SEC_Data_Update の後）
2. **段4 の残り（規則2・4）の STEP 0 の見直し**（`docs/architecture/DUPLICATE_RULES_STAGE4_STEP0.md`）
3. **parser 側の残り**（段3〈年次〉。`[[PARSER-LAYER3-SINGLE-SOURCE-1]]`・`[[LAYER3-QUARTERLY-KNOWN-ERRORS-1]]`）
**段2の束に入れるもの（1か所に列挙。2026-12-04）**: ①古い経路の削除（PARSER-LAYER3 段2a・2b で置き換えた後に使われない旧経路〈DUPLICATE-RULES-ZERO-EPIC-1 段2・目安 12-08〉）②規則2 の付け替え（段2の束。`normalizer.py` の写しも）③`reader.get_fcf_5yr_avg` の削除（規則9で `data_fetcher.py` を `get_fcf_list_with_dates` の平均にしたあと読み手が無い）④用の済んだ `tools/sim` の道具（`step0_rule1_q4_compare.py`（段4a の後に削除。最後の版は 03d7df93c0^ にある）・`step0_rule4_ttm_compare.py`・DAILY-BAR の測定〔`daily_bar_probe.py`〕。比べる道具として残すものは README に書く）⑤構成銘柄から外れた5銘柄（AVB・EQR・KVUE・PSKY・WBD）の `daily/` の退役（FINDINGS 2026-12-04。`daily/` から出すか足なしの印。`--repair-*` の対象を構成銘柄に絞る）⑥[M] の台帳2つの整理（`config/warn_acknowledged.json`〔WARN-60 の ticker+accn〕と `config/system_health_acknowledged.json`〔`M:CEG`〕。FINDINGS 2026-12-04）
**終業の数（2026-12-18 終業、`python tools/count_close.py --rev 97fb2cf90b` の出力、kaihatsu）**: Python 84,518行・206ファイル／テスト 48,235行・253ファイル（12-17 の `c97ec96854` は 83,669行・200／47,757行・250。`annual_layer3.py`・`ai_usage`・`risk_marks` の proxy・弱気シナリオの分）。二重の規則の検出器: `build_output_inventory.py --check` は sec が NG 0・WARN 16・common と tail が NG 0・WARN 0（細部の違いは判定に使わない）、CHECK-INV-3 は NG 0（rcc の出力）。BACKLOG アクティブ **24件**（DONE との ID の重複なし）。rcc NG 0・WARN 233・pytest 3571件通過（失敗0・skip 4）・audit 0。

**終業の数（2026-12-17 終業、`python tools/count_close.py --rev c97ec96854` の出力、kaihatsu）**: Python 83,669行・200ファイル／テスト 47,757行・250ファイル（12-16 の `9375d0ff84` は 83,131行・196／47,480行・248。`risk_marks`・`filing_text` の4ファイルと ctrl の整理の分）。二重の規則の検出器: `build_output_inventory.py --check` は sec が NG 0・WARN 16・common と tail が NG 0・WARN 0（細部の違いは判定に使わない）、CHECK-INV-3 は NG 0・WARN 0（台帳は空。内部統制・疑義・ATM の検出式を common の層に登録し、1か所であることを確かめた）。BACKLOG アクティブ **25件**（DONE との ID の重複なし）。rcc NG 0・WARN 230・pytest 3539件通過（失敗0・skip 4）・audit 0。
**終業の数（2026-12-16 終業、`python tools/count_close.py --rev 9375d0ff84` の出力、kaihatsu）**: Python 83,131行・196ファイル／テスト 47,480行・248ファイル（12-15 の `3162041ba6` は 81,765行・190／46,721行・242。事後分析の4ファイル・`event_marks`・`iv_move` の分）。二重の規則の検出器: `build_output_inventory.py --check` は NG 0・WARN 16（行番号・件数の細部の違い）、CHECK-INV-3 は NG 0・WARN 0（台帳は空）。BACKLOG アクティブ **25件**（DONE との ID の重複なし）。rcc NG 0・WARN 232・pytest 3523件通過（失敗0・skip 4）・audit 0。
**終業の数（2026-12-15 終業、`python tools/count_close.py --rev 3162041ba6` の出力〈= そのときの HEAD〉、kaihatsu）**: Python 81,765行・190ファイル／テスト 46,721行・242ファイル（12-12 の `8724b76d57` は 80,649行・187／46,060行・237。EXPECTATIONS ①の逆算〈common/reverse_growth.py〉・rates の画面・種類株の表紙などの分。GROWTH_PREMIUM の廃止は pipeline.py −64行）。検出器（CHECK-INV）: `build_output_inventory.py --check` は NG 0・WARN 16、CHECK-INV-3 は WARN 1（`growth_bounds`、既知の台帳。`fcf_swing.py` の `CAGR_MAX_SWING` の誤検出で実質 0。FINDINGS 12-15）・`ttm_sum` 0・`implied_growth` は common/reverse_growth.py の1か所。ゲート: pytest 3471件通過（skip 4。`env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py -q -p no:cacheprovider`、`PYTHONUTF8=1`）・`common/sec_data/audit.py` 0・`common/sec_data/report_consistency_check.py --fail-on-ng` NG 0・WARN 232（うち +23 は別セッションの rates 画面の `macro_outlook.json` のキー）。BACKLOG アクティブ 26件。
**終業の数（2026-12-12、`python tools/count_close.py --rev 8724b76d57` の出力、kaihatsu）**: Python 80,649行・187ファイル／テスト 46,060行・237ファイル（12-11 深夜の `d3a3b1ef67` は 80,331行・184／45,819行・234。12-12 は文書と試算だけの日で、増分は 12-11 夜以降の bot ・他の commit によるもの）。BACKLOG アクティブ 26件・rcc WARN 212・pytest 3410（skip 4）・audit 0。
**終業の数（2026-12-11 深夜、`python tools/count_close.py --rev d3a3b1ef67` の出力、kaihatsu）**: Python 80,331行・184ファイル／テスト 45,819行・234ファイル（夜の `133bde4dc0` は 79,317行・178／45,436行・231。浅い段・恐怖の局面・Portfolio の価格の分）。rcc NG 0・WARN 172・pytest 3370件通過（skip 5）。この日の追加: 浅い段（S&P500）の公開（手順63）、FEAR-REGIME-CANDIDATE-SCREEN-1 案1の公開（手順64。起動は TANUKI VALUATION の完了＝Market Pulse の後の連鎖で、F&G はその日の更新後の値）。
**終業の数（2026-12-11 夜、`python tools/count_close.py --rev 133bde4dc0` の出力、kaihatsu）**: Python 79,317行・178ファイル／テスト 45,436行・231ファイル（昼の `6c4b871d4a` は 78,897行・177／45,181行・230。instance_reader・Up-C 判定・UNDETERMINED の理由の分）。rcc NG 0・WARN 172・pytest 3338件通過（skip 4）。この日: ONDS・AVGO の追加、種類株の表紙（21銘柄）、CEG の9月期と理論株価0以下の判定不能、手順55b 合格。次: 12-14 以降の通常の確認（CLAUDE_CODE_START.md の次回の確認手順）。
**終業の数（2026-12-11、`python tools/count_close.py --rev 6c4b871d4a` の出力、kaihatsu）**: Python 78,897行・177ファイル／テスト 45,181行・230ファイル（12-10 夜の `af3bfbed09` は 78,865行・177／45,147行・229。scope の道具に rotce の履歴・profitability の比較を足した分 +32行）。二重の規則（CHECK-INV-3）0・読み手の決まっていない出力 0・rcc NG 0・pytest 3315件通過（skip 4）。DUPLICATE-RULES-ZERO-EPIC-1 は閉じ済み、続きの profitability・rotce の窓も ID -6 で公開し手順62 に合格。アクティブ23件（TANUKI-PIPELINE-HANG-1 を登録のみで追加）。次の作業: 機能の追加に入れる（`CHAT_RULES.md`「開発の大義」）。確認待ちの手順なし
**終業の数（2026-12-10 夜、`python tools/count_close.py --rev af3bfbed09` の出力、kaihatsu）**: Python 78,865行・177ファイル／テスト 45,147行・229ファイル（同日昼の `d315defe4d` は 78,741行・177／45,071行・228。前年同期の共通の関数・EPS の窓・sim と scope の道具の拡張で +124行）。二重の規則（CHECK-INV-3 の検出器）**0**（12-08 は4。検出式を広げて見つかった `profitability`・`rotce` の窓は FINDINGS）・読み手の決まっていない出力 0・rcc NG 0・WARN 166・pytest 3311件通過（失敗0・skip 4）。DUPLICATE-RULES-ZERO-EPIC-1 は閉じた（BACKLOG_DONE.md）。次の作業: `method-change/ttm-windows-profitability-rotce`（試算まで済み・scope 案 IONQ・RCAT・SOUN）の公開の判断
**終業の数（2026-12-10、`python tools/count_close.py --rev d315defe4d` の出力、kaihatsu）**: Python 78,741行・177ファイル／テスト 45,071行・228ファイル（12-08 は 78,651行・177／44,950行・226。規則2・4・8・9 で共通の関数を足した分が写しを消した分を上回り +90行）。二重の規則（CHECK-INV-3 の検出器）**1**（12-08 は4）・rcc NG 0・WARN 167・pytest 3305件通過（失敗0・skip 4）。EPIC の終わりの条件（二重0）は未達。残りは EPS ANALYZER の TTM
**終業の数（2026-12-08、`python tools/count_close.py` の出力、kaihatsu `a990d54729`）**: Python 78,651行・177ファイル／テスト 44,950行・226ファイル（12-07 は 78,574行・178／44,874行・223）。BACKLOG のアクティブ **27件**（機械カウント）。二重の規則（CHECK-INV-3 の検出器）**4**（12-07 は5）・rcc NG 0・WARN 173・pytest 3296件通過（失敗0・skip 4）
**終業の数（2026-12-07、`python tools/count_close.py` の出力、kaihatsu `225e77ab4c`）**: Python 78,574行・178ファイル／テスト 44,874行・223ファイル（12-04 は 78,969行・182 → 段2の束の削除で −395行・−4）。ブランチ `eps-layer3-q4-stage4a` の数は公開の後に kaihatsu の数になる。BACKLOG のアクティブ **27件**（機械カウント）。二重の規則（CHECK-INV-3 の検出器）5・rcc NG 0・WARN 175・pytest 3289件通過（失敗0・skip 4）
**終業の数（2026-12-04、`python tools/count_close.py` の出力、kaihatsu `0b522c1f98`）**: Python 78,969行・182ファイル／テスト 44,634行・222ファイル（12-01 夜 78,888行・181 から +81行）。`daily-bar-refresh-1` の最後のコミット `b731ad391c` では Python 79,170行・183ファイル／テスト 44,850行・223ファイル（kaihatsu への公開の後に kaihatsu の数になる）。BACKLOG のアクティブ **26件**（機械カウント。✅ 付きの移し忘れ 0）。二重の規則（CHECK-INV-3 の検出器）5・rcc WARN 175
**（旧）次の作業（2026-11-27 終業 更新〈それまでは2026-11-23〉。2026-12-04 に上へ置き換えた。記録として残す）**:
1. **11-28（土）朝**: daily_guard の確かめ（手順48⑦。^N225 の `jpx_only` の取り直しの回が走り、下流を起動していない）→ 手順47〜54（47＝STONKS ① の定時の後の確認、48〜54＝MARKETPULSE-REVIEW-EPIC-1 の順1〜6・2-b の確認）→ `[[STONKS-DEFICIT-REALITY-EPIC-1]]` ② の公開（11-30 までに）→ 手順48〜54 が合格したら `[[MARKETPULSE-REVIEW-EPIC-1]]` を BACKLOG_DONE.md へ移設
2. **11-30（月）朝**: 手順44・45（`[[EARNINGS-REFLECTION-LAG-1]]`・`[[TANUKI-GUIDANCE-REVISION-BLIND-1]]` の11-29 日曜の分）・② の2回目の確認
3. **12-01（火）**: 段2（2a＋2b）の公開（`[[PARSER-LAYER3-SINGLE-SOURCE-1]]`。ブランチ `parser-layer3-stage2a`〈`37d45f7310`〉。②の2回目の確認の後。手順は `docs/architecture/PARSER_LAYER3_STAGE2_STEP0.md` §2c。11-29 の SEC_Data_Update で `quarterly_*.json` が変わるので、データの commit が衝突したらコードだけ残して `quarterly_bs.py` で当て直す）
4. 以降: `[[STONKS-DEFICIT-REALITY-EPIC-1]]` の③④（`SEC_USER_AGENT_EMAIL` が要る）→ `[[HYPECORE-MARKET-WIDE-DRAWDOWN-1]]` → `[[FED-POLICY-PAGE-1]]`・`[[MACROPULSE-RECESSION-SCORE-STEPS-1]]` の残り → `[[STAGE-V2-ROLLOUT-1]]` の③④ → `[[UNIVERSE-REBALANCE-2026Q4-1]]` の修正（HON・ASTS）と登録。`[[OUTPUT-INVENTORY-COMMON-LAYER-1]]` の残り（`stock.html` の書き手なし7キーの表示の削除）
5. 急がない・いつでも: 今の版のとおり（`[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]`・`[[UNIVERSE-TWO-TIER-1]]`・`[[EXPECTATIONS-INVESTING-EPIC-1]]`・`[[BANK-ACL-MACRO-SIGNAL-1]]`ほか優先度 低。手順33は `SEC_USER_AGENT_EMAIL` を置いた回。手順9・`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]` の5/8〜8/8。手順29は2027-11ごろ）
**注記（2026-11-27）**: 未公開のコードの置き場所は**ブランチ `parser-layer3-stage2a` の1つ**（段2a＋2b、`37d45f7310`、公開は12-01）。**段2a（parser-layer3-stage2a）の公開は、STONKS ② の2回目の確認（手順55、11-30〈月〉朝）が合格した後の日に行う。予定は 12-01〈火〉**（予定の日付は変えない・前提条件を足しただけ、2026-11-28）。`wt_nc`（`profitability-noncash`）は2026-11-28に片付け済み。FINDINGS の束ねの候補: EPS ANALYZER の `diluted_shares_used` と `shares_by_end` のずれ（38期）・`config/sector_master.json` の rules の写し

**（旧）次の作業（2026-11-23 更新〈それまでは2026-11-16 終業〉。2026-11-27 終業に上へ置き換えた。記録として残す。確認の中身はCLAUDE_CODE_START.md「次回の確認手順」〈未済のものだけ〉が正。履歴は`docs/history/CLAUDE_CODE_START_HISTORY.md`、手順・決まりは`CLAUDE_CODE_PROCEDURES.md`）**:
1. （済 2026-11-26）手順46（UPSIDE の2回目。82銘柄とも印0件・理論株価は11-25の公開値と同じ）→`[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]]`をBACKLOG_DONE.mdへ移設。（済 2026-11-25）手順42（SEC-RETAG-RECONCILE-1-1の2回目。82銘柄とも印0件・DOCN 58.99・判定変化0）→`[[SEC-RETAG-RECONCILE-1]]`をBACKLOG_DONE.mdへ移設。手順41は11-29の回だけ残る。**次の確認: 手順43**（POINT-IN-TIMEの(4)の公開の後、Market Data Weeklyの後に倍率の履歴の直近12か月が動かないこと）
2. （済 2026-11-23）`[[UNIVERSE-REBALANCE-2026Q4-1]]`の削除（14銘柄を`status=retired`・専用のデータ・設定を削除、残る82銘柄の理論株価・判定の変化0、STONKSは24→17）。確認は手順41。**修正（HON・ASTS）・登録は後**（件は閉じない）
3. （済 2026-11-24 公開）`[[SEC-RETAG-RECONCILE-1]]`（ID `-1-1`、scope 5銘柄、DOCN +2.7%・判定0・保有0・stage 0、確認は手順42）→ （済 2026-11-25 公開）`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`の(4)（`pit-4`を統合 `182a82a42d`・データ `5cde1fe3f3`。`current`の行は前後同じ、直近12か月で動くのはBKNG・CRWV・KLAC・MSCI・NOW・RCATの6銘柄で最大0.03%、理論株価・判定・stageの変化0、stageのラベル変化は2025-11より前の37件のみ。NVDAの古い月は25.2B、CRWVの2025-11〜2026-02は497.886M。method_changeは登録しない）。(1)〜(4)が全部済んだので、手順43の後に`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`を移設する
4. 買いの判断に効く件のSTEP 0【Opus】: （`[[EARNINGS-REFLECTION-LAG-1]]`は2026-11-25に案Bを公開済み〈印はNVDA・CEG。案Aは`[[SEC-FILING-WATCH-WEEKDAY-1]]`でIDEASへ。確認は手順44＝11-30朝、済んだらBACKLOG_DONEへ移設〉）→ （`[[TANUKI-GUIDANCE-REVISION-BLIND-1]]`は2026-11-25に案1を公開済み〈成長率と予想の差の表示。確認は手順45＝11-30朝、済んだらBACKLOG_DONEへ移設〉）→ （`[[TANUKI-UPSIDE-MAGNITUDE-INFLATED-1]]`は2026-11-25にSTEP 0済み、決定待ち〈割引率Rm固定10%・成長率・phase1の年数。`UPSIDE_MAGNITUDE_STEP0.md` 6-1〜6-3〉）。**6-1・6-2は2026-11-25に公開済み**（古さの印・β込み上昇余地・逆算した成長率。確認は手順46。残りは2026-11-25に公開済み〈ID `TANUKI-UPSIDE-MAGNITUDE-INFLATED-1-1`＝逓減をメインにも渡す＋phase1の年数7年上限、scope 22銘柄。2回目の確認は手順46＝11-26朝、済んだらBACKLOG_DONEへ移設。`UPSIDE_MAGNITUDE_STEP0.md` §7〉）。買いの判断に効く3件のSTEP 0は済み。**次は5番 `[[STONKS-DEFICIT-REALITY-EPIC-1]]` の①**
5. `[[STONKS-DEFICIT-REALITY-EPIC-1]]`の①は**2026-11-26に公開済み**（ブランチ`stonks-runway-ttm`を統合 `f7b9d04284`、ID `-1-1`、scope 17銘柄。理論株価・判定・funda・stageの変化0。SOUN 24.2→19.3か月・IONQ SAFE→WATCH〔総合 10x_CANDIDATE→PROMISING〕・SOFIは対象外。確認は手順47＝**11-28朝**の定時の後〈11-26 は感謝祭でNYSE休場のため連鎖が11-27朝に動かない〉）。①の確認（手順47）は2026-11-28に合格。**②も2026-11-28に公開済み**（`3bc782822d`、ID `-2`、scope 1銘柄〔SOUN〕。理論株価・判定・funda・stageの変化0、SOUN PREDICTED→TOO_FAR。確認は手順55＝11-30朝。worktree `wt_nc`は片付け済み）。③④は残す。公開の手順は`docs/architecture/STONKS_DEFICIT_REALITY_STEP0.md` §5-4
6. 画面・市況: `[[MARKETPULSE-REVIEW-EPIC-1]]`は**STEP 0と決定（2026-11-27）済み**（`docs/architecture/MARKETPULSE_REVIEW_STEP0.md`。順は 型L→型E→型S→型P→2-c→2-a、1-aは日付の表示・鮮度の監視だけ、買いの主はBUYチェックリスト、履歴は作り直さず切り替えた日から新基準＋画面に基準の変更の線）。**順1（型L: 日付・鮮度）は2026-11-27に実装済み**（`common/value_freshness.py`＝値の日付と鮮度の判定の1か所を Market Pulse の data_quality・画面の値ごとの日付と「古い」の印・System Health [Q]・MACRO PULSE の `05_liquidity.csv`〔`sp500_asof`・`hy_spread_asof`〕が読む。^N225の行が翌朝の定時にも入らない原因＝Yahooの日足の終値が引けの約39時間後になって入る構造上の遅れ＋米国の休場日・終値がそろった日は日経の取り直しの起動が止まっていた→`daily_guard`が期待する日本の取引日の行が未保存なら起動。理論株価・判定・funda・stageへの影響なし）。確認は手順48。**順2（型E）も2026-11-27に実装済み**（段階5・7の文言を「SPYより相対的に強い」＋業種の実際の騰落、段階8の題名、BUYチェックリスト②の文言を閾値から、AIの入力に点数と寄与〈MACRO PULSEの週次AI解説・Market Pulseのセンチメント内訳〉。確認は手順49）。**順3（型S）も2026-11-27に実装済み**（`comments_history`〈ファイルの56%〉は別のファイルに移さず持たない形に: 各エントリのsummaryの複製で、130エントリすべてで作った履歴と一致。画面が前のエントリから作る。13.2MB→7.2MB・読み込み921〜1003→611〜657ms・画面の表示は197/197同じ。確認と旧キーの読みの撤去は手順50。残りの`latest.json`・古いエントリのtrailも同日に実装済み〈trailは日足から作り直せることを197エントリで確認して消した、`headlines`は訳・判定が積み足しに無いので残した、indentはそのまま。STEP0 §8-5〉）。**順4（型P）のSTEP 0も2026-11-27に済み**（STEP0 §9: 補間は点の飛びを小さくするが行き来を減らすのはヒステリシス。決めてほしいこと(a)〜(f)）。**順4（型P）も同日に実装済み**（`common/step_rules.py`・MACRO の補間L=3と局面2pt・セクター象限0.5・BUY発動の出30・`basis`と画面の縦線。確認は手順51）。**順5（2-c）も同日に小さい直しを実装済み**（画面の段階8でBUYチェックリストを主・自前のシグナルとTech Pulseを参考に、文言は`rule_text`。確認は手順52）。**決めてほしいこと (a)〜(d)**（STEP0 §11: BUYのHYの点の補間・クレジットの中立帯・自前シグナルの閾値・2-dの上下限。推奨はいずれも「今は入れない」）の後に、次は順6（2-a: 段階8の見出しと条件の見直し）→**(a)〜(d)は決定済み**（(b)のクレジットの文言は実装済み、(d)の2-dは後回しでBACKLOGに残す）。**順6（2-a）も2026-11-27に小さい直しを実装済み**（段階8に「下位10%」「重ならない件数」の列。5・20営業日後の窓の重なりで有意に見える2区分は重ならない件数だと有意でない。判定は変えず。確認は手順53）。**順6の決定（zを重ならない件数で計算し直す・見出しと1営業日後は変えない）も同日に実装済み**。2-dは[[MARKETPULSE-SENTIMENT-BOUNDS-PIN-1]]（IDEAS_AND_WATCH）へ移した。**2-b（セクター象限の基準をSPY→RSP、履歴は作り直さず切り替えた日から・画面に線）と段階8の件数不足の重ならない件数での判定も同日に実装済み**（STEP0 §13。11/20の再計算で Strong 9→5＝試算と同じ。TANUKI・HypeCoreは象限・watch_listを読まない。確認は手順54）。**EPICに残りは無く、手順48〜54は2026-11-28に49⑤・51④（MACRO の週次）を除いて合格。その2つが済んだら BACKLOG_DONE.md へ移設****。`[[HYPECORE-MARKET-WIDE-DRAWDOWN-1]]`はEPICの外（計算方法の変更の手順で別に）。`[[MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1]]`は日付・鮮度の部分が順1、局面の判定の揺れは`[[FED-POLICY-PAGE-1]]`の影響範囲。11-22メモの3件は登録済み（2026-11-27: `[[FED-POLICY-PAGE-1]]`・`[[MACROPULSE-RECESSION-SCORE-STEPS-1]]`）
7. 急がない: `[[PORTFOLIO-PRICE-WEEKLY-STALE-1]]`・`[[UNIVERSE-TWO-TIER-1]]`・`[[EXPECTATIONS-INVESTING-EPIC-1]]`・`[[BANK-ACL-MACRO-SIGNAL-1]]`ほか優先度 低
8. 手順33（SECの原本。ASTS・PLTR・SOUNの表紙・IONQ）は、`SEC_USER_AGENT_EMAIL`を置いた回に行う
9. いつでも・起きた回: 手順9（RSS 取得エラー）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8。手順29は2027-11ごろ
**注記（2026-11-16→2026-11-23に更新）**: 未公開のコードの置き場所は**無い**（PARSER段1・CONTINUITY・DILUTION・DEFICIT・MULTIPLES・TANUKI-SHARESは2026-11-23までに全部公開済み。ブランチ`tanuki-calc-continuity-1`・`dilution-unify-1`・`deficit-quality-adopt-1`・`multiples-adopt-1`・`tanuki-shares-single-source-1`は役目を終えた）。Layer3はその場で計算されるため、定義のコードをpushするとそのまま公開になる（FINDINGS 2026-11-11）。モデルの使い分けは`CHAT_RULES.md`「モデルの使い分け」（依頼文の見出しの【Opus】【Sonnet】）

**（旧）次の作業（2026-11-16 終業 更新〈それまでは2026-11-12 終業〉。2026-11-23 に上へ置き換えた。記録として残す）**:
1. 11-19（木）: **DEFICIT-QUALITY-ADOPT-1は2026-11-19に公開済み**（ID `なし`＝method_changeには登録しない〈表示だけ。STEP 0の決定〉。kaihatsu `0588f76434`〈コード52cc737eab・27ae0c1de3、データ・一覧0588f76434〉。Stonks `44504887950`→TANUKI `44504892126`〈Stonksの完了で`44505527538`も自動〉→HypeCore `44509816077`→TANUKI `44510125547`。試算は理論株価・判定・funda・stageの変化0〈96銘柄、scope 94はキーの出入りだけ〉。STONKSの対象24銘柄で出入りなし、`op_breakeven_*` 24銘柄・`gaap_breakeven_*` 0、`latest.json`から`breakeven_*`が消え`structural_deficit_kind` 18銘柄、印0件）。確認は手順37、移設は2回目の確認の後。次は MULTIPLES → TANUKI-SHARES（各々の前に前の公開の上にrebaseして試算し直す）。11-17（火）: 手順34の11-17朝の分は合格・**`[[TANUKI-CALC-CONTINUITY-1]]`は2026-11-17に公開済み**（確認は手順35、移設は2回目の確認の後）。次は 以降1日1件: DILUTION → DEFICIT → MULTIPLES → TANUKI-SHARES（手順33のSECの原本の確認はSHARESの公開の前）。各々の前に、前の公開の上にrebaseして試算し直し、決定(a)の一覧を作る。順・衝突・段取りは`docs/architecture/PUBLISH_REHEARSAL_2026-11.md`のとおり。移設は各々の2回目の確認の後
2. 公開の列の後: `[[SEC-RETAG-RECONCILE-1]]`（STEP 0はAPPのD&Aの落ちから）→ `[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`の(4)（倍率の履歴の株数をas-ofに）→ `[[PARSER-LAYER3-SINGLE-SOURCE-1]]`の段2以降（**段2（2a＋2b）は2026-11-27にブランチ`parser-layer3-stage2a`へ実装済み・kaihatsuへ未公開**: 置き換え979セル〈681＋298〉、理論株価・判定・stage変化0、保有±0.0%、rcc NG 0。**公開は12-01〈火〉の依頼文で、②の2回目の確認〈11-29日曜の連鎖〉の後**。手順と、データのcommitが衝突したらコードだけ残して`quarterly_bs.py`で当て直す点は`PARSER_LAYER3_STAGE2_STEP0.md` §2c。EPS ANALYZERの`diluted_shares_used`のずれ38期はFINDINGS〈束ねの候補〉）
3. `[[STAGE-V2-ROLLOUT-1]]`の③④（§0での使い道・点数・TRIM/SELLの条件、Vの株数）→ `[[OUTPUT-INVENTORY-COMMON-LAYER-1]]`（**common直下の段階は2026-11-27に実装済み**〈出力8・ファイルを書かない部品17・CHECK-INV-7、rcc NG 0〉。残りは`stock.html`の書き手なし7キーの表示の削除〈画面の変更〉）→ `[[TEST-ISOLATION-GUARD-1]]`（低。2028-01-01までに）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]`（低）【Opus】。②12か月の並びの評価は2027-11ごろ（次回の確認手順29）
4. **MULTIPLES-ADOPT-1は2026-11-20に公開済み**（ID・method_changeなし。理論株価・判定・funda・timing・stage変化0、Fフラグ反転10銘柄、V=yf_fallback）。旧キー読みは2026-11-20に外し済み。次は手順39（2回目の確認）。残りの公開は TANUKI-SHARES-SINGLE-SOURCE-1 と TANUKI-CALC-CONTINUITY-1
5. いつでも・起きた回: 手順9（RSS 取得エラー）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8


**（旧）次の作業（2026-11-12 終業。2026-11-16 終業に上へ置き換えた。記録として残す）**:
1. （2026-11-16 済）手順30〜32。`[[SECTOR-MASTER-ADOPT-1]]`はBACKLOG_DONE.mdへ移設（アクティブ14→13）。`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`は移設せず(4)（倍率の履歴の株数をas-ofに）を足した。着手は公開の列（MULTIPLES・SHARES）の後【Sonnet】
2. 未公開3つの公開【Opus】（**PARSER段1は2026-11-16に公開済み**。確認は手順34）。順は **CONTINUITY → DILUTION → DEFICIT**（その後 MULTIPLES・TANUKI-SHARES）。各々の前に、前の公開の上にrebaseして試算し直し、決定(a)の一覧を作る。手順は各STEP 0の文書の末尾（ブランチ`tanuki-calc-continuity-1`・`dilution-unify-1`・`deficit-quality-adopt-1`）。DEFICITは公開の前に`python common/profitability.py --all`、`method_change.json`に登録しない
3. `[[MULTIPLES-ADOPT-1]]`のSTEP 0【Opus】（公開は未公開の4つの後。STEP 0は先に進めてよい）
4. `[[STAGE-V2-ROLLOUT-1]]`の③④（§0での使い道・点数・TRIM/SELLの条件、Vの株数）→ `[[OUTPUT-INVENTORY-COMMON-LAYER-1]]`（優先: 中）→ `[[TEST-ISOLATION-GUARD-1]]`（低。2028-01-01までに）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]`（低）【Opus】。②12か月の並びの評価は2027-11ごろ（次回の確認手順29）
5. いつでも・起きた回: 手順9（RSS 取得エラー）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8
**注記（2026-11-12）**: 未公開のコードの置き場所は4つ（段1は`git revert`で戻してあり、残り3つはブランチでkaihatsuには無い）。Layer3はその場で計算されるため、定義のコードをpushするとそのまま公開になる（FINDINGS 2026-11-11）。モデルの使い分けは`CHAT_RULES.md`「モデルの使い分け」（依頼文の見出しの【Opus】【Sonnet】）

**（旧）次の作業（2026-11-11 終業。2026-11-12 終業に上へ置き換えた。記録として残す）**:
1. 11-12（木）朝: 手順30（`[[SECTOR-MASTER-ADOPT-1]]`の印が定時の実行で付かないこと。付かなければBACKLOG_DONE.mdへ移設、アクティブ13→12）【Sonnet】
2. 11-15（日）〜11-16: 手順31（`[[PARSER-LAYER3-SINGLE-SOURCE-1]]`段0の次の定時の確認）→ 段1の公開【Opus】。段1の実装は公開の時までrevert済み（`PARSER_LAYER3_STAGE1.md` §4: `0544696ddc`→`1ebce36a25`の順にrevertの戻し→出力の一覧→派生ファイル→`sim.py scope --write`→TANUKI→HypeCore→TANUKI）
3. `[[TANUKI-CALC-CONTINUITY-1]]`の公開【Opus】: ローカルブランチ`tanuki-calc-continuity-1`を段1の公開の後にrebase→段1の上で試算し直し→決定(a)の一覧→公開（`TANUKI_CALC_CONTINUITY_STEP0.md` §6）
4. `[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`: 実装済み（2026-11-12。(1) 日足の割り戻し `common/market_data/split_reconcile.py`＝Market Data Weeklyの段・APH・CTVAの2銘柄を割り戻し、(2) HONの `price_factor 0.9535` を台帳に、(3) 案A〈コード変更なし〉。`POINT_IN_TIME_STEP0.md`）。残りは次回の確認手順32（Market Data Weeklyの定時の実行で2回目が0件）が済んでからBACKLOG_DONE.mdへ移設【Sonnet】
5. `[[DEFICIT-QUALITY-ADOPT-1]]`・`[[DILUTION-DEFINITION-UNIFY-1]]`・`[[MULTIPLES-ADOPT-1]]`【Opus】
6. `[[STAGE-V2-ROLLOUT-1]]` の③④（§0での使い道・点数・TRIM/SELLの条件、Vの株数）【Opus】。②12か月の並びの評価は2027-11ごろ（次回の確認手順29）
7. `[[OUTPUT-INVENTORY-COMMON-LAYER-1]]`（優先: 中）→ `[[TEST-ISOLATION-GUARD-1]]`（低。2028-01-01までに）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]`（低）
8. いつでも・起きた回: 手順9（RSS 取得エラー）、手順15（TAILのレビューの後、期限11-30）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8
**注記（2026-11-11）**: 未公開のコードの置き場所は2つ（段1は`git revert`で戻してあり、CONTINUITYはローカルブランチ）。Layer3はその場で計算されるため、定義のコードをpushするとそのまま公開になる（FINDINGS 2026-11-11）。モデルの使い分けは`CHAT_RULES.md`「モデルの使い分け」（依頼文の見出しの【Opus】【Sonnet】）

**（旧）次の作業（2026-11-11 束ねの後。2026-11-11 終業に上へ置き換えた。記録として残す）**:
1. `[[SECTOR-MASTER-ADOPT-1]]` の段3（金融。11-08のSICの保存は済み、Vは金融から外れた）・段4（EPS ANALYZERの区分。別の計算方法の変更）【Opus】
2. `[[PARSER-LAYER3-SINGLE-SOURCE-1]]`【Opus】（2026-11-11 束ねで登録、優先: 高）
3. `[[TANUKI-CALC-CONTINUITY-1]]`【Opus】（同、優先: 高）
4. `[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`【Opus】（同、優先: 中。`[[MULTIPLES-ADOPT-1]]`と`[[STAGE-V2-ROLLOUT-1]]`の切り替えより前）
5. `[[DEFICIT-QUALITY-ADOPT-1]]`・`[[DILUTION-DEFINITION-UNIFY-1]]`・`[[MULTIPLES-ADOPT-1]]`【Opus】
6. `[[STAGE-V2-ROLLOUT-1]]` の③④（§0での使い道・点数・TRIM/SELLの条件、Vの株数）【Opus】。①並行計算は2026-11-06に開始、②12か月の並びの評価は2027-11ごろ（次回の確認手順29）
7. `[[OUTPUT-INVENTORY-COMMON-LAYER-1]]`（優先: 中）→ `[[TEST-ISOLATION-GUARD-1]]`（低。2028-01-01までに）→ `[[METHOD-CHANGE-NOTICE-ACCURACY-1]]`（低）
8. いつでも・起きた回: 手順9（RSS 取得エラー）、手順15（TAILのレビューの後、期限11-30）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8
**注記（2026-11-11）**: 束ね（`docs/architecture/BUNDLING_2026-11-11.md`）で根治策6件を登録した（実装は許可されていない）。モデルの使い分けは`CHAT_RULES.md`「モデルの使い分け」（依頼文の見出しの【Opus】【Sonnet】）。11-06の使用量の注記は、枠が戻ったかをチャット側が判断する

**（旧）次の作業（2026-11-06 終業の2回目。2026-11-11 束ねの後に上へ置き換えた。記録として残す）**:
1. 11-07（土）: 手順26の残り（MACRO PULSEの週1回の回の`05_fed_context.csv`の`fomc_date_source`）【Sonnet】
2. 11-08（日）: SEC_Data_Updateの後に手順5（V）・手順25（cf_lines）・手順28（業種のマスターのSIC・各部品の作り直し）【Sonnet】
3. 束ね【Opus】（FINDINGS.mdの未登録の行、`docs/common/`の出力が出力の一覧のどの段階にも入らない件を優先）
4. `[[SECTOR-MASTER-ADOPT-1]]` の段3（金融。11-08のSICの保存の後）・段4（EPS ANALYZERの区分。別の計算方法の変更）【Opus】。段5・段1・段2は2026-11-06に公開済み
5. `[[DEFICIT-QUALITY-ADOPT-1]]`・`[[DILUTION-DEFINITION-UNIFY-1]]`・`[[MULTIPLES-ADOPT-1]]`【Opus】
6. `[[STAGE-V2-ROLLOUT-1]]` の③④（§0での使い道・点数・TRIM/SELLの条件、Vの株数）【Opus】。①並行計算は2026-11-06に開始、②12か月の並びの評価は2027-11ごろ（次回の確認手順29）
7. いつでも・起きた回: 手順9（RSS 取得エラー）、手順15（TAILのレビューの後、期限11-30）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8
**注記（2026-11-06）**: 週の使用量が91%に達したため、判断の要る作業（上の3以降）は枠が戻るまで止める。1・2はSonnetで進めてよい。モデルの使い分けは`CHAT_RULES.md`「モデルの使い分け」（依頼文の見出しの【Opus】【Sonnet】）

**（旧）次の作業（2026-11-06 終業の1回目。2026-11-06 終業の2回目に上へ置き換えた。記録として残す）**:
1. 11-07（土）: 手順26の残り（MACRO PULSEの週1回の回の`05_fed_context.csv`の`fomc_date_source`）
2. 11-08（日）: SEC_Data_Updateの後に手順5（V）・手順25（cf_lines）・手順28（業種のマスターのSIC・各部品の作り直し）。続いて束ね（FINDINGS.mdの11-03〜11-05の15行）
3. `[[STAGE-V2-ROLLOUT-1]]` の並行計算（定義v2は2026-11-06に確定。定義v2のstageを今の定義と並べて毎月記録、公開の値は変えない。寄せる件を待たずに始める。12か月の並びの評価は2027-11ごろ）
4. 寄せる件4つ（`[[SECTOR-MASTER-ADOPT-1]]`・`[[DEFICIT-QUALITY-ADOPT-1]]`・`[[DILUTION-DEFINITION-UNIFY-1]]`・`[[MULTIPLES-ADOPT-1]]`）
5. いつでも・起きた回: 手順9（RSS 取得エラー）、手順15（TAILのレビューの後、期限11-30）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8

**終業の数の数え方の固定（2026-12-02）**: `tools/count_close.py`（リポジトリのスクリプト1本）の出力だけを使う。範囲は1つ: **git で追跡している `.py` のうち `venv/`・`tests/`（パスに `/tests/` を含むものも）・`test_*.py` を除いたもの。`tools/` は含める**。行数は指定したコミットの blob を改行で区切った数（`wc -l` と同じ）。作業ツリー・未 commit・手元の一時ファイルは入らない。以後の報告の行数（Python・ファイル数・テスト）はこの出力を引く（`python tools/count_close.py [--rev <commit>] [--date YYYY-MM-DD]`）。同じスクリプトで数え直した値:

| 時点 | コミット | Python（本番側） | ファイル | テスト | 以前の記録 |
|---|---|---|---|---|---|
| 11-03 終業 | `920e5cf8e1` | 71,330行 | 145 | 38,235行・166 | 71,323行（一時の数え方。+7行） |
| 11-28 00:00 JST の時点 | `31750a14a1` | 78,346行 | 178 | 43,286行・208 | — |
| 11-28 終業 | `ad01bafb1b` | 78,946行 | 179 | 43,854行・214 | 78,939行（+7行） |
| 11-30 夜（規則7） | `b0c4de9f92` | 78,592行 | 178 | 44,362行・219 | 78,592行（同じ） |
| 11-30 夜2（しきい値の後始末） | `f9faf735ab` | 78,617行 | 178 | 44,398行・220 | 78,617行（同じ） |
| 12-01 夜 | `8fc0895a97` | 78,888行 | 181 | 44,613行・221 | 78,888行（同じ） |

（11-30・12-01 の記録は、同じ範囲〔tools 含む〕で数えていたので一致。11-03・11-28 の記録は一時の数え方で +7行ずれていた。ファイル数も同じ範囲で 11-03 は 145）。11-28〜12-01 の増減: +542行（11-28 00:00 JST → 12-01 夜。規則7・段2a のコード・`tools/sim` の測定の道具 3本・STEP 0 の比較スクリプト2本が主）。

**2026-11-30 夜2（しきい値の後始末）**: ①`sell_tech` の −20 を `upside_is_rich()`（帯の `rich`）に置き換え、BUY の20・TRIM の −30・割高の逆算の −50 に名前を付けて `UPSIDE_GATES` として `UPSIDE_BANDS` と同じ場所に置いた。classify の WATCH と matrix の象限（4か所）は `upside_is_positive()`（帯の `positive`＝0%以上）。`report.txt` の凡例は表から作る（BUY>10% の誤りを直した）。②**0の境目を揃えた**（WATCH `> 0`→`>= 0`。ちょうど0の銘柄だけ変わる）。計算方法の変更の手順に当たるので試算: 82銘柄の `upside_percent` で旧の6つの比較と新の6つが全部一致、`upside == 0` の銘柄 0 → 変わる銘柄 0。`config/method_change.json` に `DUPLICATE-RULES-ZERO-EPIC-1`・scope 0（`method_change_scope.py` の snapshot 2回・diff → 銘柄 0）を残した（印は付かない）。試算は最新の latest.json の入力に旧・新の規則を当てたもので、TANUKI の全実行ではない（比較の入力が `upside_percent` だけで、境目が変わるのは入力が0ちょうどのときだけ、のため）。③**検出式（CHECK-INV-3）の二重の規則は 6→5**: `valuation_threshold` の誤検出4行に理由つきの `skip_line`（upsideBeta・upside_percent_beta＝β込みの参考値の符号、X_MAX_CLIP＝散布図の軸の上限、`>=0?'+'`＝+の表記）を足し、当たるファイルが `pipeline.py` の1つになった（`scripts/inventory/inventory_layers.py`・`inventory_analysis.py` の `skip_line`）。**以後、終業の数の二重の規則は検出式の数を正とする（資料の表は参考）**。残り5: Q4の逆算・TTM・提出日の選び方（同じ期の値が複数あるときの選び方）・FCFの基準の選び方・β・WACC。**終業の数（検出式）**: 二重の規則 5、Python 78,617行・178ファイル（tests・venv を除く）、rcc WARN 175・NG 0、pytest 3252件通過・skip 4。

**2026-11-30 夜の記録（規則7 `b0c4de9f92` の後）**: ①**事例37 の例外**: 規則7 の実装で、`docs/value-monitor/tanuki_valuation/data/{T}/latest.json` の82件に `upside_band` を**手で書き足してcommitした**（事例37は「確認のために手元で作り直した出力をcommitしない」）。理由: 画面（tanuki_score・tanuki_valuation・stock.html）の読み先が `upside_band` に変わり、次の定時の実行まで読み先が空になる空白を埋めるため。値は pipeline の `upside_band()` と**同じ関数**（`UPSIDE_BANDS`）で、既存の項目は1つも変えていない（82件とも差分は `upside_band` の5行だけ）。冪等性ガードに触れない（`calculation_date`・history・summary は書いていない）ので、定時の連鎖は止まらず、次の定時の実行で同じ値に上書きされる。②**しきい値の残りの確認（読み取り）**: 画面・他のファイルに BUY のゲート（>20）・classify（−20・−30）・−50 の写しは**無い**（screens・hypecore・stonks・score_watcher を検索）。残りは `pipeline.py` の中だけ: sell_tech `upside < -20`（892行）・`< -30`（905）・BUY `> 20`（925）・WATCH `> 0`（927）・matrix の `>= 0`（4か所）・`<= -50`（2033）。`UPSIDE_BANDS` の −20 と sell_tech の −20 は**同じ境目で、含む向きも同じ**（−20ちょうどは「フェア」・`< -20` が割高）。0 は食い違う: 帯は `>= 0` が「若干割安」、classify の WATCH は `> 0`（ちょうど0は HOLD）、matrix は `>= 0`。20（BUY）・−30・−50 は帯に無い別の段。**発見**: `report.txt` の凡例（1855行）は「BUY: Funda>=50 AND upside>10%…」と書くが、コードは `> 20`（FINDINGS 11-30）。③**CHECK-INV-3 は写しを拾える形だが、数は減らない**: `valuation_threshold` の検出式は `upside… (>|>=|<|<=) 数字／定数名`。規則7 の後も5ファイルを報告する（pipeline.py のほか、符号の表記だけの portfolio 650行・tanuki_score 358行〈upsideBeta〉・1364行〈X_MAX_CLIP の表示の上限〉・stock.html 1109行〈upside_percent_beta の符号〉＝段の判定ではない誤検出）。拾えないもの: 別名の変数（`u`・`gap`）、帯の名前での比較（`upsideBand?.key === 'rich'`）、`ma200_dev` のような別の量。→ **規則7 の「二重」の数は、検出式では 11-30 の後も5ファイルのまま**（資料の表では済）。誤検出4件に理由の注記（またはパターンから表示用を外す）を付けると数が合う。案: ①`sell_tech` の −20 を `upside_band()` の `key == 'rich'` にして一本化（同じ境目なので判定は変わらない・82銘柄で確かめる）②0 は帯と classify で食い違うので、揃えるなら WATCH の `> 0` を帯の `positive` にする（ちょうど0の銘柄だけ変わる・実在0）〔判定に効くので手順に当たるか確認〕③20・−30・−50 は別の段なので `UPSIDE_BANDS` に名前をつけて足す案（BUY の関門・大幅割高）と、そのままの案。④検出式の誤検出4件に注記。④**終業の数（2026-11-30、HEAD `b0c4de9f92`）**: Python 78,592行・178ファイル（tests・venv を除く）、テスト 44,362行・219ファイル（`git ls-files '*.py'` を改行で数えた。11-28 の記録と同じ数え方）。二重実装の規則: 資料の表で 5（1 Q4の逆算・2 提出日の選び方・4 TTM・8 β・WACC・9 FCFの基準の選び方）、CHECK-INV-3 の検出は上記のとおり規則7 が残る。rcc WARN 176・NG 0、pytest 3248件通過・skip 4。

**2026-11-28 終業の数（11-03 以降に途切れていた記録を再開。HEAD `ad01bafb1b`、すべて 2026-11-28 の実測）**: 「終業の数（新しい数え方）」の記録は 11-03 の終業（Python 71,323行〔2026-12-02 の数え方で数え直すと 71,330行〕）まで続き、**11-04 以降は BACKLOG の件数・rcc・pytest だけで、4つの数（読み手の決まっていない出力・二重実装の規則・Python の行数・ワークフローの本数）が途切れていた**。今日の数: ①**読み手の決まっていない出力 0**（出力の一覧の12層の出力 105 すべてに読み手がある。「誰も読まないキー」は 240、うち注記も読み手も無い `WARN-INV-6b` は SEC の16件だけ〔`[[PARSER-LAYER3-SINGLE-SOURCE-1]]` の項に、段2a の公開〈12-01〉の後に仕分けると書いた〕）②**二重実装の規則 14**（CHECK-INV-3 の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20 の2。11-03 と同じ）③**Python 78,939行〔2026-12-02 の数え方で数え直すと 78,946行・179ファイル〕・179ファイル**（11-03 の 71,323行・145ファイルから **+7,616行・+34ファイル**）、テスト 43,854行・214ファイル（11-03 の 38,235行・166ファイルから +5,619行・+48ファイル）、docs 配下の HTML・JS 20,538行・20ファイル（+195行）④**ワークフロー 21本**（変わらず）。BACKLOG アクティブ 26 件・rcc NG 0・WARN 185・pytest 3,199 件通過・skip 4（`env -u DISCORD_WEB_HOOK python -m pytest tests/ src/subport/day_trade/test_logic.py`）。数え方は 11-03 までと同じ（`git ls-tree -r HEAD` の `.py` から `tests/` と `test_` を除き、改行の数。HTML・JS は `docs/` 配下）。**「Python の行数を増やさない」は 11-03 から +7,616行で守れていない**（内訳は未集計。11-03 以降に入ったのは、PARSER-LAYER3 段2a・FCF・DILUTION・MULTIPLES・TANUKI-SHARES・STONKS ②・INV-6b・日足の取り直しの調査と System Health の [R] など、束ねで決めた根治策の実装とそのテスト・ゲートで、新機能ではない）。`CHAT_RULES.md` の冒頭に「開発の大義」を書いた（今後は、依頼ごとに終業の数を増やす変更かを報告に書く）　**【11-28 夜の更新】二重実装の規則は 14 → 11 に減った**（6 期の名前を `common/sec_data/utils.py::quarter_label` に・5 会計年度は一本化する対象が無く数え方から外す・3 古さの判定を `common/sec_data/freshness.py::is_stale_period` に。`[[DUPLICATE-RULES-ZERO-EPIC-1]]`）。**Python は 78,362行・177ファイル**（昼の 78,939行・179ファイルから −577行・−2ファイル。`val_guard_proto`・`newfield_q4_cutoff_check` の削除とデッドコード関数19件）。ワークフロー 21本・読み手の決まっていない出力 0 は変わらず。BACKLOG アクティブ 27件。詳細は `docs/architecture/DUPLICATE_RULES_AND_OLD_PATHS_2026-11-28.md` §6
**2026-11-27 の作業（アクティブ23件・rcc NG 0・WARN 179〔実測。記録の 181 は誤り〕・pytest 3164件通過・skip 3）**: ①`[[PARSER-LAYER3-SINGLE-SOURCE-1]]` 段2a の実装（ブランチ・未公開）、未登録2件の登録、14銘柄の手書きの例外の片付け ②`[[MARKETPULSE-REVIEW-EPIC-1]]` の順1〜6・2-b の実装（日付・鮮度の部品〈`common/value_freshness.py`〉・文言を定義から作る・`market_data.json` を最新だけ読む `latest.json`・段・閾値の境目の部品〈`common/step_rules.py`〉・買いの主を BUY チェックリストに・段階8のzと件数不足を重ならない件数で・セクター象限の基準を SPY から RSP に）。確認は手順48〜54、記録は `docs/architecture/MARKETPULSE_REVIEW_STEP0.md` ③daily_guard の直し（^N225 の取り直しは日本の行だけの回〈`jpx_only`〉）、METHOD-CHANGE-NOTICE の検査 ④`[[OUTPUT-INVENTORY-COMMON-LAYER-1]]`（common直下の段階・ファイルを書かない部品17・CHECK-INV-7。残りは `stock.html` の7キー）⑤PARSER-LAYER3 段2b の STEP 0（四半期の EPS・株数298セル）→ 決定 → 2a＋2b を1ブランチに（置き換え979セル、理論株価・判定・stage変化0）。FINDINGS 2行（`sector_master.json` の rules の写し・EPS ANALYZER の株数のずれ）

**2026-11-23 の作業（追記: 銘柄の削除）**: UNIVERSE-REBALANCE-2026Q4-1の削除14銘柄（KULR・QBTS・SPIR・BBAI・RDW・ONDS・RXRX・FCX・SCCO・XOM・PEP・PM・MO・VZ、保有なし）。`cik_lookup.csv`は`status=retired`（理由つき）、config・出力の一覧・専用のデータ6,861ファイルを削除（市場データはS&P500の6銘柄だけ残す）。rcc WARN 220→173。名指しのテスト10件を直した（VZ・SPIR・KULR・ONDSの実データ依存を外す）。コードに埋まった銘柄別の例外は動かしていない（FINDINGS）。STONKSの対象 24→17（BBAI・KULR・ONDS・QBTS・RDW・RXRX・SPIR）。
**2026-11-23 の作業（アクティブ23件）**: ①日曜の連鎖（SEC `45056652563`→EPS・HypeCore・Stonks→TANUKI）の後の確認に合格（手順34・35・36・37・39）。TANUKI-CALC-CONTINUITY-1・DILUTION-DEFINITION-UNIFY-1・DEFICIT-QUALITY-ADOPT-1・MULTIPLES-ADOPT-1を移設、PARSER-LAYER3は段1の確認だけ追記（段2以降が残る）。②Market Data Dailyのcancelledは設計どおり（`daily_guard.py`が`gh run cancel`で取り消す）で、異常は11-11 20:25 UTCの`startup_failure`1件だけ（FINDINGS、直し方の案は(a)Workerの時刻を冬時間で切り替え・(b)取り消しをやめsuccessで終える）。③TANUKI-SHARES-SINGLE-SOURCE-1を公開（`7a9564dd2d`、ID `-1-1`、scope 96銘柄。TANUKI `45089486452`・Stonks `45089489293`→TANUKI `45089744492`→HypeCore `45092316774`→TANUKI `45092527669`。1回目96銘柄・以降0件、全96銘柄が試算と一致）。保有の判定変化はPLTR WATCH→HOLDのみ（−6.4%、分母がyfinance implied 2,409Mから希薄化後加重平均2,574Mに）。TSLAの412Mは2025 CEO報酬の未確定の株423,743,904株で決定2のまま（画面に理由）。SOUNは+7.5%（予行+11.3%との差はLayer3の追いつき）。手順33はSEC原本の残りだけに。前後比較は`tools/sim`（前＝kaihatsuのworktree）。これで未公開の置き場所は無い。次は手順40。

**2026-11-16 の作業（終業、アクティブ14件）**:
- 手順30〜32: 30・32は合格、31は段0の確認として合格（②の差はCRWV・ONDSの2025-11〜2026-02の`shares`の丸めで、原因は`split_adjust.py::shares_by_end`が最新の申告のvalを取ること。段0とは無関係）。`[[SECTOR-MASTER-ADOPT-1]]`をBACKLOG_DONE.mdへ移設（14→13）。`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`は移設せず(4)（倍率の履歴の株数をas-ofに。着手は公開の列の後）を足した（54936b74fd）
- `[[PARSER-LAYER3-SINGLE-SOURCE-1]]`段1の公開: ブランチ`parser-layer3-stage1`をkaihatsuにrebase（ttm 4ファイルの競合は`regen_derived`で作り直し）、試算は予行と同じ（10銘柄・CAKE +29.1%・判定0・保有APP −0.06%ほか±0.0%）、scopeは17銘柄（新四半期の4銘柄7セル増）。TANUKI `43832337705`→HypeCore `43834462211`→TANUKI `43834776503`、1回目の印はscope 17銘柄だけ・3回目0件、CAKE 50.00・KO 24.29が試算と一致。method_change ID `PARSER-LAYER3-SINGLE-SOURCE-1-1`。次回の確認手順34
- `test_bs_lines::test_saved_records_crwv`を新しい四半期の保存で壊れない形に直した（70cb234321、CRWVの現金を2026-06-30の値で決め打ちしていた）
- ExternalChange（System Health [P]）の新しい6件の調べ（`docs/architecture/EXTERNAL_CHANGE_2026-11-15.md`、5a581ff055）: 理論株価・判定・保有・funda・stageへの効きは0（RCAT D&A・KULR売上・NIY=Fは実際の値か欄の異常、COHR D&A・SPIR短期投資・KULR営業CFは申告のタグの付け替え・組み替え）。同じ型のDOCNの短期投資が0に読まれる件だけ値に効く（約2%）。台帳に6件を入れて[P]の新しい件を0にし、`[[SEC-RETAG-RECONCILE-1]]`（中）を登録（967696749f）。FINDINGS 5行（4行は登録済み）
- 終業の数: BACKLOGアクティブ14件、rcc NG 0・WARN 232、pytest 2,975件通過・失敗1（kaihatsu。SITMの既知の`test_stonks_flag_rule`。コマンドは`CLAUDE_CODE_START.md`の「今の状態」のとおり）

**2026-11-12 の作業（終業、アクティブ13件）**:
- 2026-11-18: `[[DILUTION-DEFINITION-UNIFY-1]]`を公開（`f0a914b814`、ID `-1-1`、scope 90銘柄〈判定・funda・stageが変わるのは10銘柄〉）。手順35の11-18朝の分は合格。予行とのfundaの違い（SOUN 43→46・SPIR 1→6）は、Q3の10-Qで窓の終点が06-30→09-30に進んだため（終点06-30で再現、`DILUTION_UNIFY_STEP0.md`末尾）。確認は手順36。公開の残りの順は DEFICIT → MULTIPLES → TANUKI-SHARES
- 朝の確認: 手順15（TAILのレビューの対象の期、APP・CELH・PLTR・SOFI・SOUNは`data_as_of`あり・`backfilled: false`・期は対象まで、ADBE・NVDA・TSLAは直し〈f9a7563010〉より前の生成で対象外）を合格にして外した（BACKLOG_DONE.mdの`[[TAIL-REVIEW-PERIOD-FILTER-1]]`の「確認」）。手順30は11-12朝の分が合格（TANUKI run `43104058687`、印なし・applied 4つ）、残りは11-15の分
- `[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]`: STEP 0（`POINT_IN_TIME_STEP0.md`）→実装・公開。`common/market_data/split_reconcile.py`（Yahooの終値との比が一定の銘柄を`correct_daily_rows(reason="split_adjust")`で割り戻す、Market Data Weeklyの段）、手動のMarket Data Weekly run `43199988826`でAPH・CTVAを割り戻し（bot `21809efb32`）、HONの`price_factor 0.9535`を台帳に、(3)は案A。移設は手順32（11-15の2回目が0件）の後
- `[[DILUTION-DEFINITION-UNIFY-1]]`: STEP 0（`DILUTION_UNIFY_STEP0.md`、Q4が無い四半期の窓の訂正を含む）→実装（**ブランチ`dilution-unify-1` 470d521ec1・未公開**。株数の変化を`common/dilution.py`の1つに、減点は傾斜だけ、上場の前後は上場後の最初の四半期を基準、STONKSの`dilution_risk`→`sbc_burden`）
- `[[DEFICIT-QUALITY-ADOPT-1]]`: STEP 0（`DEFICIT_QUALITY_STEP0.md`）→実装（**ブランチ`deficit-quality-adopt-1` d4f824cf0e〈コード〉・c9aadc065d〈データ〉・未公開**。黒字化の予測を`common/profitability.py`の1つに、STONKSの対象を月末の営業利益の符号＋stage_v2の持続の条件で決める〈手書きのフラグ・pinned・excludedを廃止、金融は`is_financial_ticker`〉、粗利率の導出、型④の表示）。この日のFINDINGSは5行（CTVAの日足の停止・株数の単位の壊れ・日足の分割は拒否の記録で見つからない・STONKSの`core_profit`・AMZN/CEG型の参考値）
- 終業の数: BACKLOGアクティブ13件、rcc NG 0・WARN 223、pytest 2,960件通過・失敗2（kaihatsu。既知のruff不在とSITMの`test_stonks_flag_rule`）、ブランチは`dilution-unify-1`が2,977件・`deficit-quality-adopt-1`が2,963件（失敗はruff不在の1件だけ。DEFICITのブランチはSITMの例外が無くなる）。コマンドはCLAUDE_CODE_START.md「今の状態」

**2026-11-11 の作業（終業、アクティブ13件）**:
- `[[SECTOR-MASTER-ADOPT-1]]` 段3（金融）・段4（EPS ANALYZERの区分）を公開（段4: 手動のEPS ANALYZER run `42941456669`→TANUKI `42942898607`）。印が定時の実行で付かないことは手順30（11-12朝）で確かめる
- `[[PARSER-LAYER3-SINGLE-SOURCE-1]]` 段0を公開（`PARSER_LAYER3_STAGE0.md`。TANUKI `42960814475`→HypeCore `42962427012`→TANUKI `42962625921`、印はscopeの9銘柄だけ・3回目は0件）。段1のSTEP 0（`966abdc22d`、`PARSER_LAYER3_STAGE1_STEP0.md`）→段1の実装（`6a9786cebd`・`a02135a4f6`、試算: 理論株価10銘柄・5%超はCAKEのみ・判定0・保有APP −0.1%）。**実装をkaihatsuにpushした後、Layer3がその場で計算するためpushがそのまま公開になる恐れに気づき、`0544696ddc`・`1ebce36a25`でrevert**（公開の時にrevertの戻し。`PARSER_LAYER3_STAGE1.md`末尾）。FINDINGSに1行
- `[[TANUKI-CALC-CONTINUITY-1]]` のSTEP 0（`d16da801c4`、境目11か所・案A/B・段1との重ね合わせ。理論株価11銘柄・判定0）→実装（**ローカルブランチ`tanuki-calc-continuity-1`、kaihatsuには未反映・未公開**。CVの傾斜0.40〜0.60・非負の規則を8項目・taper連続・文言・丸めの許容幅〈粒度1,000〉、連続性のテスト）。FINDINGSにBEAR再計算の食い違い・非負の規則の項目選びの2行
- 終業の数: BACKLOGアクティブ13件（重複なし、BACKLOG_DONE 576件）、rcc NG 0・WARN 217、pytest 2,948件（kaihatsu。ブランチは2,955件）。コマンドと内訳はCLAUDE_CODE_START.md「今の状態」

**2026-11-06 の作業（終業の2回目、アクティブ9件）**:
- アクティブは**9件**（`^### [`の機械カウント。`[[GROWTH-SANITY-CONTINUITY-1]]`の登録で10件→移設で9件）。rcc NG 0・WARN 207、pytest 2922件
- **定義v2の確定**: 段Cの検証を経て定義v2を確定（4回目の改訂、`d033f776ee`・`fdf959cd9d`）、`[[HYPECORE-STAGE-TIMESCALE-1]]`を移設。共通の部品（業種のマスター・収益の段階・倍率の履歴・Layer3の配当と増資）は段Bで作成済み
- **`[[STAGE-V2-ROLLOUT-1]]` 並行計算の開始**（`21c5a9bf90`）: `common/stage_v2.py` → `docs/common/stage_v2/{T}.json`（2022-01〜前の月末、生の判定・持続の後のstage・根拠・同じ月の今の定義）。段Cの試算と98銘柄・5,684か月で一致、公開の値は変えない。SEC_Data_Update・Market Data Weeklyに段、登録の手順にStep 1.9。2027-11ごろの評価は次回の確認手順29。②の評価の物差し（今の定義・定義v2・SCOREの判定をscore_verifierの30・60・90日後リターンと並行計算の12か月で、S&P500に対する超過で）を記録（`1df5be580e`）
- **`[[GROWTH-SANITY-CONTINUITY-1]]`（登録→段1・段2の公開→移設）**: 推奨成長率（check_growth_sanity）の候補を閾値で入れる・捨てる作りが、候補の数・符号・逓減モデルへの切り替えの境目で値を飛ばしていた（LOAR −90%、MRVLのRR×ROIC 0.1%で5pt等）。段1（`8f26c32315`、scope `-1-1`: 候補の重み付き平均・負のCAGRは0で入れる・重み0〜5%・不足はmax(p1,0)・逓減は0.50〜0.70でなだらかに・taperの終点を連続に）→ 理論株価38銘柄・判定4。段2（`8ed5a5267c`、scope `-1-2`: 2年CAGR・会社の今の伸び・基準の売上の重み）→ 理論株価52銘柄・判定5。連続性のテスト`tests/test_growth_sanity_continuity.py`。J8〜J10は値の飛びでないので直さず移設
- **`[[SECTOR-MASTER-ADOPT-1]]`（段5・段1・段2を公開）**: 段5（`1a312ff554`）= TANUKI SCOREの景気循環株を`docs/common/sector_class.json`（`sector_master.py`が書く）から。段1（`8093a5f689`、scope `-1-1`）= Damodaranの業種を`config/sector_exceptions.json`（理由つき6銘柄: APP・META・NET・CIX・KULR・PAYS）→業種のマスターの写像に、手書きの辞書とbeta_configのsectorをやめた → 業種が新しく付く42銘柄を含め理論株価29・判定6。段2（`fce4e59a79`、scope `-1-2`）= 永久成長率を業種の規則（直引き63銘柄を廃止、例外の台帳は0件）、メガテックを「時価総額1兆ドル以上かつ業種がソフトウェア・インターネット・半導体・家電」の規則に（今は同じ6銘柄）→ 理論株価38・判定3。保有9銘柄は段1・段2とも判定の変化0。残りは段3（金融、11-08のSICの後）・段4（EPS ANALYZER、別の計算方法の変更）
- **公開の手順**: 各段とも計算方法の変更の手順のとおり（TANUKI→HypeCore→TANUKI、1回目は試算と96銘柄で一致、2回目は印0）。Discordの🛠の文面は実行ログでは確認できていない
- **モデルの使い分けの決まり**（`cbb6941256`、`CHAT_RULES.md`「モデルの使い分け」）: チャット側はOpus。Claude Code側は依頼ごとに`/model`で切り替え（Opus＝STEP 0・全銘柄の試算・案と勧め、Sonnet＝中身が依頼文で決まっている作業）。依頼文の見出しに【Opus】【Sonnet】、付いていなければOpus
- **売却の考え方**（2026-11-06、TSLAがSELLになった時のKoichiさんの見立て）: SELL・stage・値動きのパターンは短期の参考値（ただし正確性は求める）。売却はテーゼの崩壊が前提。短期の見立てをシステムの判定と同じ物差しで突き合わせる案を`IDEAS_AND_WATCH.md`の`[[HUMAN-JUDGMENT-LOG-1]]`に登録（着手はBACKLOGが0件になった後）
- **新しく見つけた範囲外**（FINDINGS.md）: 出力の一覧が`docs/common/`の共通の部品の出力をどの段階にも数えない（型A）、推奨成長率の表示名が「中央値」のまま・CHECK-52の文言・BULLシナリオのtaper（型B）
- **注記**: 2026-11-06に週の使用量が91%に達したため、判断の要る作業（束ね以降）は枠が戻るまで止める

**2026-11-06 の追記（アクティブ9件）**: 段C（本番の部品での再検証）で定義v2を確定（4回目の改訂）、`[[HYPECORE-STAGE-TIMESCALE-1]]`を移設。日足の過去分の取り込みは、Layer3の四半期の期の数が足りず（保持期間7年）しなかった。次は`[[STAGE-V2-ROLLOUT-1]]`の並行計算

**2026-11-05〜11-06 の作業（終業 2026-11-06、アクティブ10件）**: CHECK-REFERENCE-DEFINITION-1・EXTERNAL-SOURCE-CHANGE-WATCH-1を移設。定義v2の段A（移行中 32.2%→9.4%、修正a〜d・fを文書に、eは採らない）と段B（業種のマスター・収益の段階・配当と増資・倍率の履歴の4つの部品、読み手は今のまま、公開の値の変化0）。寄せる件4つ（SECTOR-MASTER-ADOPT-1・DEFICIT-QUALITY-ADOPT-1・DILUTION-DEFINITION-UNIFY-1・MULTIPLES-ADOPT-1）を登録。黒字化の見込みの規則（最新の実際の率から回帰の傾き、R²≥0.5）、Q4の逆算の非負の規則（新しい5項目だけ）。詳細はCLAUDE_CODE_START.mdの引き継ぎサマリー

**（旧）次の作業（2026-11-03 終業 更新〈それまでは2026-11-02 夜〉。2026-11-06 終業に上へ置き換えた。記録として残す）**:
1. 11-04（水）朝の確認: 手順24（日足の行の書き込みの1つの関数の最初の本番、`[[MARKETDATA-DAILY-ROW-WRITE-1]]`）→ 手順17の追加（`[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]`、期限11-04）・
   手順18〜20（Market Pulseの見出しの配信元3本・見出しの積み足し・5分足の保存）→ 手順22のStonksの分 → 手順23（08:30 JSTのSystem Health、`[[CHECK-REFERENCE-DEFINITION-1]]`）。合格したものから移設
2. 11-08（日）: SEC_Data_Updateの後に手順5（V）・手順22のROTCEの分、続いて束ね（FINDINGS.mdの11-01の束ねの後の6行〈2026-11-03〉。CHAT_RULES.md「発見の溜め方と根治の判断」）
3. `[[FCF-DEFINITION-SINGLE-SOURCE-1]]` 段4（版で値が違う176行・parserとLayer3で採る申告が違う15期）・段5（申告のXBRLインスタンスの取得）。段1〜段3は2026-11-02〜11-03に公開済み
4. `[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]`（外部の取得元の変化の監視。MACRO PULSEの予備のFOMCの日付を統合済み）
5. 判断待ち: HypeCoreのstageの定義v2の検証の再開（`[[HYPECORE-STAGE-TIMESCALE-1]]`・`[[STAGE-V2-ROLLOUT-1]]`）。再開の時期はチャット側の判断
6. いつでも・起きた回: 手順9（RSS 取得エラーの回）、手順15（保有銘柄の次のTAILのレビューの後、期限11-30）、`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の5/8〜8/8（順はチャット側）

**（旧）次の作業（2026-11-02 夜 更新〈それまでは2026-11-02 朝〉。上から順。2026-11-03 終業に上へ置き換えた。記録として残す）**:
1. （済 2026-11-01 朝）「次回の確認手順」の16: Macro Data Update 2回とも成功25件・失敗0件、System Health `41160489865` で`[L] MacroData ✅`・Overall ✅ HEALTHY・success、MACRO PULSEとMarket PulseのFREDの日付が新しい。`[[MACRODATA-FRED-IMPORT-PATH-1]]`をBACKLOG_DONE.mdへ移設（アクティブ8件→7件）
2. （2026-11-02 朝に確認。SEC_Data_Update run `41330561316`〈11-01 17:15 UTC〉の後）「次回の確認手順」の13（`[[QUARTERLY-BASIS-MIX-1]]`）: HONのデータ・理論株価・判定・funda・HypeCoreのstageは合格、rccのCHECK-66の「保存した印が食い違う」の行（検査の側。FINDINGS 2026-11-02）が残った。**2026-11-02 夜にチャット側の指示で検査を直し（`20ef290ee5`、系列にある期末だけと比べる）、CHECK-66はHONの1件・食い違いの行なし。手順13は済、`[[QUARTERLY-BASIS-MIX-1]]`をBACKLOG_DONE.mdへ移設（アクティブ16件→15件）**。
   5（`[[SEC-COMPANYFACTS-API-LAG-1]]`）: CDNS・KO・RMBSはREFRESHEDでwarn_acknowledged.jsonの3件を削除、Vだけ残す（BACKLOGの件も残す）
3. （済 2026-11-02 朝）束ね: `docs/architecture/BUNDLING_2026-11-01.md`（FINDINGSの29行）。根治策4件を登録（`[[FCF-DEFINITION-SINGLE-SOURCE-1]]`高・`[[CHECK-REFERENCE-DEFINITION-1]]`中・`[[MARKETDATA-DAILY-ROW-WRITE-1]]`低・`[[COMMON-PATH-GUARD-1]]`低、登録だけで実装は許可されていない）、
   MACRO PULSEの予備のFOMCの日付は`[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]`に統合、捨てるは0。アクティブ12件→16件（見込み15件との差は手順13が未済のため。11-02 夜の移設で15件）
3'. 11-03（火）朝: まず夜のMarket Pulse（11-02 21:30 UTC頃）が成功してpushまで済んだかを見る（pushが`headlines_push.py`を通るようになったため）。続いて「次回の確認手順」の17（経済指標）・18（見出しの配信元3本）・19（見出しの積み足し・`Market_Pulse_Headlines.yml`の最初の数回）・20（5分足の`2026-11-02.json`）
3''. その後のBACKLOGの順（`[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`）: 5/8 `[[MARKETPULSE-DAILY-ENTRY-GAP-1]]` → 6/8 ③ → 7/8 ④ → 8/8 ⑤
4. 11月上旬: 「次回の確認手順」の15（`[[TAIL-REVIEW-PERIOD-FILTER-1]]`、保有銘柄の次のTAILのレビューの生成の後。期限2026-11-30）
5. （実装 2026-11-02 夜、`2b42795069`）`[[METHOD-CHANGE-PUBLISH-TIMING-1]]`: 計算方法の変更の印を「新しいIDを初めて読んだ実行・scopeの銘柄と項目」に、scopeは`scripts/method_change_scope.py`で作る、変更のcommitで派生ファイルも作り直す、読み合いは手動で TANUKI → HypeCore → TANUKI（CLAUDE_CODE_START.md「計算方法の変更の手順」）。確認は次の計算方法の変更（`[[FCF-DEFINITION-SINGLE-SOURCE-1]]`の見込み）のときの「次回の確認手順」の21、それまでBACKLOGに残す。束ねの後: 残りのアクティブの件の判断（2026-11-02に登録した根治策4件の着手の順を含む。`[[FCF-DEFINITION-SINGLE-SOURCE-1]]`は全銘柄のシミュレーションとmethod_changeの印つき）。次の大きな作業を銀行の貸倒引当金の機能（IDEAS_AND_WATCH.mdの`[[BANK-CREDIT-ALLOWANCE-OUTLOOK-1]]`）と画面のストーリー化（`[[UI-STORY-REDESIGN-1]]`）のどちらから始めるかもチャット側と決める
6. いつでも: 「次回の確認手順」の2（`[[SYSHEALTH-SEVERITY-MISMATCH-1]]`。ログでは一致、Discordの本文をKoichiさんが見たら移設）・9
7. HypeCoreのstageの定義v2の検証の再開（`[[HYPECORE-STAGE-TIMESCALE-1]]`・`[[STAGE-V2-ROLLOUT-1]]`）: 再開の時期はチャット側の判断
8. （済 2026-11-03、`7c3f0c5744`・`9515653377`）`[[COMMON-PATH-GUARD-1]]`: **MACRO PULSEの画面の過去の反応（発表の後のS&P500の終値 t+1・5・10・20）の表示が変わる。**`05_events.csv`の`sp500_t1`〜`t20`を連邦の営業日でなくNYSEの取引日で数えるようにし、過去の行を作り直した（451行・867欄、2016-09〜2026-10。コロンブス・デー・退役軍人の日・聖金曜日・ジューンティーンス・臨時の休場をまたぐ行）。t+Nは点数・局面に使わないため、計算方法の変更（method_change）の手順は使っていない

**（旧）次の作業（2026-10-22 終業 更新〈R-Aの市場データ層・TAILの段階の後〉。上から順。2026-10-26に上へ置き換えた。記録として残す）**:
1. （済 2026-10-19 夜）10-19の確認・初回の束ね・F5の直し
   - 10-19の確認: `[[EPS-SILENT-TICKER-FAILURE-1]]`・`[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`・`[[LAYER3-RETENTION-PERIOD-1]]`・`[[SEC-UPDATE-SUMMARY-HEADER-ORDER-1]]`を移設。月曜の安全網（手順6）も済
   - 初回の束ね: `docs/architecture/BUNDLING_2026-10-19.md`（「確定」の節）。根治策5件（R-A `[[OUTPUT-INVENTORY-CHECK-1]]`〈R-Bを統合〉・R-C `[[LAYER3-FIRST-FILED-DATE-1]]`を広げる・R-C2 `[[METHOD-CHANGE-PUBLISH-TIMING-1]]`・R-X `[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]`・R-D `[[NAV-MOBILE-1]]`）。
     統合35件・捨てる5件を移し、アクティブ51件→14件。削除の3件（`is_latest`・`docs/README.md`・`recommended_g_hypecore`の表示）は`3b6cd1b3bf`
   - F5（TAILの提出遅延のアラート）: 法定の期限（10-Q 45日・10-K 90日）で判定し、遅れのあいだ毎回通知（件名「fix: TAILの提出の遅れを法定の期限で判定し、遅れのあいだ毎回通知」のcommit）。最初の平日のRSS Monitorで確かめる（CLAUDE_CODE_START.md「次回の確認手順」10）
   - 残っている確認（手順9のTAILのエラーの回の経路ほか）はCLAUDE_CODE_START.md「次回の確認手順」を正とし、下の2と並行して確かめる。手順3（NIY=F）・手順10（F5の直しの後のRSS Monitor）は2026-10-20に済（`889d28bdd7`）
2. R-A `[[OUTPUT-INVENTORY-CHECK-1]]`: **11層（sec・tanuki・hypecore・eps・stonks・market_data・tail・portfolio・macro_data・macro_pulse・market_pulse）の段階1〜3と、R-Aの終わりの見直し1〜4が済み、R-Aを閉じた（2026-10-23。BACKLOG_DONE.mdへ）。CHECK-INVはこの11段階。
   次は ⑥[[HOLDINGS-SINGLE-SOURCE-1]] → R-E1[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]] → R-E2[[EXTERNAL-API-CLIENT-UNIFY-1]] の順で、チャット側が実装の指示を出す**。
   - （済 2026-10-23）⑥[[HOLDINGS-SINGLE-SOURCE-1]]: 保有の正をportfolio.json（画面の表・CHECK-65）、discover_config.json・Discover_Config_Sync.yml・CHECK-32を削除、休眠はcik_lookup.csvのstatusのdormant。本番の画面はCLAUDE_CODE_START.mdの次回の確認手順12。
   - （済 2026-10-24）R-E2[[EXTERNAL-API-CLIENT-UNIFY-1]]: Grok・SEC・FREDの通信を`common/external_api.py`の1か所に（タイムアウト・429/5xxの再試行・失敗の形・ログ、Grokのトークンの使用量）。SECのUser-Agentは環境変数`SEC_USER_AGENT_EMAIL`から作り無ければ止まる（直書き4種〈実在のアドレス2か所〉を削除、SECを呼ぶワークフロー7本がsecretを渡す。RSS Monitor run 39980369717で確認）。代わりの文の「Gemini」を消した。前後で同じ。CHECK-INV-3は20件／12種（BACKLOGのアクティブ12件）
   - （済 2026-10-23）R-E1[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]: 取引日・休場日・暫定の足・S&P500の構成銘柄を`common/market_data/calendar_universe.py`に1か所。連邦の祝日はNYSEと別の関数。前後で同じ。CHECK-INV-3は26件／15種。**次はR-E2[[EXTERNAL-API-CLIENT-UNIFY-1]]**
   FINDINGS.mdの2026-10-23のcheck_macro_pulse.pyの行（型C、確認の結果が実行の時刻で変わる）は束ねの入力のまま残す
   - （済 2026-10-23）Market Pulseの段階3: CHECK-INVをMarket Pulseにも当てた（11段階、TAILの後。既知の規則の二重6つはWARN、rccのCHECK-INVは約72.6秒）
   - （済 2026-10-23）Market Pulseの段階2（Koichiさんの判断）: 手で動かすスクリプト4つ（backfill_*）を消した。出力7・誰も読まないキー48は残す（理由は一覧に。消したスクリプトだけが読んでいた`relevance`の`true`・`false`も残し計50）。消したスクリプトをほかの6段階の一覧が読み手に数えていたため作り直した。BACKLOG.mdの「Market Pulseの段階」
   - （済 2026-10-23）Market Pulseの段階1の一覧の下書き: `--layer market_pulse` → `market_pulse_layer.json`・`.md`（出力7、通知はDiscordでなくメール、02_market_rss.txtはコードの書き手なし。画面が読むキー152〈書き手なし1〉、誰も読まないキー48、本番外のコードの候補は手で動かすスクリプト4つ）。止める条件は当たらない。既知の規則の二重5つ全部に当たり、新しく休場日の一覧の作り方が二重（MACRO PULSE）。sp500_tickers.jsonは市場データ層の控えと同じ情報の別の写し。BACKLOG.mdの「Market Pulseの段階」
   - （済 2026-10-23）MACRO PULSEの段階3: CHECK-INVをmacro_data・macro_pulseにも当てた（10段階、rccのCHECK-INVは約67秒）
   - （済 2026-10-23）MACRO PULSEの段階2（Koichiさんの判断）: 手で動かすスクリプト3つ（`05_import_history.py`は履歴の作り直しの手順が無く削除）と修復のスクリプト1つ、`05_events.csv`の誰も読まない6列、macro_dataの誰も読まないキー3つを消した。点数・局面・週次の解説の入力・check_macro_pulse.pyの結果は前後で同じ。止める条件は2つとも0%。BACKLOG.mdの「MACRO PULSEの段階」
   - （済 2026-10-23）MACRO PULSEの段階1の一覧の下書き: `--layer macro_data` → `macro_data_layer.json`・`.md`（出力4、series_meta.jsonはコードの書き手なし）と`--layer macro_pulse` → `macro_pulse_layer.json`・`.md`（出力8、CSVの列を数える。画面が読む列48〈書き手なし0〉、誰も読まない列8、本番外のコードの候補は手で動かすスクリプト4つ）。MACRO PULSEの止める条件は書き手12.5%で当たる（scripts/analysis の修復のスクリプトが本当に05_events.csvを書くため）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「MACRO PULSEの段階」
   - （済 2026-10-23）Portfolioの段階3: CHECK-INVをPortfolioにも当てた（8段階、rccのCHECK-INVは約64〜66秒）
   - （済 2026-10-23）Portfolioの段階2（Koichiさんの判断）: `theme_config.json`（`config/`・`docs/`）を消し、Discover_Config_Sync.ymlの写しとrccのCHECK-32の組を外した。`discover_config.json`の各銘柄の`themes`を消し、`register_ticker.py`も書くのをやめた。history.json・portfolio.json・discover_config.jsonは残す（history.jsonの合計9キーは日ごとの記録で作り直せない）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「Portfolioの段階」
   - （済 2026-10-22）Portfolioの段階1の一覧の下書き: `build_output_inventory.py --layer portfolio` → `portfolio_layer.json`・`portfolio_layer.md`。出力4（`portfolio.json`はコードの書き手なし・人の入力、写し2つはワークフローの`cp`）、読み手0件0、画面が読むキー33（書き手なし0）、誰も読まないキー10、Portfolioを含む規則の二重0。止める条件は書き手0%・読み方6.2%。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「Portfolioの段階」
   - **R-Aの終わりの見直しの論点**（2026-10-22 チャット側が挙げた。全段階が済んでから決める）:
     ①（済 2026-10-23、見直し4: CHECK-INV-3の種類の数＋MAC-11・MAC-20の2件の1つの数に。CHAT_RULES.md「発見の溜め方と根治の判断」6）二重の規則の数え方: 終業の数を`SYSTEM_MAP.md`の【二重】（5、MACRO PULSEの画面の監査だけ）と、一覧の検出（CHECK-INV-3のWARN 21件・13種）のどちらにするか。MAC-11・MAC-20は検出式では拾えない（数字の直書き・読み方の違い）。CHECK-INV-3は【二重】を置き換えられない（2026-10-23 MACRO PULSEの段階1で照合）
     ②rccのCHECK-INVの時間（約72.6秒、11段階。市場データ層・マクロデータ層・MACRO PULSE・TAIL・Market Pulse・Portfolioは解決の厳しさが違い索引を作り直す）
       → 済（2026-10-23、見直し2）: キーの要約をファイルの中身のhashで控える。CHECK-INVは見直し1の後の約117.7秒→約26.9秒（控えの無い1回目は約65.7秒）
     ③段階ごとの印（`RESOLVE_STRICT`〈市場データ層1・TAIL 2〉・`IO_HELPER_BY_CALLER`・`DATA_UNREAD_KEYS`）を全段階に広げるか（広げると既存の段階の一覧が変わる。多くは誤った読み手が減る向き）
       → 済（2026-10-23、見直し1）: `IO_HELPER_BY_CALLER`のほかは全段階で1つの設定に。`IO_HELPER_BY_CALLER`はSEC層で本当の読み手が消えるため広げない（BACKLOG.mdの「R-Aの終わりの見直し」）
     ④一覧のスクリプトの作り（`scripts/inventory/build_output_inventory.py`、3,000行超。段階の設定と汎用の機能が同じファイル）
       → 済（2026-10-23、見直し3）: `inventory_layers.py`（段階の設定）・`inventory_analysis.py`（解析・CHECK-INV）・`inventory_render.py`（md）・`build_output_inventory.py`（入口）に分けた
     ⑤（2026-10-23、見直し4でBACKLOGに登録: R-E1[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]・R-E2[[EXTERNAL-API-CLIENT-UNIFY-1]]）規則の二重の根治（取引日の決め方・暫定の足の判定・S&P500の構成銘柄の取り方・AI〈Grok〉の呼び方7ファイル 等。CHECK-INV-3で既知のWARN）。
       同じ情報の別の写し: `docs/market-monitor/market-pulse/data/sp500_tickers.json`と`common/market_data/_sp500_constituents_cache.json`（S&P500の構成銘柄）、
       休場日の3か所（Market Pulseの`nyse_holidays.json`・市場データ層のpandas_market_calendarsの直接の呼び出し・MACRO PULSEの`05_main.py`の`us_holidays`）（2026-10-23 Market Pulseの段階2で追加）
     ⑥（2026-10-23、見直し4でBACKLOGに登録: [[HOLDINGS-SINGLE-SOURCE-1]]）保有銘柄の一覧が3か所（`docs/portfolio/data/portfolio.json`・`config/discover_config.json`の区分「保有中」・TAILの`docs/portfolio/tail/data/positions_index.json`）にあり、Portfolioの画面に「区分未反映」の警告がある。正を1つにするか（2026-10-23 チャット側が挙げた。Portfolioの段階2の範囲外。10-23の時点では3か所とも同じ9銘柄）
   - （済 2026-10-22）TAILの`segment_outlook`（MD&AのセグメントのAIの見通し）の生成を止めた（件名「refactor: TAILのsegment_outlookの生成を止める」。読み手0件・report.txtにも出ていなかった。`segment_growth_outlook_ai.py`を削除）
   - （済 2026-10-22）市場データ層の段階1の一覧の下書き: `build_output_inventory.py --layer market_data` → `market_data_layer.json`・`market_data_layer.md`。出力7、読み手0件1（`_daily_close_retry_log.json`）、誰も読まないキー20、規則の二重3（取引日・暫定の足・S&P500の構成銘柄）。止める条件は書き手0%・読み方3.1%。
     一覧のスクリプトに段階ごとの印3つ（汎用の読み書きの関数は呼び出し箇所を読み手・書き手に、画面の無い層の誰も読まないキー、解決を厳しく）。既存の5段階の一覧は差0。段階2（2026-10-22）: 検証の結果のログ（596ファイル）・取り直しの記録・attributesの`next_quarter_eps_date`を削除、analyst_historyの8キーは溜まる履歴のため残す。TANUKI・HypeCoreは前後で同じ。段階3（2026-10-22）: CHECK-INVを市場データ層にも（既知の規則の二重3つはWARN、rccのCHECK-INVは約43.2秒）。**次はTAILの段階1**。
   - （済 2026-10-22）TAILの段階1の一覧の下書き: `build_output_inventory.py --layer tail` → `tail_layer.json`・`tail_layer.md`。出力20、読み手0件1（ctrl/{T}/index.json）、画面が読むキー180（書き手なし0）、誰も読まないキー30、規則の二重のうちTAILを含むもの4（AIの呼び方を含む）。止める条件は書き手0%・読み方0%。段階2（2026-10-22）: `satellite_alerts.json`を削除、ほかは残す。誰も読まないキー30は理由を一覧に。`segment_outlook`がreport.txtに出ていない件はFINDINGS（型A）。段階3（2026-10-22）: CHECK-INVをTAILにも（既知の規則の二重4つはWARN、rccのCHECK-INVは約67.3秒）。**次はPortfolioの段階1**。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「TANUKI TAILの段階」BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「市場データ層の段階」
   - （済 2026-10-21）STONKS SILOの段階1〜3
   - （済 2026-10-21）STONKS SILOの段階2・3: 第1部（`src/value/stonks_silo/`へ付け替え、誰も読まないキー10の書き込みをやめた、一覧の取り違えの直し。CIの手動の実行 run 39598656283 はsuccessでresults.jsonは手元の実行と時刻のほか同じ）・第2部（CHECK-INVをSTONKS SILOにも、rccのCHECK-INVは約26.3秒）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「STONKS SILOの段階」
   - （済 2026-10-21）STONKS SILOの段階1の一覧の下書き: `build_output_inventory.py --layer stonks` → `stonks_layer.json`・`stonks_layer.md`。出力1（results.json）・ワークフローの中のStep Summary 1、画面が読むキー80（書き手なし0）、誰も読まないキー12、規則の二重のうちSTONKSを含むもの1。止める条件は書き手0%・読み方5.6%。本番外のコードの候補0件。CHECK-INVはsec・tanuki・hypecore・epsのまま。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「STONKS SILOの段階」
   - （済 2026-10-21）EPSの段階が済んだ（段階1〜3と残り4件）
   - （済 2026-10-21）EPSの段階2・3: 第1部（管理のページ2つを削除し、操作はClaude Codeが代わりにする〈CLAUDE_CODE_START.md「管理の操作の手順」〉、`workflow_dependencies.json`の管理のページだけが読んだ欄を削除、誰も読まないキー11の書き込みをやめた）・第2部（CHECK-INVをEPSにも、rccのCHECK-INVは約25.5秒）。残り4件（コードを書き換える管理の操作2つを手順に、`TANUKI_CIK_Lookup.yml`・`TANUKI_Segment_AI.yml`と`cik_lookup_result.json`を削除）も同日に決着。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「EPSの段階」
   - （済 2026-10-21）EPSの段階1の一覧の下書き: `build_output_inventory.py --layer eps` → `eps_layer.json`・`eps_layer.md`。出力5（ファイル4・Step Summary 1）、読み手0件0・テストだけ0、画面が読むキー112（書き手なし4）、誰も読まないキー14、規則の二重9（EPSを含むもの3: Q4の逆算・同じ期の値の選び方・TTMの作り方）。止める条件は書き手0%・読み方3.1%。本番外のコードの候補0件（11ファイルすべて呼ばれる）。範囲外の確認: `docs/value-monitor/admin.html`はGitHubのAPIで登録簿・設定を直接読み書きする管理ページ（FINDINGS 2026-10-21に、消したファイルを読む2か所）。CHECK-INVはsec・tanuki・hypecoreのまま
   - （済 2026-10-21）EPSの`cik_lookup.csv`の書き込みを削除（件名「fix: R-A EPSのget_cikを登録簿を読むだけにし、cik_lookup.csvの書き込みを消す」）。`get_cik`は`common/sec_data/tickers.py`の`get_cik`を呼ぶ。止める条件の書き手1/6はこれで0/5
   - （済 2026-10-21）一覧のスクリプトの読み手をパスの全体で照合する直し（件名「fix: R-A 一覧のスクリプトの読み手をパスの全体で照合する」）。HypeCoreの`tickers.json`の読み手15件→3件。rccのCHECK-INVは約21秒
   - （済 2026-10-21）HypeCoreの段階2・3: 第1部（hypecore.html・Step SummaryのLC・Rec・Extreme Fearのページを削除、detail.htmlの7区画は残す）・第2部（CHECK-INVをHypeCoreにも、rccのCHECK-INVは約32秒）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「HypeCoreの段階」
   - （済 2026-10-21）HypeCoreの段階1の下書き: `scripts/inventory/build_output_inventory.py --layer hypecore` → `hypecore_layer.json`・`hypecore_layer.md`。**次はKoichiさんの判断（段階2）**: 画面の区画（detail.html 7区画・index.html 1区画）の「投資判断に使っているか」、本番外の`src/value/hypecore/hypecore.html`、Step Summaryの`lifecycle_label`・`recommendation`（FINDINGS 2026-10-21）、範囲外の`docs/value-monitor/extreme-fear/`をどの段階で扱うか（チャット側）
     出力3（ファイル3）、読み手0件0・テストだけ0、画面が読むキー49（書き手なし0）、誰も読まないキー0、規則の二重9（HypeCoreを含むもの1: TTMの作り方）。止める条件は書き手0%・読み方0%。キーは抜き取りでなく全ファイル（98銘柄）で照合。CHECK-INVはsec・tanukiのまま（rccのCHECK-INVは25.5秒→25.7秒）
     一覧のスクリプト: `if __name__ == "__main__":`の中の代入をモジュールの名前に（HypeCoreのdocs/への写しとtickers.jsonの書き先が決まった。sec・tanukiの一覧は「画面（経由）」の列だけ変わった）、.py以外の本番外のファイルにimportの照合を当てない
   - （済 2026-10-20）TANUKIの保留2件: 今日の特選銘柄を機能ごと削除（`ad6af70b5c`）、誰も読まない14キーの書き込みをやめた（第2部のcommit）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「TANUKI VALUATION・TANUKI Scoreの段階」
   - （済 2026-10-20）TANUKIの段階2・3: `d180cf8bab`（本番外の4つ・tanuki_score/のJSON 2つを削除）・第2部のcommit（CHECK-INVをTANUKIにも）
   - （済 2026-10-20）TANUKIの段階1の下書き: `scripts/inventory/build_output_inventory.py --layer tanuki` → `tanuki_layer.json`・`tanuki_layer.md`。出力13（ファイル11・人が見るもの2）、読み手0件0・テストだけ0・1件2・2件以上9。
     画面が読むキー369のうち書き手なし15、書き手があるのに誰も読まないキー53。規則の二重10（検出式10種のうちTANUKIを含むもの5: 期の名前・割安割高のしきい値・成長率の上限下限・β・WACC・FCFの基準）。
     止める条件には当たらない（書き手7.1%〈remove_legacy_tanuki_score.pyの{path}〉・読み方5.4%）。本番外のコードの候補4つ（diag_iv_trace.py 180行・growth_model_audit.py 152行・remove_legacy_tanuki_score.py 75行・pipeline_log.txt〈UTF-16のログ〉、どれも参照0件）。CHECK-INVはSEC層だけのまま
   各段階の進め方: SEC層と同じく`scripts/inventory/build_output_inventory.py`で
   書き手・読み手（保存済みファイル／その場で計算）・画面・定義・規則をASTとgrepで作り、Koichiさんの残す／消すの判断（段階2）→削除→CHECK（段階3）の順。CHAT_RULES.md「発見の溜め方と根治の判断」5
   - （済 2026-10-20）SEC層の段階1〜3: `5dda340c96`（一覧）・`b6294a559b`（削除）・第2部のcommit（CHECK-INV-1〜4）。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「SEC層の段階」
   - SEC層の保留4件は2026-10-20に決着（残す2・削除で3ファイル。BACKLOG.mdの`[[OUTPUT-INVENTORY-CHECK-1]]`「SEC層の段階」）
   - F3の残りの4種（HypeCore `low_base_effect`・Stonks `fields_missing`・EPS `maturity_monitor.alert`・`market_data_violations_log`）は、それぞれのサブシステムの段階で判断する（`market_data_violations_log`は2026-10-22に削除で済）
3. （済 2026-10-21）R-C `[[LAYER3-FIRST-FILED-DATE-1]]`: `first_filed`・`first_val`、Q4の逆算を年次と同じ時点の値どうし、CHECK-64。APPの理論株価は戻らない（シミュレーション −1.47%。窓の中の基準の混在は`FINDINGS.md` 2026-10-21、[[STAGE-V2-ROLLOUT-1]]で決める）。公開の確認は`CLAUDE_CODE_START.md`「次回の確認手順」11。TAIL側の残りは`[[TAIL-REVIEW-PERIOD-FILTER-1]]`
4. （済 2026-10-26）`[[MARKETDATA-DAILY-HISTORY-POLICY-1]]`（日足の履歴の決まりと、登録の手順への過去分の取り込み）。次の新規銘柄の登録の前に必要
5. HypeCoreのstageの定義v2の検証の再開（`[[HYPECORE-STAGE-TIMESCALE-1]]`・`[[STAGE-V2-ROLLOUT-1]]`、2026-10-14から一時停止中）— 依存: 3・4の後。再検証は§7(a)〜(d)の方法で

**後回し（2026-10-19 初回の束ねの根治策）**: R-C2 `[[METHOD-CHANGE-PUBLISH-TIMING-1]]`・R-X `[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]`・R-D `[[NAV-MOBILE-1]]`（R-Dは2026-10-29に済、`2d3defffab`）。
2026-10-15登録の後回しの5件（`[[DAILY-PICK-RICE-SCORE-MISSING-1]]`・`[[RICE-WARNINGS-ALWAYS-TRUE-1]]`・`[[SEC-GATE-PER-TICKER-NG-BLOCKS-ALL-1]]`・`[[METHOD-CHANGE-LAYER3-EARLY-PUBLISH-1]]`・`[[TAIL-REVIEW-BACKFILL-DATA-PERIOD-1]]`）は、束ねで各根治策に統合した（BACKLOG_DONE.md「2026-10-19（初回の束ね）」）

- **2026-11-02〜11-03（根治策4件の実装と公開・終業のブラッシュアップ）**: チャット側の指示で、11-01の束ねの根治策4件のうち3件を実装し、FCFは段1〜段3を計算方法の変更として公開した。
  - `[[FCF-DEFINITION-SINGLE-SOURCE-1]]`: 段1・段1b（FCFの式を`common/sec_data/fcf.py`の1か所に、リースの負債、CapExの候補、構造的赤字の下限）・段1の残り（凍結は入力だけ `65a9fbe4a2`）・
    段2（設備投資の符号を差し引きの前に、負のTTMは欠け `3c58eb2bf6`）・段3（FCFの注記を使った期〈TTM〉で、調整後EPSの公正価値の調整を年度でそろえる 同）。公開はID `-1`〜`-3`。
    `-3`は理論株価がINTU +0.34%だけ、判定の変化0、fundaはSOUN 60→35（試算は60→50、手元のEPSの試算と公開のEPSの差。FINDINGS 2026-11-03）。段4・段5が残る
  - `[[METHOD-CHANGE-PUBLISH-TIMING-1]]`（印をscopeの銘柄・初めて読んだ実行だけに）: 手順21の2回目でHypeCoreも合格して移設。Stonks・ROTCEの最初の実行は手順22
  - `[[COMMON-PATH-GUARD-1]]`（`7c3f0c5744`・`9515653377`、外部の取得とt+Nの数え方の禁止のテスト）・`[[MARKETPULSE-CALENDAR-ECON-FETCH-1]]`・`[[SYSHEALTH-SEVERITY-MISMATCH-1]]`を移設。
    `[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]`（`4570610dfa`）・`[[CHECK-REFERENCE-DEFINITION-1]]`（`38e475edb7`、System Healthの重大度の表・出力の一覧のキーを書き手のコードで・rcc CHECK-68）・
    `[[MARKETDATA-DAILY-ROW-WRITE-1]]`（`2395a604b5`、日足を書く関数を1つに・確定の行は上書きしない。NIY=Fの平らな足777行に足なしの印、GC=Fの2行を理由つきで置き換え）は実装済みで11-04朝の確認待ち
  - 終業のブラッシュアップ: CLAUDE_CODE_START.mdの次回の確認手順を11-04朝の確認（手順24・17の追加・18〜20・22・23）を先頭に並べ直し、確かめる順を書き直した。FINDINGSに1行（手元のEPSの試算とscope・Discordの内訳）。
    アクティブ11件（`^### [`の機械カウント）、BACKLOG.mdの中のID重複0、BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0、移設の印107件（BACKLOG_DONE.md 106・IDEAS_AND_WATCH.md 1、段落ごとの機械の数）で先はすべてある。rcc NG 0・WARN 219
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（変わらず）、二重実装の規則 **14**（CHECK-INV-3の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20の2。変わらず）、サブシステム 10、
  Python 71,323行・145ファイル（前回の終業`065646f693`の69,629行・140ファイルから+1,694行・+5ファイル: `fcf.py`・`finance_lease.py`・`fetch_failure.py`・`reference_check.py`等、根治策の実装）、
  テスト38,235行・166ファイル（+1,586行）、docs配下のHTML・JS 20,343行・20ファイル（±0）、ワークフロー21本。数え方は10-28と同じ（`git ls-tree`のPythonからtestsと`test_`を除き、改行の数。
  10-30の終業の`0a25183144`で数え直して68,868行・35,722行・20,343行が一致）。増えた分は全部「数を増やさない」の対象外（束ねで決めた根治策の実装と、その再発を止めるテスト）
- **2026-11-01（Market Pulseの大きく動いた日の事後分析の準備・終業のブラッシュアップ）**: チャット側の指示で、EPIC `[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]]`の調査・登録と、1/8〜4/8の実装をした。
  - 調査（読み取り）と登録 `b9d170bb3f`: 10-30（S&P500 −1.82%、ギャップが動きの64%）・9-21の事後分析の実現可能性。FINDINGSに4行、BACKLOG（高）にEPICと前提の3件（アクティブ7→11）
  - 1/8 `[[MARKETPULSE-CALENDAR-ECON-FETCH-1]]` `8fcd156800`: 予定の経済指標（FRED）が10-24から毎回`MissingSchema: Invalid URL 'releases/dates'`で失敗していた（R-E2で`fred_get`がパスを受けるようにしたのに、呼び出し元がURL全体の関数を渡していた。試験は差し替えた関数しか通していなかった）。FRED・FRBの取得の関数を分け、既定の経路を通す試験を足した。`[[EXTERNAL-API-NONJSON-2XX-RETRY-1]]`（中）を登録（アクティブ12）。記録 `427eb801d8`
  - 2/8 `[[MARKETPULSE-HEADLINES-CNBC-STALE-1]]` `faa452e1b9`: CNBC id 10000664（名前は"CNBC Markets"、中身はFinance〈型E〉）は200のまま10-21 15:30 UTCの記事で止まっていた。配信元をCNBC Earnings・Yahoo Finance S&P 500・Google News ビジネス（US）の3本に、訳と判定のmax_tokensを8000→16000。記録 `b9329741c9`。別件でFINDINGSに「出力の一覧が古いのにCHECK-INVはNG=0で通る」理由の1行 `27bff5b900`
  - 3/8 ① 見出しの日ごとの積み足し `32f336a225`: `headlines_store.py`（積み足しの1か所。記事の時刻のETの日付、正規化したリンク→題名で重複を除く、also_in・title_updates）・`headlines_fetch.py`・新しいワークフロー`Market_Pulse_Headlines.yml`（6時間ごと、Grokなし、新しい記事が無ければcommitしない）・夜の回は訳と判定を写す・System Health [N]（12時間⚠️・24時間🔴）。追加の指示で`merge=ours`をやめ、`headlines_push.py`（衝突したらリモートの版に戻し`${RUNNER_TEMP}/headlines_pending.json`で積み足し直す、3回だめならjob失敗）`11775155c2`。記録 `309d68188b`・`ac8d664a60`
  - 4/8 ② 5分足の保存 `9cd26116a8`: `intraday_store.py`（10本〈8本＋ES=F・NQ=F〉、ETの日付で1ファイル、列の配列OHLCV・整形なし、直近10取引日のうち無い日・足りない日だけ取り直す、引けの前の今日は書かない）・夜の回から呼ぶ・System Health [O]（直近の取引日のファイルが無ければ⚠️）。STEP 0で「1日50KB超」「08-07〜は取れない〈Yahooは今日から60日（暦日）〉」で止めて報告し、形B・09-04〜に決定。最初の一回のデータ `21c4db3b1d`（49ファイル・3.0MB、取引日40日は10本そろい、09-21・10-30を含む）。記録 `eb9b1f8a3f`（EPICの「5分足は60営業日」を訂正）
  - 手順17・18の時刻は冬時間に直した（Market Pulseは21:30 UTC頃＝06:30 JST）。次回の確認手順17〜20は11-03朝
  - 終業のブラッシュアップ: アクティブ12件（`^### [`の機械カウント）、移設0件（今日の4件は本番の確認待ちで残す）。BACKLOG.mdの中のID重複0、BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0。Market Pulse Headlinesは13:05 UTCの時点で手動・cronとも0回（12:40の枠が遅れているか、足したばかりのscheduleがまだ有効でない）。SEC_Data_Update（12:00 UTCの枠）も未起動で、手順13・5・束ねは次回に回した。SYSTEM_MAP.mdにheadlines_fetch.py・headlines_push.pyと[N]・[O]を足した。ゲート: pytest `tests/ src/subport/day_trade/test_logic.py` 2650件成功・6件スキップ、audit 0、rcc NG=0・WARN=226
- **2026-10-30 夜（終業のブラッシュアップ・2回目）**: CLAUDE_CODE_START.mdの次回の確認手順を更新（確かめる順は 10-31朝の16 → 11-01の13・5と束ね → 11月上旬の15 → 束ねの後の`[[METHOD-CHANGE-PUBLISH-TIMING-1]]` → 起きた回の2・9。手順15の本文を日時の順に13・5の後へ）、2026-10-30 夜の日付つきのブロックを足した。
  アクティブ8件（`^### [`の機械カウント。`[[MACRODATA-FRED-IMPORT-PATH-1]]`の登録で7件→8件、手順16の確認まで残す）。
  BACKLOG.mdの中のID重複0・BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0・移設の印は**97件**（BACKLOG_DONE.md 96・IDEAS_AND_WATCH.md 1。正規表現`^（[[ID]]は…（BACKLOG_DONE.md|IDEAS_AND_WATCH.md）`の機械の数）で、先はすべてある。今夜の移設は0件。**数え方の注記（一度だけ）**: 10-29 夜の「94件」と10-30の「96件」は前回の数に手で足した数で、機械で数えると1件多い（10-30の時点で97件。同じIDの印の重複は無い）。以後は機械の数を書く。BACKLOG_DONE.mdの中で同じIDの✅見出しが複数あるのは12 IDで変わらず。FINDINGS.mdの未登録（束ねる前）は18行（今夜1行）。
  **今夜のまとめ**: 読み取りの調査（A: `[[SYSHEALTH-SEVERITY-MISMATCH-1]]`は10-25〜10-30の6回でOverall「⚠️ WARNING（問題1件）」と終了コード1が一致、手元で組み立てたDiscordの1行も🟡・WARNING。Discordに届いた本文をKoichiさんが見たら移設。B: `[[METHOD-CHANGE-PUBLISH-TIMING-1]]`のSTEP 0をBACKLOGの項目に記録、実装は11-01の手順13と束ねの後）→調査の途中で見つけた`[[MACRODATA-FRED-IMPORT-PATH-1]]`（FREDの25系列が10-24夜から全滅）を登録・修正 `3de80f90cf`・埋め戻し `19bdd8b965`・記録 `557c38f4de`（FINDINGS 2026-10-30の2行目、束ねの入力18行、手順16）
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（変わらず）、二重実装の規則 **14**（変わらず）、サブシステム 10、Python 68,868行・136ファイル（前回の終業`1b74be5549`の68,863行から+5行: `common/macro_data/fetcher.py`）、テスト35,722行・154ファイル（+157行: `tests/test_workflow_script_imports.py`）、docs配下のHTML・JS 20,343行・20ファイル（±0）、ワークフロー20本、アクティブBACKLOG 8件。数え方は10-28と同じ（`git ls-tree`、改行の数）。+162行は全部「数を増やさない」の対象外（不具合の根治と再発防止のテスト）
- **2026-10-30（終業のブラッシュアップ）**: CLAUDE_CODE_START.mdの次回の確認手順を更新（手順14を済に、手順15を足した。確かめる順は 11-01の13・5と束ね → 起きた回の2・9 → 11月上旬の15）、2026-10-30の日付つきのブロックを足した。
  アクティブ7件（`^### [`の機械カウント。`[[EPS-SHARES-BASIS-MISMATCH-1]]`・`[[TAIL-REVIEW-PERIOD-FILTER-1]]`の移設で9件→7件）。
  BACKLOG.mdの中のID重複0・BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0・移設の印は今日の2件で前回の94件から96件（BACKLOG_DONE.md 95・IDEAS_AND_WATCH.md 1）、先はすべてある（正規表現`^（[[ID]]は…BACKLOG_DONE.md`で機械的に数えると97件で、前回の終業の`0f6c884e36`でも95件と1件多く出る。数え方の差で、今日の差は+2）。BACKLOG_DONE.mdの中で同じIDの✅見出しが複数あるのは12 IDで変わらず。FINDINGS.mdの未登録（束ねる前）は17行（今日1行）。
  **今日のまとめ**: 手順14済（チャット側の確認、本番`1ca5367b4e`）→`[[EPS-SHARES-BASIS-MISMATCH-1]]`を移設（`3b2203b39f`）→本番の後に増えたWARN-INV-6（`max_eps_shares`の読み手なし）を、TANUKI SCOREの最大EPS PERのtooltipに分母の株式数と基準を常に出して解消（`74e675255e`、WARN 227→226）→`[[TAIL-REVIEW-PERIOD-FILTER-1]]`（STEP 0で後付けは28本〈NVDA_2026Q2は外れる〉、コード `f9a7563010`・28本の印 `61635da542`・記録と移設 `5936daf37b`。比較・集計から外す期の判定は`review_status.is_comparable()`の1か所、予測の振り返りは照合できる予測が全銘柄0件に〈2027Q1ごろまで空〉）→手順15とFINDINGS 2026-10-30の1行（`9c6c2fa732`）
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（変わらず）、二重実装の規則 **14**（CHECK-INV-3の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20の2。TAILの一覧に足した規則「比較・集計から外すレビュー」は1か所で二重ではない）、サブシステム 10、
  Python 68,863行・136ファイル（前回の終業の68,720行から+143行: `src/tail/quarterly_review_generator.py` +100・`review_status.py` +50・`prediction_tracker.py` −11・`scripts/inventory/inventory_layers.py` +4）、テスト35,565行・153ファイル（+183行: `tests/test_tail_review_period_filter.py`）、docs配下のHTML・JS 20,343行・20ファイル（+28行: TAILの`detail.html` +12・`index.html` +8、TANUKI SCOREの`index.html` +8）、ワークフロー20本、アクティブBACKLOG 7件。
  数え方は10-28と同じ（`git ls-tree`のPythonからtestsと`test_`を除き、`wc -l`と同じく改行の数。前回の終業の`0f6c884e36`で数え直して68,720行・35,382行・20,315行が一致）。+354行は全部「数を増やさない」の対象外（不具合の根治と、その根治で出た読み手なしのキーの解消）
- **2026-10-29 夜（終業のブラッシュアップ）**: CLAUDE_CODE_START.mdの次回の確認手順を更新（確かめる順は 10-30朝の14 → 11-01の13・5と束ね → 起きた回の2・9）、2026-10-29 夜の日付つきのブロックを足した。
  アクティブ9件（`^### [`の機械カウント。`[[NAV-MOBILE-1]]`・`[[PORTFOLIO-TABLE-OVERFLOW-1]]`の移設で11件→9件。`[[EPS-SHARES-BASIS-MISMATCH-1]]`は実装済みで手順14まで残す）。
  BACKLOG.mdの中のID重複0・BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0・移設の印94件（BACKLOG_DONE.md 93・IDEAS_AND_WATCH.md 1）の先はすべてある。BACKLOG_DONE.mdの中で同じIDの✅見出しが複数あるのは12 IDで変わらず。FINDINGS.mdの未登録（束ねる前）は16行（今夜は足していない）。
  **今夜のまとめ**: `[[EPS-SHARES-BASIS-MISMATCH-1]]`（`a6e31f9b2d`・`d591289cc2`。最大EPSの分母をTTMの期間の加重平均の株式数に、手元の全96銘柄でmax_eps系以外は差0・1%超55銘柄、10-30朝に手順14）→
  `[[NAV-MOBILE-1]]`（`2d3defffab`・`8e59e4f068`・`98a5465501`。390pxでナビを横スクロールの1行に、全15ページのヘッダーが低くなる）→`[[PORTFOLIO-TABLE-OVERFLOW-1]]`（`c60cd8aad2`・`667859f3ca`・`d4e6124e2b`。CASHのラベルを短く、表が入れ物に収まる）
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（変わらず）、二重実装の規則 **14**（CHECK-INV-3の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20の2。TANUKIの一覧に足した規則「EPSの分母の株式数」は1か所で二重ではない）、サブシステム 10、
  Python 68,720行・136ファイル（今日の終業の68,670行から+50行: `pipeline.py`・`scripts/inventory/inventory_layers.py`）、テスト35,382行（+29行: `tests/test_tanuki_max_eps.py`）、docs配下のHTML・JS 20,315行・20ファイル（+27行: `site-nav.js`・TANUKI SCOREの`index.html`。`site-theme.css`はCSSで数えない）、ワークフロー20本、アクティブBACKLOG 9件。
  数え方は10-28と同じ（今日の終業の`79bb736750`で数え直して68,670行・35,353行・20,288行が一致）
- **2026-10-29（終業のブラッシュアップ）**: CLAUDE_CODE_START.mdの次回の確認手順を更新（手順8を済に、確かめる順は 11-01の13・5と束ね → 起きた回の2・9）、2026-10-29の日付つきのブロックを足した。
  アクティブ11件（`^### [`の機械カウント。`[[MACRO-PULSE-FOMC-REGIME-INVALID-1]]`の登録で13件、`[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]`と2件の移設で11件）。
  BACKLOG.mdの中のID重複0・BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0・BACKLOG_DONE.mdへの移設の印91件の先はすべてBACKLOG_DONE.mdにある（ほかにIDEAS_AND_WATCH.mdへの印1件〈`[[EXTERNAL-TRIGGER-MARKETPULSE-RECHECK-1]]`、先はある〉。10-28の「90件」はこの1件を含む数で、今日の2件で92件）。
  BACKLOG_DONE.mdの中で同じIDの✅見出しが複数あるのは12 IDで、10-28と同じ。FINDINGS.mdの未登録（束ねる前）は16行（今日は足していない）。
  **今日のまとめ**: 手順8の調査（run `40802582209`、Grokが`regime`に`HOLDING`）→`[[MACRO-PULSE-FOMC-REGIME-INVALID-1]]`の登録・修正（`8616e06c71`: プロンプトに選べる値と意味、dominant_concernの検査、ラベルは`_CONCERN_LABELS`の1か所で決める）→
  update-scheduleの手動実行（run `40856853804`）で手順8済、2件を移設（`4bcd823efb`）
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（変わらず）、二重実装の規則 **14**（CHECK-INV-3の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20の2。変わらず）、サブシステム 10、
  Python 68,670行・136ファイル（10-28の68,646行から+24行: `src/market/macro_pulse/05_main.py`）、テスト35,353行（+53行: `tests/test_macro_pulse_logic.py`）、docs配下のHTML・JS 20,288行・20ファイル（変わらず）、ワークフロー20本、アクティブBACKLOG 11件。
  数え方は10-28と同じ（`git ls-files`のPythonからtestsと`test_`を除き、`wc -l`と同じく最後の改行の無い行は数えない。10-28の終業の`d4f1b9d8ab`で数え直して68,646行・35,300行・20,288行が一致）
- **2026-10-28（終業のブラッシュアップ）**: CLAUDE_CODE_START.mdの次回の確認手順を更新（手順7を済に、確かめる順は 10-29夜の8 → 11-01の13・5と束ね → 起きた回の2・9。手順8は朝→夜、07:15 JSTの実行を`gh run list`で先に確かめる）、
  2026-10-28の日付つきのブロックを足した。アクティブ12件（`^### [`の機械カウント。`[[MACRO-PULSE-SLOT-ROWS-1]]`の移設で11件、`[[PORTFOLIO-TABLE-OVERFLOW-1]]`の登録で12件。`[[PORTFOLIO-MEMO-COLUMN-WRAP-1]]`は同じ日に登録・移設）。
  BACKLOG.mdの中のID重複0・BACKLOG.mdとBACKLOG_DONE.md・IDEAS_AND_WATCH.mdとの重なり0・移設の印90件の先はすべてBACKLOG_DONE.mdにある。BACKLOG_DONE.mdの中で同じIDの✅見出しが複数あるのは12 IDで、10-26の終業（`73d7e1b085`）と同じ（今日は増えていない）。
  FINDINGS.mdの未登録（束ねる前）は16行（2026-10-28の1行を足した）。
  **今日のまとめ**: 手順7済（`[[MACRO-PULSE-SLOT-ROWS-1]]`、文書だけ）→SOFIの会社発表ROTCE 2026-Q3（9.9%）の登録と出典の更新（設定と生成データ）→FINDINGS 2026-10-28（`rotce.py`の銘柄指定の実行で`_summary.json`が1銘柄になる）→
  `[[PORTFOLIO-MEMO-COLUMN-WRAP-1]]`（明細表のメモをinfo-tooltipに、PLTRの行 465px→56px）→`[[PORTFOLIO-TABLE-OVERFLOW-1]]`の登録（実装はしない）
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1（HypeCoreの`low_base_effect`。一覧の11段階の読み手0件はすべて0）、二重実装の規則 **14**（CHECK-INV-3の規則の種類12〈WARN 20件〉＋MAC-11・MAC-20の2。変わらず）、サブシステム 10、
  Python 68,646行・136ファイル（10-26の終業と同じ。今日は`.py`の変更なし）、テスト35,300行、docs配下のHTML・JS 20,288行・20ファイル（`docs/portfolio/index.html`の1行を置き換え、行数は同じ）、ワークフロー20本、アクティブBACKLOG 12件。
  数え方は10-16と同じ（`git ls-files`のPythonからtestsと`test_`を除き、`wc -l`と同じく最後の改行の無い行は数えない。10-26の終業の`73d7e1b085`で数え直して68,646行・35,300行・20,288行が一致）
- **2026-10-26（終業のブラッシュアップ）**: CLAUDE_CODE_START.mdの次回の確認手順を日時の順に並べ直し（10-29の8 → 10-31の7 → 11-01の13・5と束ね → 起きた回の2・9。済んだ1・3・4・6・10・11・12は番号だけ）、11-01の束ねの入力の一覧（FINDINGS.mdの未登録の15行＋NIY=F）。`[[MARKETDATA-DAILY-HISTORY-POLICY-1]]`をBACKLOG_DONE.mdへ（アクティブ13→12件、`^### [`の機械カウント。`[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]`は10-29の確認まで残す）。ID重複0・BACKLOG_DONEとIDEAS_AND_WATCHとの重なり0（BACKLOG_DONEの中の同じIDの見出し13件は2026-10-09から同じ）。一覧（output_inventory）の古い8層（sec・tanuki・hypecore・eps・stonks・tail・market_pulse・portfolio）を作り直した（行番号と本番のデータの差。EPSの誰も読まないキー14→3は10-21に書き込みをやめたキーが本番のファイルから消えたため）。
  **今日のまとめ**: 日曜の連鎖の確認（A済・11②はHONを除き済・5は残す）→TSLA（新しい10-Qの実際の業績）・HON（ベースの混在）の調査→`[[QUARTERLY-BASIS-MIX-1]]`（案1・案4、HONの公開、report.txtの組み替えの3行）→`[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]`→`[[MARKETDATA-DAILY-HISTORY-POLICY-1]]`と9銘柄の日足の取り込み
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **14**（CHECK-INV-3の規則の種類12＋MAC-11・MAC-20の2。今日は変わらず）、サブシステム 10、Python 68,646行・136ファイル（今日の始め〈`6f34e661a7`の前〉の68,146行・135ファイルから+500行・+1ファイル: `6f34e661a7` +387・`e7e289c5e7` +21・`62ca8135a7` +73・`1d6c35f81a` +19）、テスト35,300行（+323）、docs配下のHTML・JS 20,288行・20ファイル（+5、stock.htmlの注記）、ワークフロー20本、アクティブBACKLOG 12件。
  **行数の増加の扱い**: +500行はすべて「数を増やさない」の対象外（新しい機能・出力ではない）。+387・+21は不具合の根治（TTMが新旧のベースで混ざりHONの理論株価が−84.95%になった件。Koichiさんの判断）、+73は不具合の根治（FOMCの声明が次の月の最初の土曜まで反映されない件）、+19は手順の抜けの補完（登録の時の日足の過去分の取り込み）（+92はチャット側の判断）。CHAT_RULES.md「発見の溜め方と根治の判断」6
- **2026-10-26（[[QUARTERLY-BASIS-MIX-1]]の実装と案1の公開）**: 1 `6f34e661a7`（案4は「組み替えた申告」の条件だけ・案1の印・CHECK-66・method_change 10-26・11-01・11-02）。前後で変わるのはHON・RCATだけ、保有の9銘柄は変化0。手動のTANUKI VALUATION run 40297293158でHONに印・WATCH・funda 25。案4は11-01のSEC_Data_Updateで公開（次回の確認手順13）。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **14**（CHECK-INV-3の規則の種類12＋MAC-11・MAC-20の2。変わらず）、サブシステム 10、Python 68,533行・136ファイル（68,146行・135ファイルから+387行・+1ファイル: basis_mix.pyを足し、Layer3・TANUKI・HypeCore・rccに印の扱い。減らしたものは無い）、テスト35,158行（+181）、docs配下のHTML・JS 20,288行・20ファイル（+5）、ワークフロー20本。TANUKIのlatest.jsonの`basis_mix.restated`（組み替えた期の明細）は画面が読まず、一覧の「誰も読まないキー」に入った（50→51。下の続きで50に戻した）。
  **+387行の理由**: 不具合の根治のため（TTMが新旧のベースで混ざり、HONの理論株価が122.45→18.43〈−84.95%〉になった件）。新しい機能・出力ではないので、CHAT_RULES.md「発見の溜め方と根治の判断」6の「数を増やさない」の対象外（2026-10-26、Koichiさんの判断）
- **2026-10-26（軽い2件: [[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]・[[MARKETDATA-DAILY-HISTORY-POLICY-1]]）**: 1 `62ca8135a7`（新しいFOMC声明が出たら、その月の行があってもREGIME・主眼を判定し直す。
  `update_fed_context()`は週1回〈土曜の--update-schedule〉しか呼ばれないため、毎日の実行に「新しい声明があるときだけ」の呼び出しを足した。FRBの呼び出しは`external_api.frb_get`。確認は10-29朝〈次回の確認手順8〉）、
  2（日足の履歴の決まりをUPDATE_SCHEDULE.md 3章に、register_ticker.pyにStep 1.5〈その銘柄だけ2021-01-01から取り込む〉。上場日より遅く始まる9銘柄〈どれもS&P500の構成銘柄で登録銘柄ではない〉は報告だけ）。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **14**（CHECK-INV-3の規則の種類12＋MAC-11・MAC-20の2。変わらず）、サブシステム 10、
  Python 68,646行・136ファイル（68,554行から+92行: 1で+73〈05_main.py +64・external_api.py +9〉、2で+19〈register_ticker.py〉。減らしたものは無い）、テスト35,300行（+117）、docs配下のHTML・JS 20,288行・20ファイル（変わらず）、ワークフロー20本。
  +92行（`62ca8135a7`・`1d6c35f81a`）は不具合の根治・手順の抜けの補完のため、「数を増やさない」の対象外（チャット側の判断、2026-10-26）
- **2026-10-26（9銘柄の日足の過去分の取り込み、Koichiさんの判断）**: データ `87afc91f23`（AVGO・BE・ILMN・P・SKYD・TWLO・VMRK 2021-01-04〜、RDDT 2024-03-21〜・VYLR 2026-10-01〜〈上場日〉。1銘柄ずつ`fetcher.py <T> --backfill --start 2021-01-01`）。
  `backfill_daily_prices`は同じ日付を新しい取得値で上書きし、重なる230行で出来高199件・始値27件・高値67件・安値76件・終値1件〈0.0018%〉が変わったため、取り込みの前の行に戻し新しい日付の行だけを足した（差分は追加だけ）。印は既存の銘柄と同じ（`_validation_warnings`だけ）。
  Market Pulseのブレッスの分母（基準日2026-10-23・503銘柄、手元で数えた。market_data.jsonは作り直さない）: 50日線 494→502、200日線 492→500、52週の窓 491→499（VYLRは17本で入らない）。参考: 50日線より上 58.3%→58.0%、200日線より上 56.1%→55.8%、新安値 12→10。
  **終業の数**: コードの変更なし（上と同じ）
- **2026-10-26（[[QUARTERLY-BASIS-MIX-1]]の残り: report.txtの組み替えの明細・画面の確かめ）**: 1 `e7e289c5e7`（report.txtの「ベースが混在」の注記に、組み替えた期・項目・前の申告の値 → 組み替えた値・変化率を変化の大きい順に3件まで。`basis_mix.restated`に読み手ができ、誰も読まないキー 51→50）。
  HONは「2025Q3 営業利益 2,407M → 866M（−64.0%）・CapEx 374M → 150M（−59.9%）・売上 10,408M → 4,929M（−52.6%）」（CapExは`basis_mix.restated`の値〈Layer3の今の値〉で、BACKLOGの調査・指示の例の41Mとは違う。41Mの出どころとの照合はしていない）。
  前後の比較（手元でTANUKI全96銘柄、Grok・SECは呼ばない）: report.txtはGeneratedの行を除きHON以外の95銘柄が同じ。CHECK-INV NG=0。画面（Playwright、手元）: HONに注記・WATCH・DCF信頼性LOWの文、consoleのエラー0。TSLAは`6f34e661a7`の前のstock.htmlと本文が同じ。
  **終業の数**: 1で Python 68,554行・136ファイル（+21行。不具合の根治の続きで、上と同じく対象外）、ほかの数は上と同じ。誰も読まないキーは50（10-26の前と同じ）
- **2026-10-26（[[QUARTERLY-BASIS-MIX-1]]の登録とシミュレーション。実装は止めた）**: 1 `1f0d0f81bc`（FINDINGSに4行: TSLAのFCFの注記の文言〈E〉・`_calc_fcf`のリース〈B〉・anomalyの読み手なし〈A〉・TSLAのEPSの調整のずれ〈C〉）、2 `08a6c84b1c`（BACKLOGに登録、アクティブ12→13件）。
  案4（YTDのベースのずれ・逆転で四半期を欠けに）・案1（ベースが混在の印）を全98銘柄で試算し、止める条件（HON・RCATのほかに理論株価1%以上・判定の変化）に当たった: 案4の逆転の条件でALABの理論株価 −11.37%（156.77→138.95、判定は変わらない）。
  結果はBACKLOG.mdの[[QUARTERLY-BASIS-MIX-1]]の「シミュレーション（2026-10-26）」。コードは変えていない（試算のコードはscratchpadに退避）。次はチャット側が直し方を決める。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **14**（CHECK-INV-3の規則の種類12＋MAC-11・MAC-20の2。10-24と同じ）、サブシステム 10、
  Python 68,146行・135ファイル（10-24と同じ）、テスト34,977行、docs配下のHTML・JS 20,283行・20ファイル、ワークフロー20本。FINDINGSの型A（anomalyの読み手なし）は印のキーで出力のファイルではないため、一覧の数には入れていない
- **2026-10-24（R-E2 [[EXTERNAL-API-CLIENT-UNIFY-1]]）**: 1 `dbb8fb4694`（`common/external_api.py`を新設し、Grok 10ファイル11か所・SEC 10ファイル・FRED 3ファイルをそこから呼ぶ。SECのUser-Agentは環境変数から、SECを呼ぶワークフロー7本がsecretを渡す）・3 `324d3a62b0`（FINDINGS 3行を済、BACKLOG_DONE、SYSTEM_MAP）。
  前後で同じ（SEC・FREDの26の結果と送るリクエスト47件、Grok 13の呼び出しの送る中身と読み方、FREDの系列3つ）。TANUKI_TAIL_RSS_Monitor run 39980369717でsecretが渡り取得が成功。アクティブBACKLOG 12件。
  10-25の確認（手順11②・手順12・日曜の束ね）をCLAUDE_CODE_START.md「次回の確認手順」の先頭に。束ねの入力にMACRO PULSEのt+N（連邦の営業日）とNIY=Fの古い行（10-05〜10-07の3行）。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **14**（CHECK-INV-3の規則の種類12＋MAC-11・MAC-20の2。17から−3: Grokの宛先・Grokの呼び方〈TAIL〉・FREDの直接の呼び出し）、サブシステム 10、
  Python 68,146行・135ファイル（68,299行から−153行・+1ファイル: external_api.pyを足し、各ファイルの通信・再試行・User-Agentを消した）、テスト34,977行（+70）、docs配下のHTML・JS 20,283行・20ファイル、ワークフロー20本
- **2026-10-23（R-E1 [[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]）**: 1 `06051d0fb5`（calendar_universe.pyを新設し読み手11ファイルをそこから呼ぶ。規則の検出式を「決める所」に）。前後で同じ（2016〜2027年の全日・市場データ層の再生・HypeCore・TANUKI・Market Pulse・MACRO PULSE・rcc・browser_checks）。
  FINDINGSに1行（MACRO PULSEのS&P500のt+Nは連邦の営業日で数える、型C）。NIY=Fの10-07の行は未修正（印は保存の時にだけ付く）。アクティブBACKLOG 13件。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **17**（CHECK-INV-3の規則の種類15＋MAC-11・MAC-20の2。21から−4: 取引日・暫定の足・S&P500の構成銘柄・休場日の一覧の作り方）、サブシステム 10、
  Python 68,299行・134ファイル（68,300行から−1行・+1ファイル: calendar_universe.pyを足し、各ファイルの暦の実装を消した）、テスト34,907行、docs配下のHTML・JS 20,283行・20ファイル、ワークフロー20本
- **2026-10-23（[[HOLDINGS-SINGLE-SOURCE-1]]）**: 第1部 `4173796c92`（Portfolioの画面の保有の表をportfolio.jsonから・区分の警告を削除・CHECK-65）・第2部 `4e5fd23a0b`（discover_config.json〈config/・docs/〉・Discover_Config_Sync.yml・CHECK-32を削除、休眠〈BBAI〉はcik_lookup.csvのstatusのdormant、登録の検証はNG 7→2〈消えたのはP1-Step6の5件〉）。画面・[K]・TAIL・段階7・snapshotは前後で同じ。アクティブBACKLOG 14件。
  **終業の数（新しい数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **21**（CHECK-INV-3の規則の種類19＋MAC-11・MAC-20の2）、サブシステム 10、Python 68,300行・133ファイル（68,359行から−59行: register_ticker.pyのStep 6・registration_validator.pyのDiscoverの検証・CHECK-32を消し、CHECK-65を足した）、テスト34,861行、docs配下のHTML・JS 20,283行・20ファイル（−23行: Portfolioの画面の区分の読み・警告）、ワークフロー20本（Discover_Config_Sync.ymlを削除）
- **2026-10-23（R-Aの終わりの見直し・R-Aを閉じた）**: 見直し1（段階ごとの印を1つの設定に。IO_HELPER_BY_CALLERはSEC層で本当の読み手が消えるため広げない）・2（キーの要約をファイルの中身のhashで控え、CHECK-INVは約117.7秒→約26.9秒）・3（一覧のスクリプトを4ファイルに）・4（二重の規則の数え方を1つに、BACKLOGに[[HOLDINGS-SINGLE-SOURCE-1]]・[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]・[[EXTERNAL-API-CLIENT-UNIFY-1]]、[[OUTPUT-INVENTORY-CHECK-1]]をBACKLOG_DONE.mdへ）。アクティブBACKLOG 15件。
  **終業の数（10-16と同じ数え方。二重実装の規則は2026-10-23からの1つの数え方）**: 読み手の決まっていない出力 1、二重実装の規則 **21**（CHECK-INV-3の規則の種類19〈11段階〉＋検出式で拾えないMAC-11・MAC-20の2）、サブシステム 10、Python 68,359行・133ファイル（68,214行・130ファイルから+145行・+3ファイル: 一覧のスクリプトを4ファイルに分け、キーの控えを足した）、テスト34,845行、docs配下のHTML・JS 20,306行・20ファイル、ワークフロー21本
- **2026-10-22（終業のブラッシュアップ）**: 今日のまとめ。①R-Cの公開の確認①（手順11、APP 1,135.99ドル。HON・FLYWの試算の差はTTMのファイル由来で②で出る）・FINDINGS 型B（SECのUser-Agentの直書き10ファイル10か所）。
  ②R-Aの市場データ層の段階1〜3（出力7→5、検証の結果のログ596ファイル・取り直しの記録・`next_quarter_eps_date`を削除、yfinanceの応答を記録して再生するハーネスで前後同じ、TANUKI・HypeCoreも前後同じ）とTAILの段階1〜3（出力20、`satellite_alerts.json`を削除、誰も読まないキー30は理由を注記）。
  ③一覧のスクリプトの直し（段階ごとの印、APIを使うページの相対パス）。④TAILの`segment_outlook`の生成の停止。CHECK-INVは7段階・約67秒。一覧はsec・tanuki・stonks・market_dataを作り直した（本番のデータの増分〈method_change等〉・F3の表の1行・行の番号）
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 1（HypeCoreの`low_base_effect`。F3の残り。10-21の記録4は10-21の削除を反映していなかった）、
  二重実装の規則 **5（SYSTEM_MAP.mdの【二重】）・21件／13種（一覧の検出、CHECK-INV-3のWARN、7段階）**、サブシステム 10、Python 69,611行・138ファイル（10-21の終業の69,535行・139ファイルから+76行・−1ファイル: 一覧のスクリプトの市場データ層・TAILの設定と解決の機能が増え、市場データ層の検証のログ・取り直しの記録の書き手とsegment_growth_outlook_ai.pyが減った）、
  テスト34,739行、docs配下のHTML・JS 20,308行・20ファイル、ワークフロー21本、アクティブBACKLOG 13件
- **2026-10-21（終業のブラッシュアップ）**: 今日のまとめ。R-C `[[LAYER3-FIRST-FILED-DATE-1]]`（Layer3に最初の申告を持たせ、Q4の逆算を年次と同じ時点の値どうしに。21:34のTANUKI VALUATION〈`f9417ebd89`〉で公開、APPの理論株価1,135.99ドルは試算どおり）。R-A `[[OUTPUT-INVENTORY-CHECK-1]]`のHypeCore・EPS・STONKS SILOの段階1〜3（hypecore.html・Extreme Fearのページ・管理のページ2つ・ワークフロー2本〈TANUKI_CIK_Lookup・TANUKI_Segment_AI〉を削除、STONKS SILOを`src/value/stonks_silo/`へ付け替え、誰も読まないキーをEPS 11・STONKS 10、CHECK-INVは5段階）。BACKLOG_DONE.mdの「2026-10-21（完了）」にR-Aの今日の作業の記録を足した（項目は継続中）。CHAT_RULES.mdに事例43（時点をそろえる直しは基準の日付を1つ決める）・事例44（読み手0件・テストだけは消す前にgrepで人が確かめる）。移設0件（BACKLOGの`### ✅ [`は0件）、アクティブBACKLOG 13件。FINDINGS.mdに1行（使われなくなったsecret）
  **終業の数（10-16と同じ数え方。括弧は10-16の数）**: 読み手の決まっていない出力 4（7）、二重実装の規則 5（5）、サブシステム 10（10）、Python 69,535行・139ファイル（69,535行・159ファイル。行数は同じで、ファイルは20減。10-16の時点〈`5e9f9cb005`〉を同じ数え方で数え直して確かめた）、テスト34,734行（34,046行、+688）、docs配下のHTML・JS 20,308行・20ファイル（24,946行・22ファイル）、ワークフロー21本（23本）、アクティブBACKLOG 13件（54件）
- **2026-10-21（R-AのSTONKS SILOの段階2・3）**: 第1部（フォルダの付け替え・誰も読まないキー10・一覧の取り違えの直し）と第2部（CHECK-INVをSTONKS SILOにも）を別のcommit
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,535行（139ファイル。69,598行から−63行: STONKSの合成ベクトル・角度・誰も読まないキーの書き込みの削除、一覧のスクリプトの判断の記入と参照の照合）、テスト34,734行（+19）、ワークフロー21本、アクティブBACKLOG 13件
- **2026-10-21（R-AのEPSの段階の残り4件・STONKS SILOの段階1）**: 第1部（`TANUKI_CIK_Lookup.yml`・`TANUKI_Segment_AI.yml`と`config/cik_lookup_result.json`を削除、CLAUDE_CODE_START.md「管理の操作の手順」にDamodaranの業種の上書きとportfolioのパスワードを足した）と第2部（STONKS SILOの段階1の一覧の下書き、一覧のスクリプトがworking-directoryの形のワークフローを当てるように）を別のcommit
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,598行（139ファイル。69,552行から+46行: 一覧のスクリプトのSTONKSの設定とワークフローの判定）、テスト34,715行（+16）、ワークフロー21本（23本から−2）、アクティブBACKLOG 13件
- **2026-10-21（R-AのEPSの段階2・3）**: 第1部（管理のページ2つ〈3,650行・596行〉とそのテスト〈32行〉を削除、サブナビの「管理」4か所とportfolioの案内を直した。`workflow_dependencies.json`のlabel・accepts_tickers・input_param・bulk_update_*・new_ticker_orderを削除。EPSの誰も読まないキー11の書き込みをやめた。XAI_API_KEYを外しSECの取得をそろえて前後に回し、EPSの286ファイルは消したキーと時刻のほか同じ、TANUKIの96銘柄のlatest.json〈計算の日時を除く〉・tickers.jsonは同じ）と第2部（CHECK-INVをEPSにも）を別のcommit。FINDINGS 2026-10-21（admin.htmlが消したファイルを読む）はページの削除で済。リンクの監査はページ18→16、リンク切れ・孤立ページ0
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,552行（139ファイル。69,562行から−10行: EPSのキーの書き込み・gen_update_scheduleの確認の削除、一覧のスクリプトのEPSの判断の記入）、テスト34,699行（−5: admin.htmlのテストの削除・EPSの段階3のテスト）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-21（R-AのEPSの`cik_lookup.csv`の書き込みの削除・EPSの段階1）**: 1（`save_cik_map`・`load_cik_map`・SECのAPIで取って書き足す経路を削除、`get_cik`は登録簿を読むだけ。全98銘柄で同じCIK、登録簿に無い銘柄で`cik_lookup.csv`が変わらないテスト）と2（EPSの段階1の一覧）を別のcommit。2で一覧のスクリプトの不足を2つ直した（空の文字列の既定値の引数を呼び出し元からたどる・sys.pathに自分のフォルダを足して読むimportを同じフォルダから探す）。これでTANUKIがEPSの`annual.json`を読むこと（一過性の費用の突合）が見つかり、`annual.json`は「テストだけ」→読み手3件。SEC層・TANUKI・HypeCoreの一覧は、読み手の行（見つかった本番の読み手、経由のたどりが変わったテストの読み手）とHypeCoreの本番外のコードの見出しだけ変わった（SEC層の読み方を決めきれない3.5%→2.8%）。画面が `../../common/sec_data/rotce/${ticker}.json` のようなファイル名がプレースホルダーだけのJSONを読むときも型で照合するようにした（EPSの書き手なしのキー22→4）。FINDINGS.mdに1行（admin.htmlが消したファイルを読む）
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,562行（139ファイル。69,454行から+108行: 一覧のスクリプトのEPSの設定・admin.htmlの確認・パスのたどり、`extract_key_facts.py`の登録簿の書き込みの削除）、テスト34,704行（+80）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-21（R-Aの一覧のスクリプトの読み手の照合の直し・EPSの段階1〈止めた〉）**: 0（今日の特選銘柄の文書の残りを削除済みに）と第1部（読み手をパスの全体で照合、作る時間を約32秒→約21秒）を1つのcommit。第2部（EPSの段階1）は止める条件（書き手が外にもある出力 1/6）で止め、commitしていない。FINDINGS.mdに1行（`save_cik_map`が登録簿を3列で上書きする作り）
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,454行（139ファイル。69,080行から+374行: 一覧のスクリプトの読み手の照合と時間の短縮）、テスト34,624行（+47）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-21（R-AのHypeCoreの段階2・3）**: 第1部（削除。src/value/hypecore/hypecore.html 436行・extreme-fear/index.html 394行・共通のナビ・カード・色、Step SummaryのLC・Rec）、第2部（CHECK-INVをHypeCoreにも。NG 0・WARN 10、約32秒）。
  リンクの監査: ページ18件・リンク181件・リンク切れ0件・孤立ページ0件。IDEAS_AND_WATCH.mdの`[UI-STORY-REDESIGN-1]`に「期待の正体」は段階ごとの定型文であることを追記
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10（Extreme Fearは数えていない）、Python 69,080行（139ファイル。69,065行から+15行: 一覧のスクリプトの設定〈.pyの外のHTML 830行は数に入らない〉）、テスト34,577行、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-21（R-AのHypeCoreの段階1）**: 一覧の下書き（件名「chore: R-A HypeCoreの段階1、出力の一覧の下書き」）。本番の処理は変えていない。FINDINGS.mdに2行（Step Summaryの無いキー、一覧の同じ名前のファイルの読み手の混ざり）
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,065行（139ファイル。68,773行から292行増: 一覧のスクリプトだけ）、テスト34,556行、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-21（R-Aの一覧の作り直し・CHECK-INV-5、R-C）**: 第1部`c4819cf6be`（tanuki_layerの作り直し。誰も読まないキーは34→29〈見込み20。9キーは過去のhistory/・score_historyに残る、FINDINGS.md 2026-10-21〉、CHECK-INV-5は本番のワークフローでWARN）。
  第2部（R-C、件名「feat: R-C Layer3に最初の申告を持たせ、Q4の逆算を年次と同じ時点の値どうしにする」）: `first_filed`・`first_val`・`q4_basis`、Q4の逆算の基準は`implied_q4_value()`の1か所、CHECK-64。
  案1（Q1〜Q3もfirst_val）はシミュレーションでHypeCoreのstageが2か所変わり止めた。結果の表はBACKLOG_DONE.mdの`[[LAYER3-FIRST-FILED-DATE-1]]`「シミュレーション」。method_changeは10-22・10-25・10-26
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5（SYSTEM_MAP.mdの【二重】。参考: 一覧の規則の欄の「Q4の逆算」はHEAD・今とも3ファイル、検出式の二重は6→6）、サブシステム 10、
  Python 68,773行（139ファイル。68,442行から331行増: R-Cのcommon/sec_data。新しい出力・規則は足していない。normalizedのキー`first_filed`は読み手がまだ無い〈[[STAGE-V2-ROLLOUT-1]]で使う〉）、テスト34,556行、ワークフロー23本、アクティブBACKLOG 13件（`[[LAYER3-FIRST-FILED-DATE-1]]`を移設、`[[TAIL-REVIEW-PERIOD-FILTER-1]]`を登録）
- **2026-10-20 夜（R-AのTANUKIの保留2件の決着）**: `ad6af70b5c`（今日の特選銘柄の削除、workflow_dispatch `39427928710` success）、第2部（誰も読まない14キー。96銘柄のlatest.jsonのiv・判定・RICE・TANUKI Scoreは前後で同じ）。CHECK-INVはNG 0・WARN 9、約27秒。FINDINGS.mdにTANUKI_Score_Update.ymlの名前と中身のずれ（型E）を1行〈計24行〉
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 68,433行（139ファイル。69,035行から602行減: daily_pick.py 588・誰も読まないキーの書き込み32・一覧のスクリプトは18行増）、テスト34,343行（−62、daily_pickのテスト）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-20 夜（R-AのTANUKIの段階2・3）**: 第1部`d180cf8bab`（本番外の4つ〈407行とUTF-16のログ〉・tanuki_score/のJSON 2つを削除）。第2部: CHECK-INVをTANUKIにも当て、画面のキーのINV-5・6を足した。今のリポジトリでNG 0・WARN 9（既知の規則の二重 SEC層5・TANUKI 4）、rccのCHECK-INVは約27秒。
  一覧のスクリプトの精度（読み手をパスの全体で照合、画面のキーは<script>の中だけ・ページの中で作る値・.jsonの後ろの${TS}・200ファイルまで全部）。SEC層の一覧はrccの行番号のずれだけ。今日の特選銘柄と誰も読まないキーの削除は保留（上の次の作業の2）
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,035行（141ファイル。69,311行から276行減: 削除407行、一覧のスクリプト130行・rcc 1行増）、テスト34,405行（+50）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-20 夜（R-AのTANUKIの段階1の下書き）**: 一覧のスクリプトに段階の引数（`--layer sec / tanuki`）と、TANUKIの画面の項目の表・規則の検出式4つ・本番外のコードのファイル単位の候補を足した（上の次の作業の2）。本番の処理は変えていない。
  段階を分けるだけの書き換えでは`--layer sec`の結果は今のsec_layer.json・.mdと差0。その後のパスの解決の改善（深さの上限・入れ子・クラスの呼び出し・GITHUB_WORKSPACE）でSEC層の一覧も変わったため作り直した（読み手2行〈rccのcompany_facts〉と経由の画面が増えただけで、CHECK-INVのNGは0）。
  rccのCHECK-INV（SEC層）の一覧を作る時間は約36秒→約22秒（行番号の索引）。FINDINGS.mdにtanuki_score/のJSON 2つ（書き手・読み手0件）を1行〈計23行〉
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、Python 69,311行（144ファイル。68,977行から334行増。すべて一覧のスクリプトでR-Aの一部）、テスト34,355行、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-20 夜（R-AのSEC層の保留4件の決着）**: submissions_legacy・market_pulse_redesign.py（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表）は残す。futures_roll_suspects.py・backfill_futures_roll.py・macro_cfnai_ma3_rows_repair.py（修復は`70793c2185`で実行済み）を削除、check_macro_pulse.pyのN-07の文から名前を消した（実行の結果は前後とも一致72・不一致0・判定不能1、N-07は一致）。
  **Python 68,977行（144ファイル。前の69,235行〈147ファイル〉から258行減）**。ほかの終業の数は下の段階2・3の記録と同じ（読み手の決まっていない出力 4、二重実装の規則 5、サブシステム 10、テスト34,355行、ワークフロー23本、アクティブBACKLOG 13件）
- **2026-10-20 夜（R-AのSEC層の段階2・3）**: 第1部`b6294a559b`（削除。読み手0件の出力3つ〈share_unit_fix_log 15ファイル・spac_shell_detection_log 98ファイル・store_v2の保存の関数とCLI〉と`scripts/analysis`の14ファイル、計127ファイルを削除。
  98銘柄のannual・quarterly・normalized・Layer3・TTMは前後で一致〈generated_atを除く〉。`submissions_legacy`と`scripts/analysis`の3ファイルは想定外の読み手・言及のため保留）。
  第2部: `report_consistency_check.py`にCHECK-INV-1〜4（[GLOBAL]。今のリポジトリでNG 0・WARN 5〈既知の規則の二重〉）、テスト6件。一覧を作り直した（出力21・読み手0件0）。FINDINGS.mdにF3の2種の済と、設計の文書の古い記載（型E）の1行〈計22行〉
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 4（F3の残りの4種。SEC層の2種を削除）、二重実装の規則 5（SYSTEM_MAP.mdの【二重】。参考: 一覧の検出式ではSEC層を含む5〈CHECK-INV-3で既知のWARN〉）、サブシステム 10、
  Python 69,235行（147ファイル。前回の71,041行〈161ファイル〉から1,806行減。削除で1,933行減〈scripts/analysis 1,863・parser.py 39・layer3_builder.py 31〉、CHECKで127行増〈rcc 25・一覧のスクリプト 102。R-Aの一部〉）、テスト34,355行（+88）、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-20（確認の記録と、R-AのSEC層の段階1の下書き）**: 第1部`889d28bdd7`（手順3: NIY=Fの10-08は`_no_yahoo_bar`で`[[MARKETDATA-FUTURES-BACKFILL-ROWS-1]]`を移設、アクティブ14件→13件。手順10: 直しの後のRSS Monitor `39276537966`で9銘柄とも表のとおり・遅延アラート0件・`no_filing_days`は全0。FINDINGS.mdにNIY=Fの10-07の印の無い平らな足〈計21行〉）。
  第2部: `[[OUTPUT-INVENTORY-CHECK-1]]`のSEC層の段階1の下書き（上の次の作業の2）。本番の処理は変えていない。ゲートにも入れていない
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 6（FINDINGSの型Aの読み手0件、F3の6種。参考: 一覧の下書きではSEC層の読み手0件が4、うち2つはF3と同じ）、二重実装の規則 5（SYSTEM_MAP.mdの【二重】。参考: 一覧の下書きでは検出式6種が二重）、サブシステム 10、
  Python 71,041行（161ファイル。うち1,297行は今日新設の`scripts/inventory/build_output_inventory.py`〈R-Aの一部〉。既存は69,744行で、10-19 夜の記録69,743行と1行の差〈今日は既存の.pyを変えていない〉）、テスト34,267行、ワークフロー23本、アクティブBACKLOG 13件
- **2026-10-19 夜（初回の束ねの確定と、F5の直し）**: 第1部`c2874a0189`（束ねの確定、記録だけ）。第2部（F5の直し）: `edgar_rss_monitor.py`の期待日を「前回の提出日＋75日」から、次の報告期（対象期末＋3か月）の法定の期限
  （10-Q 45日・10-K 90日、会計年度末はsubmissionsの`fiscalYearEnd`）に替え、期限を過ぎた平日の数を`no_filing_days`にして、1以上の回は毎回Discordに期限と遅れの日数を出す。`ALERT_BIZ_DAYS`・`EXPECTED_DAYS`は削除。
  保有9銘柄のQ3の10-Qの期限は11-16（11-14が土曜）、NVDAは12-10、ADBEは10-Kで2027-02-26。テスト`tests/test_tail_rss_overdue.py`。FINDINGS.mdのF5と期待日の行を済に。
  **終業の数（10-16と同じ数え方）**: 読み手の決まっていない出力 6、二重実装の規則 5、サブシステム 10、Python 69,743行（160ファイル。F5の直しで78行増えた。不具合の直しで、出力・規則は増やしていない）、テスト34,267行、ワークフロー23本、アクティブBACKLOG 14件
- **2026-10-19 夜（読み手の無いもの3件の削除、F5は止めた）**: `3b6cd1b3bf`でTAILのレビューの`is_latest`（書き手と公開の35件）・`docs/README.md`・TANUKIの`stock.html`の`recommended_g_hypecore`の表示を削除。`[[DOCS-README-STALE-1]]`・`[[TANUKI-RECOMMENDED-G-HYPECORE-ORPHAN-1]]`をBACKLOG_DONE.mdへ（アクティブ53件→51件、`^### [`の機械カウント）。
  F5は新旧の条件の比較で、期待日（前回の提出日＋75日）が決算の予定日より前に来るため止めた。FINDINGS.mdに2行（期待日と決算の予定、stock.htmlの算式の説明の古い文言。計20行）。
  **終業の数（2026-10-19、10-16と同じ数え方）**: 読み手の決まっていない出力 6（F3の6種。F8が減った）、二重実装の規則 5、サブシステム 10、Python 69,665行（160ファイル）、テスト34,105行、ワークフロー23本
- **2026-10-19 夜（移設と、Q4の逆算の基準の混在の範囲の調査）**: 移設2件（`[[LAYER3-RETENTION-PERIOD-1]]`・`[[SEC-UPDATE-SUMMARY-HEADER-ORDER-1]]`、Koichiさんの目視とチャット側の判定）。アクティブBACKLOG 55件→53件（`^### [`の機械カウント）。
  月曜の安全網は17:36 JSTの時点で未起動（scheduleの遅れ）のため手順6に残し、期限を10-20にした。APP・PAYSの負の四半期の記録は`743c87fc97`。
  調査（読み取りのみ）は全98銘柄のLayer3で、逆算のQ4と年次・Q1〜Q3の申告を照合した（結果は上の次の作業の2）。FINDINGS.mdにEPS ANALYZERのQ4の逆算の年次の選び方が別の1行（計18行）。コードの変更はしていない
- **2026-10-19 朝（日曜の連鎖の後の確認・手動実行・記録）**: 読み取りと、HypeCore `39161789572` → TANUKI VALUATION `39161925163` → TANUKI Score `39162895773`（`--force`）の手動実行（すべてsuccess、ubuntu-24.04 20261012.334.1）。
  移設2件（`[[EPS-SILENT-TICKER-FAILURE-1]]`・`[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`）。アクティブBACKLOG 57件→55件（`^### [`の機械カウント。10-16 終業の54件に10-17の3件〈`[[NAV-LINK-AUDIT-CI-1]]`・`[[NAV-MOBILE-1]]`・`[[DOCS-README-STALE-1]]`〉を足して57件）。
  UPDATE_SCHEDULE.md 2章に外部起動の対象、FINDINGS.mdに3行（計16行）。スクリプトの手元での実行・コードの変更はしていない

- **2026-10-17（`[[NAV-LINK-INTEGRITY-1]]` 完了）**: 全19ページの相互リンクを整備（共通ナビ・サブナビ`[data-sub-nav]`・銘柄横断リンク`ticker-links.js`・HOMEカード10枚・リンク監査`scripts/audit_site_links.py`、リンク切れ4・孤立2→0・0、固定ヘッダーの高さの決め打ちをsticky・min-heightに）。`3af0c7f677`・`b4d11b3ca1`・`884f1b26e8`。後続`[[NAV-LINK-AUDIT-CI-1]]`・`[[NAV-MOBILE-1]]`・`[[DOCS-README-STALE-1]]`。CHAT_RULES.md 事例42（プロセスの停止はPIDだけ）。

- **2026-10-16（終業のブラッシュアップ）**: 移設0件（今日の完了3件は登録と同時にBACKLOG_DONE.mdへ）。アクティブBACKLOG 54件（10-15 終業の53件に`[[TAIL-REVIEW-BACKFILL-DATA-PERIOD-1]]`を足した数、`^### [`の機械カウント）。
  CHAT_RULES.mdの「発見の溜め方と根治の判断」に5（型Aの根治策＝出力の一覧とCHECK、grepで下書き、SECデータ層から段階的に）・6（終業の数の記録と、数を増やさない決まり）を追記。
  FINDINGS.mdにRSSの誤検知（B、済）・is_latestの読み手0（A、未登録）の2行を追加（計11行）。`[[TICKER-EXCEPTION-LEDGER-1]]`に「単独では実装しない」を追記。次の作業を並べ直した。
  SYSTEM_MAP.mdのTAILの節に最新のレビューの決め方・キューのstatus・RSSの新規提出の判定を、FIELD_DEFINITIONS.mdのAS-IS-481（is_latest）に今の動きを反映。
  **終業の数（2026-10-16、初回。数え方を次回も同じにする）**:
  - 読み手の決まっていない出力: 7（`FINDINGS.md`の型Aのうち読み手0件と分かっている出力。`TICKER_EXCEPTION_LEDGER.md` 7章の6種＋is_latest。出力の一覧ができるまではこの数で代える）
  - 二重実装の規則: 5（`SYSTEM_MAP.md`の【二重】の印。MACRO PULSEの画面の監査〈MAC-11・20・30・35・39〉だけで、他のサブシステムは未監査。`FINDINGS.md`の型Bの2件は済）
  - サブシステム: 10（`archive/OUTPUT_ITEMS_INVENTORY.md`の数え方: TANUKI VALUATION・HypeCore・STONKS SILO・MACRO PULSE・Discover・EPS Analyzer・TANUKI SCORE・Market Pulse・Portfolio・TANUKI TAIL）
  - コードの行数: Python 69,535行（159ファイル、`git ls-files '*.py'`からtestsと`test_`を除く）、テスト34,046行、docs配下のHTML・JS 24,946行（22ファイル）、ワークフロー23本
  - 注（2026-10-19追記）: 10-16のチャットで「3か月で約2.7万行から増えた」としたが、2.7万行が同じ数え方（`git ls-files '*.py'`からtestsと`test_`を除く）かは確かめていない
- **2026-10-16（発見の溜め方と根治の判断）**: `c36dbfbc02`。CHAT_RULES.mdに「発見の溜め方と根治の判断（2026-10-16新設）」と事例41（範囲外の発見をその場で直す判断で、本筋の日曜の確認から外れた。07-11のルールの違反）。
  FINDINGS.mdを新設し、10-15〜16の発見を型A（読み手・検証の無い出力）・B（同じ規則の二重実装）・C（時点のずれ）に分けて記録
- **2026-10-16（記録の後始末）**: `f1167c2f42`。CLAUDE_CODE_START.mdの次回の確認手順に9（TANUKI TAILのRSS Monitorの後）、BACKLOG_DONE.mdのcommitをhashに、SYSTEM_MAP.mdのsatellite_monitor.pyの節に削除のcommit
- **2026-10-16（TAILのレビューとDCFシナリオの最新）**: `e615dc2b21`で`[[TAIL-REVIEW-LATEST-MISMATCH-1]]`（高）を修正・完了。最新のレビューをキューのcompletedのquarterの最大に統一（`src/tail/review_status.py`新設、tail_dcf_bridge・quarterly_review_generator・prediction_tracker・index.htmlのDCFのタブ）。
  6銘柄（APP・CELH・SOUN・PLTR・SOFI・TSLA）の後から作られた2025Q4をキューでsupersededに、is_latestを2026Q2に。古い期はskipped_oldで生成しない。テスト14件。`[[TAIL-REVIEW-BACKFILL-DATA-PERIOD-1]]`（中）を登録。
  TANUKI VALUATION・TANUKI Score・score_watcher・HypeCoreはシナリオ・レビュー・キューを読まない（理論株価・判定に影響なし）
- **2026-10-16（TAILのRSSの誤検知）**: `2d8dcf33ab`で`[[TAIL-RSS-FALSE-NEW-FILING-1]]`を修正・完了。10-Q・10-KのどちらかのRSSが取れない回は新規提出を判定しない、提出日で新旧を比べる（`classify_filing()`）。テスト12件
- **2026-10-16（日曜の前の点検とTAILのsecret名）**: d193ee798aの点検（actionlint 0件・secret名・結果ファイルのパス・巻き戻しの対象・段の順序・下流の条件、読み取りのみ）と`[[LAYER3-FIRST-FILED-DATE-1]]`の調査（案Aで決定、BACKLOGに記録）。
  `1c2529cf6c`: SEC_Data_UpdateのSummaryの段に`continue-on-error`、TANUKI TAIL RSS Monitorのsecret名を`DISCORD_WEB_HOOK`に（`[[TAIL-RSS-SECRET-NAME-1]]`、2026-06-06から通知が届いていなかった）。CLAUDE_CODE_START.mdの手順4に巻き戻した銘柄のGateのNGの記録を追加
- **2026-10-15（夜の終業のブラッシュアップ）**: 移設0件。新規`[[DAILY-PICK-RICE-SCORE-MISSING-1]]`（低）でアクティブBACKLOG 52件→53件。CHAT_RULES.mdに事例40（Noneにしうる変更ではログ・print・f-stringの書式化もgrepの対象）。SYSTEM_MAP.mdに台帳の設計書への参照
- **2026-10-15（台帳の段の位置とRICEの例外）**: `a0ab34ea68`。段の位置を「Gate → 集約 → score_watcher → commit」で決定（集約の失敗時・初回の条件を追加）。RICEの4銘柄（CIX・ENTG・SPIR・XOM）の例外は判定・理論株価に影響しないことを確認し、`[[RICE-WARNINGS-ALWAYS-TRUE-1]]`に追記
- **2026-10-15（銘柄別の例外の台帳の設計）**: `937d32dd60`。`docs/architecture/TICKER_EXCEPTION_LEDGER.md`を新設、`[[TICKER-EXCEPTION-LEDGER-1]]`（高）・`[[RICE-WARNINGS-ALWAYS-TRUE-1]]`（中）を登録。次の作業の2番に台帳を入れた
- **2026-10-15（終業のブラッシュアップ）**: 移設0件（`[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`・`[[SEC-UPDATE-SUMMARY-HEADER-ORDER-1]]`は10-18の本番の確認まで残す）。
  新規2件（中）でアクティブBACKLOG 48件→50件（10-14 終業の記載46件は補足commitの2件を数えていなかった）。CHAT_RULES.mdに事例39（反映の時期は読み手の「読み方〈ファイル／その場で計算〉」で確かめる）。
  CLAUDE_CODE_START.mdの手順4にLayer3由来（10-15公開済み）とTTMのファイル由来（10-18）の区別を追記、BACKLOGの「0番」の表記を手順4・6に。SYSTEM_MAP.mdにrollback_failed.py・update_notify.py・FAILEDを追記
- **2026-10-15（PROJECT_STATUSの次の作業）**: `b03fa86d88`。10-18〜10-19の確認を先頭に、「登録済み・後回し」の欄を新設
- **2026-10-15（SEC_Data_Updateの1銘柄の失敗）**: `d193ee798a`で`[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`を実装。銘柄単位で失敗扱いにして続行し、失敗した銘柄は巻き戻す（`rollback_failed.py`）。
  失敗が対象の10%超かループの外の例外だけ終了コード1。`_freshness.json`の`FAILED`（CHECK-60・System Health [M]）、Discordの通知（`update_notify.py`）、SEC_Data_Auditの前段失敗の表示。
  テスト30件、pytest 2380件・audit.py exit 0・report_consistency_check.py NG=0。新規（中）`[[SEC-GATE-PER-TICKER-NG-BLOCKS-ALL-1]]`・`[[METHOD-CHANGE-LAYER3-EARLY-PUBLISH-1]]`
- **2026-10-14（終業のブラッシュアップ）**: 完了6件（`[[LAYER3-STALE-LATEST-VALUE-1]]`・`[[NORMALIZED-FALLBACK-WINDOW-DEPENDENT-1]]`・`[[LAYER3-LATEST-FILING-TAG-DROP-1]]`・`[[FCX-CAPEX-2026Q2-MISSING-1]]`・
  `[[TTM-STALE-QUARTER-IN-WINDOW-1]]`・`[[LAYER3-TAG-SELECTION-WINDOW-DEPENDENT-1]]`）をBACKLOG_DONE.mdへ。`[[LAYER3-RETENTION-PERIOD-1]]`は10-18の連鎖の確認まで高に残す。
  中の13件に着手条件を追記。SYSTEM_MAP・FIELD_DEFINITIONS・CONCEPT_PARAMETER_VARIATIONS（概念13: 財務データの鮮度）に今日の実装を反映。CLAUDE_CODE_START.mdの次回の確認手順を日時・期限・手順の形に並べ直した
- **2026-10-14（直近の値の判定の修正とpush）**: 135日だけの判定で、10-Kだけで申告される項目の年度末の値が第2・第3四半期に外れていた（40件）。
  「最新の期末から135日以内、または最新の会計年度末以降の期末」に広げた（5f2a56d099、テスト5件）。全数の再確認で外れる値145→105件（誤り40→0、正しい97件・要確認8件は外れたまま）、試算は前回と差なし。
  `config/method_change.json`に`LAYER3-RETENTION-PERIOD-1`の10-18・10-19を入れ、b6c1e86def〜をpush。日曜（10-18）のSEC_Data_Updateからの連鎖で公開データに反映される。CHAT_RULES.mdに事例38
- **2026-10-14（設備投資の条件付きタグ・最新期欠けのガード・高の2件）**: 65ace9d86eを手元でcommit（pushしていない、b6c1e86defの上）。全数調査（98銘柄×36項目）で評価に響くタグの乗り換えはFCXだけ。
  `SegmentExpenditureAdditionToLongLivedAssets`を条件付き（過去の期間で2期間以上一致・不一致0）で設備投資の候補の最後に（Layer3とparser.pyで共通の判定、18銘柄が採用、値が変わるのはFCXだけ。HONは修正再表示後の値と一致して採用）。
  最新期欠けのガード（Policy BでLOW→WATCH・注記・CHECK-63）、`[[LAYER3-STALE-LATEST-VALUE-1]]`（最新の期末から135日より古い値を直近の値として使わない）、`[[NORMALIZED-FALLBACK-WINDOW-DEPENDENT-1]]`（選び直しの判定を固定の5年・6年で数える）。
  テスト28件追加、pytest 2345件成功。試算（公開値と比較）: 理論株価48銘柄（中央値6.3%、FCX +69.5%）、判定値6銘柄、ガードの発動0、年次代用の注記5銘柄。
  新規登録: 中`[[HYPECORE-TANUKI-CIRCULAR-DEP-1]]`、低`[[LAYER3-CUSTOM-TAG-MIGRATION-1]]`
- **2026-10-14（保持期間7年・8年と5点平均・計算方法の変更の印の試算）**: c47d425bce（Layer3・TTMの2件）をpush（次の日曜のSEC_Data_Updateで反映）。
  FCXの設備投資の欠けは、2026年第2四半期の10-Qで合計を区分なしで申告しなくなったため（事業区分の軸つきだけ。company_factsは軸つきを含まない）。全銘柄の洗い出しは`[[LAYER3-LATEST-FILING-TAG-DROP-1]]`（中、FCX・CRWV）。
  保持期間7年・8年・5点平均・印（`common/method_change.py`）を実装し手元に置いた（テスト17件、修正前5件失敗、pytest 2317件成功）。全体の試算: TANUKIの理論株価48銘柄（中央値6.3%、FCX +121%・AMZN −45%）、
  判定値6銘柄（BSY・BROS・DDOG・HQY・NOW・TDY）、HypeCoreの今月のstage・STONKS SILOの判定は不変、rotceのシグナル7銘柄、CHECK NG 0・WARN 126、auditの警告6→8。
  pushの前に直すもの（新規・高）`[[LAYER3-STALE-LATEST-VALUE-1]]`（延ばすと今は申告されていない項目に古い値が入り、STONKS SILOのASTSの営業利益等に出る）。新規・低`[[LAYER3-DUPLICATE-QUARTER-ONE-DAY-1]]`（AVAV）
- **2026-10-14（Layer3・TTMの不具合2件の修正）**: `[[LAYER3-TAG-SELECTION-WINDOW-DEPENDENT-1]]`（窓に左右されるのは期間ごとに混ぜないrpoだけ。全期間で最新の期末が新しい候補から試す案Bを採用、
  Layer3のrpoを読む処理は0件）・`[[TTM-STALE-QUARTER-IN-WINDOW-1]]`（2026-08の連続性の検査は4四半期どうしだけを見ていた検査の抜け。最新の四半期が点の期末から10日以内の検査を追加、古い四半期の点は5年56・7年92・8年117か所→0）を実装。
  テスト8件（修正前5件失敗→修正後8件成功）、pytest 2300件成功、CHECK NG 0・WARN 126、auditは終了コード0、registration_validatorは既存のNG 7・WARN 7のまま。
  作り直しで変わる値（手元の試算、commitしない）: TANUKIの判定値は0銘柄、理論株価はFCX +30%（2026年第2四半期の設備投資がcompany_factsに無い）とAMAT・CELH・IOT・MSFTの0.2%以下。
  コードのcommitは手元に置き、pushはチャット側の承認待ち（pushすると次のSEC_Data_Update〈日曜〉でTTMが作り直される）。新規登録: 高 `[[NORMALIZED-FALLBACK-WINDOW-DEPENDENT-1]]`（normalized側の同じ型の問題）、中 `[[FCX-CAPEX-2026Q2-MISSING-1]]`
- **2026-10-14（Layer3の保持期間とTTMの点数の試算）**: `[[LAYER3-RETENTION-PERIOD-1]]`を中→高（今公開している理論株価が、設計の6点より少ない点数〈多くは4点〉で計算されている）。
  6点は2026-05-07のc3880e7372で入り、保持期間5年と突き合わせた記録は無い。`[[TTM-QUARTERS-CHECK-1]]`は4点への減少の原因を「四半期データが2022年から」と誤って見立てていた。最低限の保持期間は四半期6.75年（余裕を見て7年・年次8年）。
  試算（手元、commitしない。5年の再現は公開値と96銘柄で一致）: 7年でTANUKIの理論株価が50銘柄で変わり（中央値9.1%）、判定値が8銘柄で変わる（BSY・COHR・BROS・CPRT・DDOG・HQY・NOW・TDY）。HypeCoreの今月のstage・STONKS SILOの判定は不変、rotceのシグナル7銘柄。
  CHECKはNG 0・WARN 126のまま、凍結は対象外。新規登録（高）`[[LAYER3-TAG-SELECTION-WINDOW-DEPENDENT-1]]`（延ばすと昔のタグが選ばれ直近の値が古い期になる）・`[[TTM-STALE-QUARTER-IN-WINDOW-1]]`（TTMに古い四半期が入る、今も54か所）。
  `[[MARKETDATA-DAILY-HISTORY-POLICY-1]]`を低→中。定義v2の作業（`[[HYPECORE-STAGE-TIMESCALE-1]]`・`[[STAGE-V2-ROLLOUT-1]]`）は一時停止
- **2026-10-14（定義v2の改訂とLayer3の調査）**: 試算の結果を受けて`docs/architecture/HYPECORE_STAGE_DEFINITION_V2.md`を改訂（案・検証中のまま。§3 Lは自社3年＋業種を主・履歴の長さで扱いを分ける、
  §4 消化の追加・g_Fプラス・g_Mマイナスの分岐・g_Fマイナスで倍率が業種比で上がればS1の候補・判定の順序・テクニカルはS3の補助、§6 新しい銘柄の登録・日足の履歴の決まり、§7 生の判定・業種比・超過リターン・移行中10%未満・四半期ごとのやり直し、§8 日足の過去分は保留）。
  新規登録（実装しない）: 中 `[[LAYER3-FIRST-FILED-DATE-1]]`（Layer3のfiledは最後の書類。照合できた43,360件の59%が最初の提出日より遅く、1,555件は値も違う。並べて持つ案、凍結への影響なし）・
  `[[LAYER3-RETENTION-PERIOD-1]]`（`quarterly.py`の5年・6年。TTMの6点を満たせず、4四半期がそろう点は368〈当初487と書いたのは点の総数〉。延ばすとTANUKIのFCFの点数が84銘柄で増える。normalized 13.7→20.3MB）、
  低 `[[MARKETDATA-DAILY-HISTORY-POLICY-1]]`（登録の手順に日足の過去分を取る工程が無い）。共通の部品4項目・`[[STAGE-V2-ROLLOUT-1]]`（登録の手順との対応の表）・`[[CIK-REORG-DETECTION-1]]`・`[[HYPECORE-STAGE-TIMESCALE-1]]`（解釈と次の手順）を更新
- **2026-10-14（定義v2の検証の試算）**: `[[HYPECORE-STAGE-TIMESCALE-1]]`に追記。日足は2021-01からで判定は2022-01以降。§4の初期値のままでは月末の生の判定の70%が「移行中」
  （「実体が伸び倍率が縮む」局面の受け皿が無い）、§7(1)でS3のあとの倍率の縮みが出ない（中央値+0.010、今の定義は−0.111）。往復は少ない（2024-12〜で1回、通知360）が移行中で直前を保つため。
  閾値を±20%動かしても変わらない。今日のstageは今の定義と82銘柄で違う。判断はチャット側
- **2026-10-14（stageの定義v2）**: `docs/architecture/HYPECORE_STAGE_DEFINITION_V2.md`を新設（案・検証中。期待の段階を倍率の変化g_M・実体の伸びg_F・倍率の水準Lで決め、テクニカルは補助に。7段階＋該当なし＋判定不能、持続の条件2か月、共通の部品・影響・切り替え・検証のしかた）。
  `[[HYPECORE-STAGE-TIMESCALE-1]]`の方針を「定義v2で作り直す、検証中」に更新。新規登録（すべて実装しない）: 中 `[[VALUATION-MULTIPLES-HISTORY-COMMON-1]]`・`[[SECTOR-MASTER-UNIFY-1]]`・`[[DEFICIT-QUALITY-COMMON-1]]`・`[[LAYER3-CAPITAL-ALLOCATION-FIELDS-1]]`・
  `[[STAGE-LIFECYCLE-LABEL-MIXUP-1]]`・`[[STAGE-V2-ROLLOUT-1]]`、低 `[[HYPECORE-RECOMMENDATION-DUPLICATE-1]]`・`[[TANUKI-RECOMMENDED-G-HYPECORE-ORPHAN-1]]`・`[[OPTIONS-OI-ACCUMULATION-1]]`。定義v2の検証の試算は別途（commitしない）
- **2026-10-14（stageの追加の試算）**: `[[HYPECORE-STAGE-TIMESCALE-1]]`にSTEP 1〜3と前提を追記。ライフサイクルを分類して保存する処理は無く（HypeCoreの`detectLifecycle()`は表示だけ）、
  TANUKI VALUATIONの2か所は期待の段階をライフサイクルの名前で表示している。資本の使い方の指標（増資÷時価総額・現金の滞留・資本還元の割合）はタグの揃い方に依存（自社株買い無し19・配当無し53・増資無し36）。
  案4〜8の試算（97銘柄・23か月）: 往復を0にできるのは持続の条件（案4a・4b）だけ、案5は月中の揺れと通知を半分以下に、案5の入力＋案4bの持続が最も静か（揺れ745日・通知428回・往復0、食い違う月29.2%）。
  案6はstageの分布が今と逆になり今の閾値では使えない、案7はほとんど効かない。`[[EPS-SHARES-BASIS-MISMATCH-1]]`に株式数の使い分けの原則（Koichi了承）と最大EPSを読む処理の表を追記。
  どちらも方針・実装はチャット側の判断待ち。試算のスクリプト・出力はcommitしていない
- **2026-10-14**: (A) 残っている確認: STONKS SILO（`38194524654`の後のresults.json。24銘柄・IOTなし・全銘柄にfinancial_as_ofとpath_score_basis・10x候補13・ASTS 67.0・RKLB 79.2・IONQ 82.7・
  ヒートマップの10系列のyoyあり。10-13・10-14の実行の後も同じ）、TANUKI TAILの2本（Ctrl `38214118841` 10-12 06:45 UTC・Items `38217813723` 07:27 UTC、どちらも9成功・変更なし9・0失敗、
  ItemsのGrok 0回・commitなし）、System Health（10-13 `38342842526`で[J]✅ 18件すべて正常・[F]✅・[M]✅・Overall ✅・終了コード0。10-14の実行は08:59 JSTの時点で未起動）、
  Market Data Daily（10-12 20:25 UTC `38304160214`・10-13 20:34 UTC `38463884206`。10-08・10-09の暫定の印はNIY=Fの10-08〈平らな足〉以外すべて外れた、CHECK-62 0件、
  daily/の差分は暫定の行の置き換えと追加だけ、check_dependency_map.py 一致62・不一致0〈D-02一致〉、XOMのROTCEの直近2026-06-30）。
  **移設5件**: `[[TAIL-CTRL-WEEKLY-NOOP-POSITIONS-INDEX-1]]`・`[[TAIL-DETAIL-SEC-ITEMS-PATH-MISMATCH-1]]`・`[[SYSHEALTH-CRONRUNS-NEVER-RUN-1]]`・`[[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]`・`[[SEC-XOM-CIK-HOLDING-REORG-1]]`。
  **残した**: `[[SYSHEALTH-SEVERITY-MISMATCH-1]]`（Discordの本文と⚠️・🔴の日が未確認）、`[[MARKETDATA-FUTURES-BACKFILL-ROWS-1]]`（出来高の重複・平らな足の観察）、`[[CHECK-DEPMAP-ENTRY-VS-REWRITTEN-DAILY-1]]`（仕組みは残る）、
  `[[EPS-SILENT-TICKER-FAILURE-1]]`（Step Summaryが未確認）。
  (B) HypeCoreのstageの試算（読み取り・計算のみ、出力はcommitしない）: 月中にその日までのデータで計算したstageが月末の確定値と違う日は16.2%、揺れた月は39.0%。
  案1（確定月）は月中の変化0だが今の定義と26.7%の月で違う（1か月遅れ）、案2（RSIの月内平均）は4.9%の月で違い月中の揺れは14.4%、どの案でも月ごとの往復（122→112回）は残る。
  今日の判定が変わるのは案1 6銘柄・案2 3銘柄・案3 8銘柄。**新規登録**: `[[HYPECORE-STAGE-TIMESCALE-1]]`（中）・`[[EPS-SHARES-BASIS-MISMATCH-1]]`（中、株式数の比が1%超は94銘柄中53）。
  アクティブBACKLOG 34件→31件。report_consistency_check.py NG=0・audit.py exit 0
- **2026-10-12（夕方の調査、読み取りのみ）**: (1) XOMの2026Q2を原本（新CIKの10-Q、2026-08-03提出）で検証: 3か月の売上116,017M・純利益14,525M・EPS 3.48、6か月 201,155M・18,708M・4.47。
  Layer2・TTM・EPS ANALYZER・TANUKI VALUATION・HypeCoreはすべて3か月の値（またはその4四半期の和）で、累計の取り込みは無い。MRVL・GOOGL・DELLもEPS ANALYZERとLayer2の直近8四半期が一致。
  Q1→Q2の増加は、Q1のデリバティブの時価評価 −3,330M（Energy Products）・特定項目 −706Mが、Q2に時価評価+2,560Mへ反転したことと価格・マージン（一過性の利益は無い、Q2の特定項目は −2,379M）。
  (2) ABBV・PMのHOLD→TRIM（timing 40→30）は、HypeCoreの週次の再生成で最新月のstageが2→3になったため（F&Gは両時点とも45）。timingだけ変わった11銘柄中10銘柄が同じ原因、CPRTは上方余地の変化。
  意図した動きのため記録だけ（日中の確認で「F&G等とみられる」と書いたのは誤りで、BACKLOG_DONE.mdの`[[LAYER2-SHARES-UNIT-THOUSANDS-1]]`で訂正）。
  (3) ttm.jsonの「A to B」の期間を読むのはEPS ANALYZERの詳細画面の3か所だけで、判定には効かない → `[[EPS-TTM-PERIOD-ORDER-REVERSED-1]]`は低のまま。
  BACKLOGの件数は不変（34件、新規登録・移設なし）。report_consistency_check.py NG=0・audit.py exit 0
- **2026-10-12（日中の確認）**: CHAT_RULES.mdの「システム全体を一つのものとして考える」に従って、EPS ANALYZERの出力の読み手を洗い出し、MRVLの変化（`8b77792126`）の下流を表にした。
  MRVLは旧CIKの13四半期が加わり古い期の値が変わったが、summary.json・直近4四半期・直近の年次は不変で、TANUKI VALUATIONの判定値の変化は0件（EPSの更新前後の2回の再生成で比較、違いはGrokの文言だけ）。
  XOMは同じ比較でfunda_score 55→80（EPSの前年同期比 −43%→+112%）、tanuki_scoreは不変。
  インサイダー取引: XOMの新CIKのForm 4は0件（全文検索でも07-02以降0件、役員本人の届出も07-01が最後）。0/0の「中立」は全96銘柄中13銘柄（届出なし5・P/S以外だけ8）で、
  判定には使っていない → `[[TANUKI-INSIDER-ZERO-VS-NODATA-1]]`（低）を登録。ほかに`[[EPS-TTM-PERIOD-ORDER-REVERSED-1]]`（低、TTMの期間の文字列の順が逆で、詳細画面のTTMのタブのラベルが9か月ずれる）を登録。
  朝の確認: TANUKI TAILの2本（予定01:00・01:20 UTC）は05:13 UTCの時点で未起動（未確認のまま残す）。System Health（run `38196102871`、02:31 UTC）は全項目✅・[J]⚪（TAIL_SEC_Itemsの初回待ち）・Overall ✅・終了コード0。
  TANUKI VALUATION（10-12の再生成）: ABBV 67.1x・QBTS None、DELLは30.8x（想定の≈40.8xと違うが、10-10のSECの再取得でTTMの期末が2026-07-31になったため。計算式どおり）、
  QBTS・ONDSのFwdと乖離「—」、ONDSの希薄化率73.8%・critical・funda 50・グローストラップhighを本番の画面で確認。ONDS以外の判定値の変化15銘柄は、timingだけ11・SECの再取得とEPSによるfunda 4（GTLB・INTU・PEP・XOM）。
  **移設4件**: `[[TANUKI-MAXEPS-NI-SOURCE-1]]`・`[[TANUKISCORE-PER-FORWARD-MIX-1]]`・`[[LAYER2-SHARES-UNIT-THOUSANDS-1]]`（未補正の各件を回収不可能と検証済みとしてクローズ）・`[[SYSHEALTH-CRONRUNS-GUARD-CANCELLED-1]]`。
  **残した**: `[[TAIL-CTRL-WEEKLY-NOOP-POSITIONS-INDEX-1]]`・`[[TAIL-DETAIL-SEC-ITEMS-PATH-MISMATCH-1]]`（TAILが未起動）、`[[SYSHEALTH-CRONRUNS-NEVER-RUN-1]]`（[J]が⚪のまま）、`[[SYSHEALTH-SEVERITY-MISMATCH-1]]`（Discordの本文が未確認）。
  `[[EPS-AI-ANALYSIS-ERROR-SILENT-1]]`にタイムアウトの件数の推移（09-27 23・10-04 7・10-12 20）。アクティブBACKLOG 36件→34件。report_consistency_check.py NG=0・audit.py exit 0（文書だけの変更）
- **2026-10-12（昼、XOMの会社番号の切り替えへの対応）**: CHAT_RULES.mdに最重要ルール「システム全体を一つのものとして考える」（Koichi指示、`2db380cad9`）。
  `[[SEC-XOM-CIK-HOLDING-REORG-1]]`: CIKを使う処理をgrepで洗い出して表にし（EPS ANALYZERの財務・会社情報とTANUKIのインサイダー取引はcik_lookup.csv、SECデータの層はSECのcompany_tickers.json）、
  cik_history.jsonにXOMの旧CIKを登録・cik_lookup.csvを新CIKに（`fbf681f89c`）、EPS ANALYZERも旧CIKを共通の関数（`merge_us_gaap_facts()`）で統合（`8b77792126`、テスト5件・修正前4件失敗）。
  手元の検証: SECデータの層は凍結の検査を通過・年次の変更0件・2026Q2が入る、EPS ANALYZERはXOMに2026Q2が加わり既存の四半期は不変・GOOGL・DELLは不変・MRVLは旧CIKの13四半期が加わり既存の2四半期のDTAの補正が変化。
  SEC_Data_Updateを手動実行（run `38194243923`、98銘柄、REFRESHED 1〈XOM〉・SEC_LAG 4、success）し、連鎖のEPS・HypeCore・Stonks Silo・TANUKI VALUATION・TANUKI Scoreがすべてsuccess。
  EPSのrun_status（成功95・失敗0）・95行・System Health [I]✅・本番の画面（XOMの⚠が外れ、⚠はCDNS・RMBS・KO・V）を確認。warn_acknowledged.jsonのXOMの1件を削除。
  **移設3件**: `[[EPS-SUMMARY-GHOST-ROWS-1]]`・`[[EPS-INDEX-STALE-PERIOD-UNMARKED-1]]`・`[[EPS-INDEX-MINOR-1]]`。**残した**: `[[SEC-XOM-CIK-HOLDING-REORG-1]]`（XOMのROTCEはMarket Data Dailyの後）・
  `[[EPS-SILENT-TICKER-FAILURE-1]]`（Step Summaryの表示が未確認）・`[[SEC-COMPANYFACTS-API-LAG-1]]`（4銘柄が残る）。**優先度の変更**: `[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]` 低→高。
  **新規登録**: `[[CIK-REORG-DETECTION-1]]`（中）・`[[EPS-TICKERS-HTML-PERIOD-LABEL-1]]`（低）。アクティブBACKLOG 37件→36件。
  `pytest tests/ src/subport/day_trade/test_logic.py` 2292件・audit.py exit 0・report_consistency_check.py NG=0。
  **次回確認**: CLAUDE_CODE_START.mdの「次回の確認手順」（TANUKI VALUATIONは10-12に再生成済みのため、MAXEPS・PER-FORWARD・LAYER2の値はすぐ確かめられる）
- **2026-10-12（朝の確認）**: 04:45 JST（10-11 19:45 UTC）に次回の確認手順の1〜7を時刻の順に確認（読み取りのみ）。
  1: SEC_Data_Update（run `38157028361`、10-11 16:49 UTC起動）が**failure**。XOMの登録者が持株会社「ExxonMobil Holdings Corp」（新CIK 0002115436、SECの`company_tickers.json`のXOM）に変わり、
  新CIKのcompanyfacts（FY2026だけ）で`fixed_registry.json`のXOM 2023の凍結の検査がRuntimeError。98銘柄中93銘柄を処理したところで停止（RMBS・ENTG・TER・KLAC・LRCXは未処理）、
  `_freshness.json`は更新・commitされていない。KO・CDNS・Vは同じCIKのままSEC_LAG、XOMは新CIKでREFRESHED。cik_lookup.csvとSECのCIKの食い違いはXOMだけ。
  2〜4: 連鎖のAdjusted_EPS_Data_Update（`38157215214`）・Stonks Silo Update（`38157215190`）・HypeCore Update（`38157215263`）・TANUKI VALUATION・TANUKI Score（各3本）はすべてskipped。
  5: summary.jsonが更新されていないため確かめていない。6・7: 10-12 01:00・01:20 UTCのTANUKI TAIL、02:00 UTCのSystem Healthはまだ時刻前。
  TANUKI VALUATIONの再生成（手順8）は13:00 JSTより前でまだ動いていないため、ここで止めた。
  **新規登録**: `[[SEC-XOM-CIK-HOLDING-REORG-1]]`（高。直すまで毎週日曜のSEC_Data_Updateと連鎖が止まる。直し方の候補はcik_history.jsonへの旧CIKの登録とcik_lookup.csvの更新、実装していない）。
  `[[SEC-COMPANYFACTS-API-LAG-1]]`・`[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`（実害が出た、優先度の見直しが必要）・`[[EPS-SILENT-TICKER-FAILURE-1]]`に追記。**移設0件**（すべて未確認のため）。
  アクティブBACKLOG 36件→37件。`python common/sec_data/report_consistency_check.py --fail-on-ng` NG=0・`audit.py` exit 0（文書だけの変更）。
  **次回確認**: CLAUDE_CODE_START.mdの「次回の確認手順」（2・4・5は月曜の安全網〈EPS 04:10 UTC・HypeCore 04:00 UTC→TANUKI〉、3は10-12 20:25 UTCのMarket Data Dailyの連鎖、1は`[[SEC-XOM-CIK-HOLDING-REORG-1]]`の対応の後）
- **2026-10-11（夜、セッション終了時のまとめ）**: 午後の作業: System Healthの[J]の初回待ちと12時間の猶予（`[[SYSHEALTH-CRONRUNS-NEVER-RUN-1]]`、`e946cf100b`）と
  重大度の一本化（`[[SYSHEALTH-SEVERITY-MISMATCH-1]]`）、daily/の暫定の行の対応a・b・c・e＋先物の平らな足（`[[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]`・`[[MARKETDATA-FUTURES-BACKFILL-ROWS-1]]`、
  `981e0f0129`・`4dcbfd09da`、既存の行への適用`e20017b555`）、EPS ANALYZERの可用性（`[[EPS-SILENT-TICKER-FAILURE-1]]`・`[[EPS-SUMMARY-GHOST-ROWS-1]]`・
  `[[EPS-INDEX-STALE-PERIOD-UNMARKED-1]]`・`[[EPS-INDEX-MINOR-1]]`、登録`36f7e4298b`・コード`ea5a58608b`・AMDttm.jsonの削除`646a4c20fa`・記録`74fee4f090`。
  summary.jsonのrun_status・generated_at、System Health [I]で作り直されていない行を⚠️、一覧の古い期末日の印、FIG・ZSの行の削除。前提に無かった
  `[[EPS-AI-ANALYSIS-ERROR-SILENT-1]]`〈低〉を登録）。手元の全銘柄の実行のsummary.jsonは、冪等性ガードでその夜の連鎖と月曜の安全網が止まるためcommitしていない（CHAT_RULES.md事例37）。
  **今夜の実行は未確認**: SEC_Data_Update（12:00 UTC予定）が22:18 JST（13:18 UTC）の時点で未起動（先週は16:00 UTCに起動）のため、SEC_Data_Update・Adjusted_EPS_Data_Update・
  Stonks_Silo_Update・TANUKI VALUATION・本番のEPS ANALYZERの画面はいずれも確かめていない。**移設は0件**（`[[SEC-COMPANYFACTS-API-LAG-1]]`・EPSの4件・TANUKIの3件
  〈MAXEPS・PER-FORWARD・LAYER2〉は確認待ち、SYSHEALTHの3件は10-12のSystem Health、MARKETDATAの2件は10-12 20:25 UTCのCIの確認待ちで残す）。新規登録はEPSの5件（上記）。
  整合性確認: 移設漏れ（`^### ✅ [`）0件、優先度の区分と「**優先度:**」の行の食い違い0件（低の区分の`[[MACRO-PULSE-THRESHOLD-PERCENTILE-1]]`は「保留」、10-04の登録時から）、
  この日に増えた参照切れ0件。CHAT_RULES.mdに事例37（確認用の再生成をcommitすると冪等性ガードで定時実行が止まる）と、指示書を書く側の確認1行。
  アクティブBACKLOG 29件（朝のブラッシュアップ）→36件（SYSHEALTH-NEVER-RUN・SEVERITY-MISMATCHとEPSの5件の登録、移設0件）。
  `python common/sec_data/report_consistency_check.py --fail-on-ng` NG=0・`audit.py` exit 0（文書だけの変更のためpytestは実行していない。EPSのコードのcommitの時点で2287件通過）。
  **次回確認**: CLAUDE_CODE_START.mdの「次回の確認手順」1〜11（時刻の順。1〜5が今夜の実行の確認、6〜9が10-12、10・11が10月中旬〜下旬）
- **2026-10-11（ブラッシュアップ）**: 未明に`[[ROTCE-QUARTERLY-ANNUALIZED-1]]`の追加対応（チャット側の決定1〜3: 自社比の目安を比較用ROTCE〈TTM、5つの四半期末のTCEの平均〉で比べる、
  GOOGL・LITEのLayer3の値を原本と照合〈どちらも正しい〉、推移チャートの縦軸を5〜95パーセンタイルに。`dbcb26f19d`・`7d8b4af63a`、記録`876e0ef108`）を行い、本番のURLで
  SOFI・GOOGL・LYFTの個別ページとTANUKI SCOREの散布図を確認した。照合で見つかったGOOGLの強制転換優先株は`[[ROTCE-PREFERRED-CONVERTIBLE-TAG-1]]`（低）に登録。
  ブラッシュアップでの実地確認: TANUKI SCOREの本番の画面でFCF列が✗17・△床1（S）・✓78、System Healthの[J]は10-08に✅（cancelledを数えない判定が動いた）が、10-09〜10-11は
  新設の`TANUKI_TAIL_SEC_Items.yml`（実行0件）を「成功なし」として🔴（監視18件）、daily/の暫定の印が確定時刻を過ぎても7行に残る、先物の限月の乗り換えは09-30以降なし、
  MACRO PULSEの月次3指標（Michigan速報・NFP・Permits）を10-06以降に書いた実行なし、CHECK-47は0件（BKNG・FCXは09-24に解消済み）。
  **移設（3件）**: `[[ROTCE-QUARTERLY-ANNUALIZED-1]]`・`[[ROTCE-PTBV-1]]`（「赤字銘柄を除くか」は追補`e6378a614d`で決定済みと明記）・`[[TANUKISCORE-FCF-COL-FLOOR-1]]`。
  **移設を見送り、確認結果を追記**: `[[SYSHEALTH-CRONRUNS-GUARD-CANCELLED-1]]`（上の[J]の🔴、Overallの行と終了コード2の食い違い）・`[[MARKETDATA-DAILY-PROVISIONAL-ROWS-1]]`（7行）・
  `[[MARKETDATA-FUTURES-ROLL-1]]`（乗り換えがまだ無い）・`[[MACRO-PULSE-SLOT-ROWS-1]]`（確認待ち）。
  **新規登録**: `[[ROTCE-TCE-COMPONENT-TAG-GAPS-1]]`（低、ROTCE-PTBV-1の残りの観察: KO・AVAV・PLTR・Vのタグ、優先配当）。
  **優先度の区分の整理**: 見出しの区分と「**優先度:**」の行の食い違い8件を、区分の側を移して解消（高へ: SYSHEALTH・TAIL-CTRL・MACRO-PULSE-SLOT-ROWS、
  低へ: TTM-DATA-DRIFT・TANUKI-BETA-BASIS-FIELDS-UNLABELED・SBC-TAG-STOCKOPTIONPLAN・ROTCE-PREFERRED-CONVERTIBLE-TAG。ROTCE-QUARTERLY-ANNUALIZEDは移設）。
  ほかに`[[TAIL-CTRL-WEEKLY-NOOP-POSITIONS-INDEX-1]]`の未了を9銘柄に、`[[LAYER2-SHARES-UNIT-THOUSANDS-1]]`に未了、`[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`・`[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]`に追記。
  CHAT_RULES.mdのブラッシュアップの整合性確認に2点（区分と優先度の行の一致・解消済みの事項が未了に残っていないか）、SYSTEM_MAP.mdにROTCE・P/TBV（rotce.py・company_reported_metrics.json・CHECK-61）の節。
  アクティブBACKLOG 31件→29件、移設漏れ0件。`python common/sec_data/report_consistency_check.py` NG=0（WARN 127件、文書だけの変更のためpytestは実行していない）。
  **次回確認**（CLAUDE_CODE_START.mdの「次回の確認手順」）: ① 今夜（10-11 12:00 UTC予定）のSEC_Data_Update（2026-10-10夜の①）と`[[SEC-COMPANYFACTS-API-LAG-1]]`の5銘柄、② 次のStonks_Silo_Update（同②）、
  ③ System Healthの[M]（10-11 02:00 UTCの実行で✅済み、SEC_Data_Updateの後も✅か）と[J]、④ 10-12 01:00・01:20 UTCのTANUKI TAIL 2本、
  ⑤ 10-12 13:00 JSTごろのTANUKI VALUATIONの再生成（MAXEPS・PER-FORWARD・LAYER2のONDS）
- **2026-10-10（夜、セッション終了時のまとめ）**: `[[SEC-FETCH-CACHE-MTIME-CI-1]]`（SEC_Data_UpdateがCIでSEC APIを一度も呼んでいなかった件。submissionsで新しい提出を検知した銘柄だけcompany_factsを取り直す・`_freshness.json`・CHECK-60・System Health [M]、`61d0a085d6`〜`f7c4789b63`）と、
  STONKS SILOの7件を完了: `[[STONKS-DATA-ASOF-MISSING-1]]`・`[[STONKS-RUNWAY-CELL-AMBIGUOUS-1]]`・`[[STONKS-SURVIVAL-PANEL-DASH-1]]`（財務の基準日・生存期間の書式）、`[[STONKS-HEATMAP-FQ-LABEL-1]]`（前年同期比・ラベルを期末日で）、`[[STONKS-BREAKEVEN-BASIS-UNLABELED-1]]`・`[[STONKS-BREAKEVEN-GAAP-ACHIEVED-HIDDEN-1]]`
  （黒字化の列をOCF／純益の2段に・「純益 ✓」）、`[[STONKS-PATHSCORE-WITHOUT-ESTIMATE-1]]`（③の点数をOCFマージンでの黒字化推定に、判定の変化6件）。
  IOTはstonks_silo=false、SEC_LAG 5件は確認済み。この日に登録してアクティブに残っているのは8件（中: `[[SEC-COMPANYFACTS-API-LAG-1]]`、低: `[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]`・`[[SEC-UPDATE-SUMMARY-HEADER-ORDER-1]]`・`[[LAYER3-QUARTERLY-FP-FILING-LABEL-1]]`・`[[STONKS-SUMMARY-GAAP-REASON-RAW-1]]`・STONKS SILOの表示3件）。
  BACKLOGの整合: アクティブ29件、移設漏れ0件、この日に増えた参照切れ0件（以前からの26件は未対応のまま）。`pytest tests/ src/subport/day_trade/test_logic.py` 2222件・audit.py・report_consistency_check.py（NG=0）とも通過。
  **次回確認**（この日の夜の各項目の「次回確認」はこの3点にまとめた）:
  ① 10-11（日）12:00 UTCのSEC_Data_Update（GitHubのscheduleは数時間遅れることがある。`gh run view --log`）: 全銘柄に「submissions取得完了」が出ていること、「SEC API取得中」（company_factsの取り直し）が新しい提出のあった銘柄とSEC_LAGの5銘柄（CDNS・KO・RMBS・V・XOM）だけであること、最後の「鮮度:」の行の内訳、`common/sec_data/data/_freshness.json`のgenerated_atが更新されてcommitされていること
  ② 次のStonks_Silo_Update（CI）の後のresults.json: IOTが外れて24銘柄、全銘柄に`financial_as_of`（`latest_quarter_end`がnullでない・`stale`の判定あり）と`profitability_path.path_score_basis`があり、10x候補が13銘柄（ASTS 67.0・RKLB 79.2・IONQ 82.7）。①でSECデータが更新された銘柄は、点数の差が財務の更新によるものかを分けて読む。あわせて、ヒートマップの10系列（CRWV・JOBY等のNetIncome、KULRのRevenue・GrossProfit・NetIncome）のyoyが値のままであること
  ③ 次のSystem Health Checkのログで`[M] SecFreshness:`が✅（確認済み5件を表示）、終了コードが[M]のせいで2にならないこと
  ほかに、10/12（月）13:00 JSTごろ以降のTANUKI SCOREの表示値の確認（下の「2026-10-10（TANUKI SCORE表示値…）」）が残っている
- **2026-10-10（夜、STONKS SILOの黒字化パスの点数）**: `[[STONKS-PATHSCORE-WITHOUT-ESTIMATE-1]]`を完了（Koichi決定）。③の点数をOCFマージンの回帰による黒字化推定で決める（OCF達成済100／推定年まで1年以内90・2年80・3年65・4〜5年50／5年超30／改善傾向なし20／推定不能はOCF金額の傾向で上限50）。
  判定の変化6件（有望→10x候補 IONQ・ONDS・QBTS・RKLB・LYFT、10x候補→有望 ASTS）、実装前の試算と一致。重み・閾値・ocf_trendの算出は不変。実装`c3923315a6`・データ`080f99afa3`。点数・判定を読むのはSTONKS SILOの画面とStonks_Silo_UpdateのStep Summaryだけ（履歴ファイル・Discord通知なし）。
  範囲外として`[[STONKS-SUMMARY-GAAP-REASON-RAW-1]]`（低）を登録。アクティブBACKLOG 29件。`pytest tests/ src/subport/day_trade/test_logic.py` 2222件・audit.py・report_consistency_check.py（NG=0）とも通過。
  **次回確認**: 次のStonks_Silo_Update（CI）の後も、新しい点数・判定のままであること（10x候補13銘柄、ASTS 67.0・RKLB 79.2・IONQ 82.7、全銘柄に`path_score_basis`）
- **2026-10-10（夜、STONKS SILOの黒字化の基準）**: `[[STONKS-BREAKEVEN-BASIS-UNLABELED-1]]`を完了。一覧の黒字化を「OCF ✓／OCF 27年」と「純益 28年」の2段に、
  ソートはOCF ✓＞予測年の早い順＞—、上部カードと③パネルを「OCFトレンド …」、③の詳細に点数の根拠（OCFの傾向だけ・営業CFがプラスなら最低80・黒字化年は入らない）。
  QoQの日数の下限を60→75日（RCATの2か月の移行期を除く。ヒートマップで「—」になったのはRCATの24/12の列だけ）。実装`77a15fafee`・データ`3d01dc0c25`、
  計算・スコア・判定は不変。範囲外として`[[STONKS-BREAKEVEN-GAAP-ACHIEVED-HIDDEN-1]]`（低）を登録。アクティブBACKLOG 30件。
  `pytest tests/ src/subport/day_trade/test_logic.py` 2186件・audit.py・report_consistency_check.py（NG=0）とも通過
  続けて`[[STONKS-BREAKEVEN-GAAP-ACHIEVED-HIDDEN-1]]`も完了（純利益がすでにプラスなら「純益 ✓」、ESTC・LYFT「OCF ✓ / 純益 ✓」・SPIR「純益 ✓」、`fd57b5af01`、results.jsonは不変）。アクティブBACKLOG 29件。pytest 2187件・audit.py・report_consistency_check.py（NG=0）とも通過
- **2026-10-10（夜、STONKS SILOのヒートマップのラベルと前年同期比）**: `[[STONKS-HEATMAP-FQ-LABEL-1]]`を完了。財務トレンドでfpを判断に使わず、
  前年同期比は期末日の330〜400日前（365日に最も近い）、QoQは日数差60〜120日のときだけ、画面のラベルは期末の「yy/mm」（実装`9d7505e9d0`・データ`2f0e1327c7`）。
  yoyがNone→値になった系列はfpが原因だった10系列だけ、既存のyoy・qoqの値・スコア・判定の変化0件。Layer3のfp（書類の会計期間）は
  `[[LAYER3-QUARTERLY-FP-FILING-LABEL-1]]`（低）として登録のみ。アクティブBACKLOG 30件。
  `pytest tests/ src/subport/day_trade/test_logic.py` 2181件・audit.py・report_consistency_check.py（NG=0）とも通過。
  **次回確認**: 次のStonks_Silo_Update（CI）の後も、10系列（CRWV・JOBY等のNetIncome、KULRのRevenue・GrossProfit・NetIncome）のyoyが値のままであること
- **2026-10-10（夜、STONKS SILOの表示）**: `[[STONKS-DATA-ASOF-MISSING-1]]`・`[[STONKS-RUNWAY-CELL-AMBIGUOUS-1]]`・`[[STONKS-SURVIVAL-PANEL-DASH-1]]`を完了。
  results.jsonに表示用の`financial_as_of`（最新四半期末・スコアの基準年度とその期末日・stale〈最新四半期末＋135日超〉）、一覧・詳細・ヒーローに財務の基準日、
  生存期間の表示を「CF黒字／不明／∞／{n}ヶ月」の1つの書式に（一覧・②パネル・詳細の行）、ソートはCF黒字＞∞＞月数＞不明。
  verdict・score・overallの計算は不変（実装`5f6dc22ef2`・データ`94335c3f27`、staleは0件、スコアが変わったのはFY2026の10-Kを取り込んだZSだけ）。
  アクティブBACKLOG 30件。`pytest tests/ src/subport/day_trade/test_logic.py` 2171件・audit.py・report_consistency_check.py（NG=0）とも通過。
  **次回確認**: 次のStonks_Silo_Update（CI、Market Data Dailyの連鎖）の後も、results.jsonの全銘柄に`financial_as_of`が出ていること
  （`latest_quarter_end`がnullでない・`stale`の判定が出ている）と、画面のヒーローの「FINANCIALS」・一覧の「〜yy/mm/dd」
- **2026-10-10（夜、SECデータの取得が止まっていた件の修正）**: `[[SEC-FETCH-CACHE-MTIME-CI-1]]`を完了。SEC_Data_Update（CI）はmtimeの24時間キャッシュのため
  SEC APIを一度も呼んでいなかった（company_facts.jsonは2026-08-30から未更新）。submissionsで新しい提出を検知した銘柄だけcompany_factsを取り直す方式にし、
  鮮度を`common/sec_data/data/_freshness.json`に記録、CHECK-60（WARN）・System Health [M]で検知（コード`61d0a085d6`）。全銘柄の再取得でREFRESHED 10
  （ADBE・AVAV・CPRT・DELL・GTLB・INTU・IOT・PEP・RBRK・ZS）・SEC_LAG 5（CDNS・KO・RMBS・V・XOM、SEC側、`[[SEC-COMPANYFACTS-API-LAG-1]]`）、
  リクエスト204回・150.4秒（データ`e2a629fb58`）。IOTの黒字化でstonks_siloをfalseに、SEC_LAG 5件を確認済みに（config`fa9dbb7739`）。
  BACKLOGにSTONKS SILOの表示確認の9件・範囲外の2件を登録、アクティブBACKLOG 33件。
  `pytest tests/ src/subport/day_trade/test_logic.py` 2163件・audit.py・report_consistency_check.py（NG=0）とも通過。
  **次回確認**: (1) 10-11（日）12:00 UTCのSEC_Data_Updateのログ（`gh run view --log`）で、全銘柄に「submissions取得完了」が出て、「SEC API取得中」が
  新しい提出のあった銘柄（とSEC_LAGの5銘柄）だけであること、最後の行の「鮮度:」の内訳と`_freshness.json`のgenerated_atが更新されてcommitされていること。
  GitHubのscheduleは数時間遅れることがある (2) 次のStonks_Silo_Updateの後、STONKS SILOの一覧（results.json）からIOTが外れていること
  (3) 次のSystem Health Checkのログの`[M] SecFreshness:`が✅（確認済み5件を表示）で、終了コードが[M]のせいで2にならないこと
- **2026-10-10（TANUKI SCORE表示値・ROTCE/P/TBV・株式数の単位誤り）**: TANUKI SCOREの表示値の3件（最大EPSの算出元`86db08acf3`・前向きPERのFwd注記`eca2072b45`・
  FCF列の底上げ表示`c2751316df`）、`[[ROTCE-PTBV-1]]`（TCEの控除項目をLayer2・Layer3に取り込み、`rotce.py`・散布図・EPS Analyzerの推移、参考表示のみ。`d88693784b`〜`2d98487df9`）、
  `[[LAYER2-SHARES-UNIT-THOUSANDS-1]]`（株式数の千株単位の申告・Layer3のYTD変換・CHECK-59、`b11a4dbd3d`〜`9a8fe655e2`、株式数以外の差分0件）。
  CHAT_RULES.md事例33〜35を追加。アクティブBACKLOG 21件。`pytest tests/ src/subport/day_trade/test_logic.py` 2129件・audit.py・report_consistency_check.pyとも通過。
  **次回確認**: 10/12（月）13:00 JSTごろ以降の再生成で、最大EPS PER（DELL ≈40.8x・ABBV ≈67x・QBTS None）、QBTS・ONDSのFwd注記、
  ONDSの希薄化率73.8%（critical）・funda 50・グローストラップhigh、ONDS以外の判定値が不変（CLAUDE_CODE_START.mdの「2026-10-10」）
- **2026-10-09（夕方、Market Pulseの見出しの関係の判定・古い見出しの除外）**: `[[MARKETPULSE-HEADLINES-RELEVANCE-1]]`（方式B: 翻訳と同じ1回の
  Grokの呼び出しで「市況と関係あり」も判定し、falseを画面で折りたたむ。各配信元16件。実装`5cbe0b63c5`・データ`747936b56c`）と、その副作用の
  `[[MARKETPULSE-HEADLINES-AGE-1]]`（画面に出すのは取得時刻から48時間以内だけ。`198faae12f`、10-09は本表20→14件・折りたたみ8→7件）を完了。
  IDEAS_AND_WATCH.mdに`[[MARKETPULSE-CNBC-FEED-SLOW-1]]`。CHAT_RULES.md事例32を追加。アクティブBACKLOG 15件。
  `pytest tests/ src/subport/day_trade/test_logic.py` 2070件・audit.py・report_consistency_check.pyとも通過。
  **次回確認**: 今夜のMarket Pulseの実行（JST 10-10朝）で翻訳・判定のstatusと本表・折りたたみの件数
- **2026-10-09（午後、Market Pulseの見出し）**: `[[MARKETPULSE-HEADLINES-NHK-STALE-1]]`・`[[MARKETPULSE-HEADLINES-JA-1]]`を登録・調査・実装して完了
  （機能`a9cbd2194c`・再生成データ`01634073a9`・移設`44d1b6c87d`）。NHK 経済は旧URLが転送されず08-08の内容を返していたため外し、日本の配信元は置かない。
  最新記事が72時間より古い配信元はstaleとして失敗扱い、見出しはGrokで1日1回まとめて訳して`title_ja`（失敗時は原文だけ、AIの見解の入力には渡さない）。
  CHAT_RULES.md事例31を追加。アクティブBACKLOG 15件。`pytest tests/ src/subport/day_trade/test_logic.py` 2056件・audit.py・report_consistency_check.pyとも通過。
  **次回確認**: 今夜のMarket Pulseの実行（JST 10-10朝）で翻訳のstatusと画面の表示
- **2026-10-09（Claimsの確認・pytestの件数の内訳・HypeCoreのテストID）**: MACRO PULSEのClaimsの観測日の行と改定値の書き込みを本番で確認し、
  `[[MACRO-PULSE-CLAIMS-RELEASE-ID-WRONG-1]]`・`[[MACRO-PULSE-REVISION-NOT-APPLIED-1]]`をBACKLOG_DONE.mdへ（`612ee09444`）。スコア27→22はYield Curve
  （0.48→0.51、0.5の境目で40→15点）だけで、Claimsは15点のまま。pytestの件数2014→2028はTAILのテスト+17とCON・SN・WSTの登録解除による−3で、
  CLAUDE_CODE_START.md Step 2に「件数は変動する」注記（`351d197f04`）。HypeCoreのテストIDの絶対パス依存を解消（`65cb8684a7`、記録`7458007466`）。
  CHAT_RULES.md事例30を追加。アクティブBACKLOG 15件。`pytest tests/ src/subport/day_trade/test_logic.py` 2028件・audit.py・report_consistency_check.pyとも通過。
  **次回確認**: 10-21（水）11:00 JST以降にBuilding Permitsの行（`[[MACRO-PULSE-SLOT-ROWS-1]]`）、M-6（FED-REGIMEの遅れの調査）はKoichiさんの判断待ち
- **2026-10-07（日中、テストのsys.modulesの漏れ）**: `[[TEST-SYSMODULES-MOCK-LEAK-1]]`を調査・修正して完了。MagicMockの差し替えが実行時のimportを通じて
  先に収集されたテストにも漏れていた（15件、本物のコードで失敗するものは0件、順番を変えると最大156件が失敗）。スタブをpipelineのimportの間だけに閉じ込め
  （`tests/_tanuki_pipeline_stub.py`）、`tests/conftest.py`に収集完了時の検知を追加。4通りの順番で全件パス。CHAT_RULES.md事例28。アクティブBACKLOG 19件
- **2026-10-06（日中、Rf反映確認とstock.htmlのメインIV説明系）**: Rf現在値化（`bb81928103`）の本番反映を確認（全99銘柄が`risk_free_rate_live_source="tnx"`・
  日付2026-10-05、`fallback_fixed`0件、^TNXの終値と一致）。`[[TANUKI-BETA-BASIS-FIELDS-UNLABELED-1]]`の実害を実測し、ウォーターフォール図が全99銘柄で
  棒の高さ（β版のPV）とV₀のラベル（v0_rm）が食い違っていたこと、感応度表の見出し・スライダーの基準の混在、逓減型7銘柄の中央セルの不一致を確認。
  `97add7f1c4`で図をRm版のPVに、感応度の見出しをメインIVに、スライダーを削除、`create_sensitivity_calc_func()`を逓減型に対応
  （全99銘柄の変更前後の比較で、時刻以外の差は逓減型7銘柄の`sensitivity.matrix`だけ、(A)判定系は不変）。`browser_checks/check_valuation_chart_basis.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表）を新設。
  `[[SENS-TAPERING-CENTER-MISMATCH-1]]`・`[[SENS-WACC-SLIDER-BASIS-MIX-1]]`を完了として記録、`[[TEST-SYSMODULES-MOCK-LEAK-1]]`（中）を新規登録、
  IDEAS_AND_WATCH.mdに`[[MARKETDATA-SELF-CANCEL-HTTP502-1]]`、CHAT_RULES.md事例25を追加。アクティブBACKLOG 17件。
  pytest・audit.py・report_consistency_check.pyとも通過。**次回確認**: 今夜の実行後に`check_valuation_chart_basis.py`（削除済み）で全99銘柄の一致、
  TEST-SYSMODULES-MOCK-LEAK-1の読み取り調査、MARKETDATA-SELF-CANCEL-HTTP502-1の再発監視
- **2026-10-03〜10-05（MACRO PULSE 指示書M-1〜M-5）**: M-1 棚卸しと実ブラウザ確認の新設、M-2 Claimsの公表元・先読み除外・流動性の週単位化等（統合`7cd9bd2d12`）、
  M-3 公開時点（known_at）・改定値・S&P500の観測日・判定不能（統合`76c58b3522`・修復`547e7fca31`）、M-3b 予定の枠の行を観測日へ、M-4 判定ロジックの調査、
  M-5 データ不足・EASINGの適用外・カードとヘルスバーの段の統一・M2の前年比（閾値のパーセンタイル化は不採用）。2026-10-05にM-3b・M-5を統合（`f62485feaf`）し、
  kaihatsuで修復2本を同じpushで適用（`c536bb9354`、今日のスコア27→27）。CHAT_RULES.md事例23・24を追加。アクティブBACKLOG 18件。
  **次回確認**: 2026-10-05 22:15 UTCの日次の実行（新しい行のknown_at・sp500_t0_asof・観測日への配置、EASINGの適用外、M2の前年比）→ 想定どおりならM-3・M-3b・M-5の項目を移設。
  2026-10-09に10-08公表のClaimsの行が観測日に置かれることの確認
- **2026-10-04（Rfの再点検）**: Rf=0.043の読み手を洗い出し、Rfを変えた再計算でメイン判定系（IV・upside・TANUKI SCORE等）は不変と確認。
  `bb81928103`で参考②（Rf理論上限）とERPだけを^TNXの現在値に切り替え（5営業日より古い・取れないときは固定値0.043、latest.jsonに日付と出どころ）、
  admin.htmlのWACCプレビューの単位の誤りを修正。全99銘柄の変更前後の比較で(A)・参考①・Ke・FCFEの株主資本コストは一致、ERPのラベルは24銘柄で過熱側へ変化。
  `[[TANUKI-BETA-BASIS-FIELDS-UNLABELED-1]]`を新規登録（中）、CHAT_RULES.md事例22を追加。アクティブBACKLOG 15件。pytest・audit.py・
  report_consistency_check.pyとも通過。**次回確認**: JST火曜朝にサイトへの反映、TANUKI-BETA-BASIS-FIELDS-UNLABELED-1の実害の実測
- **2026-09-26（夜、指示書㉑）**: TANUKIのDiscord通知をゲート通過後に移動、daily pickの株価キーを修正（`[[DAILYPICK-TANUKI-CURRENT-PRICE-KEY-1]]`完了）、社内PS比率（表示・診断用のみと確認）の分母をTTM売上に変更（分類・verdictの変化なし）。アクティブBACKLOG 3件→2件。pytest 1716件全パス・audit.py exit 0・report_consistency_check.py NG=0。**次回確認**: 次のTANUKI_VALUATION_Updateで通知がゲート後に出ること
- **2026-09-26（後半、指示書⑲⑳）**: Market Pulseの正確性確認と修正。daily/に終値の無い行が確定値として保存され、
  TANUKI VALUATIONがcurrent_price=0で計算していた不具合（09-22に99銘柄・09-26に78銘柄の分類が誤って公開、TANUKI SCOREの
  daily pickとDiscord通知にも波及）を修正（保存側・reader・TANUKIの判定不能・NG-56、1,003行の取り直しと再生成、誤った履歴に
  invalid印）。Market PulseをMarket Data Dailyの完了に連鎖、ブレッスとHYG/LQDの日付混在を解消、daily/の行の抜けを取り直し
  （CHECK-57）、短期国債タイル・F&G区分・計算式の説明を修正。アクティブBACKLOG 1件→7件→3件。pytest 1709件全パス・
  audit.py exit 0・report_consistency_check.py NG=0。**次回確認**: 次の平日のMarket_Pulse_Updateがworkflow_run起動で
  data_freshness.stale=false、HUBB 09-25の行の取り直し
- **2026-09-26**: BACKLOGを「着手可能な不具合」だけにする整理（指示書⑰⑱、BACKLOG_DONE.md
  「2026-09-26（完了）」）。構想・整理項目4件を`IDEAS_AND_WATCH.md`へ移し、監視項目2件を自動検知に
  置き換えてクローズ（CHECK-52/53〈recommended_g候補不足・floor発動×FCF減少〉、CHECK-55〈年次D&Aの
  部分概念タグ採用〉）。CHECK-54（split_history.yamlの登録漏れ）で未登録29件を検知し、一次資料で
  確認した27件を登録（DELL 2件は分割ではない）。TANUKIの数値は不変、EPS ANALYZERは9分割で過去四半期の
  基準混在を解消。WARN台帳に任意の`match`を追加。アクティブBACKLOG 8件→1件
  （`[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`のみ）。pytest 1676件全パス・audit.py exit 0・
  report_consistency_check.py NG=0。**次回確認**: 9/27のSEC_Data_Update後にTTM-DATA-DRIFT、
  次回Adjusted_Eps_Analyzer_update後に分割登録9件の反映
- **2026-09-25**: Runway・net_cash・IVの算出経路の是正と、stonks_siloフラグの
  機械判定基準の導入が中心（BACKLOG_DONE.md「2026-09-25（完了）」）。
  ①git stash 16件を棚卸しし全削除（全件取り込み済みか陳腐化）。
  ②`[[BBAI-RDW-RUNWAY-VERIFICATION-1]]`: Runway cashを四半期優先＋ST投資込みの
  共通関数に統一（RDW DANGER→SAFE）。③四半期ST投資の欠損と実測ゼロを区別
  （CHECK-49）、NVDAのcross_filing_tagsの登録漏れ・過大計上を是正（net_cash
  −$10.9B→+$66.0B）、cash_missingの伝播漏れを修正。④NVDA・APPのIV/株が株価の
  約10倍だった原因（成長率50%×Phase1 9年）を特定し、CHECK-50と`[[DCF-1b]]`
  （3段階DCFのPhase1線形逓減）で是正。⑤`[[FLAG-THRESHOLD-DESIGN-1]]`:
  案C（TTM営業利益<0 または TTM売上=0）を採用しCHECK-51・登録フローP7を新設、
  フラグ6件是正。CHAT_RULES.mdに事例20（過去の設計判断の前提は後続の変更で
  黙って崩れる）を追記。⑥（⑭〜⑯）`[[UNCONFIRMED-RISK-INVESTIGATION-CATALOG-1]]`
  の①②を実データで検証しカタログを解体: ①タグ混入は仮説の型が0件でクローズ
  （別原因の部分概念タグ混入を`[[PARSER-MERGED-PARTIAL-CONCEPT-TAG-1]]`で登録）、
  ②`[[SPLIT-REALTIME-GAP-REVERSE-1]]`はリバース分割の判定を方向非依存化し
  KULR・SPIR・HON・BKNGを登録して完了（KULRの希薄化率 −27.82%→+44.35%/年、
  funda 20→0。KLAC・NOWは推定比率→登録比率で小幅是正）、③は単独項目に戻した。
  `[[SPLIT-HISTORY-REGISTRATION-GAP-DETECT-1]]`を新規登録。CHAT_RULES.mdに
  事例21（登録で既存関数が未検証ケースで動き出す）と事例17の逆方向の実例を追記。
  アクティブBACKLOG 8件→6件→8件。pytest 1650件全パス・audit.py exit 0・
  report_consistency_check.py NG=0。**次回確認**: 9/27の
  SEC_Data_Update後にFCX net_income反映、次回TANUKI_VALUATION_Update後に
  PLTR・CELH・MSFTのSCOREとWARN-50（NVDA 1件）・WARN-48（0件）、KULRの
  希薄化率+44.35%（severe）・funda 0、次回Stonks_Silo_Update後に対象銘柄の
  入れ替えとRDW
- **2026-09-24**: 監視・ゲートの「黙った失敗」の修正と、net_incomeの
  NCI取り違えの修正が中心（BACKLOG_DONE.md「2026-09-24（完了）」に13件）。
  ①Discord通知がurllibの403で約4か月届いていなかった問題を修正
  （`[[DISCORD-NOTIFY-403-SILENT-1]]`）。②SEC_Data_Updateが9/20から停止
  （CHECK-31がファイル全体ハッシュで比較し新フィールド追加で凍結年度136件がNG、
  `[[CHECK31-WHOLE-FILE-HASH-VS-DIFF-FREEZE-1]]`）とHypeCoreのCI空振り
  （pyyaml欠落で8/11以降poc.json未更新、`[[HYPECORE-CI-SILENT-FAILURE-1]]`）を修正し、
  workflow_dispatchでbot更新を確認。③FCXのnet_incomeが3系統とも非支配持分込みの
  連結純利益（FY2025 4,152M、親会社帰属は2,204M）だったため、連結系タグを
  NCI控除後の派生概念に差し替え3系統共通の候補定義に一本化
  （`[[NET-INCOME-NCI-PARENT-ATTRIBUTION-1]]`、FCXのROE 13.2%→7.1%）。
  あわせてCHECK-47の連続性チェック（`[[CHECK47-NONCONTIGUOUS-WINDOW-1]]`）と
  Layer3の上書き設定のTICKER_RESTRICTIONS一本化
  （`[[TICKER-OVERRIDES-SINGLE-SOURCE-1]]`）。④registration_validatorのP2-Aを
  廃止し、新規登録フローにStep 7.5（CHECK-35/41/47、登録時のみCHECK-41 revenue
  ±30%超でNG）を追加（`[[REGISTRATION-VALIDATOR-P2A-PERIOD-MISMATCH-1]]`）。
  CHAT_RULES.mdに事例19（失敗を握りつぶす処理は監視そのものを無効化する）を追記。
  アクティブBACKLOG 12件→8件。pytest 1596件全パス・audit.py 🔴0件・
  report_consistency_check.py NG=0。**次回確認**: 9/27（日）のSEC_Data_Update後に
  FCX net_incomeの本番反映（annual_2025=2,204M・TTM=2,945M前後、ROE 7.1%）を確認
- **2026-09-23**: `[[EPS-UPC-PREREORG-1]]`実装完了・クローズ
  （Up-C構造・組織再編前ゼロ利益四半期の機械検知。全99銘柄で機械検知した
  結果ヒットはBROS 2四半期のみ、依頼時点で該当するはずとされていた
  CARTは非該当と判明し`[[CART-QUARTERLY-REVENUE-EXTRACTION-GAP-1]]`
  として原因を分離登録。`apply_upc_prereorg_filter()`でTTM・年次集計
  から除外、stock.htmlでは参考値として明記。全99銘柄before/after比較で
  BROS以外は完全無差分・TANUKI SCORE/IV変化0件を確認）。
  `[[DERIVED-DATA-SUBCATEGORIES-CROSSTAB-STALE-1]]`新規登録（記録のみ）。
  `[[STOCKHTML-SIGNAL-CONSISTENCY-SECTION-1]]`にHypeCoreデータ棚卸しを
  追記（moat_scoreはHypeCore側ではなくTANUKI VALUATION側の概念という
  依頼前提の訂正含む、設計・実装は次回Koichiさん判断待ちのまま）。
  副次発見の`[[HYPECORE-POC-SYNTHESIS-FIELDS-NOT-IN-REPORT-1]]`も新規
  登録。pytest 1447件全パス・audit.py exit 0・
  report_consistency_check.py NG=0/WARN=121件
- **2026-09-18〜19**: `[[SEGMENT-KPI-NARRATIVE-EXTRACTION-FUTURE-
  IDEA-1]]`を前回の10銘柄パイロット（AI抽出・参考表示のみ）から方針
  転換し、MD&A原文に将来向き定量ガイダンスが存在しないと実データで
  確認した上で、XBRLセグメント売上からの決定論的算出（案①、AI不使用）
  へ最終確定・第1陣7銘柄（APP/CRWV/NVDA/PLTR/SOFI/SOUN/TSLA）を実装。
  実地検証で単一四半期の実績YoYをそのまま採用するとNVDA等で
  `validate_calculation()`のanomaly_detection（乖離率>1000%）がFAILする
  ことを発見し、直近最大4四半期平均への平滑化＋`calculate_fcf_cagr()`と
  同じgrowth_floor/growth_capクリップを追加して解消（クリップ発動時は
  report.txt/stock.htmlで実績値を開示）。前提条件として
  `[[TAIL-KPI-UNIT-MISLABEL-1]]`（`xbrl_segment_fetcher.py`のunit推定が
  KPI名の文字列だけで判定しUSD実額をratio誤ラベルしていたバグ、
  同日発見・即日修正）を先行対応。全99銘柄regenを2回、いずれも
  `git pull --rebase`がGitHub Actions自動コミットとコンフリクト
  マーカーなしで衝突しデータが静かに消失する事故に遭遇したが、
  post-rebaseでの実データ確認により発見・復元（教訓は
  `CHAT_RULES.md`「rebase時のデータ消失事故パターン」参照）。続けて
  `[[TANUKI-VALUATION-MISC-GAPS-1]]`の残り2件を解消: ③net_debt符号
  エイリアスは全参照箇所を確認し符号混同の実例0件で実害なしクローズ、
  ⑤Runway cash算出経路相違はTANUKI VALUATIONとSTONKS SILOでBBAI・RDW
  の2銘柄がSAFE/DANGER判定が逆転するほど乖離することを実データで発見
  したが、両者は目的の異なる独立実装のため統一せず設計意図を明記した
  上で`report_consistency_check.py`にWARN-48（判定逆転検知）を新設
  （`[[MARKETPULSE-MINOR-INCONSISTENCIES-1]]`②の案cと同型の判断）。
  ①〜⑧全8件解消により`[[TANUKI-VALUATION-MISC-GAPS-1]]`本体エントリを
  クローズ。`[[FCF-OUTLIER-QUAL-1]]`で確立済みだった「AIの定性判断は
  DCF計算・action判定に使わない」原則が`CHAT_RULES.md`に未明文化
  だったこと（今回の方針転換議論で一度原則を見失いかけた一因）を
  是正し、原則・例外時の3要件を新規追記。拡張候補・派生調査は
  `[[SEGMENT-XBRL-GROWTH-EXPANSION-CANDIDATES-1]]`・
  `[[BBAI-RDW-RUNWAY-VERIFICATION-1]]`として新規登録
- **2026-08-26**: Market Pulse/MACRO PULSE既知バグ6項目の稼働状況を
  実コード・実データで再検証し、全項目を解消。`[[MACRO-TRUTHY-ZERO-
  BUG-1]]`（履歴バックフィルのtruthy判定ゼロ値欠落、ゼロ金利期間
  10,570行のff_rate等を復元）・`[[HOLLOW-RALLY-DEAD-1]]`（sp500列
  欠落による恒久不発火、案Xで解消・過去1309行バックフィル）・
  `[[MARKETPULSE-MINOR-INCONSISTENCIES-1]]`①③④⑤（Hindenburg固定値・
  CSV列欠落・breadthパススルー漏れ・F&G情報源混同を解消、②は設計意図を
  コメント明記、⑥は休眠状態確認の上優先度低で据え置き）・
  `[[FEARGREED-DUPKEY-BUG-1]]`（previous_closeを`fetch()`経由の真の値へ
  修正）・`[[RECESSION-SCORE-TRIPLE-CALC-1]]`③（ステップ関数/lerp補間の
  併存を画面上へ開示、実ブラウザ〈Playwright〉で表示確認済み）。加えて
  `[[LAYER1-GROWTH-HYPEPHASE-DECAY-GAP-1]]`（GROWTH-1のHypePhase加重を
  DCF成長率計算から削除、固定50:50へ復元・7銘柄再生成）を実装し、
  受け皿となる新機能epic`[[STOCKHTML-SIGNAL-CONSISTENCY-SECTION-1]]`を
  登録。`CHAT_RULES.md`へ教訓2件（事例11: フォールバック発火件数の代理
  指標混同／事例12: 再検証時もBACKLOG_DONE.mdの毎回grepが必要）を追加。
  セッション終了時ブラッシュアップで、上記7項目に加え過去完了分
  `[[MACRO-PULSE-ZONE-25-STALE-1]]`（2026-08-21完了）・`[[MACRO-PULSE-
  3M-FORECAST-SNAPSHOT-MISMATCH-1]]`（2026-08-22完了）の移設漏れも発見し
  合わせてBACKLOG_DONE.mdへ移設、`CLAUDE_CODE_START.md`の完了済み4項目
  （MP-BIZDAY-1/ARCH-DATA-1/TSCORE-TRAP-1/SEC-CTRL-1）の陳腐化記載を
  削除した。詳細はBACKLOG_DONE.md「2026-08-26（完了）」「2026-08-22
  （完了）」「2026-08-21（完了）」参照。新DB構築プロジェクトのコード・
  データには変更なし。

- **2026-08-26②**（同日、上記に続く3件の指示書を順次実施）:
  1. **層単位/フロントエンド単位の方法論導入**: `CHAT_RULES.md`へ
     事例13（層単位横串検証よりフロントエンド起点の縦割り検証を優先する
     教訓）を追加。`SYSTEM_MAP.md`へMarket Pulse・MACRO PULSEの
     「画面要素→導出関数→生データソース」依存関係マップ（7要素）を
     新設（コミット`ee6adccbf`・`071d7704d`）
  2. **実地確認2件**: `[[TANUKI-VALUATION-PRICE-SCHEDULE-LAG-1]]`は
     `Market_Data_Daily_Update`→`TANUKI_VALUATION_Update`の
     `workflow_run`連鎖を2営業日連続（16分ラグ）で確認・current_price
     鮮度も実測確認しBACKLOG_DONE.mdへクローズ。`[[WORKFLOW-SEC-
     TANUKI-GAP-1]]`は下流チェーン（HypeCore/EPS→TANUKI VALUATION）は
     確認できたが`SEC_Data_Update`起点のチェーン自体は唯一の発火機会
     （2026-08-23）で証拠見つからず未確定のまま現状維持。
     `[[Q4-IMPLIED-CALC-TRIPLICATION-1]]`は実装（2026-07-24完了済み）を
     再確認しBACKLOG_DONE.mdへクローズ移設（コミット`fbc8c6f95`・
     `c40c0124d`）
  3. **CAPM-IV調査（実装なし）・Playwright体系的拡張**:
     `[[REPORT-TXT-CAPM-IV-MISSING-1]]`の対応要否・範囲を調査し
     （実装せず報告のみ）、同種の見落とし7件を追加発見。副次発見の
     `kpi_data`未配線（セグメントKPIテーブル恒久非表示）を
     `[[TANUKI-VALUATION-MISC-GAPS-1]]`へ⑧として追記。
     `browser_checks/check_dependency_map.py`を新設し、SYSTEM_MAP.mdの
     依存関係マップ7要素を実ブラウザで初回確認（全一致、consoleエラー
     0件）（コミット`040a2142e`・`74f836586`）
  4. **セッション終了時ブラッシュアップ**: `CLAUDE_CODE_START.md`の
     陳腐化記載2件（SEC/TANUKI VALUATION生成順序ズレ節の「対応未実装」・
     低優先度課題リスト中の`[[Q4-IMPLIED-CALC-TRIPLICATION-1]]`）を
     現状に合わせて訂正
  詳細はBACKLOG_DONE.md「2026-08-26（完了）」参照。新DB構築プロジェクトの
  コード・データには変更なし。

- **2026-08-27**（指示書5件を順次実施、**実害のあった重大インシデント
  〈STONKS SILO 45日間本番停止〉の復旧を含む**）:
  1. **バックログ再分析＋精度改善2件**: `[[LIQUIDITY-CSV-FIRST-ROW-
     UNBOUNDLOCALERROR-1]]`（`update_liquidity_csv()`が空CSV初回実行時
     UnboundLocalError、`prev_rrp`等のNone初期化漏れ）を修正
     （コミット`823ad7404`）。`[[STONKS-SILO-PRICE-SCHEDULE-LAG-
     SUSPECT-1]]`（cron実行順序ラグの疑い）を調査する過程で、
     **`results.json`が2026-08-13から更新されていないことに気づき、
     STONKS SILOが2026-07-13以降45日間・約30回連続でGitHub Actions
     自動更新に失敗し続けていた実障害を新規発見**（真因は既存登録
     `[[STONKS-SILO-CLI-TICKERS-SHADOW-1]]`、`pipeline.py`の
     `__main__`ブロックが`tickers`変数でモジュール参照を上書きする
     衝突。2026-08-11登録時点で「cronは無事のはず」という未検証の
     想定を優先度「中」のまま16日間放置していたことが実害拡大の
     一因、`CHAT_RULES.md`事例14として教訓化）
  2. **STONKS SILO 45日間停止の緊急復旧**（Koichiさん承認済み）:
     `pipeline.py`の変数名を`cli_tickers`へリネーム、CLI引数あり/なし
     両経路の回帰テスト追加、全25銘柄を実際に再生成し45日ぶりの
     正常完走を確認（判定・スコアは全銘柄不変、価格のみ市場変動を
     反映）（コミット`ff59e7b13`・`c649741ca`）
  3. **report.txt網羅性拡充8件＋セグメントKPIテーブル配線修正**:
     CAPM-IV・DuPont・sensitivity・maturity_profile・return_metrics・
     validation・alpha_was_capped・fcf_ttm_endをreport.txtへ追加
     （各フィールドの性質に応じた粒度で、`[[REPORT-TXT-CAPM-IV-
     MISSING-1]]`8件全対応、コミット`772ff9b17`）。`pipeline.py`から
     `kpi_fetcher.build_kpi_data()`を呼び出す配線を追加したところ
     （コミット`0450abe77`）、配線後も`kpi_data`が全銘柄で`None`の
     ままと判明し、依存データソース2種（`annual_*.json["segments"]`・
     `segment_config.py::SEGMENT_OVERRIDES`）が両方とも陳腐化して
     いることを新規発見（`[[KPI-FETCHER-SEGMENT-SOURCE-ORPHANED-1]]`）。
     さらにDuPont分解が`ttm_series.json`のキーをPascalCaseで参照して
     おり全104銘柄で恒久的に未発火だったことも新規発見
     （`[[DUPONT-TTM-FIELD-CASE-MISMATCH-1]]`）
  4. **セグメントKPIテーブル機能の残骸撤去**: `[[KPI-FETCHER-SEGMENT-
     SOURCE-ORPHANED-1]]`の対応方針をKoichiさんと検討する対話の中で、
     **機能の設計前提自体が根本的に誤っていた**ことが判明した——
     当初「KPI＝XBRLの正式な会計セグメントデータ」を前提に設計されて
     いたが、Koichiさんが提示した実例（SOFIの総会員数・クロスバイ率・
     NIM等）により、本来のKPIは決算資料の文章に企業ごと個別の形式で
     開示される経営指標であり全く別物と判明。Koichiさんの判断
     （一から作り直してよいが新機能の着手は見送り、今回は誤った前提の
     既存実装の撤去のみ）に従い、`kpi_fetcher.py`・`kpi_config.py`・
     `common/sec_data/segment_fetcher.py`・`pipeline.py`の配線・
     `stock.html`の表示コード（関数・専用CSS計約300行）を撤去。
     削除前に`src/value/tanuki_valuation/segment_config.py`
     （Pythonモジュール）が削除対象と紛らわしいが実際は現役の中核
     モジュールであることを確認し誤削除を回避（コミット`0091fa09c`）。
     再設計の構想は`[[SEGMENT-KPI-NARRATIVE-EXTRACTION-FUTURE-
     IDEA-1]]`に記録（着手は見送り中）
  5. **DuPont分解のキー不一致修正**: `ttm_calculator.py::FLOW_FIELDS`
     はsnake_caseと再確認した上で`pipeline.py`側5箇所をsnake_caseへ
     修正、bare exceptにログ追加。**既存の回帰テスト5クラスのモック
     ヘルパーが、当時のバグと同じPascalCaseで自己整合的にモックして
     おり、本番不具合を長期間検知できていなかったことを発見**、
     ヘルパーをsnake_caseへ是正（`CHAT_RULES.md`事例15として教訓化、
     Koichiさんからの提案）。APP/ASTS/NVDAで実データ検証しDuPont値が
     正しく算出されることを確認（コミット`5ce4a592c7`）
  詳細はBACKLOG_DONE.md「2026-08-27（完了）」参照。新DB構築プロジェクトの
  コード・データには変更なし。全銘柄への反映は次回の通常パイプライン
  実行サイクルに委ねる（今回はAPP/ASTS/NVDA・STONKS SILO全25銘柄のみ
  再生成）。

- **2026-08-30**（🟢有効判定済み項目の診断結論再検証・棚卸しの再実行
  〈全19ラウンド〉完了、Koichiさん承認の複数タスクを順次実施）:
  1. **診断結論再検証・全19ラウンド完了**: 事例17（CHAT_RULES.md）に
     基づき、BACKLOG.md全168件（フェーズ1バッチA完了8件除く160件相当）
     について「診断結論そのものの妥当性」を2段階（表層的事実確認＋
     診断結論の検証）で全数再検証し**162/162件（100%）完了**。2件が
     診断結論自体の陳腐化と判明しBACKLOG_DONE.mdへ移設
     （`[[MP-TOOLTIP-1]]`・`[[MARKETDATA-AS-IS-AUDIT-PY-OMITTED-1]]`）。
  2. **SEC_Data_Update障害調査＋修正**: `SEC_Data_Update`ワークフローが
     2026-08-16・08-23の2回連続でConsistency Check Gateに失敗し、
     約3週間分（2026-08-09以降）のSEC EDGARデータ更新が本番に反映
     されないまま放置されていたことを発見。原因はCIの依存パッケージ
     インストール不足（`pandas`/`yfinance`欠落）と特定し
     `.github/workflows/SEC_Data_Update.yml`を修正、`update.py`を
     ローカル実行して105/105銘柄のデータを復旧した。
  3. **コード場所ベースのクラスタリング再分析**: 旧来のタイトル・
     カテゴリ類似ベースクラスタ（バッチA、的中率半数未満）を、実際の
     コード配置基準で再分析し確度：高/中/低を明示して
     `BACKLOG_PRIORITY_ROADMAP.md`5B節に記録した。
  4. **データ鮮度監視の実装**: `[[DATA-FRESHNESS-MONITORING-FUTURE-
     IDEA-1]]`をKoichiさん判断で優先度引き上げの上実装完了。
     `common/system_health.py`に`check_j_workflow_runs()`を新設し、
     GitHub Actions REST APIでcron定義済み全ワークフローの実行状況を
     監視する（新規外部サービス連携なし）。
  5. **フェーズ1バッチB（残り6件）**: `[[FCF-CAGR-YEARS-MISMATCH-1]]`・
     `[[EPS-DISCREPANCY-FLAG-OVERLOAD-1]]`・
     `[[HYPECORE-REALSTRONG-DUAL-IMPL-1]]`・`[[TVGROWTH-EXPLICIT-
     DEFAULT-AMBIGUOUS-1]]`・`[[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-
     MISSELECT-1]]`の5件を実装完了（**フェーズ1は10件中9件完了**）。
     `[[PARSER-STOCKHOLDERS-EQUITY-CROSS-YEAR-MISSELECT-1]]`は
     CRM型・VRT型を別ロジックで修正し、105銘柄シミュレーションで
     副次発見したAVAV(2020, rpo)の同型バグも解消（AVGO/ENTGへの
     意図しない副作用を検知・是正した経緯もコミットメッセージに記録）。
     残る`[[RICE-ADJ-ASYMMETRIC-ZERO-1]]`1件のみ、表示数値そのものを
     左右する製品判断でKoichiさんの設計判断待ちのため据え置き。
  詳細はBACKLOG_DONE.md「2026-08-30（完了）」参照。新DB構築プロジェクトの
  コード・データには変更なし。現存BACKLOG.md総数はブラッシュアップ後の
  機械カウントで**156件**。

- **2026-09-01〜09-02**（指示書4件を順次実施、全てpush済み）:
  1. **`[[DISCOVER-SUBSYSTEM-REMOVAL-1]]`**: Discoverサブシステム
     （ニュース収集・カタリスト発掘・株価インパクト予測）本体を削除。
     一次情報でなくGrok生成コンテンツへの依存を減らす方針の一環
     （risk_fetcher.py撤去と同系統）。`config/discover_config.json`は
     `registration_validator.py`・`docs/portfolio/index.html`が参照する
     共有のティッカー区分設定ファイルと確認し削除対象外に明示的に除外。
     関連する既存タスク7件（`CATALYST-DEDUP-1`等）もあわせてクローズ。
  2. **`[[RISK-EVENTS-REMOVAL-1]]`**: `risk_fetcher.py`（Grok web検索に
     よる簡易リスクイベント取得）を撤去。IV・DCF・TANUKI SCORE等の
     計算系のいずれにも使われていない表示専用機能だったため。全100銘柄
     フルパイプライン再生成でrisk_events削除以外の実質差分0件を確認。
  3. **`[[MARKET-PULSE-LOCAL-DUAL-EXEC-1]]`**: Market Pulseの実際の
     更新元がKoichiさんのローカル環境で稼働するWindowsタスク
     スケジューラ（2026-05-06作成、リポジトリ管理外、FG_Level2向けの
     目的で二重実行）だったと判明・削除。GitHub Actions単独化のため
     `Market_Pulse_Update.yml`のcronをUTC21:25へ変更したところ、
     `Market_Data_Daily_Update.yml`（同じくUTC21:25）と完全に同時刻に
     なりpush競合リスクを一度作り込んでしまったことに気づき、
     UTC21:35（2026-08-29時点の10分差設計）へ即座に是正した。
  4. **`[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]`**: AVGOの旧CIK登録が
     無関係な買収先企業（Broadcom Corporation）のデータを指す誤統合が
     発覚。データ境界の是正ではなくAVGO自体をOn-a-journey管理対象から
     除外する方針で解決（ポートフォリオ・TANUKI TAILいずれにも保有・
     監視登録されていないことを確認済み）。既存の「銘柄削除時の必須
     手順」に載っていない設定・データファイルが9件見つかり、Step 0
     （削除前の全参照洗い出し）新設を含め手順書自体を恒久拡充した。

  **副次発見**: `[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]`の本文が
  「残タスク（Stage 2〜3、未着手）」のまま2026-08-05時点から更新されて
  おらず、実際にはStage 2・3・3a・3bまで全て実装完了していたという
  陳腐化をAVGO対応の過程で発見・訂正。真の残タスクの精査中、
  「MRVL/DELL旧CIK拡張データの粒度確認」が正式ID未採番のまま宙に
  浮いていたことも発見し、`[[SECDATA-LEGACY-CIK-GRANULARITY-1]]`として
  新規登録（優先度低〜未定）。

  詳細はBACKLOG_DONE.md「2026-09-01（完了）」〜「2026-09-02②（完了）」
  参照。新DB構築プロジェクトのコード・データには変更なし。現存
  BACKLOG.md総数は機械カウントで**148件**。

- **2026-09-03**（長時間セッション、9項目を順次実施・全てpush済み）:
  1. **`[[MARKET-PULSE-LOCAL-DUAL-EXEC-1]]`実地確認**: cron変更後
     2営業日分（09-02完了JST08:31・09-03完了JST08:30）を確認したところ
     想定JST6:35頃に対し約1時間55分の遅延が継続。2日分のみでは恒常的
     傾向か一時的かの判断材料として不十分なため判断は保留し、次回確認を
     1週間程度後に設定
  2. **`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`・`[[MACRODATA-LAYER-
     CONSTRUCTION-1]]`クローズ**: 本文で「完了」明記済みなのに優先度
     「高」のアクティブなエントリとして残置されていた2件をBACKLOG_
     DONE.mdへ移設。依頼文の「参照先が壊れている」という前提を検証した
     結果、実際は既に完了・正しく存在していたと判明し前提を是正
  3. **`[[TRUST-SUMMARY-EPIC-1]]`クローズ**: データ信頼性3段階（入力
     完全性・成長率算出・FCF/DCF計算）を貫通する可視化EPIC。
     FCF-CONVRATE①（rate_is_sector_defaultフラグ）②（report.txt/
     stock.html表示不一致修正）③（Damodaran比較メタ情報追加）を実装完了
     し、判断保留中だった4件の解消も確認した上でEPIC自体をクローズ
  4. **`[[QUALITY-GATES-EPIC-1]]`ゲート1拡張**: yfinance自動照合を
     `operating_income`単体から売上高・純利益へ横展開（CHECK-41新設、
     全99銘柄実測p50=p95=0.0%）。`--include-yfinance-checks`フラグを
     新設し、SECデータ更新頻度（週1回）に合わせて`SEC_Data_Update.yml`
     のみでyfinance突合を実行するよう週次化
  5. **ENB登録抹消・`exclusion_reason`列追加**: `[[QUALITY-GATES-
     EPIC-1]]`ゲート0対応・`[[REGISTER-FLOW-REDESIGN-1]]`方針4。
     ENB（カナダのIFRS/40-F提出企業、SEC annual data 0件のまま孤立
     登録）をBXと同じA案（登録抹消）で解消。`cik_lookup.csv`に
     `exclusion_reason`列を新設しRKLB/ZS/SN/APGEの4銘柄に除外理由を
     記入
  6. **`[[REGISTER-FLOW-REDESIGN-1]]`方針2・3**: `cik_lookup.csv`の
     status列に`provisioning`（登録処理中）を追加し4大パイプラインの
     バッチ対象から除外、`registration_validator.py --promote`でNG=0
     確認後に昇格する仕組みを新設。`common/registration/register_
     ticker.py`（新規銘柄登録オーケストレーションスクリプト）を新設し
     Step 1〜8を自動連続実行、Step 2.5・3.5はClaude Codeの10-K確認を
     前提に一時停止する設計とした。実装過程で既存の安全弁
     （ZS-TICKERS-LEAK-1由来のCLI引数フィルタ）との衝突を実地検証
     （HIMS、一時ブランチ）で発見・`get_registrable_tickers()`新設で
     解消。対応方針5件が全件完了・実質達成となった

  項目1〜3は前セッションからの続き（詳細はBACKLOG_DONE.md「2026-09-02
  ④（完了）」以前参照）。項目4〜6は本セッションで新規に着手・完了
  （詳細はBACKLOG_DONE.md「2026-09-03（完了）」・BACKLOG.md各エントリ
  参照）。新DB構築プロジェクトのコード・データには変更なし。現存
  BACKLOG.md総数は機械カウントで**151件**。

- **2026-09-04〜09-05**（非常に長時間のセッション、実装・修正20件超・
  BACKLOG統合9クラスタ・些末項目クローズ2件・ゲート実装2件、
  全てpush済み）:
  1. **個別バグ・データ品質是正8件**: `[[STONKS-PILLAR-THRESHOLD-
     MISMATCH-1]]`（`dq.score`専用の`deficitColor()`新設でpillarColor
     閾値不一致を解消、IOT/JOBYの表示色を実測確認）・
     `[[RPO-REVTTM-GATE-SKIP-1]]`（懸念シナリオが構造上発生し得ないと
     判明・クローズ）・`[[JNJ-XOM-PM-FLOOR-RISK-1]]`（定点確認で
     `floor_hit=False`継続を確認・監視継続）・`[[ENTG-TER-SEGMENT-1]]`
     （10-K一次情報でsegment_config.jsonへセグメント別成長率を追加）・
     `[[EPS-LOAR-1]]`（IPO前株式数構造の別物四半期を株式数基準で除外）・
     `[[BREAKEVEN-FORECAST-METHOD-MISMATCH-1]]`（黒字化年予測手法を
     TANUKI VALUATION・STONKS SILO間で統一）・`[[LAYER3-COGS-
     STRUCTURAL-GAP-16TICKERS-1]]`（残10〈実11〉銘柄の一次情報裏取り、
     新規2件を追加登録）・`[[FYE-BOUNDARY-COLLISION-UNCONFIRMED-1]]`
     （LITE/WSTを一次情報で確認・確定しクローズ）
  2. **`[[QUALITY-GATES-EPIC-1]]`ゲート実装2件**: ゲート4（旧
     TICKER-AUDIT-1）を`system_health.py::check_k_ticker_audit()`として
     実装（見直し候補・検証由来無保有・P4-CIKOrphan集約・
     monitor_tickers.yaml同期漏れの4検知）。ゲート0（`[[PREFLIGHT-
     CHECK-1]]`）を`common/registration/preflight_check.py`として実装し
     `register_ticker.py`のStep 0.5直後に組み込み（上場後3年未満・
     直近提出書式が10-K/10-Q以外・収益系XBRLタグ不在の3検知、
     フラグが立っても自動停止しない設計）。いずれもBACKLOG_DONE.mdへ
     完了移設済み
  3. **`[[TICKER-LOADING-UNIFICATION-1]]`実装**: 銘柄リスト読み込みの
     重複実装3箇所（`system_health.py`・`src/tail/`3ファイル・
     `common/sec_data/config.py`）を`tickers.py`経由に統一。`get_cik()`・
     `get_all_rows()`・`get_registrable_tickers(flag=None)`を新設
  4. **小規模技術的負債13件（2バッチ）・些末項目2件クローズ**: 1バッチ目
     8件（`[[CLAUDE-CODE-START-FY-DESC-FIX-1]]`等）・2バッチ目5件
     （`[[MOAT-CATALOG-DUP-1]]`・`[[CHECK-COVERAGE-1]]`〈CHECK-42として
     実装〉等）・`[[TAIL-DETAIL-1]]`/`[[SILO-LEGEND-1]]`を対応不要として
     クローズ
  5. **BACKLOG統合9クラスタ（21件→8エントリ）**: DESIGN-2/4/5/6/14/15
     （6件）→`[[HYPECORE-EXPECTATION-FRAMEWORK-EPIC-1]]`、PREVENT-5・
     TICKER-AUDIT-1（2件）→`[[QUALITY-GATES-EPIC-1]]`付録へ全文統合、
     UX-FLOW-1/MULTI-1/ARCH-1/EVAL-2/DESIGN-8-3/DESIGN-8-4（6件）→
     `[[FUTURE-FEATURE-IDEAS-CATALOG-1]]`、TANUKI-FIN-1・TANUKI-FIN-2
     （2件）→`[[TANUKI-FIN-2]]`に一本化、EPS-ANALYZER-INTEGRATE-1/
     RICE-INTEGRATE-1/ANALYST-VS-IV-INTEGRATE-1（3件）→
     `[[SCREENING-SIGNAL-INTEGRATION-EPIC-1]]`、LAYER3-ROIC-WACC-
     NONE-4TICKERS-1・FINTREND-SM-JOBY-NONE-1（2件）→
     `[[LAYER3-SM-SGA-SEPARATION-NONE-FALLOUT-1]]`、MACRODATA-FTSD-
     SERIES-ID-INVALID-1・MACRODATA-FETCH-FAILURE-VISIBILITY-GAP-1
     （2件）→後者に一本化。いずれも要約せず全文転記し、検証スクリプトで
     元エントリの内容が一言一句欠落なく含まれていることを確認済み

  **Market Pulseのローカル/GitHub Actions二重実行**
  （`[[MARKET-PULSE-LOCAL-DUAL-EXEC-1]]`）は実地確認を継続中（1週間分の
  傾向確認が完了していないため判断は引き続き保留）。詳細はBACKLOG_
  DONE.md「2026-09-04（完了）」「2026-09-05①〜⑤（完了）」・
  BACKLOG.md各エントリ参照。新DB構築プロジェクトのコード・データには
  変更なし。現存BACKLOG.md総数は機械カウントで**107件**（統合・クローズ
  により151件から大幅減）。

- **2026-09-06〜09-07**（非常に長時間のセッション、実装・修正10件・
  BACKLOG.md全97件棚卸し・CWAN登録抹消、全てpush済み）:
  1. **個別実装・修正10件**: `[[STONKS-SILO-PRICE-SCHEDULE-LAG-
     SUSPECT-1]]`・`[[REGISTER-FLOW-REDESIGN-1]]`クローズ、
     `[[TOOLTIP-INDEX-1]]`（`index.html`へ`info-tooltip.js`適用）・
     `[[LAYER3-COGS-CANDIDATE-TAG-EXPANSION-1]]`（JOBY/CEG/CPRT限定で
     `cost_of_revenue`候補タグ拡張）・`[[CHECK-COVERAGE-2]]`（DuPont
     分解null銘柄検出consistency check）・`[[THESIS-FIELD-1]]`（NVDA
     `thesis.json`の`entry_price`欠損修正）・`[[DISCOVER-RESIDUAL-
     LINKS-1]]`（Discoverリンク残骸除去）・`[[SN-TANUKI-DELAY-1]]`
     （SNの`tanuki=false`解除でTANUKI VALUATION対象拡大）・
     `[[DATA-JUMP-CHECK-GENERALIZE-1]]`（段差型急変検知を売上総利益・
     CapExへ展開、純利益・SBCは`[[DATA-JUMP-CHECK-NETINCOME-SBC-1]]`へ
     切り出し）・`[[STONKS-FINANCIAL-VECTORS-RELATIVE-1]]`
     （`financial_vectors`が相対順位である旨を明示）を実施
  2. **BACKLOG.md全97件棚卸し**（「表層的事実確認＋診断結論の検証」の
     2段階で全件を本文精読＋実コード照合）: Round1（34件検証・🟢有効
     30件・クローズ2件〈`[[TAIL-KPI-PROPOSER-CORE-ONLY-GATE-1]]`・
     `[[SECDATA-STORAGE-FRAGMENTATION-1]]`〉・疑義2件報告）に続き
     残り63件を中断せず連続実施、97件全件完了。最終結果は🟢有効93件・
     クローズ2件・⚠️疑義2件〈`[[MARKETDATA-CWAN-FROZEN-DATA-
     SUSPECT-1]]`・`[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`（後者は
     `[[LAYER3-ANNUAL-CLASSIFICATION-DROPS-DATA-1]]`の既知パターンの
     新事例と確認、記載維持）〉・軽微な更新余地2件〈`[[ANOMALY-
     PATTERN-CATALOG-1]]`・`[[REPORT-CONSISTENCY-GROSSPROFIT-COGS-
     CHECK-MISSING-1]]`、いずれも報告のみ〉
  3. **CWAN登録抹消**: 上記棚卸しで疑義2件のうち`[[MARKETDATA-CWAN-
     FROZEN-DATA-SUSPECT-1]]`（66日間の価格凍結データがTANUKI
     VALUATION最新出力へ実際に混入）を最優先個別調査した結果、
     **CWAN（Clearwater Analytics）が2026-06-25にPermira・Warburg
     Pincus主導で1株$24.55の非公開化買収を受けNYSE上場廃止**していた
     ことが根本原因と判明（SEC EDGAR`former_names`・yfinance
     delisted検知・凍結価格が買収対価と一致等、複数独立ソースで
     裏付け。データパイプライン自体は正常挙動だったことも確定）。
     AVGO・ENBに続く3件目の同型ケースとして「銘柄削除時の必須手順」に
     従いtanuki/stonks_silo/eps/hypecore全4パイプラインから登録抹消・
     全銘柄再生成し、`[[MARKETDATA-CWAN-FROZEN-DATA-SUSPECT-1]]`を
     クローズ

  詳細はBACKLOG_DONE.md「2026-09-06（完了）」・BACKLOG.md各エントリ
  参照。新DB構築プロジェクトのコード・データには変更なし。現存
  BACKLOG.md総数は機械カウントで**94件**。

- **2026-09-08〜09-09**（非常に長時間のセッション、根拠薄弱項目の
  系統的クローズ〈計17件〉・保有銘柄関連の実バグ修正・複数の根治的
  対応を実施、全てpush済み）:
  1. **根拠薄弱項目クローズ17件**（BACKLOG.md全86件へ判定基準を機械的
     適用したバッチ12件〈`[[JOBY-BLADE-ACQUISITION-IMPACT-SCOPE-1]]`・
     `[[HYPECORE-SUBSTAGE-LAYER3-UNVERIFIED-1]]`・`[[LAYER3-SNPS-
     STALE-TAG-PRIORITY-1]]`・`[[LAYER3-UNEXPLAINED-SINGLE-TICKER-
     DIFFS-1]]`・`[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]`・
     `[[VRT-REVENUE-2018-MISSING-1]]`・`[[RCAT-2016Q3-ORPHANED-
     QUARTERLY-FILE-1]]`・`[[LAYER3-RPO-CANDIDATE-ORDER-1]]`・
     `[[SECDATA-LEGACY-CIK-GRANULARITY-1]]`・`[[AMZN-CONVRATE-
     OVERRIDE-REVIEW-1]]`・`[[LITE-COGS-DA-TAG-UNMERGED-1]]`・
     `[[LAYER3-VISA-EPS-TAG-MISSING-1]]`〉＋既存の安全策・後続実装で
     無効化された5件〈`[[STOCKHTML-YTD-FILTER-BUG-SUSPECT-1]]`・
     `[[SEC-BKNG-SHARES-ANOMALY-1]]`・`[[LAYER3-CROSS-TAG-YEARLY-
     QUARTERLY-GENERAL-RISK-1]]`・`[[OPERATING-CASH-FLOW-CONTINUING-
     DISCONTINUED-GAP-1]]`・`[[BS-FIELD-FADEOUT-NONZERO-LAST-VALUE-1]]`〉）
  2. **`[[TAIL-THESIS-KPIS-EMPTY-ADBE-APGE-1]]`**（保有銘柄ADBE含む）:
     thesis.jsonのkpis未登録による監視KPI実績セクション消失バグを発見。
     対症療法（手作業コピー）を撤回し`_get_effective_thesis_kpis()`
     による自動フォールバックへ根治的修正、satellite全7銘柄へ波及。
     直近4四半期の推移表示も追加
  3. **`[[POLICY-AB-TREND-BLIND-1]]`**: Policy Bの上方乖離トレンド好転
     検知不能バグを修正。49銘柄でDCF_Reliability LOW→NORMAL（保有銘柄
     4つ含む）、うち45銘柄でClassificationもWATCHから変化
  4. **`[[FALSY-ZERO-PATTERN-SWEEP-1]]`・`[[MACRO-STYLE-FCF-ZERO-
     TRUTHY-EXCLUDE-1]]`**: falsy-zeroパターン横断調査、新規発見2件
     含む4箇所を修正
  5. **`[[REVENUE-TAG-PRIORITY-FRAGILE-1]]`**: revenue/cost_of_revenue
     タグ選択の根治的対応（四半期整合性tie-break新設）、TDY
     FY2013-2015のrevenue誤取得を修正
  6. **`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`**: 案a/c/d実装で
     対象9銘柄・全15年度分（LRCX/AMD/KO/JNJ/RMBS/BSY/CRM/ONDS/MRVL）を
     完全解消。MRVL(2017)の前回判断（対応困難）をrevenue restatement
     見落としと訂正
  7. **`[[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]`**:
     CHECK-46新設（revenue−cost_of_revenue=gross_profit整合性検証）。
     実データ校正（105銘柄・1034件）で許容誤差0.1%を確定、CRM(2018)の
     新規未調査乖離を発見（次セッション候補）
  8. **`[[DEAD-CODE-AUDIT-BATCH-1]]`**: 3件削除（phase1_scan.py・
     backfill_history.py・quality_checker.py）、report_txt_parser.py
     はCLI運用手順の現役利用と判明し現状維持に訂正
  9. **`[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]`**: 当初23件を全件
     最終トリアージ完了。PLTR(2019)含む残存7件は構造的制約で対応不可と
     確定
  10. **`[[ONDS-LOAR-SHARES-SCALE-SUSPECT-1]]`**クローズ（安全策
      〈yf_implied優先〉により実害ゼロと確認）

  依頼書は「SN-TANUKI-DELAY-1・STONKS-SILO-PRICE-SCHEDULE-LAG-
  SUSPECT-1・CWAN登録抹消」も本日の対応として例示していたが、git log
  照合の結果これらは2026-09-06〜09-07セッション（上記）で既に完了済み
  だったと確認し、本サマリーからは除外した（詳細は`CLAUDE_CODE_
  START.md`該当ブロック参照）。

  詳細はBACKLOG_DONE.md「2026-09-08」「2026-09-08②」「2026-09-09」〜
  「2026-09-09⑬」（完了）各節・`CLAUDE_CODE_START.md`該当ブロック
  参照。新DB構築プロジェクトのコード・データには変更なし。現存
  BACKLOG.md総数は機械カウントで**67件**（94件から27件減）。

- **2026-09-10**（非常に長時間のセッション、10件クローズ・1件新規
  登録、全てpush済み）:
  1. `[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]`クローズ（既知の
     クロスファイルID重複2件のうち1件を解消）
  2. **PLTR(2019)・CHECK29系のBS恒等式「対応不可」7件を新規機構
     `dimension_aggregate_fetcher.py`（生XBRLインスタンス直接パース）
     で全件解消**（`[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]`、
     `[[ANOMALY-PATTERN-CATALOG-1]]`型D新規カタログ化）
  3. `[[LAYER3-COGS-DIMENSION-RECOVERY-CDNS-INTU-1]]`: 上記②の機構を
     duration factへ拡張しCDNS/INTUのcost_of_revenueを回収。過大な
     事前警戒（DCF影響を未検証のまま記載）・NG=2報告の説明不足を
     自ら訂正した経緯を含め正直に記録（詳細は`CLAUDE_CODE_START.md`
     該当ブロック参照）
  4. `[[KPI-UNIT-HARDCODE-USD-1]]`: PLTR等の比率KPI誤表示（unit
     ハードコード）を名前ベース判定で修正、detail.htmlの副次バグも
     解消
  5. `[[GROK-MODEL-PRICE-1]]`（未クローズ、xAI Console確認待ちで
     BACKLOG.mdに残置）: レガシーエイリアス是正後、Koichiさんの
     xAI Console実データ確認で支出の80%が想定外の
     「grok-4.20-0309-reasoning」だったと判明し追加調査。呼び出し元
     特定・risk_fetcher/Discover仮説の訂正・新規バグ発見（下記6.）
  6. **新規発見・実装完了** `[[WORKFLOW-FALLBACK-CRON-DUPLICATE-1]]`:
     週次フォールバックcronが`workflow_run`連鎖成功後も無条件に追加
     実行される構造的バグを実行履歴の実測で発見、冪等性ガードで解消
     （Adjusted_EPS・TANUKI_Score。TANUKI_VALUATIONは実害ゼロと確認
     し対応不要）
  7. `[[MACRO-PULSE-STALENESS-DISCLOSURE-GAP-1]]`: 景気サイクル
     フェーズ複合スコアの観測日開示を`idxLatestAsOf()`拡張で根治的に
     解消、AI週次レポートプロンプトにも観測日を付記
  8. `[[MACRO-THRESHOLD-INCONSISTENCY-1]]`: `dedupe_new_rows()`の
     実害（Sahm Rule 930ヶ月中155件の反復値誤除外）を実データ・
     再現実験で確認し、監査側の既存ロジックとの統合で根治的修正。
     対応範囲は当初想定2指標から10指標へ拡大。YC閾値3セットは意図的
     設計と判断し統一せず理由を明記、新規`[[MACRO-TOOLTIP-THRESH-
     LABEL-MISMATCH-1]]`を発見・登録
  9. `[[TTM-SBC-QUARTERS-GAP-1]]`: GEV/HWM/TDYのRICE計算Q値過大評価
     （SBC部分四半期合計の誤用）を実測確認し修正
  10. `[[NORMALIZER-YTD-METADATA-STALE-1]]`: layer3_builder.py側の
      既存正実装を参照移植して解消、移植過程でlayer3_builder.py自身の
      オフバイワンバグも副次発見・修正
  11. `[[BACKTEST-SCORE-1]]`実装（TANUKI SCORE初の答え合わせ、着手
      条件充足を実データで確認）・`[[BS-FIELD-NEWLY-MISSING-2026-1]]`
      （LLY/SCCO/SPIR全3件が生涯フェードアウトと確定）・
      `[[MA-INTEGRATION-TAG-GAP-1]]`（長期停滞原因分析・新設計角度
      提案、実装は未着手）

  詳細はBACKLOG_DONE.md「2026-09-10（完了）」節・`CLAUDE_CODE_
  START.md`該当ブロック参照。新DB構築プロジェクトのコード・データには
  変更なし。現存BACKLOG.md総数は機械カウントで**60件**（67件から
  クローズ8件・新規登録1件で7件減）。

- **2026-09-12**（2026-09-10 23:03〈コミット`d6793202d1`〉以降の3件の
  指示書を実施、全てpush済み）:
  1. `[[MACRO-TOOLTIP-THRESH-LABEL-MISMATCH-1]]`実装（コミット
     `43bf5e03a1`）: RECESSION RISK SCORE 5指標のツールチップ表示閾値と
     実スコア計算ステップ関数の境界値の食い違いを修正。Michigan
     Consumer Sentimentは構造的に到達不可能な「BULL」ラベルを
     「NEUTRAL」へ変更
  2. `[[TAIL-SHARESDILUTED-Q4-TIMING-RISK-1]]`実装（コミット
     `03435b035d`）: shares_diluted取得のsource_tagフィルタを
     pipeline.py限定実装から共通アクセサ（layer3_builder.py）へ統合し、
     TANUKI TAILのQ4タイミング依存リスクを根治的に解消
  3. `[[MA-INTEGRATION-TAG-GAP-1]]`実装・本番反映（コミット
     `a9f507b3e9`・`a632b09745`）: 買収統合費用控除を二値ゲートから
     連続スケーリング（MA_ADDBACK_RAMP_BAND=0.20）へ変更し境界近傍銘柄
     （CSGP/ZETA等）の単発急変リスクを解消、未登録2タグも追加。**実装が
     承認取得前に一時未コミットのまま留め置かれる経緯があり、指摘を
     受けて是正**（詳細は`CLAUDE_CODE_START.md`該当ブロックに正直に
     記録）

  詳細はBACKLOG_DONE.md該当3節・`CLAUDE_CODE_START.md`該当ブロック
  参照。新DB構築プロジェクトのコード・データには変更なし。現存
  BACKLOG.md総数は機械カウントで**57件**（60件から3件減）。

- **2026-09-12②**（同日、上記に続く6件の指示書を順次実施、全て
  push済み）:
  1. `[[CRM-REVENUE-COGS-TAG-COVERAGE-GAP-1]]`実装・本番反映（コミット
     `eafa361844`・`4f7608d291`）: CRM(2018)のGP-COGS不整合の根本原因
     （CRM自身のFY2018申告タグ`SalesRevenueServicesNet`・
     `CostOfServices`が`parser.py`の候補リストに未登録で本人データ
     ではなくFY2019比較列を誤採用）を特定・修正。tanuki=true全99銘柄
     スキャンでCRMのみが対象と確認
  2. `[[EPS-LITE-ANNUAL-AS-QUARTERLY-1]]`実装・本番反映（コミット
     `aba7fcfcc5`・`4e90d7c77d`）: LITEのadjusted_eps異常値を調査した
     結果、登録時の当初仮説（net_income側の問題）は誤りで、EPS
     Analyzerの「Q4に年次調整項目タグを追加」ループが四半期申告皆無の
     タグを誤ってQ4値に採用する構造的バグ（74銘柄に波及、47銘柄で
     実値変化）と判明。承認を得て修正範囲を全調整項目タグへ拡大
  3. `[[SCENARIO-BEARBULL-SIGN-FLIP-1]]`実装・本番反映（コミット
     `acab509d1a`・`1a72a10cd6`）: `calculate_scenario_valuations()`の
     base_growth_rate負値時の符号逆転バグを修正、デッドコード2箇所も
     削除。あわせて調査中に発見した`tanuki_valuation/__init__.py`の
     相対import破損（実害なし・直接スクリプト実行で回避済み）を
     `[[TANUKI-VALUATION-INIT-RELATIVE-IMPORT-BROKEN-1]]`として記録のみ
     で新規登録（コミット`99a2fc6bd2`）
  4. `[[BETA-FALLBACK-DESIGN-GAPS-1]]`実装（コミット`6cfb0af3e7`）:
     β取得の3経路重複・0/負値無条件フォールバック等4項目を読み取り
     専用調査し全て実害ゼロと確認、案A（`calc_capped_beta()`への
     WARNログ追加のみ）でクローズ
  5. `[[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]`実装・本番反映
     （コミット`d179b5f0f0`・`8803455c56`）: STONKS SILOのYoY計算が
     fpラベル完全一致のみで照合し期間長の妥当性チェックを持たない
     バグを調査。登録時の「自然解消済み」という前提は誤りで、9銘柄
     （保有銘柄CRWV含む）で現在進行形の実例を確認し、期間長
     (330-400日)検証を追加して是正
  6. `[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`据え置き更新・CHECK-47新設
     （コミット`db2b590319`・`2d069c3f34`）: 鮮度・実害を再確認し
     クローズはせず据え置き継続。APP(保有銘柄)FY2023年次revenueで
     parser.py側とLayer3側が約14.4億ドル乖離する実例（SEC遡及修正時の
     tie-break不一致）を新規発見し、構造的リスクが実例のある現実の
     リスクだと確認。この調査手法を`report_consistency_check.py`へ
     CHECK-47として恒常化、全99銘柄初回実行でWARN1件（RCAT、原因は
     normalized/側の四半期欠落、本番出力への実害なし）を検知

  詳細はBACKLOG_DONE.md「2026-09-12②〜⑥（完了）」該当5節・
  `CLAUDE_CODE_START.md`該当ブロック参照。新DB構築プロジェクトの
  コード・データには変更なし。現存BACKLOG.md総数は機械カウントで
  **54件**（57件からクローズ5件・新規登録1件で3件減）。

- **2026-09-13**（複数の指示書を順次実施、9件完了・全てpush済み）:
  1. `[[QUALITY-GATES-EPIC-1]]`Phase4棚卸しのテキストドリフト是正
     （記録のみ、本体は最高優先度のままクローズせず）: Step 3提案項目
     3・4が既に別タスクで解消済みだったことを確認・追記
  2. `[[CONFIG-LOAD-SILENT-FALLBACK-1]]`クローズ（コミット
     `0b1b60ffd6`・`cdb4722bf9`）: 残り3件（prompts.yaml・
     maturity_config.json・segment_config.json/growth_options_
     config.json）にCHECK-34の`resolve_*_path()`パターンを適用、
     対象7ファイル全件対応完了。既知だったBACKLOG.md/BACKLOG_DONE.md
     間のID重複も解消
  3. `[[MARKETDATA-VIX9D-DATA-GAP-1]]`クローズ（コミット
     `8a1878a5a0`、記録のみ）: 実データで再発なし・実害ゼロと確定
  4. `[[MARKETDATA-SP500-SCRAPE-INVALID-TICKERS-1]]`クローズ（コミット
     `0d6cd5f019`、診断訂正のみ）: Wikipedia実ページを直接検証し、
     登録時の「不正銘柄コード混入」診断自体が誤りと確定
     （FDXF/HONA/Qはいずれも実在するスピンオフ銘柄）
  5. `[[MACRODATA-SCHEDULED-SILENT-GAP-CSCICP-USALOL-1]]`実装完了
     （コミット`c1472e3e6c`）: `05_indicator_schedule.csv`の残存
     scheduled行7件を、安全性を実コードで検証した上で削除
  6. `[[MACRODATA-FULL-HISTORY-DAILY-REFETCH-1]]`実装完了（コミット
     `5c9b106415`・`d2f9c67fef`）: `fetcher.py`に`--start`引数を追加し
     日次cronを直近400日に限定。依頼書の分岐設計の食い違いを発見し
     `github.event_name`分岐へ変更（AskUserQuestionで確認済み）
  7. `[[MACRODATA-FETCH-FAILURE-VISIBILITY-GAP-1]]`FTSDケース分実装
     完了（コミット`79169b583e`・`f592ed37a8`、本体は記録のみで
     オープンのまま）: 無効なFRED系列コード`FTSD`を`WDTGAL`へ置換、
     実FRED_API_KEYで実在・取得可能なことを直接検証
  8. `[[TAIL-SEC-ITEMS-1]]`クローズ（コミット`4c2341cb5e`〜
     `f5003d4b2f`計6件、TANUKI TAIL全10銘柄へ展開完了）: Item 1A/3/7
     の取得基盤を新設しSTEP1〜STEP2実装→PLTR/SOFIパイロット→残り8
     銘柄展開の順で完了。パイロット中に2件のバグ（PART II境界の
     クロスリファレンス誤検知・latest.json上書き順序）を発見・修正。
     APGEのみ10-K本文見出しテキスト自体への単語内スペース混入で
     risk_factors/mdaが抽出失敗し、新規`[[TAIL-SEC-ITEMS-APGE-
     WHITESPACE-1]]`として登録（9/10銘柄完全成功、承認を得てクローズ）

  **セキュリティ上の注意（未対応）**: 検証作業でのシェルコマンド
  誤操作により`FRED_API_KEY`の値の一部がツール出力へ一時露出する
  事故が発生した。ローテーション（再発行）は未対応のまま次セッションへ
  持ち越し。

  詳細はBACKLOG_DONE.md「2026-09-13（完了）」節・`CLAUDE_CODE_START.md`
  該当ブロック参照。新DB構築プロジェクトのコード・データには変更なし。
  現存BACKLOG.md総数は機械カウントで**49件**（54件からクローズ6件・
  新規登録1件で5件減）。

- **2026-09-16**（`[[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]]`実装完了・
  クローズ、全てpush済み）:
  `[[TAIL-SEC-ITEMS-1]]`展開時に唯一残っていたAPGEのrisk_factors・mda
  抽出失敗（10-K本文見出しテキスト自体への単語内スペース混入）を解消。

  STEP1調査で、BACKLOG登録時の案A（連続空白`\s{2,}`を単一スペースへ
  圧縮するだけの正規化）は**単独では実際のバグを解消できない**ことを
  実コードで確認（圧縮後も1個のスペースが残り、当時の`item_re`
  〈"1a"〉・`anchor_re`〈"discussion"〉はゼロ幅の連続トークンを要求して
  いたため不一致のまま）。承認を得て、まず正規化ヘルパー＋対象2箇所の
  個別`\s?`パッチ（案A'）で実装したところ、APGEの10-Qでは"Risk"→
  `R  isk`・"Management"→`Manag  ement`等、**分断が"1a"・"discussion"に
  限らず単語ごとに位置も不定**（同一文書内で"Item"自体が`Ite  m`・
  `It  em`・`I  tem`と3通りの異なる位置で分断）と判明。個別パッチの
  積み増しは際限のないいたちごっこと判断し、見出し語・アンカー語を
  文字間`\s?`許容の正規表現へ機械変換する汎用ヘルパー`_fw()`へ設計を
  一段階抽象化した（方針Y、案A'は残さず完全に置き換え）。対象は
  `item_re`/`anchor_re`/`next_res`/`restrict_after_re`（`_PART2_RE`
  含む）が参照する見出し語・アンカー語に限定し、本文中の任意語は
  対象外。

  既存9銘柄・保存済み全81ファイルで修正前後の候補件数・抽出excerptとも
  完全無差分、APGEのlegal_proceedings（既存成功分）も無差分、
  risk_factors・mda（10-K・10-Q全期間）が新たに正常抽出されることを
  実データで確認。`git stash`でのfail-before確認・回帰テスト17件新設・
  pytest 1277件全パス・audit.py exit 0・report_consistency_check.py
  --fail-on-ng NG=0を確認。コミット`b255e6f025`（コード変更）・
  `496be95f6d`（APGE risk_factors/mdaデータ新規保存）・`6f3d531334`
  （BACKLOG_DONE.md移設）。新DB構築プロジェクトのコード・データには
  変更なし。詳細はBACKLOG_DONE.md「2026-09-16（完了）」節参照。

- **2026-09-16②**（同日、上記に続く6件の指示書を順次実施、全てpush済み）:
  1. `BACKLOG.md`セクション配置と優先度フィールド不一致4件の是正
     （コミット`2bcea1347d`）: `## 優先度：高`セクションに取り残され
     ていた4エントリ（個別`優先度:`フィールドは既に「中」「低」）を
     正しいセクションへ移動。移動前後で本文一字一句一致・対象外
     エントリのセクション配置変化0件を確認
  2. `FRED_API_KEY`ローテーション件のクローズ（コミット`6fb603c254`）:
     2026-09-13の一時露出事故はKoichiさんの判断で対応不要と確定
  3. `[[TANUKI-VALUATION-MISC-GAPS-1]]`①②④⑥⑦一括対応（コミット
     `bb7edaec50`・`c7b221d0ae`・`ee3ba7854c`・`a897399595`・
     `a561a673fa`・`4edf51e0c0`）: ①PERにpoc.jsonフォールバック
     （forward_pe限定）・②EV/EBITDA負値を格納時点でNone化（該当21
     銘柄再生成）・④v0_adjusted死フィールド削除・⑥は
     `[[OPERATING-INCOME-EXTRACTION-GAP-1]]`で既に根本修正済みと判明
     し陳腐化クローズ・⑦根拠不明な定数へ根拠コメント追記。③⑤は
     スコープ外のままアクティブ課題として残置
  4. **コミットハッシュ誤記の発見・修正**（コミット`364c86fa04`・
     `441eeb5aa3`）: 上記3.の5コミット作成直後のハッシュをBACKLOG
     本文へ転記した後の`git pull --rebase`で全コミットのハッシュが
     再計算され、本文記載が「rebase前」のまま残っていた問題を是正。
     以後push後は必ず`git log`で実ハッシュを再確認する運用を徹底
  5. `[[SCHEMA-NORMALIZED-ISSUES-1]]`前提再検証（調査のみ）:
     `[[SECDATA-STORAGE-FRAGMENTATION-1]]`（normalized/恒久存続）との
     矛盾なしと確定。①〜⑥のうちstock.htmlが実際に参照するのは⑥DAの
     みと判定。副次発見: `report_consistency_check.py`CHECK-47が
     normalized/を直接読む4番目の系統と判明（DAとは無関係のため
     判定に影響なし）
  6. `[[SCHEMA-NORMALIZED-ISSUES-1]]`⑥DAフォールバック欠如の実装
     （コミット`4aa54d6f98`・`d37abb10eb`・`18cc905f31`）:
     `quarterly.py::_FIELD_FALLBACKS`へDAフォールバック3候補を追加。
     **検証で当初想定との相違を発見**: 対象30銘柄中、現行102銘柄に
     含まれる28銘柄中25銘柄が解消した一方、MSFT（既存除外設定）・
     AMD（primaryタグ件数僅少）・WMT（4候補とも直近年度申告なし）の
     3銘柄は未解消と判明、正直に報告した。Playwright実ブラウザで
     TSLA/GOOGL/Vの表示回復を確認済み

  **次セッションの着手候補**:
  - Grok API実測コストのxAI Console上でのドル換算確認（Koichiさん
    本人のアカウントアクセスが必要、複数セッションにわたり対象外）
  - `[[HYPECORE-POC-TRAILING-PE-MISSING-1]]`（本日新規登録、
    trailing_pe側の完全対応、未実装）
  - `[[TANUKI-VALUATION-MISC-GAPS-1]]`③（net_debt符号エイリアス）・
    ⑤（Runway cash算出経路統一、設計判断待ち）
  - `[[SCHEMA-NORMALIZED-ISSUES-1]]`①②③④⑤（消費者ゼロで実害なし、
    優先度低のまま据え置き）

  新DB構築プロジェクトのコード・データには変更なし。詳細はBACKLOG_
  DONE.md「2026-09-16（完了）」節・`CLAUDE_CODE_START.md`該当ブロック
  参照。

- **2026-09-16③**（BACKLOG.md件数削減棚卸し、3件の指示書を順次実施、
  全てpush済み）: 機能変更を伴わないBACKLOG.md/BACKLOG_DONE.mdの整理
  のみを実施（コミット`e7b61a977b`・`af3c8cc46f`・`1812e49f7c`）。
  実害ゼロ確認済み7件をクローズ・`[[STALE-SUBPORT-CLEANUP-1]]`を
  README新設（B案）で実装完了・14件を新規カタログ2件＋既存
  `[[FUTURE-FEATURE-IDEAS-CATALOG-1]]`吸収2件の計3件へ統合。
  `[[STALE-SUBPORT-CLEANUP-1]]`対応中、依頼書の前提（外部AutoTrade
  fg_level2がリポジトリ内config.jsonを参照している旨の記載が
  `INPUT_DATA_AS_IS.md`にある）が実際には誤り（記載は`archive/
  OUTPUT_ITEMS_INVENTORY.md`側かつ内容自体も外部運用のtrader.py実装で
  否定された）と判明し、正確な内容へ訂正の上対応した。BACKLOG.md
  アクティブ件数は49件→33件。新DB構築プロジェクトのコード・データには
  変更なし。詳細はBACKLOG_DONE.md「2026-09-16②（完了）」節・
  `CLAUDE_CODE_START.md`該当ブロック参照。

---

更新日: 2026-08-15（**フェーズ3「導出データ層の管理方法検討」完了**。
分類C14件のうち、登録済み5件（`INPUT-C-006/007`〈`[[DISCOVER-CONFIG-
DUAL-MGMT-1]]`〉・`INPUT-C-008`〈`[[PORTFOLIO-CONFIG-DUP-1]]`〉・
`INPUT-C-009`〈`[[TAILKPI-CONFIG-LOCATION-1]]`〉・`INPUT-C-010`
〈`[[FCFCONFIG-LOCATION-1]]`〉）は実装完了、残り9件（`INPUT-C-001〜005`・
`011〜014`）は調査の上「現状維持が妥当」と判断し完了とした（判断根拠は
`INPUT_DATA_TOBE.md`分類C表の各行注記参照）。`_meta`スキーマの標準化
方針は`NAMING_CONVENTIONS.md`規則8に新規策定（既存ファイルへの遡及
適用はしない）。調査過程で発見した死蔵ページ1件を`[[EPSANALYZER-
ADMIN-ORPHAN-PAGE-1]]`として新規登録、既存`[[RPO-ADMIN-1]]`に
`_meta`欠如の追記を実施。**これにより新DB構築プロジェクトのフェーズ
1〜3が全て完了した**。次の本線は未定（次セッション開始時に
BACKLOG.mdの優先順位に従い判断すること。CHAT_RULES.md「本線の定義」
節も参照し、必要なら更新する）。詳細はBACKLOG_DONE.md「2026-08-15
（完了）」参照）
更新日: 2026-08-15（フェーズ3のSEC EDGAR由来4件（AS-IS-129・266・273・
395）の検証を完了。いずれも意図的にLayer3化対象外と確定済みで、
`FIELD_DEFINITIONS.md`の記載も現状と一致していることを確認した
（AS-IS-129は`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`に
よりSTONKS SILO `fetcher.py`が現状維持確定、AS-IS-266・273はEPS
Analyzerの独立ライブ取得設計、AS-IS-395はTANUKI TAILのリアルタイム
監視専用ファイルのためフェーズD対象外）。AS-IS-129のみ、フェーズD
対象外である旨の軽量注記を追加。**これにより、新DB構築プロジェクトは
消費者ファイル単位・重複計算パターン単位・フィールド単位（yfinance/
FRED由来18件＋SEC EDGAR由来4件）の全ての粒度で完了確認が完了した**。
詳細はBACKLOG.md`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照。実装
コード変更なし）
更新日: 2026-08-15（フェーズ3「`FIELD_DEFINITIONS.md`499項目の新DB
参照への切替方針」の投資調査完了を反映。499項目中、yfinance/FRED由来
の一次データ18件が全件`common/market_data/`・`common/macro_data/`へ
切替済みであることを実コードベースで確認した（`FIELD_DEFINITIONS.md`
側の記載は2026-07-22時点のまま更新されていなかったため、該当行へ
切替済み注記を追加）。SEC EDGAR由来4件はsec_data側フェーズDでの対応
状況が本調査では未検証のまま残る。これにより、新DB構築プロジェクトの
sec_data/market_data/macro_data本線タスクは、消費者ファイル単位に
加えフィールド単位でも実質的な完了を確認できた。詳細はBACKLOG.md
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照。実装コード変更なし）
更新日: 2026-08-13（セッション終了時ブラッシュアップ。フェーズ1
`common/market_data/`・`common/macro_data/`両行に、未追跡のまま残って
いた切替2件の完了を追記：`collect_and_send.py::collect_asset_flow()`の
SHV等6資産切替（`[[MARKETDATA-COLLECT-ASSET-FLOW-UNTRACKED-1]]`）・
`backfill_tech_pulse.py`のVXNCLS切替（`[[MACRODATA-BACKFILL-TECH-
PULSE-VXNCLS-UNTRACKED-1]]`）。これにより両コンポーネントの本線タスクは
完全に完了。また重複計算パターン4件（`[[NETCASH-DUAL-CALC-1]]`・
`[[NETINCOME-DUAL-PIPELINE-1]]`・`[[RULE40-DEFINITION-MISMATCH-1]]`・
`[[FRED-HYSPREAD-TRIPLE-FETCH-1]]`）を解消し、新DB構築プロジェクトの
sec_data/market_data/macro_data本線は全て完了。残るのは`[[ERP-DUAL-
CALC-1]]`等の本線外・低優先度課題群とフェーズ3（499項目切替）のみ。
詳細はBACKLOG_DONE.md「2026-08-13（完了）」参照。実装コード変更なし）
更新日: 2026-08-12（ブラッシュアップで発見したフェーズ3セクションと
BACKLOG.mdとの矛盾を訂正。フェーズ3表の2行が「未着手（フェーズ1・2
完了後に着手）」のまま残っており、BACKLOG.md側の「フェーズ3着手済み
（分類C3件登録完了）」という記載と食い違っていた。`FIELD_DEFINITIONS.md`
499項目の新DB参照への切替方針の行へフェーズ3投資調査の結果
（`common/sec_data/`13箇所参照済み・`common/market_data/`/`common/
macro_data/`は0件、次のアクションは対象件数を数える調査から）を反映。
分類C14件の管理方法検討の行を「着手済み」に更新し、登録済み3件
（`[[PORTFOLIO-CONFIG-DUP-1]]`・`[[TAILKPI-CONFIG-LOCATION-1]]`・
`[[FCFCONFIG-LOCATION-1]]`）・残り11件の内訳を明記。見出しにも
「2026-08-12着手」を追加（フェーズ1・2見出しと同形式）。実装コード
変更・BACKLOG.md側の変更なし）
更新日: 2026-08-12（`[[PHASE2-YFINANCE-REFETCH-DESIGN-1]]`（yfinance
過去データ移管の投資調査）が完了。旧保存先（hypecore・
`market_data.json`・`breadth_data.json`）の派生指標の元となる価格・
出来高の生データが、`common/market_data/daily/`へ既に2021-01-04〜の
深さで保存済みであり、必要な期間（2021年〜／2026年4月〜）を十分に
カバーしていることを確認。**yfinanceはフェーズ2「過去データ移管」の
対象外と確定、移行作業不要**。これによりフェーズ2の4データソース
（SEC EDGAR・yfinance・FRED・取得前提条件）全てに結論が確定し
**フェーズ2が実質完了**。フェーズ2表・冒頭サマリー段落を更新。
次の優先タスクをフェーズ3検討・本線外課題群の対応要否判断に更新。
実装コード変更・データ変更なし）
更新日: 2026-08-12（`[[PHASE2-SECDATA-FULL-DEPTH-VERIFICATION-1]]`
（SEC EDGAR全105銘柄の履歴深度精査）が完了。`company_facts.json`と
`annual_*.json`の最古日付を機械的に突合した結果、104銘柄で有意な
深度差なし（-1〜+1年のノイズ帯）を確認し、**SEC EDGARはフェーズ2
「過去データ移管」の対象外と確定**。異常ケースとしてENB（Enbridge）の
`annual_*.json`/`quarterly_*.json`が1件も生成されていないことを発見し
`[[SECDATA-ENB-NORMALIZATION-MISSING-1]]`として新規登録（原因調査は
次回以降）。フェーズ2表SEC EDGAR行を更新、フェーズ2の残タスクは
`[[PHASE2-YFINANCE-REFETCH-DESIGN-1]]`1件のみに整理。実装コード変更・
データ変更なし）
更新日: 2026-08-12（セッション終了時ブラッシュアップで発見した本ファイル
内部の矛盾を訂正。フェーズ2表FRED行（449行目付近）が「実施済み」と
記載する一方、直後の説明文が方針決定コミット時点の「実装は次段階に
分離」のまま`BAMLH0A0HYM2`実装完了後も更新されていなかった。実装完了
の事実を反映し、SEC EDGAR・yfinance分の残タスクを新規登録した
BACKLOG.md`[[PHASE2-SECDATA-FULL-DEPTH-VERIFICATION-1]]`・
`[[PHASE2-YFINANCE-REFETCH-DESIGN-1]]`への参照も追加。詳細は
BACKLOG_DONE.md`[[BACKLOG-STALE-NEXTSTEPS-BLOCK-MACRODATA-2]]`参照。
実装コード変更なし）
更新日: 2026-08-12（`[[MACRODATA-BAMLH0A0HYM2-HISTORY-EXCEPTION-1]]`の
実装・実行が完了。`common/macro_data/migrate_bamlh0a0hym2_history.py`
（一度限りの例外的移行専用スクリプト、`common/macro_data/`配下に監査
証跡として恒久残置）を新規実装し、旧`05_events.csv`のHY Spread行
（`indicator == "HY Spread"`）から`2023-08-14`より前の6,947件を
`common/macro_data/series/BAMLH0A0HYM2.json`へ追加投入（移行前785件→
移行後7,732件）。`2023-08-14`以降の既存レコードはサンプル5件の値
突合で無変化を確認、`as_of`の重複0件・昇順整列済みを確認、保存前検証
（`fetcher.py::_validate_incoming_batch`再利用）で警告0件、二重実行
防止ガードの動作も確認。pytest 793 passed / 2 known-failed
（`[[TEST-STALE-IV-1]]`）で回帰なし。フェーズ2表FRED行の備考を
「実施予定」→「実施済み」に更新。`[[MACRODATA-BAMLH0A0HYM2-HISTORY-
EXCEPTION-1]]`をBACKLOG.mdからBACKLOG_DONE.mdへ移動。詳細は
BACKLOG_DONE.md「2026-08-12（完了）」参照）
更新日: 2026-08-12（フェーズ2「過去データ移管」の移行方針を確定・記録。
原則は再取得・再導出、データ提供元が恒久的にAPI提供範囲を制限しており
再取得が技術的に不可能な場合に限り旧保存先からの例外的移行を許容する
方針とした。文書ベース調査では移管の定義・完了判定基準がいずれも
文書上未定義と判明し、続く実データ検証で「移管が必要なのはSEC EDGAR
のみ」という当初仮説を反証（yfinance旧保存先の一部・FRED旧`05_events.
csv`にも数ヶ月〜数十年分の時系列が存在）。common/macro_data/の履歴深度
実測でBAMLH0A0HYM2のみ著しく浅い（785件、2023-08-14〜）ことを発見し、
原因調査の結果FRED側が2026年4月から提供範囲を直近3年に制限したことが
根本原因と判明（取得側のバグではないことをコード読解・違反ログ実測で
確認済み）。全25系列への横展開調査で同種の新規制限に該当するのは
BAMLH0A0HYM2のみと確認。SEC EDGAR（3銘柄サンプル比較、有意差なし）・
yfinance（一部旧保存先が数ヶ月〜32ヶ月分の時系列を保持）・FRED・
取得前提条件（対象外）の現状評価をフェーズ2表の備考欄へ反映。
`[[MACRODATA-BAMLH0A0HYM2-HISTORY-EXCEPTION-1]]`をBACKLOG.mdへ新規
登録（未着手、実装は次段階）。実装（実際のデータ投入等）は行っておらず
方針決定・記録のみ。詳細はBACKLOG_DONE.md`[[PHASE2-MIGRATION-POLICY-
DECIDED-1]]`・BACKLOG.md`[[MACRODATA-BAMLH0A0HYM2-HISTORY-
EXCEPTION-1]]`参照）
更新日: 2026-08-12（`common/macro_data/`の本番消費者2ファイル
（`05_main.py`・`collect_and_send.py`）を`common.macro_data.reader`経由へ
全面切替し**完成**。状態を「構築中」から「完成」に更新（`common/
market_data/`が全消費者切替完了時に「完成」とした前例に倣う）。重複3系列
（`BAMLH0A0HYM2`・`T10Y2Y`・`VIXCLS`）は`reader.get_latest()`への集約で
解消。単一最新値だけでは機能を維持できない5箇所（NFP前月比・VXN
MA50・HYスプレッド90日min/max・DGS3MO前日比・S&P500複数日履歴）は
`reader.get_series()`（期間指定）を使用。切替前後で18項目の値突合を
実施し全項目完全一致（差分0件）を確認。`Fred(`・`fred_latest(`等の
直接呼び出しをgrep最終確認で0件に。リトライ・指数バックオフロジックも
削除。新規テスト計50件を追加・更新、pytest全体771 passed / 2
known-failedで回帰なしを確認。フェーズ1表該当行・冒頭サマリー段落を
更新。詳細はBACKLOG.md`[[MACRODATA-LAYER-CONSTRUCTION-1]]`参照）
更新日: 2026-08-12（`common/macro_data/`の定期取得ワークフロー
`.github/workflows/Macro_Data_Update.yml`（毎日UTC10:00・
workflow_dispatch対応）を新設し稼働開始。既存の`MACRO_PULSE_
Update.yml`（最速`3 13 * * *`＝UTC13:03）・`Market_Pulse_Update.yml`
（`35 21 * * 1-5`）より確実に先行する時刻に設定。GitHub Actions側の
workflow_dispatchをこのセッション環境から直接トリガーする手段（`gh`
CLI・トークン）がなかったため、同一エントリポイントをローカル環境の
実`FRED_API_KEY`で実行し代替検証。25系列中24系列成功・`series/`へ
初回実データ投入（約9.5万レコード）、`FTSD`のみFRED上に系列が実在せず
失敗と判明（`[[MACRODATA-FTSD-SERIES-ID-INVALID-1]]`新規登録）。
`macro_data_violations_log.json`の警告255件はサンプル確認の結果
実在する経済事象由来と判断（データ品質問題なし）。副次発見として
日次cronが毎回全期間履歴を再取得する非効率設計も判明
（`[[MACRODATA-FULL-HISTORY-DAILY-REFETCH-1]]`新規登録）。
`05_main.py`・`collect_and_send.py`は今回も変更していない。フェーズ1表
該当行・冒頭サマリー段落を更新。詳細はBACKLOG.md`[[MACRODATA-LAYER-
CONSTRUCTION-1]]`参照）
更新日: 2026-08-12（`common/macro_data/`（FRED統合層）の`fetcher.py`/
`reader.py`本体を実装。状態を「設計確定（実装未着手）」から「構築中」に
更新。新規モジュール構築のみが今回のスコープであり、`05_main.py`・
`collect_and_send.py`側の本番消費者切替（重複3系列解消含む）・GitHub
Actionsワークフロー新設・過去データ一括投入（フェーズ2）はいずれも
今回変更していない（次段階）。新規テスト`tests/test_macro_data_
fetcher.py`・`tests/test_macro_data_reader.py`（計43件）を追加、
pytest全体で既知失敗2件〈TEST-STALE-IV-1〉以外の回帰なしを確認。
フェーズ1表該当行・冒頭サマリー段落を更新。詳細はBACKLOG.md
`[[MACRODATA-LAYER-CONSTRUCTION-1]]`参照）
更新日: 2026-08-12（`common/macro_data/`（FRED統合層）の実装設計を確定。
状態を「投資調査完了（実装未着手）」から「設計確定（実装未着手）」に
更新。保存形式JSON確定（`common/market_data/`と統一）・
`series_meta.json`新設・`fetcher.py`/`reader.py`のAPI・重複3系列
（`BAMLH0A0HYM2`・`T10Y2Y`・`VIXCLS`）の`reader.py`一本化方針を確定し、
`INPUT_DATA_TOBE.md`/`INPUT_DATA_AS_IS.md`へ反映。`FTSD`を
`INPUT-A-049`として両ファイルへ追加し分類A件数48件→49件・合計
65件→66件に更新。機械的網羅性証明の再実行で`INPUT-A-048`の
`INPUT_DATA_AS_IS.md`側反映漏れ〈2026-07-24時点の既存の乖離〉も発見・
解消し66件・差分0件を確認。「一次データ層の総数」表・フェーズ1表
該当行を更新。`[[MACRODATA-FTSD-MISSING-FROM-INVENTORY-1]]`は本対応で
解消しBACKLOG_DONE.mdへ移動。詳細はBACKLOG.md`[[MACRODATA-LAYER-
CONSTRUCTION-1]]`参照。実装コード変更・データ再生成なし）
更新日: 2026-08-12（`common/market_data/`（yfinance統合層）が診断ツール
2ファイル（`audit.py`・`score_verifier.py`）・周辺ツール2ファイル
（`extract_key_facts.py`・`backfill_tech_pulse.py`）の切替完了により
**全12ファイル（本番消費者8＋診断ツール2＋周辺ツール2）が完了**。状態を
「構築中」から「完成」に更新。続けてフェーズ1の次コンポーネント
`common/macro_data/`（FRED統合層）の新設事前調査（FRED消費者洗い出し、
`MIGRATION_CHECKLIST.md`Step1相当）を実施し、状態を「未着手」から
「投資調査完了（実装未着手）」に更新。フェーズ1表該当2行・冒頭サマリー
段落を更新。詳細はBACKLOG.md`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`・
`[[MACRODATA-LAYER-CONSTRUCTION-1]]`・BACKLOG_DONE.md「2026-08-12
（完了）」参照。実装コード変更なし）
更新日: 2026-08-11（`common/market_data/`本番消費者8ファイル**8/8切替
完了**を反映。3/8時点から追加で`pipeline.py`（.calendar）・`collect.py`
（Discover）・`collect_and_send.py`（Market Pulse）・
`breadth_calculator.py`・`hypecore.py`（daily/attributes/analyst_history
の3層混在、前提作業3件込みで最複雑）が完了し全数切替が完了。フェーズ1表
該当行・冒頭サマリー段落を更新。詳細はBACKLOG.md`[[MARKETDATA-LAYER-
CONSTRUCTION-1]]`・BACKLOG_DONE.md「2026-08-11（完了）」参照。実装
コード変更なし）
更新日: 2026-08-11（`common/market_data/`を「未着手（投資調査・設計確定済み）」
から「構築中」に更新。`fetcher.py`・`reader.py`・Daily/Weekly Update
workflows実装完了、本番消費者8ファイル中3/8〈`beta_fetcher.py`・
`data_fetcher.py`・`valuation_fetcher.py`〉切替完了を反映。フェーズ1表
該当行を更新。詳細はBACKLOG.md`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`・
BACKLOG_DONE.md「2026-08-11（完了）」参照。実装コード変更なし）
更新日: 2026-08-07（`common/market_data/`の状態表記を「未着手」から
「未着手（投資調査・設計確定済み）」に更新。`[[MARKETDATA-LAYER-
CONSTRUCTION-1]]`の3原則照合完了を反映し、フェーズ1表・冒頭サマリー
段落を修正。あわせてフェーズ2表のyfinance既存データ行「実測11
ファイル」を「実測12ファイル」に訂正（`[[MARKETDATA-AS-IS-AUDIT-
PY-OMITTED-1]]`根拠、他ドキュメントには反映済みだったがPROJECT_
STATUS.mdへの反映漏れを本更新で解消）。実装コード変更なし）
更新日: 2026-08-07（フェーズD Step2-2〜2-5実質完了を反映し、
`common/sec_data/`統合の状態を「構築中」→「完成（実質完了）」に更新。
Step2-2（②STONKS SILO）・Step2-3（③TANUKI TAIL）・Step2-4
（④HypeCore）の実装完了、Step2-5（⑤stock.html＋診断・補助スクリプト
7件）は投資調査の結果ほぼ切替対象なしと判明し実質完了。並行して
保留中だった2判断（`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-
MISMATCH-1]]`・`[[STOCKHTML-LAYER3-PUBLISH-PIPELINE-MISSING-1]]`）は
いずれも現状維持・着手見送りで確定し、`normalized/`が`fetcher.py`・
`dcf_validity_checker.py::check_c_data_jump()`・stock.htmlの3系統
向けに恒久的に存続する設計とした。フェーズE（`normalized/`完全廃止）は
この3系統が残る限り着手不可と判定。次の優先タスクを`common/
market_data/`・`common/macro_data/`新設への着手検討に更新。詳細は
BACKLOG.md`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照）

更新日: 2026-08-06（フェーズD Step1〈アクセサのラッパー化〉・Step2-1
〈TANUKI VALUATION本体切替〉完了を反映。事前バグ修正2件
〈`[[LAYER3-CONFIG-RD-TAG-PRIORITY-1]]`・`[[LAYER3-ANNUAL-
MISCLASSIFICATION-BBAI-1]]`〉→`pipeline.py`6箇所切替→100銘柄全数
回帰確認の順で実施。本書下部の残タスク欄を更新。詳細はBACKLOG_DONE.md
「2026-08-06（完了）」参照）

更新日: 2026-08-06（`SECDATA-STORAGE-FRAGMENTATION-1`と`SEC_EDGAR_LAYER_
DESIGN.md`フェーズDが5消費者の移行先（Layer3 vs data/）で1ヶ月弱
食い違ったまま併存していた問題を投資調査で発見・修正。本書下部の
common/sec_data統合フェーズ1備考欄「残タスク」を、`SEC_EDGAR_LAYER_
DESIGN.md`フェーズD（Layer3統合）方向へ統一した。詳細は`BACKLOG.md`
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照）

更新日: 2026-08-05（[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]] Stage 1
完了。`common/sec_data/`一次データ取得層の「フィックス」機構
（`fixed_registry.json`、検証済み銘柄×年度を以後の抽出ロジック変更の
対象外とする仕組み）の運用方針確定・スキーマ設計・実装・検証まで
完了した。taxonomy属性①〜⑧（SPAC上場・決算期変更・M&A直後・非継続
事業・IPO前・業界特有会計慣行・標準タグ外れ・原因不明）非該当26銘柄・
372銘柄×年度エントリを`fixed_by: checkgate_pass`で登録、`parser.py`
（`_apply_fixed_registry_freeze()`、差分適用方式）・`report_
consistency_check.py`（CHECK-31/WARN-31、NG化）を実装。全105銘柄再
パースでフィックス対象含め全出力が無変化であることを確認済み。
機能コミット`7c15b2a75`・BACKLOG更新コミット`ae88715c5`（push済み）。
残タスク: taxonomy属性該当58銘柄のStage 2〜3（段階的フィックス拡大）。
詳細はBACKLOG_DONE.md「2026-08-05（完了）」・BACKLOG.md該当項目参照）

更新日: 2026-08-02（セッション終了処理。common/sec_data/統合フェーズ1の
備考欄に、セッション最終盤で発見した最重要事項を反映: TTM系列生成
パイプライン`layer3_builder.py`が`parser.py`（annual_YYYY.json生成）
とは完全に独立した別実装であり、annual側の修正（`[[PERIOD-LENGTH-
VALIDATION-GAP-1]]`・`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`・
`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`等7件）が構造的に
TTM側へ反映されないという設計上の発見（`[[TTM-DATA-DRIFT-BEHIND-
PIPELINE-1]]`）を登録。影響実測の結果、TANUKI VALUATION・STONKS SILO
への現在進行形の実害はゼロと確定し優先度を高→中に引き下げたが、構造的
脆弱性自体は温存されている旨を申し送り事項として明記。「次セッション
での着手順序」欄を最終整理。詳細はBACKLOG.md/BACKLOG_DONE.md該当項目
参照）

更新日: 2026-08-02（セッション終了処理。common/sec_data/統合フェーズ1の
備考欄を更新。`[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]`が
提起した4種の恒等式違反すべての分類調査が完了し同エントリをクローズ
（TA=TL+SE分は先行実装済み、GP≠Revenue−COGS/OI>GP/NI≠EPS×Sharesの
残る3種も本セッションで分類調査完了）。GOOGL(2012/2013)のGP≠Revenue−
COGSは`[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]`として実装完了（案A
採用、`_apply_fact_overrides()`実行順序修正、機能コミット`ba8628198`・
データコミット`dd6fba1a1`）。COHR(2009-2011)のNI≠EPS×Sharesは
`[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]`として対応方針確定（
`fact_overrides.json`個別上書き、実装は次回）。同調査から派生した
`[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]`（未文書化tie-break欠陥）は
全母集団シミュレーションで広範な設計変更は危険と判明したため不採用とし
`[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]`へガード条件付き介入として
統合。「次セッションでの着手順序」欄を最終整理。詳細はBACKLOG.md/
BACKLOG_DONE.md該当項目参照）

更新日: 2026-08-02（セッション終了処理。common/sec_data/抽出アーキテク
チャの俯瞰的脆弱性分析から`docs/architecture/new_data_platform/
EXTRACTION_DESIGN_PRINCIPLES.md`（新規データ層向け抽出設計原則）を新設。
`[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]`（会計恒等式TA=TL+SE
の横断検証レイヤー）を実装完了し、続くHEI・ONDS型許可リスト拡張
（[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]）と合わせてTA=TL+SE違反156件
中139件（89.1%）を解消。残る17件はCOHR2件
（[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]）・その他15件
（[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]）に分けて継続調査。

更新日: 2026-08-02（セッション終了処理。`[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`
パターンB実装前シミュレーション→`[[RCAT-TTM-SERIES-CONTINUING-
DISCONTINUED-UNCHECKED-1]]`根本原因調査を実施（いずれも読み取り専用の
調査・BACKLOG登録のみ、実装なし）。

**確定した内容**: RCATの本番FCF計算は`reader.py::get_fcf_5yr_avg()`
（年次ファイルベース）ではなく`data_fetcher.py::_select_fcf_source()`が
優先するTTM系列（`common/sec_data/ttm/RCAT_ttm_series.json`）経由である
ことが判明。年次パーサー側の継続/非継続事業分割タグ問題
（`[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]`）を年次パーサー
のみに実装してもRCATのIV・Classificationは変化しない（ΔIV=$0）ため、
`[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`の優先度を「高→低」に訂正。

根本原因調査の結果、より深刻で現在進行形の実害を持つ別バグを発見:
`ttm_calculator.py::calc_ttm_series()`が採用四半期の日付連続性を検証せず
「アンカー日以前の直近4件」を単純採用する設計欠陥（ticker非依存の一般的
欠陥）により、RCATでは2023年7〜10月・10月〜2024年1月の四半期が
`ttm_end=2025-03-31`・`2026-03-31`の両方に重複使用され、現在の
`fcf_5yr_avg`（-40,185,008.5）・`fcf_2yr_avg`（-50,540,837.0）が正しい値
（試算：約-53,985,212・約-78,141,244）より34〜55%過小評価と確定。ただし
IVへの影響は現時点でΔIV=$0（revenue floor＋EPSベース推定オーバーライド
が吸収、将来業績改善時に顕在化しうる潜在リスクの留保付き）。他銘柄
（HON/AVAV/TER）への現時点の実害なしと確認。

根本原因（ticker非依存の一般的欠陥）を`[[TTM-CALC-QUARTER-CONTIGUITY-
UNCHECKED-1]]`として新規登録（優先度：中〜高）。

**次回最優先タスク**: `[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]`
〈優先度：中〜高、calc_ttm_series()の日付連続性チェック欠如。まず105銘柄
全体での該当有無の横断スキャンから着手〉。

詳細はBACKLOG.md/BACKLOG_DONE.md該当項目参照）

更新日: 2026-08-02（セッション終了処理。2026-08-01〜02の2日間にわたり
gross_profit調査を発端に波及した一連のデータ品質是正作業の最終サマリを
反映。

**完了・クローズ項目（全16件）**: `[[PERIOD-LENGTH-VALIDATION-GAP-1]]`・
`[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]`・`[[SPAC-STUB-PERIOD-FIELD-
SPLIT-1]]`・`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`段階1・段階2・`[[LAYER3-
GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]`①・`[[STONKS-SILO-FETCHER-
GROSSPROFIT-BACKFILL-DUP-1]]`・`[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-
KULR-1]]`（`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`へ統合）・
`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`（278件是正実装完了）・
`[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]`（解消・実害なし）・
`[[SPAC-STUB-PERIOD-VERIFICATION-1]]`（解消・11銘柄すべて妥当と確認）・
`[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]`一部（MO/PM/
SCCOをgenuine定義差と確定）・`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`
案b（LRCX(2010)是正実装完了、CRM/JNJ/MRVL/ONDS型は残存）・
`[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]`（案③WARN-28実装完了）・
`[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]`（`[[OPERATING-CASH-FLOW-
CONTINUING-DISCONTINUED-GAP-1]]`へスコープ拡大・統合）。

**次回最優先タスク**: `[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`〈優先度：高、
現在進行形のDCF計算実害。RCATの`get_fcf_5yr_avg()`が実質2021-2023年の
3年平均になっており、真により大きな悪化を示す2024/2025年〈特に-$89.1M〉
が欠落。`[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]`のRCAT分
〈パターンB、継続+非継続の合算〉解決が前提〉。残る25銘柄中24銘柄は該当
年度が現在の直近5年窓の外にあり実害なしと確定済み。

詳細はBACKLOG.md/BACKLOG_DONE.md該当項目参照）

更新日: 2026-08-02（セッション終了処理。2026-08-01〜02セッション全体
〈gross_profit調査発端の一連の作業〉のサマリを反映。

**完了・クローズ項目**: `[[PERIOD-LENGTH-VALIDATION-GAP-1]]`・
`[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]`・`[[SPAC-STUB-PERIOD-
FIELD-SPLIT-1]]`・`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`段階1・段階2
（完了）・`[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]`①・
`[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]`（実害解消済み、
コード整理は将来検討）・`[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]`
（`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`へ統合）・
`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`（貸借対照表恒等式
逆算によるtotal_liabilitiesバックフィルを実装、278件是正・全105銘柄
フローズン入力比較で対象外無変化を確認）・`[[RCAT-TRIPLE-FISCAL-
CHANGE-SUSPECTED-1]]`（解消・実害なし、3段階目の決算期変更は存在せず）・
`[[SPAC-STUB-PERIOD-VERIFICATION-1]]`（解消・11銘柄すべて現状の処理が
妥当と確認）・`[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]`
一部（MO/PM/SCCOの3銘柄をgenuine定義差と確定・クローズ）。

**新規発見・残存タスク（次セッションでの着手順序、優先度順）**:
①`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`〈中〜高、revenue/cost_of_
revenue/gross_profitが異なるaccn・会計年度から独立採用される設計欠陥。
CRM/JNJ/MRVLで確定、残り6銘柄〈AMD/BSY/KO/LRCX/ONDS/RMBS〉は要個別確認〉
②`[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]`〈中、fetcher.pyのrelevant_
formsに10-KT・10-QTが含まれず本人データが採用されない。現在進行形の実害は
解消済みだが将来の再発リスクとして監視対象〉③`[[RCAT-OCF-CONTINUING-
DISCONTINUED-SPLIT-1]]`〈中、RCATのoperating_cash_flow欠落〉
④`[[LITE-COGS-DA-TAG-UNMERGED-1]]`〈低〜中、LITEのCOGS由来償却費タグ
未合算〉⑤`[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]`〈低〉
⑥`[[ELF-ROE10YR-RECALC-PENDING-1]]`〈中、TANUKI VALUATION定期更新で
自然解消見込み〉⑦`[[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-
MISSING-1]]`〈低〜中〉⑧`[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-
DUP-1]]〈低、クローズ済み・コード整理のみ将来検討〉。

詳細はBACKLOG.md/BACKLOG_DONE.md該当項目参照）

更新日: 2026-08-02（セッション後半。`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`
段階2〈formerNames区間一致によるSPAC合併疑いの機械的検知〉が完了し、
同エントリはBACKLOG_DONE.mdへ全文移動（段階1・段階2とも完了）。副産物
として新規登録した`[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]`
〈KULR(2019)単独〉は、根本原因調査（読み取りのみ）で
`XBRL_MAPPING["total_liabilities"]`の2番目のフォールバック候補
`LiabilitiesAndStockholdersEquity`〈定義上`total_assets`と数学的に一致する
誤った代替タグ〉が原因と確定。予備スキャンで105銘柄中278件（銘柄年度、
AMZN・GOOGL・MSFT・NVDA等の大型株を含む）に及ぶ横断的な候補タグ設計欠陥と
判明したため、KULR単独対応は不要と判断してクローズし、規模の大きい横断課題
`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`〈優先度：高、対応方針
未定・実装未着手〉として新規登録・統合した。downstream影響調査により
Net_Debt/Total_Debt算出への直接汚染はないことを確認済み（診断WARN
メッセージでの消費のみ）。詳細はBACKLOG.md/BACKLOG_DONE.md該当項目参照）

更新日: 2026-08-02（2026-08-01〜02セッションで`common/sec_data/`統合
フェーズ1の一次データ抽出品質に関わる残課題6件が解消。①`[[PERIOD-
LENGTH-VALIDATION-GAP-1]]`〈parser.pyのFLOW型フィールド抽出に期間長検証
340-380日を追加、9銘柄のgross_profit等の四半期→年次誤採用を是正〉、
②`[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]`〈era別fiscal_end_month/
anchor対応、ELFの2015-2018年度データを是正〉、③`[[SPAC-STUB-PERIOD-
FIELD-SPLIT-1]]`〈BBAI/RDW/ELF/KULRのSPAC・predecessor/successor期間
混在を個別調査、対応不要と確認〉、④`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`
段階1〈BS instant factの法的実体混在によるcurrent_assets>total_assets
等の数学的矛盾を7銘柄7年度で解消。段階2〈SPAC合併疑いの機械的検知〉は
未着手で残存〉、⑤`[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]`①
〈gross_profitのrevenue-cost_of_revenue逆算フォールバックを本番
annual_YYYY.jsonへ実装、34銘柄342件を書き戻し〉、⑥`[[STONKS-SILO-
FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]`〈⑤の効果でSTONKS SILO側の重複
補完ロジックが実質デッドコード化、クローズ〉が完了。新規発見の残存事項:
`[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]`〈KULR(2019)、同一filing内
でのcandidate tag誤選択、entity混在ではない別原因と確定〉・
`[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]`〈14銘柄49件へ
対象拡大、会計上の定義差または未解消バグの疑い〉・
`[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]`〈RCAT直近10-Kの決算期変更
再発疑い〉・`[[ELF-ROE10YR-RECALC-PENDING-1]]`〈TANUKI VALUATION定期
更新待ち〉。詳細はBACKLOG.md/BACKLOG_DONE.md該当項目参照）

更新日（2026-07-24分、履歴として保持）: 一次データベース設計の投資調査で
判明した3件の実態を反映。①INPUT-A-016〈セグメント別売上・KPI〉を正式
ASC280セグメントから`tail_kpi_map.json`ベースの銘柄固有カスタムKPI
〈フェーズ1統合スコープ外〉に訂正、②Adjusted EPS算出専用の税務・一過性
項目タグ群52種を`INPUT-A-048`として新規追加、③`common/sec_data/data/
{TICKER}/company_facts.json`〈SEC EDGAR company_facts API生レスポンス
全量、既存〉がLayer1（無加工アーカイブ）の要件を既に満たしていることが
判明し、新規構築不要と判明。分類A件数を47件→48件に更新。詳細は
`INPUT_DATA_TOBE.md`該当箇所・BACKLOG.md
`[[SECDATA-COMPANYFACTS-OVERLOOKED-1]]`参照）
位置づけ: 「新一次データベース構築プロジェクト」（2段階プロジェクトの
第1段階＝一次データ層の構築・過去データ移管、第2段階＝導出データ層
〈`FIELD_DEFINITIONS.md`499項目〉の管理方法検討）の進捗を追跡する。
仕様書本体は`docs/architecture/new_data_platform/`を参照。

2026-07-24〜2026-08-07にかけて`common/sec_data/` 統合（フェーズ1の
一部）を実施し、**2026-08-07に実質完了**（`normalized/`は3系統向けの
恒久的な設計上の例外を除き全消費者がLayer3へ切替済み、詳細は下記
表・`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照）。
`common/market_data/`（yfinance統合層）は2026-08-12時点で**完成**
（`fetcher.py`/`reader.py`実装・定期実行ワークフロー2件・本番消費者8＋
診断ツール2＋周辺ツール2の**全12ファイル切替完了**、詳細は下記表・
`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`参照）。続けて`common/macro_data/`
（FRED統合層）も新設事前調査（FRED消費者洗い出し、`MIGRATION_
CHECKLIST.md`Step1相当）・実装設計確定・`fetcher.py`/`reader.py`本体
実装・定期取得ワークフロー`Macro_Data_Update.yml`新設に続けて、本番
消費者2ファイル（`05_main.py`・`collect_and_send.py`）を`reader`経由へ
全面切替し**完成**（重複3系列〈`BAMLH0A0HYM2`・`T10Y2Y`・`VIXCLS`〉
解消・値突合18項目完全一致・grep最終確認で直接呼び出し0件、詳細は
下記表・`[[MACRODATA-LAYER-CONSTRUCTION-1]]`参照）。続けてフェーズ2
（過去データ一括投入）の4データソース（SEC EDGAR・yfinance・FRED・
取得前提条件）全てに投資調査を実施し、2026-08-12に**フェーズ2が実質
完了**（SEC EDGAR・yfinance・取得前提条件はフェーズ2対象外と確定、
FREDは`BAMLH0A0HYM2`1系列のみ例外的移行を実施済み・他23系列は対象外、
詳細は下記フェーズ2表参照）。**次の優先タスクはフェーズ3（導出データ層
の管理方法検討）への着手検討**、または本線外の低優先度課題群
（`[[MACRODATA-FTSD-SERIES-ID-INVALID-1]]`・`[[SECDATA-ENB-
NORMALIZATION-MISSING-1]]`等）の対応要否判断。

## 一次データ層の総数（`INPUT_DATA_TOBE.md`3分類、2026-08-12時点）

| 分類 | 件数 | ID範囲 | フェーズ1・2のスコープ内か |
|---|---|---|---|
| A. 一次データ本体 | 49件 | `INPUT-A-001`〜`049` | **対象**（一次データ層構築の主対象） |
| B. 取得前提条件 | 3件 | `INPUT-B-001`〜`003` | **対象**（SEC EDGAR取得〈`INPUT-B-002`/`003`〉・全体の対象銘柄決定〈`INPUT-B-001`〉の前提として、分類Aの取得と一体で構築する） |
| C. 導出データの入力 | 14件 | `INPUT-C-001`〜`014` | **対象外**（一次データそのものではなく`FIELD_DEFINITIONS.md`導出データ側の入力のため、フェーズ3〈導出データ層の管理方法検討〉で扱う） |
| **合計** | **66件** | — | — |

---

## フェーズ1: 一次データ層の構築（分類A48件＋分類B3件が対象）

| コンポーネント | 状態（未着手/構築中/完成） | 備考 |
|---|---|---|
| `common/sec_data/` 統合（raw/normalized/ttm統合含む、`INPUT-A-001〜018`対応） | 完成（実質完了。着手日2026-07-24、フェーズD実質完了日2026-08-07。`fetcher.py`・`dcf_validity_checker.py::check_c_data_jump()`・stock.htmlの3系統向けに`normalized/`が恒久的に存続する設計上の例外あり、詳細は下記備考） | `INPUT_DATA_TOBE.md` 2-A参照。統合スコープに`raw/`・`normalized/`・`ttm/`の3系統を含む旨を明記済み。`SEC_EDGAR_LAYER_DESIGN.md`のフェーズA〜C（Layer3スキーマ構築・`layer3_builder.py`実装・`ttm_calculator.py`snake_case統一）が実装済み。2026-07-29、フェーズC移行時の消費者横展開漏れ（`data_fetcher.py`・`audit.py`が旧PascalCaseキー参照のまま取り残されRICEスコア全銘柄停止）を`[[TTM-PASCALCASE-KEY-STALE-1]]`として修正完了（コミット`a7b840c32fde3b6619707f7a7c588baeaed12fd1`、`BACKLOG_DONE.md`参照）。**2026-08-01〜02、一次データ抽出品質の残課題6件が完了**（`[[PERIOD-LENGTH-VALIDATION-GAP-1]]`・`[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]`・`[[SPAC-STUB-PERIOD-FIELD-SPLIT-1]]`・`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`段階1・`[[LAYER3-GROSSPROFIT-BACKFILL-PROD-UNREACHED-1]]`①・`[[STONKS-SILO-FETCHER-GROSSPROFIT-BACKFILL-DUP-1]]`、詳細はBACKLOG_DONE.md「2026-08-01/02（完了）」参照）。**セッション後半、`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`段階2〈formerNames区間一致によるSPAC合併疑いの機械的検知〉も完了**し同エントリは段階1・段階2とも完了としてBACKLOG_DONE.mdへ全文移動済み。副産物`[[BS-ENTITY-MIXING-UNEXPLAINED-ONDS-KULR-1]]`〈KULR(2019)個別〉は根本原因調査でXBRL_MAPPING候補タグ設計欠陥と確定・105銘柄中278件へ及ぶ横断課題と判明したためクローズし`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`へ統合。**同エントリは実装完了**（貸借対照表恒等式逆算〈total_assets−stockholders_equity〉によるtotal_liabilitiesバックフィルを実装、278件全件で完全一致を確認、全105銘柄フローズン入力比較で対象外無変化を確認。BACKLOG_DONE.mdへ移動済み）。**`[[RCAT-TRIPLE-FISCAL-CHANGE-SUSPECTED-1]]`は解消**（3段階目の決算期変更は存在せず、実害なしと確認）。**`[[SPAC-STUB-PERIOD-VERIFICATION-1]]`は解消**（11銘柄すべて現状の処理が妥当と確認）。**`[[GROSSPROFIT-COGS-ANNUAL-DEFINITION-GAP-MO-PM-SCCO-1]]`はMO/PM/SCCOの3銘柄をgenuine定義差と確定しクローズ**（残り11銘柄は`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`・`[[LITE-COGS-DA-TAG-UNMERGED-1]]`へ分離登録）。**`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`は案b（同一accn＋期間一致優先）を実装完了**（LRCX(2010)のcost_of_revenueを是正、全105銘柄フローズン入力比較で対象外無変化を確認。CRM(2013)・JNJ(2017)・MRVL(2017)・ONDS(2017)は案b単独では未解決のまま残存、案a・案cはゲート条件込みの再設計が必要）。**`[[FETCHER-10KT-10QT-FORM-EXCLUSION-1]]`は案③（`report_consistency_check.py`へのWARN-28追加）を実装完了**しBACKLOG_DONE.mdへ移動（案①のrelevant_forms修正はコスト過大と判明し見送り確定）。**`[[RCAT-OCF-CONTINUING-DISCONTINUED-SPLIT-1]]`は根本原因調査の結果、105銘柄中25銘柄へ及ぶ横断課題と判明したためクローズし`[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]`へ統合**（実害確認調査で25銘柄中24銘柄は現在の直近5年窓の外にあり実害なしと確定、優先度を高→中に訂正）。**RCAT単独については`[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`として新規登録**（優先度：高、`get_fcf_5yr_avg()`が実質3年平均になっておりDCFのFCFベース値計算に現在進行形の実害）。**2026-08-02後半、`[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`パターンB実装前シミュレーションを実施した結果、RCATの本番FCF計算はTTM系列（`common/sec_data/ttm/RCAT_ttm_series.json`）経由でありreader.py::get_fcf_5yr_avg()（年次ファイルベース）は使われていないと判明**（年次パーサー側パターンB実装ではΔIV=$0、優先度を高→低に訂正）。**続く`[[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]`根本原因調査で、当初懸念とは異なりticker非依存の一般的欠陥（`ttm_calculator.py::calc_ttm_series()`が採用四半期の日付連続性を検証しない）を発見。RCATでは2023年7〜10月・10月〜2024年1月の四半期がttm_end=2025-03-31・2026-03-31の両方に重複使用され、fcf_5yr_avg・fcf_2yr_avgが正しい値より34〜55%過小評価と確定したが、IVへの影響は現時点でΔIV=$0（revenue floor＋EPSベース推定オーバーライドが吸収、将来業績改善時に顕在化しうる潜在リスクの留保付き）。根本原因を`[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]`として新規登録（優先度：中〜高）。**2026-08-02セッション後半、common/sec_data/抽出アーキテクチャの俯瞰的
脆弱性分析を実施し、本セッションで発見した5バグ（[[PERIOD-LENGTH-
VALIDATION-GAP-1]]・[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]・
[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]・[[SPAC-SHELL-BS-ENTITY-
MIXING-1]]・[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]）が共通の設計的
欠陥に帰着すると判明**。この教訓を新規データ層向けに一般化した
`docs/architecture/new_data_platform/EXTRACTION_DESIGN_PRINCIPLES.md`
（`common/market_data/`・`common/macro_data/`着手前に確認すべき3原則・
チェックリスト、`MIGRATION_CHECKLIST.md`と同型の独立文書）を新設した。
**`[[CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1]]`（会計恒等式
Total_Assets=Total_Liabilities+Stockholders_Equityの横断検証レイヤー）
を実装完了**（機能コミット`bd91000f0`）。OR条件フォールバック方式
（①本体一致→②不一致時のみNCI・一時的持分の許可リストを加算した拡張形）
で実装し、全105銘柄検証でTA=TL+SE違反156件中133件を解消。続けて
[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]のHEI・ONDS型（許可リスト拡張、
機能コミット`a910afef2`）を実装し**156件中139件（89.1%）が解消**。
残る17件のうちCOHR2件は[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]
（CHECK29のown-accn限定照合という設計方針の緩和検討）へ切り出し、
残り15件（PLTR/CART/CRWV/BKNG/V/CRM/CELH/ASTS/VRT/RDW）は個別調査未着手。
**2026-08-02セッション後半（続き）、`[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]`が提起した4種のPL/BS恒等式違反のうち残る3種（GP≠Revenue−COGS・OI>GP・NI≠EPS×Shares）の分類調査が完了**（TA=TL+SE分は上記の通り実装済み）。GOOGL(2012/2013)のGP≠Revenue−COGSは`fact_overrides.json`によるrevenue手動補正が`_backfill_gross_profit_from_revenue_cogs()`より後段で適用されるシーケンシングバグと確定・**`[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]`として実装完了**（案A採用、`_apply_fact_overrides()`を全逆算バックフィルより前に移動、機能コミット`ba8628198`・データコミット`dd6fba1a1`、GOOGL(2012/2013)のgross_profitを是正、105銘柄フローズン入力比較で対象外無変化を確認）。LMT(18/19年度)のOI>GPは①genuine（設計スコープ外）と確定・対応不要。COHR(2009-2011)のNI≠EPS×SharesはCOHR自身のFY2011 10-Kのshares_diluted/basic単位スケール申告誤り（1/1000）と確定し**`[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]`として新規登録・対応方針確定**（`fact_overrides.json`個別上書き、値も確定済み、実装は次回）。同エントリ調査から派生した`[[FIFO-TIEBREAK-OLDEST-FILING-WINS-1]]`（本人データ不在時の未文書化tie-break欠陥）は全母集団シミュレーションの結果、広範な設計変更は危険（31銘柄・124件変化、確実な改善はCOHRの2件のみ）と判明したため不採用とし、**ガード条件付き介入として`[[XBRL-UNIT-SCALE-MISMATCH-DETECTION-1]]`へ統合・実装方式確定**（同符号かつ比が10のべき乗値の場合のみ新filing優先へ切り替え）。`[[ACCOUNTING-IDENTITY-VALIDATION-LAYER-MISSING-1]]`本体は4種すべて分類調査完了としてBACKLOG_DONE.mdへ移動。

**2026-08-02セッション最終盤、`[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]`実装完了に伴う検証過程で、common/sec_data/統合フェーズ1の設計上の重大な発見があった**: TTM系列（`common/sec_data/ttm/`）を生成する`layer3_builder.py`（＋`quarterly.py`・`fact_selection.py`・`q4_implied.py`）は、annual_YYYY.jsonを生成する`parser.py`とは**完全に独立した別実装のパイプライン**であり、`parser.py`のクラス・関数を一切importせず`fact_overrides.json`も読み込まず、`_resolve_bs_entity_mixing()`等の主要ロジックも実装されていないことを確認した。結果、本セッションのannual側修正の大部分
（`[[PERIOD-LENGTH-VALIDATION-GAP-1]]`・`[[SPAC-SHELL-BS-ENTITY-MIXING-1]]`・`[[TOTAL-LIABILITIES-FALLBACK-TAG-DESIGN-FLAW-1]]`・`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`・`[[GOOGL-FACT-OVERRIDE-SEQUENCING-BUG-1]]`・`[[COHR-SHARES-DILUTED-UNIT-SCALE-BUG-1]]`・`[[ELF-FISCAL-END-MONTH-MISDETECTION-1]]`）は、`.github/workflows/SEC_Data_Update.yml`（毎週日曜自動実行、正常稼働中と確認済み）が何度実行されてもTTM系列には反映されないという構造的問題であると判明し、`[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`として新規登録した（唯一の例外は`[[TTM-CALC-QUARTER-CONTIGUITY-UNCHECKED-1]]`自体、`ttm_calculator.py`への直接実装のため自動反映される）。続く影響実測調査で、TANUKI VALUATION・STONKS SILOいずれも上記7件への現在進行形の実害はゼロと確定した（BS項目・shares系はTTM出力＝`FLOW_FIELDS`17種に構造的に含まれず消費経路も`annual_*.json`を直接参照、その他は対象年度が現在のTTM anchor範囲外、STONKS SILOはTTM/layer3を一切参照しない独立パイプラインと確認）ため優先度を高→中に引き下げたが、**2つの独立パイプラインが同期しない構造的脆弱性自体は温存されている**ため、将来の新規annual側修正では都度TTM側への影響確認が必要である旨を申し送る。

残課題（優先度順、2026-08-02セッション終了時点）: `[[TTM-DATA-DRIFT-BEHIND-PIPELINE-1]]`〈中、構造的脆弱性は残存・既知7件への実害はゼロ確定〉・`[[CHECK29-COHR-CROSS-ACCN-TEMPORARY-EQUITY-1]]`〈中〉・`[[CHECK29-UNRESOLVED-23-MIXED-CAUSES-1]]`〈中、残り15件〉・`[[RCAT-TTM-SERIES-CONTINUING-DISCONTINUED-UNCHECKED-1]]`〈中〉・`[[OPERATING-CASH-FLOW-CONTINUING-DISCONTINUED-GAP-1]]`〈中〉・`[[PL-FIELD-CROSS-ACCN-PERIOD-MISMATCH-1]]`残存分〈中〜高〉・`[[LITE-COGS-DA-TAG-UNMERGED-1]]`〈低〜中〉・`[[STONKS-SILO-FP-LABEL-PERIOD-VALIDATION-1]]`〈低〜中〉・`[[RCAT-FCF-5YR-AVG-ACTUAL-3YR-1]]`〈低、副次的解消見込み〉・`[[HON-GROSSPROFIT-2009-RESIDUAL-DISCREPANCY-1]]`〈低〉・`[[ELF-ROE10YR-RECALC-PENDING-1]]`〈中、定期更新で自然解消見込み〉・`[[REPORT-CONSISTENCY-GROSSPROFIT-COGS-CHECK-MISSING-1]]`〈低〜中〉等、`BACKLOG.md`該当項目を参照。**2026-08-05、`[[SEC-DATA-REDESIGN-OPERATIONAL-POLICY-1]]` Stage 1完了**（`fixed_registry.json`フィックス機構の運用方針確定・スキーマ設計・実装・検証。taxonomy属性①〜⑧非該当26銘柄・372銘柄×年度エントリを`fixed_by: checkgate_pass`で登録、`parser.py`/`report_consistency_check.py`〈CHECK-31/WARN-31〉実装、全105銘柄再パースで無変化を確認。詳細はBACKLOG_DONE.md「2026-08-05（完了）」参照）。**Stage 2完了**（taxonomy属性該当58銘柄のうち、過去の個別バグ調査・SEC EDGAR一次情報照合で正しさが確定済みの12銘柄・17銘柄×年度エントリ〈HEI(2020)/LRCX(2012)/TSLA(2018)/XOM(2023)/AVGO(2016,2017)/RCAT(2024)/ELF(2015,2016)/FICO(2019,2020)/CPRT(2019,2020)/LITE(2019)/GOOGL(2012,2013)/SPIR(2025)〉を`fixed_by: manual_verification`で登録。候補のうちVRT(2016)/net_income・SPIR(2020)/long_term_debtは登録前検証でannual_{year}.jsonに対象フィールドが実在しない〈後続の別修正でNone化済み〉ことが判明し登録対象外とした。全105銘柄フローズン再パースで無変化、CHECK-31/WARN-31の発火・復元を実測確認、pytest 497 passed/2 known failed（既知）を確認。**Stage 3準備調査完了**（RDW(2020)残差未解消・PM対象年度2016-2017への訂正・SCCO(2010-2019)確認・MRVL(2019)意図せぬ解消発見・AVGO(2015)データ薄さ発見・LLY対象年度2007-2025への訂正・BBAI/RKLB/SOFI/VRT/ONDSの凍結可能フィールドなしを確認。BACKLOG_DONE.md「2026-08-05（完了）」内の各エントリ訂正・BACKLOG.md新規エントリ2件`[[AVGO-2015-DATA-THIN-1]]`/`[[SPAC-SHELL-MAINTAINED-FIELDS-FREEZE-CONSIDERATION-1]]`を参照）。**Stage 3a完了**（MO(2016-2025)/PM(2016-2017)のgross_profit・LLY(2007-2025)のcapital_expenditure/free_cash_flow/fcf_method/finance_lease_payments_appliedの計31銘柄×年度エントリを`fixed_by: manual_verification`で登録。全105銘柄フローズン再パースで無変化、CHECK-31/WARN-31の発火・復元を実測確認、pytest 497 passed/2 known failed（既知）を確認）。**RDW(2020)/ASTS(2020) BS恒等式修正完了**（`_BS_IDENTITY_FALLBACK_ONLY_TAGS`拡張・`_BS_IDENTITY_ALLOWLIST`拡張、コミット`1db003c0d`・`9618b6754`。全母集団シミュレーションでタグの測定基準に応じ設計判断を使い分け）。**Stage 3b完了**（SCCO(2010-2019)のgross_profit・RDW(2020)/ASTS(2020)のtotal_assets/total_liabilities/stockholders_equityの計3銘柄・12銘柄×年度エントリを`fixed_by: manual_verification`で登録。全105銘柄フローズン再パースで無変化、CHECK-31/WARN-31の発火・復元を実測確認、pytest 497 passed/2 known failed（既知）を確認）。**`[[AVGO-2015-DATA-THIN-1]]`原因調査完了**（原因確定・`[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]`へ統合、AVGO旧CIK登録が無関係な買収先企業Broadcom Corpを指している疑いが判明・実害ゼロ確認済み・着手条件成立まで保留）。**新DB構築プロジェクト フェーズ1 Step1（SEC EDGAR統合、`[[SECDATA-STORAGE-FRAGMENTATION-1]]`）着手・raw/削除完了**（6ファイル系統・EPS Analyzer/TANUKI TAIL独自アクセス経路の全消費者を実ファイルで洗い出し、実消費者ゼロと確認した`raw/`〈`quarterly.py`書込処理・既存105ファイル約16MB・`SEC_Data_Update.yml`該当行〉を削除。全105銘柄フローズン検証でnormalized/への影響ゼロ、NG=0・WARN不変、pytest 497 passed/2 known failed確認）。**`data/quarterly_{FYQ}.json` pl/cf/shares区分のYTD→単一四半期(SA)修正完了**（2026-08-05。normalized/→data/統合の事前調査で、`quarterly_*.json`のpl/cf/shares区分が従来XBRL申告のYTD累積値をそのまま保存しており〈約65〜66%のエントリが該当〉、`INPUT_DATA_TOBE.md`が想定する「正規化済み」を実データで満たしていないことが判明。`quarterly.py::_classify_period()`・`normalizer.py::_ytd_to_quarterly()`〈normalized/側で実績のあるロジック〉を再利用する統一アルゴリズム〈SA〈単一四半期〉候補優先、なければYTD差分計算にフォールバック、加重平均フィールド〈shares_diluted等〉は差分計算対象外〉を`parser.py::parse_company_facts()`の四半期抽出ループに実装。メモリ上シミュレーションと実書き込み結果が完全一致することを確認した上で全105銘柄を実再パース、annual側は1,441ファイル横断比較で差分0件、report_consistency_check.py NG=0・WARN=78件〈不変〉、pytest 497 passed/2 known failed確認。詳細はBACKLOG_DONE.md参照）。**フェーズD Step1（アクセサのラッパー化）・Step2-1（TANUKI VALUATION本体切替）完了**（2026-08-06。`layer3_builder.py::get_quarterly_series()`/`get_latest_quarterly()`新設に続き、`pipeline.py`6箇所〈希薄化率・TTM信頼性判定・LTDebtフォールバック・`_estimate_ttm_operating_income()`・`_calc_moat_inputs()`〉を`get_field_entries()`経由に切替。事前バグ修正2件〈`[[LAYER3-CONFIG-RD-TAG-PRIORITY-1]]`・`[[LAYER3-ANNUAL-MISCLASSIFICATION-BBAI-1]]`〉・新設`get_long_term_debt_latest()`（Layer3優先方式）を含む。100銘柄全数回帰確認、pytest 505 passed/2 known failed（既知）、report_consistency_check.py NG=0・WARN=78件（既存と不変）。詳細はBACKLOG_DONE.md「2026-08-06（完了）」`[[SEC-EDGAR-LAYER-DESIGN-PHASE-D-STEP1]]`・`[[SEC-EDGAR-LAYER-DESIGN-PHASE-D-STEP2-1]]`参照）。**フェーズD Step2-2〜2-5、実質完了**（2026-08-07）。Step2-2
（②STONKS SILO`financial_trend_calculator.py`のみ）・Step2-3
（③TANUKI TAIL`quarterly_review_generator.py`・`tail_dcf_bridge.py`）・
Step2-4（④HypeCore`hypecore.py`）を実装完了（各回とも全数比較で
差分ゼロまたは既知パターンのみと確認、詳細はBACKLOG_DONE.md
`[[SEC-EDGAR-LAYER-DESIGN-PHASE-D-STEP2-2]]`〜`[[SEC-EDGAR-LAYER-
DESIGN-PHASE-D-STEP2-4]]`参照）。Step2-5（⑤stock.htmlフロントエンド
＋診断・補助スクリプト7件）は投資調査の結果、Layer3切替の実質対象が
`dcf_validity_checker.py::check_c_data_jump()`のみと判明し実装不要
（実質完了扱い）。並行して保留中だった2判断が確定：
`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`（STONKS SILO
`fetcher.py`・`dcf_validity_checker.py::check_c_data_jump()`の年次
データ選択思想の不一致）は案2（Layer3切替を見送り現状維持）を採用、
`[[STOCKHTML-LAYER3-PUBLISH-PIPELINE-MISSING-1]]`（stock.htmlは
Layer3公開パイプライン未整備のため切替不可）も着手見送りで確定。
**フェーズE（`normalized/`完全廃止）は上記2系統＋stock.htmlが恒久的
例外として残るため着手不可**と判定（詳細はBACKLOG.md
`[[SECDATA-STORAGE-FRAGMENTATION-1]]`参照）。
**次の優先タスク**: `common/sec_data/`統合が実質完了したため、
新DB構築プロジェクト フェーズ1の次コンポーネント（`common/
market_data/`・`common/macro_data/`新設）への着手を検討する
（着手前に`EXTRACTION_DESIGN_PRINCIPLES.md`の3原則を確認、下記
参照）。本線外の残タスク（MRVL/AVGO/DELL旧CIK分の年度×フィールド
単位の個別確認・BBAI/RKLB/SOFI/VRT/ONDSの維持フィールド凍結検討・
`[[AVGO-CIK-HISTORY-WRONG-LEGACY-CIK-1]]`対応）は優先度中〜低のまま
BACKLOG.mdに残置 |
| `common/market_data/` 新設（yfinance統合層、`INPUT-A-019〜023`対応） | **完成**（`fetcher.py`・`reader.py`・Daily/Weekly Update workflows完成、本番消費者8＋診断ツール2＋周辺ツール2の**全12ファイル切替完了**、2026-08-12。**2026-08-13追記**: 未追跡だった`collect_and_send.py::collect_asset_flow()`のSHV等6資産切替も完了、`common/market_data/`本線タスクは完全に完了） | `INPUT_DATA_TOBE.md` 2-B参照。日次/週次属性/イベント履歴の3層分離設計。`fetcher.py`（`fetch_daily_prices`/`fetch_weekly_attributes`/`fetch_analyst_events`/`backfill_daily_prices`、`start=`パラメータ対応済み）・`reader.py`（`get_earnings_history`/`get_recommendations_history`/`get_price_on_or_after`/`get_price_series_as_of`含む12種の読み取りAPI）を実装、`Market_Data_Daily_Update.yml`/`Market_Data_Weekly_Update.yml`をworkflow_dispatchで実行確認済み。本番消費者8ファイル（`beta_fetcher.py`・`data_fetcher.py`〈TANUKI VALUATION本体、DCF計算直結〉・`valuation_fetcher.py`〈STONKS SILO〉・`pipeline.py`〈`.calendar`〉・`collect.py`〈Discover〉・`collect_and_send.py`〈Market Pulse〉・`breadth_calculator.py`・`hypecore.py`〈daily/attributes/analyst_historyの3層混在、前提作業3件込みで最複雑〉）・診断ツール2ファイル（`audit.py`・`score_verifier.py`）・周辺ツール2ファイル（`extract_key_facts.py`・`backfill_tech_pulse.py`）が全て完了、実データ全数比較で回帰なしを確認。2026-08-13、`collect_and_send.py::collect_asset_flow()`が未追跡のまま`yfinance`直接呼び出しを残していたことが判明し（`[[MARKETDATA-COLLECT-ASSET-FLOW-UNTRACKED-1]]`）、SHV等6資産を`reader`経由へ切替・全数一致・overall_score不変を確認して解消（BACKLOG_DONE.md参照）。詳細は`[[MARKETDATA-LAYER-CONSTRUCTION-1]]`・BACKLOG_DONE.md「2026-08-12（完了）」「2026-08-13（完了）」参照 |
| `common/macro_data/` 新設（FRED統合層、`INPUT-A-024〜047`・`049`対応） | **完成**（`fetcher.py`/`reader.py`実装・定期取得ワークフロー・本番消費者2ファイル全数切替が完了、2026-08-12。**2026-08-13追記**: 未追跡だった`backfill_tech_pulse.py`のVXNCLS切替も完了、`common/macro_data/`本線タスクは完全に完了） | `INPUT_DATA_TOBE.md` 2-C参照。系列単位の時系列ストア設計。**実装サマリー**: `fetcher.py::fetch_series/update_series/fetch_all_series`（fredapiクライアントをモジュールレベルで1つだけ生成、リトライ3回＋指数バックオフ、保存前検証2項目＋`macro_data_violations_log.json`）・`reader.py::get_latest/get_series/get_value_as_of`・`series_meta.json`（25系列）・`.github/workflows/Macro_Data_Update.yml`（毎日UTC10:00・workflow_dispatch対応）を実装。**本番消費者2ファイル（`05_main.py`・`collect_and_send.py`）を`reader`経由へ全面切替**（`Fred(`/`fred_latest(`等の直接呼び出しをgrep最終確認で0件に、リトライ・指数バックオフも削除）。重複3系列（`BAMLH0A0HYM2`・`T10Y2Y`・`VIXCLS`）は`reader.get_latest()`への集約で解消。単一最新値だけでは機能を維持できない5箇所（NFP前月比・VXN MA50・HYスプレッド90日min/max・DGS3MO前日比・S&P500複数日履歴）は`reader.get_series()`（期間指定）を使用。切替前後で18項目の値突合を実施し全項目完全一致（差分0件）。`FTSD`はFRED上に系列が実在せず取得失敗（`[[MACRODATA-FTSD-SERIES-ID-INVALID-1]]`、旧実装でも同様の失敗だったため回帰ではない）。新規テスト計50件（`tests/test_macro_data_fetcher.py`・`tests/test_macro_data_reader.py`・更新済み`tests/test_macro_pulse_logic.py`）、pytest全体771 passed / 2 known-failedで回帰なしを確認。副次発見: 日次cronが全期間履歴を再取得する非効率設計（`[[MACRODATA-FULL-HISTORY-DAILY-REFETCH-1]]`、対応未定）。過去データ一括投入（フェーズ2）は別段階。2026-08-13、`backfill_tech_pulse.py`が未追跡のまま`VXNCLS`をFRED直接呼び出ししていたことが判明し（`[[MACRODATA-BACKFILL-TECH-PULSE-VXNCLS-UNTRACKED-1]]`）、`reader`経由へ切替・回帰なしを確認して解消。同時に重複計算パターン調査で`[[FRED-HYSPREAD-TRIPLE-FETCH-1]]`（HYスプレッド3重取得）も実装は既に別プロジェクトで解消済みと判明しクローズ（BACKLOG_DONE.md参照）。詳細は`[[MACRODATA-LAYER-CONSTRUCTION-1]]`・BACKLOG_DONE.md「2026-08-12（完了）」「2026-08-13（完了）」参照 |
| 取得前提条件の一元管理（`INPUT-B-001〜003`） | 未着手 | `INPUT_DATA_TOBE.md`分類B参照。監視銘柄マスタ・CIKマッピングの管理方法は分類Aの取得と一体で設計する |
| provenanceメタデータ標準化 | 未着手 | `INPUT_DATA_TOBE.md` 2-D参照（`as_of`/`fetched_at`/`source`/`source_detail`/`fallback_used`） |
| fetcher/reader分離アクセス制御 | 未着手 | `INPUT_DATA_TOBE.md` 3-B参照 |

## フェーズ2: 過去データ移管（分類A48件＋分類B3件が対象、**2026-08-12実質完了**）

**フェーズ2は4データソース全てに結論が確定し実質完了した**（SEC EDGAR・
yfinance・取得前提条件はフェーズ2対象外と確定、FREDは`BAMLH0A0HYM2`
1系列のみ例外的移行を実施済み・他23系列は対象外）。詳細は下記表・
BACKLOG_DONE.md該当項目参照。

| データソース | 状態 | 対象範囲 |
|---|---|---|
| SEC EDGAR既存データ（`INPUT-A-001〜018`） | **対象外と確定** | `INPUT_DATA_AS_IS.md` 1-A・2-A参照（実測7経路）。**現状評価（2026-08-12投資調査、全105銘柄精査完了）**: **フェーズ2対象外と確定**（全105銘柄精査完了、詳細は`[[PHASE2-SECDATA-FULL-DEPTH-VERIFICATION-1]]`参照）。`company_facts.json`と`annual_*.json`の履歴深度を全105銘柄で機械的に突合した結果、104銘柄で有意な差は確認できず（-1〜+1年のノイズ帯に収束）、`common/sec_data/`のfetcherは既にSEC EDGAR APIから取得可能な範囲の履歴を再取得できていると判断。ただしENBの正規化データ欠落を別問題として発見、`[[SECDATA-ENB-NORMALIZATION-MISSING-1]]`参照 |
| yfinance既存データ（`INPUT-A-019〜023`） | **対象外と確定** | `INPUT_DATA_AS_IS.md` 1-B・2-B参照（実測12ファイル。`common/sec_data/audit.py`見落としを2026-08-07訂正、`[[MARKETDATA-AS-IS-AUDIT-PY-OMITTED-1]]`参照）。**現状評価（2026-08-12投資調査完了）**: **フェーズ2対象外と確定（移行作業不要）**。旧保存先（hypecore・`market_data.json`・`breadth_data.json`）の派生指標の元となる生データ（価格・出来高）は、`common/market_data/daily/`へ既に2021-01-04〜の深さで保存済みであり、必要な期間（hypecoreは2021年〜、`market_data.json`/`breadth_data.json`は2026年4月〜）を十分にカバーしていることを確認。派生指標は既存データから再計算可能なため移行不要と判断。詳細は`[[PHASE2-YFINANCE-REFETCH-DESIGN-1]]`参照 |
| FRED既存データ（`INPUT-A-024〜047`） | **`BAMLH0A0HYM2`のみ例外的移行済み、他23系列は対象外** | `INPUT_DATA_AS_IS.md` 1-C・2-C参照（実測2サブシステム）。**現状評価（2026-08-12投資調査、`BAMLH0A0HYM2`分は同日実施済み）**: 全24系列を調査した結果、`BAMLH0A0HYM2`のみが2026年4月からのFRED側新規提供制限（直近3年のみ）に該当し、再取得不可能と確認。下記「移行方針」の「例外」規定を適用し、`common/macro_data/migrate_bamlh0a0hym2_history.py`を実装・実行、旧`05_events.csv`（1996-12-31〜2023-08-11分、6,947件）からの一度限りの移行を**実施済み**（`2023-08-14`以降の既存785件は無変化を確認、移行後合計7,732件。詳細は`[[MACRODATA-BAMLH0A0HYM2-HISTORY-EXCEPTION-1]]`参照）。他23系列は初回投入時点で既にFRED公式の全期間履歴を取得済みのため追加の再取得作業は不要と確認済み |
| 取得前提条件（`INPUT-B-001〜003`） | **対象外と確定** | `INPUT_DATA_AS_IS.md` 1-D・1-E参照（`monitor_tickers.yaml`・`cik_lookup.csv`／`cik_lookup_result.json`はいずれも現状`config/`配下に存在確認済み）。**現状評価（2026-08-12投資調査）**: 対象外と判断（ファイルサイズが小さく、移管・再取得いずれも不要） |

**移行方針（2026-08-12確定）**:
- **原則**: 過去データは「再取得」（取得元APIから履歴込みで取得し直す）
  または「再導出」（既存の一次データから計算し直す）を基本とする。
  旧保存先のファイルをそのままコピーする形の「移管」は原則行わない
- **例外**: データ提供元が恒久的にAPI経由の提供範囲を制限しており、
  再取得が技術的に不可能な場合に限り、削除予定の旧保存先データから
  一度限りの例外的移行を行う。この場合、移行したレコードには
  provenanceの`source_detail`に例外的移行である旨を明記し、ライブ
  取得分と区別できるようにする（適用例: `[[MACRODATA-BAMLH0A0HYM2-
  HISTORY-EXCEPTION-1]]`）
- **前提**: 旧保存先データは、フェーズ2完了後に不要となったものから
  順次削除する方針のため、削除前にこの判断を完了させる必要がある

詳細な調査経緯（文書ベース調査での仮説提示、実データ検証による反証、
FRED全25系列の`observation_start`横断調査等）はBACKLOG_DONE.md
`[[PHASE2-MIGRATION-POLICY-DECIDED-1]]`参照。`BAMLH0A0HYM2`の例外的
移行は実装・実行済み（詳細はBACKLOG_DONE.md`[[MACRODATA-BAMLH0A0HYM2-
HISTORY-EXCEPTION-1]]`参照）。SEC EDGAR・yfinance分の結論確定は
それぞれBACKLOG_DONE.md`[[PHASE2-SECDATA-FULL-DEPTH-VERIFICATION-1]]`・
`[[PHASE2-YFINANCE-REFETCH-DESIGN-1]]`参照（いずれも完了、フェーズ2
対象外と確定）。

**分類Cはフェーズ1・2の対象外**: `config/segment_config.json`等14件
（`INPUT-C-001〜014`）は一次データそのものではなく`FIELD_DEFINITIONS.md`
導出データ側（392件）が消費する入力であるため、一次データ層の構築・
移管スコープには含めない。Portfolio二重保持（`INPUT-C-008`）・
`config/`外配置（`INPUT-C-009`/`010`）等の是正要否は、フェーズ3
（導出データ層の管理方法検討）で扱う。

## フェーズ3: 導出データ層の管理方法検討（分類C14件を含む、**2026-08-12着手・2026-08-15完了**）

| 項目 | 状態 |
|---|---|
| `FIELD_DEFINITIONS.md` 499項目の新DB参照への切替方針 | **調査完了（2026-08-15）**。499項目中、一次データ29件をyfinance/FRED/SEC EDGAR/システム内部に分類した結果、yfinance/FRED由来18件（AS-IS-032・190・192・194・197・199・200・210・211・212・262・312・320・321・322・325・352・362）は**全件`common/market_data/`・`common/macro_data/`への切替が実コードで確認済み**（`data_fetcher.py`・`05_main.py`・`collect.py`・`collect_and_send.py`・`breadth_calculator.py`いずれも直接呼び出し0件）。`FIELD_DEFINITIONS.md`側の「データ取得元」列記載（2026-07-22時点のまま）が現状と乖離していたため、該当18件に切替済み注記を追記した。**SEC EDGAR由来4件（AS-IS-129・266・273・395）は全件検証完了（2026-08-15）**。いずれも意図的にLayer3化対象外と確定済みで、記載も現状と一致（AS-IS-129のみ、フェーズD対象外である旨の軽量注記を追加。AS-IS-129はSTONKS SILOの`fetcher.py`選択思想の違いにより`[[LAYER3-FETCHER-SELECTION-PHILOSOPHY-MISMATCH-1]]`で現状維持確定、AS-IS-266・273はEPS Analyzerの独立ライブ取得設計によりフェーズD対象外、AS-IS-395はTANUKI TAILの`sec_ctrl_fetcher.py`〈リアルタイム監視専用、フェーズD対象の`quarterly_review_generator.py`等とは別ファイル〉）。残り477件は新DB化対象外（システム内部・手動入力・導出データの非カタログ入力等） |
| 分類C14件（`INPUT-C-001〜014`）の管理方法検討（`config/`外配置2件の是正、Portfolio二重保持の是正等） | **完了（2026-08-15）**。**対応済み5件**: `[[TAILKPI-CONFIG-LOCATION-1]]`（`INPUT-C-009`、`config/tail_kpi_map.json`へ移動完了・コミット`80890c711`）・`[[FCFCONFIG-LOCATION-1]]`（`INPUT-C-010`、`config/fcf_conversion_config.json`へ移動完了・コミット`493e8843a`）・`[[PORTFOLIO-CONFIG-DUP-1]]`（`INPUT-C-008`、`config/portfolio.json`を廃止し`docs/portfolio/data/portfolio.json`へ一本化・コミット`e97741f54`/`eaf3016cb`）・`[[DISCOVER-CONFIG-DUAL-MGMT-1]]`（`INPUT-C-006`/`007`、`config/discover_config.json`をPythonバックエンド〈`collect.py`・`registration_validator.py`〉の入力として維持しつつ`docs/portfolio/data/`側を`Discover_Config_Sync.yml`〈新設〉で自動追従させる非対称設計に確定・実装完了、同期漏れ検知として`report_consistency_check.py`にCHECK-32新設・コミット`20a173a76`/`80bcf5f57`）。**調査完了・現状維持が妥当と判断した9件**: `INPUT-C-001〜005`（`_meta`統一済み3件＋admin.html編集UIあり2件、実害なし）・`INPUT-C-011〜014`（低頻度・専門知識を要する編集はGitHub直接編集の方が適切、または既存の死蔵ページ問題〈`[[EPSANALYZER-ADMIN-ORPHAN-PAGE-1]]`〉に集約）。個別の判断根拠は`INPUT_DATA_TOBE.md`分類C表の各行注記を参照。`rpo_config.json`（`INPUT-C-004`）の編集UI欠如は既存`[[RPO-ADMIN-1]]`で捕捉済み（重複登録せず追記のみ）。`_meta`スキーマの標準化方針は`NAMING_CONVENTIONS.md`規則8に記録（既存ファイルへの遡及適用はしない）。フェーズ3はこれで完了 |

---

## 関連BACKLOG項目

`NETCASH-DUAL-CALC-1`・`NETINCOME-DUAL-PIPELINE-1`・
`SECDATA-STORAGE-FRAGMENTATION-1`・`FRED-HYSPREAD-TRIPLE-FETCH-1`・
`SP500-GSPC-MULTI-FETCH-1`・`PORTFOLIO-CONFIG-DUP-1`・
`BETA-FALLBACK-DESIGN-GAPS-1`等、2026-07-22〜23に起票した39件のうち、
新DB構築（本プロジェクト）によって構造的に自動解消されるものと、新DB
構築後も個別対応が必要なもの（例: [[SCENARIO-BEARBULL-SIGN-FLIP-1]]の
ような計算ロジック自体の欠陥は、一次データ層の統合だけでは解消しない）
を区別する必要がある。この整理は本プロジェクトの各コンポーネント着手時に
行う。

## 更新ルール

本ファイルの各ステータスは、該当コンポーネントの実装依頼が完了した都度、
その完了報告に含まれる更新内容を反映して更新する（`CHAT_RULES.md`
「新DB構築プロジェクトの進捗管理」参照）。「未着手」→「構築中」→
「完成」の3段階で管理し、「構築中」に遷移した場合は着手日を、
「完成」に遷移した場合は完了日とコミットハッシュを備考欄に追記する。

分類A/B/Cの件数・IDリストに追加・削除が生じた場合は、本ファイル冒頭の
「一次データ層の総数」表も同時に更新する（`CHAT_RULES.md`
「一次データ層の件数管理」参照）。
