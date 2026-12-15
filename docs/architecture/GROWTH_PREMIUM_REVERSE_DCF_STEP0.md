# GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1 — STEP 0（読み取りと試算だけ。2026-12-15。案を出して止める）

コード・データ・ワークフローは変えていない。試算は scratchpad `x/gp.py`（今の latest.json から各案を再計算。今の規則で34/34銘柄の判定を再現）・`x/gphist.py`（11-25〜12-15 の毎日の最後の TANUKI の commit 17回を `git cat-file` で読み直した再計算）。

## 0. rcc の WARN 209→233 の中身
突き合わせ: rcc（`report_consistency_check.py --fail-on-ng`）を4つの時点の作業ツリーで回し、WARN の行を1行ずつ比べた（git worktree、終わったら削除）。

| 時点 | commit | WARN |
|---|---|---|
| 今日の朝のゲート | `d48a368a0b`（test_futures_roll の直し。EXPECTATIONS の前） | 209 |
| 金利画面の並べ替えの merge | `3084e9410b`（rates-layout-1、19:32。別の作業の merge） | **232**（+23） |
| EXPECTATIONS ① の merge | `4422d663da` | 232（±0） |
| 今（記録の push 後） | `752fdfc1f0` | **233**（+1） |

- **+23 は全部 `WARN-INV-6 金利画面 誰も読まないキー`**（`docs/market-monitor/rates/data/macro_outlook.json` の `actual_end`・`bands`・`curve_positive`・`cut_lag`・`cut_real`・`cycle`・`dp6`・`dp6_stop`・`ff_effective`・`frbus`・`gap_negative`・`history_days`・`insurance`・`last_hike`・`params`・`pce_target`・`rise`・`rmse`・`sep_longer_run_ff`・`target_upper`・`u_band`・`u_not_rising`・`u_watch`）。原因は金利画面を「結論→根拠→確かめ→参考」に並べ替えた commit（`a00bac98bb`、merge `3084e9410b`）で、画面が読まなくなったキーが書き手に残った。**EXPECTATIONS ①・出力の一覧（tanuki）の作り直し・IOT/DELL の新しいデータ・銘柄の登録のどれでもない**（IOT/DELL のデータの分は 0）。
- **EXPECTATIONS ① の merge（`4422d663da`）は WARN を増やしていない（232→232）**。
- **+1 は公開の後に出た**: `WARN-INV-6 TANUKI 誰も読まないキー consensus_growth_clamped`。(b)(c) の実装で足したキーで、**stock.html は `consensus_growth_raw !== consensus_growth` で丸めたかを見ていて、`consensus_growth_clamped` は誰も読んでいない**。公開の不具合ではない（画面・判定は正しく動く）が、実装の漏れ。直し方は2つ（stock.html が `consensus_growth_clamped` を読む／キーを消す）で、STEP 0 では直していない。


## 1. 今の GROWTH_PREMIUM の判定

### 1-1. 条件と入力（`pipeline.py::_compute_tanuki_score`、DCF-2）
判定の順は UNDETERMINED → PASS（funda<25）→ SELL → **funda≧50 のとき**: `upside < -30`（`UPSIDE_GATES["trim_premium"]`）かつ `stage ≧ 3` なら「TRIM の候補」→ その中で次を満たすと **GROWTH_PREMIUM**、満たさなければ TRIM。
- `_req_g = _calc_required_growth(valuation, tv_g)` が取れて **`_req_g > 0.05`**（「意味のある Required Growth」）かつ **`_req_g < _ttm_g`**
- `_ttm_g = valuation.growth_sanity.phase1_growth`（名前は TTM だが、GROWTH-VERDICT-SEQUENCING-BUG-1 以降は**実際に DCF に採用した phase1 の成長率**）
- `_calc_required_growth`（`pipeline.py` 688 行）＝**割り引きの無い1段の逆算**: `必要FCF5 = EV×(Rm−tv_g)/(1+tv_g)`、`必要成長 = (必要FCF5/基準FCF)^(1/5)−1`。EV＝株価×株数＋純有利子負債、Rm は 10% 固定、tv_g は業種の終端成長。**STEP 0（EXPECTATIONS）§1-1 の3つの誤り（5年目を現在に割り引かない・途中の5年の FCF を数えない・1点で EV を説明する）がそのまま残っている**
- 入力の源: `components`（株価・株数・`fcf_base_used`）・`financial_health.net_debt`・`wacc.market_return`・`growth_sanity.phase1_growth`・`maturity_config.get_terminal_growth`。funda・stage・upside は他の判定と共通
- 出力の読み手: `tanuki_score/index.html`（GROWTH_PREMIUM のカード・「TRIM の例外」の説明・90日実績）、stock.html（判定の表示）、`score_comment`「成長率が市場要求を上回る」、report.txt の1行（`GROWTH_PREMIUM: Would-be-TRIM, but TTM_YoY growth already exceeds required growth`）、`score_watcher`（判定の変化の通知）、テスト `tests/test_pipeline_logic.py`（9b）・`tests/test_contracts.py`

### 1-2. 今の銘柄
今の判定の入り口（funda≧50・upside<−30・stage≧3・TRIM か GROWTH_PREMIUM）に入る銘柄は **34**（101銘柄中）。このうち GROWTH_PREMIUM は **S（SentinelOne）1銘柄**だけ（`_req_g` 36.2% < phase1 38.1%、upside −30.5%、stage 3）。保有銘柄（ADBE・APP・AVGO・CELH・CRWV・NVDA・ONDS・PLTR・SOFI・SOUN・TSLA）は入り口に1つも入らない。

### 1-3. 過去の記録で GROWTH_PREMIUM になった銘柄と日付（`data/{T}/score_history.json`、2026-06-03〜、13,061銘柄日）
| 銘柄 | 日数 | 期間 |
|---|---|---|
| ALAB | 53 | 2026-06-03〜11-04 |
| JNJ | 9 | 2026-06-30〜07-17 |
| S | 7 | 2026-12-07〜12-15（今も） |
| SITM | 5 | 2026-06-03〜06-09 |
全体の 74 銘柄日（0.57%）。tanuki_score の90日実績の注記（ALAB・SITM の2銘柄に由来）と合う。

## 2. 試算: 判定の逆算を reverse_g に替える

### 2-1. 結論を先に: 「reverse_g と phase1_growth の比較」は恒等的に GROWTH_PREMIUM が出なくなる
入り口の条件は upside < −30、つまり**今の phase1 の成長率（`phase1_growth`）で計算した理論株価が株価より低い**。理論株価は成長率について単調増加なので、株価に合う成長率 `reverse_g` は**必ず `phase1_growth` より大きい**（式が同じ `create_sensitivity_calc_func` なので数学的に決まる）。実測: 入り口の34銘柄で `reverse_g − phase1_growth` の最小は **+9.1pt**、`reverse_g < phase1_growth` は **0銘柄**。BACKLOG の案（「reverse_g と phase1_growth の比較に替える」）は、**GROWTH_PREMIUM を黙って廃止するのと同じ**（S は GROWTH_PREMIUM→TRIM）。
- 今の規則が S で当たるのは、`_req_g`（割り引きなし・5年1点）が**真の逆算より小さく出る**（S: 36.2% 対 reverse_g 60.2%）ため `phase1_growth` を下回るから。つまり今の GROWTH_PREMIUM は式の誤りが作っている面がある。

### 2-2. 比べる相手を替える案の試算（今のデータ・34銘柄）
| 案 | 条件（`reverse_g` は Rm・感度分析と同じ式） | GROWTH_PREMIUM になる銘柄 | 今から入れ替わる |
|---|---|---|---|
| 今 | `_req_g`(0.05超) < phase1 | S | — |
| A | reverse_g < phase1_growth | なし | S→TRIM（1銘柄） |
| B | reverse_g < **実績の売上の伸び（TTM、`growth_sanity.ttm_rev_yoy`）** | AMAT・LRCX・NVT・SITM・TER・WDC（6） | S→TRIM、上の6銘柄 TRIM→GROWTH_PREMIUM（計7銘柄） |
| C | reverse_g < max(実績の売上の伸び, コンセンサスの売上成長) | B と同じ6銘柄（今の値では差が出ない） | 計7銘柄 |
| D | GROWTH_PREMIUM を廃止（常に TRIM） | なし | S→TRIM（1銘柄） |
- 保有銘柄への効きは**どの案も0**（入り口に保有銘柄がいない）。
- **11-25〜12-15 の毎日の再計算**（`reverse_g` が latest.json にある期間・17回）: 今の規則で GROWTH_PREMIUM になったのは S（12-07〜）だけ。B・C は **9銘柄**（AMAT・AVGO・DELL・LLY・LRCX・NVT・SITM・TER・WDC）が日によって GROWTH_PREMIUM になり、**AVGO（保有）が 12-11・12-12 の2日**、DELL・LLY は11-25 から長く入る。A・D は期間中ずっと 0。
- **06-03〜11-24 の過去は再計算できない**: その期間の latest.json に `reverse_g` が無い（11-25 に出力に足した）。ALAB（53日）・JNJ（9日）・SITM（5日）の GROWTH_PREMIUM が新しい規則でどうなったかは、`tools/sim` で全期間を回し直す必要がある（本番の実装の STEP 1 の仕事。今回はしない）。ただし A の恒等性（reverse_g > phase1_growth）は過去にも成り立つので、**A・D は過去の GROWTH_PREMIUM を全部 TRIM にする**。

### 2-3. 「下限（今の `_req_g > 0.05`）」を reverse_g の側でどう置くか
今の 0.05 は「意味のある Required Growth（TV 超え）」の注記で、終端成長率（約3〜3.5%）を超えるかという意味。reverse_g の入り口（upside < −30）の34銘柄は最小でも +16.5%（AMAT）で、**0.05 の下限は一度も効かない**。置くなら `reverse_g > terminal_growth_used`（銘柄ごとの終端成長。0.05 の意味と同じで、定数ではなくデータから取れる）。unsolved は下の2-4。

### 2-4. reverse_g が unsolved の6銘柄（ASTS・BE・LITE・ONDS・RCAT・TSLA）
入り口（funda≧50・upside<−30・stage≧3）に入るのは **BE・LITE の2銘柄**（今は TRIM）。理由は「株価が成長率200%の理論株価より高い（解が範囲の外）」＝**市場が織り込む成長が 200% を超える**。この場合は実績の成長（TTM）より必ず大きいので、**案: unsolved は GROWTH_PREMIUM にしない（TRIM のまま）**。範囲の外（上側）は「reverse_g が大きすぎる」と読めるので結果が一致し、特別扱いは要らない。固定成長（`phase1 の成長率が固定`）の銘柄は reverse_g を作れないので、同じく TRIM。

## 3. CHECK-INV-3 の検出器がこの二重を拾えなかった理由
- 検出器は `scripts/inventory/inventory_layers.py` の `RULES`（と段階ごとの `RULES=RULES+[...]`）に**人が登録した規則の「検出式」**（正規表現）を各ファイルに当て、**同じ規則 ID が2ファイル以上に当たると二重**とする。**登録されていない規則は、そもそも検索の対象にならない**。逆DCF・必要成長率の規則は登録が無い（登録済みは `q4_implied`・`ttm_sum`・`valuation_threshold`・`growth_bounds`・`wacc_beta`・`fcf_fallback` など）。
- 外れた理由の内訳:
  1. **置き場**: `reverse_growth.py` は 11-25 に「E 機能」として足された（`DUPLICATE_RULES_AND_OLD_PATHS_2026-11-28.md` の表に名前はあるが「機能」の分類で、二重の規則の候補表には載っていない）。足したときに「同じ目的の既存の実装があるか」を規則の一覧に当てる手順が無かった（CHAT_RULES 事例50 と同じ型）。
  2. **関数名・式の形**: 4か所の名前が揃わない。`_calc_required_growth`（`def`）・`_gap_rg`（report の中のインライン）・`_reqGr`（JS のインライン）・`reverse_growth.solve`（`def solve`）。検出式は `def` の名前か代入の左辺の名前を当てる作りで、**名前が違い、定義でなくインラインの式は拾えない**。式の形（`(x / y) ** (1/5) - 1` や `Math.pow(.., 1/5) - 1`）を当てる検出式も無い。
  3. **同じ式が4か所ある**（今回の読み取りで見つけた）: ① `pipeline.py::_calc_required_growth`（GROWTH_PREMIUM の判定が使う）② `pipeline.py` の report.txt「Valuation_Gap_Analysis」（約 2050〜2066 行、`_gap_rg` をインラインで再計算）③ `stock.html` の「市場 vs DCF 乖離分析（Reverse DCF）」（約 1545〜1590 行、`_reqGr`。算出式の注記も `EV×(Rm−g_TV)/(1+g_TV)`）④ 正しい逆算の `common/reverse_growth.py`。①②③は同じ誤った式の写し、④だけが理論株価と同じ式。**stock.html は今、「上昇余地の補足」の ①（reverse_g）と「乖離分析」の「必要成長率（5年）」で、同じ「株価が織り込む成長」の2つの値（S なら 60% と 36%）を並べている**。
- 同じ形の見落としの探索（`required_growth|implied_growth|reverse_dcf|逆DCF|必要成長|reverse_g|market_implied` を Python・JS・HTML で grep）: 上の4か所以外に**ない**。`reverse_dcf_premium`（`UPSIDE_GATES`、−50）は②③の表示の入り口のしきい値で、同じ系統。
- 直す案（STEP 1 の仕事として）: 検出式を2つ足す: (i) `def` の名前（`_calc_required_growth|reverse_g|solve_reverse`）、(ii) 式の形（`\*\* *\(1 */ *5\) *- *1`・`Math\.pow\([^)]*1 */ *5\)`）。1つの規則 ID（例 `implied_growth`）にすれば、残った写しが NG になり、全部消えたら 0 に戻る。

## 4. 案（2つ）

どちらも**判定が変わる**ので計算方法の変更の手順（`tools/sim` の前後・scope・BACKLOG の method_change）の対象。表示の写し（report.txt の Valuation_Gap_Analysis・stock.html の「乖離分析」の必要成長率）は、判定とは別に**表示だけ**で `reverse_g` に置き換えられる（scope 不要・先にできる）。

### 案1: GROWTH_PREMIUM の判定を廃止する（常に TRIM。上の D）
- scope: 今は **S の1銘柄**（GROWTH_PREMIUM→TRIM、funda・IV・timing は不変）。過去の記録は ALAB 53日・JNJ 9日・SITM 5日・S 7日が TRIM になる（記録は書き換えない。新しい規則の判定の前の行として残る）。
- 保有銘柄: **効かない**（入り口に入る34銘柄に保有銘柄は0）。
- 消せる行（概算）: `_calc_required_growth`（約37）・判定の分岐（約16）・report.txt の説明行・GROWTH_PREMIUM のコメント文・`tanuki_score/index.html` のカード・CSS・説明（約15）・`Classification` の値とテスト・表示の写し2か所（reverse_g への置換で約60行が短くなる）で **約130〜150行**。判定が7→6種になり、`score_history`・tanuki_score の90日実績の項目から GROWTH_PREMIUM が消える。
- 利点: 恒等的に出ない条件（A）を残さず、式の二重が消える。欠点: 「割高だが成長が市場の要求を上回る」という見方（TRIM の例外）そのものが無くなる。実績は4銘柄・74銘柄日（0.57%）で、ALAB・SITM の2銘柄に偏る。

### 案2: GROWTH_PREMIUM を「実績の売上の伸びが reverse_g を上回る」に作り直す（上の B）
- 条件: 入り口は今のまま（funda≧50・upside<−30・stage≧3）。`reverse_g`（Rm・感度分析と同じ式、`> terminal_growth_used`）が取れて、`growth_sanity.ttm_rev_yoy`（実績の売上の TTM の伸び）が `reverse_g` を上回れば GROWTH_PREMIUM。unsolved（BE・LITE ほか）は TRIM。
- scope: **7銘柄**（S→TRIM、AMAT・LRCX・NVT・SITM・TER・WDC が TRIM→GROWTH_PREMIUM）。保有銘柄は0。11-25〜12-15 の再計算では9銘柄が日によって入り、**AVGO（保有）が 12-11・12-12 の2日**入った。
- 消せる行（概算）: `_calc_required_growth`（約37）・表示の写し2か所の置換（約60）で **約70〜90行**。判定の7種は残る。
- 利点: 「実績が市場の織り込みを上回る成長銘柄」を拾い続ける。欠点: **GROWTH_PREMIUM の意味が変わり、今の1銘柄が6銘柄になる**（成長の実績と、FCF の将来の成長の逆算を比べる＝尺度が違う）。決める前に、この6銘柄を GROWTH_PREMIUM（TRIM の例外）として扱ってよいかの判断がいる。

### 勧め
**案1**。理由: ①BACKLOG の案（reverse_g と phase1_growth の比較）は恒等的に出ない（案A）ので、結局は廃止と同じ結果になる。②案2 は意味が変わり、判断が先に要る。③今の GROWTH_PREMIUM は誤った式（割り引きなし）が作った面があり（S: 36% 対 60%）、残す根拠が薄い。先に**表示の写し2か所を reverse_g に置き換える**（scope 不要）のを別に進め、判定の廃止は計算方法の変更の手順で行う。

## 5. 決めてほしいこと
1. 案1（廃止）か案2（作り直し）か。BACKLOG の「reverse_g と phase1_growth の比較」の案は、判定が出なくなるので案1に統合してよいか。
2. 表示の写し2か所（report.txt・stock.html の乖離分析）を先に reverse_g に置き換えてよいか（表示だけ）。
3. `consensus_growth_clamped`（+1 の WARN）を、stock.html が読む形で直すか、キーを消すか。
4. 検出式（`implied_growth`）を足すのは、実装のときでよいか。

## 決定（2026-12-15、チャット側）
1. **案1**（GROWTH_PREMIUM の判定を廃止。入り口に入った銘柄は TRIM）。BACKLOG の「reverse_g と phase1_growth の比較」の案は案1に統合する。
2. 表示の写し2か所（report.txt の Valuation_Gap_Analysis・stock.html の乖離分析）は `reverse_g` を読む形に置き換える。
3. `consensus_growth_clamped` は stock.html が読み、切ったときだけ (b)(c) に注記を出す。
4. 検出式 `implied_growth` を CHECK-INV-3 に登録する（実装と同時）。

## 実装（2026-12-16、ブランチ `growth-premium-retire-1`。kaihatsu には merge していない）
- **判定**: `pipeline.py` の DCF-2 と `_calc_required_growth`・report.txt のインラインの式（Implied_FCF_2030・5年の必要成長率）・`GROWTH_PREMIUM` のコメント文・report の説明2行・`growth_sanity` の事前の差し込みを削除。入り口（funda≧50・upside<−30・stage≧3）は TRIM。`Classification.GROWTH_PREMIUM` とラベル・CSS は過去の記録のために残した。`tests/test_pipeline_logic.py::TestGrowthPremiumRetired` が、以前の条件を満たす入力を振っても GROWTH_PREMIUM が出ないこと・`_calc_required_growth` が無いことを固定する。
- **表示**: report.txt の Valuation_Gap_Analysis は `Implied_Growth`（reverse_g。解けない理由つき）。stock.html の乖離分析は `upside_context.reverse_g` を読み、「株価を正当化するFCF（5年後）」「必要成長率（5年）」「市場は現在の Nx のFCF」の行と算出式の注記を消した。stock.html の「織り込む成長」は `#expectations-3q` の①と `#gap-implied-growth` の2か所に出るが**同じ値（同じキー `upside_context.reverse_g`）**（Playwright で HWM が両方 +57.1%、旧「必要成長率（5年）」は全銘柄で消えた）。
- **clamped**: `common/reverse_growth.py::context` が `consensus_growth_clamped` を `upside_context` に載せ、stock.html が読む。切った銘柄（NVDA 71.7%→60.0%・MRVL 80.1%→60.0%）だけに「※ ②③ は…切った…で計算」の注記が出て、切らない銘柄（INTU）には出ない。rcc の WARN-INV-6 の +1 は消えた。
- **検出式**: `scripts/inventory/inventory_layers.py` の `implied_growth`（定義 `_calc_required_growth`・「必要FCF/implied/term ÷ 基準FCF を 1/5 乗して 1 を引く」形〈Python・JS〉・正しい逆算の `def solve`）。変更前の木では 3ファイル（reverse_growth.py・pipeline.py・stock.html）で **NG-INV-3 新規**、変更後は **common/reverse_growth.py の1か所**で NG 0（`tests/test_reverse_growth.py` が4つの形を拾うこと・保存した一覧で1か所のことを固定）。

### 過去の記録を読む画面・文面の表（grep、2026-12-16）
| 読み手 | 場所 | 読み方 | 壊れないか |
|---|---|---|---|
| TANUKI SCORE（一覧） | `tanuki_score/index.html` 270・563・694 | `STATUS` の表（ラベル・色・説明）・`cats` の入れ物・`catCard('GROWTH_PREMIUM')` | 値を残したので描画は同じ。今の判定には出ないので GROWTH_PREMIUM のカードは空になる。説明文に「（2026-12-16 に廃止。過去の記録の表示のみ）」を足した |
| TANUKI SCORE（90日実績） | 同 785・814 | `SCORE_TYPES` に GROWTH_PREMIUM を残す（`score_history.json` の過去の行を数える） | 過去の行は書き換えない。ALAB・SITM・JNJ・S の行は引き続き数える |
| TANUKI SCORE（timeline・history の色） | 同 914・1277・1414 | 判定名→色の表 | 過去の行の色の表に残る |
| TANUKI VALUATION 個別 | `stock.html` 76-81・1040-1046 | 判定名→アイコン・ラベル、`.tag.cls-GROWTH_PREMIUM` | 同じ。今の判定には出ない |
| Discord（`score_watcher.py`） | 129・155-161 | `tanuki_score` の文字列の前後比較（判定名の表なし） | S が「GROWTH_PREMIUM → **TRIM**」と出る。scope に入っているので 🛠「計算方法の分」に出る |
| `score_verifier.py`・`system_health.py`（B）・`fear_regime.py`・macro-pulse | `score_history.json` を読む | 日付・funda・リターンだけ。判定名で分岐しない | 影響なし |
| `contracts.py`・テスト | `Classification` の7値 | 値を残した | `test_contracts.py`・`test_report_consistency_check.py` はそのまま通る |

### 前後比較（`tools/sim`、全101銘柄）と scope
- **理論株価の変化 0・判定の変化 1（S: GROWTH_PREMIUM→TRIM、乖離率 −30.50 のまま、funda・timing・IV は不変）**。保有銘柄11は全部 0。
- scope は `sim.py scope … --write` で作った（`config/method_change.json` の `GROWTH-PREMIUM-REVERSE-DCF-UNIFY-1`、S の `tanuki_score`・`score_comment`）。**scope の外の変化は 0**: `latest.json` の全キーを前後で比べて、差は S の2キーと、全銘柄の `upside_context.consensus_growth_clamped`（新しいキーの追加だけ。既存のキーの値は同じ）だけ。
- 削除（コード・画面。コメントを含む）: `pipeline.py` −85・+21、`stock.html` −19・+10（`_calc_required_growth` 37行・DCF-2 の分岐・report のインライン・JS の5年の逆算）。テストは GROWTH_PREMIUM の古い3件を新しい4件に差し替え。

