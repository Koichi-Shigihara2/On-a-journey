# 二重実装の規則 14件・Python の増加の内訳・古い経路を消す順番（2026-11-28、読み取りだけ）

HEAD `4f9723d2a9`。コードは変えていない。数え方は `PROJECT_STATUS.md` の「2026-11-28 終業の数」と同じ（11-03 の `920e5cf8e1` との差）。
「正にする案」「規模」「投資判断に効くか」は読み取りからの**案**で、決めるのは Koichi さん。確かめていないものは「未確認」と書いた。

## 1. 二重実装の規則 14件

数えた14件＝出力の一覧の CHECK-INV-3 の規則の種類 12（同じ種類が層ごとに複数行出るので WARN は 20 行）＋ SYSTEM_MAP の MAC-11・MAC-20（【二重】）。
規模: 小＝1か所の付け替え（〜1日）／中＝試算・scope・印が要る（計算方法の変更の手順）／大＝全銘柄の試算が要る。

| # | 規則 | 二重になっている場所（ファイル・関数） | 正にする案 | 当たる BACKLOG | 規模 | 投資判断の数字に |
|---|---|---|---|---|---|---|
| 1 | Q4 の逆算（年次−Q1〜Q3） | `common/sec_data/parser.py（段7eで削除済み）:2325`／`common/sec_data/q4_implied.py:191`（`implied_q4_value`）／`src/value/adjusted_eps_analyzer/extract_key_facts.py:720,863,891` | `q4_implied.py`（R-C で決めた1か所） | parser 側は PARSER-LAYER3-SINGLE-SOURCE-1（段2a）。EPS 側は**なし** | 中 | 効く（EPS・TTM→理論株価） |
| 2 | 同じ期の値が複数あるときの選び方（提出日が最新） | `fact_selection.py:19`（`select_latest_filed`）／`bs_lines.py:292,443`／`cf_lines.py:461,471`／`layer3_builder.py:1031,1254`／`normalizer.py:168,431`／`share_unit_fix.py:104`／`split_adjust.py:156`／`src/tail/edgar_rss_monitor.py`／`extract_key_facts.py`／`tools/sim/parser_l3/val_guard_proto.py:138`（削除済み） | `fact_selection.py`。ただし `share_unit_fix`（accn で同点を決める）・`split_adjust` は目的が違い**別規則かもしれない**（未確認） | PARSER-LAYER3（parser 側のみ）。他は**なし** | 中 | 効く |
| 3 | データの古さ・遅れの判定 | `common/sec_data/freshness.py:83`（`lag_days`）／`parser.py:3048`（`_freshness`）／`report_consistency_check.py:1776`／`common/system_health.py:975`／`src/value/stonks_silo/financial_as_of.py:70`（`is_stale`）／画面 JS 2（TAIL `_updateReviewStaleness`・EPS `stalePeriod`） | `freshness.py` の `lag_days` を呼ぶ形に。画面は出力に印を持たせて読むだけ | **なし** | 小〜中 | 効かない（表示・警告） |
| 4 | TTM（直近4四半期の合計） | `common/sec_data/ttm_calculator.py:242`（`calc_ttm_series`）／`src/value/adjusted_eps_analyzer/pipeline.py:402`（`calculate_ttm`）／`src/value/hypecore/hypecore.py:293`（`rolling(4).sum()`） | `ttm_calculator.py` | **なし** | 中 | 効く（HypeCore stage・EPS） |
| 5 | 会計年度・会計年度末 | `parser.py:455,464`／`utils.py:112,293,368`（`determine_fiscal_year`）／`src/tail/edgar_rss_monitor.py:137` | `utils.py` | PARSER-LAYER3（parser 側）。TAIL 側は**なし** | 小 | 効く（期の割り当て） |
| 6 | 期の名前（四半期ラベル） | `edgar_rss_monitor.py:375`／`src/tail/xbrl_segment_fetcher.py:180`／`tanuki_valuation/calculator/segment_growth_xbrl.py:144` | 共通の1関数を新設して3か所が呼ぶ | **なし** | 小 | TAIL は表示のみ。TANUKI のセグメント成長は効く可能性（未確認） |
| 7 **済 2026-11-30** | 理論株価の割安・割高のしきい値（upside） | `tanuki_valuation/pipeline.py:590-594`（30/10/0）／`docs/value-monitor/tanuki_score`・`tanuki_valuation/index.html`・`stock.html`・`docs/portfolio/index.html`（JS の写し） | pipeline が段の名前を出力に書き、画面は読むだけ | **なし**（pipeline のコメントに ARCH-SCORE-SYNC-1 が出るが BACKLOG には無い） | 中 | 効く（判定・BUY のゲート） |
| 8 | β・WACC | `beta_fetcher.py:110`（`calc_capped_beta`）／`calculator/wacc.py:47,54`／`data_fetcher.py:1194`（`_determine_beta`） | `wacc.py` と `beta_fetcher.py` を入口にし `data_fetcher` の判断を移す | **なし** | 中 | 効く（IV） |
| 9 | FCF の基準の選び方・フォールバック | `common/sec_data/reader.py:295`（`get_fcf_5yr_avg`）／`calculator/adjustments.py:199`（`determine_fcf_base`）／`data_fetcher.py:126,1178` | FCF-DEFINITION で作った `common/sec_data/fcf.py` に「基準の選び方」まで寄せる | 定義は済（FCF-DEFINITION-SINGLE-SOURCE-1）。**選び方は BACKLOG なし** | 中 | 効く（IV） |
| 10 | JSON の書き込み（一時ファイル→置き換え） | `common/macro_data/fetcher.py:71`／`common/market_data/fetcher.py:175`（`_atomic_write_json`） | 共通の1関数（新設案）。ほかの `os.replace` 3か所も同時に点検 | **なし** | 小 | 効かない |
| 11 | 景気後退リスクの点数 | `src/market/macro_pulse/05_main.py:1588`（`_compute_current_score`）／`docs/market-monitor/macro-pulse/index.html:1494`（`computeCurrentScore`） | Python の出力を正に。画面は計算せず読む | MACROPULSE-RECESSION-SCORE-STEPS-1・MARKETPULSE-REVIEW-EPIC-1（型P） | 中 | 表示・局面の読みに効く（売買の数字ではない） |
| 12 | 指標ごとの段階の信号 | `05_main.py:1567`（`_step_score`）／画面 `index.html:1461`（`stepSignal`）・`SIGNAL_STEPS`（写し） | `common/step_rules.py`（11-27 に作った部品）の境目を正に。画面の写しは廃止 | 同上。写しの一致は `tests/test_macro_pulse_accuracy.py` が検査している | 中 | 同上 |
| 13 | MAC-11（10Y-2Y の −0.2/0.5） | 画面 `idxLatestVal` と L2（SYSTEM_MAP に「意図的」と注記） | 閾値を設定1か所に | MARKETPULSE-REVIEW-EPIC-1 | 小 | 効かない |
| 14 | MAC-20（LAYER 1 = `fed.regime` の別の読み方） | `updateStealthLayer1()` と MAC-04 | 1つの読み方に | FED-POLICY-PAGE-1 に含められる（未確認） | 小 | 効かない |

R-E1・R-E2・R-C との対応:
- **R-E1（市場の暦・銘柄の集合）・R-E2（外部 API の呼び方）は14件に残っていない**（検出式は0件。`mcal` 直接 import・`requests.get` は決める所だけ。`requests.post` は Discord への通知2か所〈05_main.py:620・edgar_rss_monitor.py:390〉で、外部データの取得ではない）。
- **R-C の続き**＝1（Q4）・2（提出日）・4（TTM）・5（会計年度）。R-C は first_filed・first_val・Q4 の逆算を「年次と同じ時点」にしたところまでで、**parser・EPS ANALYZER・HypeCore の独自の実装は残っている**。
- 画面の写し＝7・11・12・13・14（計算の二重ではなく、Python と JS の二重）。

## 2. 11-03 から今日までの Python（本番側）+7,616行・+34ファイルの内訳

Python 全体の差は追加 85・削除 3・変更 95 ファイル（うち本番側の追加は約36、削除は `stonks_flag_rule.py` の1）。**この数え方は 11-03 の 71,323行 → 78,939行（+7,616）に一致**。

| 区分 | 行 | 主なファイル |
|---|---|---|
| A 一本化の新経路（SEC Layer3） | +1,646 | `cf_lines` 577・`bs_lines` 472・`layer3_builder` +266・`quarterly_bs` 184・`val_guard` 131・`retention` |
| B 定義の共通部品 | +1,968 | `profitability` 670・`multiples` 470・`sector_master` 363・`shares_base` 128・`step_rules` 120・`dilution` 109・`stonks_target` 108 |
| C 定義v2の並行計算 | +361 | `stage_v2`（旧 stage と並行して持つ設計） |
| D 守り・監視 | +1,420 | `split_reconcile` 264・`system_health` +213・`source_watch` 176・`earnings_pending` 148・`fomc_calendar` 130・`futures_roll` 127・`estimates_history` 114・`value_freshness` 102・`external_watch` 76 ほか |
| E 機能 | +223 | `reverse_growth` 81・`handset_growth` 78・`guidance_gap` 64 |
| F 試算・移行の道具 | +886 | `tools/sim` 722（`sim.py` 260・`val_guard_proto` 172・`parser_vs_l3` 139 ほか）・`scripts/migrate_*` 164 〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕 |
| G 一覧の道具 | +218 | `scripts/inventory` |
| H その他 | +894 | `market_pulse` +181・`macro_data` +130・`tanuki_valuation` +158・`market_data/fetcher` +134 ほか |

減ったのは `src/value/stonks_silo/analyzer.py` −173・`stonks_flag_rule.py` −122（削除）・`sector_classifier_v2` −53 など（数ファイルの減りの合計で −400 弱。+7,616 は差し引きの値）。
大づかみには、**「新しい一本化の経路」と「定義の共通部品」の A＋B＋C（約4,000行）が、古い側を消さないまま足された分**。D は新機能ではなく守り。F はまるごと本番の外。

### 2-1 新しい経路を足したのに古い経路が残っているもの（消せる候補）

| 古い側 | 新しい側 | 今も呼ばれているか | 消す条件 |
|---|---|---|---|
| `parser.py` の年次・四半期の独自選択（4,142行のうち該当部分の行数は**未測定**） | `cf_lines`・`bs_lines`・`quarterly_bs`（`quarterly_bs` は parser からしか呼ばれない） | 呼ばれている（本番） | 段2a の公開（12-01）＋確認。**触らない（`parser-layer3-stage2a`）** |
| `normalizer.py`（506行。`normalize` は `update.py` が呼ぶ。`_ytd_to_quarterly` は parser が import） | `layer3_builder.py`（提出日の選び方が `normalizer.py:168,431` と同形） | 呼ばれている | 段2a の後。Layer2 の読み手が残るかを調べてから |
| `extract_key_facts.py`（EPS。独自の Q4・提出日。`get_diluted_shares_from_facts` 42行は**どこからも呼ばれない**） | `q4_implied.py`・`fact_selection.py` | 本体は呼ばれている | 規則1・2 の実装と一緒 |
| `tools/sim/parser_l3/val_guard_proto.py`（172行。削除済み） | `common/sec_data/val_guard.py`（131行、本番に入り済み） | 呼ばれていない | **今すぐ消せる**（試作） |
| `tools/sim/parser_l3/parser_overlay.py`（段2 で削除。最後の版は 08df0cf425^ にある）・`parser_redirect.py`・`parser_vs_l3.py`（計197行） | 段2a の試算の道具 | `parser_vs_l3` 以外は参照なし | 段2a の公開・確認の後 |
| `scripts/migrate_market_data_latest.py`（87行）・`migrate_market_data_comments_history.py`（77行） | 1回限りの移行 | latest は参照なし／comments_history は参照元あり（未確認） | 移行が済んでいるか確認してから 〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕 |
| `common/market_data/calendar_universe.py::us_federal_business_days_add`（11行） | R-E1 の整理後の `nyse_trading_days_add` ほか | 本番からは呼ばれない（テストだけ） | 小 |
| 旧 stage（HypeCore の定義v1） | `stage_v2`（361行） | 両方呼ばれる（並行は設計） | STAGE-V2-ROLLOUT-1 で切り替えた後 |
| 業種の別の対応表 | `sector_master` | `sector_classifier_v2` は −53 行済み。ほかに残る表があるかは**未確認** | 点検が先 |

### 2-2 呼び出し元のない関数・ファイル（デッドコード候補）

非テストのコードからの参照が名前の出現数で0〜1のもの。**文字列・`getattr`・表で呼ぶものは拾えず、偽陽性がある**（特に `system_health.py` の `check_*`。`check_j_workflow_runs` はテストが4回呼ぶ）。消す前に1つずつ grep で確かめる。

- 関数・クラス 22件・210行: `src/tail/prediction_tracker.py::format_for_prompt` 51行、`extract_key_facts.py::get_diluted_shares_from_facts` 42行、`common/yfinance_utils.py::safe_yf_history` 18行（テスト4）、`src/value/stonks_silo/fetcher.py::available_tickers`、`common/sec_data/tickers.py::get_tickers_by_flag` 13行、`common/sec_data/fetcher.py::needs_quarterly_update`・`update_quarterly_run_state`、`quarterly_review_generator.py::_lookup_layer2_value`・`_calc_yoy_text_stage2`、`core_calculator.py::create_calculator`、`src/subport/day_trade/backtest.py::fetch_spy_qqq`、`browser_checks/market_pulse_elements.py::fmt_md・signed`、`collect_and_send.py::calc_hindenburg_active`（テスト5）、`value_freshness.py::stale_names`・`step_rules.py::check_table`（新規。テストだけ）、`system_health.py::check_m/n/o/p…`（偽陽性の疑いが強い）。
- ファイル 9件: `common/sec_data/newfield_q4_cutoff_check.py`（217行、一度きりの検査）、`scripts/migrate_market_data_latest.py`、`tools/sim` 4ファイル（273行）、`browser_checks` 2ファイル（手で動かす検査。`NON_PRODUCTION_DIRS` なので対象外にしてよい）、`src/subport/fg_level2_extended.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表）（390行、AutoTrade の別系統。**本件の対象外**として触らない）。〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕
- 合計の見込み: **本番側で消せる見込みは確認後に最大 約700行（デッドコード関数 約200＋ `newfield_q4_cutoff_check` 217＋ tools/sim・migrate 約400 を重複を除いて）**。ただし +7,616 のうち大きいのは使われている新経路なので、デッドコードの削除だけでは戻らない。

## 3. 二重を0にし、古い経路を消す順番の案

前提（動かさない）: 段2a（`parser-layer3-stage2a`）は12-01の公開まで触らない。手順55a〜c（11-29・11-30 の確認）と MARKETPULSE-REVIEW-EPIC-1 の移設（55c の後）は先に済ませる。**計算方法の変更が重なると手順55・scope の確認が混ざるので、段2a の公開・確認が済むまで計算方法を変える段（2・3 の中・中以上）には入らない。**

| 段 | いつ | 内容 | 二重の規則 | Python の行 | 読み手なし |
|---|---|---|---|---|---|
| 0 | 11-29〜11-30 | 手順55a・b・c の確認だけ（変更なし） | 14 | 変わらず | 0 |
| 1 | 12-01 | 段2a の公開（別ブランチの分が入る） | 14のまま（parser 側の場所が減るだけで、他の場所が残るため種は動かない） | **増える**（ブランチの分。未測定） | 0（SEC の INV-6b 16件はこの後に仕分け） |
| 2 | 段2a の確認後（目安12-08） | 消せる確実な古い側: `val_guard_proto`・`parser_*`・migrate の済んだもの・デッドコードのうち確認済み | 14 | **−400〜−700** | 0 |
| 3 | 同じ頃 | 小さい種を先に: 10（JSON 書き込み）・6（期の名前）・5（会計年度の TAIL 側と parser 側）・13・14 | **14→9** | 小（−100 前後。共通部品の分が増える） | 0 |
| 4 | 12月中旬 | R-C の続き（計算方法の変更の手順。試算・scope・印）: 2（提出日の選び方、normalizer を fact_selection へ）→1（EPS と parser の Q4）→4（TTM）→3 | **9→5** | −（`normalizer`・`extract_key_facts` の重複分。増減は試算で出る） | 0 |
| 5 | MARKETPULSE-REVIEW-EPIC-1 の移設後 | 画面の写し: 7・11・12（Python の出力を画面が読む形に） | **5→2** | JS の行が減る（Python は変わらずか微増） | 0 |
| 6 | 最後 | 8（β・WACC）・9（FCF の選び方）。IV に直接効くので全銘柄の試算が要る | **2→0** | 小 | 0 |

読み方: 「二重の規則を0」＝出力の一覧の検出式が1か所だけを指す状態。JS の写しの廃止は画面の挙動に関わるので、段5 は Playwright で前後を見る。**段2・3 は「消す・寄せる」だけなので、依頼として受けても終業の数は増えない（Python は減る）。段1 だけは入る行が増える。**

## 4. 未確認・限界

- 規則2 の `share_unit_fix`・`split_adjust` は別の規則の可能性（検出式が広い）。
- 規則3 の rcc・system_health・parser の「独自」は、`freshness.py` を呼んでいるのか独自なのかを個別に確かめていない。
- デッドコードの走査は名前の出現数で、動的な呼び出しは拾えない。`fg_level2_extended.py`（削除済み） は別系統で対象外。
- 行数の見込みは「増減の向き」を示すもので、段4 以降は試算の後に決まる。

## 5. 2026-11-28 追記（`[[DUPLICATE-RULES-ZERO-EPIC-1]]` の開始。読み取りの確認と、段2・3 の一部）

### 5-1 規則2・3 は別の規則か（読み取り）

**規則2（同じ期の値が複数あるときの選び方）: 一部が同じ規則。数は14のまま、範囲を狭める。**
検出の9か所（`val_guard_proto` の削除後）を1つずつ読んだ。
- **同じ規則（真の二重）**: `normalizer.py:168,431`（`_normalize_field`・`_index_quarterly_by_end` の中）と `layer3_builder.py:1031,1254`。関数名（`_ytd_to_quarterly`・`_index_quarterly_by_end`）も中身も写しで、Layer3 の側だけが後で伸びている（`restating` の引数）。**一本化の案**: `normalizer.py` の3関数（`_normalize_field`・`_ytd_to_quarterly`・`_index_quarterly_by_end`）を `layer3_builder.py` の版を呼ぶ形にして消す。parser が `normalizer._ytd_to_quarterly` を import しているので、`restating` なしの呼び方で値が同じかを全銘柄で試算する必要がある＝**段4**（計算方法の変更の手順）。
- **別の規則（目的が違う）**: `bs_lines.py:292`（直前の10-Kの申告を選ぶ）・`bs_lines.py:443`（最新の申告の1件）・`cf_lines.py:461,471`（CapEx の内訳が落ちた申告を避ける守り）・`share_unit_fix.py:104`（同点を accn で決める、単位の誤りの直し）・`split_adjust.py:156`（株数の出どころごとの最新値）。ここは申告や出どころを選ぶもので、「同じ期の事実の中の最新」ではない。
- **すでに1か所**: `extract_key_facts.py`（EPS）は `fact_selection.select_latest_filed` を呼んでいる。TAIL の `edgar_rss_monitor.py` は「前回より新しい提出か」の比較で、選び方ではない。
- 結論: 真の二重は `normalizer.py` ↔ `layer3_builder.py` の1組。検出式が広く9か所を拾っている（数え方の見直しは、この EPIC の間はゲートの変更になるため行わない）。

**規則3（データの古さ・遅れの判定）: 検出の7か所のうち4か所は別の規則か呼び出し。真の二重は1組。数は14のまま、範囲を7→3に狭める。**
- **呼び出し（二重でない）**: `report_consistency_check.py:1776`（CHECK-60）と `common/system_health.py` の [M] は、どちらも `common/sec_data/freshness.py`（`lag_days`・`SEC_LAG_WARN_DAYS`）を import して使う。
- **別の規則（検出の誤り）**: `parser.py:3048 _freshness`（複数の候補タグから最新の年・四半期のものを選ぶ並べ替えで、古さの判定ではない）・`docs/portfolio/tail/index.html` の `_updateReviewStaleness`（TAIL のレビューのログが何日前かで、SEC のデータではない）。
- **真の二重**: `src/value/stonks_silo/financial_as_of.py::is_stale`（四半期末から `STALE_DAYS_AFTER_QUARTER_END` 日を超えたら古い）と、`docs/value-monitor/adjusted_eps_analyzer/index.html::stalePeriod`（最新の提出日から10-Q 145日・10-K 190日を超えたら古い、JS）。どちらも「新しい四半期が出ていないか」を、**基準の日と日数を変えて**2か所で判定している。**一本化の案**: EPS ANALYZER の出力に Python 側で判定した `stale` を書き、画面は読むだけにする（STONKS は今の `is_stale` を残すか、同じ関数に寄せるかは基準の日の違い〈四半期末か提出日か〉を決めてから）。投資判断の数字には効かない（表示）。段3 の中で規模は小〜中だが、**EPS ANALYZER の画面に触るので、この EPIC の「値が変わらない」の条件を画面の前後で確かめてから**。

### 5-2 段3 の小さい種（今日の判定）

条件＝①計算の値が変わらない ②`parser-layer3-stage2a`（変更ファイルは `quarterly_bs.py`・`tests/test_quarterly_bs.py` と記録の文書だけ）と重ならない ③MACRO PULSE に触らない。

| # | 内容 | 判定 |
|---|---|---|
| 6 | 期の名前（四半期ラベル）の3実装 | **済（今日）**。`common/sec_data/utils.py::quarter_label(period_end, strict=False)` の1か所に。TAIL の2つは既定（読めなければ入力を返す）、TANUKI の `segment_growth_xbrl` は `strict=True`（読めなければ例外）で従来の動きのまま。1990〜2034 の日付 32,872 件＋日時形式＋不正な入力4件で、3つの旧実装と新しい関数の出力が同じ（差0）。3ファイルの定義を消して import に。二重の規則 14→13 |
| 5 | 会計年度・会計年度末 | **一本化する物が無い**。`parser.py` の `_detect_fiscal_end_month`・`_detect_fiscal_anchor_date` は `utils.py` を呼ぶ薄いラッパー（コメントに明記）。`edgar_rss_monitor.get_fiscal_year_end` は SEC の submissions API の `fiscalYearEnd`（MMDD）を取る関数で、XBRL の事実から推定する `utils.py` とは別。検出式の誤りに近い。**数え方から外すか（14→12）は Koichi さんの判断**（今日は外していない） |
| 10 | JSON の書き込み（`_atomic_write_json`） | **見送り**: 片方が `common/macro_data/fetcher.py`（MACRO PULSE の入力を書く層）なので、「MACRO PULSE に触らない」に当たる。手順55c の後に（`market_data/fetcher.py` との2か所） |
| 13・14 | MAC-11・MAC-20 | **見送り**（MACRO PULSE の画面。手順55c の後。依頼の指示どおり） |
| 1・2・4 | Q4・提出日・TTM | **対象外**（値が変わりうる＝段4） |
| 7・11・12 | 画面の写し | **対象外**（段5。MARKETPULSE-REVIEW-EPIC-1 の移設後） |
| 8・9 | β・WACC・FCF の選び方 | **対象外**（段6。IV に効く） |

つまり、今日の条件を満たす一本化は **6 の1件だけ**。

### 5-3 デッドコードの候補（確認済みの一覧。**消すのは段2、今日は一覧だけ**）

確かめた方法: 候補の名前を `git grep -w`（ドキュメントと一覧を除く全ファイル）で数え、テストからの参照・非テストからの参照・動的な読み（`getattr`・`globals()`・`importlib`）・ワークフローからの起動を見た。`common/system_health.py` は `getattr`・`globals()`・`importlib` を使わず、`System_Health.yml` は `python common/system_health.py` で起動する（`check_*` の呼び出しは表でなく関数の直呼びで、下のラッパーは呼ばれない）。

**A. 呼ばれていない（非テスト0・テスト0）。本当に消せる（段2）**
- `browser_checks/market_pulse_elements.py::fmt_md`・`signed`（手で動かす検査の中の使われない部品）
- `common/sec_data/fetcher.py::needs_quarterly_update`・`update_quarterly_run_state`
- `common/sec_data/tickers.py::get_tickers_by_flag`
- `common/system_health.py::check_m_sec_freshness`・`check_n_headlines`・`check_o_intraday`・`check_p_external_change`（3行のラッパー。本体の `_check_m` などは使われている）
- `src/subport/day_trade/backtest.py::fetch_spy_qqq`
- `src/tail/prediction_tracker.py::format_for_prompt`（51行）
- `src/tail/quarterly_review_generator.py::_calc_yoy_text_stage2`・`_lookup_layer2_value`
- `src/value/adjusted_eps_analyzer/extract_key_facts.py::get_diluted_shares_from_facts`（42行）
- `src/value/stonks_silo/fetcher.py::available_tickers`
- `src/value/tanuki_valuation/core_calculator.py::create_calculator`

**B. テストだけが呼ぶ（消すなら関数とテストを一緒に）**
- `common/system_health.py::check_j_workflow_runs`（テスト4）・`common/yfinance_utils.py::safe_yf_history`（テスト4）・`src/market/market_pulse/collect_and_send.py::calc_hindenburg_active`（テスト5）・`common/market_data/calendar_universe.py::us_federal_business_days_add`（テスト3）・`common/step_rules.py::check_table`（新しい。テスト1）・`common/value_freshness.py::stale_names`（新しい。テスト1）

**C. ファイル**
- `common/sec_data/newfield_q4_cutoff_check.py`（217行。`python -m` で手で動かす一度きりの検査。参照なし）→ 消してよい候補〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕
- `scripts/migrate_market_data_latest.py`・`scripts/migrate_market_data_comments_history.py`（移行の道具。`tests/test_market_pulse_latest.py`・`tests/test_market_data_comments_history.py` が読む。`collect_and_send.py` のコメントも触れる）→ **移行が済んだかを確かめてから、テストと一緒に**〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕
- `tools/sim/parser_l3/parser_overlay.py`（段2 で削除。最後の版は 08df0cf425^ にある）・`parser_redirect.py`・`parser_vs_l3.py`（`quarterly_bs.py` の説明文が `parser_vs_l3.py` に触れるだけ）→ 段2a の確認の後
- `tools/sim/regen_derived.py`・`revert_noise.py`・`sim.py`（手で動かす試算の道具。計算方法の変更の手順で使う）→ **残す**
- `src/subport/fg_level2_extended.py`（削除済み）（390行）→ 別系統（AutoTrade）。**この EPIC の対象外**
- `browser_checks/check_tanuki_score_undetermined.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表）・`check_valuation_chart_basis.py`（削除済み。復元の手がかりは `docs/architecture/CLEANUP_CANDIDATES_2026-12-19.md` の表） → 手で動かす検査（`NON_PRODUCTION_DIRS`）。対象外

A は22件のうち関数16件・約150行（`signed`・`fmt_md` を含む）。B は6件。

### 5-4 今日の終業の数の変化

| 数 | 変更前（`4f9723d2a9`） | 変更後 |
|---|---|---|
| 二重実装の規則 | 14 | **13**（6 を一本化） |
| Python の行数 | 78,939行・179ファイル | **78,764行・178ファイル**（−175行・−1ファイル。`val_guard_proto.py` の削除 −172 と、`quarter_label` の集約・ほかの差し引き −3） |
| ワークフローの本数 | 21 | 21 |
| 読み手の決まっていない出力 | 0 | 0 |

## 6. 2026-11-28 夜の続き（規則5・3・デッドコード）

### 6-1 規則5（会計年度）を数え方から外した（13→12）
`parser.py` の `_detect_fiscal_end_month`・`_detect_fiscal_anchor_date` は `utils.py` を呼ぶ薄いラッパー。TAIL の `get_fiscal_year_end` は SEC の submissions API の `fiscalYearEnd` を取る別の関数。一本化する対象が無いので、検出式（`fiscal_year`）と既知の一覧（SEC 層・TAIL）から削除した。

### 6-2 規則3（古さの判定）を `freshness.py` に一本化した（12→11）
- 判定は `common/sec_data/freshness.py::is_stale_period(period_end, today, limit_days)` の1か所（期末から今日までの日数が上限を超えたか。期末が読めなければ None）。
- 上限は使う側の方針で、基準は変えていない: STONKS は 135日（`financial_as_of.STALE_DAYS_AFTER_QUARTER_END`。`layer3_builder` の `CURRENT_VALUE_MAX_LAG_DAYS` と揃えてある）、EPS ANALYZER は次が10-Q（直近がQ1・Q2・Q4）なら145日・10-K（直近がQ3）なら190日（`freshness.eps_stale_limit_days`）。
- STONKS: `financial_as_of.is_stale` は `is_stale_period` を呼ぶだけにした。
- EPS ANALYZER: 実行時に `summary.json` の各行へ `stale`・`stale_days`・`stale_limit_days` を書く（`pipeline.py`。銘柄を絞った実行でマージした古い行も、その実行の日で判定し直す）。画面（`index.html`）は書かれた値を読むだけ（JS の `stalePeriod` と日数の定数を削除。見出しの説明の日数も `stale_limit_days` から読む）。
- **基準が変わる銘柄**: なし。2026-11-28 の `summary.json` 82銘柄で、旧 JS の判定と新しい Python の判定が全件同じ（印が付くのは CEG の1銘柄、期末から151日で目安145日を超過）。STONKS の `results.json` 17銘柄で、保存済みの `stale` と再計算が全件同じ。前後の一覧（銘柄・前・後）は差が0件なので表にしない。
- **変わる点（時点）**: EPS の印は、以前は画面を開いた日で判定し、今は EPS ANALYZER の実行の日（月曜の定時・手動実行）で判定する。印が付く日が最大で次の実行まで遅れる。
- Playwright（Chromium、`docs/` を `/On-a-journey/` で配信）で EPS 画面を確認: 82行・印1（CEG）・見出しの日数・表のツールチップ「期末から151日。目安145日を超過」。変更の途中で見出しの説明が削除した定数 `STALE_PERIOD_DAYS_10Q` を参照して表が出なくなる不具合があり、Playwright で見つけて直した。STONKS 画面は表示（35行）・エラーなし（404 は RKLB・ZS の TANUKI の `latest.json` が無いだけで、今回の変更と無関係の既存のもの）。
- 検出式は「判定の定義」（`def is_stale_period`・`function …stalePeriod…`）だけにし、既知の一覧から外した。同じ判定が別の場所に戻れば NG-INV-3 になる。SEC の取り込みの遅れの警告（CHECK-60・System Health [M]）は `freshness.py` を呼んでいるだけ、`parser._freshness` は候補の並べ替え、TAIL の `_updateReviewStaleness` はレビューのログの古さで、いずれも別の規則。

### 6-3 デッドコードの削除（5-3 の A と B のうち、parser・MACRO PULSE に関係しないもの）
- 関数19件（約190行）: 5-3 の A の16件（`fmt_md`・`signed`・`needs_quarterly_update`・`update_quarterly_run_state`・`get_tickers_by_flag`・`check_m/n/o/p`・`fetch_spy_qqq`・`format_for_prompt`・`_calc_yoy_text_stage2`・`_lookup_layer2_value`・`get_diluted_shares_from_facts`・`available_tickers`・`create_calculator`）＋ B のうち `check_j_workflow_runs`（テストは本体の `_check_j` を直接呼ぶ形に）・`safe_yf_history`（テスト3件も削除）・`calc_hindenburg_active`（テスト4件のクラスも削除）。
- ファイル: `common/sec_data/newfield_q4_cutoff_check.py`（217行）。〔削除済み 2026-11-29（この文書を書いた 11-28 の時点では存在した）〕
- 残した: `us_federal_business_days_add`・`step_rules.check_table`・`value_freshness.stale_names`（MACRO PULSE の入力・共通部品。手順55c の後）、`migrate_market_data_latest.py`・`migrate_market_data_comments_history.py`（移行は済んでいて `--check` が0件。ただし MARKETPULSE-REVIEW-EPIC-1 の確認〔手順55c〕とテストが絡むので、手順55c の後に）、`tools/sim/parser_l3`（段2 で削除。最後の版は 08df0cf425^ にある） の3本（段2a の確認の後）。

### 6-4 今日の終業の数（11-28 の最終）
| 数 | 昼の前（`4f9723d2a9`） | 最終 |
|---|---|---|
| 二重実装の規則 | 14 | **11**（6・5・3） |
| Python の行数 | 78,939行・179ファイル | **78,362行・177ファイル**（−577行・−2ファイル） |
| ワークフローの本数 | 21 | 21 |
| 読み手の決まっていない出力 | 0 | 0 |

## 7. 2026-11-29（手順55c の合格の後。MACRO PULSE の分）

手順55c（MACRO PULSE の週次の確認）は合格し、MARKETPULSE-REVIEW-EPIC-1 を移設した（BACKLOG_DONE）。そのうえで、6-3・5-2 で「手順55c の後」にしていた分を片づけた。1件ずつ commit を分け、画面は Playwright（スコア・局面・カード8枚・ティッカー・REGIME・LAYER 1・各 id の表示・`computeCurrentScore()` の結果）を前後で比べて差0。

| 件 | 内容 | 結果 |
|---|---|---|
| デッドコード | `us_federal_business_days_add`・`step_rules.check_table`〔検査はテストの中へ〕・`value_freshness.stale_names`、`migrate_market_data_latest.py`・`migrate_market_data_comments_history.py`（`--check` で移行済みを確認: 198エントリ・旧キー0・食い違い0／trail の作り直せないもの0）とそれだけを読むテスト | 済（`d4ce132f75`） |
| 10 JSON の書き込み | `common/json_io.py::atomic_write_json` の1か所。両方の fetcher は別名 `_atomic_write_json` で呼ぶ（実装は同一） | 済（`cc733ce36c`）。一覧のスクリプトに「段階のフォルダの外の共通の部品」（`LAYER_EXTRA_FILES`）を足した |
| 12 段階の信号の表 | 表の正は `common/step_rules.py::MACRO_SIGNAL_STEPS`。`05_main.py` の `run()` が `data/05_signal_steps.json` を書き、画面は読む（写しを削除） | 済（`b4e177b2c6`） |
| 13 MAC-11 | ティッカーの10Y-2Y（INVERTED/FLAT/NORMAL）の境目 -0.2/0.5 も同じ JSON（`ticker_yc`、正は `TICKER_YC_LABELS`） | 済（同上） |
| 14 MAC-20 | LAYER 1 と REGIME バーが `fetchLatestFedContext()` の1か所（`record_date` が最大の行）を読む。`05_fed_context.csv` は record_date 順・重複なしで表示は同じ | 済（`a31fd14554`） |
| 11 景気後退リスクの点数 | **止めた**。画面の `computeScoreAsOf()`（過去日）は段の表と別の折れ線で、Python と過去日のスコアが13日中12日で1〜4pt違う（11-21: 35 と 32、08-29: 27 と 31、01-05: 44 と 42）。画面を読むだけにすると過去の表示が変わる | 決めてほしい（BACKLOG の道①②③） |

注意:
- 規則12 の「画面の補間の式（`rampScore`・`stepSignal`）」は、表の写しではなく計算の式として画面に残る。`tests/test_step_rules.py::test_js_ramp_matches_python_ramp` が Python と全指標・格子の点で一致を検査する。一覧の検出式（`step_signal`）は「表の定義」だけに絞った。
- 前の commit（規則10）の途中で、一覧のスクリプトが段階をまたぐ解決のキャッシュを共有するため、マクロデータ層の出力が欠けて rcc が NG-INV-1 を出した。b4e177b2c6 で、共通の部品の書き込みを段階のファイルの呼び出しだけに絞って直した（rcc NG 0）。
- `.gitignore` が `macro-pulse/data/*` を除外していたため、`05_signal_steps.json` の例外を足した（足さないと CI が新しいファイルを `git add` できない）。

### 7-1 今日の終業の数の変化

| 数 | 変更前（`3367cea144`） | 変更後 |
|---|---|---|
| 二重実装の規則 | 11 | **7**（10・12・13・14 を一本化。11 は止めた） |
| Python の行数 | 78,369行・177ファイル | **78,221行・176ファイル**（−148行・−1ファイル。`migrate_*` 2本 −164 と `json_io.py` +27 ほか。数え方は tests・venv を除く追跡中の `.py`） |
| ワークフローの本数 | 21 | 21 |
| 読み手の決まっていない出力 | 0 | 0 |

## 8. 2026-11-29（続き）規則11（景気後退リスクの点数）を案 a で実装（※ 全期間の線が週次の39点だけになる点は、同日夜に §9 で直した）

Koichi さんの決定: Python が画面のスコア推移の全日の系列を書き、画面は計算せず読むだけにする。過去は作り直さない。

- **書き手**: `src/market/macro_pulse/05_main.py::update_score_history`（日次・週次の実行の最後に `run()` が呼ぶ）→ `data/05_score_history.json`（`basis`・`basis_start`・`points[{date, score, source}]`）。
  - 基準変更の線（`05_weekly_analysis.csv` で `basis` が入った最初の日 = 2026-11-28）より前: 週次の行に記録された値だけ（`source=recorded`）。記録の無い日は補間せず点を出さない。
  - 線から後: STEP-RULES-1 の値（`source=step_rules`。週次の行がある日はその値、無い日はその日の events から `_compute_current_score`）。一度書いた日は書き直さない。
- **読み手**: 画面の比較バー（3ヶ月前・2ヶ月前・前月末・先週）・カスタム比較・スコア推移のチャート・L3 スライダーは、`scoreRecordAsOf(asOf)`（その日までの最新の記録。7日より古ければ記録なし）で読む。画面の `computeScoreAsOf` の lerp の折れ線（8指標ぶんの閾値の写し）・`latestActualAsOf`・`latestDataDateBefore` は削除。
- **表示が変わる日**: `docs/architecture/SCORE_RECOMPUTED_VS_OLD_LINE_2026-11-29.csv（§9。§8 の一覧は取り下げた）`（8,451日: 同じ10・値が変わる29・点が消える8,412）。
  - 値が変わる29日は、すべて 2026-03-29〜11-21 の週次の記録の日（前の画面の値は lerp の再計算、後は当時の記録。差は −7〜+3pt。例 03-30: 30→24、05-26: 34→37、11-21: 35→33）。
  - 点が消える8,412日は、2000-01〜2026-03 の記録の無い日（約314日/年）と、2026-03〜11 の週次の記録の無い日。チャートは、1年・3年・5年・全期間とも、週次の記録の点（2026-03-29〜の39点）だけになる（以前は全期間で8,440点）。
  - 比較バー（前の画面→後）: 3ヶ月前 26→22・2ヶ月前 28→27・前月末 28→27・先週 35→33（日付は最新の記録の日に）、カスタム 2026-06-30: 30（06-30 時点）→29（06-27 の記録）。
- **前後の確認**（Playwright。前＝`HEAD` の画面、後＝新しい画面）: 最新のスコア 37・局面 踊り場・縦線（2026-11-28 の「判定の基準を変更」）・スコア推移（39点）・エラー0。ブラウザ検査 `browser_checks/check_macro_pulse.py` は記録を読む形に直し、72 一致・0 不一致（D-02 の1件は判定不能のまま）。
- **残る二重**: 現在の8指標カード・ヘッダーの点（`computeCurrentScore()`、段の表で画面が計算。ヘッダーの点は週次の記録を優先）。一覧の検出式 `recession_score` はこの関数で2ファイルを数える。二重は 7 のまま。
- `.gitignore` に `05_score_history.json` の例外を足した（`macro-pulse/data/*` の除外のため）。

## 9. 2026-11-29（夜）規則11の直し: 全期間の線を戻す・現在のカードも Python が書く（二重 7→6）

§8 の実装は、Koichi さんの決定どおり「記録の無い日は点を出さない」にしたため、スコア推移の線が週次の記録の39点だけになり（以前は2000年から8,440点）、全期間の線が無くなった。次のとおり直した。

- **`05_score_history.json` の中身**（`05_main.py::update_score_history`。約1.5秒、205KB。1行にまとめて書く）
  - `points`＝当時の判定の記録（週次の記録の日。基準変更の線〈2026-11-28〉より前は旧基準の値、後は STEP-RULES-1）。作り直さない
  - `recomputed`＝再計算の参考値。過去の指標データから**全日**のスコアを今の基準（STEP-RULES-1）で計算し直した系列（1996-01-19〜、11,273点）。毎回 events から計算し直す。各日はその日までに公開済みの行だけで計算する（先読みしない）
  - `current`＝現在の8指標（値・観測日・トレンド・重み・点数・段の名前）とスコア。画面のカードとヘッダー（集計スコアは週次の記録を優先）が読む
- **計算の1本化**: `build_score_index`（events から8指標の索引を1回作る）と `score_from_index`（1日分の計算）を作り、`_compute_current_score` は両方を呼ぶだけにした。以前の実装と、180の日付（最近60日＋1996年以降のランダム120日）で結果の dict が完全に一致（差0。指標の値・観測日・トレンド・点数・局面）。1日あたり約45マイクロ秒（以前は約1秒）。テスト `tests/test_score_history.py` は、素朴な実装（行を全部見る）と索引の実装を、改定値・known_at・読めない行を混ぜた合成データで365日すべて比べる。
- **画面**（`index.html`）: 線＝再計算の参考値（全期間）、点＝当時の判定の記録（橙の丸）。凡例「今の基準で再計算した参考値（線）／当時の判定の記録（点）」・ツールチップ（その日の再計算の値と、記録があればその値と基準）・縦線「判定の基準を変更」（2026-11-28）。比較バー・カスタム比較は、その日に記録があれば記録の値、無ければ再計算の参考値を使い、日付の横に「· 当時の記録」「· 再計算の参考値」と表示する。L3 スライダーも同じ。画面の `computeScoreAsOf` は `readScoreAsOf` に改名し、計算はしない。
- **現在の8指標カード**: `computeCurrentScore()` を廃止し、`buildScoreCards()`（`current` を読むだけ）にした。カードの名前・先行性・説明・閾値の表示・値の書式だけが画面に残る（`CARD_META`）。画面の `SCORE_MIN_WEIGHT` も削除（テストが「持たない」ことを検査）。
- **前後の確認**（Playwright）: 修正前の画面〔§8 の状態〕と修正後で、カード8枚・ヘッダーのスコア・局面・ティッカー・REGIME・各 id の表示・カードの計算結果（点数は小数まで）が**差0**（50項目）。全期間のチャートは線11,273点＋点39個、縦線は 2026-11-28 の1本、最新のスコア37・局面「踊り場」、エラー0。ブラウザ検査 `check_macro_pulse.py` 72一致・0不一致。
- **前の画面（lerp）の線と、新しい再計算の線の差**（前の画面が出していた8,440日。新しい線はそのすべての日に値がある。一覧は `docs/architecture/SCORE_RECOMPUTED_VS_OLD_LINE_2026-11-29.csv`）:
  - 差（新−前）の絶対値: 平均 2.24pt・中央値 2pt・最大 9pt。0pt 1,106日・1pt 2,255日・2pt 2,006日・3pt 1,176日・4pt 901日・5pt 以上 1,002日（11.8%）。2pt 以内が63.6%。符号の平均は +0.05pt（偏りなし）。局面（30/52/70の境目）が変わる日は 1,168日（13.8%）。
  - 差が大きい日: 2022-06-10（43→34、−9）、2006-01-27・01-31（39→31、−8）、2007-03-29（40→32、−8）、2015-10-22・10-23・10-28（47→55、+8）、2000-07-20（50→43、−7）、2000-08-11〜14（53〜54→46〜47、−7）、2001-07-18（58→51、−7）、2003-02-22〜25（44→51、+7）。
  - 年別の平均差は 1.1〜3.0pt（2004年が最小・2007年と2013年が最大）。原因は、前の画面の過去日が段の表と別の折れ点（lerp）を使っていたため。新しい線は常に今の段の表（STEP-RULES-1）。
- **二重の規則**: 一覧の検出式で `recession_score`（景気後退リスクの点数の計算）が Python の1ファイルになり、MACRO PULSE の二重は 0。全体 7→6（残り: 1 Q4の逆算・2 提出日の選び方・4 TTM・7 upside のしきい値・8 β・WACC・9 FCFの基準の選び方）。
- **System Health Check（03:50Z）の失敗**: 失敗した段は「Run System Health Check」。ジョブ内のチェックはすべて動き、Overall が ⚠️ WARNING（問題3件）のため、終了コードが重大度（⚠️→1）になって失敗と数えられる（`common/system_health.py` の終了コードは全項目の重大度の最大。2026-10-11 の SYSHEALTH-SEVERITY-MISMATCH-1 の設計）。11-23 から毎日 failure（11-22 までは success）。3件: [K] TickerAudit「⑥同期漏れ: cik_lookup のみ14件（BBAI・FCX・KULR…）」＝11-23 に UNIVERSE-REBALANCE-2026Q4-1 で `status=retired` にした14銘柄が monitor_tickers.yaml に無く cik_lookup.csv にある（`status=retired` を除外していない。想定された状態の誤警告）、[M] SecFreshness「SEC_LAG 14日超 CEG（20日）」（CEG の取り込みが遅れている。11-24 に15日で始まり、日ごとに増えている。原因は未調査）、[P] ExternalChange「8件検知（新しい件3）」（11-23 に RCAT の stock_based_compensation のタグの切り替えで始まり、11-25 に COHR が加わった。確認済み台帳に未登録）。直すのは報告の後。

## 10. 2026-11-29（夜）System Health の3件と、6日間気づけなかった件

System Health Check は 11-23 から毎日 failure（終了コード＝全体の重大度で、⚠️ が1つでもあれば 1）。11-29 の3件を1件ずつ調べた。

### 10-1 [K] TickerAudit（直した）
`status=retired`（と `provisioning`）の14銘柄は monitor_tickers.yaml に無くて正しいのに、cik_lookup.csv にあるため「⑥同期漏れ: cik_lookup のみ14件」を毎日出していた。登録簿の側の定義（`common/sec_data/tickers.py::_INVALID_STATUSES`）で retired・provisioning を除いて比べるようにした（cik_lookup.csv の行は消さない）。テスト `tests/test_system_health_ticker_audit.py::TestRetiredNotCounted` を2件足した（retired・provisioning は数えない／active の取りこぼしは今までどおり検知）。手元の実データで ✅ 該当なし。

### 10-2 [M] CEG の SEC データの遅れ（読み取りだけ。直していない）
- **EDGAR の申告**（submissions API、読み取り）: CEG（CIK 0001868275）の **10-Q（期末 2026-09-30）は 2026-11-09 に提出済み**（accn 0001868275-26-000119、XBRL あり〈isXBRL=1〉。同日に 8-K も提出）。手元の submissions.json も同じ。
- **落ちている場所**: 取り込みの途中ではなく、**SEC の companyfacts API に、この申告の数値がまだ1件も入っていない**。companyfacts（CIK1868275）は提出日の最大が 2026-08-06・期末の最大が 2026-06-30 で、accn …-26-000119 の事実が0件。companyconcept（Revenues）も同じ。frames（CY2026Q3 の売上の2つのタグ。1,542社・2,183社）にも CEG が無い。SEC_Data_Update は submissions で提出を検知し、company_facts を取り直しても入っていないため `SEC_LAG`（case b「提出はあるが companyfacts に入っていない」）に分類している（`freshness.py` の設計どおり。直近の実行は 11-22 18:43 UTC success）。タグ・期の判定・取得の失敗は関係しない。
- **他の銘柄**: 84銘柄の最新の 10-K/10-Q の提出日を live の submissions と手元の company_facts の最大 filed で比べると、手元より新しい提出があるのは CEG（11-09）と ADSK（10-Q 11-25 提出。11-22 の実行の後なので、提出から4日で通常の次の日曜の取り込み待ち）だけ。`_freshness.json`（11-22）も SEC_LAG は CEG の1件だけ。ESTC・INTU・RCAT（11-16〜20 提出）は REFRESHED で、提出から数日で反映された。**同じ原因で遅れている銘柄は他に無い**（CEG だけ20日）。
- **理論株価・判定への影響**: CEG の TANUKI（`latest.json`、計算 2026-11-28）は Layer3 の最新が 2026-06-30 期（`fcf_ttm_end`）。理論株価 $28.06・割安度 −88.2%・判定 WATCH・funda 65・timing 40。画面には `earnings_pending`「最新の決算（11-09 発表）は未反映。次の取り込みは日曜」が出ている。9月期が入ると TTM が 2026-09-30 に進む。判定がどう変わるかは取り込み後でないと分からない。
- 次の SEC_Data_Update は 11-29（日）の夜。SEC 側が反映すれば自動で解消する。反映されないまま続くなら、30日（11-09 + 30 = 12-09）で [M] が CRITICAL になる（`SEC_LAG_CRITICAL_DAYS`）。（読み取りには SEC の公開の API を、連絡先を含まない汎用のクライアント名で呼んだ。sec.gov の本体のページは 403。）

### 10-3 [P] ExternalChange の新しい3件
| 件 | 検知 | 確かめたこと | 影響 | 処置 |
|---|---|---|---|---|
| RCAT SBC のタグ切り替え（AllocatedShareBasedCompensationExpense→ShareBasedCompensation、0.47倍） | 期末 2026-09-30 | どちらのタグも9か月累計が 12,229,000 で同じ（切り替えで値は変わらない）。四半期は累計の差で Q1 4.82M・Q2 5.04M・Q3 2.37M。TTM 15.5M＝Q4'25 3.31M＋Q1〜Q3 と一致 | なし。SBC は最大EPS・RICE の表示だけで、理論株価・判定に入らない（FCF 推定は使っていない〈`fcf_estimation.applied=false`〉） | **台帳に登録**（理由つき） |
| COHR D&A のタグ切り替え（Depreciation+AmortizationOfIntangibleAssets→Depreciation、0.55倍） | 期末 2026-09-30 | 生の XBRL で最新の期の償却費が Depreciation（77.7M）だけに見えた見かけ。Layer3 の D&A は 132.9M（前の期 126.0M・その前 147.1M）で連続、TTM 546.2M（前年同期 538.5M）も連続 | なし。切り替えの前後で Layer3・TTM の値は同じで、D&A は FCF 推定の部品にしか入らず COHR は推定を使っていない | **台帳に登録**（理由つき） |
| CL=F の限月の欄（2026-11-24 が月の記号の無い「CL.NYM」。前後の日は CLF27.NYM） | 11-24 の日足 | 11-24 の行は `contract_close` が無い。`apply_same_contract_change` が「CLF27.NYM→CL.NYM」を乗り換えと見なし、`method=excluded`（前日比 None）にした | **あり（Market Pulse の1日分）**: 11-25 06:33 JST のエントリで WTI原油が「限月乗り換え日」として段階1・2 の判定から外れた（raw の前日比 +1.65%）。翌日の 11-26 のエントリは同一限月の前日比 +1.99%（raw は +2.55%）を出した。TANUKI・HypeCore には無関係（CL=F は Market Pulse だけ） | **台帳に登録しない**。一覧で報告（直すのは報告の後） |

台帳 `config/external_change_acknowledged.json` は 14→16件（RCAT・COHR）。[P] は「新しい件1」（CL=F）が残る。

### 10-4 6日間気づけなかった件（事故として）
- **通知はされていた**: System Health は毎回 Discord に1行を送っている（実行ログに「Discord通知: 送信完了」。11-22〜11-29 の全回で確認）。内容は `🟡 System Health 日付: WARNING | SEC✅ … TickerAudit⚠️… SecFresh⚠️… ExtChange⚠️…`（`build_one_line`）。送り先は secret `DISCORD_WEB_HOOK` の指す1つのチャンネルで、実際の画面・届いた時刻はこちらからは見えない。ワークフローの定時は JST 08:30 だが、GitHub の schedule が遅れて実際の実行は 12:50〜16:00 JST ごろ（11-29 は 03:50 UTC＝12:50 JST）。
- **なぜ気づけなかったか**（見立て）: ①🟡（WARNING）で🔴（CRITICAL）ではなく、毎日ほぼ同じ文面（3件）で、新しい問題か続いている問題かが区別できない。②GitHub 上は11-23から毎日 failure だが、終了コードが「⚠️ が1つでもあれば 1」の設計（SYSHEALTH-SEVERITY-MISMATCH-1）のため、問題が小さくても「失敗」と数えられ、失敗が日常になった（11-22 までは success）。③[K] は誤警告（14銘柄の抹消の後の想定された状態）、[M] は SEC 側の反映待ち、[P] は台帳への登録待ちと、どれも「すぐ直す物」ではなく、誰も直さないまま続いた。
- **通知の経路の案**（実装はしていない。決めてほしい）: (a) 継続日数を持つ（前日の結果を `_health_history.json` に残し、「⚠️ 3件（6日連続）」と出す。新しい件は 🆕 を付ける）。(b) ⚠️ が3日続いたら全体を 🔴 に上げる（誰も直していない問題の昇格）。(c) 終了コードは 🔴 だけ 1 にし、⚠️ は 0（job success）にする。GitHub の失敗は本当の失敗の時だけ鳴る。(d) 失敗の通知（GitHub の Actions の失敗メール・Discord）の宛先と、確認の担当・期限を決める（[K]・[M]・[P] は「台帳に登録するか、直すか」を期限つきでBACKLOGに）。

## 11. 2026-11-29（夜）System Health の通知の直しと、CL=F の限月の誤判定の修正

### 11-1 System Health の通知（6日間気づけなかった事故への対応）
- `common/health_history.py`（新）＋ `common/_health_history.json`（毎日記録）＋ `config/system_health_acknowledged.json`（確認済みの台帳。[P] は既存の `external_change_acknowledged.json`）。
  - **a** 問題ごと（項目の文字。[P] は台帳に無い新しい件を1件ずつ）に最初に出た日・連続の日数・🆕（前の実行に無い問題）を記録し、Discord の1行に「⚠️ 3件（うち 🆕 1件、最長6日連続）」を出す。項目の欄にも「（🆕）」「（N日連続）」を付ける。
  - **b** 台帳に無い ⚠️ が3日続いたら 🔴 に昇格（その項目の絵文字・全体の重大度が🔴）。台帳に入れた問題は数えず昇格もしない（⚪「確認済み」。`review_by` を過ぎたら効かない）。
  - **c** 終了コードは🔴があるときだけ1（⚠️だけなら0）。
  - **d** `CLAUDE_CODE_START.md` に「毎朝の確認」を足し、最初に「System Health の最新の結果（`_health_history.json`）を読み、🔴・🆕・3日以上続く ⚠️ を報告する」を置いた。
- `System_Health.yml`: `--write-history` で記録を書き、`if: always()` の別のステップで `common/_health_history.json` を commit・push（`contents: write`。🔴で終了コード1でも必ず記録する）。手元の実行は読むだけで書かない。
- 記録の最初の値（11-23〜11-29）は実行ログから復元した（K＝11-24〜、M＝11-24〜、[P] の RCAT＝11-23〜・COHR と CL=F＝11-25〜）。
- **今出ている問題の見え方**（手元の実データ、記録の日付 11-29）: 今夜の最初の実行では、[M]（CEG の SEC_LAG、11-24 から6日連続）と [P] の CL=F の件（11-25 から5日連続）が「3日以上続く ⚠️」として🔴に昇格し、`🔴 System Health 日付: CRITICAL | 🔴 2件（うち 🆕 0件、最長6日連続） | …` と出て、終了コードが1になる設計。CL=F は下の修正で閉じたので、最初の実行では [M] だけが🔴になる見込み。CEG が SEC に反映されない間は🔴が続く（直す物ではなく待つ物なので、確認した上で `config/system_health_acknowledged.json` に理由と期限〔例 12-09〕つきで登録するかを決める）。
- テスト: `tests/test_health_history.py` 11件（🆕・連続の数え方と途切れ・3日で🔴・2日は⚠️のまま・台帳の件は数えず昇格しない・期限切れの台帳・[P] は1件ずつ・記録の書き方と45日・終了コード・Discord の1行）。既存の `tests/test_system_health_workflow_monitor.py` の終了コードの期待を 0/1 に直した。

### 11-2 CL=F の限月の誤判定（[P] の CL=F の件を閉じた）
- **判定**（`collect_and_send.py::apply_same_contract_change`）: 限月の欄に月の記号が無い値（「CL.NYM」）は乗り換えと判定せず、前日の限月のままとして扱い、印 `contract_unverified` を付ける（値・前日比は変えない）。前日の欄が月の記号の無い値のときは、さらに前の行（直近8件）にさかのぼって月の記号のある直近の限月と比べる（本当の乗り換えは検知し続ける）。テスト3件。11-25 のエントリ（`market_data.json`）は過去の記録なので書き換えていない。
- **11-24 の行**（`daily/` の CL=F のファイル）: `contract` を `CL.NYM`→`CLF27.NYM` に、`contract_close`＝82.05・`contract_prev_date`＝2026-11-23・`contract_prev_close`＝80.17 を足した（`correct_daily_rows`、reason=`manual`、`_corrections` に前の値と理由を記録）。根拠: Yahoo の今の値（`CLF27.NYM` の日足: 11-23＝80.17・11-24＝82.05〔CL=F の同じ日の終値と一致〕・11-25＝83.68）と、前後の行の限月（11-23・11-25 とも `CLF27.NYM`）。値（open・high・low・close・volume）は変えていない。
- **ほかの先物（限月を記録し始めた日以降〔CL=F・GC=F は 2026-09-29、ES=F・NQ=F・NIY=F は 10-01〕の全期間で、月の記号の無い限月の行を数えた）**: CL=F 1行（11-24〔直した〕）、ES=F 1行（10-30「ES.CME」）、NQ=F 1行（10-30「NQ.CME」）、GC=F 0行、NIY=F 0行（台帳にあった 11-09 の「NIY.CME」は今は月の記号つきで 0行）。ES=F・NQ=F の2行は確認済みの台帳にあり、Market Pulse が限月を扱うのは CL=F・GC=F だけで影響は無い。同じ形で直すかは決めてほしい（直す場合は Yahoo の `ESZ26.CME`・`NQZ26.CME` の10-30 の終値で確かめてから）。
- [P] ExternalChange は「8件検知（確認済み7・新しい件0）」になり、CL=F の件が閉じた。

## 12. 2026-11-29（深夜）Discord の送信の1か所・CEG の台帳・ES=F/NQ=F の限月

### 12-1 Discord の送信を `common/notify.py` の1か所に（手元の実行で送らない）
- **事故**: 11-29、手元で `common/system_health.py` を動かしたとき、手元の環境変数 `DISCORD_WEB_HOOK` で本物の Discord に確認前の仮の結果が2通飛んだ。
- **洗い出し**（`DISCORD_WEB_HOOK`・`DISCORD_WEBHOOK` を読んで送る処理）: ①`common/sec_data/audit.py::post_discord`（System Health・`update_notify.py` も共用）②`beta_fetcher.py::post_discord` ③`score_watcher.py::post_discord` ④MACRO PULSE `05_main.py::send_discord`（requests）⑤TAIL `edgar_rss_monitor.py::send_discord`（環境変数名 `DISCORD_WEBHOOK`）。5つが別々で、どれも「環境変数があれば送る」だった（audit の main だけは 2026-10-02 から自前で `GITHUB_ACTIONS` を見ていた）。
- **決まり**（`common/notify.py`）: 送るのは GitHub Actions の中（`GITHUB_ACTIONS=true`）か、明示の `--notify` を付けた実行のときだけ。それ以外はスキップして標準エラーに出す。送る処理（urllib・User-Agent・エラー表示〈URL は出さない〉）は `post_discord(message, env_name=…)` の1つだけ。上の5つは薄い入口になり、各 `main()` の先頭で `consume_notify_flag()`（`--notify` を argv から取り除いて送信を許す）を呼ぶ。System Health の「Discord通知:」の表示は「手元の実行のため送らない」と理由を出す。
- テスト `tests/test_notify.py` 12件（手元は送らない・Actions の中は送る・`--notify` は argv から取り除かれて送る・環境変数名・本文が空・5つの入口がすべて同じ関数を通る・Discord に POST する処理が `common/notify.py` 以外に無い）。`GITHUB_ACTIONS` と `DISCORD_WEB_HOOK` の有り無しの3通りで通ることを確認。
- 手元の確かめ: `DISCORD_WEB_HOOK` を（届かない）ダミーの URL にして `system_health.py` を動かすと「手元の実行のため送らない」、`--notify` を付けると送ろうとする（ダミー先なので届かない）。

### 12-2 CEG の [M] を台帳に登録
`config/system_health_acknowledged.json` に key `M`・review_by 2026-12-09 で登録（理由: 9月期の 10-Q〈11-09 提出〉が SEC の companyfacts API に未反映。取り込み側の問題ではない）。手順55b ⑫に「入っていれば 11-30 朝に台帳から外す」を追記。**台帳が止めるのは ⚠️ だけ**にした（元から🔴の問題は台帳があっても🔴のまま。12-09 に [M] が CRITICAL になれば🔴）。key は項目の文字なので、[M] のほかの ⚠️ も review_by まで止まる（台帳の comment に書いた）。

### 12-3 ES=F・NQ=F の 2026-10-30 の行の限月
CL=F の 11-24 と同じ手順で直した。先に Yahoo の今の値で確かめた: `ESZ26.CME` の 10-30 終値 7614.0・`NQZ26.CME` の 28534.0 が、それぞれの行の終値と一致（10-29 終値 7754.25・29562.0）。`contract` を `ES.CME`→`ESZ26.CME`・`NQ.CME`→`NQZ26.CME` にし、`contract_close`・`contract_prev_date`（10-29）・`contract_prev_close` を足した（`correct_daily_rows`、reason=`manual`、`_corrections` に前の値と理由）。値（open・high・low・close・volume）は変えていない。限月を記録し始めた日以降で月の記号の無い行は、全銘柄で 0 行になった（`contract_anomalies()` が0件）。確認済みの台帳の ES=F・NQ=F・NIY=F の contract の行は記録として残す。

## 13. 2026-11-29（深夜、続き）System Health の台帳を「項目＋対象」の単位に・手元の定時の処理の確認

### 13-1 台帳の単位（`M:CEG`）
- **問題の単位**（`common/health_history.py::problem_keys`）: 結果に `targets`（{対象: 重大度}）がある項目は「項目:対象」を1件ずつ記録する。今は [M]（`_check_m` が銘柄ごとに返す: SEC_LAG の30日超は🔴〈2〉・14日超は⚠️〈1〉、FETCH_FAILED・FAILED の銘柄、銘柄ではない「全銘柄の実行が古い・記録なし」は `M:_run`）。[P] は台帳に無い新しい件を1件ずつ（`P:kind:ticker:match`）。対象が無い項目は項目の文字だけ。継続日数・🆕・3日で🔴は、この単位ごとに数える。
- **台帳**（`config/system_health_acknowledged.json`）: key は「項目:対象」（`M:CEG`＝CEG だけ）か、項目の文字（`M`＝その項目のすべての対象）。**CEG の登録を `M` から `M:CEG` に直した**（review_by 2026-12-09 のまま。手順55b ⑫の「台帳から外す」も `M:CEG`）。記録 `common/_health_history.json` の復元した初期値も `M`→`M:CEG` にそろえた。
- **テスト**（`tests/test_health_history.py` に7件）: CEG を台帳に入れても同じ [M] の別の銘柄（KO）は止まらず3日で🔴に上がる／全部の対象が台帳なら項目は静か（⚪）／項目だけの key はすべての対象を止める／台帳済みの項目に新しい銘柄が出れば🆕で数える／対象ごとの重大度を保つ／`_check_m` が銘柄ごとの対象を返す（CEG 20日＝⚠️・KO 59日＝🔴）／リポジトリの台帳は `M:CEG` だけ。
- **[P] の台帳**（`config/external_change_acknowledged.json`）は**もともと対象ごと**（kind・ticker・match の組）なので、形は変えていない。health_history の [P] のキー（`P:kind:ticker:match`）も同じ組。
- 補足: [M] には、SEC_LAG の提出を銘柄＋accn で確認済みにする別の台帳（`config/warn_acknowledged.json`、WARN-60）もある。そちらは判定そのものから外す（継続日数・昇格の仕組みとは別）。今回の `M:CEG` は継続日数・昇格を止める台帳。

### 13-2 手元で定時に動く処理（GitHub Actions の外）の確認
- **Windows のタスク スケジューラー**（Microsoft 以外のタスク12件）: OneDrive・Google Chrome・Windows の標準の系統は無関係。関係しうるのは次の4つだけ。
  - `FG_Level2_Entry`・`FG_Level2_Monitor`・`FG_Level2_Signal`（AutoTrade。`C:\Users\shigi\AutoTrade\fg_level2\trader.py --entry` など）: **3つとも無効（Disabled）**。リポジトリ `On-a-journey-git` のコードは呼ばず、`common/notify.py` の5つの入口も使わない。ただし AutoTrade の中に独自の Discord 送信（`fg_level2\notify.py`、環境変数 `DISCORD_WEB_HOOK`、`config.json` の `discord_webhook_env`）があり、**有効にすれば手元の定時の実行から本物の Discord に送る**（本番切替の後はそれが意図）。これはこのリポジトリの外なので触っていない。
  - `SaveFlowDaily`（`C:\Users\shigi\Documents\moomoo-test\save_flow_daily.py`、有効）: Discord への送信なし・リポジトリのコードも呼ばない。
- **ほか**: スタートアップは `moomoo OpenD.lnk` だけ、レジストリの Run は OneDrive・SecurityHealth・Realtek だけ、常駐の python のプロセスは無し、Claude Code の hooks は無し、リポジトリの git hooks は無し。
- **結論**: `common/notify.py::post_discord` の5つの入口（audit・β更新・判定の変化・MACRO PULSE・TAIL の RSS。System Health・update_notify は audit 経由）を使う、GitHub Actions の外の定時の処理は**無い**。`--notify` を足す設定は不要。
