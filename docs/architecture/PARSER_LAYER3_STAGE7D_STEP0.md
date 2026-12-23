# PARSER-LAYER3-SINGLE-SOURCE-1 段7d STEP 0（読み取りと試算だけ。2026-12-23）

親: `PARSER_LAYER3_STAGE7_STEP0.md`（§5.5・§6）・`SEC_CHECK_LOGS_STEP0.md`。コード・データの変更は無い（削除は作業ツリーでの試算だけで、`git checkout` で戻した）。

## 0. 要点

1. **消せる候補は 2,200 ファイル・2.33 MB**: 古い四半期 1,752（2.13 MB）・年次 36（24 KB）・検査ログ 412（180 KB）。凍結の `fixed_registry.json` は 7c で消え済み。`restricted_cash`・`insurance_reserves`・`bs_tag_sources` などのキーは**古い 1,788 ファイルの中にしか無く**、ファイルを消せば一緒に消える（別の削除は要らない）。parser が書く出力はもう無い（`parser.py` に保存・書き込みの関数は 0／43）。
2. **読み手は「古い年次 36」だけに実在する**。四半期 1,752 と検査ログ 412 は、コード・ワークフロー・画面・テストのどれからも読まれていない（検査ログは rcc の読み関数を 7c で外した後、コメント・文書の言及だけ）。
3. **試算（本番の入口、全銘柄）**: 理論株価が変わる 0・判定が変わる 0・HypeCore 出力の差 0。ゲートは pytest 3598 passed／4 skipped・audit 0・rcc NG 0。**rcc の WARN は 214→210**（WARN-INV-6b の読み手の無いキー `end_dates`・`insurance_reserves`・`resolution`・`restricted_cash` の4行が消える）。
4. **「全出力の変化 0」ではない。出力に出る変化が2か所ある**（どちらも古い年次ファイルを消したことによる）: ①**ELF の TANUKI のα（参考値）** 0.40391→0.40476（ROE 10年平均 9.617%→9.637%。`annual_2019.json` が `annual_2020.json` と同じ決算（2020-03-31）の重複で、10年平均に二重に入っていた。理論株価は変わらない）。②**CRWV の STONKS の年の列** 2022 が消える（`annual_2022.json` は上場前の1項目〈純資産だけ〉の殻。STONKS は 19 銘柄のうち CRWV だけ）。ALAB・GEV・RBRK も同じ型（読み手の `get_annual_range(5)` の件数が減る）が STONKS 対象外で出力は変わらない。
5. 作業ツリーが 2,200 ファイル（全体 56,815 ファイルの 3.9%）減る。ただし Pages の配信（`/docs`）には効かない（消す対象は `common/sec_data/data/` で配信の外）。`.git` は 1.9 GB のままで増減しない。
6. **7d は 7c-2 の印つきセルとも、ほかの段とも独立に進められる**（出力に出る2件を了承すれば）。

## 1. 消す候補（本数・大きさ）

数え方: 7c の書き手（`layer3_files.build_ticker`）で今作るファイルの集合を銘柄ごとに作り、ディスクにあるのに集合に無いものを「書き手が今は作らないファイル」とした（`layer3_files` は書くだけで消さないので、7c 前の parser の出力が残っている）。スクラッチパッドの `s7d/left.py`。

| 候補 | 本数 | 大きさ | 内訳 |
|---|---|---|---|
| 古い四半期ファイル（`quarterly_{年}Q{n}.json`） | **1,752**（73 銘柄） | 2,126,188 B | 期末が 2009〜2020 年。保持期間（約7年）より古い（2009: 34・2010: 88・2011: 144・2012: 166・2013: 175・2014: 158・2015: 177・2016: 179・2017: 198・2018: 197・2019: 205・2020: 31） |
| 年次ファイル（`annual_{年}.json`） | **36**（35 銘柄） | 24,297 B | 上場前の殻（1項目だけ。ALAB 2021・CRWV 2022・GEV 2021・RBRK 2022 ほか 30）と、保持期間より古い年（ADBE 2012・ELF 2014・CELH 2014・ONDS 2014 ほか）、ELF 2019（2020-03-31 の決算の重複）。件数の指示（39）は 7c 前の「ゆるめた数」で、今の書き手の集合では 36 |
| 検査ログ4種 | **412**（4種×103） | 179,712 B | `bs_identity_violations_log` 73,160・`fy_collision_log` 48,934・`fy_tag_mismatch_log` 52,618・`fye_boundary_collision_log` 5,000 |
| 凍結（`fixed_registry.json`） | 0 | — | 7c で廃止済み（残っていない） |
| 古いファイルの中のキー | （上の 1,788 に含まれる） | — | `bs_tag_sources`（1,669 ファイル）・`restricted_cash`・`insurance_reserves`・`end_dates`・`resolution`。今の書き手は作らない（`layer3_files.py` 冒頭に明記）。生きているファイル 3,185 には1つも無い |
| ほかに parser だけが書いていた出力 | 0 | — | `data/{T}/` の中身を型で数えた: `annual`・`quarterly`・`company_facts`・`submissions`・`bs_lines/`・`cf_lines/`（別の書き手）・`instance_facts` 30・`segment_review` 19・`*_legacy_*`（登録の補助）。parser 由来で残るのは検査ログ4種だけ。`share_unit_fix_log`・`spac_shell_detection_log` は以前に削除済みで、ディスクに無い |

合計 **2,200 ファイル・2,330,197 B**（4 KB 単位のディスク占有で 9,072,640 B）。`common/sec_data/data/` 全体は 672 MB（`company_facts.json` 103 本が 627 MB）で、論理サイズでは 0.35%。

## 2. 読み手の確認

方法: コード（`common`・`src`・`scripts`・`tests`）・ワークフロー（`.github`）・画面（`docs` の JS・HTML）・手順書・BACKLOG を grep し、さらに**読み手の関数の出力を消す前後で比べた**（103 銘柄、`s7d/cap.py`: `get_annual_range(5)`・`get_annual_range(100)`・STONKS の `load_annual_data(5)`・`get_net_cash`・`get_roic`・`get_net_debt`）。

### 2.1 古い四半期 1,752

読み手の一覧: `reader.get_quarterly(銘柄, 期)`（期を指定して読む。呼び出し元は期を決めて渡す）・`reader` の最新の四半期の取得（`quarterly_*.json` を並べて最新を選ぶ）・rcc の四半期の検査（CHECK-31 の再現ほか）・`SEC_Data_Update.yml` の Summary は**年次だけ数える**。消すファイルは期末が 7年より古く、最新の期ではない。**消す前後の読み手の出力の差は 0**（上の 6 種）。CHECK-31（ファイルの再現）は書き手の集合（今作るファイル）を見るので、古いファイルが無くなっても不一致にならない（rcc NG 0）。

### 2.2 年次 36

| 読み手 | 読み方 | 影響 |
|---|---|---|
| `reader.get_annual_range(N)`（`reader.py` 200〜216 行） | 年の新しい順に N 件 | ALAB・CRWV・GEV・RBRK は 5件に満たず殻の年が入っていた。N=100 の呼び出し（`reader.py` 455 行、最新年の次から最初の値のある年まで）は殻の年に届かない |
| STONKS `fetcher.load_annual_data(5)` | 新しい 5 年 | **CRWV の `years` が [2022〜2025]→[2023〜2025]**。画面（`stonks-silo/index.html` の `d.years`）は年の列を作るので、CRWV の 2022 の空の列が消える。ALAB・GEV・RBRK は STONKS の対象外 |
| TANUKI（`reader` 経由の ROE 10年平均） | 年次を並べて平均 | **ELF のα 0.40391→0.40476**（`annual_2019` が 2020-03-31 の決算の重複）。理論株価・判定は変わらない（α は P_t を掛けない参考値） |
| rcc の年次の検査（CHECK-26・27・46・12 ほか。`glob("annual_*.json")`） | 全年を走査 | NG・WARN の変化なし（殻の年・古い年は走査で拾われない） |
| `roic.py`・`execution_metrics.py`・`dcf_validity_checker.py`・`report_consistency_check` の最新年 | 最新の年次1つ | **届かない**（消す 36 のうち、年の新しさの順位が 1 位のものは 0。最小で CRWV 2022 の 4 位） |
| `SEC_Data_Update.yml` の Summary | `annual_*.json` の件数を表に出す | 件数が 36 減るだけ（表示のみ） |

STONKS・ROTCE・EPS の出力: STONKS は 19 銘柄を本番の入口（`pipeline.py`）で消す前後に回し（yfinance は同じ日の同じ取得）、差は **CRWV の `years` だけ**（ほかは取得時刻の欄のみ）。ROTCE・EPS・TAIL は Layer3（`build_ticker_store`）か最新の年次を読み、年次ファイルの古い年を読まない。

### 2.3 検査ログ 412

コード（`common`・`src`・`scripts`・`tests`）に**読み手 0**。grep に出る場所は全部コメント・文書:

| 場所 | 中身 | 直し方（7d） |
|---|---|---|
| `common/sec_data/rollback_failed.py` 9 行（docstring） | 戻すファイルの例に `fy_collision_log.json` | 例を `annual_*.json`・`quarterly_*.json` だけにする |
| `common/market_data/fetcher.py` 19・243 行、`common/macro_data/fetcher.py` 191 行、`dimension_aggregate_fetcher.py` 81 行 | 「`fy_collision_log.json` 型」と言い回しに使っている | 言い回しを変える（コードの動きは無関係） |
| `common/sec_data/parser.py`（段7eで削除済み） 2740 行 | コメント | 7e で parser ごと消える |
| `SYSTEM_MAP.md` 1247〜1287 行 | 検査・ログの説明 | 「廃止・削除済み」の注記に直す |
| `scripts/inventory/inventory_layers.py` の `UNREAD_KEY_NOTES`（ログのキー `computed_year`・`diff_base` ほか 7 個の注記） | 「残す（監査用）: 取り込みの検査ログ」 | 注記を消し、`build_output_inventory.py --layer sec` で一覧を作り直す。`docs/architecture/output_inventory/sec_layer.json` の `_check_bs_identity_violations` の行も同時に消える |
| `docs/architecture/SEC_CHECK_LOGS_STEP0.md`・`CLEANUP_CANDIDATES_2026-12-19.md`・`INV6B_UNREAD_KEYS_2026-11-28.md`・BACKLOG・BACKLOG_DONE | 経緯の記録 | 変えない（記録）。`SEC-CHECK-LOGS-READER-1` は 7d で完了にして BACKLOG_DONE へ |
| テスト | `tests/` にログを読むものは無い（`test_fy_collision_log_dedup.py` は 7c で削除済みで、`src/on_a_journey.egg-info/SOURCES.txt` に名前だけ残る） | 作業なし |

## 3. 消した場合の試算（本番の入口から。事例49）

方法: 作業ツリーで 2,200 ファイルを消し、(a) 読み手の出力を 103 銘柄で比べる、(b) TANUKI→HypeCore→TANUKI の読み合いを `tools/sim/sim.py chain` で全銘柄回して消す前と比べる、(c) STONKS を `pipeline.py` で 19 銘柄、(d) rcc・pytest・audit。比べる前後は同じ日・同じ commit（`3e1da96ae5`）。スクラッチパッドの `s7d/`。

| 項目 | 前 | 後 | 差 |
|---|---|---|---|
| 理論株価が変わる銘柄（101） | — | — | **0** |
| 判定が変わる銘柄 | — | — | **0** |
| HypeCore の出力（103 ファイル） | — | — | **0**（取得時刻の欄を除く） |
| TANUKI の出力（latest.json） | — | — | **ELF の α 7 項目だけ**（`alpha`・`alpha_uncapped`・`roe_10yr_avg`・`roe_used` と、検証欄の文言2つ・計算日時） |
| STONKS（19 銘柄） | — | — | **CRWV の `years` だけ**（取得時刻・株価の欄を除く） |
| 読み手の出力（`get_net_cash`・`get_roic`・`get_net_debt`・103 銘柄） | — | — | 0 |
| `get_annual_range(5)` と STONKS の `load_annual_data(5)` | — | — | ALAB・CRWV・GEV・RBRK の 4 銘柄（殻の年が1件減る） |
| rcc | NG 0・WARN **214** | NG 0・WARN **210** | −4（WARN-INV-6b: `end_dates`・`insurance_reserves`・`resolution`・`restricted_cash`） |
| pytest | 3598 passed・4 skipped（commit の直前） | 3598 passed・4 skipped | 0（消した状態で通る） |
| audit | exit 0 | exit 0 | 0 |

WARN は種類が増えず、4 行が減るだけ。ELF のα・CRWV の STONKS の年は、古い年次ファイルが**間違った入力を足していた**ものが直る方向（殻の年・同じ決算の二重）で、どちらも理論株価・判定には出ない。計算方法の変更の印（`method_change.json` の scope）は、**ELF の α と CRWV の STONKS の年**が出力に出るので、公開のときに scope を作るか決める（案: 理論株価・判定が不変なので scope は ELF 1 銘柄・CRWV 1 銘柄、`sim.py scope` で作る）。

## 4. リポジトリの大きさ

| | 前 | 後 |
|---|---|---|
| 追跡ファイル数 | 56,815 | 54,615（−2,200、−3.9%） |
| 消す分の論理サイズ | — | 2.33 MB（`common/sec_data/data/` 672 MB の 0.35%） |
| 4 KB 単位のディスク占有 | — | 9.07 MB（作業ツリーのクローン・チェックアウトの時間に効く。ファイル数が効く） |
| Pages の配信（`/docs`） | 変化なし（消す対象は配信の外） | 変化なし |
| `.git`（履歴） | 1.9 GB | 変わらない（履歴は消えない。新しい commit が削除を足すだけ） |

実質の効果は「ファイル数が減ること（チェックアウトと `git status` が軽くなる、grep の対象が減る、rcc の WARN の雑音が4行減る）」で、サイズの削減は小さい。復元の手がかり: 削除の commit のメッセージに「`git show <削除 commit>^:common/sec_data/data/{T}/{ファイル}`」と、書き手の集合の再現コマンド（`layer3_files.build_ticker`）を書く（段6の 301 本削除と同じ形）。

## 5. 7e（`parser.py` の削除）に残る作業

7c で書き手は parser から外れた。`parser.py` は 3,336 行・メソッド 43（保存・書き込みは 0）のまま残り、**読み手が3か所だけ生きている**:

| 作業 | 中身 |
|---|---|
| `revenue_tag_conflict_check.py`（188 行） | 銘柄の登録のとき `update.py` 39 行が `check_revenue_tag_conflict` を呼ぶ。中で `SECParser._extract_single_key()`・`_detect_fiscal_end_month()`・`XBRL_MAPPING["revenue"]`・`MERGE_ALL_TAGS_FIELDS` を使う。→ Layer3 の候補タグ（`fiscal_label.REVENUE_TAGS`・`sec_concept_definitions.json`）と期末日で引く関数に書き直す（約 80 行）か、Layer3 の `source_tag` の食い違いの検査に置き換える（売上の候補が複数タグで値が違う年の検知は Layer3 の `_merge_candidate_entries` が持つ）。書き直す場合は parser を使わず company_facts だけで動かす |
| `fye_change_candidate_scan.py`（168 行） | 手で動かす一覧のスクリプト（`SECParser` の `_detect_fiscal_end_month`）。ワークフロー・テストから呼ばれない。→ `fiscal_label.py` の `is_boundary_collision`・`anchors_far_apart` で書き直す（約 80 行）か、読み手が無ければ消す（`fiscal_label.py` 35 行が `MIN_CLUSTER_DISTANCE_DAYS` の同期を言及しているので、消すならそのコメントも） |
| `quarterly.py` の銘柄ごとの制限（`TICKER_RESTRICTIONS`、23〜291 行・13 銘柄） | **`layer3_builder.py` が唯一の読み手**（`_get_ticker_field_override`・`layer3_builder.py` 259〜340 行）。parser 廃止後も Layer3 の設定として残るので、名前（`TICKER_RESTRICTIONS`）・置き場（`quarterly.py`）・キー名（`PascalCase` の `exclude`・`approximate`・`note_discontinuous` と `*_concept`）を `layer3_builder.py` の語彙（snake_case の Layer3 フィールド名）に揃えて 1 つの設定ファイル（`config/` の JSON か `ticker_overrides.py`）に移す。見直す項目: HEI の `cash_concept`＋`cash_concept_fallback`（12-23 に追加。Layer3 の期ごとの優先順位マージで足りるなら固定を外せるかを原本で確認）、CPRT の `cash_concept`（同じ型）、SOFI の 3 固定、NVDA の複数のタグ（`cross_filing_tags`）、`note` 欄は文書に移す。固定を外すと値が動く銘柄があるので、試算は本番の入口から取る |
| parser の書き手のコードの範囲 | **保存・書き込みの関数は 0**（`_save_*`・`_write_*`・`json.dump`・`open(..., "w")` がいずれも無い）。ログ4種の保存関数 3 個＋恒等式検査（`_check_bs_identity_violations`）は 7c で `bs_identity.py` に移して消し済み。残る 3,336 行は抽出（`_extract_*`・`_parse_*`）と `XBRL_MAPPING`・年度バケツの処理で、**呼び手は上の2つの検査スクリプトと `__init__.py` の export だけ** |
| `common/sec_data/__init__.py` | `from .parser import SECParser` と `__all__` の `"SECParser"` を外す |
| テスト | `SECParser` を使うテスト 24 ファイル（`grep -l SECParser tests`）を書き換え・削除。parser の抽出の挙動を固定していたものは、Layer3 の同じ項目のテスト（`test_layer3_*`）に既にあるかを 1 つずつ見る |
| 文書・一覧 | `SYSTEM_MAP.md`（検査・parser の節）・`output_inventory/sec_layer.json`（parser の読み手の行）・`inventory_layers.py` の `IO_HELPER_BY_CALLER`・`preflight_check.py` の `XBRL_MAPPING` の言及・`quarterly.py` 324〜353 行のコメント（`parser.py::XBRL_MAPPING` を指している）・`layer3_builder.py` 1570 行のコメント（`parser.py::_backfill_operating_income`）を直す |
| 7e の見込み | 本番コード約 −4,000 行（`parser.py` 3,336＋2 スクリプト 356 − 書き直し 160）。出力の変化は 0 のはず（試算で確認）。`revenue_tag_conflict_check` の書き直しだけ、登録のときの検知なので画面・理論株価には出ない |

## 6. 7d の進め方（案）

1. 削除は 1 commit にまとめる: 2,200 ファイルの削除（書き手の集合の再現スクリプトを commit に添えず、メッセージに手順を書く）・`inventory_layers.py` の `UNREAD_KEY_NOTES` のログのキーの注記・`rollback_failed.py` の docstring・`SYSTEM_MAP.md` の注記・`output_inventory/sec_layer.json`・`.md` の作り直し。
2. ゲート3種（rcc は WARN 214→210 のはず）。
3. **公開**: データだけの削除なので `SEC_Data_Update` を回す必要は無く、kaihatsu への push で終わる。ただし TANUKI の ELF のα・STONKS の CRWV の `years` が次の定時の実行で変わる（2 項目、理論株価・判定は変わらない）。method_change の scope は ELF・CRWV の 2 銘柄（案）。
4. `SEC-CHECK-LOGS-READER-1` を完了にして BACKLOG_DONE へ移す。段7の線（BACKLOG の 7c-2 の項目）に 7d の完了を足す。
5. 判断が要るのは 1 点: 上の 4 項の ELF・CRWV の出力変化（古い年次ファイルの間違った入力が消える）を了承するか。了承しなければ ELF 2019・CRWV 2022 などの殻と重複の年次 36 だけを残して四半期 1,752 とログ 412 を先に消す（読み手に差が無い）。

## 7. 再現

スクラッチパッド `s7d/`: `left.py`（書き手が今は作らないファイルの一覧）・`keys.py`（キーが古いファイルにしか無いこと）・`cap.py`（読み手の出力の前後）・`del.py`（試算の削除）・`sz2.py`（大きさ）。比べる前後の読み合いは `tools/sim/sim.py chain d_base`／`d_del`、STONKS は `src/value/stonks_silo/pipeline.py`。削除は試算のあとに `git checkout -- common/sec_data/data` で戻し、作業ツリーの差は 0。

## 決定（2026-12-23）

ELF のα・CRWV の STONKS の 2022 の列は了承（古いデータの重複・上場前の殻が消える正しい変化）。1つの commit で消す。
