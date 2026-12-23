# PARSER-LAYER3 段7（parser の廃止）STEP 0

2026-12-19（読み取りと試算だけ。コード・データは変えていない）。ID `PARSER-LAYER3-SINGLE-SOURCE-1`（段7は `-1-7` の予定）。前提: `PARSER_LAYER3_REMAINING_STEP0.md` §6 の段7の行、`PARSER_LAYER3_STAGE6.md`。

## 0. 要点

1. parser が今もやっていることは 19 項目（§1）。**Layer3 に移った**のは値の置き換え（段1〜6）・粗利の補完・FCF の式・CapEx の規則・SPAC の年・年次の BS 定義。**まだ parser にしか無い**のは、年度ラベル（会計年度のキー）・営業利益の逆算（pretax 法）・CDNS/INTU の次元合算・凍結（fixed_registry）・年次の RPO・restricted_cash／insurance_reserves・`*_provenance` の印・検査ログ4種・`data_quality`。
2. 年次・四半期のファイルを **Layer3 だけで作る**と、そのままでは 28 銘柄の理論株価が動き、判定が 3 銘柄変わる（試算 v1）。原因を種類ごとに外すと、**16 銘柄・判定 LLY の 1 件・保有 SOFI +1.1% と SOUN −0.2%** まで減る（試算 v4）。残りは Layer3 の欠け（営業利益・現金のタグ）と、Layer3 にあって parser に無い値（ORCL など）で、段7の前に Layer3 側を直す仕事（§5・§6）。
3. 読み手が読む形（`bs`・`pl`・`cf`・`shares`・`other`・`period`・`form`・`ticker`・`*_provenance`・`data_quality`）は、書き手を Layer3 から作る形に**変えずにできる**。できない／直す読み手は 6 つ（§3）。
4. 凍結（`fixed_registry.json`、33 銘柄・285 銘柄年・5,835 セル）は、**要らなくなる**。5,835 セルのうち Layer3 と違うのは 414（残り 5,421 は同じ・丸め・Layer3 に行なし）、その 414 のうち 286 は「最初の申告の値」（段4の案B＝最新の10-Kの年だけ `val`、ほかは `first_val` の規則で再現できる）、128 は古い定義・粗い丸めの値（定義の違いは Layer3 が正）。台帳として残す意味があるのは `fact_overrides.json`（引用つきの事実）だけ（§2）。
5. 残りの確認: AVGO 2016・2017 の純資産は **Layer3 が正**（parser は非支配持分込み）。年次 RPO の 8 セルは、parser が原本と違うのが 5（ADSK・FLYW・AMAT・V・AMZN。うち Layer3 が正 2〈AMAT・V〉・Layer3 が欠け 2〈ADSK・FLYW〉・どちらも違う 1〈AMZN〉）、残り 3 は原本に記載の無い代用値の違い（§4）。`get_lt_debt_from_normalized` は Layer3 版（`get_long_term_debt_latest`）に寄せれば直る。
6. 段の分け方は 7a〜7e の 5 段（§6）。**7a・7b は出力 0（読み手に見える変化なし）**、7c で書き手を替え、7d・7e で消す。消せる見込みは本番コード約 4,800 行（足す分 700〜1,000 行）・年次ファイル 57・四半期ファイル 1,783・検査ログ 412・台帳 1。

## 1. parser が今やっていること

`common/sec_data/parser.py`（段7eで削除済み） 4,153 行（`SECParser`）。`parse_and_save` は「parser が作った値 → `quarterly_bs.replace_from_layer3`（四半期）→ `annual_layer3.replace_from_layer3`（年次）→ 保存」の順。

| # | parser のしていること | 行（概数） | 状態 | 試算の裏づけ（§5 の種類） |
|---|---|---|---|---|
| 1 | タグ候補（`XBRL_MAPPING`・`TANGIBLE_EQUITY_MAPPING`・`CONDITIONAL_CANDIDATES`・`cross_filing_tags`・`share_unit_fix`）から値を選ぶ（`_extract_values*`・`_collect_own_data_*`・`_extract_single_key`） | 約 1,400 | **Layer3 が別に持つ**（`layer3_builder.extract_field_raw_entries`・`_merge_candidate_entries`・`_apply_cross_filing_tags`・`conditional_candidate`）。値は段1〜6で Layer3 の `val` に置き換わり、年次 約 30,300 セル中 26,944 が一致 | 一致（same） |
| 2 | **年度ラベル**（`determine_fiscal_year`・アンカー日・52/53週・決算期変更。ファイル名 `annual_{年}`・`quarterly_{年}Q{n}` のキー） | 約 250 | **まだ parser だけ**。関数は `utils.py` にあり parser 非依存。年次 1,144 ファイルで一致（不一致 0）、四半期 1,988 のうち 1,961 一致（27 は fy タグ由来、10 銘柄） | 測定済み（§1.1） |
| 3 | 本人データ優先・FY 衝突・決算期変更の境界衝突の検知（`_own_override_is_safe`・`_is_boundary_collision`）と、そのログ3種 | 約 350 | まだ parser だけ。ログの読み手は rcc だけ（SEC-CHECK-LOGS-READER-1） | — |
| 4 | BS の整合: 器の会社の混在（`_resolve_bs_entity_mixing`）・純資産の同じ申告への合わせ・負債合計の恒等式逆算 | 約 400 | **移った**。SPAC は `basis_mix.shell_year_ends`（段6）、純資産は `_equity_ex_nci`、負債合計は `_derive_total_liabilities` | defn 16 セル（年次） |
| 5 | 粗利の補完（`_backfill_gross_profit_from_revenue_cogs`）・売上原価の整合 a〜e（`_align_*`・`_backfill_cost_of_revenue_via_tag_sum`） | 約 900 | **移った**（段6: Layer3 の年次の粗利・売上/原価/粗利は同じ申告） | 粗利 34・売上原価 2 が Layer3 に無い（drop） |
| 6 | **営業利益の逆算**（GP−R&D−SGA 法・pretax 調整法。`_backfill_operating_income`・`_lookup_pretax_and_nonop_adjustment`） | 約 330 | **一部だけ**。Layer3 の `_backfill_operating_income` は GP 法だけで、pretax 法が無い | drop: 営業利益 年次 76 セル（LLY 11・SOFI 7・ETN 6・ASTS 2・COHR 2 ほか） |
| 7 | `dimension_aggregate_registry.json`（10 件、CDNS・INTU の売上原価。XBRL インスタンスの次元合算を引用つきで登録） | 約 50＋fetcher 434 | **まだ parser だけ**（Layer3 は読まない） | drop（売上原価・粗利） |
| 8 | `fact_overrides.json`（5 銘柄、引用つきの事実の差し替え） | 約 90 | 段6で `annual_layer3._apply_fact_overrides` が年次ファイルに当てている（読みは parser の `_load_fact_overrides`）。**年次ファイルだけ**で、Layer3 の store・TTM・normalized には届かない | 一致（段6の MPWR） |
| 9 | **凍結**（`fixed_registry.json`。`_apply_fixed_registry_freeze`・`_recompute_after_freeze`） | 約 90 | 段3〜6で置き換えの対象外。§2 で要否を決める | frozen 414 セル |
| 10 | CapEx の欠けの規則（`_apply_cf_lines_capex`、`cf_lines.py`） | 約 45 | **移った**（Layer3 も `cf_lines`） | 一致 |
| 11 | FCF の式（`_set_free_cash_flow`、`fcf.py`） | 約 20 | **移った**（式は `fcf.py` の 1 か所。parser と `annual_layer3` が呼ぶ） | — |
| 12 | 四半期の Q4 の逆算・YTD→四半期（`_resolve_quarterly_values`・`_pick_quarterly_period_representative`） | 約 120 | **共有済み**（`layer3_builder._ytd_to_quarterly`・`q4_implied`） | 一致 |
| 13 | **年次の RPO**（代用タグの連鎖 RemainingPerformanceObligation → ContractWithCustomerLiability → DeferredRevenue） | 約 10＋`XBRL_MAPPING` | 連鎖は Layer3 にもある。年次ファイルの値は parser。**最新年だけ**読み手あり（`get_rpo`） | 最新年 91 セル中 83 一致、8 不一致（§4.2）。古い年 814 セルは読み手なし |
| 14 | **`insurance_reserves`・`restricted_cash`**（年次 75＋400、四半期 62＋796 セル） | 約 40 | **まだ parser だけ**。読み手は 0（`common/`・`src/`・`scripts/` を grep。parser 内だけ） | 廃止してよい |
| 15 | **`*_provenance`**（`accn`・`filed`・`is_own_data`・`is_approximated`・`override_applied`・`derived`・`source`） | 約 100 | 置き換えたセルは `source: layer3_val`。残りは parser の印。読み手: `reader`（STI の `is_approximated`）・`stonks_silo.financial_as_of`（accn→期末日）・rcc（CHECK-27・31・46 ほか 6 か所）・`utils`（凍結のハッシュ） | Layer3 の `accn`・`filed` から作れる。`is_approximated`・`derived` の移し先を決める |
| 16 | `data_quality.sga_gap_warning`（S&M 無しで SGA が売上の 5% 超） | 約 25 | まだ parser だけ。読み手は `rice.py` | 書き手の側に移す（単純） |
| 17 | `bs_tag_sources`（無形資産の採用タグ） | 約 15 | まだ parser だけ。**本番の読み手 0** | 廃止してよい |
| 18 | 検査ログ4種（`fy_collision_log`・`fy_tag_mismatch_log`・`fye_boundary_collision_log`・`bs_identity_violations_log`。103 銘柄×4 = 412 ファイル） | 約 400 | まだ parser だけ。読み手は rcc の 4 関数だけ | `SEC-CHECK-LOGS-READER-1` と一緒に決める |
| 19 | 保存（`save_parsed_data`。14年より古い年次は書かない・四半期は全部書く） | 約 60 | 書き手は parser | 7c で書き手を替える |

ほかに無いかを grep で探した（`parser.py` の出力キー・`TICKER_RESTRICTIONS`・`QUARTERLY_CF_NOT_WRITTEN`・`former_names`・`submissions` の `reportDate`）。上の 19 項目に入らない parser 固有の出力は見つからなかった。付け足し:

- 四半期の `capital_expenditure`・`free_cash_flow` は書かない（`QUARTERLY_CF_NOT_WRITTEN`、読み手が TTM 側の定義）。Layer3 には四半期の CapEx が 1,970 セルあるので、書き手を替えるときもこの規則を引き継ぐ。
- 会社の旧名の期間（`former_names`）と `submissions.json` の `reportDate`（本人データの判定）は、項目 3・4 のための入力。Layer3 は `val` の `accn` で足りるので、項目 2 の移し先に不要。
- `parser` を import する本番コード: `common/registration/preflight_check.py`（`XBRL_MAPPING["revenue"]`）・`common/sec_data/reader.py`（`XBRL_MAPPING` の借入タグ・`TICKER_RESTRICTIONS`）・`revenue_tag_conflict_check.py`（parser のメソッド）・`fye_change_candidate_scan.py`（parser のメソッド）・`report_consistency_check.py`（`_load_fixed_registry`）・`annual_layer3.py`（`_load_fact_overrides`・`_load_fixed_registry`・`_set_free_cash_flow`）。tests は 27 ファイル。

### 1.1 年度ラベルの測定

年次ファイル 1,144 本（期末が決まったもの）で `determine_fiscal_year(期末, 決算月, アンカー, 追加アンカー)` が**ファイルの年と全部一致**した（不一致 0）。決まらなかった 57 本は期末の特定に失敗したもの（年次の値が丸められていて一致しない。下の v3 でゆるめると 39 本に減る）。四半期は 1,988 本中 1,961 が一致、**27 本は fy タグ由来のずれ**（ELF 7・RCAT 7・AVAV 3・NVDA 2・ZS 2・HEI 2 ほか 10 銘柄。決算期変更・52/53 週の年）。parser は本人データの fy タグを年度のキーにしているので（FY52WEEK-BUCKET-MISPLACE-1）、**四半期のキーは「fy タグを優先、無ければ `determine_fiscal_year`」の規則を Layer3 に移す必要がある**。

## 2. 移し先の案（1つの規則は1か所）

| 規則 | 移し先 | 備考 |
|---|---|---|
| 年度ラベル（項目 2・3） | 新しい `common/sec_data/fiscal_label.py`（`label_for_end(store, end, form)`）。`utils.determine_fiscal_year` と fy タグの規則を呼ぶ。`layer3_builder` には入れない（ストアの作り方と別の問題） | 年次は `determine_fiscal_year` だけで一致。四半期は fy タグを先に見る。衝突の検知は rcc に `LABEL-*` の検査として残す（ログのファイルは作らない） |
| 営業利益の pretax 法（項目 6） | `layer3_builder._backfill_operating_income` に足す（GP 法の隣。`parser._backfill_operating_income` と `_lookup_pretax_and_nonop_adjustment` を移す） | 年次 76 セル（LLY・SOFI・ETN ほか）が戻る。Layer3 は四半期も作るので、四半期 119 セルの営業利益も出る（parser に無かった分） |
| 現金のタグ（SITM・NVT・GEV） | `config/` の概念定義（`load_concept_definitions`）の `cash_and_equivalents` の候補に足す | Layer3 に値が無い 12 年次・43 四半期セル。SITM の理論株価 +217% の原因（現金が落ちる） |
| 次元合算（項目 7） | `layer3_builder` に `_apply_dimension_aggregate`（`_apply_cross_filing_tags` と同じ形）。台帳 `dimension_aggregate_registry.json` はそのまま、読み方だけ移す | 10 件。fetcher（434 行）は台帳を作る道具として残す |
| 引用つきの事実（項目 8） | `layer3_builder.apply_fact_overrides(store)`。**store の `val` を引用つきで差し替える**（`mark: fact_override`、`source_accn` を `accn` に） | 今は年次ファイルだけ。TTM・normalized・四半期にも同じ値が届くようになる（MPWR の買戻しが TTM に出る）。台帳 `fact_overrides.json` は残す |
| **凍結**（項目 9） | **廃止**（下の判断） | CHECK-31 は「値が Layer3 の規則で再現できる」検査に替える |
| 年次の「最初の申告か最新か」 | `annual_layer3.annual_value(store, end)`（`basis_accn` の規則: 最新の10-Kの申告が `val` を持つ年だけ `val`、ほかは `first_val`。段4の案B） | 書き手に入れる 1 か所。v4 の試算はこの規則を前提にしている |
| RPO（項目 13） | 最新年だけ、10-K の期末の `rpo` を Layer3 から（`reader.get_rpo` が最新年だけを読む）。古い年は書かない | 代用タグの連鎖は Layer3 の定義に一本化。§4.2 の 8 セルを直す |
| 印（項目 15）| Layer3 のエントリ（`accn`・`filed`・`first_filed`）から作る。`is_approximated` は Layer3 の `source_tag`（合算タグ）から、`derived` は `is_implied`・`backfilled` から | 読み手が見る 4 つのキー（`accn`・`filed`・`is_own_data`・`is_approximated`）だけ引き継ぐ |
| `data_quality`（項目 16） | 書き手（新しい `layer3_files.py`）の中の 1 関数 | `rice.py` が読む 1 キー |
| `restricted_cash`・`insurance_reserves`・`bs_tag_sources`（項目 14・17） | **作らない** | 読み手 0 |

### 2.1 凍結は要らなくなるか

`fixed_registry.json`: 33 銘柄・285 銘柄年・5,835 セル（2026-08 に「検査を通った値を、取り直しの後も同じ値に戻す最後の関所」として作った。値は parser の出力）。Layer3 の `val` と比べた（`val` を持つ年のセル）:

| 種類 | セル | 中身 |
|---|---|---|
| Layer3 と同じ・丸めだけ（相対差 0.1% 未満）・Layer3 に行なし | 5,421 | 凍結しなくても同じ値（内訳は未集計） |
| 違う: **最初の申告の値**（`first_val` と同じ） | 286 | 段4の案B の規則（最新の10-Kの年だけ `val`）で再現できる。HWM 44・LMT 38・INTU 29・AMAT 28・JNJ 25・CSGP 24・AMD 24・KO 22・AMZN 16 など |
| 違う: **`first_val` とも違う**（古い定義・粗い丸め） | 128（KO 21・INTU 21・JNJ 10・HWM 9・HQY 8・DDOG 8 ほか） | CapEx 43（DDOG・FRSH・FLYW・CSGP：Layer3 はソフトウェアの資産計上を足す）・短期債務 35（JNJ は Layer3 が 0.1B 単位に丸めた値、AMZN は値が大きく違う）・D&A 33（GTLB・AMD・LOAR・CSGP：Layer3 は無形資産の償却も足す）・短期投資 10・売上 3・長期債務 3。CapEx・D&A の定義は段3で原本確認済みで **Layer3 が正**。短期債務・短期投資の違いは 7b の STEP で原本を見る |

→ 凍結を外し、年次は案B の規則だけにする。試算（v4）で凍結の古い定義 128 セルを Layer3 に替えて動くのは **LOAR（D&A の 3 セル、+0.6%）だけ**。JNJ（+12.0%、v3）は JNJ の 2021 年売上原価が最初の申告 29,855M・Layer3 の `val` 23,402M（Kenvue の分離による組み替えと見られる。原本は未確認）で、案B の規則で消える（v4 で JNJ は動かない）。

凍結が防いでいたもの（取り直しで値が変わる）は、段4の案B で「最新の10-Kの年だけ動く」と決めた時点で意味が無くなった。**残す価値があるのは台帳で値を直す fact_overrides（引用つき）だけ**。CHECK-31（凍結の整合）は「年次ファイルの値が Layer3＋案B の規則から再現できる」検査に置き換える（7c）。

## 3. 読み手の形を変えずに、書き手だけ Layer3 から作れるか

書き手の形: `layer3_files.build_annual(store, label)`／`build_quarterly(store, label)`（新規）。`annual_layer3.replace_record` の「parser のセルを替える」を、「Layer3 のエントリから最初に組む」に変えるだけ（`PARSER_TO_LAYER3` の表・`basis_accn`・`_keep_gross_profit_identity`・`shell_year_ends` は流用）。

**本番の読み手（年次 11・四半期 7）はキーを変えずに読める**:

- 年次: `dcf_validity_checker`・`roic`・`execution_metrics`・`adjusted_eps pipeline`・`stonks_silo`（`fetcher`・`financial_as_of`・`pipeline`）・`adjustments.capitalize_rd`・`core_calculator`・`tanuki pipeline`（`_load_annual_revenues`・`_calc_g_fundamental`・`_calc_roic_wacc_ratio`・`_calc_moat_inputs`）。読むキー: `bs`・`pl`・`cf`・`shares`・`other.rpo`・`period`・`form`・`ticker`・`pl_provenance`／`cf_provenance`（accn）・`data_quality`。
- 四半期: `reader`（`get_quarterly`・`get_net_cash`・`get_fcf_list*`・`get_roe_avg*`・`get_rpo*`・`get_diluted_shares`・`get_latest_revenue`）・`data_fetcher.get_financials`・`core_calculator`・`tanuki pipeline`・`stonks_silo pipeline`・`rcc`。

**そのままではできない・直す読み手（6）**:

1. **`reader.get_net_cash`・`_lookup_last_confirmed_zero_year`**: 年次の `None` と `0` を区別して読む（「確認済みの 0」）。Layer3 が 0 を持つ年（add 650 セル、`short_term_debt` 94・`long_term_debt` 73・`preferred_stock` 77・`minority_interest` 79）を書くと「無い」が「0」に変わる。ORCL の理論株価 +1,243% はこの形（§5）。書き手は 0 を書く条件（`bs_lines` の「行なし」）を `val_guard` に揃える。
2. **`reader.get_lt_debt_from_normalized`**: 最大の期末を最新とみなす（FINDINGS 12-19）。Layer3 版 `layer3_builder.get_long_term_debt_latest`（`is_current_end` で止まった申告を 0 にする）に寄せる（7b）。
3. **`reader.get_rpo`**: 最新年の RPO だけ。§4.2 の 8 セルを書き手の規則で決めてから。
4. **rcc（`report_consistency_check.py`）**: CHECK-31（凍結の整合）・CHECK-27（STI の `is_approximated`）・CHECK-46（粗利の出所）・CHECK-29・41（登録・恒等式のログ）・4 つのログの読み関数。再現検査への書き換えが要る（規模は 7c の STEP で数える）。
5. **`revenue_tag_conflict_check.py`・`fye_change_candidate_scan.py`**: `SECParser` のメソッドを直接呼ぶ。Layer3 の候補タグ・`fiscal_label.py` の上に書き直すか、役目が済んでいれば削除（この 2 つは SEC_Data_Update の診断で、値には効かない）。
6. **`preflight_check.py`・`reader.py` の `SECParser.XBRL_MAPPING` 参照**: 候補タグの一覧を Layer3 の概念定義に替える。

テストは 27 ファイルが `SECParser` を使う。

## 4. 残りの確認

### 4.1 AVGO 2016・2017 の純資産（原本）

- 原本: AVGO FY2018 10-K（accn `0001730168-18-000084`）の貸借対照表。FY2017 の **Total Broadcom Inc. stockholders' equity 20,285M**・**Noncontrolling interest 2,901M**・**Total equity 23,186M**。Selected data の Total equity は FY2016 が 21,876M・FY2017 が 23,186M。
- parser の値（21,876M・23,186M）は **Total equity（非支配持分込み）**。Layer3 の値（18,892M・20,285M）は **親会社株主の持分**で、差は `minority_interest`（2,984M・2,901M）に等しい。他の銘柄の `stockholders_equity` の定義（`_equity_ex_nci`）と同じなので **Layer3 が正**。ROE の10年平均が変わった原因はこの定義の統一で、理論株価は動かない（AVGO は +0.0%）。

### 4.2 年次 RPO の 8 セル（最新年 91 セルのうち Layer3 と合わない）

| 銘柄 | 年 | parser | Layer3 | 原本（10-K 本文） | 判定 |
|---|---|---|---|---|---|
| ADSK | 2026-01-31 | 4,406M | 無し（10-K の期末に行が無い） | RPO **8.30B**（current 5.48B） | **parser が誤り・Layer3 は欠け** |
| FLYW | 2025-12-31 | 19.95M | 無し | **18.3M** | **parser が誤り・Layer3 は欠け** |
| AMAT | 2026-10-25 | 3,585M | 1,200M | **1.2B**（原契約が1年以上） | **Layer3 が正**（parser の 3,585M は契約資産の残高） |
| V | 2026-09-30 | 1,900M | 5,600M | **5.6B** | **Layer3 が正**（parser の 1.9B は繰延収益） |
| AMZN | 2025-12-31 | 25,000M | 20,576M | **244B** | **どちらも誤り**（代用タグ。Layer3 は ContractWithCustomerLiabilityCurrent） |
| APLD | 2026-05-31 | 4.666M | 4.7M | 本文に見つからない | 代用タグの違い（Layer3 は ContractWithCustomerLiability、後の 10-Q の値） |
| HWM | 2025-12-31 | 147M | 253M | 本文に見つからない | 代用タグの違い（Layer3 は DeferredRevenue） |
| LITE | 2026-06-27 | 16.8M | 15.4M | 本文に見つからない | 代用タグの違い（Layer3 は ContractWithCustomerLiability） |

→ **「RPO」と呼びながら契約負債・繰延収益で代用する連鎖が、値の意味をぼかしている**（AMZN は 244B と 20.6B で 10 倍以上違う）。7b で決めること: ①代用を許すか（許すなら `rpo_source` の印を付けて読み手に渡す）、②ADSK・FLYW の欠けを Layer3 で埋める（10-K のインスタンスから）、③AMZN の取り方。理論株価への効きは小さい（`get_rpo` は参考表示と一部の補助判定）。

### 4.3 `get_lt_debt_from_normalized`（FINDINGS 2026-12-19）

`reader.get_lt_debt_from_normalized` は normalized の `LTDebt` のうち**期末が最大の値**を最新とみなす。古い決算期末の値が normalized に残ると最新の借入金になる（段6の試算で TER が 0→171M、−1.1%）。段6は年次の保持を伸ばす Layer3 だけに限って避けた（`quarterly.STOCK_ANNUAL_RETENTION`）。
同じ読みの Layer3 版 `layer3_builder.get_long_term_debt_latest` は**止まった申告（`is_current_end` が偽）を 0 にする**ガードを持ち、docstring に RCAT・CPRT・SPIR で normalized より正確と確認済み。→ **7b で reader を Layer3 版に寄せる**（normalized の LTDebt の読みをやめる）。出力が変わりうる（RCAT・SPIR・CPRT 型）ので 7b の試算に入れる。

## 5. 試算: parser を通さずに Layer3 だけで作った場合

方法: 各ファイルの期末を今のファイルの値の多数決で決め（Layer3 の同じ期末のエントリと照合）、対応する全セルを Layer3 の `val` にする。Layer3 に無いセルは消す（parser にだけあった）。parser に無く Layer3 にあるセルは足す（四半期の `capital_expenditure` は書かない規則を守る）。期末が決まらないファイルは作れないので消す。`tools/sim` の chain（TANUKI → HypeCore → TANUKI）で前（現在の kaihatsu）と比べた。スクラッチパッド（リポジトリ外）: `s7/l3cls.py`（種類を選んで当てる）・`s7/l3v3.py`・`s7/l3v4.py`・`s7/ivcmp.py`。

### 5.1 セルの差（101 銘柄・年次 1,502 ファイル・四半期 3,771 ファイル）

| | 年次（セル） | 四半期（セル） |
|---|---|---|
| 同じ（符号だけの違いを含む） | 26,944 | 47,409 |
| 丸めだけ違う（相対差 0.1% 未満） | 349 | 1 |
| **改訂**（parser は最初の申告 `first_val`、Layer3 は最新の `val`） | 952（76 銘柄） | — |
| 凍結のセルで違う | 414（22 銘柄。改訂 286・古い定義 128） | — |
| Layer3 が 0・parser が 0 でない | 32（17 銘柄） | — |
| 定義が違う（その他） | 16（8 銘柄） | 97（9 銘柄。D&A 96：MRVL 21・VST 21・CPRT 19・CEG 15・SOUN 10・AMD 7） |
| **Layer3 に無い**（parser にだけある） | 971（RPO 814・営業利益 76・粗利 34・D&A 22・現金 12ほか） | 234（RPO 65・現金 43・D&A 33・買戻し 21・営業CF 21ほか） |
| **Layer3 にあり parser に無い**（足される） | 650（売上原価 99・短期債務 94・短期投資 90・非支配持分 79・優先株 77・長期債務 73） | 5,437（CapEx 1,970〔書かない規則〕・粗利 599・短期債務 473・優先株 373・長期債務 350・短期投資 299） |
| 期末が決まらない（作れない） | 657 セル・57 ファイル（丸めのせい。ゆるめると 39 ファイル） | 38,152 セル・1,783 ファイル（7年より古い 1,586＋境界 198） |

四半期の定義の違い 97 セル（D&A）は原因を調べていない（段2・LAYER3-DA-PARTIAL-CONCEPT-MRVL-1 の後も残る。7b の STEP で、Layer3 を正とできるか原本を見る）。

### 5.2 理論株価・判定・保有（前＝今の kaihatsu）

| 試算 | 中身 | 理論株価が変わる銘柄 | 判定の変化 | 保有 |
|---|---|---|---|---|
| v1 | 全部 Layer3（凍結も、改訂も、期末が決まらないファイルの削除も） | 28 | 3（ANET HOLD→BUY・LLY TRIM→HOLD・WDC TRIM→HOLD） | ONDS +5.8%・SOFI +1.1%・SOUN −0.2% |
| v2 | v1 から凍結のセルを parser のままに | 26 | 3 | 同じ |
| v3 | v1 の期末の多数決を丸めに強くした（作れないファイル 57→39） | **21** | **2**（LLY・WDC） | SOFI +1.1%・SOUN −0.2% |
| **v4** | v3 から**改訂のセルを `first_val` のまま**（案B の規則。凍結の「最初の申告の値」も同じ）に | **16** | **1**（LLY TRIM→HOLD） | **SOFI +1.1%・SOUN −0.2%** |

→ v1 の ANET・ADSK・CSGP・ENTG・MRVL・NOW・ONDS の変化は**期末の多数決の失敗（丸め）で年次ファイルが消えた試算の人工物**（v3 で消える）。WDC +120.7%・DELL・SNPS・SMTC・RCAT は**改訂**（v4 で消える）。JNJ +12.0%・LOAR は**凍結**（JNJ は改訂、LOAR は古い定義の 3 セル）。

### 5.3 種類ごとの効き（該当銘柄だけを当てて chain を回した）

| 種類 | 当てたセル（28 銘柄の分） | 理論株価が動く銘柄 |
|---|---|---|
| 0（Layer3 が 0） | 11 | なし |
| 定義の違い（defn） | 36 | なし |
| 改訂（rev） | 349 | DELL +5.2%・NVT +4.9%・RCAT −0.5%・SMTC +0.1%・SNPS +1.5%・**WDC +120.7%**（v1・v3 で TRIM→HOLD） |
| 凍結のセル（frozen） | 79 | **JNJ +12.0%**・LOAR +0.6% |
| 期末が決まらないファイルの削除（fdel、人工物） | 20 ファイル | ADSK・ANET・CSGP・ENTG・LLY・MRVL・NOW・ONDS（v3 で消える） |
| 古い四半期の削除（qdel） | 557 ファイル | **なし**（7年より古い四半期は読み手が要らない） |
| Layer3 に無いセルの消去（drop） | 368 | ASTS −4.7%・COHR +10.5%・ETN +9.1%・GEV −10.0%・**LLY +26.4%**（v3・v4 で TRIM→HOLD）・NVT +21.7%・PAYS −0.1%・**SITM +216.8%**・SOFI +1.1% |
| Layer3 にだけあるセルの追加（add） | 1,873 | GEV +22.2%・HEI −5.8%・META −0.2%・**ORCL +1,243.8%**・RCAT −0.1%・SOUN −0.2%・WMT −10.6% |

### 5.4 v4 の残り 16 銘柄の原因（段7の前に Layer3 側で直す・確かめるもの）

| 銘柄 | 理論株価 | 原因（セル） | 見方 |
|---|---|---|---|
| **LLY** | 912→1,153（+26.4%・TRIM→HOLD） | 営業利益 年次 11 セルが Layer3 に無い（LLY は営業利益を開示せず、parser が pretax 法で逆算） | **Layer3 の欠け**。pretax 法を移すと戻る（7b） |
| **SITM** | 14.68→46.52（+216.8%） | 現金 年次 6・四半期 10 セルが Layer3 に無い（現金のタグが候補に無い） | **Layer3 の欠け**（現金が落ちて純現金が変わる）。タグを足す（7b） |
| NVT | 59.57→72.48（+21.7%） | 現金 四半期 20・年次 2 | 同上 |
| GEV | 749→675（−10.0%） | 現金 年次 4・四半期 9 | 同上 |
| SOFI（保有） | 30.03→30.35（+1.1%） | 営業利益 年次 7 | pretax 法（7b） |
| ETN・COHR・ASTS | +9.1%・+10.5%・−4.7% | 営業利益・粗利 年次（ETN 11・COHR 4・ASTS 3） | 同上 |
| **ORCL** | 2.72→36.53（+1,243.8%） | 最新の四半期（2026Q2・2026Q3・2027Q2）の長期債務が parser に無く、Layer3 が持つ。Layer3 の長期債務の系列は 17.9B → 42.7B → 9.95B で、ORCL の実際の借入（約100B 超）と合わない | **どちらも疑わしい**。parser は `None`（ORCL の 2.72 は net debt の読みが落ちた形）、Layer3 は一部のタグしか拾っていない可能性。**7b の STEP で原本を見る（FINDINGS に1行）** |
| WMT | 23.84→21.32（−10.6%） | 四半期 21 期の D&A・粗利が Layer3 だけにある（parser は四半期の D&A・粗利を持たない） | Layer3 の値は新しい情報。原本で確かめる（7b） |
| HEI・META・SOUN・RCAT | −5.8%・−0.2%・−0.2%・−0.1% | 四半期の短期債務・優先株・短期投資・粗利が Layer3 だけにある | 0 の扱い（§3 の 1）。保有は SOUN −0.2% |
| LOAR | 24.55→24.68（+0.6%） | 凍結の D&A 3 セル（古い定義） | Layer3 が正 |
| PAYS | −0.1% | 営業利益 | 同上 |

保有銘柄は SOFI +1.1% と SOUN −0.2%。**5% 超の変化は ORCL・SITM・LLY・NVT・GEV・WMT・ETN・COHR・HEI（9 銘柄、うち保有 0）**。原本の確認が要るのは、この 9 銘柄（ORCL・LLY・SITM を先に）。

### 5.5 消せる見込み

- 本番コード: `parser.py` 4,153 行・`revenue_tag_conflict_check.py` 188 行・`fye_change_candidate_scan.py` 168 行（書き直すなら 80 行）・`annual_layer3.py`／`quarterly_bs.py` の「替える」部分（約 300 行）＝**約 4,800 行**。足す分: 営業利益 pretax 法の移し 300・`fiscal_label.py` 150・`layer3_files.py` 250・台帳の読み 80・rcc の再現検査 100〜200＝**700〜1,000 行**。正味 **約 −3,800〜−4,100 行**（12-19 の終業の数 Python 82,817 行に対し約 5%）。
- テスト: `SECParser` を使う 27 ファイル（書き換え・削除）。
- データ: 年次ファイル 57（期末が決まらない）・四半期ファイル 1,783（7年より古い。`qdel` で理論株価に効かない）・検査ログ 412・`fixed_registry.json` 1（5,835 セル）・`restricted_cash`／`insurance_reserves` の約 1,330 セル・`bs_tag_sources` のキー（年次 1,122 ファイル・四半期 3,614 ファイル）。

## 6. 段の分け方の案

| 段 | 内容 | 出力の変化 | 公開 | 備考 |
|---|---|---|---|---|
| **7a** | 年度ラベルを `fiscal_label.py` に移す。parser はそれを呼ぶ形にして、ファイル名・キーは変えない。ラベルの検知（衝突）を rcc の検査に | **0** | 計算方法の変更ではない（出力 0）。読み合い不要、通常のゲートのみ | §1.1 の 1,144/1,144・1,961/1,988 をテストにする（27 は fy タグ規則で一致させる） |
| **7b** | Layer3 の欠けを直す: pretax 法の営業利益・現金のタグ（SITM・NVT・GEV）・次元合算・RPO（§4.2）・四半期 D&A 97 セル・`get_lt_debt_from_normalized` を Layer3 版に・fact_overrides を store の `val` に。ORCL・WMT・LLY の原本確認。**0 の扱い（§3 の 1）を決める** | Layer3 の値が変わる（TTM・normalized・四半期に届く）。理論株価は LLY・SITM・NVT・GEV・ORCL・WMT で動く見込み | 計算方法の変更の手順（scope・派生・読み合い・印）。原本確認の結果で 5% 超の銘柄を一覧に | **この段で理論株価が動く**。parser のファイルは変えない（Layer3 の側だけ） |
| **7c** | 書き手を替える: `layer3_files.py` が年次・四半期のファイルを Layer3 だけから作る（案B の規則・§2 の印・`data_quality`）。凍結を廃止し CHECK-31 を再現検査に。parser は呼ばない | 7b で直した後の試算で 0 になる想定（v4 の残り 16 銘柄が 7b で消えている前提）。**0 でなければ 7c に入らない** | 出力の同値を試算で確認してから | 4 ファイルの書き手が 1 か所になる。凍結の 285 銘柄年は外れる |
| **7d** | データを消す: 古い四半期 1,783・年次 57・`restricted_cash`ほか・検査ログ 412（`SEC-CHECK-LOGS-READER-1` と同時）・`fixed_registry.json`。復元の手がかり付き | 0 | 段6の 301 本削除と同じ形 | 「消す前に読み手を grep」（事例44） |
| **7e** | `parser.py` と周辺（`revenue_tag_conflict_check`・`fye_change_candidate_scan`・`dimension_aggregate_fetcher` の parser 依存）・tests 27 ファイルの整理。`preflight_check`・`reader` の `XBRL_MAPPING` を概念定義に | 0 | 約 −4,000 行 | |

順番の理由: 7a は出力 0 で、7b・7c の前提（Layer3 がラベルを持つ）を作る。7b は理論株価が動く唯一の段なので**単独で公開して読み合い**する。7c 以降は出力 0 のはず（試算で確認）。

## 7.0 決めること（STEP 0 時点の質問。下の「決定」で答えた）

1. **0 の扱い**（§3 の 1）: Layer3 が 0 を持ち parser が `None` のセル（年次 650・四半期 5,437 のうち短期債務・優先株・非支配持分・長期債務・短期投資）を書くか。書くと「確認済みの 0」の読みが変わる（ORCL の例）。提案: Layer3 の `bs_lines` が「行なし」と確認した 0 だけ書く。
2. **RPO の代用**（§4.2）: 契約負債・繰延収益で代用を許すか。提案: 許さず `rpo` は RPO の開示がある銘柄だけ（無い銘柄は `None`）。AMZN・APLD・HWM・LITE は欠けになる。
3. **凍結の廃止**（§2.1）: 提案は廃止。CHECK-31 は再現検査に。
4. 四半期のキー（fy タグ優先の規則 27 本）を 7a で Layer3 に移すか、古い四半期の削除（7d）で消えるものを待つか（27 本のうち 7年以内の本数は未集計）。
5. 7b の原本確認の範囲（5% 超 9 銘柄、ORCL・LLY・SITM を先に）。

## 7. 決定（2026-12-20）

1. **確認済みの 0 だけを書く**。Layer3 が 0 を持ち parser が `None` のセルのうち、`bs_lines` が「行なし」ではなく 0 と確認したものだけを書き手が書く。確認できない 0 は書かない（`None` のまま）。
2. **RPO の代用は許さない**。契約負債・繰延収益で RPO を代用する連鎖はやめ、`rpo` は RPO の開示がある銘柄だけにする。AMZN は 7b で Layer3 が原本の開示（本文の「performance obligations … $244 billion」）を拾えるようにする。APLD・HWM・LITE は開示が無いことを原本で確かめて `None` にする。ADSK・FLYW の欠けは 10-K のインスタンスから埋める。
3. **凍結は廃止**し、CHECK-31 は「年次ファイルの値が Layer3＋案B の規則から再現できる」検査に替える（7c）。
4. **fy タグの 27 本は 7a で Layer3 に移す**。27 本のうち 7年以内が 1 本でもあれば 7a で移す、という条件は成立（ELF の 2024Q3〜2026Q3・RCAT の 2023Q1〜2024Q3 など、最新の四半期から 7 年以内のものが多数）。四半期のキーは「10-Q の (fy, fp)」で、その (fy, fp) の中で期末が最も新しい期を代表にする規則（`fiscal_label.quarterly_period_ends`）。
5. **7b の原本確認の順**: ORCL・LLY・SITM を先に、続けて 5% 超の 9 銘柄（NVT・GEV・WMT・ETN・COHR・HEI ほか）、さらに保有の SOFI・SOUN まで。

---

## 7.1 7a の実装（2026-12-20、ブランチ parser-layer3-stage7a）

- `common/sec_data/fiscal_label.py` が年度ラベルの規則の1か所。`utils.py` から `determine_fiscal_year`・`detect_fiscal_*`（アンカー日の検出・クラスタ）を移し、`utils` は同じ名前を再公開（既存の import はそのまま）。parser のメソッド `_own_override_is_safe`・`_is_boundary_collision`・`_fiscal_anchors_far_apart` と定数を `fiscal_label` の関数（`own_override_is_safe`・`is_boundary_collision`・`anchors_far_apart`）にし、parser は呼ぶだけ。売上の候補タグ `REVENUE_TAGS` も1か所（parser の `XBRL_MAPPING["revenue"]` はこれ）。
- Layer3 側: `annual_layer3.resolve_annual_end`・`quarterly_bs.resolve_period_end` が `labels`（`FiscalLabels`）を受け取り、期末の候補を「ファイルの年・四半期のキーのラベルと同じ期末」に絞る。parser が銘柄ごとに `_fiscal_labels` を持ち、`parse_and_save` が渡す。
- 年次のラベルの規則 = `determine_fiscal_year`（アンカー日ウィンドウ）**または**本人の10-K の fy タグ（`annual_fy_tag_ends`）。後者が要るのは、小売の1月決算で fy タグが期末の年とずれる 6 ファイル（ADSK・CRM・DELL・MRVL・SMTC・WMT の 2012 年。期末 2013-01〜02）。四半期のキー = 10-Q の (fy, fp)、同じキーに複数の期末が載るときは最新（`quarterly_period_ends`）。これで STEP 0 §1.1 の「fy タグ由来の四半期 27 本」も fiscal_label の規則に入った。期末のずれは 7 日まで許す（AVAV 2021Q3 は Layer3 の期末が 01-30、10-Q は 01-31）。
- 測定（101銘柄、期末が決まったファイル）: 年次 1,150 本（STEP 0 の 1,144 に fy タグ由来の 6 本）・四半期 1,988 本で、`fiscal_label` のラベルと全部一致、不一致 0。
- 前後比較: parser＋Layer3 の置き換えを全 103 銘柄で回した結果（年次 1,502 ファイル・四半期 3,770 ファイルの全セル。`parsed_at` を除く）の SHA-256 が前後で同じ。差は 0。

---

## 7.2 7c の実装（2026-12-20、ブランチ parser-layer3-stage7c、公開は7a・7b・ROIC の公開の後）

- **書き手**: `common/sec_data/layer3_files.py` が年次・四半期のファイルの唯一の書き手（Layer3 の `build_ticker_store` だけから作る）。`update.py` は `write_files(ticker, data_dir)` を呼ぶ（段階名は失敗の記録の互換のため "parse" のまま）。parser は保存しない（`save_parsed_data`・`parse_and_save`・4つのログの保存・凍結を削除）。`annual_layer3.py`・`quarterly_bs.py`・`tools/sim/annual_layer3_apply.py` を削除。
- **値の規則**: 年次は「最新の10-Kの年は val、ほかの年は first_val」（設備投資・D&A も同じ）、四半期は val。0 は「貸借対照表に行なし」の確認済みか、`bs_lines` 以外のタグが 0 を申告したときだけ書く（それ以外は欠け。ORCL +1,243% の形を防ぐ）。粗利の恒等式が合わない年は売上原価と粗利を欠けにして印 `gp_identity_broken`。FCF は `fcf.free_cash_flow`、`fact_overrides.json`（fill_missing 含む）と `val_guard.annual_known_error` の印は書き手が付ける。
- **凍結の廃止**: `fixed_registry.json`（5,835セル）・`utils` の凍結の関数・テスト4本を削除。残る台帳は `fact_overrides.json` だけ。作り直しで凍結の値と違うセルの一覧は `PARSER_LAYER3_STAGE7C_FROZEN_CELLS.md`。
- **検査**: CHECK-22・23・24（年度バケツの衝突の記録）と、ログを読む4関数を削除（Layer3 は期末日で引くので同じ現象が無い）。CHECK-29 は `bs_identity.py` に移し、ログを作らず company_facts の本人の10-Kから毎回計算（最初に申告した10-Kと最後に申告した10-Kの両方で崩れたときだけ未解消。現在の未解消は BKNG 2012 だけ）。CHECK-31 は「ファイルを Layer3 から同じ値で作り直せるか」（`layer3_files.build_ticker` と比べる）に替えた。
- **読み手**: `get_net_cash` の None と 0 の区別は書き手の0の規則（上）で保たれ、`reader` は変更なし。`get_rpo` は最新年だけを読むまま。`SECParser.XBRL_MAPPING` の読み手2つ（`preflight_check`・`reader._finance_lease`）は `fiscal_label.REVENUE_TAGS`・`tag_definitions`・`layer3_builder` の定義に替えた（長期債務・短期債務の候補は同じ集合）。
- **7e に回したもの（STEP 0 §3 の5番）**: `revenue_tag_conflict_check.py`・`fye_change_candidate_scan.py` は parser の抽出メソッドを使う診断で値に効かないため、parser.py を消す 7e で書き直すか削除する。
- **Layer3 側の直し**: `_backfill_operating_income_annual` の pretax 法が営業利益の first_val に売上の first_val を入れていた（MTZ・JNJ・HON の古い年）→ 営業利益の逆算の部品から first_val を作る。
- **既知の限り**: Layer3 の候補の優先で、別の候補が持つ非ゼロの値を 0 が隠すセルが 32（AAPL 2014 短期債務、ETN 2012〜16 売上など）。書き手は確認済みの0しか書かないので、これらは欠けになる（FINDINGS）。古い年で期末が決まらないファイル（年次 39・四半期 1,752）は作り直さず残る（7d で消す）。
- **前後**: 101銘柄、理論株価が動く10・判定の変化0・保有は SOUN −0.2% だけ。5%超は ORCL・WMT・HEI（7b で原本と照合済み）。scope は `PARSER-LAYER3-SINGLE-SOURCE-1-8`（7c。ID は数字で終わる形のため `-8`）55銘柄。

## 8. 再現

スクラッチパッド（リポジトリ外）の `s7/`: `cells.py`（セルの分類）・`qage.py`（四半期の年齢）・`label.py`（年度ラベル）・`rpo.py`／`rpo_orig.py`／`rpo2.py`（RPO）・`avgo_orig.py`（AVGO の原本）・`l3cls.py`（種類を選んで当てる）・`trial2.sh`〜`trial4.sh`（chain）・`ivcmp.py`（理論株価の比べ）。データは各回の後に `git checkout` で戻した（作業ツリーは clean）。SEC への取得は原本確認の 3 回（AVGO の 10-K 2 本・RPO の 10-K 9 本）だけで、`external_api` の SEC 口を使った。Grok・Discord は呼んでいない。
