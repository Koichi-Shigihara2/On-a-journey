# PARSER-LAYER3 段7e（parser.py の削除）STEP 0

2026-12-23（読み取りと試算だけ。コード・データは変えていない）。ID `PARSER-LAYER3-SINGLE-SOURCE-1`（段7e）。前提: 7d で古い四半期・年次ファイルと検査ログを消した（kaihatsu `94a5c66335`）。

## 0. 要点

1. `parser.py`（3,336 行）は**本番の経路から外れている**。import するのは `__init__.py` の export・`revenue_tag_conflict_check.py`（`update.py` が登録のときに呼ぶ）・`fye_change_candidate_scan.py`（手で動かす）の 3 つだけ。年次・四半期ファイルは Layer3（`layer3_files.py`）が作り、parser は何も書かない。
2. **試算（本番の入口 `process_ticker` を 103 銘柄全部）**: parser を import できないスタブにし、タグ競合の検査を差し替え、GOOGL の注記だけのキーと HEI の現金の固定を外した状態で回すと、`data/`・`normalized/`・`ttm/` の**実質の変更は 0**（丸めと時刻だけの 206 ファイルは戻した）。読み手が読むファイルが同じなので、理論株価・判定・保有・全出力の変化は 0。
3. `TICKER_RESTRICTIONS` 13 銘柄のうち、**外せるのは GOOGL（誰も読まないキーだけ）と HEI（外しても 0 セル）の 2 つ**。残り 11 銘柄は外すと値が変わる。`fact_overrides.json` は年次のセルにしか当てられないので、四半期・TTM に値を持つ 11 銘柄は**どれも `fact_overrides` で済まず、Layer3 の設定として残す**（表だけ `quarterly.py` から新しい `common/sec_data/ticker_overrides.py`（これから作る） に移す）。
4. 機械的な判定は 5 つの条件を試した。**全銘柄に広がらず・どちらが正かを決められるものは無かった**（§2.2）。固定のまま Layer3 の設定にする。
5. テスト: `SECParser` を import するのは **22 ファイル**（そのうち 8 ファイル 1,646 行は全部 parser のテスト）。parser に当たるテストは 108 件・約 1,516 行。Layer3 に同じ検査が**既にあるもの**と**無いもの**に分けた（§3）。無いのは 3 件（SPAC の年の判定・タグ競合の検知・粗利の欠けの場合分け）で、Layer3 のテストに足す。
6. 消せる行数の見込み: 本番コード約 −3,400 行・テスト約 −1,900 行（足す約 130 行を引いた後）。合計 約 −5,300 行。

## 1. parser を使うものと分け方

| 使うもの | 行 | どうするか |
|---|---|---|
| `common/sec_data/parser.py` | 3,336 | **削除**。43 メソッドのうち書く（write/save）ものは 0。クラス定数 `XBRL_MAPPING` 等の読み手は下の 2 つだけ |
| `revenue_tag_conflict_check.py` | 188 | **Layer3 の側で書き直す**（`update.py:39,270` の経路は残す）。§1.1 |
| `fye_change_candidate_scan.py` | 168 | **書き直す（軽い）**。`parser._fiscal_detection_keys()` を `fiscal_label.detect_context` の既定に替えるだけ（約 −3 行）。CHECK-24 は 7d で消えたので、新規登録・定期監査で決算期変更の候補を洗い出す補助ツールとして残す |
| `common/sec_data/__init__.py` | 42 | `from .parser import SECParser`（18 行目）と export を消す。`SECParser` を `from common.sec_data import` で読む本番コードは 0 |
| `scripts/inventory/inventory_layers.py` | — | 129・130 行目の注記（書き手 `parser.py:SECParser._save_*`）は、書き手も既存ファイル（0 本）も無いので直す |
| テスト 22 ファイル | 8,115（parser に当たるのは 1,516） | §3 |
| 文書・コメント | — | `parser.py`・`SECParser` の言及: BACKLOG 33・SYSTEM_MAP 27・`layer3_builder.py` 17・`quarterly.py` 14・`tag_definitions.py` 13・rcc 10 ほか（BACKLOG_DONE の 264 は履歴なので直さない）。出力の一覧（`sec_layer`）は作り直す |

### 1.1 タグ競合の検知（`revenue_tag_conflict_check.py`）

今の検査は parser の `_extract_single_key`・`_detect_fiscal_end_month`・`XBRL_MAPPING`・`MERGE_ALL_TAGS_FIELDS` を借りて、売上・S&M・D&A の候補タグが同じ会計年度で 2 倍以上食い違うのを WARN に出す（自動修正なし）。Layer3 の側では、`load_concept_definitions()` の候補・`fiscal_label.detect_context`/`annual_label`（年度ラベルの 1 か所）・company_facts の年次（10-K・FY・340〜380 日）だけで同じ診断が作れる（試作 約 35 行）。

全 103 銘柄で旧と新を突き合わせた: **旧 1,212 件・新 1,250 件・一致 1,192（旧の 98.4%）**。差のある 27 銘柄は、年度に当てる期の拾い方（parser はタグごとに 1 期 1 件）と、D&A の候補に Layer3 が部分和の材料（Depreciation・AmortizationOfIntangibleAssets）を持つことによる。**実例の SOFI（2019〜2024 売上、最大 97.9 倍）・IONQ（2022 売上、110.95 倍）は新旧とも検知する**。WARN を出すだけで値を変えないので、差は件数の違いにとどまる。

## 2. TICKER_RESTRICTIONS 13 銘柄

出所はコメントと git log・BACKLOG_DONE。「外す」は、その銘柄の制限を空にして本番の入口を回した結果（`data/`・`normalized/`・`ttm/` の実質の変更セル。来歴の印を含む）。

| 銘柄 | 固定しているもの | なぜ（記録） | 外すと | 判定 |
|---|---|---|---|---|
| MSFT | `exclude: DA` | 初期 commit（2026-05-07 `d6420c5e3d`）のまま理由の記録なし。Layer3 が表を直接読み始めた 2026-09-24 から効く（それまで `config` の写しは MSFT を読んでいなかった） | cf の D&A が入る（年次 14・四半期 22・TTM 15 セル。FY2025 は Depreciation 22.0B＋AmortizationOfIntangibleAssets 6.0B の部分和 28.0B）。D&A の合計タグは company_facts に無い | **残す**（Layer3 の設定）。部分和が CF 計算書の行と合うかは原本未確認 |
| GOOGL | `approximate`・`note_discontinuous`（注記だけ） | 初期 commit。BACKLOG_DONE（2026-07-24）に「quarterly.py 本体はこれらのキーを一切読んでいない」と記録 | **0 セル** | **外す** |
| SOFI | `revenue_concept`・`ltdebt_concept`・`sti_concept` | SEC-REV-FINTECH-1（2026-05-20）・SOFI-DATA-1（06-24）・FY52WEEK-BS-STI-OVERRIDE-DESIGN-1（07-19）。`Revenues` を申告せず 130M と 1,100M の 2 タグが混ざる／2022 年以降は長期債務タグの申告停止／BS「Investment securities」の合計は `OtherInvestments` と全期間一致 | 売上 385・長期債務 298・短期投資 85 セル | 残す |
| IONQ | `revenue_concept` | BUG-REV-SPAC-1（2026-06-12）。2022 年の `Revenues` が SPAC の調達額 1,235M を誤タグ（営業収益は 11.1M） | 年次 2022 と四半期 2022Q1〜Q3 の売上・粗利ほか 123 セル | 残す（四半期にも効くので `fact_overrides` では当てられない） |
| KLAC | `sti_concept` | FY52WEEK-BS-STI-OVERRIDE-DESIGN-1（07-19）。標準候補は 2021-03 に申告停止、BS の 99.0% に一致するタグに固定 | 132 セル | 残す |
| TER | `sti_concept` | 同上。1 年以内満期のタグが BS と完全一致 | 119 セル | 残す |
| V | `sti_concept` | 同上。`Investments` は他 9 銘柄が別の意味で使うので V だけ | 167 セル | 残す |
| CPRT | `cash_concept`・`cogs_concept` | CASH-TAG-MISSING-1（08-30）・LAYER3-COGS-CANDIDATE-TAG-EXPANSION-1（09-06）。新しい制限付き現金入りのタグが「最新の年が新しい候補が全期間の勝者」になる旧規則で全期間を置き換えた／売上原価は `CostDirectMaterial` だけ | 現金 70・売上原価 635 セル | 残す。**ただし現金の固定は 2023 年以降を欠けにしている**（§2.3） |
| CEG | `cogs_concept` | 同上（Purchased power and fuel が `CostDirectMaterial`） | 550 セル | 残す |
| JOBY | `cogs_concept` | 同上（`OtherCostAndExpenseOperating`。VST は 24% しか捕捉できないので意図して入れない） | 362 セル | 残す |
| HEI | `cash_concept`＋`cash_concept_fallback` | CASH-TAG-MISSING-1・12-23 の FY2026 の 10-K でタグが変わった | **0 セル**（Layer3 の期ごとの優先順位マージが旧規則の問題をもう起こさない） | **外す** |
| NVDA | `cross_filing_tags`（`short_term_investments` の 3 期） | NVDA-STI-TAG-UNIDENTIFIED-1（07-19）・BBAI-RDW-RUNWAY-VERIFICATION-1 後続（09-25）。非上場投資先の上場で単一タグが取れない。後続の 10-Q の 2 タグの合算が BS 原本と一致 | 24 セル（FY2026・2027Q1・2027Q2 の短期投資） | 残す（四半期を含む。新しい四半期は rcc の CHECK-49 が登録漏れを検知） |
| LOAR | `capex_concept` | FCF-DEFINITION-SINGLE-SOURCE-1 段5b（11-04）の試算で残した。やめると Q4 が TTM の逆算になり 2024Q4 が 2.787M→2.465M | TTM の FCF 2 セルだけ（92.305M→92.627M、+0.35%） | 残す。外す案もあるが値が動くので、判断を仰ぐ |

`fact_overrides.json` で済むものは **0**: 年次のセルにしか当てられず（`layer3_files.py:319`）、NVDA・IONQ・LOAR は四半期・TTM に値を持ち、残りは毎期の申告に効く（タグの固定）。

### 2.1 Layer3 の設定として残す形

表（`quarterly.py` 22〜292 行、約 270 行）を新しい `common/sec_data/ticker_overrides.py`（これから作る） に**そのまま移す**（コメントが出所の記録なので消さない）。GOOGL と HEI の固定は消す。読み手は `layer3_builder.py`（66・259〜340 行）・`quarterly.py`（497・984 行。normalized の経路）・`reader.py:472`・テスト 4 ファイルで、import 先を替える。`quarterly.py` に表の写しは残さない。

### 2.2 機械的な判定を試した記録（5 つの条件）

銘柄の固定を「機械的に決める規則」にできるかを、company_facts の年次（10-K・FY・約 1 年／期末の時点値）で測った。

| # | 条件 | 結果 |
|---|---|---|
| 1 | 固定のタグを**全銘柄の候補に足す** | 近年申告する銘柄が多く、足すと他の銘柄にも効く: IONQ のタグ 85 銘柄（うち 59 は別の候補も持つ）・CPRT/HEI の現金のタグ 97（92）・KLAC のタグ 39（38）・TER 35（34）・V 6（4）・JOBY 5（4）。CPRT/CEG の `CostDirectMaterial` は他に 1 銘柄（LYFT）だけだが、COGS と無関係の少額項目。**却下** |
| 2 | **年数の多い（被覆最多の）タグ**を選ぶ | 候補が 2 つ以上ある銘柄のうち、今の既定と選ぶタグが変わるのは 現金 30/96・売上原価 20/49・短期投資 15/41・売上 20/70・長期債務 21/79・CapEx 4/22。全銘柄の既定が動く。**却下** |
| 3 | **最新の期末が新しいタグ**を選ぶ（旧 parser の規則） | CPRT/HEI の現金では制限付き現金入りのタグが勝って過大になる。これが固定の理由。今の Layer3 は期ごとの優先順位マージなので HEI は 0 セル。CPRT は逆に 2023 年以降を欠けにする |
| 4 | **タグ名の規則**（Restricted を含むものは後回し・Current 接尾辞を優先） | 現金は条件の効果が今の優先順位マージと同じ。売上・売上原価・短期投資は名前に手がかりが無い（`CostDirectMaterial`・`OtherCostAndExpenseOperating`・`Investments` はどれも汎用名） |
| 5 | **大きさ・恒等式の検査**（候補間の比が 2 倍以上・売上−原価＝粗利） | 食い違いは検知できる（SOFI・IONQ を新旧とも検知、§1.1）が、**どちらが正かは決められない**（SOFI は手数料 130M と全社収益 1,100M、IONQ は調達額と営業収益）。BS の合計との照合は原本が要る |

機械的に決められる条件は無かった。固定リスト（引用つきのコメント付き）のまま Layer3 の設定にする。

### 2.3 CPRT の現金（要判断・今回は触らない）

固定は `CashAndCashEquivalentsAtCarryingValue` で、CPRT は 2023 年以降このタグの申告が無い。固定を外すと年次 2023〜2026・四半期 10 期（計 14 セル）が埋まる（FY2026 は 1,907.9M）。HEI に 12-23 に入れた `cash_concept_fallback` を CPRT にも入れる形が自然。値が動くので 7e には入れず、FINDINGS に 1 行置く。理論株価への影響は未試算。

## 3. テスト（SECParser を import する 22 ファイル）

parser に当たるテストを抜き出した（テスト関数・fixture・補助関数の参照を辿った）: **108 件・約 1,516 行**。

| 分類 | ファイル（件数・行） | Layer3 の側 | 扱い |
|---|---|---|---|
| 全部 parser の仕組みのテスト（8 ファイル 1,646 行） | `bs_entity_mixing`（14・239）・`bs_field_cross_year_misselect`（12・323）・`pl_field_cross_accn_alignment`（16・437）・`total_liabilities_backfill`（9・161）・`gross_profit_backfill`（6・100）・`fy_tag_provenance`（8・185）・`parser_merge_duration`（5・119）・`parser_period_length_validated_fields`（4・82） | 粗利の恒等式は `test_layer3_files.py::test_gross_profit_identity_breaks_both_or_neither`・年次の粗利の補完は `test_layer3_annual_gross_profit_backfill.py`（3）・負債合計の逆算は `test_layer3_definition_stage0.py`・純資産は `test_layer3_val_guard_stage1.py`（`_equity_ex_nci`）・期の判定は `test_quarterly_classify_period.py`・最初の申告は `test_first_filed.py`。fy タグ・FY 衝突の検査は 7d で消したログと一緒に読み手が無い | **消す**。実データの 5 件（CRM 2011・VRT 2017 の純資産、CRM 2017・2018 の売上・原価・粗利）は、Layer3 が最新の申告の値（CRM 2018 売上 10,540M、原価・粗利は無し）を採る設計で値が違う、または保持期間の外の年なので移せない。CRM 2017 の売上−原価−粗利の差は 39,000 ドル（0.0005%）で rcc の CHECK-46（許容 0.1%）が見ている |
| 一部だけ parser（14 ファイル 約 400 行） | `cash_tag_missing`（3/5）・`fcf_bottom_up_capex_concept`（5/6）・`tag_fallback_selection`（3/10）・`tangible_equity_tags`（6/10）・`pipeline_logic`（4/210）・`net_income_parent_attribution`（2/5）・`fcf_definition_single_source`（2/19）・`cf_lines`（2/23）・`fiscal_year_anchor_window`（1/32）・`conditional_tags_and_stale_latest`（1/16）・`preflight_check`（1/20）・`fiscal_label`（1/7）・`layer3_candidates_single_source`（2/3）・`rpo_no_substitute`（1/4） | 銘柄の固定は `test_layer3_ticker_overrides_single_source.py`・タグの候補の 1 か所は `layer3_candidates_single_source`・RPO は Layer3 側で同じ検査・無形資産の優先は `with_derived_intangibles`（残りの 4 件） | parser に当たる件だけ消す。`insurance_reserves`・`restricted_cash`（7d で作らないと決めた項目）の 3 件も消す。表の読み方のテスト（`ticker_restrictions_revenue_concept_values_are_valid_xbrl_tags` 等）は新しい表の場所で残す |

**Layer3 のテストに足すもの（3 件、約 130 行）**:

1. `basis_mix.shell_year_ends`（SPAC・殻の年）: **テストが 0 件**。7c で parser の `_resolve_bs_entity_mixing` の代わりにしたのに、ASTS 2020・SOUN 2021・VRT 2018・VRT 2019 の 4 年だけが当たることを確かめるテストが無い。実データで足す。
2. タグ競合の検知（§1.1）: SOFI 2019〜・IONQ 2022 を検知し、2 倍未満・1M 未満は出さない。
3. 年次の粗利の補完で売上・原価の片方が欠ける場合・複数年（parser のテスト 6 件のうち Layer3 に無い場合分け）。

parser のテストにあった旧会社名（`former_names`）の期間による BBAI・KULR・SPIR の判定は、Layer3 が `val` の accn で足りるので移さない（7 STEP 0 §1 のとおり）。

## 4. 行数の見込み

| | 消す | 足す |
|---|---|---|
| `parser.py` | 3,336 | — |
| `revenue_tag_conflict_check.py` | 約 63（188→約 125） | — |
| `fye_change_candidate_scan.py`・`__init__.py` | 4 | — |
| `TICKER_RESTRICTIONS`（GOOGL・HEI の分） | 約 15 | 新しい `ticker_overrides.py` の見出し 約 15（表の移動は ±0） |
| テスト | 約 2,050 | 約 130 |
| 文書・コメント | — | 約 60（SYSTEM_MAP・コメント・一覧の作り直し） |
| 計 | 約 −5,470 | 約 +205 → **正味 約 −5,300 行**（本番コード約 −3,400・テスト約 −1,900） |

## 5. 試算（本番の入口から。事例49）

`common/sec_data/update.py` の `process_ticker`（SEC は呼ばず手元の company_facts。取得の 3 つだけ差し替え、パース・書き手・normalize・TTM は本番のコード）を 103 銘柄全部で回した。

| 条件 | 結果 |
|---|---|
| 基準（今のコード）13 銘柄 | 実質の変更 0（丸め・時刻の 26 ファイルは戻した） |
| 7e の変更を入れた状態（parser スタブ・タグ競合の検査差し替え・GOOGL と HEI の固定を外す）103 銘柄 | **実質の変更 0**（丸め・時刻の 206 ファイルは戻した）。`ok 103 bad []` |
| 各銘柄の固定を外した場合（参考。13 銘柄を 1 つずつ・CPRT・SOFI はキーごと） | §2 の表のとおり。GOOGL・HEI 以外は値が動くので 7e では外さない |

理論株価・判定・保有・TANUKI／HypeCore／STONKS／ROTCE の出力: 読み手が読む `data/`・`normalized/`・`ttm/` が同じなので変化は 0（実装後は 7d と同じく SEC Data Update → HypeCore → Stonks → TANUKI の読み合いで確かめる）。rcc は parser を使わない（`report_consistency_check.py` の言及は注記だけ）ので NG 0・WARN 210 のままの見込み（実装時に確かめる）、出力の一覧（`sec_layer`）は書き手・読み手の記述が変わるので作り直す。

## 6. 実装の段取り（案）

1. `ticker_overrides.py` を作り、表を移す（GOOGL・HEI の固定は消す）。読み手の import を替える。
2. `revenue_tag_conflict_check.py`・`fye_change_candidate_scan.py` を Layer3 の側で書き直す。`__init__.py`・一覧のスクリプトの注記を直す。
3. `parser.py` と parser のテストを消す。足す 3 件のテストを書く。
4. コメント・文書（SYSTEM_MAP・`layer3_builder.py`・`quarterly.py`・`tag_definitions.py` ほか）を直し、一覧を作り直す。
5. 3 つのゲート（pytest・audit・rcc）→ push → kaihatsu に統合 → 読み合い。

**判断を仰ぐこと**: (a) LOAR の固定を外すか（TTM の FCF 2 セル +0.35%）。(b) CPRT の現金に fallback を入れるか（§2.3、別の件）。MSFT の D&A の固定の理由は原本で確かめていない。

## 決定（2026-12-23）

方針: **TICKER_RESTRICTIONS は、外した値が原本と合う銘柄は外す。合わない銘柄は理由を書いて Layer3 の設定（`ticker_overrides.py`）として残す。** LOAR の capex・MSFT の D&A・CPRT の現金は、原本の CF 計算書・貸借対照表で決めた。

| 銘柄 | 決定 | 原本で確かめたこと |
|---|---|---|
| GOOGL | 外す | 誰も読まない注記だけ（0 セル） |
| HEI | 外す | 外しても 0 セル |
| LOAR（capex） | **外す** | 外すと cf_lines（申告のCF計算書の行）の値になり、TTM（2025-09-30）の CapEx は 10,280→9,958（千ドル）、FCF は 92,305→92,627（+0.35%）。原本: 10-Q 2025-11-12（accn 0001193125-25-276199）の CF 計算書は 2025年の9か月 7,493・前年の9か月 **6,406**（2024-11-13 の10-Q では 6,084 だった組み替え後の値）、FY2024 は 8,871。外した値は 8,871＋7,493−6,406＝9,958 で、**同じ10-Qの当期と前年の累計どうしの差**になる。固定は古い 6,084 を引いて基準が混ざる（Q4-IMPLIED-BASIS-MIX-1 と同じ型） |
| CPRT（現金） | **外す** | `bs_lines` の貸借対照表の行の概念: FY2022 までは `CashAndCashEquivalentsAtCarryingValue`、**FY2023 の10-K（2023-09-28）以降は行のタグ自体が `CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents`**（以降の10-Q・10-K 全部）。固定すると2023年以降が欠けていた。外すと年次 2023〜2026・四半期 10 期（14 セル、FY2026 1,907.9M）が貸借対照表の行の値で埋まり、2022年以前は変わらない |
| CPRT（売上原価） | 残す | `CostDirectMaterial`（「Cost of vehicle sales」）。標準候補に無く、LYFT 等は別の意味で使う |
| MSFT（D&A 除外） | **残す** | CF 計算書の行は「Depreciation, amortization, and other」（FY2026 10-K accn 0001193125-26-323660 の R6: FY2026 38,534・FY2025 29,433・FY2024 20,958、百万ドル）。company_facts に合計のタグが無く、外すと入る部分和（Depreciation＋AmortizationOfIntangibleAssets）は FY2025 28.0B・FY2024 20.0B で行より小さい。原本と合わないので残し、理由を `ticker_overrides.py` に書いた |
| SOFI・IONQ・KLAC・TER・V・CEG・JOBY・NVDA | 残す | §2 の表のとおり（外すと 24〜768 セルが動く。四半期にも効くので `fact_overrides` では当てられない）。機械的な判定を 5 条件試した記録は §2.2 |

残す 10 銘柄は `common/sec_data/ticker_overrides.py` に移し、各銘柄のコメントに固定の理由を残した。モジュールの先頭から §2.2 を指す。

### 0. rcc の WARN 210→224 の 14 件

bot のデータ更新ではない。**14 件はすべて WARN-68（文書のパスが無い）**:

- 12 件: 7d で消した検査ログ（`fy_collision_log.json`・`fy_tag_mismatch_log.json`・`bs_identity_violations_log.json`・`fye_boundary_collision_log.json`・`*_log.json`）のパスが残る文書（`INV6B_UNREAD_KEYS_2026-11-28.md` 8・`TICKER_EXCEPTION_LEDGER.md` 2・`CLEANUP_CANDIDATES_2026-12-19.md` 1・`SYSTEM_MAP.md` 1）。7d の文書側の取りこぼし。
- 2 件: この STEP 0 が書いた「これから作る」`ticker_overrides.py`（行に「これから作る」と書いていなかった）。

12 件の行に「（7d で削除済み）」、2 件に「（これから作る）」を書き足して消した（7e の実装で `ticker_overrides.py` ができたので、後者は実在するパスになる）。

## 実装の結果（2026-12-23、ブランチ `parser-layer3-stage7e`）

- **消したもの**: `parser.py`（3,336 行）・parser のテスト 8 ファイル（1,646 行）・ほか 14 ファイルの parser のテスト（約 480 行）・`__init__.py` の export。`quarterly.py` の表（約 270 行）は `ticker_overrides.py` に移した（GOOGL・HEI・LOAR と CPRT の現金は外した）。
- **足したもの**: `ticker_overrides.py`・Layer3 のテスト 9 件（`tests/test_layer3_stage7e.py`: SPAC の年・タグ競合の検知・粗利の欠けの場合分け）・固定が戻らないテスト 2 件。`revenue_tag_conflict_check.py` を Layer3 の側で書き直し、`fye_change_candidate_scan.py` は `fiscal_label.FISCAL_DETECTION_KEYS` に差し替えた。
- **試算（本番の入口 `process_ticker` を 103 銘柄、実装後のコード）**: 実質の変更は CPRT の現金 14 セル（年次 2023〜2026・四半期 10 期。来歴を含め 70 セル）と LOAR の TTM（FCF 92.305→92.627M・CapEx 10.280→9.958M）だけ。**外した制限の分だけで、ほかは 0**（`ok 103 bad []`）。
- **読み合いの試算（TANUKI→HypeCore→TANUKI、公開のとおりの順、sim.py chain）**: 101 銘柄のうち理論株価が変わるのは **CPRT 23.21→24.35（+4.9%、TRIM→HOLD）と LOAR 24.68→24.72（+0.1%）の 2 銘柄だけ**。判定が変わるのは CPRT の 1 件。保有 11 銘柄は 0 変化（CPRT・LOAR は保有ではない）。CPRT は現金が欠けていたのが貸借対照表の行の値で入った分、LOAR は同じ10-Qの当期と前年の累計どうしの差になった分で、決定の欄で説明がつく。
- **計算方法の変更の印**: `config/method_change.json` に `PARSER-LAYER3-SINGLE-SOURCE-1-9`（scope は CPRT・LOAR。`sim.py scope --write` で作った）。
- **消えた行数（`python tools/count_close.py` の出力。実装の commit の中身と直前 `d13e85ec62` の比較）**: Python（本番側）82,450行・197ファイル → **79,109行・197ファイル（−3,341行。`parser.py` −1・`ticker_overrides.py` +1）**、テスト 48,147行・256ファイル → **46,165行・249ファイル（−1,982行）**。見込み（本番 −3,400・テスト −1,900）とほぼ同じ。
- **二重の規則の検出器**: rcc の CHECK-INV-3（二重の規則）は NG 0・WARN 0 のまま。`parser.py` が持っていた「タグ候補を選ぶ規則」の写しが消えたので、二重は減る方向。
- **ゲート**: pytest（`tests/ src/subport/day_trade/test_logic.py`）3495 passed・4 skipped（parser のテストを消した分、前の 3598 から減った）、audit 0、rcc NG 0。CPRT・LOAR の派生ファイル（CPRT の年次 4・四半期 10、LOAR の TTM）は新しいコードで作り直して同じ commit に入れた（入れないと rcc の CHECK-31「ファイルが Layer3 から作り直した値と違う」が NG 14 件になる）。
- **rcc の WARN**: 210→224 の 14 件（上の「0.」）は直した。実装でさらに、消した `common/sec_data/parser.py` のパスが残る文書の行 20 件が WARN-68 に出たので、行に「（段7eで削除済み）」と書いて消した。
