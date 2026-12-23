# PARSER-LAYER3-SINGLE-SOURCE-1 の残り STEP 0（2026-12-18、読み取りと手元の試算だけ。実装・公開・BACKLOG の書き換えはしない）

[[PARSER-LAYER3-SINGLE-SOURCE-1]] の段0〜2（定義の修正・四半期の貸借対照表・四半期の CF／PL／株数／RPO）が済んだ後に、まだ parser が値を自分で選んでいる箇所と、残りの段の案を出す。比べ方・試算の道具は `docs/architecture/PARSER_LAYER3_STEP0.md` と同じ（Layer3 の `val`＝最新の申告で、parser の年次の値を置き換えたらどうなるか。`tools/sim/sim.py run` で TANUKI を前後で回す。公開のデータ・Grok・SEC・Discord には触れていない。試算で書き換えた `common/sec_data/data` は `git checkout` で戻し、作業ツリーは元のとおり）。

## 結論（先に）

1. **四半期は parser が自分で選んだ値がもう残らない**（段1・段2で bs・cf・pl・株数・RPO を Layer3 の `val` に置き換え済み）。残るのは Layer3 に行が無いセル（parser だけ）と、parser が書かない項目だけ。
2. **年次はまだ全部 parser が自分で選んでいる**（唯一の例外はキャペックス〈`cf_lines`〉と FCF の式〈`fcf.py`〉）。今の保存済みの年次1,502本（96銘柄）のうち、期末日が決まる928本で Layer3 と値が違うセルは **1,372セル・96銘柄**（定義の違い454＝79銘柄、改訂 718＝75銘柄、丸め200＝40銘柄）。
3. **全部を `val` で一度に置き換えると理論株価が動く銘柄は18、判定が変わるのは2（WDC・SNPS）、保有11銘柄は0**。ただし大きい変化（WDC +147%）は「改訂後の値と原本の値が年ごとに混ざる」ことが原因で、置き換えの正しさではなく**基準の選び方の問題**（下の §4）。定義の違いの454セルだけなら判定0・最大 +12.2%（MSCI）。
4. 束ねた3件のうち **CAKE（四半期）は直っている。SOUN のSPACの年・VRT・ZS の D&A は年次がまだ直っていない**（年次の置き換えが要る）。
5. **LAYER3-QUARTERLY-KNOWN-ERRORS-1 の5件は、置き換えの前に直す必要はない**（§5）。
6. 段の案は「定義の違いだけ（段3）→ 改訂の基準を決めて PL・株数（段4）→ CF（段5）→ BS と古い年の扱い（段6）→ parser の廃止（段7）」（§6）。**parser の廃止の前に、Layer3 が持たない古い年（2015〜2019 年の約3,000セル）をどうするかを決める必要がある**。

## 1. parser が今も自分で値を選んでいる箇所

`common/sec_data/parser.py`（段7eで削除済み）（4,144行）の `_parse_raw_data` の流れで、年次・四半期とも company_facts から次の順に作る。**四半期は保存の直前に `quarterly_bs.replace_from_layer3`（`common/sec_data/quarterly_bs.py`）が Layer3 の `val` で上書きする**（`parse_and_save`）。年次にはこの上書きが無い。

| # | 箇所（`parser.py`） | 内容 | 四半期 | 年次 |
|---|---|---|---|---|
| 1 | `_extract_values`・`_extract_values_merged`・`_extract_values_best_candidate`・`_extract_single_key`・`_collect_own_data*`（約2,100〜3,300行） | 候補タグから年度・四半期ごとの値を選ぶ（本人の申告優先・期の割り当て・単位の補正） | 済（置き換え） | **まだ（主要な二重）** |
| 2 | `_resolve_quarterly_values`（81行） | 四半期の累計から単独四半期への差分 | 済（置き換え） | — |
| 3 | 銘柄別の概念の指定（`revenue_concept`・`ltdebt_concept`・`sti_concept`・`cash_concept`・`cogs_concept`・`capex_concept`・`cross_filing_tags`） | 銘柄ごとに採るタグを変える | 済 | まだ（Layer3 側は `conditional_tags.py` と自前の規則） |
| 4 | `_apply_fact_overrides`（`fact_overrides.json`、5銘柄） | 個別の手の上書き（GOOGL 2012・COHR 2009・CIX・ONDS ほか） | 済 | まだ |
| 5 | `_resolve_bs_entity_mixing`・`_align_stockholders_equity_to_sibling_accn`・`_backfill_total_liabilities_via_identity`・`_apply_cross_filing_tags` | 貸借対照表の別会社の値の混入・純資産の揃え・恒等式での負債合計 | 済 | **まだ** |
| 6 | `_align_cost_of_revenue_to_revenue_period`・`_backfill_cost_of_revenue_via_tag_sum`・`_align_revenue_to_cost_gross_profit_identity`・`_align_revenue_and_cost_to_gross_profit_own_accn`・`_backfill_gross_profit_from_revenue_cogs`・`_backfill_operating_income` | 売上・原価・粗利・営業利益の整合と逆算 | 済 | **まだ**（粗利は年次で parser だけ 269セル） |
| 7 | `_apply_dimension_aggregate_field_overrides`（`dimension_aggregate_registry.json`、10件） | 軸別の値の合算で売上等を作る | 済 | まだ |
| 8 | `_apply_cf_lines_capex`（`cf_lines.py`） | 年次のキャペックスは10-Kのキャッシュフロー計算書の行から（FCF-DEFINITION-SINGLE-SOURCE-1 段5b） | — | **済（Layer3 側の `cf_lines` を使う）** |
| 9 | `_set_free_cash_flow`（`fcf.py` の式） | FCF＝営業CF−max(0, \|CapEx\|−\|リース\|) | 書かない | **済（式は1か所）** |
| 10 | `_apply_fixed_registry_freeze`（`fixed_registry.json`、34銘柄） | 確認済みの年を入力だけ凍結して復元 | — | まだ（置き換えると凍結の意味が変わる） |
| 11 | `_check_bs_identity_violations` | 貸借対照表の恒等式の検査（記録だけ） | — | 記録だけ（値は変えない） |
| 12 | parser が書くが Layer3 に無い項目 | `insurance_reserves`・`restricted_cash`（読み手なし）・`free_cash_flow`（式で作れる）・`*_provenance`・`bs_tag_sources`（rcc・STONKS の期末日が読む） | 同じ | 同じ |

置き換え済み（段0〜2）: 四半期の bs・cf・pl・株数・RPO の979セル、Layer3 の定義の修正（負債合計・D&A の部分概念・保持期間）、valの守り（`val_guard.py`）、年次キャペックスの `cf_lines`。**年次の PL・株数・RPO・CF（キャペックス以外）・BS が、まだ parser 独自の選び方。**

## 2. まだの箇所ごとの、Layer3 と違うセルと効き（年次）

方法: 保存済みの `annual_*.json` 1,502本（96銘柄）それぞれについて、各項目の値と一致する Layer3 のエントリの期末日の多数決（段0・段2と同じ）で期末日を決め、同じ期末日の Layer3 の `val` と比べた。決まらない期（Layer3 が持たない古い年）は574本。**セルの一覧は `docs/architecture/PARSER_LAYER3_REMAINING_annual_cells.csv`**（違い・改訂・丸め・Layer3だけの 1,760行。parser だけは数だけ）。

区分: **定義の違い**＝`val`・`first_val` のどちらとも違う（定義・タグの選び方が違う）／**改訂**＝parser は原本（`first_val`）と同じで `val`（最新の申告）が違う／**丸め**＝相対差 0.1% 未満。

| 項目 | 違い | 改訂 | 丸め | Layer3だけ | parserだけ |
|---|---|---|---|---|---|
| cf.depreciation_and_amortization | **183** | 19 | 9 | 0 | 17 |
| cf.capital_expenditure | 66 | 20 | 15 | 6 | 0 |
| cf.operating_cash_flow・stock_based_compensation・buyback | 0 | 66 | 17 | 0 | 0 |
| bs.short_term_debt | 62 | 2 | 3 | 68 | 171 |
| bs.total_liabilities | 47 | 10 | 9 | 0 | 240 |
| bs.long_term_debt | 39 | 3 | 11 | 49 | 194 |
| bs.stockholders_equity | 16 | 17 | 24 | 3 | 250 |
| bs.cash_and_equivalents | 7 | 17 | 3 | 9 | 256 |
| pl.selling_and_marketing | 9 | 28 | 6 | 0 | 0 |
| pl.revenue | 5 | 21 | 5 | 0 | 0 |
| pl.net_income | 4 | 20 | 9 | 2 | 0 |
| pl.cost_of_revenue | 3 | 44 | 13 | 27 | 2 |
| pl のほか（EPS・粗利・営業利益・R&D・SG&A）・株数 | 5 | 371 | 47 | 0 | 339 |
| bs のほか（流動資産・流動負債・のれん・無形・総資産・短期投資・少数株主持分・優先株） | 8 | 80 | 29 | 224 | 1,462 |
| other.rpo | 0 | 0 | 0 | 0 | 705（Layer3 は四半期のみ） |
| 合計 | **454（79銘柄）** | **718（75銘柄）** | **200（40銘柄）** | 388（うち0が302） | 3,636 |

- **定義の違い**の主役は D&A（183セル。ZS・GEV の型）。parser は複数タグの合算や一部のタグ、Layer3 は段0で部分概念の足し算・再タグの突き合わせに直した値。直近（2024年以降）の違い125セルの内訳は D&A 53・短期債務22・キャペックス15・負債合計12・長期債務11・純資産5。
- **改訂**の718セルは、parser が原本の値、Layer3 が最新の申告（組み替え・非継続事業の再表示を含む）の値。大きいのは WDC（2023年度の売上 12.3B→6.3B、2024年度 13.0B→6.3B）・DELL（2020・2021年度の R&D・粗利の組み替え）・SNPS（2022・2023年度の原価・営業費の組み替え）・JNJ（2021年度の原価 29.9B→23.4B）・SOUN／VRT のSPACの年。
- **parserだけ**の3,636セルのうち 2,912セルは、Layer3 が持たない古い年（期末 2015〜2019 年。貸借対照表は Layer3 が約2019年からしか持たない）と粗利・営業利益の逆算（parser だけが作る）。RPO の705は年次のRPOを Layer3 が持たないため（`reader.py` の `get_rpo` が年次を読む）。
- **Layer3だけ**の388セルのうち302は0（`bs_lines` の「行なし」の0。段0の決めのとおり parser には足さない）。

### 理論株価への効き（`tools/sim/sim.py run`、101銘柄、置き換える項目を分けて試算）

| 置き換え | セル | 銘柄 | 理論株価が変わる | 判定が変わる | 保有11銘柄 |
|---|---|---|---|---|---|
| 年次の PL・株数（改訂・違い・丸め） | 590 | 59 | 9（**WDC +147.1%**〈TRIM→HOLD〉・JNJ +12.0%・NVT +5.9%・DELL +5.2%・SNPS +3.1%〈TRIM→HOLD〉ほか） | 2 | 0 |
| 年次の CF | 395 | 77 | 8（MSCI +12.2%・GEV −4.2%・MRVL +2.9%・ABBV +1.7%ほか） | 0 | 0 |
| 年次の BS | 387 | 65 | 3（CEG +3.6%・WMT −0.6%・ABBV +0.1%） | 0 | 0 |
| **全部**（上の合計） | **1,372** | 96 | **18** | **2** | **0** |
| **定義の違いだけ**（改訂・丸めは置き換えない） | **454** | 79 | 10（MSCI +12.2%・GEV −4.2%・CEG +3.6%・MRVL +2.9%・ABBV +1.7%ほか） | **0** | **0** |

- 段0のときの STEP 0 にあった DDOG −43%・ENTG +41%・ABBV +32%（年次のキャペックス・BS の定義）は、段0（定義の修正）と `cf_lines` の年次キャペックスで**もう出ない**。
- WDC・SNPS・JNJ の変化は**原因が置き換えの正しさではなく基準の混在**（§4）。保有（`portfolio.json` の11銘柄: ADBE・APP・AVGO・CELH・CRWV・NVDA・ONDS・PLTR・SOFI・SOUN・TSLA）は、どの組み合わせでも理論株価・判定とも変化0（+0.0%）。
- 画面・rcc・STONKS（直近の年次を読む）への効きは、STONKS の直近年次のセルで違いがあるかを段ごとの試算で確かめる（今回は TANUKI だけ試算。STONKS は外部取得が要り回していない）。

## 3. 束ねた3件は今直っているか

| 件 | 今 | 直るのは |
|---|---|---|
| CAKE の四半期の前年度末の列（短期債務 68.8M） | **直っている**（2026Q2: 短期債務0・長期 562.9M、2026Q3: 短期 563.7M・長期0。段1） | 済 |
| SOUN 2021年のSPAC（営業CF −0.86M、正しくは −66.2M。純利益 −0.98M 対 −79.5M）・VRT 2018・2019年（営業CF −0.71M 対 −221.9M、9.7M 対 57.5M） | **直っていない**（年次は parser のまま。Layer3 の `val` は正しい） | 年次の置き換え（`val`。`first_val` では直らない） |
| ZS の D&A（2024年 14.6M 対 66.3M、2025年 16.8M 対 104.4M） | **直っていない**（年次の違い。Layer3 が正） | 年次 CF の置き換え（定義の違いの段で直る） |

SOUN のSPACの年はFCFの履歴の表示だけに効き、理論株価は不変（BACKLOG の記載どおり）。

## 4. 置き換えの基準の問題（段の順を決める要）

年次を Layer3 の `val`（最新の申告）に置き換えると、**古い年だけ組み替え後の値、隣の年は原本の値**になる。例: WDC は2023年度の売上が 12.3B（原本）から 6.3B（Sandisk の分離後の組み替え）になるが、組み替えが及ばない古い年は原本のままで、売上の成長率の履歴が年ごとに別の基準でつながる（推奨成長率 0.06→0.18、理論株価 +147%）。`common/sec_data/basis_mix.py`（四半期の基準の混在の検出）と同じ問題が年次にもある。

案（決めてほしい）:
- (A) **定義の違い**だけ先に置き換える（改訂の718セルは置き換えない）。基準の混在を作らずに D&A・債務・負債合計・キャペックスの違い454セルが直る。判定0・保有0・最大 +12.2%。
- (B) 改訂の分は「同じ申告の年次の系列」で揃える（その銘柄の最新の10-Kが持つ5年分だけを `val` にし、それより古い年は原本のまま）。`basis_mix.py` の考え方を年次に広げる。WDC・DELL・SNPS・JNJ の型はこれで混在を作らない。
- (C) 全部を `val` に置き換える（WDC +147% のような動きを許す）。**勧めない**。

## 5. LAYER3-QUARTERLY-KNOWN-ERRORS-1（Layer3 の誤り5件）は、置き換えの前に直す必要があるか

**直す必要はない（置き換えで parser に入らない）。** 理由:

- 5件はすべて Layer3 の **Q4（年次−Q1〜Q3 の逆算）の net_income** で、JOBY 2020・RKLB 2020・AVAV 2021・RCAT 2024・RCAT 2023 の Q4。parser の四半期のファイルは10-Qの Q1〜Q3 だけで、Q4 の行を持たない（`quarterly_*.json` に Q4 は無い）ため、置き換えても入らない。
- 年次の置き換えでも入らない: JOBY・RKLB の年次の純利益は parser と Layer3 で同じ（違いなし）、AVAV は2018年度の改訂だけ、RCAT は2023年度の改訂と2024年度の丸めだけで、5件の元の誤りとは別。
- 印（`val_guard` の `known_error`）は Layer3 の Q4 のセルに付いており、parser に届く経路が無い。
- 副作用の確認: parser の四半期（Q1〜Q3）には、SPAC の期間の値が JOBY 2020Q3（−0.2M）・RKLB 2020Q3（−12.6M）で残っている（Layer3 の Q3 と同じ値で、`val` の置き換えの結果）。2020〜2021年の古い期で、TANUKI・STONKS が読む最新の四半期・直近の年次には届かない。**Layer3 側の直しの後に parser を作り直せば自然に揃う**ので、置き換えの条件にはしない。

## 6. 残りの段の案と順番

| 段 | 内容 | セル・効き（試算） | 公開 | 備考 |
|---|---|---|---|---|
| 3 | **年次の定義の違いだけ**を Layer3 の `val` に（D&A・短期債務・長期債務・負債合計・キャペックス・純資産ほか） | 454セル・79銘柄。理論株価10銘柄（MSCI +12.2%・GEV −4.2%）、判定0、保有0 | 計算方法の変更の手順（scope・派生・読み合い・印） | 先に D&A・キャペックスの違いが Layer3 と `cf_lines` のどちらが正かを原本で確かめる（MSCI・GEV・MRVL）。ZS の D&A がここで直る |
| 4 | **改訂の基準を決めて**年次の PL・株数を置き換える（§4 案B） | 〜590セル。(C) なら WDC +147%・判定2。案B の試算を段4の STEP 0 で出す | 同上 | SOUN・VRT のSPACの年（営業CF・純利益）もここ（`val` でないと直らない）。EPS・株数は段2b の印（分割の調整）と同じ規則 |
| 5 | 年次の CF の改訂（営業CF・SBC・買戻し）を同じ基準で | 〜100セル。理論株価の変化は小さい（MSCI・GEV は段3） | 同上 | 段4と1つにまとめてもよい |
| 6 | 年次の BS（改訂・丸め）と**古い年の扱い** | 年次 BS 387セルのうち違い200・改訂・丸め。理論株価3銘柄、判定0 | 同上 | **Layer3 に無い古い年**（2015〜2019年。parserだけ約2,900セル）と粗利・営業利益の逆算（約340セル）、年次の RPO（705セル）の行き先を決める。案: 年次の保持期間を伸ばす（`common/sec_data/retention.py`）／古い年だけ parser を残す／読み手が要らない年は捨てる（`get_roe_avg` は10年、FCF の履歴は5〜10年）。置き換え済みの四半期とは違い、ここは**設計の判断が要る** |
| 7 | parser の廃止（`parser.py` と `annual_*`・`quarterly_*` の書き手） | 段6までに動いた分だけ | 大 | `fixed_registry.json`（34銘柄の凍結）・`fact_overrides.json`（5銘柄）・`dimension_aggregate_registry.json`（10件）・期の割り当ての衝突の検知・`insurance_reserves`・`restricted_cash`・`free_cash_flow`・`*_provenance` の移し先。読み手（`reader.py` ほか17ファイル）は変えない |

順番の理由: 段3は基準の混在を作らず、判定0・保有0で、ZS・D&A・SOUN の一部（債務側）が直る。段4・5は基準の決め（§4）が先。段6は設計の判断（古い年）が先。段7は最後。各段で `tools/sim` の前後比較・scope・派生ファイル・読み合いを行う。

## 7. BACKLOG の本件の記述の書き直し案（書き直しは決めてから）

今の記述は約60行で、段ごとの経緯・STEP 0 の数字・公開の確認・INV-6b の16件の仕分けが1つの項目に混ざっている。次の3つに分ける案:

- **済んだ段**（1行ずつ。ID・日付・文書・公開の日）: 段0（2026-11-11）・段1（2026-11-16）・段2a／2b（2026-12-01、手順56 合格 2026-12-07）。詳細は各 STAGE の文書と BACKLOG_DONE.md に移す。
- **残りの段**（この文書の §6 の表）: 段3〜7 と、各段の「決めること」「効き」。
- **決まり**（数行）: 置き換えは Layer3 の `val`、0で埋めない、parser にない項目は足さない、Layer3 の保持期間は読み手が要る一番長い期間から導く（手で書かない）、読み手は変えない、各段で理論株価が5%を超えて動く銘柄・判定が変わる銘柄・保有銘柄は原本の申告で理由を一覧にする、基準の混在を作らない（§4）。INV-6b の16件の仕分けは別項目に分ける（本件の段とは独立）。

## 8. 決めてほしいこと

(a) 改訂の基準（§4）: 案A（定義の違いだけ先に）→案B（同じ申告の系列で揃える）の順でよいか。(b) 段6の古い年の扱い（保持期間を伸ばす／parser を残す／捨てる）。(c) 段3の前に D&A・キャペックスの違いが Layer3 と `cf_lines` のどちらが正かを原本で確かめる手順を入れてよいか。(d) 段の案（3〜7）と BACKLOG の3分割の書き直し。**実装は許可されていない。**

### 決定（2026-12-18、チャット側）
- (a) 段3は案A（定義の違いだけ）、段4・5は案B（同じ申告の系列で揃える）。案Bは `common/sec_data/basis_mix.py` を年次に広げる形で、新しい規則は作らない。
- (b) 古い年は、Layer3 の保持期間（`common/sec_data/retention.py`）を読み手が要る年数まで伸ばし、それより古い年は捨てる。parser は残さない。数字（年数・捨てるセル）は段6の STEP 0 で確かめる。
- (c) 段3の前に、原本（10-K のキャッシュフロー計算書）で正しい側を確かめる手順を入れる（MSCI・GEV・MRVL の D&A・キャペックス）。`cf_lines` の側が誤っていれば段3の前に止めて報告する。
- (d) 段3〜7は §6 の案のとおりに進める。BACKLOG の本件の記述は §7 の案で3つ（済んだ段・残りの段・決まり）に書き直した（中身は変えずに短くした）。
