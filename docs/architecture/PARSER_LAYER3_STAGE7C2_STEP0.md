# PARSER-LAYER3 段7c-2 STEP 0（読み取りと試算だけ。2026-12-23）

対象は `PARSER_LAYER3_STAGE7C_FROZEN_CELLS.md` の (b)(c) のうち、`known_error:PARSER-LAYER3-7C2-1` の印を付けた38セルと、値の無い6セル。
試算は、公開するブランチ（kaihatsu の今の HEAD）のコードを**本番の入口**（`update.py` の `process_ticker`。SEC への取得だけを手元の company_facts に差し替え、パース・Layer3・書き手・normalized・TTM は本番のコード）から全103銘柄で回し、そのあと TANUKI → HypeCore → TANUKI を回して取った（CHAT_RULES 事例49）。前の値は同じ入口で何も変えずに回して作り、コードの変更なしで差が 0 になることを先に確かめた。**コードは変えていない**（試算のあと全部戻した）。

## 結論（先頭）

| 項目 | 結果 | 勧め |
|---|---|---|
| **b1** first_val を全候補タグで最も早い申告の値に | **全項目に当てると悪化**（166セル。合算・債務の項目で部分の値になる）。**売上・売上原価だけ**に当てると直る。AMD 2016・2017（売上・売上原価・粗利）、LMT 2016・2017、JNJ 2017 の粗利の恒等式。ほかに変わるセルは全銘柄で56（16銘柄、年次のみ）。理論株価・判定・保有は **0件**。basis_mix の判定は前後で同じ。rcc NG 0 / WARN 215（印4セルを外した状態） | **規則で直す**（売上・売上原価だけ） |
| **b3** OtherLongTermDebt を候補から外す | **前提が違った**。候補の `OtherLongTermDebt`（完全一致）を採っているのは ONDS の2023の3四半期だけで、外してもセルは変わらない。CSGP 2019 の 133.72M は、`bs_lines.classify` の名前の規則が `OtherLongTermDebtNoncurrent` を長期債務の行に数えるため。この規則を直すと CSGP は直るが、**MRVL 2022Q1（4,674.9M→1.1M）と RBRK 2025（322.3M→0）が壊れる**（この2社は同じタグが本物の長期借入金の行） | **規則では直さない**。CSGP 2019 は `fact_overrides` に 0 を引用つきで入れる |
| **c1** 短期債務・短期投資の足し合わせ | **タグの足し合わせは二重に数える**（下の §3）。BS の行の合計が正だが、`bs_lines` は2021年以降の申告だけで、KO の「Loans and notes payable」は独自タグ（`ko:LoansAndNotesPayable`）で分類に当たらない。AMZN は貸借対照表に債務の行が無い | **規則では直さない**。印のまま（33セル、すべて2023年以前、理論株価に効かない） |
| **AMD 2022 D&A** | 値が無い原因は、最新の申告で `OtherDepreciationAndAmortization` の意味が変わったため（§4） | `fact_overrides` に 4,174M を引用つきで入れる（1セル） |

## 1. b1（first_val の規則）

**今の規則**: `quarterly._process_entries` は、候補のタグごとに first_val を出す。first_filed だけは、タグをまたいだ最小に揃えている（`earliest_filed_by_period`、LAYER3-FIRST-FILED-DATE-1）。first_val は各タグの値のまま。AMD 2016 の売上は、`SalesRevenueNet`（2017年の10-Kまで）が 4,272M、`RevenueFromContract…`（2018年の10-Kで ASC 606 に組み替えて初めて現れる）が 4,319M。Layer3 は後者を採るので first_val が 4,319M になり、売上原価（旧タグの値）と組むと粗利の恒等式が合わず、書き手が売上原価と粗利を欠けにしていた。

**試した規則**: `_with_first` で、同じ期に別のタグが先に申告していたら、その最初の申告の値を first_val にする（`earliest_first_by_period`: 期ごとに全タグで最も早い（提出日, 値）。同じ提出日は優先順位が先のタグ）。first_filed は今のまま。

**案A（全項目に当てる）**: 166セル（年次の値のセル）が変わる。うち合算・別の行を採る項目で部分の値になる: AVGO 2023 D&A 3,749M→1,004M、CSGP 2019・2020 の設備投資が2倍（46.2M→92.4M）、CRM 2017 長期債務 2,008M→1,116M、AAPL 2014 短期債務 0→6,308M、CAKE 2016 D&A 88.6M→176.0M ほか。**採らない**。

**案B（`revenue`・`cost_of_revenue` だけ。候補のタグが同じ概念の呼び名の違い）**: 年次の**26ファイル・16銘柄・56セル**（四半期のファイルは0）。
- 粗利の恒等式が直って欠けが埋まる（売上原価・粗利が None→値）: **AMD 2016・2017**（売上 4,272M・5,329M、売上原価 3,274M・3,506M、粗利 998M・1,823M。恒等式が合う）、**LMT 2017**（売上 49,960M→51,048M、売上原価 45,500M、粗利 5,548M）、**JNJ 2017**（売上原価 25,354M、粗利 51,096M＝当時の値）。同じ型で**ほかにも**: DELL 2017・2018、MSFT 2016・2017（売上 91,154M→85,320M＝当時の `SalesRevenueNet`）、SMCI 2015・2016。
- 売上が当時の値に戻る: LMT 2016（47,290M→47,248M）、ETN 2012（0→16,311M）、TDY 2012（831.7M→2,127.3M）、BKNG 2016・2017（千ドル単位の丸め 10,743M→10,743.006M）。
- 売上原価・粗利が当時の値に変わる（最初の申告の値）: ABBV 2016・2017（±1M）、CAT 2016・2017（28,044M→28,309M ほか）、CRM 2017（+39千）、HWM 2017（10,221M→10,357M）、KO 2017（+1M）、LLY 2016・2017（5,710M→5,655M ほか。営業利益も連動）、MSCI 2013・2014（240.7M→328.3M。2016年の組み替え前の `CostOfServices` が最初の申告）。どれも「最初の申告で出した値」で、凍結と同じ定義になる。
- 全銘柄（本番の入口）: 理論株価が変わる銘柄 **0**・判定が変わる **0**・保有 **0**（TANUKI→HypeCore→TANUKI）。old 年は TANUKI が読まない。
- **basis_mix との関係**: `basis_mix.py` は first_val と今の値の差（売上・営業利益・CapEx）で組み替えを判定する。新しい規則は first_val の取り方を既存の first_filed の規則に揃えるだけで、判定の規則は変えない。全銘柄の `basis_mix.from_store` の出力は前後で**同じ**（混在 1銘柄、中身も同じ）。
- **印**: 直るセルから外す＝AMD 2016・2017 売上、LMT 2016・2017 売上の4つ。外した状態で rcc は NG 0 / WARN 215（前と同じ）。
- 実装の大きさ: `quarterly.py` に関数1つ・`_with_first` に数行、`layer3_builder.py` に定数1つ（`FIRST_VAL_ACROSS_TAGS_FIELDS = ("revenue", "cost_of_revenue")`）と呼び出し1行。

## 2. b3（OtherLongTermDebt）

- 候補のタグの表（`tag_definitions.LONG_TERM_DEBT`）にあるのは `OtherLongTermDebt`（`…Noncurrent` ではない）。全銘柄でこの候補が実際に値の出どころになっているのは **ONDS の2023Q1〜Q3（3四半期）だけ**。候補から外してもセルは変わらない（ONDS は `bs_lines` の行で埋まる）。
- CSGP 2019 の長期債務 133.72M の出どころは **`bs_lines.classify` の規則** `\w*(Debt|…)\w*(Noncurrent)` が、会社の BS の「その他の長期…」の行のタグ `us-gaap:OtherLongTermDebtNoncurrent`（2019-12-31 は 133,720,000。同じ時点の `LongTermDebtNoncurrent` は 0）を長期債務の行に数え、`prefer_face_debt` が Layer3 の 0 を置き換える。
- 試し: 規則に `(?!Other)` を足すと CSGP 2019 は 0 になる。しかし **MRVL 2022Q1（4,674,853,000→1,146,000）・RBRK 2025（322,341,000→0）が壊れる**。MRVL の BS では `OtherLongTermDebtNoncurrent`（4,673.7M）が長期借入金の行そのもの、RBRK も同じタグが本物の借入金。名前では見分けられない。ほかに変わるセルは0。
- 欠けになる期（このタグだけで作っていて、直すと欠けになる期）は、上の MRVL・RBRK の2セルが「別の値になる」で、欠けにはならない。
- 勧め: CSGP 2019 だけ `fact_overrides.json` に `long_term_debt = 0`（FY2019 10-K、accn 0001057352-20-000036、filed 2020-02-26、貸借対照表）を引用つきで入れる（`fill_missing` なし＝既存の値を置き換える。7c の書き手がこの形を扱う）。入れるときに 10-K の貸借対照表（R2・R4）を読み直して引用を書く。

## 3. c1（短期債務・短期投資の足し合わせ）

**タグを足す規則を試した**: 短期債務 = `DebtCurrent` があればそれ、無ければ（`ShortTermBorrowings`〈無ければ `NotesPayableCurrent`〉＋`CommercialPaper`＋`LongTermDebtAndCapitalLeaseObligationsCurrent`〈無ければ `LongTermDebtCurrent`〉＋転換社債・その他の1年内）。全銘柄・全期（3,345期）で、今の Layer3 と、2021年以降の申告の貸借対照表の行の合計（`bs_lines`、正）と比べた。
- 今の Layer3 と違う期 268。うち貸借対照表の行の合計がある122期で、足し合わせが行の合計と一致したのは **2期だけ**。多くは**二重に数える**: AMAT（`ShortTermBorrowings` と `LongTermDebtAndCapitalLeaseObligationsCurrent` が同じ金額を別の注記で持つ。799M の行に対し 1,499M）、AMD（753M に対し 1,503M）、ADSK、KO 2019（15,247M に対し 25,254M）、HWM 2019（1,034M に対し 2,068M）。
- 二重に数える恐れの検出（合計の行と内訳の行が両方ある期）: `DebtCurrent` と内訳2つ以上が同じ申告・同じ時点にある期は **53**。うち内訳の合計が合計の 1% 以内で一致 43、内訳の合計が合計を超える（重なっている）**10**。合計の行が無い期は、重なりを機械で見分ける材料が無い。
- 結論: **タグの足し合わせの規則では二重計上を避けられない**。貸借対照表の行（`bs_lines`）が正だが、2つの壁がある。
  1. `bs_lines` は2021年以降の申告しか取っていない（`cf_lines.FROM_FILED`）。KO 2013 などは取っていない。
  2. KO の「Loans and notes payable」は独自タグ `ko:LoansAndNotesPayable` で、`classify` の名前の規則（`…Current` で終わる）に当たらず、取っても短期債務は `LongTermDebtCurrent` の 1,024M だけになる。AMZN は貸借対照表に債務の行が無い（`bs_lines` の合計は 0）ので、行の合計では凍結の 8,494M＋147M にならない（注記の値）。
- 試し（SEC 取得1件、原本の確認）: KO FY2014 の10-K（accn 0000021344-15-000005）の貸借対照表の行を `fetch_filing` で取ると、短期投資は `MarketableSecuritiesCurrent` 3,147M と `OtherShortTermInvestments` 6,707M の2行（足すと 9,854M＝貸借対照表の合計）。短期債務は上の理由で 1,024M だけ。**短期投資は行の合計で直る見込み、短期債務は分類の規則（行の位置〈流動負債の中〉で拾う）が要る**。
- 勧め: c1 は規則で直さない。33セル（KO 20・HWM 9・AMZN 3・INTU 2013 の短期投資 1）は、印のまま（理論株価に効かない。TANUKI・HypeCore は四半期の最新の値を読む）。個別に直すなら `fact_overrides`（R ページを読んで33セルに引用）。

## 4. AMD 2022 の D&A（値が無い原因）

`depreciation_and_amortization` の年次エントリが 2022-12-31 に無い。FY2022 の申告は `OtherDepreciationAndAmortization` 4,174M（2023-02-27 の10-K、accn 0000002488-23-000047。2024-01-31 の10-K も同じ値）で、**これが合計そのもの**（Depreciation 439M と償却の合計）。ところが 2025-02-05 の10-K（FY2024、accn 0000002488-25-000012）で同じ期の値が **626M に改訂**され（`Other` を償却の残りの部分に定義し直し、償却は `AmortizationOfIntangibleAssets` に分けた）、Layer3 は最新の申告の値を採る。
`Other` は「部分の材料だけで単独では採らない」規則（D&A の規則4・5）で、相手の `AmortizationOfIntangibleAssets` の FY2022 の年次の値が company_facts に無い（9か月 2,500M と Q3 だけ）ため足し合わせが成立せず、欠けになる。2023 以降は両方あるので 3,442M（642M＋2,800M）になる。
- 直し方: `fact_overrides.json` に AMD 2022 の D&A 4,174,000,000（FY2022 10-K、accn 0000002488-23-000047、filed 2023-02-27、キャッシュフロー計算書の「Depreciation and amortization」）を `fill_missing` で入れる（1セル）。規則で直すなら「最初の申告で `Other` が合計だった期」を見分ける規則が要り、1銘柄の事情なので勧めない。

## 5. 案（2つ）

- **案1（勧め）**: b1 を規則で（売上・売上原価だけ）＋ CSGP 2019 長期債務 0 と AMD 2022 D&A 4,174M を `fact_overrides`（引用つき）。b3・c1 の規則は入れない。印は **38→33**（AMD 売上2・LMT 売上2・CSGP 1 を外す。残りは c1 の33セル）。公開は SEC Data Update を1回（Layer3 の書き手が走る）。理論株価・判定・保有の変化は試算で 0。
- **案2**: 案1 に加えて、c1 の33セルを、各申告の貸借対照表の R ページを読んで `fact_overrides` で個別に直す（KO 20・HWM 9・AMZN 3・INTU 1。短期債務は行の合計、AMZN は注記）。印は全部外れる。作業は大きく（33セルの原本確認）、価格への効きは 0。

## 6. 公開の手順（案1のとき）

`fact_overrides.json` の CSGP・AMD の2か所、`val_guard.KNOWN_ERRORS_ANNUAL` から5セルを外す、`quarterly.py`・`layer3_builder.py` の b1。計算方法の変更の印（scope）は本番の入口の前後から作る（手順どおり。理論株価は動かないので、変わるのは古い年の年次の値だけ）。ゲート3種のあと push → SEC Data Update。

## 決定（2026-12-23、案1を縮めた）

b1 は入れない（APLD の部分的な組み替えで TTM が動き、Q4 の逆算の規則の変更が要ることが分かった。価格に効かない印つきのセルのために全銘柄の TTM に効く規則は変えない）。入れるのは fact_overrides の2件（CSGP 2019 の長期債務 0・AMD 2022 の D&A 4,174M、引用つき）と、それで直る CSGP 2019 の印の取り外しだけ（印 38→37）。残りのセルは印を残す。7c-2 は 7d の前提ではない。Q4 の逆算の基準の混在は BACKLOG の Q4-IMPLIED-BASIS-MIX-1 に登録だけ。
