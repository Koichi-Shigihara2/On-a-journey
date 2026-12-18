# LAYER3-DA-PARTIAL-CONCEPT-MRVL-1 STEP 0（2026-12-18。読み取りと試算だけ。コードもデータも変えていない）

## 0. 段3の読み合い（HypeCore → TANUKI）

済み。TANUKI（run 50254109415、手動）→ HypeCore（run 50311027416、手動）→ TANUKI（run 50311427903、HypeCore の完了で自動）。
- HypeCore: `PARSER-LAYER3-SINGLE-SOURCE-1-3` の印は scope 28銘柄だけ。
- 2回目の TANUKI: この ID の印は 0 件（再び付かない）。理論株価の変化 0。
- 判定の変化は HEI（TRIM→HOLD）と LLY（HOLD→TRIM）。どちらも scope の外で理論株価は動いていない（HypeCore の再実行の相場の分と見ているが、原因までは確かめていない）。

## 1. MRVL の年次の D&A（どこで約10%欠けるか）

MRVL の10-Kのキャッシュフロー計算書は、D&A を**2行**に分ける: 「Depreciation and amortization」（無形資産の償却を含まない）と「Amortization of acquired intangible assets」。合計がキャッシュフローの D&A。

| 年度（期末） | CF 原本の2行（百万$） | 原本の合計 | Layer3 | 差 | Layer3 が採ったもの |
|---|---|---|---|---|---|
| FY22（2022-01-29） | 265.9 ＋ 979.4（償却のタグ） | 1,245.3 | 265.9 | −78.6% | `DepreciationAndAmortization` 1本 |
| FY23（2023-01-28） | 304.9 ＋ 1,087.4 | 1,392.3 | 304.9 | −78.1% | 同上 |
| FY24（2024-02-03） | 299.8 ＋ 1,097.9 | 1,397.7 | 1,246.1 | −10.8% | `Depreciation`＋`AmortizationOfIntangibleAssets` |
| FY25（2025-02-01） | 304.3 ＋ 1,052.6 | 1,356.9 | 1,229.6 | −9.4% | 同上 |
| FY26（2026-01-31） | 348.6 ＋ 942.0 | 1,290.6 | 1,163.7 | −9.8% | 同上 |

companyfacts のタグ（MRVL）:
- CF の D&A の行（348.6 ほか）は **`OtherDepreciationAndAmortization`**（FY22 以降。これまで Layer3 の候補に無い）。
- 無形資産の償却の行は `AmortizationOfIntangibleAssets`（FY22〜FY26 の5年）。
- `Depreciation`（有形固定資産の減価償却。FY26 221.7）は CF の行の**一部**と見られる（Other より小さい）。
- `DepreciationAndAmortization` は FY22・FY23 の2年だけ（値は CF の1行目と同じ＝無形資産の償却を含まない）。`DepreciationDepletionAndAmortization` は無い。

欠ける理由は2つ:
1. **足していない概念**（FY24〜26、−9〜11%）: 部分概念の足し算が `Depreciation`＋償却。CF の1行目（Other）は有形の減価償却より大きく、差の 127〜152M（ソフトウェア・その他の償却）が足されない。
2. **合計のタグが部分だった**（FY22・FY23、−78%）: 採った `DepreciationAndAmortization` は CF の1行目だけで、無形資産の償却（約1,000M）が入っていない。二重に足した概念・期の取り違えは無い。

四半期の MRVL も同じ形（無形資産の償却のタグだけを採る四半期がある。7四半期が 5%以上小さい）。

## 2. DA-TAG-SELECTION-RULES-1 の規則1〜3が当たらない理由

| 規則 | 条件 | MRVL |
|---|---|---|
| 1 | 合計のタグの値が部分（Depreciation か償却）に一致〈0.5%、または 5% 以内で和の0.9倍未満〉なら、和に替える | FY23 の合計のタグは 304.9。Depreciation（126.8）とも償却（1,087.4）とも一致しない。第3の部分（Other）だと判定できない |
| 2 | 部分のタグだけを採った期（`partial_concept_only`）で、隣の期が合計のタグかつ値が 0.5倍未満なら欠けにする | FY24〜26 は `partial_sum`（足し算の期）なので対象外。FY22・23 は合計のタグ |
| 3 | 四半期の `period_days` が105日超なら採らない | 年次で対象外 |

分け方: **規則の側の誤りではない**。規則1〜3は「候補のタグの中でどれを採るか」の規則で、MRVL の欠けは**候補の集合に Other が無い**ことと、**合計のタグ同士が食い違うときの規則が無い**ことから来る。別の規則（4・5）が要る。
- 規則4（部分の組み替え）: `OtherDepreciationAndAmortization` を `Depreciation` の代わりの部分に加え、`AmortizationOfIntangibleAssets` が Other より大きい期だけ Other＋償却を和の候補にする（償却が Other より大きければ、償却は Other に入っていない）。
- 規則5（合計の食い違い）: 合計のタグが2つ以上あり値が食い違う期は、大きい方を採る（下の原本の確認で6社すべて大きい方が CF の行）。

## 3. 全銘柄の機械的な探索（`common/sec_data/data/*/company_facts.json` 全101銘柄、年次は2015年以降）

基準: Layer3 の年次 D&A が、同じ期末の「合計のタグ（`DepreciationAndAmortization`・`DepreciationDepletionAndAmortization`・`DepreciationAmortizationAndAccretionNet`）」または「Other＋償却」の最大より 5%以上小さい期。
**年次 56期・13銘柄**（四半期 44期・11銘柄。ほぼ同じ銘柄。四半期は原本を確かめていない）。

| 形 | 期 | 銘柄（期の数） | 原本の確認 |
|---|---|---|---|
| 合計のタグが2つあり食い違う（Layer3 が小さい方）= 規則5 | 28 | FICO 2・JOBY 5・HWM 4・ELF 6・SOUN 2・VST 9 | **6社とも原本の CF の行 ＝ 大きい方**（FICO 2026: 16.718 対 10.6、SOUN 2025: 34.130 対 1.0、JOBY 2023: 30.493 対 24.4、VST 2019: 1,876 対 1,640、HWM 2019: 536 対 295、ELF 2018: 17.861 対 7.6） |
| 同上（AAPL 2016・APLD 2022） | 2 | AAPL 1・APLD 1 | 未確認 |
| 同上だが定義の問題 | 6 | CEG 2020〜2025（`DepreciationAmortizationAndAccretionNet`。2025: 985 対 2,601） | 未確認（核燃料・資産除去債務の増加分を含む行かもしれない。定義を決める） |
| Other＋償却が大きい = 規則4 | 5 | MRVL（FY22〜26） | 確認済み（上の表） |
| 同上 | 5 | AMD（Other 系 2020〜2025） | 2023 のみ確認: 原本 3,453 対 Layer3 3,241（−6%）。AMD の年次ファイルは2025年が**凍結**（parser の値 521M〈Layer3 2,821M〉のまま。直しても年次は変わらない） |
| 同上（誤検出） | 9 | ESTC 2018〜2026 | **原本＝Layer3**（FY2020: 原本 12.859＝Layer3 12.9。Other に償却が入っているので Other＋償却は二重）。規則4の「償却が Other より大きい期だけ」で外れる |
| 同上 | 1 | ONDS 2021 | 未確認 |

2021年以降は 39期・11銘柄（AMD・APLD・CEG・ELF・ESTC・FICO・JOBY・MRVL・ONDS・SOUN・VST）。13銘柄はすべて TANUKI の101銘柄に入っている。

## 4. 直した場合の理論株価・判定への効き（`tools/sim`、`chain` の前後、101銘柄）

**D&A は理論株価に効く経路が1つある**（12-12 の「表示と TTM だけ」は不正確）: 最新の年次の D&A → `pipeline.py` の `calc_fundamental_growth(depreciation=…)` → `g_fundamental`（再投資 = CapEx − D&A ＋ 運転資本の増減）→ `growth_sanity` の実測の指標。TTM の D&A（`fcf_latest_components.da`）は表示だけ。

試算: 最新の年次の D&A を原本（または原本に近い候補）に替えた6銘柄（FICO・JOBY・SOUN・VST・CEG・MRVL。AMD は凍結で除く）。
- 理論株価が変わる: **2銘柄**。FICO 886.16→906.92（+2.3%）、CEG −40.01→−40.30（+0.7%）。MRVL・JOBY・SOUN・VST は変化 0。
- **判定の変化 0**。保有銘柄（SOUN・ONDS ほか）は +0.0%。

## 5. 案（2つ）

**案A（推奨）: 規則を足す（`layer3_builder.py`、規則4・5）。** 規則4（Other＋償却。償却が Other より大きい期だけ）と規則5（合計のタグの食い違いは大きい方）を `_add_partial_sum_series` と同じ場所に。`DepreciationAmortizationAndAccretionNet` は候補に足さず、CEG は定義を決めてから別に。効き: FICO・JOBY・HWM・ELF・SOUN・VST・MRVL・AMD の年次と四半期の Layer3 が変わる。年次の parser の値は段3の置き換えで追従（凍結の年は変わらない）。TTM の D&A と FCF の内訳の表示が変わる。理論株価は上の2銘柄。計算方法の変更の手順（試算・scope・印・読み合い）を回す。規模は小さい（約40行＋テスト）。

**案B: CF計算書の営業CFの区分の行を取る**（`cf_lines.py` を投資CFの区分から営業CFの区分に広げ、D&A の行を原本どおりに合計する）。タグの付け方に依らず原本と一致するが、2021年より前の申告は取れず（タグの規則のまま）、取得量と行の分類の表が増える。案Aで足りない会社（独自の行分け）が出たときの次の手。

## 6. 決定（2026-12-19）と実装

**案A を採る。** 条件は3つ。

1. **規則5は、入れ子の関係があるときだけ**: 大きい方が合計の概念で、小さい方がその一部の概念のときだけ大きい方を採る（`DepreciationAndAmortization` ⊂ `DepreciationDepletionAndAmortization` ⊂ `DepreciationAmortizationAndAccretionNet`）。入れ子の向きが逆の食い違い（上位が小さい）は採らず、エントリに `total_tag_conflict` の印を付ける。5%以内の差は丸めとして入れ子の食い違いにしない（ALAB: 5.0 対 5.1）。
   理由: **「大きい方が正」とは限らない**。2026-10-10 の `share_unit_fix.py`（LAYER2-SHARES-UNIT-THOUSANDS-1）で、同じ期の食い違う2値のうち MSCI は小さい方が正しかった。大きさでなく、概念の入れ子で決める。
2. **D&A の範囲はキャペックスの範囲にそろえる**: 増加分・核燃料の償却を含む行（`DepreciationAmortizationAndAccretionNet`）は、キャペックスがその対象を含む期だけ採る。**登録の一覧は持たない**（2026-12-19 の改め。下の「範囲の機械的な判定」）。CEG は 10-K FY2025 で『Capital expenditures』に核燃料の取得が入る（支出の約29%）ことと、CF の行が『Depreciation, amortization, and accretion, including nuclear fuel and energy contract amortization』（2,601M）であることを確かめた。
3. **規則4**: `OtherDepreciationAndAmortization`＋無形資産の償却（償却が Other より大きい期だけ。ESTC は対象外）。Other と同じ値の合計のタグ（MRVL FY22・FY23）は部分なので和に替える。和どうしは大きい方。

実装: `common/sec_data/layer3_builder.py` の `_apply_da_scope_rules`（範囲の判定は `da_range_includes_accretion` の1か所）（DA-TAG-SELECTION-RULES-1 の規則と同じ1か所。`_add_partial_sum_series` の後・優先順位のマージの前）。候補に `OtherDepreciationAndAmortization`・`DepreciationAmortizationAndAccretionNet` を足したが、単独では採らない（材料だけ。再タグの突き合わせの相手からも外した）。テスト: `tests/test_da_scope_rules.py`（MRVL 4期・FICO・JOBY・HWM・ELF・SOUN・VST が原本の CF の行と一致、ESTC・MSCI は変わらない）。

### 全銘柄の前後比較（Layer3 の D&A、101銘柄）
- 変わる期: **年次 47・四半期 110、11銘柄**（VST・MRVL・CEG・SOUN・AMD・JOBY・ELF・HWM・FICO・AAPL・APLD）。この11銘柄以外は1期も変わらない（ESTC・MSCI・ONDS・FLYW・ALAB を含む）。
- 年次の2つの見方との一致: STEP 0 の探索（56期）のうち、ESTC 9・ONDS 1 は誤検出か未確認で変えず、AMD の2020・2021（Other 単独の期）も変えない。
- 年次ファイル（parser）への追従（段3の置き換え）: **37セル・8銘柄**（VST 9・ELF 6・CEG 6・JOBY 5・MRVL 4・SOUN 4・FICO 2・APLD 1）。HWM・AMD の年次は凍結で変わらない。AAPL 2016 は置き換わらなかった（原因は未確認。FINDINGS）。TTM は 7銘柄（AMD・CEG・HWM・JOBY・MRVL・SOUN・VST）。
- `total_tag_conflict` の印: CPRT・CRM・DDOG・ONDS・SOUN の一部の期（採らずに印のみ。値は変わらない）。

### 理論株価・判定・保有（`tools/sim` の `chain`、前後）
- 理論株価が変わる銘柄: **FICO 886.16→906.92（+2.3%）、CEG −40.01→−40.30（+0.7%）**。ほかは変化 0。
- **判定の変化 0。保有銘柄（ADBE・APP・AVGO・CELH・CRWV・NVDA・ONDS・PLTR・SOFI・SOUN・TSLA）は +0.0%**。
- scope（`config/method_change.json`、ID `LAYER3-DA-PARTIAL-CONCEPT-MRVL-1`）: 7銘柄（`fcf_estimation.da` が変わる AMD ほか。判定・funda・乖離率・理論株価・stage が変わるのは CEG・FICO の2つ）。

### 範囲の機械的な判定（2026-12-19。登録の CEG・VST・SOUN をやめた）
- 判定（`layer3_builder.da_range_includes_accretion(ticker, end)`、銘柄・期ごと）: Layer3 のキャペックス（`cf_lines` の ppe＋software）が増加分の対象を含むか。対象（核燃料の取得）の行が投資CFの区分に**キャペックスと別にあり、その期に払い出しの値がある**ときだけ「含まない」（その分は D&A の増加分の行に入っていても、キャペックスに無い）。別の行が無ければ、取得はキャペックスの行に入っているので「含む」。`cf_lines` の記録が無い期（2021年より前）は、同じ銘柄のほかの期に別の行があれば「含まない」、無ければ「含む」。含む期は増加分を含む行を採り、含まない期は採らず `total_tag_conflict` を付ける。
- **SOUN が登録に入っていた理由**: SOUN はこのタグ（`DepreciationAmortizationAndAccretionNet`）が CF の D&A の行そのもの（原本 2025: 34.130）で、増加分は無く、`DepreciationDepletionAndAmortization` は注記の一部（1.0）だったため。範囲でなく、タグの付け方の問題だった。機械的な判定では、対象の行が無いので「含む」になり、同じ結果になる。
- 前の登録との並べ（全期）: **CEG・VST・SOUN は同じ**（対象の別の行が1本も無く、全期「含む」）。違いは、登録に無かった4銘柄に出た: CPRT（年次 FY2023〜26 が 159.5→159.7、189.8→190.3、215.8→217.8〈原本 10-K FY2025: 217,784 ＝『Depreciation and amortization, including debt cost』〉ほか）・WMT（D&A が無かった → FY2025 12,973・FY2026 14,203。10-K の ROI の表の D&A と一致）・LMT（四半期の欠けを補う。年次 1,687 は10-K と同じで不変）・FLYW（2020 の四半期3期）。いずれも増加分を含む行が CF の D&A の行そのもので、原本と合う（前の版は登録に無く採らなかった）。
- **限界**: 「含む」は別の行が無いことからの判定で、キャペックスの行に対象が入っている積極的な証拠（表示名）ではない（CEG のキャペックスの行の表示名は『Capital expenditures』だけ）。現時点では 103銘柄のどれにも核燃料の別の行が無く、「含まない」の経路は試験（合成データ）でしか動いていない。核燃料を別に払う会社が出たとき、この判定で採らなくなる。
- 機械的な判定は成り立った（別の行が無いこと、で足りた）ので、成り立たない場合の5回の試みの記録は要らない。

### 機械的な判定での全銘柄の前後比較（101銘柄）
- 変わる期（Layer3 の D&A）: **年次 65・四半期 172、15銘柄**（登録の版の11銘柄 ＋ CPRT・WMT・LMT・FLYW）。
- 年次ファイルの置き換え: 49セル（前の37 ＋ CPRT 10・AAPL 2）。TTM は 11銘柄（前の7 ＋ CPRT・WMT・LMT・FLYW）。
- 理論株価: **FICO +2.3%・CEG +0.7% の2銘柄だけ**（WMT・CPRT ほかは変化 0）。判定の変化 0、保有銘柄 +0.0%。
- scope（ID `LAYER3-DA-PARTIAL-CONCEPT-MRVL-1`）: 10銘柄（判定・funda・乖離率・理論株価・stage が変わるのは CEG・FICO）。
