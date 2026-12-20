# PARSER-LAYER3 段7b（Layer3 の欠けを直す）STEP 0

2026-12-20。読み取りと原本の確認、手元の試算だけ（コードは変えていない。試算のために一時的に当てた変更は戻した）。前提は `PARSER_LAYER3_STAGE7_STEP0.md` §5（試算）・§7（決定 2026-12-20）。

## 0. 要点

- STEP 0 の試算で理論株価が動いた原因は、**Layer3 の欠け 3 種類（現金のタグ・長期債務のタグ・年次の営業利益の逆算）**と、RPO の代用値、Layer3 が新しく足す値（欠けを埋める側）に分けられる。
- ORCL・SITM・NVT・GEV は、原本の貸借対照表の行のタグを Layer3 の候補が持っていないのが原因（parser も同じ候補なので、ORCL の最新四半期は parser にも無かった）。**直しは候補リストへのタグの追加 2 つで、どちらも既存の規則の 1 か所**（`tag_definitions.py`）。
- LLY・SOFI・ETN・COHR の営業利益は、parser が**年次で**「売上総利益 − R&D − 販管費」の逆算をしているのに、Layer3 の同じ逆算（`_backfill_operating_income`）は**四半期だけ**なのが原因。直しは同じ関数を年次にも広げること（parser の年次 59 セル）。pretax 法で作っている年次 18 セル（ASTS・LLY・MTZ・VRT）は別の方法で、これを移さないと ASTS だけ −4.7%。
- 上の直しを当てた試算（`s7b_a`）: 理論株価が動く銘柄は **16 → 8**、判定の変化は **LLY の TRIM→HOLD が消えて GEV の HOLD→WATCH の 1 件**、保有は SOUN −0.2% だけ（SOFI は 0）。
- 残る 8 銘柄はすべて、**Layer3 が新しく足す値**（parser に無かったセル）か、凍結の廃止（LOAR）の効果で、欠けではない。原本と照らす対象（§2.2）。
- RPO: AMZN の 244B は XBRL に無い（会社の `companyfacts` に RPO の事実は 2020-06 までしか無く、本文だけの開示）。APLD・HWM は本文にも金額が無い。**LITE は定義を書いているだけで金額が無い**（指示は「APLD・HWM・LITE とも開示が無い」で、同じ結論）。

## 1. 先に 3 銘柄

### 1.1 ORCL の長期債務（17.9B → 42.7B → 9.95B）

| 期末 | Layer3 の値 | Layer3 が採ったタグ | 原本（貸借対照表）の行 |
|---|---|---|---|
| 2025-05-31（10-K） | 85,297M | LongTermNotesPayable | （10-K は同じタグ。この期の原本の値は未取得） |
| 2025-11-30（10-Q） | 17,882M | **SeniorNotes** | 貸借対照表の行は `LongTermNotesAndLoans`（この期の値は未取得） |
| 2026-02-28（10-Q） | 42,749M | **SeniorNotes** | `LongTermNotesAndLoans` 124,718M |
| 2026-05-31（10-K） | 122,342M | LongTermNotesPayable | `LongTermNotesPayable` 122,342M（`LongTermNotesAndLoans` も同額） |
| 2026-11-30（10-Q） | 9,951M | **SeniorNotes** | `LongTermNotesAndLoans` 124,927M・`NotesPayableCurrent` 9,924M |

- **原因**: 10-K は `LongTermNotesPayable`（正しい）だが、10-Q は貸借対照表の行が `LongTermNotesAndLoans` で、Layer3 の長期債務の候補（`LongTermDebtNoncurrent`・`LongTermDebt`・`LongTermNotesPayable`・`SeniorNotes`・…）にそのタグが無い。候補で最初に当たる `SeniorNotes` は**社債の発行の注記の値**で、2026-11-30 の 9,951M はその期の `ProceedsFromIssuanceOfSeniorLongTermDebt` 9,951M と同額（貸借対照表の行ではない）。
- **どちらが正しいか**: **どちらも間違い**。Layer3 は 10-Q のタグの取り違え（SeniorNotes）、parser は同じ候補なので 10-Q の長期債務が **最新四半期まで無い**（取り違えの値が入らないだけ）。10-K の年次は Layer3 が正しい。
- 原本の確認: 10-Q の貸借対照表の表（`bs_lines/0001193125-26-497485.json` の role `…StatementCONDENSEDCONSOLIDATEDBALANCESHEETS`）の概念の一覧に `LongTermNotesAndLoans` と `NotesPayableCurrent` が載り、`SeniorNotes` は載らない。値は companyfacts（同じ申告の XBRL）。
- 直し方: 長期債務の候補に `LongTermNotesAndLoans` を `LongTermNotesPayable` の次に足す。足した後の Layer3 で、このタグを採る行は ORCL の 21 エントリだけ（他の銘柄は 0）。`SeniorNotes` を採る行は ADBE・INTU・MTZ の 13 エントリが残る（今回の範囲外。7b の STEP で原本と照らす）。
- 効果: ORCL の理論株価 2.72 → 0.15（−94.6%）。もともと 2.72 と小さく、債務の更新分が大きい。これは欠けを直した結果の訂正で、Layer3 の値が原本どおりになる。

### 1.2 LLY の営業利益の欠け 11 セル

- LLY は損益計算書に営業利益の行が無く、XBRL の `OperatingIncomeLoss` は**どの年にも無い**（`companyfacts` で確認）。parser の年次の営業利益（2025: 29,696M）は逆算で、`pl_provenance.operating_income` の `source` は `reconstructed_gp`＝**売上総利益 54,127M − R&D 13,337M − 販管費 11,094M**（損益計算書の行どうしの引き算）。
- Layer3 は同じ GP 法を持つが、`layer3_builder._backfill_operating_income` は**四半期の粒度だけ**（docstring に「parser 版は年次のみ・Layer3 は四半期のみ。pretax 法は未実装」と明記）。このため年次の LLY の営業利益が Layer3 に無い。
- parser の年次の営業利益の逆算の内訳（git HEAD の全銘柄の年次ファイル）: **`reconstructed_gp` 59 セル**（COHR・ETN・HON・JNJ・KLAC・LLY・RCAT・SOFI）と、**`reconstructed_pretax` 18 セル**（ASTS・LLY・MTZ・VRT）。
- 直し方: 既存の `_backfill_operating_income` を年次の粒度にも広げる（同じ式・同じ整合性ガード。新しい規則は作らない）。pretax 法は別の問題（§4 の決めること）。

### 1.3 SITM の現金のタグが無い

- SITM・NVT・GEV の貸借対照表の現金の行は `CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents` で（3 銘柄とも、直近 2 本の 10-Q の貸借対照表の表の概念にこれだけ載る）、`CashAndCashEquivalentsAtCarryingValue` ほかの 3 タグは報告していない。
- parser の候補（`tag_definitions.TAG_CANDIDATES["CASH_AND_EQUIVALENTS"]`）はこのタグを 4 番目に持つ（CASH-TAG-MISSING-1）。Layer3 の候補（`config/sec_concept_definitions.json` の `cash_and_equivalents`）は 3 つで、**parser にだけある 1 タグ**。同じ比較で全フィールドの候補を突き合わせると、parser にだけあるタグはほかに total_liabilities の `LiabilitiesAndStockholdersEquity`・shares_basic の `CommonStockSharesOutstanding`（7b の STEP の対象外）、Layer3 にだけあるタグは goodwill・minority_interest・preferred_stock・D&A・RPO・COGS、短期債務は並び順が違う。
- 直し方: Layer3 の候補を `TAG_CANDIDATES["CASH_AND_EQUIVALENTS"]` から作る（CapEx・純利益の候補がすでにそうしている。`load_concept_definitions` の 1 か所）。CPRT・HEI は `TICKER_RESTRICTIONS` の `cash_concept` で現金のタグを固定していて、この追加の影響を受けない。
- 影響する欠けのセル: SITM 16・NVT 22・GEV 13（四半期の現金）。

## 2. 残りの銘柄

### 2.1 STEP 0（段7）の試算で動いた 16 銘柄の原因（項目別・欠け別）

| 銘柄 | 動き（旧試算 v4） | 項目 | 原因 | 直し |
|---|---|---|---|---|
| SITM | +216.8% | bs.cash_and_equivalents（四半期 16） | §1.3 現金のタグ | 候補に 4 番目のタグ |
| NVT | +21.7% | 同（四半期 22）・RPO（年次 9） | §1.3 | 同 |
| GEV | —（旧試算に個別の数なし） | 同（四半期 13）・RPO 2 | §1.3 | 同 |
| LLY | +26.4%・TRIM→HOLD | pl.operating_income（年次 11）・RPO 7 | §1.2 | 営業利益の逆算を年次に |
| SOFI | +1.1%（保有） | pl.operating_income（年次 7）・RPO 6 | §1.2（GP 法） | 同 |
| ETN | —（小さい） | pl.operating_income（年次 6）・pl.gross_profit（年次 5） | §1.2（GP 法）。売上総利益の欠け 5 セルは試算では影響なし | 同 |
| COHR | —（小さい） | pl.operating_income（年次 2）・pl.gross_profit（年次 2） | §1.2（GP 法） | 同 |
| ASTS | —（小さい。pretax 法を移さないと −4.7%） | pl.operating_income（年次 2） | §1.2 の **pretax 法**（売上総利益が無い銘柄） | pretax 法を移すか None にするか（§4） |
| PAYS | —（小さい） | other.rpo（年次 11） | RPO の代用値（契約負債）が年次に無い | §3 |
| ORCL | +1,243.8% | bs.long_term_debt（四半期 7） | §1.1 | 候補に `LongTermNotesAndLoans` |
| LOAR | +0.6% | cf.depreciation_and_amortization（年次 2023〜2025、凍結のセル） | 凍結が古い定義を守っている。parser 9,938〜11,935M は減価償却だけ、Layer3 38,038〜50,435M は減価償却＋無形資産の償却（`Depreciation+AmortizationOfIntangibleAssets`）。段3 で確認済みの定義 | 凍結を廃止（決定 3）。欠けではない |
| META・HEI・RCAT・SOUN・WMT | −0.2〜−10.6% | Layer3 が新しく足すセル | §2.2 | 欠けではない（足す値の確認） |

（動きは旧試算の「欠けを直す前」。GEV・ORCL ほかの「足す値」は §2.2・§5 の数。）

### 2.2 Layer3 が新しく足す値（parser にセルが無かった項目）で動く銘柄

試算（§5 `s7b_a`）で残る 8 銘柄のうち、LOAR（§2.1）を除く 7 つ。どの区画のどの項目が動かしたかを、区画ごとに足す・足さないを替えた試算（`s7b_g_*`・`s7b_h_*`）で分けた。

| 銘柄 | 理論株価 | 動かす項目（区画の試算で特定） | 足す値の中身 | 原本の確認 |
|---|---|---|---|---|
| GEV | +22.2%（HOLD→WATCH） | **bs.long_term_debt**（年次 2025 の 1 セル） | Layer3 の 265M（`LongTermDebtAndCapitalLeaseObligations`、10-Q の比較期間の値）。parser は年次が無く、読み手が最新四半期（2,795M）を使っていた | 未（7b の STEP）。22% になる機序は未解明（債務の差は理論株価の 1% ほど）。読み手 `get_lt_debt_from_normalized` の最新日の取り方（FINDINGS）が関わる可能性 |
| ORCL | −94.6% | bs.long_term_debt（四半期 7） | §1.1 のタグの直し（候補に追加）の効果 | §1.1 で原本確認済み |
| WMT | −10.6% | **cf.depreciation_and_amortization**（四半期 28） | `DepreciationAmortizationAndAccretionNet`（Layer3 の候補にだけあるタグ）。WMT のキャッシュフロー計算書の D&A の行のタグで、Q3 の単独四半期 4,017M＝YTD 11,763M − 7,746M と整合、年次 14,203M | **済**（タグと整合を確認）。parser の候補に無いのが欠け |
| HEI | −5.8% | **bs.cash_and_equivalents**（年次 2025 ほか 3） | Layer3 の `CashAndCashEquivalentsAtCarryingValue` 217.8M。parser は該当年（3 セル）に値が無い。HEI は現金のタグを `TICKER_RESTRICTIONS.cash_concept` で固定している銘柄 | 未（7b の STEP） |
| META | −0.2% | bs.short_term_debt（四半期 24） | `LongTermDebtCurrent` 2,747M（2026Q3 ほか）。長期債務 0・優先株 0 は貸借対照表の表（`bs_lines`）が確認した 0 | 未 |
| RCAT | −0.1% | bs.long_term_debt（四半期 10） | `LongTermDebt` 862K（2026Q3 ほか） | 未 |
| SOUN | −0.2%（保有） | bs の足す値の合算（goodwill 0・無形 0・長期債務 0・少数株主持分・短期債務 3,785K…） | 区画ごとの試算では閾値（0.05%）を超えず、bs 全体で −0.2% | 未 |

## 3. RPO

### 3.1 AMZN の 244B を Layer3 が拾えない理由

- 原本（FY2025 10-K、accn `0001018724-26-000004`）の本文: 「…we have performance obligations, primarily related to AWS, … For contracts with original terms that exceed one year, those commitments not yet recognized were approximately **$244 bil**[lion]…」。**金額は本文の文章だけ**で、タグ付きの表の事実ではない。
- `companyfacts`（Layer1）に `RevenueRemainingPerformanceObligation` はあるが**最新の期末が 2020-06-30**。2021 以降は事実として出てこない（次元付きか、本文のみ）。ほかに RPO・契約負債（`ContractWithCustomerLiability*`）の事実は 2024-12 以降に無い。
- Layer3 は RPO の候補に代用タグ（契約負債・繰延収益）を持つため、本物のタグが無い期は代用値が入っていた（parser も同じ）。
- 結論: 期・タグ・次元の問題ではなく、**そもそも機械的に取れる事実が無い**。`fact_overrides.json` に引用つきで 1 件（FY2025 の `other.rpo`＝244,000,000,000、`source_accn` `0001018724-26-000004`、reason に本文の引用と「契約の当初の期間が 1 年を超えるものだけ」という限定）。**上書きの仕組みは今「Layer3 に値があるセルだけ」を当てる**（`_apply_fact_overrides` が `record[sec][f] is None` なら飛ばす）ので、値が無いセルに足す形（LYFT の `fill_missing` 型）にする必要がある。

### 3.2 APLD・HWM・LITE

| 銘柄 | 最新の 10-K | RPO の開示 | 原本の確認 |
|---|---|---|---|
| APLD | FY2026（2026-05-31）accn `0001144879-26-000048` | **無い**。`performance obligation` は 2 回、収益認識の方針の文だけ（金額なし） | 本文を検索（`remaining performance obligation` 0 回・`backlog` 0 回）。XBRL の RPO は 2023-05 で止まる |
| HWM | FY2025 accn `0000004281-26-000012` | **無い**。`performance obligation` は 1 回（方針の文）。XBRL に RPO のタグが一度も無い（現在の値は繰延収益などの代用） | 本文 |
| LITE | FY2026（2026-06-27）accn `0001628280-26-057358` | **定義だけで金額が無い**。「Remaining performance obligations represent … consist of contract liabilities and non-cancellable backlog」と書くが、金額は繰延収益 16.8M（これは RPO ではなく契約負債）だけ。XBRL の RPO は 2021-04 で止まる | 本文（定義の段落を確認） |

→ 3 銘柄とも決定 (2) どおり **None**。今の parser・Layer3 の値は代用値（契約負債・繰延収益）。

### 3.3 RPO の代用を許さないと決めた場合の理論株価

`s7b_b`（Layer3 の RPO 候補を本物の 2 タグだけにし、parser の RPO のセルで Layer3 に無いものを消す）。`s7b_a`（RPO はそのまま）と比べて動くのは **PAYS −0.1% だけ**（判定の変化なし）。RPO の代用の廃止は、理論株価・判定にはほとんど効かない。

## 4. 直し方の案（どれも既存の規則の 1 か所で直せるか）

| # | 欠け | 直し | 場所 | 1 か所か | 銘柄ごとの例外 |
|---|---|---|---|---|---|
| 1 | 現金のタグ（SITM・NVT・GEV ほか） | Layer3 の `cash_and_equivalents` の候補を `TAG_CANDIDATES["CASH_AND_EQUIVALENTS"]` から作る | `layer3_builder.load_concept_definitions`（CapEx・純利益と同じ形）。JSON の候補は削る | はい（段7e で parser を消すと候補は `tag_definitions` だけになる） | 不要（CPRT・HEI は `cash_concept` の既存の仕組み） |
| 2 | 長期債務のタグ（ORCL） | 候補に `LongTermNotesAndLoans` を `LongTermNotesPayable` の次に足す。長期債務の候補を `tag_definitions` に移して parser・Layer3 で 1 か所にする | `tag_definitions.TAG_CANDIDATES` | はい | 不要 |
| 3 | 年次の営業利益（LLY・SOFI・ETN・COHR ほか GP 法 59 セル） | `_backfill_operating_income` を年次にも当てる（同じ式・同じ整合性ガード） | `layer3_builder._backfill_operating_income` | はい（parser の `_backfill_operating_income` の GP 法の部分を消せる） | 不要 |
| 4 | pretax 法の年次 18 セル（ASTS・LLY・MTZ・VRT） | 案A: pretax 法を `layer3_builder` に移す（税引前利益＋利息費用 − 利息収入 − その他の非事業性損益、parser の約 150 行）。案B: 移さず None（ASTS −4.7%） | `layer3_builder` | 案Aは 1 か所 | 不要 |
| 5 | RPO の代用値 | RPO の候補を本物の 2 タグ（`RevenueRemainingPerformanceObligation`・`RemainingPerformanceObligation`）だけにする（決定 2） | `config/sec_concept_definitions.json` の `rpo` と parser の `XBRL_MAPPING["rpo"]` | はい | **AMZN だけ** `fact_overrides.json`（引用つき・値が無いセルに足す型） |
| 6 | 確認済みの 0（決定 1） | すでに Layer3 に `bs_lines`（貸借対照表の表で確認した 0）の仕組みがある（META の長期債務 0・優先株 0 など）。parser にだけある 0（Layer3 が 0・parser が 0 でない 32 セル）は書かない | 既存 | はい | 不要 |
| 7 | 読み手 `get_lt_debt_from_normalized`（GEV の機序に関わる可能性） | `layer3_builder.get_long_term_debt_latest`（古い申告の最新日を 0 にする保護あり）に委譲 | `reader.py` | はい | 不要 |

銘柄ごとの例外で足すのは AMZN の RPO の 1 件だけ。残りは規則の 1 か所で直る。

## 5. 直した場合の試算

基準（`s7b_before`）は今の kaihatsu（段7a 公開前の parser＋Layer3 の置き換え）。直したあとは「Layer3 だけで年次・四半期を作る」試算（STEP 0 の v4 の規則: 改訂のセルは `first_val` のまま・凍結の改訂は戻す）に、上の直しを当てた。営業利益の逆算は、parser の値をそのまま残す形で代用（Layer3 に移した想定。セルの値は parser の逆算と同じなので、移し方が正しければ同じになる）。

| 試算 | 内容 | 理論株価が動く銘柄 | 判定の変化 | 保有 |
|---|---|---|---|---|
| v4（STEP 0） | 直す前 | 16 | LLY TRIM→HOLD | SOFI +1.1%・SOUN −0.2% |
| **s7b_a** | 現金タグ・`LongTermNotesAndLoans`・営業利益 59+18 セル・RPO はそのまま | **8**（ORCL・GEV・WMT・HEI・LOAR・META・SOUN・RCAT） | **GEV HOLD→WATCH の 1 件**（LLY は消えた） | **SOUN −0.2% だけ**（SOFI 0） |
| s7b_b | s7b_a に RPO の代用の廃止を足す | 9（PAYS −0.1% が加わる） | 同じ 1 件 | 同じ |
| s7b_oigp | 営業利益は GP 法 59 セルだけ（pretax 法の 18 セルは移さない）、RPO はそのまま | 9（ASTS −4.7% が加わる） | 同じ 1 件 | 同じ |

- **LLY の TRIM→HOLD は、欠けを直したあとは残らない**（LLY は動く銘柄に出ない）。
- s7b_a の 8 銘柄を区画で分けた試算（足す値の区画ごと）: bs の足す値（短期債務・長期債務・現金など）が GEV・HEI・META・ORCL・RCAT・SOUN、cf の足す値（D&A）が WMT、LOAR は足す値ではなく凍結の廃止（D&A の定義）。pl・shares の足す値では 0.05% を超える銘柄が無い。bs を項目で割ると、短期債務が META、長期債務が GEV・ORCL・RCAT、それ以外の bs 項目が HEI。
- 全 5% 超の銘柄: ORCL（−94.6%・タグの直し）・GEV（+22.2%）・WMT（−10.6%）・HEI（−5.8%）。いずれも保有ではない。

## 6. 7b の段の分け方（案）

STEP 0（段7）の 7b を、次の順に細かくする（理論株価が動くのは 7b-1〜7b-3 のどれか）。

1. **7b-1 候補のタグを 1 か所に**（現金・長期債務）。出力は SITM・NVT・GEV・ORCL ほか（公開データに触れる）。parser の候補と Layer3 の候補を同じリストにするので、7b の後も parser と Layer3 が食い違わない。
2. **7b-2 年次の営業利益の逆算を Layer3 に**（GP 法 59 セル。pretax 法は決定待ち）。
3. **7b-3 RPO の代用の廃止＋ AMZN の引用つき上書き**。
4. **7b-4 読み手の `get_lt_debt_from_normalized` を `get_long_term_debt_latest` に**（GEV の機序の確認とセット）。
5. **7b-5 Layer3 が新しく足す値の原本確認**（§2.2 の未確認 5 銘柄: GEV・HEI・META・RCAT・SOUN。ほか STEP 0（段7）の「5%超の 9 銘柄」の NVT・ETN・COHR は §1.3・§1.2 で原因を特定済み）。

公開は 7b-1〜7b-4 を 1 回にまとめるか、理論株価の動く 7b-1 だけを先にするかを、チャット側が決める（同じ試算のやり方で、前後比較・読み合い 3 回）。

## 7. チャット側が決めること

1. **pretax 法の年次 18 セル（ASTS・LLY・MTZ・VRT）を Layer3 に移すか、None にするか**（None だと ASTS −4.7%。pretax 法の値は税引前利益から非事業性項目を足し引きした近似で、parser の `pl_provenance` に `nonop_coverage_ratio`〈非事業性項目の説明率〉を残している）。
2. **GEV の +22.2%（HOLD→WATCH）を、7b-1 の公開の前に原本と読み手で解明するか、足す値として受け入れるか**（保有ではない。債務の差は理論株価の 1% ほどで、機序が説明できていない）。
3. **LITE の扱い**: 指示では「RPO の開示が無いことを確かめる」だったが、LITE は定義の段落だけで金額が無い。None で確定でよいか（前提 2）。
4. **ORCL の −94.6%**: Layer3 の値が原本どおりになる訂正。理論株価が 0.15 になる（もともと 2.72）。保有ではない。7b-1 で公開してよいか。
5. 公開の単位（7b-1〜7b-4 を 1 回か、7b-1 を先にするか）。

## 7b. 決定（2026-12-20）

1. pretax 法（年次 18 セル）は **Layer3 に移す**（`_backfill_operating_income_annual`。GP法が作れない期だけ、営業利益が純利益を下回る値は採らない規則も同じ）。
2. GEV の +22.2% は **公開の前に解明する**（§9.1。解明済み）。
3. LITE は **None**（定義の段落だけで金額が無い）。
4. ORCL（−94.6%）は **公開する**（Layer3 が原本どおりになる訂正）。
5. 公開は **1回**。commit は部分ごとに分ける。

## 8. 再現

スクラッチパッドの `s7b/`: `orcl.py`（Layer3 の項目のエントリ）・`cf.py`（`companyfacts` の検索）・`bsl.py`・`cfl.py`（`bs_lines`・`cf_lines` の概念）・`nol3.py`（Layer3 に無いセル）・`adds.py`（Layer3 だけにあるセル）・`defs.py`（parser と Layer3 の候補の突き合わせ）・`rpo_orig2.py`・`lite2.py`（原本の本文）・`l3v5.py`（Layer3 だけで作る試算。`--keep=`・`--addsec=`・`--addf=`・`--oi-gp-only`）・`patch.py`（試算のための一時の変更。戻した）・`trial.sh`・`bis.sh`・`bis2.sh`。基準 `s7b_before` と各試算（`s7b_a`・`s7b_b`・`s7b_g_*`・`s7b_h_*`・`s7b_oigp`）は `sims4/`。SEC を取ったのは原本の本文の確認だけ（AMZN・APLD・HWM・LITE の最新の 10-K）。

## 9. 実装の結果（2026-12-20、ブランチ parser-layer3-stage7b）

commit: (a) 長期債務の候補に `LongTermNotesAndLoans`（ORCL）・(b) 現金の候補を `TAG_CANDIDATES` から（SITM・NVT・GEV）・(c) 年次の営業利益の逆算を `layer3_builder._backfill_operating_income_annual` の1か所に（GP法・RestructuringCharges 控除・pretax 法）・(d) RPO の代用を廃止（候補は本物の2タグ）＋AMZN を `fill_missing` 型の引用つき上書きで（`annual_layer3._apply_fact_overrides` にもその型を作った）・data（年次16セル・派生）・method_change（scope 42銘柄）。

### 9.1 GEV +22.2% の機序（各段の分解）

`iv_move` の段ごとの内訳（前→後、1株あたり）: 基準 0・**成長 +56.7**・**年数 +110.0**・永久 0・RPO 0・純負債 −0.12・株数 0。成長率 10.5%→12.5%、高成長の年数 5→7、`moat_score` 0.2533→0.5048、alpha 0.7→0.32。

- 原因は **ROIC の投下資本の期のずれが直った**こと。GEV の FY2025 の年次 `long_term_debt` は parser が None で、`roic.py` は最新四半期の長期債務（2026Q3 の 2,795M）で代用していた。Layer3 は FY2025 末の値 265M を持つ（`LongTermDebtAndCapitalLeaseObligations`、2025-12-31）。
- 原本: 10-Q 2026Q3（accn 0001996810-26-000163）の貸借対照表「Long-term borrowings 2,795（2026-09-30）／265（2025-12-31）」。
- 投下資本 = 純資産 11,178M + 長期債務 + 短期債務 63M − 現金 8,848M が 5.19B → 2.66B、ROIC 21.1% → 41.3%（NOPAT = 営業利益 1,388M × 0.79）。moat_score と高成長の年数が上がる。
- 前は FY2025 の純資産・現金に 2026Q3 の債務を足していた（期の混在）。後は FY2025 どうし。純負債の効きは −0.12/株だけ。ROE の10年平均の変化（18.0%→7.6%）は moat_score に効かない。分割 bisect: `bs.long_term_debt` の追加だけで 915.94（全部で 915.82）。
- 範囲外: `roic.py` の代用（年次の債務が None のとき最新四半期の値）が期を混ぜる（FINDINGS）。

### 9.2 全銘柄の前後（`s7b_before` → `s7b_fin2`、`sim.py chain/compare`）

101銘柄中、理論株価が変わるのは9銘柄、判定が変わるのは1銘柄（GEV HOLD→WATCH）、保有は SOUN −0.2% だけ（SOFI・LLY は 0。TRIM→HOLD は消えた）。

| 銘柄 | 理論株価 | 原因 | 原本 |
|---|---|---|---|
| ORCL | 2.72→0.15 | 長期債務 `LongTermNotesAndLoans` 124.9B | 10-Q の貸借対照表の概念と値（§1.1） |
| GEV | 749.28→915.82（+22.2%） | 年次の長期債務 265M（§9.1） | 10-Q 2026Q3 の貸借対照表 |
| WMT | −10.6% | `DepreciationAmortizationAndAccretionNet`（四半期28セル） | 単独四半期 4,017M = 累計 11,763M − 7,746M、年次 14,203M |
| HEI | −5.8% | 年次2025ほか3セルの現金 217.8M | 10-K の貸借対照表 Cash and cash equivalents $217,781K（2025-10-31） |
| LOAR | +0.6% | 旧 D&A の定義（凍結）と Layer3 の違い | — |
| META | −0.2% | 短期債務 `LongTermDebtCurrent` 2,747M（24セル） | 10-Q 2026Q3「Long-term debt, current 2,747」 |
| SOUN | −0.2%（保有） | 小さい BS の追加の合計 | — |
| PAYS | −0.1% | 新たに RPO の代用が無くなった | — |
| RCAT | −0.1% | `LongTermDebt` 862K（2026Q3） | 10-Q「Debt obligations - short-term 862」（貸借対照表上は短期。タグが LongTermDebt） |

5%以上は ORCL・GEV・WMT・HEI の4銘柄で、4つとも原本で確かめた。判定の変化は GEV だけ。保有の変化は SOUN −0.2% だけ。

### 9.3 営業利益の逆算の parser との一致（年次、`annual_*.json` の `derived` 77セル）

GP法 59 のうち同じ値 36・最初の申告の値と同じ 11・違い 11（HON・JNJ・KLAC・LLY 2012〜2022 の古い年。入力〈売上・R&D〉の改訂の差で、`annual_layer3_apply.py` が Layer3 の値に置き換えた）、pretax 法 18 のうち同じ 11・違い 6・Layer3 に無い 1（MTZ 2015）。置き換えたセル 16（AMZN の RPO 1 を含む。7銘柄）。

### 9.4 RPO

`TAG_CANDIDATES["RPO"]` の2タグだけ（parser・Layer3）。AMZN の FY2025 は本文の「約 $244 billion」（accn 0001018724-26-000004）を `fact_overrides.json` に `fill_missing: true` で足した（以前の年次の値は契約負債の代用の 25B）。当初の期間が1年を超える契約だけの額で、1年以内は含まない（引用つき）。APLD・HWM・LITE は None。

### 9.5 ゲートと公開

公開は 7a の公開（12-20 の SEC Data Update の確認後）の後。手順: 7a を kaihatsu に入れる → このブランチを入れる → TANUKI → HypeCore → TANUKI（計算方法の変更の印 `PARSER-LAYER3-SINGLE-SOURCE-1-7`）。
