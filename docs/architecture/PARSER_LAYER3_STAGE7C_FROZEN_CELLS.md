# PARSER-LAYER3 段7c: 凍結の再現できないセルの一覧（2026-12-20）

凍結（`fixed_registry.json`、5,835セル・103銘柄）を廃止し、年次の値を「最新の10-Kの年は val、ほかの年は first_val」で Layer3 から作り直した。凍結の値（HEAD の年次ファイル）と作り直した値が違うセルは **364** だった。

| 区分 | セル数 | 扱い |
|---|---|---|
| 古い年の RPO（作り直しでは値なし） | 184 | 段7b 決定2: RPO は本物の2タグだけ。凍結の値は契約負債・繰延収益の代用で、代用をやめたので値なしになる。理論株価に使うのは最新年の RPO だけ（`reader.get_rpo`）で、最新年は影響なし |
| 丸めだけ（0.05%以内） | 13 | 丸めの細かさの違い。値は同じとみなす |
| 定義・原本の値が違う | 167 | 下の表。理論株価への影響は前後の試算（全101銘柄）で確認 |

理論株価への影響: 前後の試算で理論株価が動いたのは10銘柄（ORCL・WMT・HEI・GEV・LOAR・RMBS・META・SOUN・PAYS・RCAT）、判定の変化0・保有の変化は SOUN −0.2% だけ。5%を超えたのは ORCL・WMT・HEI で、3銘柄とも段7b で原本と照合済み（`PARSER_LAYER3_STAGE7B_STEP0.md`）。残りは0.1〜2.2%。

## 項目別

| 項目 | 種別 | セル数 |
|---|---|---|
| capital_expenditure | diff | 48 |
| short_term_debt | diff | 37 |
| depreciation_and_amortization | diff | 36 |
| short_term_investments | diff | 10 |
| gross_profit | none | 4 |
| revenue | diff | 4 |
| operating_cash_flow | diff | 4 |
| long_term_debt | diff | 3 |
| net_income | diff | 3 |
| cost_of_revenue | none | 3 |
| selling_general_and_administrative | diff | 2 |
| cost_of_revenue | diff | 2 |
| gross_profit | round | 2 |
| operating_income | diff | 2 |
| selling_and_marketing | round | 2 |
| long_term_debt | round | 2 |
| capital_expenditure | round | 2 |
| depreciation_and_amortization | none | 1 |
| cash_and_equivalents | diff | 1 |
| current_assets | round | 1 |
| current_liabilities | diff | 1 |
| stockholders_equity | round | 1 |
| total_assets | round | 1 |
| total_liabilities | round | 1 |
| revenue | round | 1 |
| eps_basic | diff | 1 |
| eps_diluted | diff | 1 |
| current_assets | diff | 1 |
| selling_and_marketing | diff | 1 |
| total_assets | diff | 1 |
| total_liabilities | diff | 1 |

## 一覧（RPO 以外。銘柄・年・項目・凍結の値→作り直した値）

| 銘柄 | 年 | 項目 | 凍結の値 | 作り直した値 |
|---|---|---|---|---|
| ADBE | 2013 | long_term_debt | 1499297000 | 1496028000 |
| ADBE | 2019 | long_term_debt | 988924000 | 989000000 |
| AMD | 2013 | long_term_debt | 1998000000 | 1986000000 |
| AMD | 2013 | short_term_debt | 60000000 | 55000000 |
| AMD | 2016 | gross_profit | 998000000 | — |
| AMD | 2016 | revenue | 4272000000 | 4319000000 |
| AMD | 2017 | gross_profit | 1823000000 | — |
| AMD | 2017 | revenue | 5329000000 | 5253000000 |
| AMD | 2022 | depreciation_and_amortization | 439000000 | — |
| AMD | 2023 | depreciation_and_amortization | 441000000 | 3442000000 |
| AMD | 2023 | selling_general_and_administrative | 2352000000 | 2318000000 |
| AMD | 2024 | depreciation_and_amortization | 454000000 | 3071000000 |
| AMD | 2024 | selling_general_and_administrative | 2783000000 | 2735000000 |
| AMD | 2025 | depreciation_and_amortization | 521000000 | 3050000000 |
| AMZN | 2021 | short_term_debt | 1491000000 | 318000000 |
| AMZN | 2022 | short_term_debt | 2999000000 | 1200000000 |
| AMZN | 2023 | short_term_debt | 8494000000 | 147000000 |
| ASTS | 2020 | total_assets | 232404895 | 99645000 |
| ASTS | 2020 | total_liabilities | 76807966 | 19658000 |
| CDNS | 2025 | cost_of_revenue | 7.22249e+08 | — |
| CSGP | 2012 | depreciation_and_amortization | 10511000 | 23660000 |
| CSGP | 2013 | depreciation_and_amortization | 12992000 | 27678000 |
| CSGP | 2019 | long_term_debt | 0 | 133720000 |
| CSGP | 2021 | capital_expenditure | 123764000 | 188964000 |
| CSGP | 2022 | capital_expenditure | 35169000 | 93769000 |
| CSGP | 2023 | capital_expenditure | 117500000 | 143000000 |
| CSGP | 2023 | cost_of_revenue | 491500000 | 491000000 |
| CSGP | 2023 | depreciation_and_amortization | 107500000 | 108000000 |
| CSGP | 2023 | gross_profit | 1963500000 | 1964000000 |
| CSGP | 2023 | net_income | 374700000 | 375000000 |
| CSGP | 2023 | operating_cash_flow | 489500000 | 490000000 |
| CSGP | 2023 | operating_income | 282300000 | 282000000 |
| CSGP | 2023 | selling_and_marketing | 989900000 | 990000000 |
| CSGP | 2024 | capital_expenditure | 579000000 | 638000000 |
| CSGP | 2024 | cash_and_equivalents | 4700000000 | 4681000000 |
| CSGP | 2024 | cost_of_revenue | 558500000 | 558000000 |
| CSGP | 2024 | current_assets | 4950200000 | 4950000000 |
| CSGP | 2024 | current_liabilities | 552300000 | 552000000 |
| CSGP | 2024 | depreciation_and_amortization | 146900000 | 147000000 |
| CSGP | 2024 | gross_profit | 2177700000 | 2178000000 |
| CSGP | 2024 | long_term_debt | 991900000 | 992000000 |
| CSGP | 2024 | net_income | 138700000 | 139000000 |
| CSGP | 2024 | operating_cash_flow | 392600000 | 393000000 |
| CSGP | 2024 | operating_income | 4700000 | 5000000 |
| CSGP | 2024 | revenue | 2736200000 | 2736000000 |
| CSGP | 2024 | selling_and_marketing | 1364300000 | 1364000000 |
| CSGP | 2024 | stockholders_equity | 7553500000 | 7553000000 |
| CSGP | 2024 | total_assets | 9256800000 | 9257000000 |
| CSGP | 2024 | total_liabilities | 1703300000 | 1704000000 |
| CSGP | 2025 | capital_expenditure | 307000000 | 389000000 |
| DDOG | 2018 | capital_expenditure | 9662000 | 15838000 |
| DDOG | 2019 | capital_expenditure | 13315000 | 23443000 |
| DDOG | 2020 | capital_expenditure | 5415000 | 25883000 |
| DDOG | 2021 | capital_expenditure | 9956000 | 36025000 |
| DDOG | 2022 | capital_expenditure | 35261000 | 64889000 |
| DDOG | 2023 | capital_expenditure | 27586000 | 62406000 |
| DDOG | 2024 | capital_expenditure | 34719000 | 95500000 |
| DDOG | 2025 | capital_expenditure | 49578000 | 135418000 |
| FLYW | 2021 | capital_expenditure | 6684000 | 12319000 |
| FLYW | 2022 | capital_expenditure | 7070000 | 12787000 |
| FLYW | 2023 | capital_expenditure | 1009000 | 6013000 |
| FLYW | 2023 | operating_cash_flow | 80625000 | 76346000 |
| FLYW | 2024 | capital_expenditure | 924000 | 6241000 |
| FLYW | 2024 | operating_cash_flow | 91468000 | 98669000 |
| FLYW | 2025 | capital_expenditure | 1350000 | 9856000 |
| FRSH | 2019 | capital_expenditure | 11505000 | 14828000 |
| FRSH | 2020 | capital_expenditure | 4383000 | 9014000 |
| FRSH | 2021 | capital_expenditure | 5565000 | 9117000 |
| FRSH | 2022 | capital_expenditure | 7129000 | 12245000 |
| FRSH | 2023 | capital_expenditure | 2069000 | 8340000 |
| FRSH | 2024 | capital_expenditure | 9177000 | 14662000 |
| FRSH | 2025 | capital_expenditure | 5700000 | 21491000 |
| GTLB | 2023 | depreciation_and_amortization | 3231000 | 5562000 |
| GTLB | 2024 | depreciation_and_amortization | 4368000 | 6567000 |
| GTLB | 2024 | eps_basic | -2.75 | -2.76 |
| GTLB | 2024 | eps_diluted | -2.75 | -2.76 |
| GTLB | 2024 | net_income | -424174000 | -425677000 |
| GTLB | 2025 | depreciation_and_amortization | 2860000 | 11026000 |
| GTLB | 2026 | depreciation_and_amortization | 3280000 | 11365000 |
| HQY | 2019 | capital_expenditure | 3869000 | 13847000 |
| HQY | 2020 | capital_expenditure | 7286000 | 32940000 |
| HQY | 2021 | capital_expenditure | 13093000 | 64593000 |
| HQY | 2022 | capital_expenditure | 8908000 | 71616000 |
| HQY | 2023 | capital_expenditure | 3371000 | 48544000 |
| HQY | 2024 | capital_expenditure | 1694000 | 42817000 |
| HQY | 2025 | capital_expenditure | 2084000 | 53213000 |
| HQY | 2026 | capital_expenditure | 1969000 | 48484000 |
| HWM | 2012 | short_term_debt | 465000000 | 53000000 |
| HWM | 2013 | short_term_debt | 655000000 | 57000000 |
| HWM | 2014 | short_term_debt | 29000000 | 54000000 |
| HWM | 2015 | short_term_debt | 21000000 | 38000000 |
| HWM | 2016 | short_term_debt | 4000000 | 36000000 |
| HWM | 2017 | short_term_debt | 1000000 | 38000000 |
| HWM | 2018 | short_term_debt | 405000000 | 434000000 |
| HWM | 2019 | short_term_debt | 1003000000 | 1034000000 |
| HWM | 2020 | depreciation_and_amortization | 279000000 | 338000000 |
| INTU | 2013 | depreciation_and_amortization | 166000000 | 184000000 |
| INTU | 2013 | short_term_investments | 652000000 | 1979000000 |
| INTU | 2014 | depreciation_and_amortization | 144000000 | 164000000 |
| INTU | 2015 | depreciation_and_amortization | 157000000 | 169000000 |
| INTU | 2016 | depreciation_and_amortization | 195000000 | 207000000 |
| INTU | 2017 | depreciation_and_amortization | 214000000 | 216000000 |
| INTU | 2018 | depreciation_and_amortization | 228000000 | 234000000 |
| INTU | 2019 | capital_expenditure | 76000000 | 155000000 |
| INTU | 2019 | depreciation_and_amortization | 199000000 | 205000000 |
| INTU | 2020 | capital_expenditure | 59000000 | 137000000 |
| INTU | 2020 | depreciation_and_amortization | 189000000 | 195000000 |
| INTU | 2021 | capital_expenditure | 53000000 | 125000000 |
| INTU | 2021 | depreciation_and_amortization | 166000000 | 312000000 |
| INTU | 2022 | capital_expenditure | 157000000 | 229000000 |
| INTU | 2022 | depreciation_and_amortization | 187000000 | 603000000 |
| INTU | 2023 | capital_expenditure | 210000000 | 260000000 |
| INTU | 2023 | depreciation_and_amortization | 160000000 | 643000000 |
| INTU | 2024 | capital_expenditure | 191000000 | 250000000 |
| INTU | 2024 | depreciation_and_amortization | 159000000 | 642000000 |
| INTU | 2025 | capital_expenditure | 84000000 | 124000000 |
| INTU | 2025 | cost_of_revenue | 3.692e+09 | — |
| INTU | 2025 | depreciation_and_amortization | 172000000 | 653000000 |
| IOT | 2025 | current_assets | 1145154000 | 1212274000 |
| JNJ | 2012 | short_term_debt | 4676000000 | 4700000000 |
| JNJ | 2013 | short_term_debt | 4852000000 | 4900000000 |
| JNJ | 2014 | short_term_debt | 3638000000 | 3600000000 |
| JNJ | 2015 | short_term_debt | 7004000000 | 7000000000 |
| JNJ | 2016 | short_term_debt | 4684000000 | 4700000000 |
| JNJ | 2017 | gross_profit | 51096000000 | — |
| JNJ | 2017 | short_term_debt | 3906000000 | 3900000000 |
| JNJ | 2018 | short_term_debt | 2796000000 | 2800000000 |
| JNJ | 2021 | short_term_debt | 3766000000 | 3800000000 |
| JNJ | 2022 | short_term_debt | 12771000000 | 12800000000 |
| JNJ | 2023 | short_term_debt | 3451000000 | 3500000000 |
| JNJ | 2024 | short_term_debt | 5983000000 | 6000000000 |
| JNJ | 2025 | short_term_debt | 8495000000 | 8500000000 |
| KO | 2012 | short_term_debt | 16204000000 | 1577000000 |
| KO | 2012 | short_term_investments | 5017000000 | 3092000000 |
| KO | 2013 | short_term_debt | 16853000000 | 1024000000 |
| KO | 2013 | short_term_investments | 6707000000 | 3147000000 |
| KO | 2014 | short_term_debt | 19010000000 | 3552000000 |
| KO | 2014 | short_term_investments | 9052000000 | 3665000000 |
| KO | 2015 | short_term_debt | 13035000000 | 2677000000 |
| KO | 2015 | short_term_investments | 8322000000 | 4269000000 |
| KO | 2016 | short_term_debt | 12330000000 | 3527000000 |
| KO | 2016 | short_term_investments | 9595000000 | 4051000000 |
| KO | 2017 | short_term_debt | 12931000000 | 3298000000 |
| KO | 2017 | short_term_investments | 9352000000 | 5317000000 |
| KO | 2018 | short_term_debt | 13063000000 | 4997000000 |
| KO | 2018 | short_term_investments | 2025000000 | 5013000000 |
| KO | 2019 | short_term_debt | 10007000000 | 15247000000 |
| KO | 2019 | short_term_investments | 1467000000 | 3228000000 |
| KO | 2020 | short_term_debt | 1329000000 | 2668000000 |
| KO | 2020 | short_term_investments | 1771000000 | 2348000000 |
| KO | 2021 | short_term_debt | 2462000000 | 4645000000 |
| KO | 2022 | short_term_debt | 2146000000 | 2373000000 |
| KO | 2023 | short_term_debt | 4209000000 | 1960000000 |
| KO | 2024 | selling_and_marketing | 5000000000 | 5100000000 |
| LLY | 2023 | capital_expenditure | 3447600000 | 3448000000 |
| LLY | 2024 | capital_expenditure | 5057800000 | 5058000000 |
| LMT | 2016 | revenue | 47248000000 | 47290000000 |
| LMT | 2017 | cost_of_revenue | 45500000000 | — |
| LMT | 2017 | gross_profit | 5548000000 | — |
| LMT | 2017 | revenue | 51048000000 | 49960000000 |
| LMT | 2019 | short_term_debt | 1250000000 | 1300000000 |
| LOAR | 2023 | depreciation_and_amortization | 9938000 | 38038000 |
| LOAR | 2024 | depreciation_and_amortization | 11244000 | 42744000 |
| LOAR | 2025 | depreciation_and_amortization | 11935000 | 50435000 |
| META | 2023 | capital_expenditure | 27266000000 | 27045000000 |
| NET | 2019 | depreciation_and_amortization | 29479000 | 29500000 |
| TASK | 2019 | depreciation_and_amortization | 16319000 | 35166000 |
| TASK | 2020 | depreciation_and_amortization | 20149000 | 38996000 |
| TASK | 2021 | depreciation_and_amortization | 29038000 | 47885000 |
| TASK | 2022 | depreciation_and_amortization | 37915000 | 57797000 |
| TASK | 2023 | depreciation_and_amortization | 40391000 | 60737000 |
| TASK | 2024 | depreciation_and_amortization | 40223000 | 60158000 |
| TASK | 2025 | depreciation_and_amortization | 41526000 | 61509000 |
| ZETA | 2019 | capital_expenditure | 3300000 | 22674000 |
| ZETA | 2020 | capital_expenditure | 2249000 | 25207000 |
| ZETA | 2021 | capital_expenditure | 9482000 | 26756000 |
| ZETA | 2022 | capital_expenditure | 22232000 | 39236000 |
| ZETA | 2023 | capital_expenditure | 20483000 | 35970000 |
| ZETA | 2024 | capital_expenditure | 25727000 | 41767000 |
| ZETA | 2025 | capital_expenditure | 13815000 | 33908000 |

## RPO（古い年）

ADBE:2013, ADBE:2014, ADBE:2015, ADBE:2016, ADBE:2017, ADBE:2018, ADBE:2019, ADBE:2020, ADBE:2021, ADBE:2022, ADBE:2023, ADBE:2024, ADBE:2025, AMAT:2013, AMAT:2014, AMAT:2015, AMAT:2016, AMAT:2017, AMAT:2018, AMAT:2019, AMAT:2020, AMAT:2021, AMAT:2022, AMAT:2023, AMAT:2024, AMAT:2025, AMD:2012, AMD:2013, AMD:2014, AMD:2015, AMD:2016, AMD:2017, AMD:2018, AMD:2019, AMD:2020, AMD:2021, AMD:2022, AMD:2023, AMD:2024, AMD:2025, AMZN:2012, AMZN:2013, AMZN:2014, AMZN:2015, AMZN:2016, AMZN:2017, AMZN:2018, AMZN:2019, AMZN:2020, AMZN:2021, AMZN:2022, AMZN:2023, AMZN:2024, CDNS:2012, CDNS:2013, CDNS:2014, CDNS:2015, CDNS:2016, CDNS:2017, CDNS:2018, CDNS:2019, CDNS:2020, CDNS:2021, CDNS:2022, CDNS:2023, CDNS:2024, CDNS:2025, CSGP:2012, CSGP:2013, CSGP:2014, CSGP:2015, CSGP:2016, CSGP:2017, CSGP:2018, CSGP:2019, CSGP:2020, CSGP:2021, CSGP:2022, CSGP:2023, CSGP:2024, CSGP:2025, DDOG:2019, DDOG:2020, DDOG:2021, DDOG:2022, DDOG:2023, DDOG:2024, DDOG:2025, FLYW:2020, FLYW:2021, FLYW:2022, FLYW:2023, FLYW:2024, FLYW:2025, FROG:2020, FROG:2021, FROG:2022, FROG:2023, FROG:2024, FROG:2025, FRSH:2021, FRSH:2022, FRSH:2023, FRSH:2024, FRSH:2025, GTLB:2021, GTLB:2022, GTLB:2023, GTLB:2024, GTLB:2025, GTLB:2026, HQY:2018, HQY:2019, HQY:2020, HQY:2021, HQY:2022, HQY:2023, HQY:2024, HQY:2025, HQY:2026, HWM:2023, HWM:2024, HWM:2025, INTU:2013, INTU:2014, INTU:2015, INTU:2016, INTU:2017, INTU:2018, INTU:2019, INTU:2020, INTU:2021, INTU:2022, INTU:2023, INTU:2024, INTU:2025, IOT:2023, IOT:2024, IOT:2025, IOT:2026, LMT:2018, LMT:2019, LMT:2020, LMT:2021, LMT:2022, LMT:2023, LMT:2024, LMT:2025, LOAR:2023, LOAR:2024, LOAR:2025, META:2012, META:2013, META:2014, META:2015, META:2016, META:2017, META:2018, META:2019, META:2020, META:2021, META:2022, META:2023, META:2024, META:2025, NET:2019, NET:2020, NET:2021, NET:2022, NET:2023, NET:2024, NET:2025, TASK:2020, TASK:2021, TASK:2022, TASK:2023, TASK:2024, TASK:2025, ZETA:2020, ZETA:2021, ZETA:2022, ZETA:2023, ZETA:2024, ZETA:2025

## 分類（2026-12-20、167セル・22銘柄）

「原本」は、各申告（accn）に載った XBRL の値（`company_facts.json`）と、その申告の貸借対照表・キャッシュフロー計算書の行。10-K の本文そのものは取りに行っていない（SEC への通信なし）。確かめ方は、凍結の値・Layer3 の値それぞれがどのタグ・どの申告の値かを引き、設備投資と減価償却は「凍結のタグ ＋ 別のタグ ＝ Layer3 の値」になる組を探した。

| 区分 | セル | 内容 |
|---|---|---|
| **(a) Layer3 が原本と一致（凍結が古い定義・古い申告）** | 109 | 下の a1〜a4 |
| **(b) 凍結が原本と一致し Layer3 が違う** | 24 | b1〜b4 |
| **(c) どちらも原本の貸借対照表の合計と違う（部分だけ）** | 34 | c1・c2・INTU 2013 STI |

### (a) 109セル

- **a1 設備投資に資本化ソフトを含める（47）**: HQY 8・DDOG 8・FRSH 7・ZETA 7・INTU 7 は「凍結のタグ（`PaymentsToAcquirePropertyPlantAndEquipment`）＋ ソフトの支出（`PaymentsForSoftware`・`PaymentsToDevelopSoftware`・`CapitalizedComputerSoftwareAdditions`）＝ Layer3 の値」を全セルで確認（例 HQY 2025: 2,084,000 ＋ 51,129,000 ＝ 53,213,000）。FLYW 5・CSGP 5 は Layer3 の値が単独のタグでなく合算で、同じ型と推す（FCF-DEFINITION の「設備投資は有形＋資本化ソフト」の定義どおり）。
- **a2 減価償却に無形資産の償却を含める（35）**: INTU 12・TASK 7・LOAR 3 は「`Depreciation` ＋ `AmortizationOfIntangibleAssets` ＝ Layer3 の値」を確認（例 TASK 2025: 41,526,000 ＋ 19,983,000 ＝ 61,509,000 は C/F の D&A の合計）。AMD 2023〜25 は `OtherDepreciationAndAmortization ＋ AmortizationOfIntangibleAssets`（2023: 642M ＋ 2,800M ＝ 3,442M、凍結の 441M は `Depreciation` だけ）。GTLB 4・CSGP 2・HWM 2020 は同じ型と推す。**理論株価に効くのは LOAR（+0.6%）**で、D&A が 12M→50M になるのが C/F の合計。
- **a3 後の改訂の値（2）**: ASTS 2020 の総資産・総負債。凍結は10-K/A（0001493152-21-010599）の値（総負債 76.8M）、Layer3 は翌年の10-K（0000950170-22-005212）で再改訂された値（99.6M・19.7M）。最初の申告は 8.7M。
- **a4 丸め・改訂（25）**: CSGP（千ドル→百万ドルの丸め 0.1〜0.4%）・META 2023 設備投資（27,266M→27,045M、改訂 0.8%）・GTLB 2024（純利益 −424.2M→−425.7M）・FLYW 2023 営業CF（80.6M→76.3M）・IOT 2025 流動資産・LMT 2019 短期債務・AMD の SG&A 2か所・短期債務 1か所、CSGP 2024 の営業利益、FLYW 2024 の営業CFほか。凍結は最初の申告、Layer3 は最新の10-K に載る3年分の再掲（この規則は書き手の値の規則どおり）で、どちらも原本にある値。

### (b) 24セル（凍結が正しい）

- **b1 申告ごとのタグの第1回の値が、別の基準の申告から来る（9）**: AMD 2016・2017 売上（凍結 4,272M・5,329M ＝ 当時の10-Kの `SalesRevenueNet`、Layer3 4,319M・5,253M ＝ 2018年の10-Kで ASC 606 に組み替えた `RevenueFromContract…` の値）、LMT 2016・2017 売上（同型）、JNJ 2017（売上は組み替え後 76,450M、売上原価は 2019年の申告で 25,439M〈当時 25,354M〉、粗利は当時 51,096M）。この組み合わせは粗利の恒等式が合わず、書き手が **売上原価と粗利を欠けにした**（AMD 2・LMT 2・JNJ 2、`gp_identity_broken`）。
- **b2 売上原価が Layer3 に無い（2）**: CDNS 2025（凍結 722M）・INTU 2025（3,692M）。原本は売上原価の内訳（製品・保守・サービス）の合計で、Layer3 の候補に単独のタグが無く粗利の補完も届かない。
- **b3 CSGP 2019 の長期債務（1）**: 凍結 0（原本の貸借対照表に借入なし）、Layer3 133.72M。`LongTermDebtNoncurrent` が 0 のとき下位の候補 `OtherLongTermDebtNoncurrent`（その他の長期負債の行）の値を採っている。
- **b4 JNJ 短期債務（12）**: 凍結は `ShortTermBorrowings`（4,676M など正確な値）、Layer3 は先頭の候補 `DebtCurrent`（注記の十億単位の丸め 4.7B）。差は 1% 未満で値の意味は同じ。

### (c) 34セル（どちらも合計の一部）

- **c1 短期債務・短期投資が「候補の1つだけ」（KO 20・HWM 9・AMZN 3 ＋ INTU 2013 の短期投資 1。計33）**: 原本の貸借対照表は複数の行の合計で、凍結と Layer3 は別の行を1つずつ採っている。KO 2013 は「Commercial paper 16,853M」（凍結）と「1年内返済の長期債務 1,024M」（Layer3）で、貸借対照表の短期債務はその両方の合計。KO の短期投資は「Short-term investments 6,707M」（凍結）と「Marketable securities 3,147M」（Layer3）の2行。HWM 2013 は 655M（1年内返済）と 57M（短期借入）、AMZN 2023 は 8,494M（1年内返済）と 147M（短期借入）。
- **c2 AMD 2022 の減価償却（1。c の計34）**: 凍結 439M は `Depreciation` だけ（古い定義）、Layer3 は欠け。

### (b)・(c) の直し方

- **b1**: Layer3 の1か所（`layer3_builder` の候補のまとめ）で「`first_val`・`first_filed` はフィールドの全候補タグの中で最も早い申告の値」にする。いまはタグごとの最初の申告で、タグが新しい基準で初めて現れた申告の値になる。古い年の `first_val` 全体に効くので、直すときは試算（全銘柄の first_val の差）が要る。fact_overrides で個別に入れるなら AMD 2016・2017、LMT 2016・2017、JNJ 2017 の売上・売上原価・粗利の15セル前後で、規則で直すほうが筋。
- **b2**: Layer3 の売上原価に「内訳の合計」の候補（または粗利の補完を CDNS・INTU の年にも効かせる）を入れる。2セルだけなら fact_overrides に原本の引用つきで入れる案もある（CDNS 2025・INTU 2025 の10-Kの損益計算書の売上原価の合計）。
- **b3**: `OtherLongTermDebt` を長期債務の候補から外す（または上位の候補が 0 のとき下位を採らない）。1セルだけなら fact_overrides で 0 を引用つきで入れる（CSGP FY2019 10-K の貸借対照表）。規則は他銘柄に効くので試算が要る。
- **b4**: 直さない（差 1% 未満）。
- **c1**: 規則で直す。短期債務は `DebtCurrent` があればそれ、無ければ（短期借入・コマーシャルペーパー・1年内返済の長期債務）の足し合わせ、短期投資は（短期投資・市場性証券）の足し合わせ。足し合わせは二重計上の恐れがあり（同じ金額を別のタグが重ねて持つ銘柄がある）、全銘柄の試算が要るので 7c では入れていない。fact_overrides で入れると KO・HWM・AMZN の古い年の32セル前後になり、規則のほうがよい。
- 古い年は理論株価への効きが小さい（最新年は四半期の値を使う）。今回の試算で動いた10銘柄のうちこの22銘柄に入るのは LOAR（a2）と META（a4）だけで、どちらも (a)。

**決めること（入れるのは決めてから）**: b1・c1 を規則で直す段（BACKLOG に登録して試算）にするか、fact_overrides に個別に入れるか。公開の前に直す必要があるのは b・c のうち価格に効くものだが、今回の試算で b・c の銘柄（AMD・LMT・JNJ・CDNS・INTU・CSGP・KO・HWM・AMZN）の理論株価は動いていない。

## 公開の準備（2026-12-20）

- **印**: (b)(c) の誤ったセル（JNJ の短期債務の丸め12セルを除く46セル）のうち値のある38セルに、既存の known_error の印（`known_error_marks[項目] = "known_error:PARSER-LAYER3-7C2-1"`、`val_guard.KNOWN_ERRORS_ANNUAL`）を付けた。値は変えない。値が無い6セル（AMD 2016・2017 と LMT 2017 と JNJ 2017 の粗利、LMT 2017 の売上原価〈どれも `gp_identity_broken`〉、AMD 2022 の D&A）には付けられない。残り2セルは下の b2。
- **b2**: CDNS・INTU 2025 の売上原価を `fact_overrides.json` に引用つきで入れた（fill_missing）。CDNS 722,249 千ドル＝Product and maintenance 518,673 ＋ Services 203,576（FY2025 10-K R5、検算は総費用 3,804,717）、INTU 3,692 百万ドル＝Service 3,624 ＋ Product and other 68（FY2025 10-K R3、検算は総費用 13,908。同じ区分の Amortization of acquired technology 156 は別の行で含めない）。値は凍結の値と同じ。原本は SEC の R ページを読んで確かめた。
- **7c-2**（b1・b3・c1 を規則で直す）は BACKLOG の段7に登録。直ったセルから印を外す。7d の前に行う。
