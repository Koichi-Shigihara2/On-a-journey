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
