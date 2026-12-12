# D&A（depreciation_and_amortization）のタグの選び方 — STEP 0（読み取りと試算だけ。2026-12-12。案を出して止める）

きっかけ: System Health [P] tag_switch の確認（SMTC・ONDS・WDC。FINDINGS 2026-12-12）。コードは変えていない。

## 1. 原因は1つではなく3つ（「一部のタグを合計として選ぶ」に当たるのは2つ）
D&A の候補は `config/sec_concept_definitions.json` の順に **DepreciationAndAmortization ＞ DepreciationDepletionAndAmortization（DDA）＞ Depreciation ＞ AmortizationOfIntangibleAssets**。
選ぶのは `common/sec_data/layer3_builder.py` の `_merge_normalized_by_priority`（期ごとに優先順位の最初のタグ）と、部分の2つを足す `PARTIAL_SUM_FIELDS`（`_add_partial_sum_series`）。

| 型 | 銘柄 | 原因（コード） | 値 |
|---|---|---|---|
| ① 合計のタグが部分だけを表す（足し合わせの許容が狭い） | ONDS | `_add_partial_sum_series` は「合計のタグの値が部分の1つに **0.5%以内** で一致する期」だけ和を採る（PARTIAL_TOTAL_TOLERANCE）。ONDS の DDA は有形の減価償却だけだが、Depreciation が百万単位に丸められて報告され（2.6M 対 DDA 2.578M＝0.9%、0.9M 対 0.934M＝3.7%）許容の外で、DDA が採られる | 2026-06-30 は 0.93M（本来 19.6M）、2026-09-30 は 2.58M（本来 35.7M＝減価償却 2.6M＋無形資産の償却 33.1M）、2025-09-30 は 0.2M（本来 1.3M） |
| ② 合計が作れない期に部分だけに落ちる | SMTC | DDA は 2026-10-25 の申告に9か月累計 27.4M だけ（H1 の累計が companyfacts に無く、Q3 の単独が作れない）。次の候補 AmortizationOfIntangibleAssets の単独の四半期 339K が採られる。`partial_concept_only` の印は付くが値は採られる | 2026-10-25 は 0.34M（本来 約9M）。2026-01-25 の Q4 逆算（0.19M）も同じ型 |
| ③ タグが替わった期の累計の差が2四半期分 | WDC | Q2 は DepreciationAndAmortization の累計 180M、Q3 の累計は DDA 276M。タグが違うので Q2 の累計を引けず、`276M−88M（Q1）` を **期間181日のまま四半期として** 採る | 2026-04-03 は 188M（本来 約96M）。TTM が約92M 過大。最新期 104M は正しい |

## 2. 全銘柄の数え（active 103銘柄、build_ticker_store を銘柄ごとに作って D&A の全エントリを検査。scratchpad の da_scan.py）
- ①の型（合計のタグが部分の1つに5%以内で、かつ部分の和の90%未満）: **15期・3銘柄**（ONDS 3期、GTLB 10期〔四半期6・年次4。2026-01-31 の年次 3.28M を含む〕、ELF 年次2〔2015・2016〕）。許容を単に 0.5%→5% に広げると、丸めだけの差の期まで和に替わる（HQY 14期・MU 9期・POWL 7期など、値の差は 0.1〜1% 台）ので、**「合計が和の90%未満」の条件を足す**
- ②の型（部分のタグだけが採られた期）: `partial_tag_only` は 295期・30銘柄だが、会社が元々その1行だけ報告する場合（TSLA・GOOGL など。合計との比較ができない）を含む。**前の期と別のタグに替わり値が 0.5倍未満／2倍超に飛ぶ期（switch_jump）は 44期・19銘柄**（AMD・APLD・AVAV・AVGO・CRWV・ELF・FLYW・FRSH・INTU・LRCX・NVT・ONDS・RCAT・RMBS・SMTC・TASK・TER・WDC・ZS）。そのうち部分のタグに落ちて下がった期は 13期・8銘柄（APLD・FLYW・INTU・LRCX・NVT・SMTC・TER・ZS）。2025-10 以降の期は ONDS 2・SMTC 3・WDC 1・ZS 1
- ③の型（四半期なのに期間が105日超）: **1期・1銘柄（WDC 2026-04-03）**
- 最新4四半期に誤りを含む銘柄（直近の TTM が崩れる）: SMTC・ONDS・WDC（今回の3銘柄）。ほかの銘柄の partial_tag_only（AMD・MRVL・SOUN・TSLA・LOAR・BE 等）は会社が1行だけ報告する場合が主で、誤りの確認は未了

## 3. 読み手と影響（コードの読み取り）

> **訂正（2026-12-12、実装時の試算）**: 下の「理論株価に効く唯一の経路」は誤り。`_calc_g_fundamental`・`da_list` が読むのは parser の annual_*.json で、Layer3 の D&A ではない（GTLB の annual は 3.28M のまま）。Layer3 の D&A を読むのは TTM 系列（`fcf_estimation.da`、表示だけ）。実際の差は ONDS・SMTC の `fcf_estimation.da` のみ（BACKLOG の DA-TAG-SELECTION-RULES-1）。

| 読み手 | 何に使うか | 影響 |
|---|---|---|
| `pipeline.py::_calc_g_fundamental` → `growth_sanity.calc_fundamental_growth` | **最新の年次**（annual_YYYY.json）の D&A で再投資率（設備投資−D&A）を作り、ファンダメンタルの成長率に | **理論株価に効く唯一の経路**。ただし年次だけ。①〜③の四半期の誤りは入らない。最新の年次で誤りがあるのは GTLB（①、3.28M）。部分のタグだけの最新の年次（BSY・GOOGL・TSLA・BE）は会社が1行だけ報告する可能性が高く、誤りか未確認 |
| `data_fetcher.py` の `fcf_latest_components["da"]`（TTM、4四半期そろった時だけ）・`da_list`（年次） | 画面の FCF の内訳の表示（`adjustments.py` に「開示専用」） | **表示だけ**。理論株価・判定は変わらない |
| `ttm_calculator.py`（`{T}_ttm_series.json`）・`quarterly_bs.py`・`q4_implied.py` | TTM の系列・Q4の逆算の入力 | 系列の値が変わる。読み手は上の表示だけ |
| STONKS SILO `fetcher.py` の `_CF_FIELDS` | 年次の標準形に変換して持つだけ（D&A を計算に使う箇所は無し） | 変化なし |
| 倍率（`common/multiples.py`）・EV/EBITDA | EBITDA は yfinance の `enterpriseToEbitda`。Layer3 の D&A を使わない | 変化なし |
| `report_consistency_check.py`（年次の D&A のチェック） | WARN の判定 | 年次が変わると WARN の件数が動く |

試算（全銘柄の前後）: この STEP 0 では修正を入れて TANUKI・HypeCore を回してはいない（コード変更なし）。構造から言える範囲は、①を直したとき年次の D&A が変わる銘柄は GTLB（2026-01-31 年次・2025・2024・2023）と ELF（2015・2016、過去）だけで、**理論株価に入りうるのは GTLB の最新の年次 1銘柄**。②・③は四半期・TTM だけなので理論株価・判定・倍率は変わらず、表示（FCF の内訳の D&A）と TTM 系列が変わる。段1で GTLB の前後（IV・判定）を測る。

## 4. 規則としての直し方の案（銘柄を直書きしない）
- **規則1（①）**: `_add_partial_sum_series` の「合計のタグを和に替える」条件を、「合計のタグの値が **部分の1つに5%以内で一致し、かつ（減価償却＋無形資産の償却）の90%未満**」に（今は 0.5% 以内の一致だけ）。合計が本物の期（和と同程度）は触らない。数は 15期・3銘柄（ONDS・GTLB・ELF）で、丸めだけの差の期は変わらない
- **規則2（②）**: 部分のタグだけを採る期（`partial_concept_only`）のうち、**同じ項目で隣の期が合計のタグで、値が隣の期の半分未満**の期は、採らず欠けのままにする（TTM は「4四半期そろった時だけ」の既存の規則で欠ける）。会社が元々1行だけ報告する銘柄（隣の期も同じタグ）は変わらない。数は 13期・8銘柄
- **規則3（③）**: 四半期（`is_annual` でない・`is_ytd` でない）の値の `period_days` が105日を超える期は採らない（欠け）。累計の差が1四半期ぶんの期間に合わないとき、タグが替わった累計の差は作らない。数は 1期（WDC）
- いずれも **計算方法の変更の手順**（`config/method_change.json` の scope・前後の試算）の対象: 規則1は D&A の年次（GTLB）が動くので scope に入れる。規則2・3は表示と TTM だけ
- 決めてほしいこと: ①規則1の「90%未満」の幅でよいか ②規則2は「欠け」でよいか（代わりに、累計から割り戻す案もあるが、SMTC は H1 の累計が無く作れない） ③ONDS は保有銘柄だが、理論株価・判定は変わらない（年次の D&A は2025が合算で正しい）ので、規則1〜3は通常の順番でよいか
