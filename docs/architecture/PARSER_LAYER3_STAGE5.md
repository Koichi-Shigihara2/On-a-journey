# PARSER-LAYER3-SINGLE-SOURCE-1 段5: 年次の CF の改訂を Layer3 の val に（段4と同じ basis_accn の規則）

2026-12-19。ID `PARSER-LAYER3-SINGLE-SOURCE-1-5`、ブランチ `parser-layer3-stage5`。**公開は報告を見てから決める**（ブランチに push するまで）。
段4（`PARSER_LAYER3_STAGE4.md`）の続き。新しい規則は作らない。

## 1. 実装

- `annual_layer3.REVISION_SECTIONS` に `cf` を足した（段4は PL・株数）。置き換えるのは営業CF・SBC（株式報酬）・買戻し。`REVISION_EXCLUDED`（キャペックス・D&A）は触らない（段3の定義の違いと cf_lines・DA の規則で済んでいる）。BS は段6
- 営業CFを置き換えたら FCF は `fcf.py` の式で作り直す（段3と同じ。`FCF_INPUTS`）
- **粗利の整合で取り消したセルの出所（provenance）を戻す**（既存の不具合の直し）: `_keep_gross_profit_identity` が売上・売上原価の置き換えを取り消すとき、置き換える前の parser の出所（`pl_provenance` の `fy_tag`・`accn_aligned` など）まで消していた。段3・4 で取り消した AMD 2016・BSY 2019・JNJ 2017・KO 2017・TDY 2015 の年次ファイルで、次に parser を回すと出所の項目が消える状態だった（`tools/sim/annual_layer3_apply.py` が値を変えない更新も書くようにした今回の試算で見つかった）。取り消したセルは parser の出所のまま残すようにした。テスト1件
- テスト: `tests/test_annual_layer3.py` に2件（段5の CF 3項目・キャペックス D&A は触らない／取り消したセルの出所）

## 2. 置き換え（試算 = 実際のデータ）

置き換えは **5セル（4銘柄）**。STEP 0 の見込み（〜100セル）は、キャペックス・D&A・BS を含む数だった。営業CF・SBC・買戻しで、最新の 10-K の申告が `val` を持つ年の改訂は5つだけ。

| 銘柄・年 | 項目 | 前→後 | 原本（最新の 10-K）での確認 |
|---|---|---|---|
| ENTG 2023 | 営業CF（FCF も 172.7→187.7M） | 629.6→644.5M | **一致**: FY2025 10-K（`0001101302-26-000012`）のキャッシュフロー計算書 2023 列 644.5。parser の値は最初の申告の値 |
| HON 2023・2024 | SBC | 202→197M、194→189M | **一致**: FY2025 10-K（`0000773840-26-000013`）の「Stock compensation expense」 196（2025）・189（2024）・197（2023） |
| NVT 2023 | SBC | 23.5→21.8M | **一致**: FY2025 10-K（`0001628280-26-008608`）のキャッシュフロー計算書「Share-based compensation」37.5・27.3・21.8（2023）。旧値 23.5 は株主資本変動表の値 |
| MPWR 2023 | 買戻し | 3.741→3.700M | **不一致（Layer3 の XBRL の値が丸め）**: FY2025 10-K（`0001437749-26-006113`）のキャッシュフロー計算書は (3,741)（parser の値が本文と同じ）。XBRL の `PaymentsForRepurchaseOfCommonStock` は 3,700,000。差1.1%、理論株価に影響なし。11-11 の決定（置き換えは Layer3 の val）に従い置き換えて、FINDINGS に記録 |

## 3. 前後比較（`tools/sim/sim.py chain`、101銘柄、TANUKI→HypeCore→TANUKI）

- **理論株価が変わる 0銘柄・判定が変わる 0・保有11銘柄はすべて +0.0%**。5%を超えるものは無く、原本で理由を確かめる対象（5%超・判定の変化・保有）は無い（上の5セルは参考で確認）
- TANUKI の出力で差があるのは **ENTG の1項目だけ**（`components.moat_score` 0.2372→0.2381）。HypeCore の出力の差は 0。scope は ENTG の1銘柄（`PARSER-LAYER3-SINGLE-SOURCE-1-5`、`config/method_change.json`）。判定・funda・乖離率・stage が変わる銘柄は無いので、Discord の 🛠 は出ない（印は ENTG の1項目に付くだけ）。**scope の外の変化は0**
- Stonks（19銘柄、`annual_*.json` を読む）: 差 0
- 派生ファイル（`ttm/`・`normalized/`）: `regen_derived.py`＋`revert_noise.py` で変更 0。変わるのは `annual_*.json` の5ファイル（ENTG・HON×2・MPWR・NVT）

## 4. 公開

公開は報告を見てから決める。理論株価・判定が動かないので、公開しても読み合い（TANUKI→HypeCore→TANUKI）は ENTG の印の確認だけで足りる。
