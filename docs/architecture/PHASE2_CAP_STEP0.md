# Phase2 の成長率の上限が理論株価に掛かっていない件 — STEP 0（読み取りと試算だけ。2026-12-16。案を出して止める）

## 1. 規則と経路

- **値**: `config/maturity_config.json` の `_sector_caps`（`Technology` 15%、メガテック `_mega_tech_cap` 15% など）。
- **掛ける所**: `core_calculator.py` の三段の分岐の中の直書き（「③ Phase2成長率にセクター上限を適用」）の1か所だけ。`growth_sanity`・`maturity_config.py` に上限の処理は無い。
- **掛かる値と掛からない値**: この直書きは局所変数 `phase2_growth` を下げるだけで、後の計算は `maturity_profile["phase2"]["growth"]`（設定のまま）を読み直す。

| 使う成長率 | 値 |
|---|---|
| 上限あり（15%） | `v0`、`dcf_components`（`pv_phase1`・`pv_phase2`・年ごとの内訳・`phase1_growth_path`）、`intrinsic_value_beta`（β込みの参考値） |
| **上限なし（20%）** | **`intrinsic_value_per_share`**、`upside_percent`、`tanuki_score`、`intrinsic_value_rf`、`v0_rm`・`pv_*_rm`、感応度の表、`reverse_growth`、シナリオ（BEAR/BASE/BULL）、`future_values` |

公開の経路は `_calc_ivps_with_wacc(_rm)`。Phase2 の値は Phase1 の逓減の終点にもなるので、Phase1 の年ごとの成長率も変わる。

## 2. 全101銘柄の洗い出しと試算

- 上限なしの経路は三段の10銘柄（AMD AMZN APP CAKE CELH CRWV MSFT NVDA PLTR TSLA）すべてが通る。**設定が上限を超えるのは CRWV だけ**（設定20%、上限15%）。APP（12%＝上限）ほか9銘柄は差が出ない。
- 試算: `tools/sim/sim.py chain before/after`（TANUKI → HypeCore → TANUKI）。after は、設定を読む所で上限を掛ける差し替え（コードは変えていない）。before は公開の値と一致（差は丸めの桁だけ）。

**理論株価か判定が変わる銘柄（全101銘柄で1件）**

| 銘柄 | 理論株価 | 乖離率 | 判定 |
|---|---|---|---|
| CRWV | 33.94 → **11.02**（−67.5%） | −17.7% → −73.3% | **WATCH → SELL**（tech） |

**保有の11銘柄**

| 銘柄 | 理論株価 | 判定 |
|---|---|---|
| CRWV | 33.94 → 11.02 | WATCH → SELL |
| ADBE | 527.83（同じ） | BUY |
| APP | 871.28（同じ） | BUY |
| AVGO | 193.69（同じ） | HOLD |
| CELH | 33.42（同じ） | HOLD |
| NVDA | 556.14（同じ） | BUY |
| ONDS | 1.56（同じ） | WATCH |
| PLTR | 135.01（同じ） | HOLD |
| SOFI | 30.03（同じ） | WATCH |
| SOUN | 4.54（同じ） | WATCH |
| TSLA | 43.18（同じ） | WATCH |

- 判定が SELL になる理由: CRWV は実績 FCF が赤字で、ふだんは Policy A で WATCH に丸められる。SELL は丸めの対象外で、技術的な SELL の条件（stage 4 以上・乖離 −20% 未満・200日線より10%超下・funda 50 未満）のうち、乖離の条件が上限を掛けると満たされる。
- CRWV の他の値（上限あり）: 感応度の中央 33.94→11.02、BEAR/BASE/BULL 7.65/33.94/54.39 → −9.96/11.02/27.34、5年後 257.73→83.68、Rf の参考値 563.15→415.68、逆算した成長率 53.7%→67.7%、水準の倍率 0.90→1.13、年数 5→6。`v0`・β込み（−12.89）は変わらない（元から上限あり）。

## 3. 表示の取り違え

| 場所 | 今の表示 |
|---|---|
| `report.txt` | `Maturity_Profile: Phase2=4yr@20.0%` の次の行の `DCF_Phase1_Taper` は「50.0% → 15.0%」で終わる。`DCF_FCF_PV`・`DCF_v0` は20%、参考①β込みは15% |
| `stock.html`（DCF 計算の欄） | Phase2 の札が「4年 @ 20%」なのに、札の金額は β込み（15% で計算した値） |
| `stock.html`（組み立ての内訳） | Rm の値（20%） |
| 感応度の表・逆算・シナリオ・将来値 | 20% |
| 内訳の作り直し（FCF_BASE_SWING STEP 0 §8） | 保存した年ごとの内訳（15%）では公開値と合わず、特例が要る |

**直す場所は1つ**: 上限を「設定を読む所」に移す（`maturity_config.py` の `get_maturity_profile` が、ticker と sector を受けて上限を掛けた値を返す）。`core_calculator.py` の直書きは消す。下流は全部 `maturity_profile` を読むので、表の値も表示も同じになる。画面に設定値を残したければ `phase2.growth_configured` を別のキーで持つ。

## 4. いつから・どこまで影響したか

- 2026-05-14（`b03e21b7d4`）に上限を入れた時から、掛けたのは最初の DCF だけ。公開の理論株価を出す経路（4月からある `_calc_ivps_with_wacc`）には一度も掛かっていない。
- `Technology` の上限は 05-13 まで `null`。**15% が入ったのは 05-22**（`c5973b77bc`）。CRWV の 20% はその前の 05-04 の設定。
- 公開の履歴（`latest.json`、三段の銘柄すべて）で掛かっていなかったのは CRWV だけ: **2026-05-22〜12-16 の424版・172日**（全版）。
- 理論株価の差は 1株 $14〜41（中央値 $23）。
- 掛けていれば「割高でない（−20% 以上）」が「割高」に変わる日が37日（すべて公開は WATCH）。割安（0% 以上）が割高に変わる日が28日（07-02〜11-14）。
- SELL が出た日があるか（stage・200日線）は、当時の値が出力に無いので確定できない。今日（12-16）の値では SELL になる。
- 05-27 の判定 TRIM（funda 75 の時期）は、上限を掛けても TRIM のまま。

## 5. 案

| | 案A（勧め）: 上限をすべての経路に掛ける | 案B: 実行時の上限をやめる |
|---|---|---|
| 内容 | §3 の1か所に移す | `core_calculator.py` の直書きを消し、上限は設定を作るときの目安だけにする |
| 理論株価・判定が変わる銘柄（scope） | 1（CRWV） | 0（表示の値 `v0`・β込み・内訳が CRWV で20%側になる。β込みは −12.89→2.94） |
| 保有への影響 | CRWV 33.94→11.02、WATCH→**SELL**。Discord に通知が出る | なし |
| 根拠 | 05-14 の commit は「Phase2セクター上限③を実装」で、実行時に掛ける意図 | 設定の説明は「新規銘柄登録時の初期値として使用」（ただし `register_ticker.py` は読んでいない） |

- 案A で出すときは、`method_change` の scope（`tools/sim` の `scope`）と、「設定が上限を超える銘柄で、理論株価が保存した内訳から作り直せる」テストを足す。
- CRWV だけ 20% を使いたい場合は、案B ではなく銘柄ごとの例外を設定に書く形になる（今は仕組みが無い）。

## 6. 決めること

1. 案A か案B か。
2. 案A の場合、CRWV の判定が SELL に変わる公開をいつ出すか。

## 7. 決定

**決定（2026-12-16）: 案A。根拠は 05-14 の commit の意図。CRWV だけの例外は作らない。公開は今日。**
