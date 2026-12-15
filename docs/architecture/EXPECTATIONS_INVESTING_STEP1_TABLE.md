# EXPECTATIONS-INVESTING-EPIC-1 ① — (a)(b)(c) の分布と銘柄の値（2026-12-15、実装の試算）

元: ブランチ `expectations-reverse-1` を `tools/sim`（`.sim_out/exp/exp_after`、公開のデータには触れない）で全銘柄に回した `upside_context`。割引率は Rm（10% 固定）、式は `create_sensitivity_calc_func`（理論株価の感度分析の中央セルと同じ）。STEP 0 §1-2・§1-3 の値は WACC で解いた別の試算で、**この表の値とは一致しない**（訂正は STEP 0 §7 の末尾）。

## 分布（101銘柄）
| 問い | 解けた | 最小 | p10 | 中央値 | p90 | 最大 |
|---|---|---|---|---|---|---|
| (a) 毎年の成長 | 95 | -28.5% | +1.6% | +29.2% | +76.9% | +174.2% |
| (b) FCF の水準の倍率 | 99 | 0.10倍 | 0.46倍 | 1.36倍 | 4.04倍 | 15.87倍 |
| (c) 年数（0〜40） | 85 | 0年 | 0年 | 8年 | 20年 | 34年 |

- (b) が1倍を超える（利益の水準の改善まで織り込む）: 65銘柄／解けた99。(c) が0年（成長なしでも足りる）: 12銘柄
- 解けなかった理由:
  - (b): 基準のFCFが0以下（倍率が意味を持たない）… 1、コンセンサスの売上成長が取れない… 1
  - (c): 届かない… 15、コンセンサスの売上成長が取れない… 1
  - (a): 6銘柄（ASTS、BE、LITE、ONDS、RCAT、TSLA。既存の逆算で、範囲の外や固定の設定。変更なし）

## STEP 0 §1-3 の銘柄
| 銘柄 | 株価 | 理論株価 | (a) 毎年の成長 | (b) FCF の倍率 | (c) 年数 | 成長に使ったコンセンサス |
|---|---|---|---|---|---|---|
| NVDA | 123.62 | 556.14 | -3.6% | 0.18倍 | 0年 | 60.0%〈予想 71.7% を丸めた〉 |
| INTU | 276.06 | 635.43 | -1.8% | 0.57倍 | 0年 | 8.0% |
| NOW | 77.99 | 161.90 | +8.1% | 0.56倍 | 2年 | 18.7% |
| ADBE | 204.93 | 527.83 | -5.1% | 0.56倍 | 0年 | 5.0% |
| MSFT | 428.19 | 285.00 | +29.3% | 1.26倍 | 11年 | 20.8% |
| META | 659.14 | 620.02 | +16.1% | 0.74倍 | 5年 | 22.0% |
| AMZN | 253.28 | 109.94 | +54.0% | 2.05倍 | 20年 | 15.8% |
| AAPL | 332.67 | 167.20 | +20.0% | 1.92倍 | 空欄（成長が40年続いても届かない（最大でも株価の92%）） | 8.1% |
| TSLA | 362.57 | 43.18 | 空欄 | 10.89倍 | 空欄（成長が40年続いても届かない（最大でも株価の31%）） | 14.1% |
| PLTR | 175.89 | 135.01 | +61.5% | 1.18倍 | 8年 | 54.5% |
| VRT | 170.58 | 171.25 | +18.9% | 0.54倍 | 4年 | 33.1% |

読み方: (b) が1倍を超える銘柄は、成長だけでなく利益の水準の改善まで織り込んでいる。(c) が長い・届かない銘柄は、コンセンサスの成長が長く続くことを織り込んでいる。判定・理論株価には入れない（参考表示）。

## 読み手の表（grep で確認、2026-12-15。リポジトリ全体〈ワークフロー・テスト・画面・HYPE CORE・SCORE・Discord〉）
| キー | 書き手 | 読み手 | 扱い |
|---|---|---|---|
| `required_growth_rf_base`・`required_growth_rf_live` | `pipeline.py`（消した） | `stock.html` の「金利感応度チェック（参考）」のカード・report.txt の1行（どちらも消した） | **削除**。HYPE CORE・TANUKI SCORE（`score_watcher`・`tanuki_score/index.html`）・EPS・STONKS・Discord・テストは読まない（値を検査するテストなし） |
| `risk_free_rate_live`・`_date`・`_source` | `pipeline.py` | 参考②のラベル・ERP・`stock.html` | **残す**（他でも使う） |
| `reverse_growth`（`reverse_g`・`status`・`reason`） | `core_calculator.calculate_pt` | `pipeline.py` の `upside_context` の組み立てだけ | 既存。値は前後で同じ（95銘柄の `reverse_g` 差0） |
| `reverse_growth.fcf_multiple`・`years_needed`・`consensus_growth`・`consensus_growth_raw`・`consensus_growth_clamped`（**足す**） | 同上 | 同上（`upside_context` へ写す） | 新規 |
| `upside_context`（上のキーを足す） | `pipeline.py`（`common.reverse_growth.context`） | `stock.html` の「上昇余地の補足」、`tanuki_score/index.html`（`upside_percent_beta`・`reverse_g`・`gap_*`・`reason` だけ読む。足したキーは読まない）、report.txt の `Upside_Context` 行 | 拡張 |
| `_calc_required_growth`（メソッド） | `pipeline.py` | GROWTH_PREMIUM の判定（`pipeline.py` 956 行あたり） | **残す**（判定が使う。消したのは金利感応度の2回の呼び出しだけ） |
