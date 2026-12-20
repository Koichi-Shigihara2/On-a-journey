# ROIC-PERIOD-MIX-1 STEP 0（読み取りと試算だけ。2026-12-20、parser-layer3-stage7b の上）

## 0. 要点

- **別の期の値で代用しているのは、`roic.py` では2か所だけ**: ① 年次の長期債務が None **または 0** のとき、最新四半期の債務（`get_long_term_debt_latest`）で代用（`bs.get("long_term_debt") or fallback`。`or` なので**明示の 0 も代用される**）、② 年次の営業利益が None のとき、直近4四半期の TTM 営業利益（粗利−R&D−販売費）で代用。
- **7b の後に、この代用が理論株価に効く銘柄は 0**。代用が効いたのは GEV だけで、7b が年次の長期債務 265M を埋めて直る（+22.2% の原因）。他に代用の通る銘柄（IONQ・JOBY・RCAT・S・SITM の5銘柄）は、全部**営業赤字で ROIC が欠け**（`reported_negative_oi`）、債務の代用まで届かない。
- 「代用をやめて、無い期は欠けにする」（案2）は**逆効果**: 年次の長期債務が None の12銘柄は Layer3 にも同じ期末の値が無く、債務の無い銘柄が多いと見られるが、欠けにすると ROIC を落とし moat が再配分され、FLYW +66.9%・ALAB TRIM→HOLD など8銘柄が動く。
- 案は 案1（代用を同じ期末の値だけにし、無い期は 0 として印を残す。後の理論株価の変化 0）を推す。

## 1. roic.py の代用の全部（`common/sec_data/roic.py`）

| 項目 | 無いとき | 代用 | 別の期か |
|---|---|---|---|
| 営業利益 `pl.operating_income` | None | `estimate_ttm_operating_income_fn`（pipeline の `_estimate_ttm_operating_income`: Layer3 の直近4四半期の粗利−R&D−販売費、共通の期末日が4件未満なら None）。EPS Analyzer の呼び出しは関数を渡さないので代用なし | 年次の期 → 直近4四半期（別の期・別の定義） |
| 長期債務 `bs.long_term_debt` | None **または 0** | `get_lt_debt_fallback_fn`（pipeline の `_get_lt_debt_fallback` → `get_long_term_debt_latest`: 最新の四半期の値。申告が止まった古い値は 0.0）。EPS Analyzer は関数を渡さないので 0 | 年次の期 → **最新四半期**（GEV は FY2025 に 2026Q3） |
| 短期債務 `bs.short_term_debt` | None | 0（`or 0`） | 期の代用ではない（ゼロ扱い） |
| 純資産 | `stockholders_equity` が None | `total_equity`、両方 None なら ROIC を作らない（`missing_equity_data`） | 同じ期 |
| 現金 | None | 代用なし、ROIC を作らない（`missing_cash_data`） | — |

NOPAT = 営業利益 × (1−21%) は年次、純資産・現金も年次で、**債務だけ**が最新四半期に飛ぶ形。

## 2. 今この代用を通っている銘柄・期・項目（最新年度。全年は §2.3）

### 2.1 7b の前（ブランチの `data/` のまま）

| 項目 | 銘柄数 |
|---|---|
| 年次の長期債務 None | 23（うち代用が 0 でない 6: GEV・IONQ・JOBY・RCAT・S・SITM。17 は代用も 0） |
| 年次の長期債務 明示の 0 | 1（代用 0） |
| 営業利益 None | 0 |
| 現金 None | 2（ROIC を作らない） |

### 2.2 7b を当てた後（`l3v5.py` の試算の状態。公開後の SEC Data Update と同じ）

| 項目 | 銘柄数 | 内訳 |
|---|---|---|
| 年次の長期債務 None | 12 | ALAB・CART・CPRT・CRDO・FLYW・FROG・FRSH・GTLB・IOT・MPWR・RMBS・TER。**代用も 0**（Layer3 にも無い、または止まった値） |
| 年次の長期債務 明示の 0 で、代用が 0 でない | 5 | IONQ（56.8M）・JOBY（702.6M）・RCAT（0.86M）・S（1,408M）・SITM（1,319M）。年次末は 0 で、最新四半期に債務。**5つとも営業赤字 → ROIC は欠け** |
| 営業利益 None | 0 | TTM の代用は通らない |
| GEV | 解消 | FY2025 265M が入り、代用を通らない |

7b で埋まって代用を通らなくなったのは **GEV 1銘柄**（None→265M）。IONQ・JOBY・RCAT・S・SITM は Layer3 が年次末の 0 を足したため「None の代用」から「0 の代用」に移っただけで、赤字で ROIC が欠けるため理論株価には効かない。

### 2.3 全年度（`annual_*.json` 1,162 行、7b 後）

年次の長期債務 None 177 行、明示の 0 は 99 行、営業利益 None 11 行、短期債務 None 275 行。EPS Analyzer の ROIC の推移（`execution_metrics.py`、直近の年数）はこの全年度を読み、**代用の関数を渡さないので債務 None は 0** になる（TANUKI と同じ銘柄・年度でも債務の扱いが違う）。

## 3. 代用をやめた場合の試算（`s7b_fin2` を基準、`sim.py chain/compare`）

| 案 | 内容 | 理論株価が変わる | 判定が変わる | 保有 |
|---|---|---|---|---|
| 案1（`roic_v1`） | 最新四半期の債務の代用をやめて 0（None も明示の 0 も年次の値のまま） | **0銘柄** | 0 | 0 |
| 案2（`roic_v2`） | 年次の長期債務が None なら ROIC を欠け（`missing_debt_data`）にし、g_fundamental も None | 6銘柄（変化する moat は8銘柄） | 1（ALAB TRIM→HOLD） | 0 |

案2 の銘柄（ROIC 前→後、moat_score 前→後、moat_phase1_years、理論株価）:

| 銘柄 | ROIC/WACC | moat_score | 指標数 | 年数 | 理論株価 | 判定 |
|---|---|---|---|---|---|---|
| FLYW | 0.177→欠け | 0.186→0.500 | 2→1（既定値 0.5 に落ちる） | 4→7 | 29.78→49.69（+66.9%） | BUY→BUY |
| ALAB | 1.145→欠け | 0.422→0.671 | 3→2 | 6→7 | 160.84→195.85（+21.8%） | TRIM→HOLD |
| MPWR | 2.367→欠け | 0.593→0.684 | 3→2 | 7→7 | 507.16→603.20（+18.9%） | TRIM→TRIM |
| FRSH | 0.225→欠け | 0.469→0.782 | 3→2 | 6→7 | 34.65→38.77（+11.9%） | BUY→BUY |
| TER | 1.901→欠け | 0.456→0.561 | 3→2 | 6→7 | 101.73→108.14（+6.3%） | TRIM→TRIM |
| RMBS | 1.74→欠け | 0.616→0.862 | 3→2 | 7→7 | 84.39→88.26（+4.6%） | HOLD→HOLD |
| CRDO | 3.912→欠け | 0.757→0.615 | 3→2 | 7→7 | 180.62→180.62（g_fundamental だけの差） | BUY→BUY |
| CART | 欠け→欠け | 0.578→0.720 | 3→2 | 7→7 | 同じ | BUY→BUY |

**ROIC が欠けたときの moat の振る舞い**（`calculate_moat_score`）: `roic` が None のとき、理由が `reported_negative_oi` なら 0.0 で算入、`roic_diverged_over10` なら 1.0 で算入、**それ以外（`missing_debt_data` を含む）は指標ごと除外して重みを再正規化**する。有効な指標が2つ未満になると moat_score は 0.5（中立）に落ちる（FLYW は粗利と FCF の2つのうち1つが無く 0.5）。前の期の値は使わない。

## 4. 同じ代用をしている場所（grep）

- `pipeline.py::_calc_g_fundamental`（3612行）: `bs.get("long_term_debt") or self._get_lt_debt_fallback(ticker)` を **roic.py と別に書いている**（二重の規則）。
- `common/sec_data/reader.py`（BUG-NETDEBT-3、638〜660行）: 年次の `long_term_debt` が 0 なら `get_lt_debt_from_normalized` の最新の値に置き換える。ネット債務（DCF）の読み手で ROIC ではないが同じ形。BUG-NETDEBT-4 は最新の四半期から全項目を同じ時点で取る（期は混ざらない）。
- `src/value/adjusted_eps_analyzer/execution_metrics.py`: `calc_roic_wacc_ratio(ticker, repo_root, year=y)` で代用関数を渡さない（債務 None は 0）。TANUKI と食い違う。
- `common/screening/dcf_validity_checker.py`（230行）: `long_term_debt or 0`、代用は無い。
- TANUKI SCORE・HypeCore・画面は `roic_wacc_ratio` を読むだけで、投下資本を自分で作らない（`rice.py`・`core_calculator.py`・`fcfe.py` も値を受けるだけ）。

## 5. 案（2つ）

- **案1（推す）**: 代用を「同じ期末の値だけ」にする。年次の債務が無い期は 0 として扱い、`ltd_assumed_zero` の印を ROIC の理由に残す。`roic.py` の代用の関数を廃止し、`_calc_g_fundamental`・`execution_metrics` も同じ 1 か所（`roic.py` の投下資本）から読む。試算は理論株価・判定・保有とも**変化 0**（7b の後。7b の前に当てると GEV が +22.2% の分だけ違い、それは 7b の訂正）。TTM 営業利益の代用は 7b の後で 0 件なので、同時に廃止してよい。
- **案2**: 債務が無い期は ROIC を欠けにする。理論株価は 6 銘柄動き（FLYW +66.9%）、判定は ALAB だけ変わるが、**債務の無い会社の ROIC を捨てる**方向で moat が不安定になる（指標が2つ未満で 0.5 に落ちる）。債務の None が「債務の無い会社」か「取れていない」かを区別できる規則（`ZERO_ALWAYS` の Layer3 の 0 の扱い）を先に決めないと使えない。

未確認: 12銘柄の債務 None が本当に債務なしか（原本）。案1 では 0 として扱うので、実際に債務があれば ROIC が過大になる。

## 6. 再現

スクラッチパッド `roic/`: `count.py`（代用の数）・`l12.py`（Layer3 の同じ期末の値）・`hook_v1.py`・`hook_v2.py`（`sim.py --hook`）・`tab.py`（ROIC・moat・年数・理論株価の前後）。基準は `sims4/s7b_fin2`、試算は `sims4/roic_v1`・`roic_v2`。7b の状態は `s7b/l3v5.py` で当て、試算の後に `git checkout -- common/sec_data/data` で戻した。

## 決定（2026-12-20）

期の代用はやめる。債務の None は、Layer3 の bs_lines が行なしと確かめた期だけ 0 にし、確かめられない期は ROIC を欠けにして印を付ける。営業利益の TTM の代用もやめる。投下資本の作り方は roic.py の1か所にまとめる。

## 実装の結果（ブランチ roic-period-mix-1、parser-layer3-stage7b の上）

- `common/sec_data/roic.py` の `invested_capital_parts()`（材料）・`resolve_long_term_debt()`（長期債務の決め方）・`invested_capital()`（式）の1か所。`calc_roic_wacc_ratio` の代用の引数2つ（`estimate_ttm_operating_income_fn`・`get_lt_debt_fallback_fn`）を廃止。年次の長期債務は、値（明示の 0 を含む）はそのまま、None は bs_lines が行なしと確かめた期だけ 0（`lt_debt_basis="bs_lines_no_row"`）、それ以外は理由 `debt_unconfirmed`（moat は除外扱い）。
- 呼ぶ側: `pipeline._calc_g_fundamental`（別に書いていた代用を廃止、`_get_lt_debt_fallback`・`_estimate_ttm_operating_income` を削除）・EPS Analyzer の `execution_metrics`（同じ関数を呼ぶ形で、債務 None を 0 にしていたのが規則どおりになる）・`reader.get_net_cash`（BUG-NETDEBT-3 の normalized の最新四半期での代用を廃止し、確認済みの 0 の判定を `resolve_long_term_debt` で。使われなくなった `get_lt_debt_from_normalized` を削除）・`growth_sanity.calc_fundamental_growth` と `dcf_validity_checker` D の投下資本の式は `invested_capital()` を呼ぶ。
- CHECK-INV-3 に `invested_capital`（定義3つの名前と式の形）を登録。リポジトリ全体で 1ファイル（roic.py）。
- 債務 None の12銘柄（最新年度、7b の後）: bs_lines が行なしと確かめた **9**（ALAB・CART・CRDO・FROG・FRSH・GTLB・IOT・MPWR・RMBS）と、確かめられない **3**（CPRT・FLYW・TER）。確かめられない3つは原本の貸借対照表で長期の借入金の行が無いことを確認した（CPRT: リース負債だけ〈10-K accn 0001193125-26-492197〉、FLYW: 借入金の行なし〈0001193125-26-067540〉、TER: Short-term debt 200,000K〈流動〉のほかに長期の借入金なし〈0001193125-26-059002〉）。bs_lines が確かめられなかったのは近い名前の行（リース・短期債務）があるため。3つは `fact_overrides.json` に引用つきの `fill_missing` の 0 として入れた（TER の短期債務 200M は別項目）。
- 全銘柄の前後（`s7b_fin2` → `roic_new`、7b を当てた状態）: **ROIC・moat_score・moat_phase1_years・理論株価・判定・保有はすべて変化 0**（101銘柄）。変わるのは次の出力だけ（scope 2銘柄）: CPRT の純債務（normalized の古い最新の値 22.4M → 最新四半期の 2.7M）・TER の `ltdebt_estimated_zero`（推定ゼロ → 確認済み）。EPS Analyzer の ROIC の推移（直近5年・508セル）が変わるのは TER の 2023・2024（年次の債務が None で、確かめていない期は欠けになった。FLYW 2025 は 0 の確認で変化なし）。
- 5%超・判定・保有の変化は 0 のため、原本の確認は上の3銘柄（債務の有無）だけ。
- 仕上げ（2026-12-20）: TER の 2023・2024 も原本（10-K accn 0000950170-24-018701・0000950170-25-023784）の貸借対照表に長期の借入金の行が無いことを確かめ、引用つきの 0 を `fact_overrides.json` に足した。EPS Analyzer の TER の ROIC の推移は 2021〜2025 の5年とも欠けなし（2023・2024 の値は以前と同じ 2.2385・2.0702）。
