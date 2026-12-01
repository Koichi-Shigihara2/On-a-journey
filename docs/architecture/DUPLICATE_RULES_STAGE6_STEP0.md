# DUPLICATE-RULES-ZERO-EPIC-1 段6 の STEP 0（規則8 β・WACC・規則9 FCF の基準の選び方）と、段2・段4・段6 の実装の順の案

2026-12-02、読み取り・試算だけ（本番のコード・データは変えていない）。基準 kaihatsu `740ca1e790`。規則1・2・4 は `DUPLICATE_RULES_STAGE4_STEP0.md`。

## 0. 結論

| 規則 | 二重の実体 | 正にする案 | 全銘柄の試算 | 値は変わるか |
|---|---|---|---|---|
| 8 β・WACC | ①**セクター別デフォルトβの表が2つ**（`data_fetcher.py:110` と `calculator/wacc.py:35`。値が6セクターで違う）②βの上限・下限が2種類（`beta_fetcher.py` の書き込み時 0.3〜2.5／`data_fetcher._determine_beta` の yfinance 採用の範囲 0.1〜3.0）③`calculate_wacc` の中の「β≤0 または None なら表」の分岐 | 表は `wacc.py` の1つ。βの決め方（優先順位）は `data_fetcher._determine_beta` の1か所。範囲は定数にして両方が読む | **84銘柄すべてが `beta_config.json` の override を持つ**（β 0.3〜2.5。`_determine_beta` は優先順位1で必ず返る）ので、**どちらの表にも今は到達しない**。全 82 銘柄の理論株価・判定は変わらない（構成上 0 件） | 変わらない（到達しない経路の整理）。新規登録直後の銘柄だけ表に届く |
| 9 FCF の基準の選び方 | 検出式は関数名で拾っただけで、**実体の二重は1つだけ**: `reader.get_fcf_5yr_avg`（年次5年平均）と `data_fetcher` の `mean(fcf_list)`（採用した系列の平均）。`fcf_avg` は最初に前者で入れ、TTM 系列を採ると後者で**上書き**（80/82銘柄）。ほかは役目が違う（`_select_fcf_source`＝系列の選び、`determine_fcf_base`＝CV で基準の選び、`_calc_fcf_2yr_avg`＝2年平均）で、規則の写しではない | `fcf.py` の1か所に「基準の選び方」を寄せる（`determine_fcf_base` を移す案）か、`fcf_avg` を `mean(fcf_list)` の1本にする | 年次の経路（`annual_fallback`）になる 2銘柄（CRWV・RCAT）で `reader.get_fcf_5yr_avg` と `mean(fcf_list)` が**完全に一致**（CRWV −4,771,333,333・RCAT −16,477,214、系列3点）。TTM を採る 80銘柄は上書きで差が出ない | 変わらない |

→ **規則8・9 は「値が変わらない整理」**。計算方法の変更の手順には当たらない（sim の前後 0 で足りる）。ただし規則8 の「どの表を正にするか」は、表に届く新規銘柄の理論株価に効くので**決めてほしい**（案 A: `wacc.py` の表〈通信 1.15・資本財 1.05・エネルギー 1.10・素材 1.00・不動産 0.85・公益 0.60〉、案 B: `data_fetcher` の表〈通信 1.00・資本財 1.10・エネルギー 1.15・素材 1.10・不動産 0.90・公益 0.50〉。**案 A を推す**: 実際に WACC を作る `calculate_wacc` が使う表で、`core_calculator.py:216` の経路と同じ）。

## 1. 規則8 β・WACC の二重

- **表**: `data_fetcher.SECTOR_DEFAULT_BETA`（12行・`default` 1.00・通信 1.00・資本財 1.10・エネルギー 1.15・素材 1.10・不動産 0.90・公益 0.50）と `calculator/wacc.SECTOR_DEFAULT_BETA`（11行・通信 1.15・資本財 1.05・エネルギー 1.10・素材 1.00・不動産 0.85・公益 0.60）。技術・一般消費財・生活必需品・ヘルスケア・金融の5つは同じ値。
- **到達**: `core_calculator.py:216` は `calculate_wacc(beta=beta, sector=sector)` の `beta` を `data_fetcher.final_beta`（`_determine_beta` の戻り）で渡す。`final_beta` は override があれば必ず数値なので、`wacc.py` の表（β None・≤0 の分岐）は**今は届かない**。`_determine_beta` の表（優先順位3・4）は override も yfinance も無いときだけ。`beta_config.json` は監視 84 銘柄すべてに override があり、β は 0.3〜2.5（上限の 2.5 に張り付く銘柄が ALAB・APP・ASTS・IONQ・JOBY・SITM・SOUN ほか、下限 0.3 に張り付く銘柄が HQY ほか。計9銘柄が 0.3 か 2.5）。
- **範囲**: 書き込み側 `beta_fetcher.BETA_FLOOR=0.3`・`BETA_CAP=2.5`（`calc_capped_beta`）と、読む側の yfinance の採用の範囲 0.1〜3.0。override には読む側の範囲チェックが無い（`_determine_beta` の docstring にも記録あり）。WACC は 6〜25% に丸める（`wacc.py`）。
- **一本化の形**: ①`wacc.py` に `BETA_LIMITS`（0.3・2.5）と表を置き、`data_fetcher`・`beta_fetcher` が読む ②`_determine_beta` の優先順位を `wacc.py::resolve_beta(override, yf_beta, sector)` に移す（テストは既存の `test_*beta*` を移す）。
- **行数の見込み**: −25〜−40行（表 14行・範囲の定数・分岐の重複）、+15〜+20行（`resolve_beta`）。純減 −10〜−20行。

## 2. 規則9 FCF の基準の選び方

- 実体の写し: `reader.py::get_fcf_5yr_avg`（12行）。`data_fetcher.py:628` で呼び、`fcf_avg` に入れる → TTM 系列を採ると `:682` の `mean(fcf_list)` で上書き。年次の経路（`annual_fallback`。2銘柄）だけ最初の値のまま。2銘柄とも `get_fcf_list_with_dates` の平均と一致。
- ほかの検出（`_select_fcf_source`・`_select_fcf_dates`・`determine_fcf_base`・`_calc_fcf_2yr_avg`）は、系列の選び → 基準の選び → 2年平均の直列で、**二重ではなく段**。検出式の名前の当たりを「実体の写し」だけに直す（`fcf_5yr_avg` を含む `get_*` の1つ）ことで、規則9 の数を検出式でも 0 にできる。
- **一本化の形**: `fcf_avg = mean(fcf_list)`（採用した系列の平均）を `fcf.py` の1関数にして `data_fetcher` が1回だけ呼ぶ。`reader.get_fcf_5yr_avg` はテスト・`__init__` の例だけが使うので削除（`tests` の呼び出しを替える）。`determine_fcf_base`（`adjustments.py`）は `fcf.py` に移す案もあるが、移すだけで規則は変わらない（任意）。
- **行数の見込み**: −15〜−20行（`get_fcf_5yr_avg` 12行＋ `data_fetcher` の最初の取得のログ・代入 3〜5行）、+8行。純減 −7〜−12行。

## 3. 段2・段4・段6 の実装の順の案（12-07 の手順56 の後）

前提: 手順56（12-07 06:30 JST）が合格してから。1つずつ push→定時を1回見る。

1. **段2（古い経路の削除）＋「値が変わらない付け替え」を1つの束で**（Python −400〜−700行の目安に、下の −60〜−120行が加わる）。含める: 規則2 の写し→`select_latest_filed`（0件）／規則9 の `get_fcf_5yr_avg`（0件）／規則8 の表の一本化（案 A、0件）・範囲の定数化／`normalizer.py` のコピー2か所とその読み手。**確かめ方**: `tools/sim/sim.py chain` の前後で理論株価・判定・funda・stage・乖離率が82銘柄で 0（今回の段2a と同じ手順）。method_change は登録しない。
2. **段4a: EPS ANALYZER を Layer3 に寄せる（段A）**（規則1・4 の EPS 側。**計算方法の変更の手順**）。AVAV の Q3・Q4 など `quarterly.json`・`ttm.json` の値が変わる。scope は `method_change_scope.py`。TANUKI の理論株価に届くのは `core_calculator.py:1039`（一過性費用の判定が `quarterly.json` を読む）経由だけなので、sim に hook を入れて IV・判定の変化を数える。調整項目（段B）は別に。
3. **段3（年次）の後**: parser の残りの Q4 の検査（規則1 の parser 側）・規則5（会計年度）。
4. **規則4 の HypeCore `rolling(4)`**: 利得が小さいので、検出式の対象から外す案で十分（任意）。

検出式の二重（今 5）の見通し: 段2 の束で 提出日・β・WACC・FCF の3つが消え（−3 → **2**: Q4の逆算・TTM）、段4a（EPS を Layer3 へ）で EPS 側の2行が消えるが、検出式は SEC 層の parser の Q4 の検査（段3 の後）と HypeCore の `rolling(4)`（検出の対象を `calc_ttm_series` の名前だけにする直しが要る）も拾うので、**0 になるのは段3 の後と検出式の直しの後**。
