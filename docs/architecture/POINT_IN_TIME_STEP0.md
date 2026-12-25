# POINT-IN-TIME-HISTORY-INTEGRITY-1 STEP 0（2026-11-12、読み取りと手元の試算のみ）

コードのcommit・push・公開は無し。道具はscratchpadの`pit/`（`d1.py`日足の突き合わせ・`d2.py`Yahooの分割履歴・`d3.py`株数の跳び・`d5.py`Q4のfirst_filed・`sim.py`試算）。Yahooの値は`yfinance`（auto_adjust=False）で2026-11-12に取った。

## 結論

| 件 | 結論 | 公開の値への影響 |
|---|---|---|
| (1) 日足の分割の調整 | 日足とYahooの食い違いは**2銘柄だけ**（APH・CTVA。どちらも`split_history.yaml`に無く、TANUKIの登録銘柄でもない）。`_daily_rejected_overwrites.json`は1件（KVUEの出来高、分割とは無関係） | 理論株価・判定は動かない。Market Pulseの移動平均のブレッドスだけに効く |
| (2) HON | 株数の0.5は正しい（Layer3の株数が2026Q1→Q2で0.499倍）。食い違いは「Yahooの株価の調整は併合×分社の純0.9535」と「`split_history`は株数の比0.5だけ」という**種類の混在**。倍率の履歴は分割前の月を台帳が判定不能にしている | 今の公開の値は変わらない |
| (3) Q4のfirst_filed | 逆算Q4 5,340件のうち**197件・34銘柄**で、Q4の`first_filed`が年次の`first_filed`より後。全件`q4_basis=latest`の印つき。原因は「Q1〜Q3のどれかの単独の値が、年次の10-Kの後の書類で初めて出る」こと。**案Bの試算で倍率・定義v2・収益の段階は1つも動かない** | なし |

## (1) 日足の分割の調整

- 全597ファイル・853,300行を、Yahooの終値（2020-12-28〜）と比較。閾値2%
- 食い違い: **APH**（1,423行、比2.0。2026-09-03の2:1分割）・**CTVA**（1,442行、比6.665。2026-10-01の分社。日足が10-14で止まっている→FINDINGS）
- 日足の中の跳び（前日比＞1.45か＜0.69）は43銘柄に出るが、ほとんどは実際の値動き（ASTS・SOUN・KULR等）。分割はAPH 2026-09-03（0.5127）とCTVA 2026-10-01（0.1619）。NFLX 10:1・CRWD・CVNA・DD・BKNG等ほかの分割は食い違い0＝調整済み
- なぜ`_daily_rejected_overwrites.json`に出ないか: 毎日の取得は直近（90日まで）の行しか取り直さないので、古い行は分割の後も取り直されず、拒否の記録にならない。全期間の突き合わせでしか見つからない
- `_daily_rejected_overwrites.json`の分類: 1件 = KVUE 2026-10-30の出来高（66,595,400→66,377,525、Yahooの事後の改定）。分割の調整は0件
- Yahooの分割履歴（2020年以降、597銘柄）: 登録済みで比が一致18、**HONだけ比が違う**（Yahoo 0.9535・split_history 0.5）、**未登録99件**（`d2.json`）。比が整数・半整数でないもの（BDX・DD・FTV・GE・MMM・SCCO・AVB・CMCSA・FDX・SPGI・DELL・CTVA等）は分社・特別配当の調整で、株数ではなく株価の調整
- 影響: `sector_master.registered_tickers`（98銘柄）にAPH・CTVAは無く、倍率・TANUKI・HypeCoreの入力に入らない。効くのはMarket Pulseのブレッドス（`breadth_calculator`、日足の移動平均）。APHは200日線が生で131.0・調整後75.5（終値79.3）、CTVAは50日線が生67.4・調整後12.4（終値13.4）で、どちらも「線の下」に誤って数えられる
- 案: 日足の調整を`split_history`に依らず**Yahooとの比**で決める処理を足す（HONの比が違う問題を避ける）。全銘柄の過去の行をYahooの終値と比べ、比が一定（2%超の行が全期間の8割以上で、比が一つに揃う）なら、`fetcher.correct_daily_rows(reason="split_adjust", note="ratio=…")`で境の日より前の行を割り戻す。書き手は`correct_daily_rows`だけ（`write_daily_rows`が唯一の書き手の決まりを守る）。1回の走査は597銘柄の`yf.download`で手元で数分（週1回のMarket Data Weeklyか、分割の検知〈CHECK-54〉の後）

## (2) HONの併合と分社

| 見るもの | 事実 |
|---|---|
| 日足 | 2026-06-26の終値は今のYahooで243.53、その時点の記録（history.json）は228.57 → 比1.0655。併合後2026-06-29は227.80。Yahooの分割履歴の比は0.9535（併合×分社の純の値）。生の株価は併合の前後でほぼ連続 |
| 株数 | Layer3の希薄化株数 2026Q1→Q2 が0.499倍（319.2M）。split_historyの0.5と一致。株数は正しい |
| 倍率の履歴 | 2021-01〜2026-05は`split_price_mismatch`で判定不能（`config/split_price_ledger.json`のmismatch 1件がHON）。2026-06以降は計算されている |
| 基準が混ざる所 | 2026-07〜09は株価・株数が併合後（時価総額67〜77B）、TTMの収益・純利益は分社の前の連結のまま（売上39.0B・純利益8.2B、PER 8.2〜9.4）。2026-10は10-Qの組み替えの後（売上33.6B・純利益7.05B）。`basis_mix`は`mixed=true`・`recast_filed=2026-10-22`で検知済み |

- 結論: `split_history.yaml`は「株数の比」と「株価の調整の比」を1つの`ratio`に入れているため、分社つきの併合で食い違う。HONは株数0.5が正しく、**株価の調整の比は別（0.9535）**。台帳は株価の側で分割前の月を判定不能にしているので、今の公開の値は正しい
- 案: `split_history.yaml`に`kind`（`split`・`reverse_split`・`spin_off`・`reverse_split_with_spin_off`）と`price_factor`（株価の系列に掛ける比。省略時は1/ratio）を足す。株数は`ratio`、株価の期待値は`price_factor`。HONは`kind: reverse_split_with_spin_off, ratio: 0.5, price_factor: 0.9535`。**この変更だけでは倍率の値は変わらない**（台帳がmismatch→okになり分割前の月が計算できるようになるが、その月の財務は分社の前の連結で基準が違うまま）。分割前の月を出すには「分社の前の連結」と「継続事業」の基準を分ける別の設計が要る（この件の範囲外）
- 同じ型の探索（Yahooの分割履歴 × split_history × Layer3の株数の跳び）:
  - 登録済みの分割で比が食い違う: HONのみ
  - 未登録でYahooが非整数の調整を持つ分社・特別配当の型: DD（2025-11-03 2.39・2026-06-24 0.3333）、BDX（2022-04・2026-02）、GE（2021-08 1:8逆分割・2023・2024）、FTV、MMM、AVB、CMCSA、FDX、SPGI、DELL、CTVA等。ただし日足がYahooと食い違うのは**CTVAだけ**（ほかは調整済み）
  - Layer3の株数が登録なしの分割で跳ぶ銘柄: 登録済み以外では、分割に対応する跳びは見つからなかった（跳びはIPO直後と登録済みの分割に限る）
  - 株数の単位が壊れて見える期（CIX 2026Q3・LOAR 2024Q2・FCX 2010・KO 2018Q1）は分割とは別→FINDINGS

## (3) Q4のfirst_filedが後の書類の日付になる件

- 数: 逆算Q4（`is_implied`）5,340件のうち、年次の`first_filed`が無い93件を除き、Q4の`first_filed`＞年次の`first_filed`が**197件（34銘柄）**。全件`q4_basis=latest`。期末の年: 2020 31・2021 101・2022 39・2023 13・2024 11・2025 2
- 銘柄: IPO・SPAC直後が大半（FROG・FRSH・GTLB・PLTR・QBTS各11、CART・FLYW・S 各10、BROS 9、RDW・RKLB・SPIR・ZETA・TASK 各8…）。IPO後でないものは1〜4件（HON RD 2022Q4、KO・PM・TDY・CIX・GOOGL・VRT・KULR・ONDS・ESTC・AVAV・CELH・SOFI）
- 原因: `implied_q4_value()`は、Q1〜Q3の値が年次の`first_filed`までに無いとき`q4_basis=latest`（最新どうしの差）に落ち、`first_filed`は`combine_first`で部品の`first_filed`の**最大**になる。IPO年は前年のQ1〜Q3が上場後の最初の10-Qの比較欄で初めて出る。IPO後でない例（KOのD&A 2024Q4 → 2025-10-23＝翌年Q3の10-Q）も、前年同期の単独の値が翌年の10-Qの比較欄にしか出ないため。「10-Qが無いQ4」ではなく「Q1〜Q3の単独の値が年次の後の書類にしか無い」
- 「正しい時点」: Q4の値が実際に組めた最初の日＝部品の`first_filed`の最大（今の定義）。年次の10-Kの日にするとQ4をその日から使えるが、組むのに後の書類の値を使うので先読みになる
- 案: **A**＝今のまま（`first_filed`は部品の最大、`q4_basis=latest`の印を読み手が見られる）。**B**＝年次の`first_filed`に揃える（先読み、試算用）。**C**＝年次の10-Kの前の10-Qの累計（YTD）の差から単独のQを作る（別の設計）。推奨はA
- 効く読み手: `common/multiples.py`・`common/profitability.py`（→`stage_v2.py`）・`src/tail/quarterly_review_generator.py`の3つ（grep）。`tanuki_valuation/pipeline.py`の`first_val`は組み替えの注記の表示だけで、理論株価・判定に効かない。TTM・normalizedは`val`
- 案Bの試算（`sim.py`、`build_ticker_store`の1,038エントリ〈全項目〉の`first_filed`を年次に揃えた）: 倍率の履歴（98銘柄×70か月）・定義v2の並行計算・収益の段階（98銘柄）とも**差0**。影響する月は、IPO直後（株数・株価・TTMが元々判定不能）と、4四半期のTTMの窓に入らない項目（SBC・D&A・RD等）だけ

## 読み手

| 読むもの | 読み手 |
|---|---|
| `daily/` | `common/multiples.py`・`stage_v2.py`・`rotce.py`・`tanuki_valuation/`の`pipeline.py`・`data_fetcher.py`・`score_verifier.py`・`beta_fetcher.py`・`hypecore/hypecore.py`・`stonks_silo/valuation_fetcher.py`・`adjusted_eps_analyzer/extract_key_facts.py`・Market Pulse（`breadth_calculator`・`sector_rotation`・`stage_conclusions`）・画面（tanuki_valuation・tanuki_scoreのindex.html） |
| `split_history.yaml` | `common/sec_data/split_adjust.py`・`multiples.py`・`rotce.py`・`report_consistency_check.py`・`adjusted_eps_analyzer/ai_analyzer.py`・`adjusted_eps_analyzer/pipeline.py`・`tanuki_valuation/pipeline.py` |
| `first_filed`・`first_val` | `multiples.py`・`profitability.py`・`quarterly_review_generator.py`（TAIL）・`stage_v2.py`（`multiples.py`の出力経由）・`tanuki_valuation/pipeline.py`（表示のみ） |

## 試算の範囲

- 基準（今のコード）と案B（Q4のfirst_filedを年次に揃える）で、`multiples.build`・`stage_v2.build`・`profitability.build`を全98銘柄で回した（出力はscratchpadだけ。Grok・SEC・Discordは呼ばない）。差は0
- 日足の案（APH・CTVAの割り戻し）は、この2銘柄が登録銘柄でないため、倍率・定義v2・収益の段階・HypeCore・TANUKIの入力に入らない（コードの確認）。**TANUKI→HypeCore→TANUKIの連鎖は回していない**（入力が変わらないため）。HONの`kind`・`price_factor`は値を変えない設計なので、これも連鎖は回していない
- 注: 基準の出力は公開の`docs/common/multiples/`と64銘柄で違う。今日の日付・株価で作り直したための差で、案とは無関係（案Bと基準は同じ条件で比べた）

## PARSER-LAYER3 段1・CONTINUITYとの重なり（どちらも未公開）

| 変更したい所 | PARSER-LAYER3 段1（revert済み: `0544696ddc`・`1ebce36a25`） | CONTINUITY（ブランチ`tanuki-calc-continuity-1`） |
|---|---|---|
| (1) 日足の割り戻し（新しい処理） | 重ならない | 重ならない |
| (2) `split_history`の`kind`・`price_factor` | 重ならない | `tanuki_valuation/pipeline.py`を触るが別の箇所（逓減モデル）。`split_adjust.py`はどちらも触らない |
| (3) 案Aの注記 | `layer3_builder.py`（同じ`first_filed`の周辺）を触る | `q4_implied.py`を触る（`q4_inputs`が`implied_q4_value`の分岐を複製しているので、Q4の`first_filed`の規則を変えるなら同期が要る） |

- 公開の順の案: ①(1)の日足は独立、いつでも（Market Pulseの表示が直る。理論株価・判定は動かない） ②PARSER-LAYER3 段1とCONTINUITYの公開を先に ③(2)・(3)は②の後。(3)は案Aならコード変更なし（読み手の注記だけ） ④(2)の`kind`は、定義v2の切り替え（MULTIPLES-ADOPT-1・STAGE-V2-ROLLOUT-1）の前に入れる

## 決定（2026-11-12、チャット側）と実装

- (a) **週1回**: `common/market_data/split_reconcile.py --apply` をMarket Data Weeklyの段に足した（属性・アナリストの取得の後、倍率の作り直しの前）。UPDATE_SCHEDULE.mdに反映
- (b) **台帳だけ**: `config/split_price_ledger.json` のHONの行に `price_factor: 0.9535` と理由を記録。`split_history.yaml` は変えない。台帳は機械で作り直すため、`multiples.carry_annotations` が前の台帳の同じ（銘柄・分割の日）の行の `price_factor`・`price_factor_reason` を引き継ぐ。mismatchの扱いは今のまま（分割前の月は判定不能）
- (c) **案A**: Q4の `first_filed` は部品の最大のまま・コード変更なし。`q4_basis=latest` の印が読み手に見える

### (1) の実装の結果（手元の全銘柄）
- 走査580銘柄（指数・先物・為替を除く）、当たりは **APH（比2、境2026-09-03、1,423/1,472行）とCTVA（比6.665、境2026-10-01、1,442/1,452行）の2銘柄だけ**。出来高は、APH・CTVAとも保存した出来高が調整前で、Yahooの出来高は比を掛けた値なので、出来高にも比を掛ける
- CTVAの日足が10-14で止まっている件: 割り戻しとは関係しない。CTVAは分社の後に S&P 500 の控え（`_sp500_constituents_cache.json`）から外れ、毎日の取得の対象でなくなったため。Yahooは11-11まで返す。割り戻しの走査は `daily/` にあるファイル全部を見るので、CTVAも対象になる。直さない（FINDINGSの行に原因を追記）

## 決めてほしいこと（STEP 0の時点。上の決定で解決済み）

- (a) (1)の処理を週1回のMarket Data Weeklyに入れるか、分割の検知（CHECK-54）の後に呼ぶか
- (b) (2)でHONの株価の調整の比を`split_history`に持たせるか、台帳だけに持つか
- (c) (3)は案A（コード変更なし）でよいか

## (4) 倍率の履歴の株数をas-ofにする（2026-11-24、実装はブランチ`pit-4`。**2026-11-25 公開済み**）

**実装（ブランチ`pit-4`、origin に控え。kaihatsu には入れていない）**
- `split_adjust.shares_by_end(store, ends, splits, as_of=None)`: `as_of`を渡すと、その日までに申告された値だけで作る。同じ期末の値が後の申告で置き換わっていたら、`filed ≤ as_of`なら最新の`val`、そうでなく`first_filed ≤ as_of`なら`first_val`、どちらも後ならその期末は含めない。`as_of=None`（既定）は今までと同じ（現在の行・ROTCEは変わらない）
- 分割の換算（as-ofのときだけ）: 値が申告された日と期末が分割の日より前なら、登録の比（`split_history`）で今の基準へ換算する。後の申告の値は換算済みとみなす（最新の値の経路は、データの形で見分ける`adjust_share_points`のまま）。外れ値の中央値は全期末の最新の値で決める（早い月で少ない点に引かれないため）
- `multiples.compute`: 過去の月末の行は月ごとに`as_of=その月末`、`current`の行は`as_of=None`。使える日（`first_filed`）と値の時点がそろう
- 制約: Layer3は申告の履歴（`_asof`）を読み手に渡さないので、途中の申告（最初と最新の間）の値は使えず、最初の値か最新の値のどちらか

**呼び手（全部）**
| 呼び手 | 影響 |
|---|---|
| `common/multiples.py::compute`（倍率の履歴） | 変える（過去の月だけ。`current`は同じ） |
| `common/sec_data/rotce.py:441`（ROTCE） | 変えない（`as_of`無しの呼び出し） |
| `common/shares_base.py`（TANUKI-SHARESの`base_shares`） | 変えない（`multiples`の`current`の行の株数を受け取るだけ。`shares_by_end`は呼ばない） |
| DILUTIONの`share_count_change`（`pipeline.py`） | 変えない（別の経路の四半期の株数の系列。`shares_by_end`は呼ばない） |
→ 変える必要がある呼び手は無し。今の値（`current`の行）は変えない（全84銘柄で前後一致、`current`が変わった銘柄 0）

**試算（全84銘柄・同じ日の同じデータで前後。`multiples.py --all`・`stage_v2.py --all`・`tools/sim chain`）**
- テスト: `tests/test_shares_as_of.py`（作りのデータ）。後の10-Qの丸めた前年比較で、過去の月の株数が変わらない（CRWV・ONDS型）／その月末にまだ申告されていない期末は使わない／分割の前の申告だけ換算する／`current`は最新のまま
- 倍率の履歴: 月の行が変わる銘柄 35（直近の2025-11〜2026-02に当たるのは下の6銘柄だけ。ほかは2021〜2025年前半）
- **直近12か月（2025-11以降）の月が動く銘柄と理由**: BKNG 8.14億→8.1395億（−0.006%）・CRWV 4.98億→4.97886億（−0.023%）・KLAC・MSCI（−0.03%）・NOW・RCAT（0.0002%）。どれも、後の10-Q（2026-11）が2025-09-30の前年比較を丸めた値に置き換えたのを、当時の申告（丸める前）に戻したもの。最大でも0.03%で、倍率・時価総額への影響は同じ桁
- 古い月が大きく動く銘柄（FROG・JOBY・RKLB・FLYW・IONQ・SOUN・NVDAほか）の理由は2つ。(a) **先読みの除去**: 年次の加重平均（IPO・SPACの年は年間の平均で期末の株数の半分程度）は、その年の10-Kが出る前の月には使えないのに、今までは`first_filed`が別の候補（期末の発行済株数）で決まるため先に使っていた。as-ofでは当時申告済みの期末の発行済株数（FROG 2021-02: 4,649万→9,211万）。(b) **分割の換算の改善**: NVDA 2021-01〜（登録の分割 2021-07の4倍・2024-06の10倍）で、今までは2,520M×4＝10.08B（4:1の換算済みの値にさらに4倍、10:1が漏れ）、as-ofは630M×40＝25.2B（今の基準）
- 判定不能の月: `no_shares`が189→197（先読みで使えていた月が、当時はまだ株数が無い。SOUN 2022-04ほか）
- 定義v2（`stage_v2`の並行計算）: stageのラベルが変わる月は37件（すべて2025-11より前）、**直近12か月は0件・最新の月は全銘柄で同じ**
- 理論株価・判定・stage（`tools/sim chain`、TANUKI→HypeCore→TANUKI）: 理論株価の変化 0・判定の変化 0・保有9銘柄 0・HypeCore stage 0（TANUKI・HypeCoreは倍率の履歴を読まない）

**公開の手順（着手は公開の列〈MULTIPLES・SHARES〉の後。許可が出てから）**
1. `pit-4`を kaihatsu に取り込む（`merge --no-ff`）。`config/method_change.json`は不要（理論株価・判定・stageは動かないため、🛠の通知に出す変化が無い）
2. 倍率の履歴と定義v2の並行計算を作り直す: `python common/multiples.py --all` → `python common/stage_v2.py --all`（Market Data Weeklyの段と同じ呼び出し。日足・株価は今日のものになるので、前後の比較は同じ日の同じデータでする）。作り直しのcommitは同じ公開に入れる
3. ゲート（pytest・rcc NG 0・audit）→ push。確認: `docs/common/multiples/{T}.json`の`current`の行が前と同じ・直近12か月の株数の変化が上の6銘柄の0.03%以内・stageのラベルが直近12か月で変わらない
4. 次回の確認手順（Market Data Weeklyの2回目で倍率の履歴が同じであること）を足す

**公開の結果（2026-11-25）**: `pit-4`を最新のkaihatsu（`900e7d9859`）に rebase して試算を回し直し、昨日と同じ（`current`の差0・直近12か月で動くのは6銘柄・最大0.03%・stageのラベル変化37件はすべて2025-11より前・直近12か月0）。ゲート: pytest 3034通過（`test_common_path_guard`のruffの1件を除く）・rcc NG 0・audit 0。kaihatsuへ`182a82a42d`で統合・データ（`multiples.py --all`・`stage_v2.py --all`）`5cde1fe3f3`。method_changeは登録しない。確認は`CLAUDE_CODE_START.md`手順43

---

# 追補 STEP 0（2026-12-25）: HON の分社の後の基準の混在と、「その時点で知り得た値」の規則

読み取りと手元の試算だけ。本番のデータ・設定・コードは変えていない（試算は別の worktree と `tools/sim/sim.py`〈出力は scratchpad の `sims6/`〉。GE の companyfacts も worktree にだけ置いた）。commit・push は無し。

## 1. 本件の今の中身

- `[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]` は **2026-12-10 に完了**（BACKLOG_DONE.md。アクティブには無い）。済み: (1) 日足の割り戻し（`split_reconcile.py`）・(2) HON の `price_factor 0.9535`（台帳）・(3) Q4 の `first_filed` は案A（コード変更なし）・(4) 倍率の履歴の株数を as-of に（`shares_by_end(as_of)`、12-10 に合格）。
- **残っているのは、この件の完了条件に入っていなかったもの**: BACKLOG.md の「データを直して残す: HON（分社。`[[POINT-IN-TIME-HISTORY-INTEGRITY-1]]` と一緒に）」。上の (2) の結論が「分割前の月を出すには、分社の前の連結と継続事業の基準を分ける別の設計が要る（この件の範囲外）」だった。今回がその設計。
- 規則の今の姿:

| 値 | 規則 | 読み手 |
|---|---|---|
| `val` | 最新の申告（`filed`）の値。比較欄の組み替えを取り込む | TTM（`ttm_calculator`）・normalized・TANUKI・四半期のレコード |
| `first_val`・`first_filed` | 最初の申告の値と日付（候補タグ全体で `first_filed` は最小。派生は部品の最大）。年次のレコードは `first_val`、ただし最新の 10-K〈`basis_accn`〉が持つ年だけ `val` | 倍率の履歴・収益の段階（→ `stage_v2`）・TAIL のレビュー・年次のレコード（`layer3_files._val_for`） |
| `_asof`（申告ごとの履歴） | Layer3 の中だけ。読み手に渡す前に消す（`strip_asof`）。使うのは Q4 の逆算（`value_asof`）だけ | `q4_implied` |
| `basis_mix`・`basis_accn` | `basis_mix`: `first_val` と `val` の差が20%以上＋前年同期のきっかけ → 組み替えの日 → 直近4四半期に前後が両方あれば混在。`basis_accn`: 年次で `val` を使う年の印 | TANUKI（DCF 信頼性 LOW→WATCH、funda の3部品を外す）・HypeCore・rcc CHECK-66 |

## 2. 「その時点で知り得た値」との違い

定義: 期 p と時点 d について、**申告日が d 以前の申告のうち最新の値**（`value_asof`）。今の読み手に渡るのは両端（`first_val`＝最初、`val`＝最新）だけで、途中の申告は渡らない。違いは3つ。

1. **途中の改定が落ちる**。実測（全110銘柄の売上・営業利益・CapEx の四半期 6,919 件）: `first_val` と `val` の差が 1%以上 142 件・**5%以上 101 件（24銘柄。HON 12・DELL 10・NVT 9・APLD 8・WDC 8・JNJ 7・RCAT 6）・20%以上 55 件**。大半は1回だけの組み替えで、両端で足りる（HON も Q1'25 の売上は 9,822→8,925 の1回）。途中が要る銘柄は今は見つかっていない（Layer3 に履歴は残るが、数える道具は無い）。
2. **`first_val` の履歴は旧ベースで一貫するが、組み替えの境をまたぐ月がある**。GE: 2024Q1 の最初の値 16,053（Vernova 込み）→ 2024Q2 は 9,094（分離後）で、2024-08 時点の TTM は旧と新が混ざる。
3. **「知り得た値」を厳密にしても混在は消えない**。混在の原因は時点でなく**基準の世代**（組み替えの前の申告か後の申告か）。HON は 2026-12-31 時点でも、各期の「d 以前の最新」は Q3'25 だけ新（4,929）で、Q4'25〜Q2'26 は旧のまま。時点の規則と、世代の規則は別の軸。

## 3. HON: 何が混ざっているか（事実）

| 期 | 売上（百万ドル） | 申告 | ベース |
|---|---|---|---|
| 2025Q3 | 10,408 → **4,929** | 2025-10-23 → 2026-10-22（10-Q が前年同期を組み替え） | 旧→新 |
| 2025Q4 | 9,758 | 2026-02-17（10-K） | 旧（Aerospace 込み） |
| 2026Q1・Q2 | 9,143・9,719 | 2026-04-23・07-23 | 旧 |
| 2026Q3 | 4,994 | 2026-10-22 | 新 |

- 売上の TTM 33.6B ＝ 旧3つ＋新1つ。新ベースなら約 20B 台（9M'26 の新ベース累計 15,004）。
- **FCF が混ざる理由は2つ**:
  1. 売上・営業利益・CapEx は組み替えが前年同期だけに届き、Q4'25・Q1'26・Q2'26 は旧のまま（`basis_mix` が検知している分）。
  2. **キャッシュフローは Layer3 が総額（継続＋非継続）のタグ `NetCashProvidedByUsedInOperatingActivities` を採る**（Q3'26 の 117M ＝ 9M 743 − 6M 626。総額どうしの差）。継続事業だけの営業 CF は別のタグ `…ContinuingOperations`（9M'26 932・9M'25 2,610〈総額 5,204〉）。**CapEx は継続事業に組み替わる**（9M'25 375、Q3'25 の 150 は `SegmentExpenditureAdditionToLongLivedAssets`）。同じ期の中で、OCF は総額・CapEx は継続事業になり、FCF（OCF−CapEx）が混ざる。`basis_mix` の項目に OCF は入っていない。
- TTM の FCF 1,274M（OCF 1,947 − CapEx 673）。前年同点は 6,526M。
- **新ベースの4四半期は今の申告からは作れない**: 10-Q の CF は累計（YTD）でしか出ず、新ベースの 9M'26（OCF 932・CapEx 369）は旧ベースの 6M'26（626・538）と基準が違うので、Q3 の単独値を差で作れない（`layer3_builder` は「YTD basis break」で欠けにしている。売上 9M 15,004 vs 6M 18,862 など）。2025年の通期の新ベースは申告に無い（companyfacts は 10-K・10-Q・DEF 14A だけ。組み替えの 8-K は無い）。**新ベースの通期が出るのは FY2026 の 10-K（2027-02 頃）**。
- 今の公開: 理論株価 25.21（株価 234.48）、判定 WATCH（`rounded_by_policy: B`、DCF 信頼性 LOW）。

## 4. 同じ型か（HON 以外・GE）

組み替えのきっかけが立つ銘柄を全110銘柄で機械で数えた（`basis_mix` の①②。差20%以上＋前年同期の申告）: **HON・APLD・APP・HWM・RCAT・WDC の6銘柄だけ**。今 `mixed=true` なのは HON だけ（ほかは4四半期たって外れている）。

| 銘柄 | 組み替えの日 | 型 | 混在した TTM の期末（今のデータ） |
|---|---|---|---|
| HON | 2026-10-22 | 分社（Aerospace）。直近は **今も混在** | 2025-09-30〜2026-09-30 の5点 |
| WDC | 2025-08-14（トリガー 2026-01-30） | 分社（Sandisk） | 7点（2023-06〜2024-12） |
| APP | 2025-08-06（トリガー 2026-05-06） | 事業の売却 | 8点 |
| APLD | 2025-10-09 | 報告セグメントの組み替え | 4点 |
| RCAT | 2023-09-19 | 事業の組み替え | 3点 |
| HWM | 2021-02-16 | 分社（Arconic） | 0点 |

- **GE（登録の一覧に「分社後の期間の扱いを先に決める」）は同じ型**。未登録なので companyfacts を取って別 worktree で `basis_mix` の道具を当てた: トリガー 2025-02-03（FY2024 の 10-K が 2023Q4 の売上を −51.3% に組み替え。Vernova の分離）、混在の期末 2023-03〜2024-06 の6点。HON と**時間の並びが違う**: GE は当期から新ベース（2024Q2〜）で、過去の組み替えが後から届く。HON は当期が新で、直近3四半期が旧のまま残る。どちらも「申告の世代で数える」規則 R で扱える。GE の登録のときは、規則 R を先に入れておくと「分社後の期間」の決め事が要らなくなる。

## 5. 案（2つ）

### 案A: 世代の規則 R（推奨）。新ベースの4四半期がそろうまで出さない

規則 R（組み替えの世代で系列を組む。分社・事業の売却・セグメントの組み替えに共通）:
1. 組み替えの日 R・対象の項目は、今の `basis_mix.detect` の判定（①〜③）をそのまま使う（新しいコードは世代の判定だけ）。
2. 世代: 申告日 ≥ R の申告が報告する値 ＝ 新、< R ＝ 旧。
3. TTM と as-of の履歴の各月は、4四半期（年次なら1年）が**同じ世代**のときだけ値を出す。混在する点は、組み替えの項目（売上・営業利益・CapEx）と、それに依存する FCF を**欠け**にして印 `basis_recast_pending`（今の `basis_mixed` を値の欠けまで広げる）。
4. 新ベースの値は、申告の当期欄・比較欄、または**同じ申告の中の累計の差**で作れる四半期だけ。旧ベースを比率で換算して混ぜない。
5. 回復は自動: 4四半期が新世代になった点、または新ベースの通期の 10-K が出た年（HON は FY2026 の 10-K＝2027-02。TTM が通期と一致する 2026-12-31）。
6. **営業 CF の総額・継続の取り違えも規則に入れる**: 組み替えの申告が `…ContinuingOperations` を持つとき、CF は継続事業のタグで統一する（HON では OCF も世代の判定の項目に足す）。
7. **読み手の動き**: 最新の点が `basis_recast_pending` のとき、TANUKI は**理論株価を出さない**（「参考値なし」。判定は WATCH 固定＝今の結果と同じ）。**TTM の点を欠けにするだけでは足りない**（下の試算）。

効く範囲: 今の公開は **HON だけ**（1銘柄）。履歴は、上の表の銘柄の倍率・収益の段階・定義v2 の月が欠けになる（WDC 7・APP 8・APLD 4・RCAT 3・HON 5〈＋旧い組み替えのもの〉点。as-of の数え方では前後する）。保有銘柄は0（HON は保有でない）。

### 案B: 新ベースの累計から作る（年換算・比率で換算）

組み替えの申告の新ベースの累計（9M'26）を 12/9 倍して TTM の代わりにする（印 `basis_annualized`）。理論株価は参考値（LOW）として出す。

- 長所: 数字が途切れない。短所: 累計は季節性・一過性（分社の費用・税）を含み、年換算で TTM の代わりにならない。
- 旧ベースの四半期に、重なった期（HON の 2025Q3: 売上 4,929/10,408＝0.47・営業利益 0.36・CapEx 0.40）の比を掛ける換算も同じ桁（手計算で FCF 約 0.72B）で、1期の比に依るので脆い。

## 6. 試算（本番の入口 `tools/sim/sim.py chain`、別 worktree、全110銘柄、同じ commit〈6dcb19e1b0〉・同じデータ）

| 試算 | HON の理論株価 | HON の判定 | HON 以外 |
|---|---|---|---|
| 基準（今の公開と同じ） | 25.21 | WATCH（LOW・混在） | — |
| **案B**（`HON_ttm_series.json` の最新点を 9M'26 新ベースの 4/3 に: 売上 20.0B・営業利益 3.99B・OCF 1.24B・CapEx 0.49B → FCF 0.75B、混在の印を外す） | **0.84（−96.7%）** | WATCH→WATCH | 理論株価の変化 0・判定の変化 0（保有 11銘柄も0） |
| **案A の途中**（混在した最新の点を**欠けにするだけ**。TTM は毎年同じ月の点だけなので 1年前の旧ベースの点〈2025-09-30。FCF 5yr平均 4.98B〉に戻る） | **189.26（+650.6%）** | **WATCH→HOLD**（DCF 信頼性 NORMAL） | 変化 0・判定 0 |

- 読み方: **案B は IV が株価の 0.4%** で、新ベースの 9 か月の営業 CF（932M。分社の費用・税を含む）が TTM の代わりにならないことを示す。**欠けにするだけだと、1年前の分社前の連結の FCF で評価し、信頼性 NORMAL・判定 HOLD という偽の安全が出る**（案A は IV を出さない動きまで入れて初めて成り立つ。理論株価を出さない動き自体は、`_basis_mixed` の枝を「IV なし」にする小さな変更で、今回は試算していない）。
- 案A の完全な形の効果は、構造上「HON の理論株価 25.21 → なし、判定 WATCH のまま、ほかの銘柄は変化 0」。
- 今の公開値（25.21、WATCH）も混在のままで、FCF 比の IV は株価の 11%。分社の後の HON の理論株価は、新ベースの通期（2027-02）まで意味のある値が組めない。

## 7. 推奨と決めてほしいこと

- **推奨は案A**。数字を出す案B は桁が信用できず（0.84）、欠けにするだけの形は偽の HOLD を出す。
- 決めてほしいこと:
  - (a) 案A の **「理論株価を出さない」期間**（HON は 2027-02 まで約2か月）を許すか。許さないなら、今の「参考値＋LOW→WATCH」を残す案（実質は何もしない）。
  - (b) 規則 R の**対象**: 売上・営業利益・CapEx に、営業 CF の総額・継続の取り違え（§3-2）を足すか。足すと HON 以外で CF の継続／総額が違う銘柄を探す測定が要る（今回は HON だけ確認）。
  - (c) GE を登録する前に規則 R を入れるか（GE は「分社後の期間の扱いを先に決める」の対象）。
- 実装するなら method_change が要る（HON の理論株価が 25.21→なしに変わる）。範囲外の発見は FINDINGS の1行にする（今回の新しい発見は §3-2 の CF の総額・継続の取り違え）。

---

## 決定（2026-12-25、チャット側）

上の追補 STEP 0（HON の分社の後の基準の混在）の「決めてほしいこと」への決定。実装は `[[BASIS-GENERATION-TTM-1]]`（BACKLOG に登録。実装は次の依頼）。

1. **案A を採る**。組み替えの世代（組み替えの日より前の申告か後の申告か）がそろうまで、TTM と理論株価を出さない。判定は WATCH 固定。出さない理由を画面（TANUKI の画面・report.txt）に出す。案B（累計の年換算・比率の換算）は採らない（HON で理論株価が 0.84〈株価の 0.4%〉になり、桁が信用できないため）。「混在した点を欠けにするだけ」の形も採らない（旧ベースの点に戻り、HON が理論株価 189.26・判定 HOLD・信頼性 NORMAL という偽の安全が出るため）。
2. **営業キャッシュフローは、キャペックスと同じ基準（継続事業）にそろえる**。組み替えの申告が継続事業のタグ（`NetCashProvidedByUsedInOperatingActivitiesContinuingOperations`）を持つとき、CF は継続事業で統一する。この規則を**全銘柄に当てる**（HON だけにしない）。当てる前に、全銘柄で総額と継続事業の営業 CF の差を測る（実装の STEP 0 に入れる）。
3. **GE は、この規則を入れてから登録する**（UNIVERSE-REBALANCE-2026Q4-1 の登録の一覧の「分社後の期間の扱いを先に決める」は、この規則で決まる）。

実装の段取り（案）は `[[BASIS-GENERATION-TTM-1]]` に書いた。method_change が要る（HON の理論株価が 25.21→なしに変わる）。
