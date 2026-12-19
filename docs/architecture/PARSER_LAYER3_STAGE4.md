# PARSER-LAYER3-SINGLE-SOURCE-1 段4: 年次の PL・EPS・株数の改訂を Layer3 の val に（案B）

2026-12-19。ID `PARSER-LAYER3-SINGLE-SOURCE-1-4`、ブランチ `parser-layer3-stage4`。**公開は報告を見てから決める**（ブランチに push するまで）。
決定は `PARSER_LAYER3_STAGE4_STEP0.md` §5「決定（2026-12-19）」。試算・設計は同じ文書。

## 1. 実装

| 場所 | 内容 |
|---|---|
| `common/sec_data/basis_mix.py` | `latest_annual_accn(store)`: 最新の 10-K の申告番号（年次のエントリのうち form が 10-K 系の (filed, accn) の最大） |
| `common/sec_data/annual_layer3.py` | `replace_record(..., basis_accn=None, ticker=None)`: 改訂のセル（parser＝`first_val`）のうち、Layer3 の `val` が `basis_accn` の申告のものだけ置き換える（PL・EPS・株数。`REVISION_SECTIONS`）。印 `annual_layer3_revision`。EPS・株数は `quarterly_bs._split_mark` の印（段2b と同じ）を `+` でつなぐ。粗利の整合の関数 `_keep_gross_profit_identity` を改訂のセルにも通す。`replace_from_layer3` が `latest_annual_accn` を渡す。`basis_accn=None`（既定）は段3のまま |
| `common/sec_data/val_guard.py` | `KNOWN_ERRORS_ANNUAL`（年次の既知の誤りの台帳）・`annual_known_error()`。四半期の台帳（`KNOWN_ERRORS`）と同じ形（銘柄・期末日・項目）で、印を付けるのは parser の年次のセル |
| `tools/sim/annual_layer3_apply.py` | `basis_accn` を渡す。値を変えない印だけの更新も書く |
| `scripts/inventory/inventory_layers.py` | `known_error_marks` の注記（誰も読まないキー）。一覧 `sec_layer` を作り直し |
| `tests/test_annual_layer3.py` | 6件（最新の申告の年だけ・PL と株数だけ・粗利の整合・EPS 株数の印・台帳の印・`latest_annual_accn`） |

新しい規則は作っていない（判定の部品は `first_val` と `val` の比較、EPS・株数の印は段2b、整合は段3）。

## 2. SOUN・VRT の SPAC の年（営業CF・純利益）

案B では直らない（その年の `val` が最新の 10-K でなく合併後の古い申告から来る）ので、parser のセルに既知の誤りの印を付けた（値は変えない）。
`record["known_error_marks"][項目] = "known_error:PARSER-LAYER3-SPAC-YEAR-1"`。台帳は `val_guard.KNOWN_ERRORS_ANNUAL`、BACKLOG の `PARSER-LAYER3-SPAC-YEAR-1` に登録（段6で古い年と一緒に直す）。出典は SEC の 10-K 原本:

| 銘柄・年 | 項目 | parser の値（SPAC の 10-K） | 正しい値（合併後の 10-K） |
|---|---|---|---|
| SOUN 2021 | 純利益 | −981,884（Archimedes Tech SPAC、10-K 2022-03-09 `0001213900-22-011342`） | −79,540,000（10-K 2023-03-28 `0001840856-23-000019`） |
| | 営業利益 | −1,015,260（同） | −65,327,000（同） |
| | 営業CF | −864,358（同） | −66,177,000（同） |
| VRT 2018 | 純利益 | 5,030,748（GS Acquisition Holdings、10-K 2019-03-13 `0001193125-19-072362`） | −314,000,000（10-K 2021-03-01 `0001628280-21-003604`） |
| | 営業CF | −710,388（同） | −221,900,000（同） |
| | 営業利益 | 6,370,187（同。SPAC の税引前利益で、合併後の営業利益は Layer3 に無い） | — |
| VRT 2019 | 純利益 | 4,389,796（10-K 2020-03-12 `0001104659-20-032055`） | −140,800,000（10-K 2021-03-01 `0001628280-21-003604`） |
| | 営業CF | 9,723,262（同） | 57,500,000（同） |

## 3. 前後比較（`tools/sim/sim.py chain`、101銘柄、TANUKI→HypeCore→TANUKI、前＝この変更の前のデータ・コード）

- 改訂のセルの置き換え **91セル（21銘柄）**。試算（STEP 0）の100セルのうち、粗利の整合の関数が9セルを取り消し・そろえ直した後の数（`tools/sim/annual_layer3_apply.py` の実際の結果）。年は 2023・2024・2025。粗利の整合（売上−売上原価＝粗利）の崩れる年は、置き換えの前後で LITE の10年のまま（前からの別件）。置き換えで増えない（関数を通さないと APLD・APP・HON の5セルが崩れる）
- 理論株価が変わる **5銘柄**: WDC 121.55→136.09（**+12.0%**）・SNPS 331.47→336.77（+1.6%）・DOCN +0.6%・RCAT −0.5%・CRDO −0.1%。**判定が変わるのは SNPS（TRIM→HOLD、乖離率 −31.10→−30.00）だけ**。保有11銘柄（ADBE・APP・AVGO・CELH・CRWV・NVDA・ONDS・PLTR・SOFI・SOUN・TSLA）は全て **+0.0%・判定の変化 0**
- **scope の外の変化 0**: 前後の TANUKI の `latest.json` の全項目（時刻・印のキーを除く）を銘柄ごとに比べ、差のある銘柄は scope の7銘柄（CRDO・DOCN・MPWR・NVT・RCAT・SNPS・WDC）の中だけ。HypeCore も差のある5銘柄（CRDO・DOCN・RCAT・SNPS・WDC）が scope の中。MPWR・NVT は理論株価・判定が動かず、MPWR は ROE の10年平均（alpha_uncapped 0.895→0.869）、NVT は moat_score と FCF マージンの注記（14.2%→15.2%）だけが変わる
- Stonks（19銘柄、`annual_*.json` を読む）: 前後で出力（`records`・スコア・runway）の差 0。ROTCE（銀行）・EPS ANALYZER（Layer3 を読む）は年次の parser を通らない
- 派生ファイル（`common/sec_data/ttm/`・`normalized/`）: `regen_derived.py`＋`revert_noise.py` で作り直しても変更 0（年次の parser の PL・株数は通らない）。変わるのは `annual_*.json` の32ファイル（21銘柄 29ファイル＋SOUN・VRT の印だけの3ファイル）
- rcc（検査）: 置き換えを当てた状態で NG 0

### 原本で理由を確かめた一覧（11-11 の決定）

| 銘柄 | 区分 | 変化 | 原本での確認 |
|---|---|---|---|
| WDC | 理論株価 +12.0%（5%超） | FY2024 の売上 13,003→6,317M・売上原価 10,058→4,544M・粗利 2,945→1,773M・R&D 1,907→950M・SGA 828→726M・営業損益 −317→−403M。R&D の資本化（過去3年平均償却）が 1.64B→1.32B に下がり FCF の基準が 2.64B→2.96B | **一致**: FY2026 10-K（`0001628280-26-057139`）の FY2024 列は 売上 6,317・売上原価 4,544・粗利 1,773・R&D 950・SGA 726・営業損失 (403)。Sandisk の分離の後の継続事業の値（原本が組み替えた）。FY2022・2023 は古い申告のまま（案B の境目。系列全体を直すと案Cの +147%） |
| SNPS | 判定 TRIM→HOLD | FY2023 の売上 5,843→5,318M・売上原価 1,222→1,031M・粗利 4,620→4,287M・R&D 1,947→1,850M・S&M 889→725M。乖離率 −31.10→−30.00 で境界を越える | **一致**: FY2025 10-K（`0000883241-25-000028`）の FY2023 列は 売上 5,318,014・売上原価 1,030,843・粗利 4,287,171・R&D 1,849,935・S&M 724,934（千ドル） |
| APP（保有） | 保有・セルあり（+0.0%） | FY2023・2024 の売上 3,283→1,842M・4,709→3,224M ほか（アプリ事業の売却で継続事業に組み替え） | **一致**: FY2025 10-K（`0001751008-26-000010`）の FY2023 売上 1,841,762・FY2024 売上 3,224,058・営業利益 1,910,956（千ドル） |
| NVDA（保有） | 保有・セルあり（EPS・株数） | FY2024 の EPS 11.93→1.19・株数 2,494M→24,940M（10:1 分割の調整） | **一致**: FY2026 10-K（`0001045810-26-000021`）の 1株利益 Basic 1.21・Diluted 1.19、株数 Basic 24,690・Diluted 24,940（百万）。印なし（登録の分割と合う） |
| AVGO（保有） | 保有・セルあり（EPS・株数） | FY2023 の EPS 32.98→3.30・株数 427M→4,272M（10:1） | **一致**: FY2025 10-K（`0001730168-25-000121`）の FY2023 列は 株数 Basic 4,149・Diluted 4,272（百万）、1株利益 3.39（継続事業）。印なし |
| POWL | EPS・株数に印 | 2024・2025 の EPS・株数が3倍（`recast_no_registered_split` 8セル） | 分割が `config/split_history.yaml` に未登録のため出る印（登録すれば消える）。理論株価は変わらない |
| DOCN・RCAT・CRDO | 5%以内（−0.5〜+0.6%） | — | 対象外（5%以下・判定の変化なし） |

## 4. 公開と確認

公開は報告を見てから決める。公開するときは計算方法の変更の手順（`CLAUDE_CODE_PROCEDURES.md`）: ①scope は `config/method_change.json` に作成済み（`PARSER-LAYER3-SINGLE-SOURCE-1-4`、7銘柄）②派生ファイルは変更なし ③push の後に TANUKI→HypeCore→TANUKI を1回 ④印（🛠）は scope の判定・funda・乖離率・stage が変わる銘柄（SNPS・WDC ほか）。日曜の SEC_Data_Update が `annual_*.json` を新しい規則で作り直すのと同じ値（この変更でデータも同時に更新済み）。
