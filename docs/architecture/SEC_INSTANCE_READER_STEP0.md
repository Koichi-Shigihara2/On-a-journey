# SEC-INSTANCE-READER-1 — XBRL の instance を読む部品（試算。公開はしない）

ブランチ `sec-instance-reader-1`（kaihatsu から。2026-12-11）。`common/sec_data/instance_reader.py`（新）・`fetcher.py` の1か所・`tests/test_instance_reader.py`。
試算は手元の `tools/sim`（前＝kaihatsu のデータ・後＝部品で足したデータ。TANUKI→HypeCore→TANUKI、86銘柄）。**公開の前に Koichi の判断が要る**。

## 部品

- `fetch_instance(cik, accn)`: `index.json` → `*_htm.xml`（SEC へ2回。`sec_get`＝毎秒10件以下）。`parse_instance`: context（CIK・次元・期間）と事実
- `entity_facts(inst, cik)`: **その CIK の・次元の無い context だけ**を companyfacts の行（tag・unit・start・end・val）にする。子会社（`LegalEntityAxis`）・セグメント・種類株は入れない。銘柄の直書きなし
- `cover_by_class(inst, cik)`: `dei:EntityCommonStockSharesOutstanding` を種類株の軸ごとに読んで合計（「A と B の合計」の member は他の和と同じなら外す＝ZETA）
- `augment_company_facts(cik, cf, submissions, ticker_dir)`（`fetch_company_facts` が companyfacts を取った後に呼ぶ。失敗しても取得は続ける）:
  (a) submissions にあり・cf の最新の提出日より新しく・提出から7日以上たっても companyfacts に無い 10-K/10-Q の事実を足す（`source: "instance"`）
  (b) 直近4件の 10-K/10-Q のうち cf に表紙の行が無いものを instance で読み、種類株なら合計を表紙の行として足す（`source: "instance_classes"`）
  読んだ instance は `common/sec_data/data/{T}/instance_facts.json`（accn ごと）に残し、次からは SEC を呼ばない。companyfacts が後から入れた accn は足さない

## 試算（全86銘柄に当てた。足りたのは 22 銘柄、ほかの64銘柄は SEC も呼ばず・データも変化なし）

**a. CEG（合同の提出）**: 9月期の10-Q（0001868275-26-000119）を Layer3 に取り込めた。TTM 末 2026-06-30→**2026-09-30**、TTM 売上 34.25B・OCF 5.78B・CapEx 4.45B・FCF 1.34B（6月期は 0.31B）、Q3 売上 9.55B・純利益 1.835B・株数 354M。`earnings_pending` が消えた。
- **理論株価 28.06 → −38.62（負）、判定 WATCH→TRIM、funda 65→75**（変化は CEG の1件だけ）。データは正しく、**FCF の基準の選び方**が動いたため: 5年平均 2.04B（下限 5.66B）→ 直近2年平均 0.53B（`recent_2yr`、下限なし）。正味負債 22.8B ÷ 351.6M 株で、DCF（0.53B 起点）が負債を下回り負になる。**負の理論株価は計算方法の問題**（FCF 基準・下限）で、データの取り込みの問題ではない（別の判断）

**b. 種類株の表紙（案②。合計の仕方は「最新の表紙の発行済・全クラスの合計」＝STEP0 の Y・決定どおり）**: 取れなかった21銘柄（APP・ASTS・BSY・CRWV・DDOG・GOOGL・GTLB・IOT・META・NET・PLTR・RBRK・S・SOUN・ZETA・HEI・V・FRSH・TASK・BROS・DELL・FLYW。ONDS は10-Qに表紙のタグ自体が無い）
- 分母が変わる（表紙の前→最新の純の増減を足す／引く＝`shares_base` のまま）のは 13銘柄。理論株価の変化: SOUN −6.9%（+33.9M 株＝Q3 後の増資・転換）・ZETA −1.7%・APP +0.7%（買い戻し −2.3M 株）・RBRK −0.7%・DDOG −0.5%・FLYW −0.5%・NET −0.4%・ASTS −0.3%・GOOGL −0.3%・GTLB +0.2%・META −0.2%・PLTR −0.2%・FRSH −0.1%（TASK・HEI は −0.1%未満）。**判定・funda・stage の変化は 0**（`score_comment` の割安度の数字が1ptずれるだけ）
- 表紙があっても補正が0: BSY・CRWV・S・V（V は部品に株数が無く `yf_implied_fallback` のまま）。IOT・DELL は表紙（12-01）が Layer3 の期末から120日を超え `cover_not_after_period_end`（Layer3 が Q3 に追いつけば効く）

**決定に無い銘柄（要判断）**: 加重平均の分母が一部のクラスだけで、合計の表紙と合わない（`outstanding_gap_pct`）
| 銘柄 | gap | 理由 |
|---|---|---|
| ASTS | +29.6% | 1株利益は Class A だけ（B・C 計 89.4M は Up-C の少数持ち分側）。分母 301.1M・表紙 390.1M |
| BROS | +26.4% | 同じ Up-C 型（A 137.95M のみ。B 35.18M・C 1.56M）。分母 138.2M・表紙 174.7M |
| V | — | B1・B2・B3・C は A への転換比率つき（合計は as-converted でない）。部品に株数が無く今は使わない |
| PLTR | −6.5% | 分母が希薄化証券込みで表紙の合計（A＋B＋F）より大きい。決定の範囲（TSLA 型の印）|
補正は（c1−c0）の純の増減だけなので、ASTS・BROS でも分母は +0.9M・+0.01M 株しか動かない。gap の印（表示）が大きく出る点だけ見る。

## method_change の scope の案

`config/method_change.json` に ID `SEC-INSTANCE-READER-1-1`、scope **22銘柄**（`sim.py scope` の出力）: 判定・funda・乖離率・理論株価・stage が変わる17（APP・ASTS・BROS・CEG・DDOG・FLYW・FRSH・GOOGL・GTLB・HEI・META・NET・PLTR・RBRK・SOUN・TASK・ZETA）＋表紙の列だけ変わる5（BSY・CRWV・S・IOT・DELL）。公開は a・b を分けても同時でもよい（a は CEG の1銘柄、b は表示の大きい ASTS・BROS の扱いを決めてから）。公開後は SEC_Data_Update の1回で sidecar ができ、2回目は SEC を追加で呼ばない。

## 未了・注意
- CEG の負の理論株価（上）は公開の前に決める（FCF 基準の見直し〔下限〕か、負の IV の扱い）
- 先頭の `instance_facts.json` はキャッシュ。公開時に追跡するか（accn ごとの小さな JSON）決める
- `fetch_company_facts` に submissions の取得が1回増える（銘柄あたり SEC +1）。instance は新しい提出・表紙の無い提出の分だけ
