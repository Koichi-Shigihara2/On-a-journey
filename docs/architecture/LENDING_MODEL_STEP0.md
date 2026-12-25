# LENDING-MODEL-STRUCTURAL-DEFICIT-MISCLASS-1 STEP 0（読み取りと試算だけ、2026-12-25）

実装・設定の変更なし。試算は本番の入口（tools/sim/sim.py chain、TANUKI→HypeCore→TANUKI、全115銘柄）で、前は登録2回目の公開のとおり（reg2_after）、後は一時の差し替え（hook）。

## 1. SOFI が構造的赤字に入る経路（二重の規則）

- 値: Layer3 の営業キャッシュフロー−設備投資の FCF（TTM 同期末の5点）。5年平均 −61.4億ドル・2年平均 −68.6億ドル（fcf_list: −105.5億・−31.8億・−13.2億・−95.0億・−61.6億ドル）。
- 規則: `calculator/adjustments.py::is_structural_deficit`（5年・2年とも0以下）→ `adjust_fcf` が売上×8%の下限（64.3億ドルを足して基準 4.48億ドル）→ `fcf_floor_used_in_base` が立つ → pipeline.py の Policy A（判定を WATCH へ丸める）。理論株価 30.03 ドル・乖離 +124.8%で、丸める前は BUY 相当。`structural_deficit_kind` は cash_loss。
- 食い違い: `common/profitability.py` は業種のマスターで金融を「区分なし（P/TBV÷ROTCE の側）」にして除いている。一方 `is_structural_deficit`・`adjust_fcf`・Policy A・`components.structural_deficit` には金融の除外がなく、`components.financial=True` を読んでいない。同じ「金融かどうか」を2か所で別に扱う二重の規則。
- 原因: SOFI の営業キャッシュフローには貸し出し（売却目的保有の貸出債権）の増減が入る。IncreaseDecreaseInLoansHeldForSale は 2022〜2025年に 74.6億・77.1億・23.4億・52.7億ドルで、営業CF −72.6億・−72.3億・−11.2億・−37.4億ドルに対し純利益は −3.2億・−3.0億・+5.0億・+4.8億ドル。貸し出しの伸びが営業CFの赤字をつくる。売上×8%の下限は事業の稼ぐ力ではなく売上の大きさで基準を決めてしまう。

## 2. 同じ形の銘柄（機械的な探索）

有効な TANUKI 銘柄を、業種のマスターの financial と company_facts の融資系タグ（IncreaseDecreaseInLoansHeldForSale・OriginationOf*・ProceedsFromSaleOfLoans*・FinancingReceivable*）で探した。

- 金融（financial）かつ融資の増減の行を持つ: **SOFI のみ**。JPM・GS は未登録。
- タグだけ当たる: INTU（金融でない、FCF 正 57億ドル、ProceedsFromSaleOfLoansHeldForInvestment）・AMD（関連当事者への貸付 1億ドルのみ）。どちらも構造的赤字に入っていない。
- 構造的赤字の他の13銘柄は cash_loss／capex_profit で貸し出しの行なし。
→ 今の影響は SOFI だけ。JPM・GS・HOOD 等を登録すると同じ形が出る（登録のたび確認が要る）。

## 3. TANUKI-FIN-2（9-16 完了）の経路に SOFI が乗っていない理由

乗っている。`calculator/fcfe.py::is_financial_institution_ticker`（業種のマスターの financial・保険を除く）で SOFI は対象。ただ結果は `available=False, negative_or_zero_fcfe`（純利益 7.38億ドル・成長率 43.8%・ROE 6.53%・再投資率 6.70・FCFE −42.1億ドル・株主資本コスト 17.3%）。FCFE = 純利益×(1−g/ROE) は g が ROE を上回ると負になり、設計（FIN-2 の決定）どおり計算不能にしている。さらに FIN-2 は参考表示専用で、TANUKI SCORE・upside・判定には使わない。つまり「FCFE の経路はあるが、判定の経路とは切れている」。判定は FCF の DCF のままで、そこでは貸し出しが赤字を作り、下限が値を作る。

## 4. 試算（案1の差し替え）

hook: 金融は `is_structural_deficit` を False にする（下限なし・印なし・Policy A なし）。
- SOFI: 理論株価 30.03 → **−359.72**、乖離 +124.8% → −2792.5%、判定 WATCH → UNDETERMINED（基準 FCF −59.8億ドルがそのまま DCF に入る）。
- ほかの114銘柄: 理論株価の変化 0・判定の変化 0（保有10銘柄も 0）。
- 丸める前の判定: 今の値（30.03・+124.8%）は BUY 相当だが、下限（売上の大きさ）が作った値で信頼しない。除外だけでは負の理論株価が出るため、単独では採れない。

## 5. 案（2つ）

- **案1（推奨）: 金融は FCF の DCF を判定に使わない**。構造的赤字の判定から金融を除く（`is_structural_deficit` の呼び出し側が components.financial を読む。定義は1か所のまま）うえで、金融の FCF DCF は参考値にとどめ、TANUKI SCORE は UNDETERMINED（理由「金融: FCF の DCF は貸し出しで歪む。P/TBV÷ROTCE を見る」）にする。SOFI は WATCH → UNDETERMINED、他は変化0。表示（report.txt・画面）は STRUCTURAL-DEFICIT-NOTE-DISPLAY-1 と合わせる。
- **案2: SOFI を FCFE の経路に乗せる**（TANUKI-FIN-2 の拡張）。FCFE を主の理論株価にする。ただ g>ROE で計算不能（ROE 6.5% が増資で薄まっている）なので、g を ROE に切る・ROE を正常化する等の設計が要る。g=3% なら FCFE ≈ 純利益×(1−0.03/0.0653)=4.0億ドルで、理論株価は 2 ドル台となり、どの設計でも値が大きくぶれる。設計・試算を別の STEP 0 にする必要があり、今回の誤判定の解消には重い。

## 6. 関連

BACKLOG: LENDING-MODEL-STRUCTURAL-DEFICIT-MISCLASS-1（本件）・STRUCTURAL-DEFICIT-NOTE-DISPLAY-1・TANUKI-FIN-2（BACKLOG_DONE）。実装は Koichi さんの指示を待つ。

## 7. 決定（2026-12-25）

当面は**案1**: 金融は構造的な赤字の判定（印・売上×8%の下限・Policy A）から除き、FCF の DCF は参考値にとどめる。SOFI の判定は UNDETERMINED（理由 financial_fcf_na）で、理由を stock.html（undetermined_label）と report.txt（コメント）に出す。**本命は残余利益モデル**（RESIDUAL_INCOME_STEP0.md）。FCFE（TANUKI-FIN-2）は残余利益に置き換える方向。

実装（`LENDING-MODEL-STRUCTURAL-DEFICIT-MISCLASS-1` 案1）: adjustments.py の is_structural_deficit・adjust_fcf に financial 引数、core_calculator が業種のマスターの financial を渡す、pipeline.py の undetermined_reason に financial_fcf_na を追加、score_watcher は iv_nonpositive と同じく通知する。試算（本番の入口、115銘柄）は SOFI だけが WATCH→UNDETERMINED、ほかの変化 0 を確かめた（結果は BACKLOG の該当項目）。

追記（2026-12-26）: SOFI の判定は、残余利益モデル（RESIDUAL_INCOME_STEP0.md §7）をメインにして UNDETERMINED をやめる実装をブランチ residual-income-1 に置いた（公開前）。それまでは案1 のまま。
