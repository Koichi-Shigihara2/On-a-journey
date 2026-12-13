# companyfacts に無い申告・倍率の TTM・APLD の貸借対照表の差 — STEP 0（読み取りと試算だけ。2026-12-12。案を出して止める）

きっかけ: rcc の SMTC WARN-63・APLD WARN-10・WARN-29（BACKLOG UNIVERSE-REBALANCE-2026Q4-1）。コード・データは変えていない。SEC の instance は読み取りで2か所だけ取った（SMTC 0000088941-26-000034・APLD 0001144879-25-000021、各2リクエスト）。

## 1. SMTC WARN-63 — instance の仕組みが2026-07-26 の 10-Q を拾わない理由
- 申告 0000088941-26-000034（2026-07-26 期の 10-Q、提出 2026-08-26）は submissions にあり、companyfacts に値が1件も無い。instance には全部ある（取って確かめた）: 6か月累計の営業CF 105.071M・設備投資 15.663M・DepreciationDepletionAndAmortization 18.915M・売上 Q2 341.871M／累計 632.889M。これで Q3 の単独が作れる（営業CF 170.391−105.071＝65.3M、設備投資 25.528−15.663＝9.9M、D&A 27.408−18.915＝8.5M）
- **合同の提出に限ってはいない**。`instance_reader.augment_company_facts` の入る条件が狭い: ①`m["filed"] <= latest`（companyfacts の最新の提出日〈Revenues 等の最新の filed〉より**新しい**提出だけ。SMTC は最新が 2026-11-24 で、8-26 の提出は古いので除外）②提出から7日以上 ③companyfacts を取り直す回（`fetcher.fetch_company_facts`）でしか走らない（`update.py plan_company_facts` は「手元の最大 filed より新しい提出」があるときだけ取り直す）。サイドカー `instance_facts.json` には、表紙の対象（直近8件）として読んだこの申告の表紙だけが入り、`rows` は無い
- 全銘柄（有効103）の数え: submissions にあって companyfacts に無い 10-K・10-Q は2907件だが、**報告期が2019年以降は12件・7銘柄**（ASTS 2025-06・SMTC 2026-07・IOT 2022-01・PAYS 3〔2019・2020・2021〕・ELF 3〔2019〕・RCAT 2021-04・VST 2〔2019〕）。直近5年（2021-12 以降）では4件・4銘柄（ASTS・SMTC・PAYS・IOT）。残りの約2,895件は2008〜2012年の XBRL 前の申告で、読み手の窓（四半期の保持7年）の外
- **案**: ①入る条件を「companyfacts の最新の提出日より新しい」から「**報告期が保持期間（四半期7年）の内**」に替える（銘柄を問わない。条件は期の窓だけ）②companyfacts を取り直さない回でも、窓の内で rows の無い申告があれば instance だけ読む（update.py の plan に case を足す。1申告あたり SEC 2リクエスト、今は4〜7件）③読んだ rows は今の仕組みどおりサイドカーに残し次から SEC を呼ばない。計算方法の変更の手順の対象（SMTC の Q2 が埋まり、売上・営業CF・設備投資・D&A の TTM が出る）

## 2. APLD WARN-10 — 倍率の TTM の作り方
- **窓の規則は共通**: `profitability.ttm_series` → `ttm_calculator.ttm_by_end` → `ttm_windows`（連続した4四半期）。入力の四半期は Layer3 の四半期（`quarterly_points`＝その時点までに最初に申告された値 first_val・period_days 75〜100日）
- 違い2つ: ①Layer3 の TTM 系列（`calc_ttm_series`）は採った4四半期が点（anchor＝最新の四半期）に届くかを見る（`_last4_reaches_anchor`、TTM-STALE-QUARTER-IN-WINDOW-1）が、**倍率は `_latest_ttm`（`max(series)`）で届くかを見ない**ので、最新の窓が古くてもそのまま使う ②行の `ttm_end` は純利益の窓の期末だけで、売上の窓の期末とは別（APLD は ttm_end 2026-08-31 のまま売上は 2025-02-28 の窓）
- APLD の実際: 四半期の売上に 2025-05-31 と 2026-05-31 の Q4 が無く（年次 `Revenues`・Q1 `Revenues`・Q2/Q3 `RevenueFromContractWithCustomerExcludingAssessedTax` とタグが混在し、タグ単位の Q4 逆算が4つそろわない）、連続4四半期の窓は 2025-02-28 が最後 → TTM 売上 221.2M（実際は 126.6＋126.6＋277.2〔年次 611.3−80.9−126.6−126.6〕＋341.9＝約872M）→ PS 14.6倍（逆算を直せば約4.0倍）
- 全銘柄の比較（有効103）: 倍率の TTM 売上が Layer3 の TTM 系列と同じ期末・同じ値は98。ずれるのは5: **APLD**（窓 2025-02-28、最新の四半期より549日前）・**SMTC**（2026-04-26、182日前。Layer3 は欠け）・**IOT**（2026-08-01、最新の点 2026-10-31 に売上が無く Layer3 は欠け）・**DELL**（2026-07-31、同 2026-10-30 に売上が無い）・**RCAT**（同じ 2026-09-30 で 75.75M 対 73.66M。倍率は first_val、Layer3 は今の値＝設計の差）。IOT・DELL の最新の四半期の売上が Layer3 に無い理由は未確認
- 決算期が5月などの銘柄の Q4: 直近3年度の売上の Q4 が無い銘柄は**2つだけ**（APLD〔2025・2026〕・CRWV〔2023〕）。ORCL・MU 等ほかの非12月期は入っている。APLD の原因はタグの混在（上）
- **案**: ①倍率・収益の部品も Layer3 と同じ「窓が最新の四半期に届くか」の判定を `ttm_calculator` の1か所から使い、届かなければ欠け（PS・EV/売上・粗利率が「判定できない」。APLD・SMTC・IOT・DELL の4銘柄）、行の ttm_end は系列ごと（売上・純利益・粗利）に持つ ②Q4 の逆算を、同じ項目の候補タグが年次と一致する（再タグの突き合わせ `retag_alias` の規則）ときはタグをまたいで許す（APLD の Q4 FY25・FY26 が入る）。①は計算方法の変更の手順の対象（倍率・stage_v2 が変わる）

## 3. APLD WARN-29 — FY2025（2025-05-31）の貸借対照表の差 136.0M
- 原因: 一時的持分（償還可能優先株）が**次元つき（`StatementClassOfStockAxis`）の `TemporaryEquityCarryingAmountAttributableToParent` だけ**で、非次元の合計が無く companyfacts に載らない。instance（0001144879-25-000021）の値: Series E 6.932M＋E1（`apld:SeriesE1PreferredStockMember`）57.011M＋G 72.094M（F は0）＝**136.037M**。資産 1,870.090＝負債 1,236.365＋資本 497.688＋一時的持分 136.037 で成立する（差は0）
- 既存の仕組みでそのまま直せる: `common/sec_data/dimension_aggregate_fetcher.py`（次元分解だけの事実を、指定した軸の全メンバーの合計として instance から取り、`dimension_aggregate_registry.json` に引用つきで登録。`parser._bs_identity_extra_components` が読む）。**案**: `--ticker APLD --cik 1144879 --accn 0001144879-25-000021 --concept TemporaryEquityCarryingAmountAttributableToParent --axis StatementClassOfStockAxis --period 2025-05-31 --field temporary_equity --expect 136037000 --register`。表示・診断だけ（理論株価・判定には入らない）。WARN-29 が解消する見込み（FY2026 は拡張形ですでに解決）

## 4. 台帳
- APLD WARN-59（2021 の株式数 1,511,061）は SEC の報告値どおり（再編前の株数。FY2022 の 10-K の比較欄も同じ）・直近5年の窓の外として `config/warn_acknowledged.json` に登録（review_by 2027-06-12）

## 5. 実装と試算（2026-12-12、ブランチ instance-gap-ttm-reach-1。データは公開していない）
- 実装: ①`instance_reader`: 入る条件を「報告期が四半期の保持年数〈7年〉の内」に（提出の新しさに依らない）・companyfacts を取り直さない回も `update._augment_unchanged_company_facts` で読む・instance の無い提出は控えて次から呼ばない（`InstanceNotFound`）・一時的な失敗は控えず次の提出を続ける・種類株の表紙だけの行は「入っている」に数えない（IOT・DELL の 12-08 の 10-Q が表紙だけで「入っている」ことになり、本体を読む対象から外れていた）②`ttm_calculator.window_reaches_anchor`／`latest_ttm_reaching` を届くかの判定の1か所にし、Layer3 の系列と `common/multiples.py` が使う③`q4_implied.Q4_TAG_SYNONYMS`（売上の Revenues／RevenueFromContract… 等だけ。DA・SBC 等は許さない）
- 穴の数（報告期が7年の内）: 7件・5銘柄（ASTS 10-Q/A・IOT・PAYS×3・RCAT・SMTC）。読めたのは SMTC だけ（486行）。PAYS×3・IOT・RCAT は instance が無い提出（XBRL を付けない小さな提出）、ASTS は 10-Q/A で事実なし。前の「12件・7銘柄」は ELF×3・VST×2 〈2019年前半、7年の外〉を含む数
- 全銘柄の Layer3 の TTM の前後: 変わるのは SMTC（最新 2026-10-25 が欠け→売上 1,330M・営業CF 232M ほか13項目）・APLD（売上 2026-08-31 が欠け→872.3M・粗利 285.3M、2025-08-31 売上 221.1M）・SOUN（2022-09-30 売上 26.8M・粗利 18.2M）の3銘柄だけ
- 倍率（全103銘柄・同じデータでコードだけ前後）: 現在の行が変わるのは APLD（ttm_revenue 221.2M→872.3M、EV/売上 30.1→7.6、EV/粗利 606→23.3）・ASTS（粗利 0.0→欠け）・CAKE（粗利 2,418M→欠け〈粗利の最新の四半期が無い〉）。ほかは過去の月の行だけで、古い窓を使っていた月が欠けになる（13銘柄・ttm_revenue 101行・粗利 193行・純利益 102行。例 JNJ は 2022-10-02 の窓を 2023-04〜2024-01 の10か月使っていた）。Layer3 との差は 5→**1**（RCAT のみ。倍率は申告時点の値〈first_val〉、Layer3 は今の値の設計の差）
- IOT・DELL の最新の四半期の売上が無い理由: 2026-12-08 の 10-Q が companyfacts に入っておらず（SEC の取り込みの遅れ）、種類株の表紙だけが足されて「入っている」扱いだった。表紙を数えないようにし、7日後（12-15）に instance から読む。7日の待ちを外して試算すると Layer3 の売上が出て（IOT 1,972.7M・DELL 179,129M）倍率も同じになる
- TANUKI（20銘柄、XAI 無し、前後）: scope 案（`scripts/method_change_scope.py diff`、TANUKI だけ）= APLD・SMTC・IOT・DELL の4銘柄、判定・funda・乖離率・理論株価・stage が変わるのは SMTC（IV 21.2→41.8・WATCH→割高）・IOT（19.4→28.4）・DELL（105→210）。APLD は IV −8.0 のまま（components の売上・PS だけ）。SOUN・CRWV・ASTS・PAYS・RCAT ほかは差0。IOT・DELL は新しい四半期が入るための差（公開前に7日の待ちを外して試算した値）
- 未実施: HypeCore・Stonks・ROTCE・収益の段階の前後（倍率・TTM を読む）。公開の前に全部を回して scope を作る

## 6. 残りの前後・内訳・scope（2026-12-12 夜。データは公開していない）
- 全103銘柄の Layer3（全項目のエントリ・TTM）をコードだけ前後で比べると、変わるのは APLD・SOUN の2銘柄だけ（売上・粗利）。データで変わるのは SMTC（Q2 の穴）・IOT・DELL（12-08 の 10-Q。7日の待ちを外した試算）。倍率が変わる16銘柄のうち上の5銘柄以外（ASTS・CAKE・DOCN・FLYW・HQY・JNJ・KLAC・RCAT・S・SOFI・TASK・WDC・ZETA）は、TANUKI・HypeCore・Stonks・ROTCE・収益の段階の出力に差が出ない。この18銘柄を前後で回した（HypeCore・Stonks は yfinance の実取得、前後を続けて実行）
- 差が出たもの: TANUKI＝APLD・SMTC・IOT・DELL（理論株価・判定が変わるのは SMTC・IOT・DELL）、HypeCore＝APLD・DELL・IOT・SMTC・SOUN（IOT は stage 4→3）、収益の段階＝APLD・DELL・IOT・SMTC（stage_reason・ttm_end だけ、stage は同じ）、Stonks・ROTCE＝差0。scope（道具の出力）は APLD・DELL・IOT・SMTC・SOUN（`config/method_change.json`）。公開の直前に、その時点のデータで道具をもう一度回して作り直す（IOT・DELL は 12-15 以降にしか読まれないため）
- 10-Q の原本との照合（IOT・DELL・SMTC の新しい提出の instance の事実のうち売上・粗利・営業利益・純利益・営業CF・設備投資の DELL・IOT 40 値と SMTC 約20 値）: 原本の本文（`*.htm`）の数字と全部一致（DELL 第3四半期売上 54,937M・9か月営業CF 10,765M・設備投資 3,187M、IOT 第3四半期売上 541.2M、SMTC 第2四半期売上 341.9M）
- 内訳（TANUKI の latest.json の前後）:
  - DELL 105.1→209.5: TTM の FCF が 4.45B→11.53B（営業CF 7.10→15.44B・設備投資 2.65→3.91B。前は最新の点に営業CFが無く古い点が並んでいた〔latest_period_missing〕）。基準 5.16B（avg_5yr_recovery）→7.99B（recent_2yr＝直近2点の平均）で ×1.55。成長率 5.63→7.67%（売上の前年比 72% が入り候補の上限 CAGR_max が 15→50% になる）で v0 に ×1.10。v0 62.8→106.9B（×1.70）、純負債 22.9→24.1B、株数は変わらず。FCF の外れ値は検知（偏差 +115%・しきい値 60%）されたが、一過性の証拠が無く除かれない。成長の妥当性の判定は PLAUSIBLE→REVIEW（実績の2倍超）
  - IOT 19.4→28.4: FCF 基準 107→225M（TTM FCF 256.6M が加わり、直近2点の平均）、成長率 34.1→33.0%、純現金 829→765M
  - SMTC 21.2→41.8: FCF 基準 87→174M（最新の点 TTM 203.9M が加わる。前は最新の営業CF・設備投資が欠け→WATCH）、成長率・割引率は同じ。基準の倍率 ×1.99 がそのまま理論株価の倍率
- DELL の2倍の判断: 取り込んだ値は原本と一致し、TTM の FCF の伸びは実際（第3四半期売上が前年同期の約2倍〈54.9B 対 27.0B〉）。規則どおりの結果。論点は規則の側（直近2点の平均が基準になる・外れ値を一過性の証拠が無いと除かない・成長の上限が 50% に上がる）で、取り込みの誤りではない
