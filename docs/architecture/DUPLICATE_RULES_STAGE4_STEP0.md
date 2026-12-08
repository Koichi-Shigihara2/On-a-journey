# DUPLICATE-RULES-ZERO-EPIC-1 段4 の STEP 0（規則1 Q4の逆算・規則2 提出日の選び方・規則4 TTM）

2026-12-02、読み取り・試算だけ（本番のコード・データは変えていない。道具は `tools/sim/step0_rule1_q4_compare.py`・`step0_rule4_ttm_compare.py`）。`step0_rule1_q4_compare.py` は（段4a の後に削除。最後の版は 03d7df93c0^ にある）。
基準: kaihatsu `740ca1e790`（段2a＋2b 公開後・手順56 の確認は 12-07）。資料の表の番号は `DUPLICATE_RULES_AND_OLD_PATHS_2026-11-28.md` §1 と同じ。
**一次資料**は、SEC の XBRL（`common/sec_data/data/{T}/company_facts.json`＝10-K・10-Q・10-Q/A の facts を提出日・書類の種類つきで持つ原本の写し）で確かめた。書類の本文（HTML）は開いていない。

## 0. 結論（先に）

| 規則 | 二重の実体 | 正にする案 | 一本化の全銘柄の試算 | 値は変わるか |
|---|---|---|---|---|
| 1 Q4の逆算 | ①`parser.py:2325`は**逆算の妥当性の検査**（Q4を作る場所ではない）②`extract_key_facts.py`（EPS ANALYZER）が**別のExtractor**（`extract_quarterly_facts` 761行）で、YTD差分・Q4・株数を自分で作る ③`normalizer.py`（旧の normalized/ 経路）は `implied_q4_value` を呼んでいて**本物の二重ではない** | `q4_implied.py::implied_q4_value`（時点をそろえた Layer3） | EPS の四半期の純利益 1,230 四半期（82銘柄・2023-01〜）のうち **56 四半期が違う**（下 §1）。直近4四半期に効くのは **AVAV だけ**（Q3・Q4）。ほか CAT・CRWV・CSGP・MSCI・SOUN は 0.03〜0.3% の丸め差 | EPS ANALYZER の値は変わる（AVAV は Layer3 の方が正しい）。TANUKI の理論株価・判定は、`core_calculator.py:1039` が `quarterly.json` を読む経路（FCF 外れ値の一過性費用）だけが届く。**実装の STEP 1 で sim に hook を入れて確かめる**（今回は届く銘柄を AVAV の1つに絞り込んだところまで） |
| 2 提出日の選び方 | `max(…, key=filed)` の写しが 9か所。うち `layer3_builder.py:1031,1254` と `normalizer.py:168,431` は同じ文の**コピー** | `fact_selection.select_latest_filed`（もう有る） | **構成上 0 件**（Python の `max` と同じ意味。同着は先に出た方）。別の規則は `share_unit_fix.py:104`（同着を accn で決める）・`split_adjust.py:156`（出所ごとの最新）・`bs_lines.py:292`（`filed <=` の条件つき） | 変わらない |
| 4 TTM | ①HypeCore `rolling(4).sum()`②EPS ANALYZER `calculate_ttm`③`ttm_calculator.py`（正） | `ttm_calculator.py` の系列 | ①HypeCore の売上・純利益・営業CFの4四半期合計は、`ttm_calculator` の値と **全銘柄・全期末で一致**（差0。84銘柄）。②EPS ANALYZER の TTM 純利益は、最新の期末で **82銘柄とも 0.5% 以内**（465 期末のうち 36 期が 0.1% 超、すべて 2021〜2025-09 の古い期か AVAV 系） | ①変わらない ②規則1 とセット |

**一言**: 規則2・規則4 の HypeCore は「同じ値の付け替え」（変化 0 が証明できる）。規則1・規則4 の EPS は**値が変わる**（EPS ANALYZER を Layer3 に寄せる）ので、計算方法の変更の手順（scope・印）に当たる。

## 1. 規則1 Q4の逆算

### 二重の場所
- **正**: `common/sec_data/q4_implied.py::implied_q4_value`（R-C で決めた。年次と同じ時点の値どうし＝`first_val`・`value_asof`。時点が無い期は最新どうしで `q4_basis="latest"` の印）。`layer3_builder.py` の Layer3・`normalizer.py` の欠落四半期の逆算が呼ぶ。
- **parser.py:2325**（`_tag_quarterly_corroboration`（タグの裏取り）の中の検査）: 年次−Q1〜Q3（単独四半期だけ）で Q4 を出し、平均の±150% 以内かを見る。**Q4 の値を作る処理ではなく妥当性の判定**。段2a で CF・PL・EPS・株数・RPO の四半期は Layer3 の `val` に置き換わった（`quarterly_bs.py`）ので、parser の Q4 は**置き換えた項目では使われない**。残りの項目（BS 等）で使うかは段3（年次）の STEP 0 で決める。
- **EPS ANALYZER `extract_key_facts.py`**（`extract_quarterly_facts` 761行、`:720` Q4の逆算・`:863` YTD差分・`:891` 近傍の株数）: company_facts から自分で四半期を作る**並行の Extractor**。提出日の選び方（規則2）・YTD の差し引き・Q4 の逆算・株数の補完がすべて独自。**これが本物の二重**。

### 全銘柄の比較（EPS ANALYZER の `gaap_net_income` と Layer3 の四半期 `net_income`、2023-01〜、`step0_rule1_q4_compare.py`（段4a の後に削除。最後の版は 03d7df93c0^ にある））
82銘柄・1,230四半期を比べて **56 四半期が違う**（相対差 0.01% 超）。内訳:

| 型 | 銘柄・期 | 原因 |
|---|---|---|
| **EPS が誤り（基準の混在）** | **AVAV 2026-04-30（Q4）EPS −24.1M／Layer3 +63.2M**、AVAV 2026-01-31（Q3）EPS −156.6M／Layer3 −243.8M | AVAV は Q3 を 10-Q/A（2026-06-22 提出）で −156.6M→**−243.8M に訂正**（9か月累計 −241.0M→−328.3M）。10-K（2026-06-29）の通期は −265.1M。Layer3 は年次の提出日（06-29）に使えた Q1〜Q3 の最新（訂正後）で Q4 = −265.1−(−328.3) = **+63.2M**。EPS ANALYZER は Q3 を訂正前の −156.6M で持ち、Q4 を −24.1M と出しているので**訂正後の年次と訂正前の Q3 が混ざる**。Layer3 が正（一次資料: company_facts の `ProfitLoss`、10-Q Q3 2026-03-11 と 10-Q/A 2026-06-22 と 10-K 2026-06-29） |
| 訂正（recast）で EPS＝元の値・Layer3＝訂正後 | TSLA 2024-03（1,129→1,390）・DOCN 2023-03（−34.9→−16.4、10-Q/A 2023-08-11）・DELL 8四半期（親会社帰属の訂正）・RCAT 2024-03/-04 ほか | どちらも書類の値。Layer3 は「今の見方（最新の申告）」、EPS ANALYZER は「最初の申告」。TTM を組むときに年次と時点をそろえる必要があるのは Layer3 側の規則（`first_val`）で、EPS 側は無自覚に元の値を使っている |
| 丸め | CAT（±1M）・CRWV・CSGP・MSCI・SOUN（0.03〜0.3%） | 百万ドル単位の丸め（Layer3 は千単位を保持）。直近4四半期の実害なし |
| **RCAT 2024-04-30（Q4）EPS +2.0M／Layer3 −5.9M**（`q4_basis=latest`） | 時点が無い期の最新どうしの逆算。10-K（2024-08-08）の通期 −24.05M と Q1〜Q3 の訂正の前後が混ざる | 個別の確認が要る（一次資料: 10-K・10-Q 本文）。今は表示に出る古い期（2024）で、直近4四半期ではない |

### 一本化の形
EPS ANALYZER の `extract_quarterly_facts` のうち、**純利益・希薄化後株数・Q4・YTD差分・提出日の選び方**を `build_ticker_store`（Layer3）から読む形に替える（段A）。調整項目（SBC・減損等のタグ → `adjustments`）は Layer3 に無いものがあり、company_facts から取る部分を残す（段B）。段A だけで、規則1・規則2 の EPS 側・規則4 の EPS 側が同時に消える。
- 行数の見込み（未実装・見積もり）: `extract_quarterly_facts`（761行）のうち、YTD差分・Q4・株数の補完の部分（約300〜400行）が Layer3 の呼び出しに替わる。**−250〜−350行**、ただし Layer3 から読む部分に +60〜100行（出力の形を既存の `quarterly.json` に合わせる）。**純減 −150〜−300行**。
- `normalizer.py`（506行）は `implied_q4_value` を呼ぶだけで二重ではない。old の `normalized/` 経路（`update.py`・`tools/sim/regen_derived.py`・テスト4）を読む側の整理は**段2（古い経路の削除）**の対象。

## 2. 規則2 提出日の選び方

| 場所 | 形 | 判定 |
|---|---|---|
| `fact_selection.py:19` `select_latest_filed` | `max(candidates, key=filed)` | **正** |
| `layer3_builder.py:1031・1254`、`normalizer.py:168・431` | 同じ文（`max(pool, key=lambda x: x.get("filed",""))`）。layer3 と normalizer は同じコードのコピー | 呼び出しに替える。**値は変わらない** |
| `bs_lines.py:443`・`cf_lines.py:461`・`extract_key_facts.py`・`edgar_rss_monitor.py` | `max(..., key=filed)` | 同上（EPS・TAIL は別の層なので、呼び出し口を共通部品に） |
| `bs_lines.py:292` | `filed <= rec.filed` の条件で絞った後の最新 | **別の規則**（時点の絞り込み）。そのまま |
| `share_unit_fix.py:104` | `max(same, key=(filed, accn))`＝同着を accn で決める | **別の規則**（同着の決め方が違う）。`select_latest_filed` に `tie_break` の引数を足して呼ぶか、そのまま。判断が要る |
| `split_adjust.py:156` | 出所（source）ごとに最新を選び、出所どうしを比べる | **別の規則** |

- **全銘柄の試算**: 差し替えは意味が同じ（`max` の同着は先に出た方）なので、構成上 0 件。実装のときは `tools/sim/sim.py chain` の前後で 0 を確かめる（同着が実在するかは Layer3 の `first_filed` 同値で確認）。
- 行数: **−15〜−30行**（写し 9か所の1〜3行ずつ）。`normalizer.py` のコピー2か所は段2で一緒に消える。

## 3. 規則4 TTM

- **HypeCore** `hypecore.py:293`: 入力は Layer3 の四半期系列（`get_quarterly_series`）で、`rolling(4).sum()` で TTM を出す。`ttm_calculator` の TTM 系列（`common/sec_data/ttm/{T}_ttm_series.json`、flow の `revenue`・`net_income`・`operating_cash_flow`）と、**84銘柄・全期末で完全に一致**（差 0。比べられない 34 件は上場直後の期末で、4四半期が揃わない期）。→ `ttm_calculator` の系列を読む形にしても**値は変わらない**が、HypeCore は月次の補間をするため、置き換えの利得（行数 −3〜−5行）が小さい。**段2に入れず、分けて判断**（`rolling` は意味が自明で、二重の検出式の対象を `calc_ttm_series` の名前だけにすれば検出から外せる）。
- **EPS ANALYZER** `pipeline.py:402` `calculate_ttm`: EPS の4四半期の合計（純利益・調整額・株数）。規則1 の段A と同時に Layer3 の TTM（純利益）を使う形にする。最新の期末の純利益は 82銘柄とも `ttm_calculator` と 0.5% 以内。

## 4. 変化がある銘柄（一次資料での確認のまとめ）

直近4四半期に効く違いは **AVAV の1銘柄**（上記）。保有9銘柄（ADBE・APP・CELH・CRWV・NVDA・PLTR・SOFI・SOUN・TSLA）は、CRWV（−110.12 vs −110.0、0.1%）・SOUN（40.06 vs 40.09）の**丸め差だけ**で、基準の混在はない。古い期の 36 件（0.1% 超）は、訂正・上場直後の組み替えで、TTM の最新には入らない。RCAT 2024-04（Q4）と DOCN・DELL の古い期は、実装の STEP 1 で個別に本文を確かめる（今回は company_facts の提出日つきの値で原因の型までを確認）。

## 5. 段2（古い経路の削除）と一緒にやるもの・分けるもの

| 項目 | 値が変わるか | 段2 と一緒に | 理由 |
|---|---|---|---|
| 規則2 の写し→`select_latest_filed`（同着の別規則を除く） | 変わらない | **一緒に** | 付け替えだけ。sim 前後 0 |
| `normalizer.py` のコピー2か所・normalized/ 経路を読む側 | 変わらない | **一緒に** | 古い経路の削除そのもの |
| 規則4 HypeCore の `rolling(4)` | 変わらない | 分ける（任意） | 利得が小さい |
| 規則1・4 の EPS ANALYZER の段A（Layer3 を読む） | **変わる**（AVAV の Q3・Q4、古い期の訂正） | **分ける** | 計算方法の変更の手順（scope・印・読み合い）。EPS は表示と一過性費用の判定に入る |
| 規則1 の parser の Q4 の検査 | 変わらない | 段3（年次）の後 | parser の残りの項目の置き換えが済んでから |

実装の順の案は `DUPLICATE_RULES_STAGE6_STEP0.md` の末尾にまとめた（段2・段4・段6 の全体）。

## 6. 段4b の STEP 0: EPS に残る Q4 の逆算（2026-12-08、読み取りと試算だけ）

段4a の公開の後の kaihatsu（`833192d8f7`）で、`extract_key_facts.py` に残る2か所を調べた。試算は `.sim_out/s4b_*`（EPS）と `.sim_out/t4b_*`（TANUKI→HypeCore→TANUKI）。道具は scratchpad の写し（本番のコードは変えていない）。前の試算（`s4b_before`）は公開の純利益と差0。

### a. Layer3 に値が無いときの純利益の代わりの計算（`q4_net = annual_net - q1q3_sum`）

- 公開の四半期 2,739セルのうち逆算の Q4 は617。そのうち代わりの計算の値は **117セル・52銘柄**。
- 理由: **Layer3 の保持期間より古い期が114**、年次はあるのに Layer3 が Q4 を作らない期が3（AVAV・ESTC・RCAT の 2020-04-30。保持期間の端）。タグが無い・印で外れた、は0（印は値を外さない）。
- 参考: Q4 でない四半期でも Layer3 に無い期が474（60銘柄、すべて保持期間より古い）。これは逆算ではなく申告の値そのもの。
- 「欠け」にした場合: 117四半期が EPS から消える（52銘柄の quarterly・ttm・annual の古い所）。残る四半期の adjusted_eps も38セル・18銘柄で動く（DTA・偶発対価・デリバティブの調整が年度の他の四半期を見るため）。TANUKI の理論株価・判定の変化0（82銘柄）、`per_adjusted_ttm` が3銘柄で0.1以内。

### b. 調整項目の Q4（`q4_val = annual_val - ytd_9m_val` / `- q123_sum`）

- 公開の調整額のうち Q4 の期は1,254。Layer3 に同じ項目があるのは3つ（521セル）: 株式報酬費用497（一致376・Layer3に無い118・違う3）、のれん減損5（一致3・無い2）、偶発対価19（一致13・無い5・違う1）。残る733セル（無形資産償却費341・貸倒引当金134・リストラ126ほか）は Layer3 に項目が無い。無形資産償却費・減価償却費は Layer3 では D&A の合算で、同じ系列ではない。
- 違う4セル: COHR 2020-06・PLTR 2020-12・HON 2025-12（株式報酬費用）、ABBV 2020-12（偶発対価、丸め）。
- Layer3 の値を読む形には寄せられない（項目が足りない）。**逆算の関数 `q4_implied.implied_q4_value` を呼ぶ形には寄せられる**（年次と9か月累計〔か Q1〜Q3〕を同じ時点の値どうしにする規則。項目は問わない）。
- 寄せた場合（82銘柄）: adjusted_eps が10セル・8銘柄で変わる。理論株価・判定の変化0、`per_adjusted_ttm` は AVAV だけ 38.75→88.03。
- **今の値の誤り**: AVAV 2026-04-30 の のれん減損89,402,000 は二重計上（Q3 は 10-Q/A で 240,708,000、年度も 240,708,000 なので Q4 は0。今の計算は訂正前の累計 151,306,000 を引いている）。寄せると消える（adjusted_eps 2.93→1.49）。

### a も同じ関数を呼ぶ場合

欠けにせず a も `implied_q4_value` にすると、b と合わせて gaap_net_income 6セル・adjusted_eps 15セル（10銘柄の ttm）。四半期は消えない。理論株価・判定の変化0、`per_adjusted_ttm` は AVAV だけ。

### 案

1. a は代わりの計算を消して欠け、b は `implied_q4_value`。EPS の古い117四半期が消える。
2. **（勧め）** a も b も `implied_q4_value`。値の変化が小さく、四半期は消えない。AVAV の二重計上が直る。

どちらも計算方法の変更の手順（scope・印）に当たる。二重の規則の数は **5 のまま**（規則1 は parser.py と q4_implied.py の2ファイルが残る。parser 側の Q4 が無くなれば4）。行数は案1が数行の増減、案2が申告の履歴を作る部分で+30〜40行の見込み。


## 7. 段4b の実装（2026-12-08、ブランチ `eps-q4-stage4b`、未公開）

案2（チャット側の決定）。EPS の純利益の代わりの計算と調整項目の Q4 は `q4_implied.q4_from_facts`（中身は `implied_q4_value`）を呼ぶ。保持期間で切らない申告の履歴は `quarterly.period_entries`。株式数（加重平均）は調整項目の Q4 の対象から外した。

**parser 側の Q4 の逆算**: `parser.py::_tag_quarterly_corroboration` の1か所だけ。売上などの候補タグが「10-Q の単独四半期で裏付けられる年次値か」を見る判定（残差＝Q4相当が正で、四半期の平均の1.5倍以内）で、値は保存しない。同じ関数に寄せた（履歴を渡さないので年次 − 合計のまま）。84銘柄・30,045件の判定は前後で差0。

**試算（82銘柄、`.sim_out/s4b_before`→`s4b_impl`、`t4b_before`→`t4b_impl`）**: gaap_net_income・gaap_eps 6セル、adjusted_eps 15セル、10銘柄（AVAV・CELH・CIX・COHR・HON・LITE・RCAT・TDY・TER・TSLA）。四半期の数は同じ。TANUKI の理論株価・判定の変化0、`per_adjusted_ttm` は AVAV だけ 38.75→88.03。

**AVAV 2026-04 の のれん減損の根拠（原本）**: 10-K（0001104659-26-078906）の年間の減損は 240,708千ドル、10-Q/A（0001104659-26-076141）の第3四半期は3か月も9か月累計も 240,708千ドル（訂正の説明は「89,402千ドル過少だった」）。第4四半期は 240,708 − 240,708 = 0 なので、89,402千ドルは第3四半期に1回だけ入る。調整後 EPS 1.49 は、第4四半期にこの減損を足し戻さない値。

**二重の規則**: 5 → 4（規則1 は `q4_implied.py` だけ）。

**method_change の案**: `config/method_change.json` に `DUPLICATE-RULES-ZERO-EPIC-1-3`（理由「Q4の逆算を同じ時点の値どうしに（Layer3 と同じ関数）」、scope 10銘柄、`scripts/method_change_scope.py` で作った）。公開のときに `committed_at` を入れ直す。公開の後は EPS のワークフローを1回（続けて TANUKI が起動）。

