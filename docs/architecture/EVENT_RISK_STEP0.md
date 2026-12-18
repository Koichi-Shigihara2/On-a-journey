# EVENT-RISK-UNMODELED-1 — STEP 0（読み取りと試算だけ。2026-12-16。案を出して止める）

コード・データ・ワークフローは変えていない。対象は `docs/value-monitor/tanuki_valuation/data/tickers.json` の101銘柄、保有は `docs/portfolio/tail/data/positions_index.json` の11銘柄。期間は直近1年（提出日 2025-12-17〜2026-12-16）。

**取得**: 手元の `submissions.json` は `items`・`form` を持たない（accn → 報告期・提出日だけ）ので、この回は SEC の応答を `common/external_api.py` の `sec_get` で読んだ（連絡先は環境変数の定時と同じ設定。値は書かない）。submissions 101回と、本文の確認の約40回。応答は scratchpad にだけ置き、リポジトリに入れていない。

## 1. 既にあるもの（棚卸し）

| 信号 | 区分 | 今の書き手 → 置き場 | 読み手・画面 | 足りない所 |
|---|---|---|---|---|
| 内部統制の重要な欠陥 | **一部ある** | `src/tail/sec_ctrl_fetcher.py`（月曜）→ `docs/portfolio/tail/data/ctrl/{T}/` | TAIL の `detail.html`（Item 4）・`index.html`（OK/NG の印） | 保有の11銘柄だけ。**10-Q の Item 4 だけ**（10-K の Item 9A を読まないので、年次の後は次の10-Q まで出ない）。今は NVDA・SOUN・CRWV が「無効」 |
| 訴訟 | **一部ある** | `src/tail/sec_items_fetcher.py` → `docs/portfolio/tail/data/legal_proceedings/{T}/` | TAIL の `detail.html`（Item 3） | 冒頭2,000字だけ。NVDA・TSLA・SOUN・AVGO は「注記を見よ」の1〜2文しか残らない |
| リスク要因 | **一部ある** | 同上 → `risk_factors/{T}/` | TAIL の `detail.html`（Item 1A） | 冒頭2,000字だけ |
| 提出の遅れ | **一部ある** | `src/tail/edgar_rss_monitor.py`（平日）の期限超えの通知 → Discord | Discord（保有だけ） | **NT 10-K / NT 10-Q を見ていない**（期限の当日に出せば通知も出ない。NVDA がこの形） |
| 議決権の集中 | **一部ある** | `common/sec_data/instance_reader.py` → `common/sec_data/data/{T}/instance_facts.json`（種類株ごとの株数） | 株数の取得（`common/shares_base.py`） | 印にしていない。票数の比は持たない |
| 8-K の項目（役員の異動・監査法人の交代・訂正・破産・上場の基準） | **無い** | — | — | 8-K を読むのは `src/tail/text_kpi_extractor.py` の決算の添付（EX-99.1）だけ |
| 監査法人の交代 | **無い** | — | — | 8-K 4.01 で取れる |
| 過去の決算の訂正 | **無い** | — | — | 8-K 4.02 で取れる |
| 関連当事者取引 | **無い** | — | — | §3 |
| 経営陣・取締役の親族の参加 | **無い** | — | — | §3 |

submissions を読む所: `common/sec_data/fetcher.py::fetch_submissions`（週1の取得と保存。10-K/10-Q の accn と日付だけ残し、`items`・`form` は捨てる）、`common/sec_data/freshness.py`・`common/sec_data/source_watch.py`（その保存を使う）、`common/earnings_pending.py`（8-K 2.02 を使う設計だが、手元に `items` が無い）。TAIL は別に毎回直接読む（`edgar_rss_monitor.py` の2か所・`sec_ctrl_fetcher.py`・`text_kpi_extractor.py`・`xbrl_segment_fetcher.py`）。

**作る予定の設計との重なり**: `STONKS_DEFICIT_REALITY_STEP0.md` §6 の④（内部統制・人員削減〈8-K 2.05〉・事業継続の疑義・ATM、表示は STONKS と TAIL）と、`EXPECTATIONS_INVESTING_STEP0.md` §3 の③（8-K の印・本文の節）。8-K の `items` の保存と印は3つの項目で同じものなので、**1か所で作る**。

## 2. 8-K の印（101銘柄・直近1年、8-K は1,234件）

| 項目 | 内容 | 件数 | 銘柄数 | 保有で出た銘柄 |
|---|---|---:|---:|---|
| 1.03 | 破産 | 0 | 0 | — |
| 1.05 | 重大なサイバー事故 | 0 | 0 | — |
| 2.04 | 債務の期限の繰り上げ | 0 | 0 | — |
| 3.01 | 上場の基準の不適合 | 0 | 0 | — |
| 4.01 | 監査法人の交代 | 2 | 2 | ONDS（2026-01-20、監査法人の解任） |
| 4.02 | 過去の決算は信頼できない | 2 | 2 | —（AVAV・MPWR） |
| 2.05 | 撤退・人員削減の費用 | 12 | 11 | SOUN |
| 5.02 | 役員・取締役の異動と報酬 | **248** | **80** | ADBE・APP・AVGO・CELH・NVDA・ONDS・SOFI・SOUN |
| 1.01 | 重要な契約 | 154 | 62 | 6銘柄 |
| 3.02 | 未登録の株式の発行 | 96 | 28 | CRWV・ONDS・SOUN |
| 8.01 | その他の出来事 | 330 | 82 | 8銘柄 |

提出の遅れ: **NT 10-K は0件、NT 10-Q は1件（NVDA、2026-12-04）**。ほかに訂正の提出（10-K/A 3件・10-Q/A 3件）。

- **まれで意味のある印**: NT・4.01・4.02・2.05（と、出れば 1.03・3.01・1.05・2.04）。1年で101銘柄に17件なので、そのまま印にできる。
- **5.02 は項目だけでは使えない**: 80/101銘柄に出る（報酬の決定・取締役の選任も 5.02）。

### NVDA の11月の件は `items` で拾えるか
- **CEO の辞任は拾える**（8-K 2026-11-12、5.02）。ただし項目の番号だけでは、NVDA の年8件の 5.02 のほかの件（役員の退任の予告・取締役の増員・報酬の制度）と区別できない。
- 続きも 8-K と提出の形にある: 11-23（5.02、復職）→ 12-04 **NT 10-Q**（独立調査・行動規範と利益相反の違反・輸出規制の違反の有無の調査・重要な欠陥）→ 12-09（5.02、報酬の変更。辞任の理由を明記）・10-Q。
- **11/19 の輸出規則と集団訴訟は `items` では拾えない**（その日の 8-K が無い。訴訟は10-Q の注記、規則は会社の外の出来事）。
- 今の画面で出るのは、TAIL の内部統制「無効」（12-09 の10-Q を読んだ結果）だけ。辞任・調査・提出の遅れはどこにも出ない。

### 5.02 を CEO・CFO の交代に絞る試し（保有の29件、本文の正規表現）
「resign / step down / retire / interim ほか」と「Chief Executive / Financial Officer」が同じ文にある: **8件当たり**。正しい交代は NVDA 11-12、ADBE 06-11・09-08・12-01、SOUN 03-18、AVGO 04-02。NVDA 12-09 は11-11 の再掲。**誤り1**（SOUN 09-04: 新任者の経歴）。**取りこぼし2**（ADBE 03-12 の後任探しの発表、NVDA 11-23 の復職）。印の目安にはなるが、5.02 の一覧は印なしのものも残して見られる形にする。

## 3. ガバナンスの印の取り方

| 信号 | XBRL で | 測った結果 | 本文 |
|---|---|---|---|
| 関連当事者取引の額 | `RelatedParty…` 系 | companyfacts に期末 2025-09-30 以降の値があるのは **101銘柄中7**（タグ8種。`RelatedPartyTransactionAmountsOfTransaction` は DOCN・TSLA の2銘柄。保有は TSLA だけ） | companyfacts は次元（相手先）つきの値を落とすので下限の数。額と相手を出すには本文（委任状・10-K の注記） |
| 議決権の集中 | dei のクラス別の株数 | 保存済みの `instance_facts.json` で2種類以上は **22銘柄**（保有は APP・CRWV・PLTR・SOUN）。companyfacts に表紙の株数が無い提出だけ読むので、これも下限 | **票の比は本文**（DEF 14A の表。CRWV は CEO が議決権の38.70%、APP は合意で過半数の「controlled company」） |
| 監査法人の交代 | dei の `AuditorName`（文字）は companyfacts に入らない | 8-K 4.01 の2件で足りる | 不要 |
| 親族の参加 | 無い | 保有5社の DEF 14A で、4社に「family relationships」の文（CRWV は0件）。SOUN は「取締役・役員の間に親族関係は無い」と書いた次の文で「CEO の兄弟が従業員」と開示 | **本文が要る**（定型の文だけの正規表現では取りこぼす） |

直近1年の DEF 14A は101銘柄すべてにある（102件）。

**本文が要るもの（関連当事者取引の相手と額・親族・議決権の比）は `filing_text`（`common/filing_text/`〔これから作る・予定〕）ができてからに回す。** その時は対象の書類に **DEF 14A を足す**必要がある（STONKS ③ の設計は 10-K/10-Q の2節、EXPECTATIONS ③ は 10-K だけで、どちらにも入っていない）。

## 4. 置き場（参考表示。判定・理論株価・funda・RICE には入れない）

| 層（`UI_STORY_DESIGN.md`） | 画面 | 出すもの |
|---|---|---|
| ⑥保有の監視 | TAIL `index.html` | 印の有無（内部統制の OK/NG の隣に「出来事」） |
| ⑥保有の監視 | Discord（RSS Monitor の経路） | 保有銘柄の**新しい**出来事だけ |
| ⑤個別 | TAIL `detail.html` | 直近1年の出来事の一覧（日付・項目・SEC へのリンク） |
| ⑤個別 | VALUATION `stock.html` | 印がある銘柄だけ1行（保有以外の101銘柄にも出る唯一の場所） |
| ④候補 | SCORE・一覧 | 出さない |

PORTFOLIO の列は、出来事の印が使われるのを見てから決める。

## 5. 案（2つ）

### 案A（勧め）: 印の置き場を1つ作り、101銘柄に出す
- 書き手は `common/event_marks.py`〔これから作る・予定〕の1か所、置き場は `docs/common/event_marks/{T}.json`〔予定〕。材料は submissions の応答（form・items・提出日）と、内部統制は今の `ctrl/`（作り直さない）。
- **追加の取得**: 101銘柄は週1の SEC_Data_Update が取る応答に乗せて **0回**。保有11銘柄は平日の RSS Monitor で毎日読む（**1日11回**）。5.02 の本文は保有の新しい提出だけ（**年に約30回**）。
- 10-K の Item 9A を `sec_ctrl_fetcher.py` に足す（年に約11回）。
- **まとめられる既存のコード**: RSS Monitor の `get_filing_period`・`get_fiscal_year_end`（同じ URL を別々に読む）を1回の取得に、`sec_ctrl_fetcher.py` と `text_kpi_extractor.py` の「submissions から提出の一覧を取る」関数の写しを1つに。STONKS ④-3（8-K の `items` の保存）はこれで済み、別に作らない。
- **保有に効くか**: 効く。この1年なら NVDA（辞任・NT・復職）・ONDS（監査法人の解任）・SOUN（人員削減）が出る。保有は翌日、保有以外は最大1週間の遅れ。

### 案B: 保有だけ、TAIL に小さく出す
- RSS Monitor が保有11銘柄の submissions を毎日読み（1日11回）、NT・4.01・4.02・2.05・5.02 を TAIL の下の置き場〔予定〕に書いて、TAIL の画面と Discord に出す。本文は読まない（5.02 は印なしの一覧）。
- **まとめられる既存のコード**: RSS Monitor の中の取得だけ。
- **保有に効くか**: 効く。保有以外の90銘柄と VALUATION には出ない。後で101銘柄に広げる時は置き場を移すことになる。

### どちらでもやらないこと
関連当事者取引・親族・議決権の比（本文。§3）、集団訴訟の要約と会社の外の規制（10-Q の注記の本文か、ニュースの経路）。内部統制の印の新しい作り直し。

## 6. 決めること（Koichiさん）
1. 案A か案B か。
2. 5.02 は「CEO・CFO の交代らしいものに印、ほかは一覧だけ」でよいか（誤り・取りこぼしがある。§2）。
3. 保有銘柄の新しい出来事を Discord に送るか。
4. 本文が要る3つは `filing_text` の後に回し、その時に DEF 14A を対象に足してよいか。
5. 案A の場合、`earnings_pending` に 8-K 2.02 の日付を渡すか（今の印の出方が変わるので、別に決める）。

## 決定（2026-12-16）
§6 への答え。実装は `event-marks-1`、2026-12-16 に kaihatsu へ公開。
1. **案A**。規則は `common/event_marks.py` の1か所、置き場は `docs/common/event_marks/{T}.json`〔中身はまだ無い〕。submissions の取得は週1の SEC_Data_Update の応答に乗せ（追加 0 回）、保有銘柄は平日の RSS Monitor が読む。
2. 5.02 は**すべて一覧に出し、CEO・CFO の語の規則に当たったものだけに印**。本文は保有の新しい提出だけ読む。実装で語の規則に「reinstate（復職）」を足した（§2 の取りこぼし NVDA 11-23 が当たるようになる）。
3. 保有の**新しい印の出来事だけ Discord に1日1回**。公開日（2026-12-16）以後の提出で、提出から7日の内のものに限る（公開の初回に過去の出来事を送らない）。
4. 本文が要る3つ（関連当事者取引・親族・議決権の比）はこの実装に入れない。DEF 14A は filing_text（STONKS ③）を作るときに本文の保存の対象に足す（§6-4）。
5. `earnings_pending` に 8-K 2.02 の日付を渡すかは、`[[EARNINGS-PENDING-8K-202-1]]` に登録だけして実装しない。

内部統制は `sec_ctrl_fetcher.py` に 10-K の Item 9A を足した（10-K が 10-Q より新しい間）。STONKS ④-3（8-K の `items` の保存）はこの実装で済む。

### 5.02 の規則の既知の限界
- 誤り: SOUN 2026-09-04。新任者の経歴の文に語が当たって印が付く
- 取りこぼし: ADBE 2026-03-12。後任探しの発表は語に当たらない
- 印が無くても 5.02 は一覧に出るので、本文はリンクから確かめられる

### 試算（2026-12-16 の応答、101銘柄・直近1年）
一覧は `docs/architecture/EVENT_MARKS_TRIAL_2026-12-16.csv`（印のある出来事と、保有の印なしの 5.02）。
印は **26件・18銘柄**（2.05 が12、5.02 が9、4.01 が2、4.02 が2、NT 10-Q が1）。保有の印は12件（ADBE 3・NVDA 4・SOUN 3・AVGO 1・ONDS 1）。印なしの 5.02 は保有20件・ほか220件（ほかは本文を読んでいない）。

## 実装（2026-12-18、ブランチ `proxy-marks-1`。決定 §6-4 の本文の印）
- 規則は **`common/risk_marks.py` の1か所**（`marks_for_proxy`）。出来事の印〈`common/event_marks.py`〉でなく risk_marks にした理由: ①材料は提出の一覧でなく保存した本文の文（原文を `evidence` に残す形が risk_marks と同じ）②書き手は本文の保存の直後（SEC_Data_Update）で risk_marks と同じ ③System Health の読み手 [U]・UI のメモ（`RISK_MARKS_UI_MEMO.md`）が同じ置き場。出来事の印は 8-K の項目・提出日だけで作る。新しい置き場は作らない（`docs/common/risk_marks/{T}.json` の `proxy` に足した。`rule_version` 2）
- 印: `related_party`（「関連当事者の取引」の節の窓の中の、取引の語と金額のある文。報酬・業績・$120,000 の閾値の文は除く）・`family`（「〜の兄弟・息子・娘で、従業員・顧問」の文。「親族関係は無い」の定型文と定義の文は除く）・`voting_control`（controlled company／議決権50%以上＝controlled、30%以上＝concentrated、1株10票などの種類＝dual_class）
- 保存した27銘柄の DEF 14A での試算: 議決権 8銘柄（controlled＝APP・ASTS・NET、concentrated＝PLTR、dual_class＝CRWV・GTLB・RBRK・SOUN）、関連当事者 18銘柄、親族 5銘柄（APP・CRWV・NVDA・SOFI・SOUN）、印なし 7銘柄（ADBE・AVGO・ESTC・FROG・IONQ・RCAT・S。S は表紙に2種類の株があるが委任状に票の比が書かれていない）
- 既知の例との照合: 表紙に2種類以上の株がある27銘柄中9銘柄（APP・ASTS・CRWV・GTLB・NET・PLTR・RBRK・S・SOUN）のうち8銘柄に議決権の印（S だけ付かない。101銘柄で22の分は同じ割合）。関連当事者の XBRL がある銘柄（27銘柄中 RKLB・TSLA）は両方に関連当事者の印。親族は STEP 0 の例（SOUN の CEO の兄弟）が付く
- 判定・理論株価には入れない（tests/test_risk_marks.py の読み手の固定は変えず）。本番の読み手は System Health [U]（最新の DEF 14A まで作ってあるか・今ある印）。画面は `RISK_MARKS_UI_MEMO.md` の5を UI 共通化のチャットへ
