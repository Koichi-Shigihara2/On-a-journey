# リスクの印: 画面の担当（UI 共通化）への読み方のメモ

[[STONKS-DEFICIT-REALITY-EPIC-1]] ④ のデータの側（2026-12-17、ブランチ `filing-risk-marks-1`）。画面は作っていない。**参考表示だけ**で、判定・理論株価・funda・stage には入れない（`tests/test_risk_marks.py` で固定）。

## どこにあるか
`docs/common/risk_marks/{T}.json`（GitHub Pages から `…/common/risk_marks/SOUN.json`）。対象は STONKS SILO ∪ 保有・TAIL の27銘柄。ファイルが無い銘柄は「本文の保存が無い」（印なしではない）。週1の SEC_Data_Update が更新する。

## 読むキーと順番（この順に読めば足りる）
1. `latest_period`・`latest_filing_date` — どの 10-K・10-Q の状態か（見出しの「2026Q3 時点」）。無ければ表示しない
2. `latest` — `{going_concern, material_weakness, atm}` の今の状態（**一覧・カードの印はこれだけで足りる**）
   - `going_concern`: `none`／`doubt`（疑義あり。**警告**）／`alleviated`（疑義は解消と書いてある）／`unclear`（要確認。印にしない）
   - `material_weakness`: `none`／`identified`（内部統制の重要な欠陥を認めている。**警告**）／`remediated`（是正済み）
   - `atm`: `none`／`program`（市場で随時売る増資枠か売却の文がある。**注意**。金額は出さない）
3. `marks[]` — 保存にある期（直近8本）ごとの印。新しい順。1件は `kind`・`state`・`marked`（警告・注意に使うなら true）・`period`・`form`・`filing_date`・`accession`・`evidence`（原文の文を最大2つ）。**詳細の欄・ツールチップは `evidence` を原文のまま出す**（読む人が確かめられる。訳さない）
4. `periods_read` — 読んだ期。「直近8四半期のうち n 期」の表示や、印が付いた期が連続か（`marks` の `period` と突き合わせる）に使う
5. `proxy` — **DEF 14A（委任状。直近1本）の印**（2026-12-18、`rule_version` 2。ガバナンス。**参考表示**）。`proxy` が null の銘柄は DEF 14A の保存が無い。
   - `proxy.period`・`proxy.filing_date` — どの委任状か（見出しの「2026年の委任状」）
   - `proxy.latest` — `{related_party, family, voting_control}`（**一覧・カードの印はこれだけで足りる**）
     - `related_party`: `none`／`disclosed`（「関連当事者の取引」の節に、取引の語と金額のある文がある。**注意**。相手と額は `evidence` の原文）／`none_stated`（無いと書いてある。印にしない）
     - `family`: `none`／`disclosed`（役員・取締役の親族の雇用や取引。**注意**。例: 「CEO の兄弟が従業員」）
     - `voting_control`: `none`／`controlled`（controlled company、または1人・1組が議決権の50%以上。**注意**）／`concentrated`（議決権の30%以上。PLTR の Class F 49.999999% など）／`dual_class`（1株10票など票の違う種類。**情報**）
   - `proxy.marks[]` — 印ごとの `kind`・`state`・`marked`・`evidence`（原文の文、最大2つ）・`count`（related_party・family の該当文の数）・`top_voting_pct`（voting_control。文にある最大の割合）
   - 画面のひな形: カードには `related_party` の `count` と `evidence[0]` を1行、`voting_control` は状態の語（「議決権が集中」など）を添える。**金額の合計は出さない**（原文の金額を並べるだけ。相手の名前の取り出しは作っていない）
   - 規則の限界: 関連当事者は「関連当事者の取引」の節の中だけを読む（報酬の表を拾わないため）。節の見出しが特殊な銘柄は取りこぼす。S（SentinelOne）は表紙に2種類の株があるが、委任状に票の比が書かれていないので印が付かない

## 出さないもの・注意
- **金額は出ない**（ATM の残り・四半期の売却額は AI が要るので作っていない。`evidence` の原文を読む）
- **人員削減・再編は `risk_marks` に無い**。8-K の Item 2.05 は `docs/common/event_marks/{T}.json`（`events[]` の `code == "2.05"`）。同じ出来事を二重に出さない（STONKS・TAIL は両方を別の行として読む）
- 取りこぼし・誤りがある規則（正規表現）。画面には「参考。本文の該当文」と添える。`unclear` は印にしない
- 同じ印を `marked == true` の `marks` から件数にするときは、期が違うだけの同じ文を数えない（期ごとに1件）
- 今の本番の読み手は System Health の `[U] RiskMarks`（画面ができたらこのメモの順で読む。出力の一覧の「これから作る読み手」を更新する）

## 今の中身（2026-12-17。DEF 14A の印は末尾）
27銘柄中14銘柄に印（77件）。`latest` が警告・注意: CRWV（欠陥・ATM）・SOUN（欠陥・ATM）・NVDA（欠陥）・JOBY・RKLB・SITM（ATM）。疑義は ONDS（2024FY・2025Q1 に疑義、2025Q2 から解消）・RCAT（解消）が過去の期にあるだけで、今の期に疑義ありの銘柄は無い。

## DEF 14A の印の今の中身（2026-12-18、27銘柄）
- `voting_control`: 8銘柄。controlled＝APP・ASTS（88.31%）・NET（51%）、concentrated＝PLTR（Class F 49.999999%）、dual_class＝CRWV・GTLB・RBRK・SOUN
- `related_party`: 18銘柄に disclosed（金額と相手は原文）。`family`: 5銘柄（APP・CRWV・NVDA・SOFI・SOUN）

## リスク要因の見出しの変化と流動性の文（2026-12-18、`rule_version` 3。[[EXPECTATIONS-INVESTING-EPIC-1]] ③ 案A。AI なし・参考表示）
弱気の材料を、保存した本文から規則だけで取り出したもの。**判定・理論株価・funda・stage・RICE には入れない**（`risk_marks` を判定が読まないテストの対象のまま）。

6. `risk_factor_changes` — `{"10-K": {...}, "10-Q": {...}}`。各値は、最新の書類のリスク要因の見出しを**前の同じ種類の書類**（10-K は前の 10-K、10-Q は前の 10-Q）と比べた結果。比べられない（前の書類が無い・どちらかの節が1万字未満＝「大きな変更なし」の 10-Q）ときは `null`
   - `period`・`form`・`accession`・`filing_date` — 最新の書類、`vs_period`・`vs_accession` — 比べた前の書類
   - `titles`・`vs_titles` — 見出しの数（最新・前）。`new_count`・`removed_count` — 新しく出た・消えた見出しの数（全部数える）
   - `new[]`・`removed[]` — その見出しの原文（最大15件、英語）。**この2つを画面に出す**（AI の言い換えは無い）
   - 画面のひな形: カードに「新しいリスク要因 n件（2026FY 10-K、前の 10-K と比べて）」。開くと `new[]` を原文で。`removed[]` は薄く（言い回しの変更で消えたように見えるものが混ざる）
   - 規則の限界: ①見出し＝1行で終わる70〜320字の題名の文（「may・could・adversely」などを含むもの）。見出しでない文を拾うことがある ②言い回しを少し変えた見出し（類似度0.9未満）は「新しい」と「消えた」の両方に出る ③10-Q は変更点だけを書く会社が多く、27銘柄中13銘柄は比べられない（`null`）。10-K は25銘柄で比べられる（CRWV は前の 10-K が無い、RCAT は節が取れていない）
   - 件数の目安（27銘柄、10-K）: 新しい見出しの中央値 6件、0件が1銘柄、1〜5件が9、6〜15件が12、16件以上が3。件数だけで「悪化」と言わない（買収・規制の追記の年は多くなる）
7. `liquidity` — 最新の 10-K・10-Q の MD&A の流動性の文。`{period, form, accession, filing_date, count, sentences[]}`（`count` は該当文の全部、`sentences` は最大10）。文は「現金・債務・転換社債・ATM・疑義」などの語と数字を含むもの。「Refer to Item 7…」の参照の文は除く。MD&A が取れていない書類は `null`
   - 画面のひな形: 「流動性（MD&A、2026Q3）」の見出しの下に `sentences[0..2]` を原文で。金額を足し合わせない
8. `marks[].evidence` の並び（rule_version 3 で変更）— 弱点・疑義・枠そのものを述べた文を、語が出てくるだけの文より先にした（`evidence[0]` が一覧・カードの1行にそのまま使える）。ほかの形は変えていない

画面の約束（案B の AI の弱気の筋書きが入った後も同じ）: ①原文を出す ②「参考（規則で拾った）」と明示 ③判定・理論株価の隣に置くだけで混ぜない。置き場は TAIL の銘柄の詳細（保有）と STONKS（27）。

## 弱気の筋書き（案B。AI〔Grok〕の参考表示。2026-12-18、保有11銘柄）
置き場: `docs/common/ai_reference/bear_story/{T}.json`（保有銘柄だけ。無い銘柄は表示しない）。**AI が書いた文なので、判定・理論株価・funda・stage・RICE には混ぜない**（判定のコードは読まない。テストで固定）。置き場は TAIL の銘柄の詳細（保有）。

読むキーと順番:
1. `label` — 画面に必ず添える文言（「AI の要約・参考（判定・理論株価には入っていません）」）。`generated_at`・`docs`（どの書類を読んだか。`risk_factors`＝見出しの書類、`liquidity`＝流動性の文の書類）・`basis.period`（「2026Q3 の 10-Q 時点」の表示に使う）
2. `points[]` — 弱気の点（最大4。重い順）。1件は:
   - `title`・`why`（日本語。**2文まで**。プロンプト版2〔2026-12-18〕で `why` に ID・項目名は書かない指示。漏れても後処理が消して文として残す〔`id_in_why`〕）・`weight`（`大`／`中`／`小`）
   - `speculative` — true は推測の語（「示唆」「可能性」「おそれ」など）を含む点。**薄く出す**（例: 文字色を弱く、「推測を含む」の小さな札）。27%強の点が true（11銘柄 32点中 11点）
   - `evidence[]` — 根拠の**原文**。`id`・`kind`（`risk_factor_heading`／`new_risk_factor_heading`／`risk_mark`／`proxy_mark`／`event`／`liquidity`）・`text`（原文。英語のまま）・`source`（書類と期、または 8-K の日付）。**AI の `why` より原文を主役にして、折りたたみで出す**
   - `mitigating[]` — 和らげる材料（`point` と、その `evidence[]`）。**空のことが多い**（32点中4点だけ）。空のときは `no_mitigation_reason`（探した範囲の1文）を小さく出してよい
3. `dropped[]` — 検査で捨てた点（`title`・`reason`）。画面には出さない（デバッグ・System Health 用）。`insufficient`＝true なら材料が足りず点が無い（`reason`）
4. 「事実」と「推測」を混ぜない: `evidence` の `text` は事実（会社の書類の文）、`why` は AI の整理。見た目で分ける
5. 出さないもの: `usage`・`material_sha`・`dropped_mitigating`・`prompt_version`・`model`

**題名は呼ぶたびに揺れる**（同じ材料でも `title` の言い方が変わり、点の入れ替わりもある。試しでは題名の完全一致 1/10、根拠 ID の重なり約7割）。**根拠の原文（`evidence[].text`）を主に見せ、`title`・`why` は従にする**（題名を固定のラベル・並べ替えのキー・件数の集計・履歴の比較に使わない。点の数も「AI の参考」の目安で、増減を悪化・改善と読まない）。
`id_in_why` — true は `title`・`why` から、材料の ID（R1・E2 など）や「marked true」を**機械的に消した**ことの記録（後処理が消して文として残す。消した後に短い断片だけになる文は捨てる）。**ID を消した `why` をそのまま出してよい**（true でも隠さない。画面に ID の札は出さない）。`field_name_left` が true のときだけ（項目名 state・kind などが残った。まれ）`why` を出さず `title` と `evidence` だけにする。

画面の約束: ①「AI の要約・参考」と明示 ②各点に原文の根拠を折りたたみで ③判定・理論株価の隣に置くだけで混ぜない ④`risk_marks` の印・見出しの変化・流動性の文（規則で拾った事実）と並べるときは、事実の区画を先に、AI の区画を後に。
更新の時機: 保存の最新の 10-K・10-Q が変わったとき（TAIL RSS Monitor、平日 17:00 JST）だけ。`generated_at` が古くても書類が変わっていなければ正しい。
