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

## 出さないもの・注意
- **金額は出ない**（ATM の残り・四半期の売却額は AI が要るので作っていない。`evidence` の原文を読む）
- **人員削減・再編は `risk_marks` に無い**。8-K の Item 2.05 は `docs/common/event_marks/{T}.json`（`events[]` の `code == "2.05"`）。同じ出来事を二重に出さない（STONKS・TAIL は両方を別の行として読む）
- 取りこぼし・誤りがある規則（正規表現）。画面には「参考。本文の該当文」と添える。`unclear` は印にしない
- 同じ印を `marked == true` の `marks` から件数にするときは、期が違うだけの同じ文を数えない（期ごとに1件）
- 今の本番の読み手は System Health の `[U] RiskMarks`（画面ができたらこのメモの順で読む。出力の一覧の「これから作る読み手」を更新する）

## 今の中身（2026-12-17）
27銘柄中14銘柄に印（77件）。`latest` が警告・注意: CRWV（欠陥・ATM）・SOUN（欠陥・ATM）・NVDA（欠陥）・JOBY・RKLB・SITM（ATM）。疑義は ONDS（2024FY・2025Q1 に疑義、2025Q2 から解消）・RCAT（解消）が過去の期にあるだけで、今の期に疑義ありの銘柄は無い。
