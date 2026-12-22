# SEC-CHECK-LOGS-READER-1 STEP 0（読み取りだけ。2026-12-20）

## 0. 要点

- ログ4種は**全部 parser が書き、rcc の WARN だけが読む**（計算・画面・テストの本体は読まない。`tests/test_check41_registration_ng.py` は読まない〈BACKLOG の記述は不正確〉）。4検査とも WARN（非ブロッキング）。
- 役に立っているのは **CHECK-29（会計恒等式）だけ**。CHECK-22・23・24 は 7/17〜7/20 の新設時の検知（CRM・HON・COHR・NVDA など8銘柄）を最後に、直した不具合が無い。2026-10-01 以降の「検査が見つけて直した」commit は WARN-29 の APLD（12-12）だけ。
- 段7で parser を廃止すると**4つとも書き手が無くなる**。22・23・24 は parser の「年度バケツ」の概念そのものの衝突の記録で、Layer3（期末日で引く）に同じ現象が無い→捨ててよい。29 だけが Layer3 に移す価値がある。
- 案は2つ（§4）。**7c の中で検査を整理し、7d でファイル412本を消し、7e で parser の書き手を消す**のがよい（§5）。

## 1. 4種の記録（書き手・内容・読み手）

| ログ（`common/sec_data/data/{T}/`） | 書き手（`parser.py`） | 何を検査した記録か | rcc の読み手と判定 | 今の中身（103銘柄） |
|---|---|---|---|---|
| `fy_collision_log.json` | `_save_fy_collision_log`（3456行）。バケツ選びの `collisions_out` | 本人データ同士が同じ会計年度のバケツ（fy）に当たり、tie-break で解決した記録 | `_read_fy_collision_log`（2363行）→ **CHECK-22 / WARN-22**（3072行）: 1件でもあれば「fyキー競合」WARN | 8銘柄・193件（AVAV・CAKE・COHR・CRM・FICO・HON・NVDA・SMTC。決算期が4/30等の企業） |
| `fy_tag_mismatch_log.json` | `_save_fy_tag_mismatch_log`（3489行）。`fy_mismatches_out` | 採用した本人データの fy タグが年度バケツと食い違う記録（比較年度の再掲は 7/17 に対象外） | `_read_fy_tag_mismatch_log` → **CHECK-23 / WARN-23**（3091行） | 12銘柄・357件（ADSK・AVAV・CAKE・COHR・CRM・DELL・FICO・HON・MRVL・NVDA・SMTC・WMT。これも 4/30〜1月決算） |
| `fye_boundary_collision_log.json` | `_save_fye_boundary_collision_log`（3507行）。`boundary_collisions_out` | 決算期変更の境界年で、fy タグも end_date も違う2エントリが同じバケツで競合した記録 | `_read_fye_boundary_collision_log` → **CHECK-24 / WARN-24**（3109行） | 1銘柄・2件（RCAT。両方 override 済みで害なし） |
| `bs_identity_violations_log.json` | `_check_bs_identity_violations`（3793行）＋`_save_bs_identity_violations_log`（3854行）。許可リスト `_BS_IDENTITY_ALLOWLIST` 等（3581〜3790行） | 貸借対照表の資産＝負債＋純資産（＋NCI・一時的持分）が合わない期。NCI・一時的持分の加算で解消した期（resolved_by_extension）も記録 | `_read_bs_identity_violations_log` → **CHECK-29 / WARN-29**（3268行）: 解消していないものだけ | 48銘柄・133件。解消していないのは **BKNG 2011・2012 の2件**（差 3〜5%、構造的に対応不可として確定済み） |

4ファイル×103銘柄＝412ファイル・計 180.8 KB（0件でも毎回書く化石ファイル対策）。直近の gate（rcc）の WARN 233 のうち、この4検査は 22 行（WARN-22 が8・WARN-23 が12・WARN-24 が1・WARN-29 が1）。どれも「🆕未確認」の同じ銘柄が毎回出る固定のノイズで、増減しない。

## 2. 各検査が役に立ったか（git log・FINDINGS・BACKLOG）

| 検査 | 新設 | 検知して直した記録 | 2026-10-01 以降 | 判定 |
|---|---|---|---|---|
| CHECK-22（fyキー競合） | 2026-07-16（FY52WEEK-BUCKET-MISPLACE-1 の根本修正） | 新設時に CRM・FCX・CAKE・HON・COHR・AVAV・FICO・NVDA で実在を確認。以降、データを直したのは CRM の revenue/cogs の1件（9-12、`4f7608d291`） | 0件。重複エントリの非決定性の修正（7-20）だけ | **新設後ほぼ役に立っていない** |
| CHECK-23（fyタグ裏取り） | 2026-07-17（ARCH-DATA-1 ステージ3） | 新設時のノイズ 4,434件を is_own_data だけに絞り（7-17）、残りは「自動修正なし・裏取り検知」。直した不具合の記録は無い | 0件 | **一度も役に立っていない**（常に同じ12銘柄が出るだけ） |
| CHECK-24（決算期変更境界） | 2026-07-19（FYE-CHANGE-BOUNDARY-COLLISION-BLIND-1） | RCAT 型の予防的可視化。LITE・WST の2銘柄を一次情報で確認して「害なし」で確定（9-05） | 0件（APGE・WST の登録解除に名前が出るだけ） | **一度も役に立っていない**（害なしの確認だけ） |
| CHECK-29（会計恒等式） | 2026-08〜09（CHECK29-ACCOUNTING-IDENTITY-DETECTION-LAYER-1。新設日は未確認） | 当初23件を個別調査し、PLTR・CART（3件）・V・CELH・ASTS(2019) を全件解消（9-09〜9-10）、型D（次元つき）を ANOMALY-PATTERN-CATALOG-1 に。APLD の一時的持分を registry に登録して解消（12-12、`5952555f93`） | APLD（12-12） | **役に立っている**（新しい銘柄の取り込みの誤りを見つける唯一の恒等式の検査） |

rcc の実行ごとの履歴は保存していない（直近30回の件数は取れない）。4検査とも WARN のみで NG は設計上出ない。今日のゲート（12-20、最近のゲートでも同じ銘柄・同じ件数）で WARN は同じ22行が出続けており、「いつから出ているか」は新設時からの固定。常時出る固定のノイズは検知として働かない。

## 3. 段7で parser を廃止すると

段7c で書き手を Layer3 に替え、段7e で `parser.py` を消すと、4つとも書き手が無くなる。

| ログ・検査 | Layer3 側の同じ検査 | 分類 |
|---|---|---|
| fy_collision（22） | 無い。Layer3 の年次は期末日で引くので「同じ fy に2つの期末日」が起きない（段7a の `fiscal_label.py` は期末日からラベルを作る） | **捨ててよい**（parser のバケツの概念が無くなる） |
| fy_tag_mismatch（23） | `fiscal_label.determine_fiscal_year` が年度ラベルの規則の1か所で、年次ファイル 1,150・四半期 1,988 が規則どおり（段7a の試算）。fy タグとバケツの食い違いは起きる場が無い | **二重・捨ててよい** |
| fye_boundary（24） | `fiscal_label.is_boundary_collision`・`anchors_far_apart` が同じ判定（決算期変更の境界・アンカーが遠い）を持つ。RCAT は `own_override_is_safe` で解決済み | **二重・捨ててよい** |
| bs_identity（29） | **無い**。Layer3 は `_derive_total_liabilities`（資産−純資産−NCI の逆算、約2,100点で恒等式と0.5%以内に一致）を持つが、恒等式の検査はしない | **Layer3 に移す**（許可リスト・一時的持分の加算・registry の解消も一緒に） |

CHECK-29 を移すときの注意: 133件のうち131件は「NCI・一時的持分の加算で解消」の記録で、移した検査は拡張形（`_BS_IDENTITY_ALLOWLIST` 8タグ・`SUPERSEDES`・次元つきの registry）まで持たないと、131件が不成立として出て雑音になる。Layer3 に一時的持分の項目は無い（`minority_interest` に償還可能 NCI は入る）。

## 4. 案（2つ）

| | 案1: 4検査とも廃止 | 案2（推す）: 22・23・24 を廃止し、29 を Layer3 に移す |
|---|---|---|
| ファイル | 412本・180.8 KB を消す | 同じ412本を消す（ログは書かない。検査は company_facts から直接計算） |
| コード（概算） | rcc: 読み関数4つ約78行＋検査4つ約75行。parser: 保存関数3つ約80行・恒等式の約490行・バケツの出力の引数と追記（`collisions_out` 系 約45か所、7eで parser ごと消える）。テスト: `test_fy_collision_log_dedup.py` 89行＋`test_report_consistency_check.py` の約30か所。一覧: inventory の4行 | 同じ削除。ただし CHECK-29 の許可リスト・解消の規則（parser の約250行）を、rcc 側の検査（company_facts の同じ期末の資産・負債・純資産・許可リストの項目）に移す（新規で約100〜150行・テスト約40行） |
| 検査として失うもの | **恒等式の検査（WARN-29）**。BKNG 2011・2012 の既知2件のほか、新しい銘柄の取り込みの誤り（9月に PLTR・CART・CELH・ASTS を見つけた型）を見つけられなくなる | 22・23・24 だけ。固定のノイズ21行（WARN 233→212）が消える |
| 手間 | 小 | 中（許可リストの移植と、131件が出ないことの確認） |

どちらも、BACKLOG の「約 120〜180 行」は過小で、rcc だけで約150行、parser の保存関数だけで約80行、恒等式（parser）が約490行。`parser.py` の書き手側は 7e で parser ごと消えるので、7c〜7e より前にここだけ消しても行数は先に減るだけ（7e で重ねて減らない）。

## 5. 段7c〜7e のどこで一緒にやるか

- **7c（書き手を替え凍結を廃止）**: ここで parser の保存関数が呼ばれなくなる＝4つのログが更新されず古くなる。**検査の整理はここ**: 案2なら 22・23・24 の検査と読み関数を外し、29 を Layer3 の検査に差し替える（古いログを rcc が読み続けない）。7c の公開の前に済ませないと、rcc が古いログを新しい結果のように読む。
- **7d（データを消す）**: **ログ412本の削除はここ**（データの削除の段）。`inventory_layers.py` の4行・`output_inventory/` も同じ commit。
- **7e（parser.py を消す）**: parser 側の保存関数・恒等式の約490行・`collisions_out` 系は parser ごと消える。ここで追加の作業は無い。ただし 7c で 29 を移し終えていなければ、7e で恒等式の許可リストが消えて検査が永久に失われる。

SEC-CHECK-LOGS-READER-1 は、案が決まったら 7c の項目として BACKLOG の段7の線に束ねるのがよい（単独で先にやると、7c で書き手が替わるときにもう一度触る）。

## 5.1 決定と実装（2026-12-20）

**案2に決めた**: CHECK-22・23・24 を廃止、CHECK-29 は Layer3 側に移す（許可リストと解消の台帳ごと）。7c で実装した（`PARSER_LAYER3_STAGE7_STEP0.md` §7.2）。CHECK-29 の移し先は `bs_identity.py`（ログなし・company_facts から計算）。旧ログで解消済みの131件は、保持期間の外の古い年が落ちて107件になり、すべて「解消」に数えるのでノイズにならない。未解消は BKNG 2012 の1件。ログ412本の削除は 7d。

## 6. 再現

`git grep` で書き手・読み手を洗い、`glob` でログ412ファイルの中身を数えた（件数・銘柄・差の大きさ）。git log は `--grep` と `-S` で検査ごとの記録を見た。rcc の件数は直近のゲート（12-20、WARN 233）の出力から数えた。スクラッチパッドの `chk/cnt.py`。
