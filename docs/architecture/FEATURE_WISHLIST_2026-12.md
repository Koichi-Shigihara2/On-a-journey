# 機能の追加・改善の希望の一覧（2026-12-11。読み取りだけ）

範囲: BACKLOG.md（新機能・改善・表示の追加の型）・IDEAS_AND_WATCH.md・BACKLOG_DONE.md のうち、「完了」ではなく**他へ移した・保留にした・見送った**項目。
除いたもの: 不具合・調査・根治策・運用（例 TANUKI-PIPELINE-HANG-1・UNIVERSE-REBALANCE-2026Q4-1・SEC-COVER-MULTI-CLASS-STALE-1）、IDEAS の監視メモ（MARKETDATA-SELF-CANCEL-HTTP502-1・MARKETPULSE-CNBC-FEED-SLOW-1）、実装して完了した項目。
状態: 未着手／一部済み／保留（保留＝着手しないと決めた・見送った・条件待ち）。着手条件の多くは「BACKLOG が 0 件になった後」「公開と確認の行列の後」。

## A. BACKLOG.md（アクティブ）

| ID | 題 | 登録日 | 状態 | 関係する項目 |
|---|---|---|---|---|
| MARKETPULSE-MOVE-POSTMORTEM-EPIC-1 | 大きく動いた日（上昇・下落）の原因を事後に分析する | 2026-11-01 | 一部済み（段階1の調査と決定まで） | MARKETPULSE-REVIEW-EPIC-1 |
| STONKS-DEFICIT-REALITY-EPIC-1 | STONKS の判定を赤字企業の実態に合わせる（①資金の持ち ②黒字化 ③MD&A の本文の保存 ④開示本文の印） | 2026-11-22 | 一部済み（②は 12-01 に公開・確認済み。①③④は未着手） | DEFICIT-QUALITY-ADOPT-1・TANUKI-SHARES-SINGLE-SOURCE-1 |
| STONKS-PROFITABILITY-ADJUSTED-DISPLAY-1 | STONKS の黒字化の欄に、報告値と調整後の営業利益を並べる | 2026-11-28 | 未着手（表示だけ。②の確認の後） | STONKS-DEFICIT-REALITY-EPIC-1 |
| EPS-REVISION-OUTLOOK-MARK-1 | EPS 予想の改定を、見通しの悪化の印として画面とチェックリストに出す | 2026-11-28 | 未着手 | — |
| EXPECTATIONS-INVESTING-EPIC-1 | 市場が織り込んだ期待の逆算・コンセンサスとの差・弱気シナリオ | 2026-11-22 | 未着手（行列の後） | EVENT-RISK-UNMODELED-1 |
| FEAR-REGIME-CANDIDATE-SCREEN-1 | F&G が極端に低いときの候補を、質の高い成長株まで広げる | 2026-11-22 | 未着手 | — |
| EVENT-RISK-UNMODELED-1 | 経営体制・訴訟・規制の出来事を評価に入れる（調査から） | 2026-11-22 | 未着手（優先度 低） | EXPECTATIONS-INVESTING-EPIC-1 |
| BANK-ACL-MACRO-SIGNAL-1 | 銀行の貸倒引当金の増減を MACRO PULSE の先行指標にする（IDEAS の BANK-CREDIT-ALLOWANCE-OUTLOOK-1 を 2026-12-11 に統合） | 2026-11-22（統合元 2026-10-19） | 未着手 | — |
| MACROPULSE-INDICATOR-BACKTEST-1 | MACRO PULSE の指標ごとのバックテスト（景気後退・株価を先に示した指標はどれか） | 2026-12-11 | 未着手（登録のみ。原文は未確認） | MACROPULSE-RECESSION-SCORE-STEPS-1・MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1 |
| STAGE-V2-ROLLOUT-1 | HypeCore の stage の定義 v2 を並行計算し、1機能ずつ切り替える | 2026-10-14 | 一部済み（①並行計算を 2026-11-06 から記録中。②12か月の評価は 2027-11 ごろ。切り替えは評価の後） | HYPECORE-STAGE-TIMESCALE-1（済） |
| UNIVERSE-TWO-TIER-1 | 登録を2段に分ける（深く見る段＋広く浅く見る段） | 2026-11-22 | 未着手（設計から） | UNIVERSE-REBALANCE-2026Q4-1 |
| FED-POLICY-PAGE-1 | 政策金利の専用ページを新設し、MACRO PULSE の金利の見通しの表示を移す | 2026-11-27 | 未着手 | MARKETPULSE-REVIEW-EPIC-1 |
| MACROPULSE-RECESSION-SCORE-STEPS-1 | 景気後退リスクのスコアの段・説明のずれ・手入力の仕組みの整理 | 2026-11-27 | 一部済み（段の切り替わりは順4で実装済み。残りは未着手） | MARKETPULSE-REVIEW-EPIC-1 |
| MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1 | S&P500 の1日遅れと FRB の局面の判定の揺れ | 2026-11-22 | 未着手（型A・不具合寄り。機能の面は局面の判定の見直し） | — |

## B. IDEAS_AND_WATCH.md

| ID | 題 | 登録日 | 状態 | 関係する項目 |
|---|---|---|---|---|
| UI-STORY-REDESIGN-1 | 全体の画面を、MARKET PULSE を手本に、機能がストーリーとして分かる形に直す | 2026-10-19 | 未着手（下の「進み具合」） | OUTPUT-INVENTORY-CHECK-1（済）・NAV-MOBILE-1（済）・MACRO-PULSE-CONCEPT-SPLIT-1・MARKET-PULSE-NAV-SECTOR-VIEW-1 |
| MACRO-PULSE-CONCEPT-SPLIT-1 | MACRO PULSE を上から順に読める形に整理（目的ごとに画面を分けてもよい） | 2026-11-01 | 未着手 | UI-STORY-REDESIGN-1 |
| MARKET-PULSE-NAV-SECTOR-VIEW-1 | HOME・ナビの並びと、Market Pulse のセクター4象限の見やすさ | 2026-11-01 | 済（2026-12-16。①は UI-STORY 段階①、②③は `b4b290671b`） | UI-STORY-REDESIGN-1 |
| HUMAN-JUDGMENT-LOG-1 | Koichi の短期の見立てを記録し、システムの判定と 30・60・90 日後のリターンで比べる | 2026-11-06 | 未着手（アイデア） | — |
| STONKS-MOBILE-COLUMNS-1 | STONKS の一覧が、モバイル幅で3列しか見えず、横に動かせる手がかりが無い | 2026-10-10 | 未着手（対応案あり・実装しない） | — |
| EXTERNAL-TRIGGER-MARKETPULSE-RECHECK-1 | 外部起動の Worker の空き cron で Market Pulse の成功を確かめ、失敗なら再実行 | 2026-10-07 | 保留（着手前に決めること有り） | — |
| SEC-FILING-WATCH-WEEKDAY-1 | 平日に新しい 10-Q・10-K の提出を検知し、その銘柄だけ SEC を取って連鎖を回す | 2026-11-25 | 保留（入れないと決定。見直す条件を満たしたら BACKLOG に戻す） | EARNINGS-REFLECTION-LAG-1 |
| MARKETPULSE-SENTIMENT-BOUNDS-PIN-1 | センチメント指数の上下限の張り付きの見直し | 2026-11-27 | 保留（BACKLOG から移した・後回しの決定） | MARKETPULSE-REVIEW-EPIC-1 |
| SEGMENT-XBRL-GROWTH-EXPANSION-CANDIDATES-1 | セグメント別成長率（XBRL）の対象銘柄を、第2陣（手動設定済み）・第3陣（27銘柄）へ広げる | 2026-09-18 | 一部済み（第1陣7銘柄は実装済み。ADBE・CELH は対応不可と判明） | SEGMENT-KPI-NARRATIVE-EXTRACTION-FUTURE-IDEA-1 |
| DATA-JUMP-CHECK-NETINCOME-SBC-1 | 純利益・SBC の段差型の急変の検知（比率方式以外） | 2026-09-06 | 保留（優先度 低） | — |
| LAYER3-GA-STANDALONE-TAG-UNMAPPED-1 | Selling を抜いた G&A 単体のタグが Layer2 のどのフィールドにも対応していない | 2026-07-24 | 保留（2026-09-24 に「クローズ見送り」） | — |
| FUTURE-FEATURE-IDEAS-CATALOG-1 ①UX-FLOW-1 | 標準の利用フロー（画面間の動線）の設計 | 〜2026-07-01 | 保留（構想） | UI-STORY-REDESIGN-1 と重なる |
| 同 ②MULTI-1 | マルチバリュエーション表示（DCF・PEG・EV/Sales・RICE・HypeCore の並列スコアカード） | 2026-05-30 | 保留（一部は MULTIPLES 系で別に実装済み） | SCREENING-SIGNAL-INTEGRATION-EPIC-1（済） |
| 同 ③ARCH-1 | ボトルネック企業のプレミアム（NVDA・ASML 等）。α加算は廃止済みで設計し直し | 2026-04-12 | 保留 | ALPHA-REDESIGN-1（済・廃止） |
| 同 ④EVAL-2 | 期待値エンジン（サブポート戦略の期待値の統合） | — | 保留（構想中） | — |
| 同 ⑤DESIGN-8-3 | ワンクリックの銘柄登録〜更新（Discover は削除済みなので UI の置き場を作り直す） | — | 保留 | register_ticker.py（コマンドは済） |
| 同 ⑥DESIGN-8-4 | 指数採用候補の発掘（S&P500 昇格候補。Grok 検索案は方針と抵触） | — | 保留（実装保留） | — |
| 同 ⑦SPAC-SHELL-MAINTAINED-FIELDS-FREEZE-CONSIDERATION-1 | SPAC 由来の「維持したフィールド」の凍結の検討 | 2026-08-05 | 保留 | SPAC-SHELL-BS-ENTITY-MIXING-1（済） |
| 同 ⑧TANUKI-ROE-2 | デュポン分解の業種平均比較・潜在 ROE の試算 | — | 一部済み（DuPont パネルは 2026-06-26 に stock.html へ。比較・試算は未着手） | TANUKI-ROE-2-PARTIAL（済） |

## C. BACKLOG_DONE.md（完了の記録の中にある、見送り・保留・廃止の希望）

| ID | 題 | 登録日（または記録日） | 状態 | 関係する項目 |
|---|---|---|---|---|
| KPI-FETCHER-SEGMENT-SOURCE-ORPHANED-1 | セグメント KPI テーブルの機能（前提が誤り、残骸を撤去済み。新機能としての再設計は見送り中） | 2026-08-27 | 保留 | SEGMENT-KPI-NARRATIVE-EXTRACTION-FUTURE-IDEA-1 |
| MACRO-PULSE-THRESHOLD-PERCENTILE-1 | MACRO PULSE の段の境目を過去10年のパーセンタイルで決める方式 | 2026-10-04 | 保留（試算の結果、不採用。閾値の設計の見直しの材料として残す） | MACROPULSE-RECESSION-SCORE-STEPS-1 |
| MARKETDATA-DAILY-HISTORY-POLICY-1 の一部 | 日足の 2021 年より前の取り込み（10年分） | 2026-10-14 | 保留（運用に不要。定義 v2 の検証が際どいときだけ hypecore の 98 銘柄で一度） | STAGE-V2-ROLLOUT-1 |
| DESIGN-16 | Moomoo Skills Hub（情報検索・個別株ダイジェスト）の Discover への組み込み | 2026-07-10 | 保留（Discover は削除済み。設計の相談だけ済み） | DESIGN-8-3 |
| ANOMALY-PATTERN-CATALOG-1 | 異常データのパターンのカタログ化・登録時の照合の仕組み | 2026-09-23 | 保留（対応見送り。値による検知が2回失敗） | — |
| XBRL-UNIT-SCALE-MISMATCH-DETECTION-1 | 同じタグ・同じ期間で値が 10 のべき乗ずれる提出を検知する汎用チェック | 2026-09-23 | 保留（対応見送り） | LAYER2-SHARES-UNIT-THOUSANDS-1 |
| CASH-STI-YFINANCE-CROSSCHECK-1 | 現金＋短期投資の yfinance との突合（ゲート1の拡張） | — | 保留（調査し、実装は見送り） | — |
| QUALITY-GATES-EPIC-1 の 5・6 | JS の埋め込み閾値と Python の計算式の横断の突合／誤称禁止の機械検査 | 2026-08 | 保留（難しく見送り推奨と記録） | — |
| MARKETDATA-LAYER-CONSTRUCTION-1 の低優先度3件 | yfinance 統合層の残りの切り替え | 2026-08 | 保留（判断保留） | — |
| JOBY-BLADE-ACQUISITION-IMPACT-SCOPE-1 | JOBY の買収の影響の確認 | — | 保留（調査見送り・対応不要でクローズ） | — |
| FCF-CONVRATE-DESIGN-LIMIT-1 の残課題 | IOT・QBTS・RBRK・S・SOUN の Mature/SaaS 判定の保留 | — | 保留（判定の前提の見直し待ち） | FCF-DEFINITION-SINGLE-SOURCE-1（済） |
| CONFIG-LOAD-SILENT-FALLBACK-1 | 設定ファイル読み込み失敗時のサイレントなフォールバックの解消 | — | 一部済み（部分対応） | — |
| DESIGN-9 / RICE-2 | RIM モデル／CF_adj の Matrix 判定への組み込み | 2026-05-31／2026-06-25 | 廃止（実装しない。参考） | — |

## D. 指定の2項目の進み具合

**ROTCE と株価÷ROTCE（P/TBV）系の指標（登録 2026-10-10）**
- 済み: ROTCE-PTBV-1（取り込み・計算・表示。2026-10-10〜11 に完了）。Layer2・Layer3 に のれん・無形資産・優先株・非支配持分、`common/sec_data/rotce.py`（日次で再計算）、TANUKI SCORE の ROTCE×P/TBV の散布図、EPS Analyzer の個別ページの推移。目安は「自社の過去の四半期の分布」でのパーセンタイルで、直近の ROTCE が 0 以下は付けない（rotce_nonpositive）。判定（tanuki_score・funda・timing・matrix）には**入れない参考表示のまま**
- 済み: ROTCE-QUARTERLY-ANNUALIZED-1（四半期の年率に変更。会社発表を並べる）・PAGES-JEKYLL-UNDERSCORE-1（散布図が本番で出ない件）・ROTCE-TCE-COMPONENT-TAG-GAPS-1・ROTCE-PREFERRED-CONVERTIBLE-TAG-1（EXTERNAL-SOURCE-CHANGE-WATCH-1 に統合し、2026-11-05 に完了）・12-10 の TTM の窓の共通化（rotce・profitability）
- 決めて**実装しない**: 理論 P/TBV（(ROTCE−g)/(COE−g)）。調査で、乖離が ±50% に収まるのは計算できた 47 銘柄中 3 銘柄で、物差しにならない
- 残り（希望として）: 優先配当を純利益から引かない件（タグが無い四半期）。金融の判定への組み込みは TANUKI-FIN-2（SOFI 向けの FCFE は完了・参考表示専用）まで「参考外」のまま
- 目安の内訳（2026-10-10 の 98 銘柄）: 自社比割安 5・中立 28・自社比割高 4・判定なし 61

**UI-STORY-REDESIGN-1（登録 2026-10-19、IDEAS の中。優先度 低）**
- 実装は**未着手**（画面の作り直しのコミットは無い。手本を MARKET PULSE に決めた 2026-11-01 の記録だけ）
- 前提の状況: OUTPUT-INVENTORY-CHECK-1（R-A。11層の段階1〜3）は 2026-10-23 に完了＝着手条件の主な部分は満たした。NAV-MOBILE-1（ナビの折り返し）も完了。BACKLOG が 0 件になった後、という条件が残る
- 入力として溜まっているもの: HypeCore の「期待の正体」の定型文を銘柄ごとにするか（10-21）・TAIL のレビューで作って画面に出していない AI の文と品質の印（10-22）・Market Pulse の誰も読まない 48 キー（10-23）
- 同じ方向の別項目: MACRO-PULSE-CONCEPT-SPLIT-1（2026-11-01、未着手）・MARKET-PULSE-NAV-SECTOR-VIEW-1（2026-12-16 済）

## 件数

A 14件・B 19行（FUTURE-FEATURE-IDEAS-CATALOG-1 の ①〜⑧ を別の行にした分を含む。項目としては 12件）・C 13件。合計 46行（2026-12-11 に BANK-CREDIT-ALLOWANCE-OUTLOOK-1 を BANK-ACL-MACRO-SIGNAL-1 に統合し、MACROPULSE-INDICATOR-BACKTEST-1 を足した）。

## 決めた順番（2026-12-11）

| 順 | 作業 | 項目 |
|---|---|---|
| 0 | 先に直す（12-11 完了） | PORTFOLIO-PRICE-WEEKLY-STALE-1（保有の損益が実際より良く見える。STEP 0 は 12-11 に済み・`PORTFOLIO_PRICE_STEP0.md`） |
| 1 | 買い候補（前半） | UNIVERSE-TWO-TIER-1（登録の2段）→ FEAR-REGIME-CANDIDATE-SCREEN-1 → EPS-REVISION-OUTLOOK-MARK-1 → 登録（UNIVERSE-REBALANCE-2026Q4-1 の登録）→ HUMAN-JUDGMENT-LOG-1 |
| 1 | 買い候補（後半） | EXPECTATIONS-INVESTING-EPIC-1・EVENT-RISK-UNMODELED-1 |
| 1 | 画面全体の役割分担 | UI-STORY-REDESIGN-1 を1枚の設計として（MACRO-PULSE-CONCEPT-SPLIT-1・MARKET-PULSE-NAV-SECTOR-VIEW-1・FUTURE-FEATURE-IDEAS-CATALOG-1 ①UX-FLOW-1 もこの設計に入れる） |
| 2 | MACRO PULSE | MACROPULSE-INDICATOR-BACKTEST-1 → MACROPULSE-RECESSION-SCORE-STEPS-1（スコアの段）・MACROPULSE-DATA-LAG-AND-REGIME-DRIFT-1 → MACRO-PULSE-CONCEPT-SPLIT-1 → FED-POLICY-PAGE-1 → BANK-ACL-MACRO-SIGNAL-1 |
| 3 | Market Pulse | MARKETPULSE-MOVE-POSTMORTEM-EPIC-1・MARKET-PULSE-NAV-SECTOR-VIEW-1・MARKETPULSE-SENTIMENT-BOUNDS-PIN-1 ほか |
| 4 | STONKS | STONKS-DEFICIT-REALITY-EPIC-1 の残り（①③④）・STONKS-PROFITABILITY-ADJUSTED-DISPLAY-1・STONKS-MOBILE-COLUMNS-1 |

### 進み具合（2026-12-12 終業）

| 順 | 項目 | 状態 |
|---|---|---|
| 0 | PORTFOLIO-PRICE-WEEKLY-STALE-1 | 済（12-11） |
| 1 前半 | UNIVERSE-TWO-TIER-1 | 公開済み（12-11）・**確認待ち＝手順63**（12-13 の Weekly の後） |
| 1 前半 | FEAR-REGIME-CANDIDATE-SCREEN-1 | 公開済み（12-11）・**確認待ち＝手順64**（12-13・12-14） |
| 1 前半 | EPS-REVISION-OUTLOOK-MARK-1 | 公開済み（12-11）・評価は2027-02 の決算シーズンの後 |
| 1 前半 | 登録（UNIVERSE-REBALANCE-2026Q4-1） | 3回済（17銘柄・12-11〜12-12）。残りの登録は続く |
| 1 前半 | HUMAN-JUDGMENT-LOG-1 | 記録の仕組みは済。評価と画面は2027-01 上旬 |
| 1 後半 | EXPECTATIONS-INVESTING-EPIC-1 | STEP 0 済・決定済み（案A。`EXPECTATIONS_INVESTING_STEP0.md` §7）。実装は 12-14 の公開と、FCF 基準の印の後。EVENT-RISK-UNMODELED-1 は③と同じ取り方で一緒に（未着手） |
| 1 | UI-STORY-REDESIGN-1 | 設計済み・決定済み（案A。`UI_STORY_DESIGN.md` §8）。実装は 12-14 の公開の後 |
| 2 | MACROPULSE-INDICATOR-BACKTEST-1 | STEP 0 済・決定済み（`MACROPULSE_BACKTEST_STEP0.md` §11・§12 ALFRED の再試算）。**次は STEP 1**（成績の1行 → 合成スコアの成績 → 境目の見直し）。以降は表のとおり |
| 割り込み | instance-gap-ttm-reach-1（INSTANCE-GAP-ANY-AGE-1） | ブランチで実装・試算済み。**12-14 に公開** → 12-15 手順65 |
| 割り込み | TANUKI-FCF-BASE-SWING-1 | STEP 0 済・決定済み（印を参考表示に出す。`TANUKI_FCF_BASE_SWING_STEP0.md` §7）。12-14 の後・EXPECTATIONS ①の前 |

**次の順（12-12 時点）**: 12-13 手順63・64 → 12-14 instance-gap-ttm-reach-1 の公開 → 12-15 手順65 → FCF 基準の印 → MACRO PULSE のバックテスト STEP 1 ／ EXPECTATIONS ①／UI-STORY 案A（順は 12-14 の後に決める）。
