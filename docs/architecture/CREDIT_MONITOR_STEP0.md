# クレジット監視（金利画面の区画「金利とクレジット」）STEP 0 と実装の記録

- 設計書（Claude Doc）: https://claude.ai/artifact/Q5Qq4YjYxv3StyJz91nduV （2026-12-13）
- 決定（2026-12-13 Koichi）: 専用画面ではなく金利画面の区画にする／役目は「先回り」ではなく「危険度の確認」／格付け別の保存は 12-14 の公開の後に始める／MACRO PULSE の HY の表示はこの区画に寄せる／有料の CDS は取らず、個別企業の信用悪化は倒産距離と SEC の届け出で見る。
- 実装: 2026-12-25〜。保存（series_meta.json に 6 系列）は kaihatsu a2a6e61fc7、初回の全期間取得は Actions run 51726787163。

## 検証（1997〜2026年、週次）

- データ: FRED `BAMLH0A0HYM2`（common/macro_data/series に 1996-12〜）、S&P500 は Yahoo `^GSPC`。
- HY の 13 週 +1.0 以上: 13 週以内に S&P500 −10% は 33%（15 回、26 週あけて数える）。全部の週では 13%。
- 株が高値圏（52 週高値の 95% 以上）のうちに HY が 52 週の最低から +0.4: 14 回で 0%（前もって点いたのは 2007 年だけ）。
- 水準は 6% 未満の区切り（3.5・4.5）で差が無い。6〜8% で 17%、8% 超で 36%（週の割合）。
- HYG の週次の変化と HY の変化の相関は −0.81〜−0.88（2007〜）。HYG÷IEF なら −0.87〜−0.93 だが IEF は未取得。
- 試算の道具と結果: プロジェクトの共有フォルダ credit-backtest/（bt1〜bt4、results.txt）。

## 段（src/market/rates/credit_monitor.py）

| 段 | 条件（どれか1つ） | その段にいた週 | 13 週以内に −10% |
|---|---|---|---|
| 危機 | 水準 8% 超 | 13% | 34% |
| 警戒 | 13 週で +1.0 以上、または 水準 6% 超 | 23% | 16% |
| 注意 | 4 週で +0.5 以上、または 52 週の最低から +0.5 以上 | 30% | 10% |
| 平常 | 上のどれにも当たらない | 34% | 7% |

- 段を下げるのは条件が外れて 4 週続いてから（直近 4 週の最も高い段）。
- 設計書の案の「52 週の最低の 1.25 倍以上」は警戒から外した（実装時の確かめ）: 低い水準の小さな動きで当たり、警戒にいる週が 40% に増え、その後の下げの割合が 13.5%（平常 6.7%）まで薄まった。外すと 15.9%。
- 落ち着き始め（参考）: 26 週の最高が 5.5% 超で、そこから 25% 以上縮んだ（9 回中 7 回で半年後に上昇。外れ 2002-03・2022-08）。
- 低い格付けから（添え書き）: CCC の 13 週の広がりが BB の 3 倍以上。格付け別は 2023-12〜 しか無く未検証。

## 出力

- `docs/market-monitor/rates/data/credit.json`（Macro_Data_Update の「Build rates credit data」が毎日作る）。画面は `docs/market-monitor/rates/index.html` の `#credit`。

## 個別企業（src/market/rates/credit_single.py）

- 対象: 決算の normalized がある深い段の全社（いま112社）。保有の有無はファイルに書かない（金利画面は鍵なしで見える）。
- 倒産距離（Bharath-Shumway の単純版）: E＝終値×株数（SharesBasic、無ければ SharesDiluted）、F＝流動負債＋0.5×固定負債（負債＝総資産−純資産）、σE＝252営業日の年率の振れ、σD＝0.05＋0.25σE、μ＝1年の株価の変化（−90%〜+100%）。週ごと（金曜の週の最後の終値）。
- 要注意: F÷E ≥ 0.5 で、倒産距離 < 1.5、または 26週で 2 以上下がって 2.5 未満。事業継続の疑義（docs/common/risk_marks の latest.going_concern = doubt）と 8-K 1.03（docs/common/event_marks）も要注意。3.01・4.02・NT 10-K/10-Q は届出の印として並べるだけ。
- F÷E ≥ 0.5 の線は推測: 検証で事前に点いた事例は F/E 1.4 以上。深い段は振れの大きい成長株が多く、線が無いと借金の小さい会社（例: SOUN F/E 0.34 で倒産距離 0.76）が点く。
- 判定しない: 金融（config/sector_master.json の financial）、決算の数字・株価（252営業日）が足りない、株数の提出が400日より古い、株数の最後の提出の後に株式分割（config/split_history.yaml）。26週の中に分割があれば26週の変化は使わない。
- 検証: 14社で11社が事前に 1.5 未満、健全な大型27社で 1.5 未満の週は約1.5%（credit-backtest/results_single_name.txt。株価は Yahoo、負債は SEC companyfacts で計算。本番は保存済みの normalized と daily で計算するので、値は少し違う）。弱っていく型（BA 10週前・OXY 18週前）は先行、急な事故（コロナのクルーズ・INTC）は当日。
- 出力: `docs/market-monitor/rates/data/credit_single.json`（Macro_Data_Update の「Build rates single-name credit data」が毎日作る）。画面は `#credit` の「個別企業の信用の弱り」。

## これから

- 8-K 2.04（債務の期限の前倒し）を出来事の印（common/event_marks.py の ITEM_LABELS）に足すか（別の仕組みの変更。本人に確認）。
- PORTFOLIO の帯に、保有のうち要注意の数を出す（PORTFOLIO 側で credit_single.json と保有を突き合わせる）。
- MACRO PULSE の HY の表示をこの区画へ寄せる（MACRO PULSE 側の変更）。
