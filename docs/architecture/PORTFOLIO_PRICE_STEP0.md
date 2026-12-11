# PORTFOLIO-PRICE-WEEKLY-STALE-1 — STEP 0（読み取りだけ。2026-12-11。案を出して止める）

## 今の形（`src/portfolio/snapshot.py`）
- 株価: `docs/value-monitor/hypecore/data/{T}_poc.json` の `monthly[-1].price`。HypeCore は週1回（日曜の SEC Data の連鎖＋月曜の安全網）なので、**最新でも数日〜1週間前の値**。取れない銘柄は 0
- ドル円: Market Pulse の `latest.json` の `indicators.ドル円.value`。無ければ **150.0 を黙って使う**（`or 150.0`）。history.json の現在の188件では 150.0 は0件（11-22 以降は 160 台が入っている）。ただし欠けたときの形が無い
- 株価の日付は保存しない（`positions[T] = {shares, cost, value, price}`）。画面（`docs/portfolio/index.html`）の損益の表示・保有の評価額は `tanukiMap[tk].components.current_price`（TANUKI の `current_price`＝`common/market_data/daily` の最新の終値）を既に読んでいる。history.json は**推移のグラフ（総資産・評価損益の線）だけ**に使われる（`HIST_PATH`、`snaps.map(date)`）
- 実行: `TANUKI_Score_Update.yml` の「Portfolio snapshot」だけ（毎日。`git add docs/portfolio/data/history.json`）

## 読み手と影響の範囲
- `history.json` の読み手: portfolio/index.html（推移のグラフ）だけ。書き手は snapshot.py だけ。出力の一覧（`inventory_layers.py`）にも載っている
- HypeCore の `monthly[-1].price` を株価の元にしている他の読み手: **snapshot.py だけ**（pipeline.py:3955 は同じ値を `hypecore` ブロックの表示用にコピーするだけ。計算には使わない。hypecore.py:1160 は自分の表示）。つまり snapshot.py の取得元を替えても、他の読み手は動かない
- 株価の元を `common/market_data/daily`（`reader.get_latest_price`、暫定の足は `_provisional`）に替えると、TANUKI の `current_price` と**同じ元**になり、画面の損益とグラフの終端が一致する
- ドル円: `common/market_data/daily` の JPY=X のファイルに日次の終値がある（2021-01〜、直近 12-10 の 161.65。暫定の足あり）。Market Pulse の値（日中の暫定）と別の元になるので、どちらを正にするかの決めが要る

## history.json の過去分
- 188スナップショット（2026-05-23〜12-11）。各日の保有株数（`positions[T].shares`）で、その日以前の最新の終値に直した評価額を試算（読み取り）: **144件で株式評価額が ±1% を超えて違う**（例 12-10: 保存 153,032 → 終値 147,498 ドル、−3.6%）。最長22日間、同じ株価のまま
- 過去分を直せる（daily は 2021〜、保有株数は各行に残っている）が、**現金・取得額・ドル円は行にある値のまま**で直すのは株価と評価額・損益だけ。ドル円は JPY=X の同日の終値に直すこともできる
- 注意: 保有株数は各日の `positions` の値で、portfolio.json の今の値ではない（取引の履歴は持たない）。ONDS・AVGO（12-11 に足した）は過去の行に無いので影響なし

## 案（決めてほしいこと）
1. **株価の取得元**: `common/market_data/daily` の終値（`get_latest_price`）。暫定の足（`_provisional`）のときは1つ前の確定の足にするか、暫定でも使うか（Daily は米国の引けの後に確定する）→ 案: **確定の足だけ**
2. **株価の日付**: `positions[T].price_date` を保存し、スナップショットに `price_date`（最も古い銘柄の日付）と `stale_days` を入れる。画面は、株価の日付がスナップショットの日付より2営業日以上古いときだけ注記を出す。欠けた銘柄は `price: null`・`price_missing: [T…]` とし、0 で評価しない
3. **ドル円**: 元を `JPY=X` の最新の確定の終値にし、`usdjpy_date` を保存。取れなければ **150.0 をやめて**、`usdjpy: null`・円建ての項目を null（`total_*_jpy`）にして、画面は円の欄に「取得できず」を出す（前日の値で埋めない）。Market Pulse の値は使わない（元を1つに）
4. **過去分**: 株価・評価額・損益の列を終値で直す（スクリプト1つ、`--dry-run` で前後を出す）。直す・直さないは Koichi の判断（直すと推移のグラフの形が変わる。損益 +37% の山は実際より高かった）。ドル円も同日の終値に直す案
5. 公開の手順: 方法の変更（method_change）ではなく Portfolio の表示。前後の試算（今日・直近の10件）と画面の目視、TANUKI_Score_Update を手で1回。Market Data Daily は動かさない

## テスト案
- 取得元が daily（暫定は使わない・欠けは null）・株価の日付の保存・ドル円の欠けで 150.0 を使わない・過去分の修正スクリプトの dry-run が行を変えない
