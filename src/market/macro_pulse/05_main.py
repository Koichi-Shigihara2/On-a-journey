"""
MACRO PULSE — Economic Indicators Auto-Update  v6.0
====================================================
変更点 (v5.0 → v6.0):
  [スキーマ刷新]
    - 05_economic_history.csv → 05_events.csv に移行
    - イベント単位での記録（event_id = {indicator_slug}_{release_date}）
    - 金融環境スナップショット（regime, ff_rate, yc_10y2y, hy_spread, vix, cuts_implied）を同時保存
    - S&P500 t0/t1/t5/t10/t20 と変化率を後から自動補完

  [監視指標]
    手入力:  ISM製造業PMI, ISM非製造業PMI
    FRED自動: NFP, 失業保険4週MA, ミシガン1Y/5Yインフレ期待, CB消費者信頼感,
              住宅建築許可, 10Y-2Yカーブ, HYスプレッド, VIX

  [Discord リマインダー]
    --remind フラグ: 当日発表予定の手入力指標を Discord に通知

  [市場反応自動補完]
    --fill-returns フラグ: sp500_t1/t5/t10/t20 と ret_* を後から補完

  [後方互換]
    --update-schedule, --recalc は引き続き動作
"""

import os, sys, time, json, logging, argparse, traceback, re
from datetime import datetime, timedelta, date, timezone
from io import StringIO
from zoneinfo import ZoneInfo

import pandas as pd
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s,%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ============================================================
# 出力先を docs/market-monitor/macro-pulse/data/ に変更
# ============================================================
import pathlib
_SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
_REPO_ROOT = _SCRIPT_DIR.parent.parent.parent
BASE_DATA_DIR = str(_REPO_ROOT / "docs" / "market-monitor" / "macro-pulse" / "data")

EVENTS_PATH      = os.path.join(BASE_DATA_DIR, "05_events.csv")
SCHEDULE_PATH    = os.path.join(BASE_DATA_DIR, "05_indicator_schedule.csv")
FED_CONTEXT_PATH = os.path.join(BASE_DATA_DIR, "05_fed_context.csv")
WEEKLY_ANALYSIS_PATH = os.path.join(BASE_DATA_DIR, "05_weekly_analysis.csv")
LIQUIDITY_PATH   = os.path.join(BASE_DATA_DIR, "05_liquidity.csv")

# common/macro_data - MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替
# （2026-08-12）: FRED系列取得をcommon.macro_data.reader経由に切替。
# collect_and_send.py等と同じHAS_MACRO_DATAガード・二段構えsys.path
# 解決パターンを踏襲する（本ファイルは`python src/market/macro_pulse/
# 05_main.py`で直接実行されるためリポジトリルートがsys.pathに含まれ
# ない。_REPO_ROOTは上で既に計算済みのため流用する）。
HAS_MACRO_DATA = False
_md_reader = None

try:
    _repo_root_str = str(_REPO_ROOT)
    if _repo_root_str not in sys.path:
        sys.path.insert(0, _repo_root_str)
    from common.macro_data import reader as _md_reader
    HAS_MACRO_DATA = True
except Exception:
    pass

if not HAS_MACRO_DATA:
    try:
        _github_workspace = os.environ.get("GITHUB_WORKSPACE", "")
        if _github_workspace and _github_workspace not in sys.path:
            sys.path.insert(0, _github_workspace)
        from common.macro_data import reader as _md_reader
        HAS_MACRO_DATA = True
    except Exception:
        pass

# 連邦の祝日・営業日（経済指標の公表の予定用。NYSEの休場日ではない）は common/market_data/calendar_universe.py
# （[[MARKET-CALENDAR-UNIVERSE-UNIFY-1]]、2026-10-23に us_holidays・us_business_days_add から移した。規則は同じ）
# 市場の日付（t+N の終値の日）は NYSE の取引日で数える（nyse_trading_days_add。[[COMMON-PATH-GUARD-1]]、2026-11-03）
from common.market_data.calendar_universe import nyse_trading_days_add, previous_us_federal_business_day  # noqa: E402
# 外部APIの呼び出し（Grok・FRED・FRB。再試行・タイムアウト・ログ）は common/external_api.py（[[EXTERNAL-API-CLIENT-UNIFY-1]]、2026-10-24）
from common.external_api import GROK_UNAVAILABLE_TEXT, ExternalApiError, fred_get, frb_get, grok_text, web_get  # noqa: E402
# FOMCの予定のページの読み取りと、取れた回の結果のキャッシュ（予備。[[EXTERNAL-SOURCE-CHANGE-WATCH-1]] A2、2026-11-04）
from common.macro_data import fomc_calendar as _fomc_cal  # noqa: E402
# [[GROK-MODEL-PRICE-1]]: grok-3-mini/grok-3は実際にはgrok-4.3へ自動ルーティングされ、grok-2-1212は廃止済み。実際に応答する現行モデル名
GROK_MODEL = "grok-4.3"

# ─────────────────────────────────────────────────────────────────
#  カラム定義
# ─────────────────────────────────────────────────────────────────
EVENTS_COLUMNS = [
    "event_id", "indicator", "release_date",
    "actual", "consensus", "surprise",
    "regime", "ff_rate", "yc_10y2y", "hy_spread", "vix", "cuts_implied",
    "sp500_t0", "sp500_t1", "sp500_t5", "sp500_t10", "sp500_t20",
    # surprise_pct・ret_t1/5/10/20・analysis は誰も読まないため2026-10-23に消した（R-A MACRO PULSEの段階2。
    # surprise・sp500_t*・actual・consensus から作り直せる。analysis は全行が空だった）
    "forecast_source", "data_source", "updated_at",
    # [[MACRO-PULSE-HISTORY-IMPORT-UPDATED-AT-1]]（2026-10-04 M-3）: その値が公開されて使えるようになった時刻（UTC、
    # 'YYYY-MM-DDTHH:MM:SSZ'）と、その根拠（written=実行が書いた時刻 / alfred=ALFREDの初回公表日 / estimated=公表の遅れから推定）。
    # 先読み除外はupdated_at（最後に書き直した時刻）ではなくこれを使う
    "known_at", "known_at_source",
    # [[MACRO-PULSE-REVISION-NOT-APPLIED-1]]（2026-10-04 M-3 STEP 2）: actualは初回公表の値。後からの改定値と、それを
    # 書いた時刻（UTC）。計算日の時点でrevised_atを過ぎていればrevised_actualを使う。途中の改定は持たず、最新の改定値だけを持つ近似
    "revised_actual", "revised_at",
    # [[MACRO-PULSE-TICKER-SP500-NO-ASOF-1]]（2026-10-04 M-3 STEP 5）: sp500_t0が何日の終値か（'YYYY-MM-DD'）。分からなければ空
    "sp500_t0_asof",
]

SCHEDULE_COLUMNS = [
    "indicator", "release_date", "fred_id", "input_method", "consensus", "actual", "status",
]

FED_CONTEXT_COLUMNS = [
    "record_date", "fomc_date", "regime",
    "dominant_concern", "dominant_label",
    "ff_current", "zq_ticker", "zq_price", "zq_rate",
    "cuts_implied", "ai_reason", "regime_source", "updated_at",
]

WEEKLY_ANALYSIS_COLUMNS = [
    "analysis_date", "score", "phase",
    "summary", "factor_analysis", "watchpoints",
    "indicator_comments", "indicator_deltas",
    "score_change_1w", "score_change_1m",
    "surprise_alerts",
    "model", "updated_at",
    "basis",   # 判定の基準の版（STEP_RULES_BASIS。空＝旧基準）。画面のグラフに、基準を変えた日の線を引く
]

# ─────────────────────────────────────────────────────────────────
#  DESIGN-13: マクロサプライズ検知
# ─────────────────────────────────────────────────────────────────
_SURPRISE_CATEGORIES = {
    "NFP":                              "雇用",
    "Initial Claims 4W MA":            "雇用",
    "Sahm Rule Recession Indicator":   "雇用",
    "Michigan Inflation 1Y":           "インフレ",
    "Michigan Inflation 5Y":           "インフレ",
    "Michigan Consumer Sentiment":     "景気",
    "Philadelphia Fed Manufacturing":  "景気",
    "Chicago Fed National Activity":   "景気",
    "Building Permits":                "景気",
}

# 上昇が悪化方向の指標
_INVERSE_INDICATORS = {
    "Initial Claims 4W MA",
    "Michigan Inflation 1Y",
    "Michigan Inflation 5Y",
    "Sahm Rule Recession Indicator",
}

# 「サプライズ」とみなす前回比の閾値（絶対値）
_SURPRISE_THRESHOLDS = {
    "NFP":                             50_000,  # 5万人
    "Initial Claims 4W MA":            20_000,  # 2万件
    "Sahm Rule Recession Indicator":    0.20,   # 0.2pp
    "Michigan Inflation 1Y":            0.30,   # 0.3pp
    "Michigan Inflation 5Y":            0.30,   # 0.3pp
    "Michigan Consumer Sentiment":      8.0,    # 8pt
    "Philadelphia Fed Manufacturing":  10.0,    # 10pt
    "Chicago Fed National Activity":    0.30,   # 0.3pt
    "Building Permits":               100.0,    # 10万件（単位: 千件）
}


# 前回比を取る2行の間隔の上限（日）。これを超える行同士は連続する発表ではないため比べない
_SURPRISE_MAX_GAP_DAYS_WEEKLY = 10
_SURPRISE_MAX_GAP_DAYS_MONTHLY = 45


def detect_macro_surprises(events: pd.DataFrame, lookback_days: int = 60) -> list[str]:
    """
    DESIGN-13: 経済指標の前回比急変を検知してアラート文字列リストを返す。

    戻り値: セミコロン区切りで weekly_analysis.csv に保存するリスト要素。
    例: ["[雇用] NFP: -75,000人 ↓ 急悪化（前回250000→最新175000）",
         "[複合景気サプライズ] 景気系指標が複数同時悪化: Philly Fed, CFNAI"]
    """
    _DAILY = {'Yield Curve 10Y-2Y', 'HY Spread', 'VIX', 'Michigan Inflation 5Y'}
    today = date.today()
    cutoff = (today - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    today_str = today.strftime("%Y-%m-%d")

    recent = events[
        (events["release_date"] >= cutoff) &
        (events["release_date"] <= today_str) &
        (~events["indicator"].isin(_DAILY)) &
        (events["actual"].str.strip() != "") &
        (events["actual"].str.strip() != "nan")
    ].copy()

    alerts: list[str] = []
    category_deteriorated: dict[str, list[str]] = {}

    for ind_name, threshold in _SURPRISE_THRESHOLDS.items():
        rows = recent[recent["indicator"] == ind_name].sort_values("release_date")
        if len(rows) < 2:
            continue
        try:
            val_now  = float(rows.iloc[-1]["actual"])
            val_prev = float(rows.iloc[-2]["actual"])
            gap_days = (datetime.strptime(rows.iloc[-1]["release_date"], "%Y-%m-%d")
                        - datetime.strptime(rows.iloc[-2]["release_date"], "%Y-%m-%d")).days
        except (ValueError, TypeError):
            continue
        # [[MACRO-PULSE-CLAIMS-RELEASE-ID-WRONG-1]]: 連続する発表同士だけを比べる。
        # 2026-07-11の「Initial Claims 急悪化」は5週離れた行同士の比較だった
        max_gap = _SURPRISE_MAX_GAP_DAYS_WEEKLY if INDICATOR_CONFIG.get(ind_name, {}).get("weekly") \
            else _SURPRISE_MAX_GAP_DAYS_MONTHLY
        if gap_days > max_gap:
            continue

        delta = val_now - val_prev
        if abs(delta) < threshold:
            continue

        is_inverse  = ind_name in _INVERSE_INDICATORS
        deteriorated = (delta > 0) if is_inverse else (delta < 0)
        direction   = "急悪化" if deteriorated else "急改善"
        arrow       = "↑" if delta > 0 else "↓"
        cat         = _SURPRISE_CATEGORIES.get(ind_name, "その他")

        # 単位に応じたフォーマット
        if ind_name == "NFP":
            delta_str = f"{delta:+,.0f}人"
        elif ind_name == "Initial Claims 4W MA":
            delta_str = f"{delta:+,.0f}件"
        elif ind_name == "Building Permits":
            delta_str = f"{delta:+.1f}千件"
        else:
            delta_str = f"{delta:+.2f}"

        alerts.append(
            f"[{cat}] {ind_name}: {delta_str} {arrow} {direction}"
            f"（前回{val_prev:.3g}→最新{val_now:.3g}）"
        )
        if deteriorated:
            category_deteriorated.setdefault(cat, []).append(ind_name)

    # 複合サプライズ: 同カテゴリで2件以上悪化
    for cat, inds in category_deteriorated.items():
        if len(inds) >= 2:
            alerts.append(
                f"[複合{cat}サプライズ] {cat}系指標が同時悪化: {' / '.join(inds)}"
            )

    return alerts

# ─────────────────────────────────────────────────────────────────
#  指標マスタ（v6.0 確定12指標）※変更なし
# ─────────────────────────────────────────────────────────────────
INDICATOR_CONFIG = {
    "Philadelphia Fed Manufacturing": {
        "fred_id": "GACDFSA066MSFRBPHI",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "philly_fed_mfg",
        "threshold_bull": 5.0,
        "threshold_bear": 0.0,
        "unit": "index",
        "discord_remind": False,
    },
    "Chicago Fed National Activity": {
        # [[MACRO-PULSE-CFNAI-MA3-SERIES-1]]（2026-10-03）: 表示・説明・閾値（−0.7）は3ヶ月移動平均（CFNAI-MA3）の前提。
        # 以前は単月の"CFNAI"を取得していた
        "fred_id": "CFNAIMA3",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "cfnai_ma3",
        "threshold_bull": 0.0,
        "threshold_bear": -0.35,
        "unit": "index",
        "discord_remind": False,
    },
    # ── FRED自動取得 ─────────────────────────────────────────────
    "NFP": {
        "fred_id": "PAYEMS",
        "input_method": "FRED",
        "fred_release_id": 50,
        "obs_to_release_lag": 35,  # obs_date=月初1日, 翌月第1金曜に発表
        "slug": "nfp",
        "threshold_bull": 200000,
        "threshold_bear": 100000,
        "unit": "千人",
        "discord_remind": False,
    },
    "Initial Claims 4W MA": {
        "fred_id": "IC4WSA",
        "input_method": "FRED",
        # [[MACRO-PULSE-CLAIMS-RELEASE-ID-WRONG-1]]: 321はEmpire State Manufacturing Survey
        # （毎月15日ごろ）で、IC4WSAの公表元は180（Unemployment Insurance Weekly Claims Report）
        "fred_release_id": 180,
        "obs_to_release_lag": 7,   # obs_date=週末, 翌木曜に発表
        # 週次系列: refresh_monthly_indicators()で予定の枠へ寄せず、観測日（週末日）に置く。
        # 使えるかどうかは書き込み時刻（updated_at、公開後に書かれる）で判断する
        "weekly": True,
        "slug": "ic4wsa",
        "threshold_bull": 250000,
        "threshold_bear": 300000,
        "unit": "件",
        "discord_remind": False,
    },
    "Michigan Inflation 1Y": {
        "fred_id": "MICH",
        "input_method": "FRED",
        "fred_release_id": None,
        "obs_to_release_lag": 10,  # obs_date=月初1日, 速報は約10日後
        "michigan_rule": True,
        "slug": "mich_1y",
        "threshold_bull": 2.5,
        "threshold_bear": 4.0,
        "unit": "%",
        "discord_remind": False,
    },
    "Michigan Inflation 5Y": {
        "fred_id": "T5YIE",          # 5-Year Breakeven Inflation Rate（市場ベース代替）
        "input_method": "FRED",
        "fred_release_id": None,
        "michigan_rule": True,
        "slug": "mich_5y",
        "threshold_bull": 2.5,
        "threshold_bear": 3.5,
        "unit": "%",
        "discord_remind": False,
    },
    "Michigan Consumer Sentiment": {
        "fred_id": "UMCSENT",
        "input_method": "FRED",
        "fred_release_id": None,
        "obs_to_release_lag": 10,  # obs_date=月初1日, 速報は約10日後
        "michigan_rule": True,
        "slug": "mich_sent",
        "threshold_bull": 90.0,
        "threshold_bear": 70.0,
        "unit": "index",
        "discord_remind": False,
    },
    "Building Permits": {
        "fred_id": "PERMIT",
        "input_method": "FRED",
        "fred_release_id": None,   # FRED Release Calendar が空のためルールベース算出
        "obs_to_release_lag": 47,  # obs_date=月初1日, 翌々月第3週に発表
        "permit_rule": True,       # 毎月第3週火曜（Housing Starts と同日発表）
        "slug": "permit",
        "threshold_bull": 1400.0,
        "threshold_bear": 1200.0,
        "unit": "千件",
        "discord_remind": False,
    },
    # ── サームルール（月次自動）────────────────────────────
    "Sahm Rule Recession Indicator": {
        "fred_id": "SAHMCURRENT",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "sahm_rule",
        "threshold_bull": 0.3,
        "threshold_bear": 0.5,
        "unit": "pp",
        "discord_remind": False,
    },
    # ── デイリー指標（毎日自動記録）────────────────────────────
    "Yield Curve 10Y-2Y": {
        "fred_id": "T10Y2Y",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "yc_10y2y",
        "unit": "%",
        "daily": True,
        "discord_remind": False,
    },
    "HY Spread": {
        "fred_id": "BAMLH0A0HYM2",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "hy_spread",
        "unit": "%",
        "daily": True,
        "discord_remind": False,
    },
    "VIX": {
        "fred_id": "VIXCLS",
        "input_method": "FRED",
        "fred_release_id": None,
        "slug": "vix",
        "unit": "index",
        "daily": True,
        "discord_remind": False,
    },
}

# ─────────────────────────────────────────────────────────────────
#  event_id 生成
# ─────────────────────────────────────────────────────────────────
def make_event_id(indicator: str, release_date) -> str:
    slug = INDICATOR_CONFIG.get(indicator, {}).get("slug", "")
    if not slug:
        slug = re.sub(r"[^a-z0-9]+", "_", indicator.lower()).strip("_")
    if isinstance(release_date, date):
        date_str = release_date.strftime("%Y-%m-%d")
    else:
        date_str = str(release_date)
    return f"{slug}_{date_str}"

# ─────────────────────────────────────────────────────────────────
#  曜日の計算（連邦の祝日・営業日は calendar_universe.py）
# ─────────────────────────────────────────────────────────────────
def nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    delta = (weekday - first.weekday()) % 7
    return first + timedelta(days=delta + (n - 1) * 7)

def michigan_consumer_sentiment_release_dates(months_ahead: int = 3) -> list[tuple[str, date]]:
    today = date.today()
    results = []
    for offset in range(months_ahead + 1):
        year  = today.year + (today.month - 1 + offset) // 12
        month = (today.month - 1 + offset) % 12 + 1
        try:
            first_day = date(year, month, 1)
            first_friday = first_day + timedelta(days=(4 - first_day.weekday()) % 7)
            second_friday = first_friday + timedelta(weeks=1)
            if second_friday >= today:
                results.append(("Michigan Consumer Sentiment", second_friday))
        except Exception as e:
            logger.warning(f"Michigan Consumer Sentiment date calc error: {e}")
    return results

def building_permit_release_dates(months_ahead: int = 3) -> list[tuple[str, date]]:
    today = date.today()
    results = []
    for offset in range(months_ahead + 1):
        year  = today.year + (today.month - 1 + offset) // 12
        month = (today.month - 1 + offset) % 12 + 1
        try:
            release_date = nth_weekday(year, month, 1, 3)
            if release_date >= today:
                results.append(("Building Permits", release_date))
        except Exception as e:
            logger.warning(f"Building Permits date calc error: {e}")
    return results

def michigan_release_dates(months_ahead: int = 3) -> list[tuple[str, date]]:
    today = date.today()
    results = []
    for offset in range(months_ahead + 1):
        year  = today.year + (today.month - 1 + offset) // 12
        month = (today.month - 1 + offset) % 12 + 1
        try:
            prelim = nth_weekday(year, month, 4, 2)
            final  = nth_weekday(year, month, 4, 4)
            for nm, rd in [("Michigan Inflation 1Y", prelim), ("Michigan Inflation 5Y", prelim),
                            ("Michigan Inflation 1Y", final),  ("Michigan Inflation 5Y", final)]:
                if rd >= today:
                    results.append((nm, rd))
        except Exception as e:
            logger.warning(f"Michigan date calc error: {e}")
    return results

# ─────────────────────────────────────────────────────────────────
#  FRED Release Calendar（呼び出しは common/external_api.py の fred_get）
# ─────────────────────────────────────────────────────────────────
def fred_release_dates(fred_api_key: str, days_ahead: int = 90) -> dict[str, list[date]]:
    today    = date.today()
    end_date = today + timedelta(days=days_ahead)
    results  = {}
    for ind_name, cfg in INDICATOR_CONFIG.items():
        release_id = cfg.get("fred_release_id")
        if not release_id:
            continue
        all_dates = []
        try:
            data = fred_get("release/dates", {
                "release_id": release_id,
                "realtime_start": today.strftime('%Y-%m-%d'),
                "realtime_end": end_date.strftime('%Y-%m-%d'),
                "include_release_dates_with_no_data": "true",
            }, api_key=fred_api_key)
            dates = [
                datetime.strptime(d["date"], "%Y-%m-%d").date()
                for d in data.get("release_dates", [])
                if datetime.strptime(d["date"], "%Y-%m-%d").date() >= today
            ]
            all_dates.extend(dates)
            time.sleep(0.3)
        except Exception as e:
            logger.warning(f"[FRED Release] {ind_name} failed: {e}")
        results[ind_name] = sorted(set(all_dates))
        logger.info(f"[FRED Release] {ind_name}: {[str(d) for d in results[ind_name]]}")
    return results

# ─────────────────────────────────────────────────────────────────
#  スケジュール CSV（v6.0 スキーマ）※パス修正のみ
# ─────────────────────────────────────────────────────────────────
def ensure_schedule_csv():
    if os.path.exists(SCHEDULE_PATH):
        return
    pd.DataFrame(columns=SCHEDULE_COLUMNS).to_csv(SCHEDULE_PATH, index=False, encoding="utf-8")
    logger.info(f"Created schedule: {SCHEDULE_PATH}")

def load_schedule() -> pd.DataFrame:
    if not os.path.exists(SCHEDULE_PATH):
        return pd.DataFrame(columns=SCHEDULE_COLUMNS)
    df = pd.read_csv(SCHEDULE_PATH, encoding="utf-8", dtype=str).fillna("")
    if "指標名" in df.columns and "indicator" not in df.columns:
        df = df.rename(columns={"指標名": "indicator", "発表予定日": "release_date"})
    for col in SCHEDULE_COLUMNS:
        if col not in df.columns:
            df[col] = ""
    return df

def update_schedule(fred_api_key: str, days_ahead: int = 90):
    ensure_schedule_csv()
    df = load_schedule()
    registered = set(zip(df["indicator"], df["release_date"]))

    # events.csv に actual が入っている (indicator, release_date) はスケジュールに追加しない
    events_df = load_events()
    already_released: set = set()
    if not events_df.empty:
        has_actual = (
            events_df["actual"].str.strip().ne("") &
            events_df["actual"].str.strip().ne("nan")
        )
        for _, ev in events_df[has_actual].iterrows():
            already_released.add((ev["indicator"], ev["release_date"]))

    def _skip(ind_name: str, date_str: str) -> bool:
        return (ind_name, date_str) in registered or (ind_name, date_str) in already_released

    new_rows = []

    for ind_name, dates in fred_release_dates(fred_api_key, days_ahead).items():
        cfg = INDICATOR_CONFIG.get(ind_name, {})
        for rd in dates:
            date_str = rd.strftime("%Y-%m-%d")
            if _skip(ind_name, date_str):
                continue
            new_rows.append({
                "indicator":    ind_name,
                "release_date": date_str,
                "fred_id":      cfg.get("fred_id", ""),
                "input_method": cfg.get("input_method", "FRED"),
                "consensus":    "",
                "actual":       "",
                "status":       "scheduled",
            })

    for ind_name, rd in michigan_release_dates(months_ahead=3):
        date_str = rd.strftime("%Y-%m-%d")
        if _skip(ind_name, date_str):
            continue
        new_rows.append({
            "indicator":    ind_name,
            "release_date": date_str,
            "fred_id":      INDICATOR_CONFIG.get(ind_name, {}).get("fred_id", ""),
            "input_method": "FRED",
            "consensus":    "",
            "actual":       "",
            "status":       "scheduled",
        })

    for ind_name, rd in building_permit_release_dates(months_ahead=3):
        date_str = rd.strftime("%Y-%m-%d")
        if _skip(ind_name, date_str):
            continue
        new_rows.append({
            "indicator":    ind_name,
            "release_date": date_str,
            "fred_id":      INDICATOR_CONFIG.get(ind_name, {}).get("fred_id", ""),
            "input_method": "FRED",
            "consensus":    "",
            "actual":       "",
            "status":       "scheduled",
        })
        logger.info(f"[Schedule+] {ind_name}: {date_str} (第3週火曜 ルールベース算出)")

    for ind_name, rd in michigan_consumer_sentiment_release_dates(months_ahead=3):
        date_str = rd.strftime("%Y-%m-%d")
        if _skip(ind_name, date_str):
            continue
        new_rows.append({
            "indicator":    ind_name,
            "release_date": date_str,
            "fred_id":      INDICATOR_CONFIG.get(ind_name, {}).get("fred_id", ""),
            "input_method": "FRED",
            "consensus":    "",
            "actual":       "",
            "status":       "scheduled",
        })
        logger.info(f"[Schedule+] {ind_name}: {date_str} (第2金曜 ルールベース算出)")

    if not new_rows:
        logger.info("Schedule up to date.")
        return

    new_df = pd.DataFrame(new_rows, columns=SCHEDULE_COLUMNS)
    combined = pd.concat([df, new_df], ignore_index=True)
    combined = combined.sort_values(["release_date", "indicator"]).reset_index(drop=True)
    combined.to_csv(SCHEDULE_PATH, index=False, encoding="utf-8")
    logger.info(f"Schedule updated: +{len(new_rows)} rows")

# ─────────────────────────────────────────────────────────────────
#  Discord リマインダー（変更なし）
# ─────────────────────────────────────────────────────────────────
def send_discord(message: str):
    """Discord に送る。実体は common/notify.py（GitHub Actions の中か --notify のときだけ送る。2026-11-29）"""
    from common.notify import notify_allowed, post_discord, skip_label
    if not notify_allowed():
        logger.info(f"Discord通知: {skip_label()}")
        return
    if not os.environ.get("DISCORD_WEB_HOOK", ""):
        logger.warning("DISCORD_WEB_HOOK not set. Skip notification.")
        return
    if post_discord(message):
        logger.info("Discord notification sent.")
    else:
        logger.warning("Discord notification failed.")

def remind_manual_indicators(target_date: date):
    schedule = load_schedule()
    date_str = target_date.strftime("%Y-%m-%d")
    today_rows = schedule[
        (schedule["release_date"] == date_str) &
        (schedule["input_method"] == "manual")
    ]

    if today_rows.empty:
        logger.info(f"No manual indicators today ({date_str}).")
        return

    lines = [f"📊 **MACRO PULSE — 手入力リマインダー** ({date_str})"]
    for _, row in today_rows.iterrows():
        ind  = row["indicator"]
        cons = row["consensus"]
        cons_str = f"  コンセンサス: {cons}" if cons else "  コンセンサス: 未設定"
        lines.append(f"• **{ind}**\n{cons_str}")

    lines.append("\n→ `data/05_indicator_schedule.csv` の `actual` 列に値を入力してください。")
    send_discord("\n".join(lines))
    logger.info(f"Reminded {len(today_rows)} manual indicators.")

def remind_missing_actuals(target_date: date):
    schedule = load_schedule()
    cutoff = (target_date - timedelta(days=30)).strftime("%Y-%m-%d")
    today_str = target_date.strftime("%Y-%m-%d")
    missing = schedule[
        (schedule["release_date"] >= cutoff) &
        (schedule["release_date"] <= today_str) &
        (schedule["input_method"] == "manual") &
        (schedule["actual"].str.strip() == "")
    ]

    if missing.empty:
        logger.info("No missing actuals.")
        return

    lines = [f"⚠️ **MACRO PULSE — 未入力アラート** ({today_str})"]
    for _, row in missing.iterrows():
        lines.append(f"• **{row['indicator']}** ({row['release_date']}) — actual 未入力")
    lines.append("\n→ `data/05_indicator_schedule.csv` を更新してください。")
    send_discord("\n".join(lines))
    logger.info(f"Missing actuals alert: {len(missing)} rows")

# ─────────────────────────────────────────────────────────────────
#  FRED アクセス（common.macro_data.reader経由に切替、
#  MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替、2026-08-12）
# ─────────────────────────────────────────────────────────────────
def fred_latest(series_id: str):
    """common.macro_data.reader.get_latest()経由でFRED系列の最新値を返す。
    戻り値は旧実装（fredapi直接呼び出し）と同じ(value, date)形状を維持
    する（呼び出し側の変更を最小化するため）。取得失敗時・データ未取得
    系列は(None, None)を返す（例外は投げない、旧実装と同じエラー耐性）。

    旧実装は`target_date`/`lookback`引数で「target_date以前・lookback
    日以内の直近値」を都度FREDへ問い合わせていたが、reader.get_latest()
    は`common/macro_data/series/{series_id}.json`に保存済みの最新値を
    返す設計のため、これらの引数は廃止した（本番の日次cron実行では
    target_date=today相当のため実質的な挙動差はない。詳細はBACKLOG
    [[MACRODATA-LAYER-CONSTRUCTION-1]]着手順序参照）。
    """
    if not HAS_MACRO_DATA:
        logger.warning(f"FRED [{series_id}]: common.macro_data.reader が利用できません")
        return None, None
    rec = _md_reader.get_latest(series_id)
    if not rec or rec.get("value") is None:
        return None, None
    try:
        obs_date = date.fromisoformat(rec["as_of"])
    except (KeyError, ValueError, TypeError):
        obs_date = None
    return float(rec["value"]), obs_date

def fred_latest_with_prev(series_id: str):
    """
    MACRO-NFP-1: fred_latest()に加え、直前の観測値も取得する。
    PAYEMS（雇用者数の水準）から前月比を算出する用途で使用する。
    戻り値: (最新値, 最新観測日, 直前値, 直前観測日)。
    直前値が取得できない場合は (val, date, None, None)。

    common.macro_data.reader.get_series()で観測日昇順の全期間データを
    取得し末尾2件を使う（MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替、
    2026-08-12）。
    """
    if not HAS_MACRO_DATA:
        logger.warning(f"FRED [{series_id}]: common.macro_data.reader が利用できません")
        return None, None, None, None
    records = _md_reader.get_series(series_id)
    if not records:
        return None, None, None, None
    try:
        val_now = float(records[-1]["value"])
        date_now = date.fromisoformat(records[-1]["as_of"])
    except (KeyError, ValueError, TypeError, IndexError):
        return None, None, None, None
    val_prev, date_prev = None, None
    if len(records) >= 2:
        try:
            val_prev = float(records[-2]["value"])
            date_prev = date.fromisoformat(records[-2]["as_of"])
        except (KeyError, ValueError, TypeError):
            val_prev, date_prev = None, None
    return val_now, date_now, val_prev, date_prev

def get_ff_current():
    v_hi, _ = fred_latest("DFEDTARU")
    v_lo, _ = fred_latest("DFEDTARL")
    if v_hi is not None and v_lo is not None:
        return round((v_hi + v_lo) / 2, 4)
    v, _ = fred_latest("FEDFUNDS")
    return round(v, 4) if v is not None else None

def get_implied_cuts(target_date: date = None):
    """
    1Y EXPECTED FF = DGS1（FRED: 1年国債利回り）をそのまま使用。
    term premium 補正や ZQ=F 先物取得は廃止し、シンプルに DGS1 を採用。

    IMPLIED CUTS = (ff_current - DGS1) / 0.25
      正値: 市場が利下げを織り込み（DGS1 < ff_current）
      負値: 市場が利上げ/高止まりを織り込み（DGS1 > ff_current）

    target_dateはfred_latest()がcommon.macro_data.reader経由に切替後
    使用しなくなったため事実上未使用（呼び出し側との互換のため引数
    自体は残置、MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替）。
    """
    dgs1, _ = fred_latest("DGS1")
    if dgs1 is None:
        return None, None, None

    return "FRED:DGS1", None, round(dgs1, 4)


# 後方互換エイリアス
def get_zq_futures(target_date: date = None):
    return get_implied_cuts(target_date)

# ─────────────────────────────────────────────────────────────────
#  金融環境スナップショット
# ─────────────────────────────────────────────────────────────────
def get_financial_context(target_date: date = None) -> dict:
    """target_dateはfred_latest()がcommon.macro_data.reader経由に
    切替後使用しなくなったため事実上未使用（呼び出し側との互換のため
    引数自体は残置、MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替）。"""
    ctx = {
        "regime": "BALANCED",
        "ff_rate": None,
        "yc_10y2y": None,
        "hy_spread": None,
        "vix": None,
        "cuts_implied": None,
    }

    if os.path.exists(FED_CONTEXT_PATH):
        try:
            fc = pd.read_csv(FED_CONTEXT_PATH, dtype=str).fillna("")
            if not fc.empty:
                last = fc.iloc[-1]
                ctx["regime"]       = last.get("regime", "BALANCED")
                ctx["ff_rate"]      = _safe_float(last.get("ff_current"))
                ctx["cuts_implied"] = _safe_float(last.get("cuts_implied"))
        except Exception as e:
            logger.warning(f"fed_context read: {e}")

    yc, _ = fred_latest("T10Y2Y")
    hy, _ = fred_latest("BAMLH0A0HYM2")
    vx, _ = fred_latest("VIXCLS")
    if yc is not None: ctx["yc_10y2y"]  = round(yc, 4)
    if hy is not None: ctx["hy_spread"]  = round(hy, 4)
    if vx is not None: ctx["vix"]        = round(vx, 2)
    ff = get_ff_current()
    if ff is not None: ctx["ff_rate"]    = ff

    return ctx

def _safe_float(v):
    try:
        return float(v) if v not in (None, "", "nan") else None
    except (ValueError, TypeError):
        return None

# ─────────────────────────────────────────────────────────────────
#  S&P500 取得（変更なし）
# ─────────────────────────────────────────────────────────────────
def _stooq(symbol: str, target_date: date):
    try:
        d1 = (target_date - timedelta(days=10)).strftime("%Y%m%d")
        d2 = target_date.strftime("%Y%m%d")
        url = f"https://stooq.com/q/d/l/?s={symbol}&d1={d1}&d2={d2}&i=d"
        r = web_get(url, f"stooq {symbol}")
        r.raise_for_status()
        txt = r.text.strip()
        if not txt or "No data" in txt:
            return None
        df = pd.read_csv(StringIO(txt))
        df.columns = [c.strip() for c in df.columns]
        if "Close" not in df.columns or df.empty:
            return None
        df["Date"] = pd.to_datetime(df["Date"])
        return round(float(df.sort_values("Date")["Close"].iloc[-1]), 2)
    except Exception as e:
        logger.warning(f"stooq [{symbol}]: {e}")
        return None

def get_sp500(target_date: date):
    return get_sp500_with_asof(target_date)[0]


def get_sp500_with_asof(target_date: date) -> tuple:
    """(S&P500の最新の終値, その観測日'YYYY-MM-DD')。stooqの代替値は観測日を持たないため観測日は空。"""
    v, d = fred_latest("SP500")
    if v:
        return v, d.isoformat() if d else ""
    return _stooq("%5Espx", target_date), ""

# ─────────────────────────────────────────────────────────────────
#  events.csv I/O（パス修正のみ）
# ─────────────────────────────────────────────────────────────────
def load_events() -> pd.DataFrame:
    if not os.path.exists(EVENTS_PATH):
        return pd.DataFrame(columns=EVENTS_COLUMNS)
    try:
        df = pd.read_csv(EVENTS_PATH, encoding="utf-8", dtype=str).fillna("")
        for c in EVENTS_COLUMNS:
            if c not in df.columns:
                df[c] = ""
        return df
    except Exception as e:
        logger.warning(f"events.csv read error: {e}")
        return pd.DataFrame(columns=EVENTS_COLUMNS)

def save_events(df: pd.DataFrame):
    os.makedirs(BASE_DATA_DIR, exist_ok=True)
    df = df.drop_duplicates(subset=["event_id"], keep="last")
    df = df.sort_values(["release_date", "indicator"]).reset_index(drop=True)
    df.to_csv(EVENTS_PATH, index=False, encoding="utf-8")
    logger.info(f"events.csv saved: {EVENTS_PATH} ({len(df)} rows)")

# ─────────────────────────────────────────────────────────────────
#  期待値解決（変更なし）
# ─────────────────────────────────────────────────────────────────
def resolve_forecast(indicator: str, release_date_str: str, actual_val,
                     schedule: pd.DataFrame, events: pd.DataFrame):
    mask = (schedule["indicator"] == indicator) & (schedule["release_date"] == release_date_str)
    hits = schedule[mask]
    if not hits.empty:
        cons_str = hits.iloc[-1].get("consensus", "")
        if cons_str and cons_str.strip():
            try:
                fv = float(cons_str)
                src = "user"
                surp = round(actual_val - fv, 4) if actual_val is not None else None
                return fv, src, surp
            except (ValueError, TypeError):
                pass

    if not events.empty:
        ev_mask = (events["indicator"] == indicator) & (events["release_date"] == release_date_str)
        ev_hits = events[ev_mask]
        if not ev_hits.empty:
            cons_str = ev_hits.iloc[-1].get("consensus", "")
            if cons_str and cons_str.strip():
                try:
                    fv = float(cons_str)
                    src = str(ev_hits.iloc[-1].get("forecast_source", "stored") or "stored")
                    surp = round(actual_val - fv, 4) if actual_val is not None else None
                    return fv, src, surp
                except (ValueError, TypeError):
                    pass

    if actual_val is not None:
        return actual_val, "actual_as_forecast", 0.0
    return None, "none", None

# ─────────────────────────────────────────────────────────────────
#  指標フェッチ → event row 生成（変更なし）
# ─────────────────────────────────────────────────────────────────
# 手入力の速報を観測月の1日へ置く指標（M-3b STEP 1-3）。Michigan Inflation 5YはFREDの値が市場の日次系列（T5YIE）で別物のため含めない
_PRELIM_TO_OBS_MONTH = {"Michigan Consumer Sentiment", "Michigan Inflation 1Y"}


def fetch_event_row(indicator: str, target_date: date,
                    fin_ctx: dict, schedule: pd.DataFrame,
                    events: pd.DataFrame,
                    override_actual=None) -> dict:
    cfg      = INDICATOR_CONFIG.get(indicator, {})
    fred_id  = cfg.get("fred_id", "")
    date_str = target_date.strftime("%Y-%m-%d")
    event_id = make_event_id(indicator, target_date)

    row = {col: "" for col in EVENTS_COLUMNS}
    row.update({
        "event_id":    event_id,
        "indicator":   indicator,
        "release_date": date_str,
        "regime":      fin_ctx.get("regime", ""),
        "ff_rate":     _fmt(fin_ctx.get("ff_rate")),
        "yc_10y2y":    _fmt(fin_ctx.get("yc_10y2y")),
        "hy_spread":   _fmt(fin_ctx.get("hy_spread")),
        "vix":         _fmt(fin_ctx.get("vix")),
        "cuts_implied": _fmt(fin_ctx.get("cuts_implied")),
        "updated_at":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "known_at":    _utc_now_str(),
        "known_at_source": "written",
    })

    actual_val = override_actual
    if override_actual is not None and indicator in _PRELIM_TO_OBS_MONTH:
        # [[MACRO-PULSE-SLOT-ROWS-1]]（M-3b STEP 1-3）: Michiganの速報（月の中ごろ、手入力）は、その月（観測月）の1日の行に置く。
        # FREDのUMCSENT・MICHには速報が入らず確定値（月末）だけが入るため、確定値はFREDに入った後にapply_revisions()が
        # revised_actualとして書く
        obs = target_date.replace(day=1)
        row["release_date"] = obs.strftime("%Y-%m-%d")
        row["event_id"] = make_event_id(indicator, obs)

    # MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替（2026-08-12）:
    # common.macro_data.reader経由（ローカルファイル読み取りのみ）に
    # 切替たため、ネットワークI/Oを前提としたリトライ・指数バックオフ
    # （旧: for attempt in range(3): ... time.sleep(2**attempt)）は不要
    # になり削除した。
    if fred_id and actual_val is None:
        if indicator == "NFP":
            # MACRO-NFP-1: PAYEMSは雇用者数の「水準」のため、
            # 前月からの増減（人）に変換してから格納する
            level_now, d, level_prev, _ = fred_latest_with_prev(fred_id)
            if level_now is not None and level_prev is not None:
                actual_val = round((level_now - level_prev) * 1000)
                if d:
                    row["release_date"] = d.strftime("%Y-%m-%d")
                    row["event_id"]     = make_event_id(indicator, d)
        else:
            a, d = fred_latest(fred_id)
            if a is not None:
                actual_val = a
                if d:
                    row["release_date"] = d.strftime("%Y-%m-%d")
                    row["event_id"]     = make_event_id(indicator, d)

    row["actual"] = _fmt(actual_val)

    fv, src, surp = resolve_forecast(
        indicator, row["release_date"], actual_val, schedule, events)
    row["consensus"]     = _fmt(fv)
    row["surprise"]      = _fmt(surp)
    row["forecast_source"] = src or ""
    row["data_source"]   = "FRED" if (fred_id and override_actual is None) else \
                           ("manual" if override_actual is not None else "N/A")

    return row

def _utc_now_str() -> str:
    """known_atの書式（UTC、'YYYY-MM-DDTHH:MM:SSZ'）で現在時刻を返す。"""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _keep_first_known_at(new_rows: list, events: pd.DataFrame) -> list:
    """[[MACRO-PULSE-HISTORY-IMPORT-UPDATED-AT-1]]: 同じevent_idの行を書き直すとき（日次の指標で最新の観測が
    変わらない日など）、既存の行のknown_at・known_at_sourceを残す。後の実行の時刻で上書きすると、その値が
    使えるようになった時刻を遅く記録してしまうため。既存の行のknown_atが空なら新しい値を使う。"""
    if events is None or events.empty or "known_at" not in events.columns:
        return new_rows
    known = {}
    for _, r in events[events["known_at"].astype(str).str.strip() != ""].iterrows():
        known[r["event_id"]] = (r["known_at"], r.get("known_at_source", ""))
    for row in new_rows:
        prev = known.get(row.get("event_id"))
        if prev and prev[0] and (not row.get("known_at") or prev[0] <= row["known_at"]):
            row["known_at"], row["known_at_source"] = prev
    return new_rows


def _fmt(v) -> str:
    if v is None or v == "" :
        return ""
    try:
        f = float(v)
        if f != f:
            return ""
        return str(v)
    except (ValueError, TypeError):
        return str(v)

# ─────────────────────────────────────────────────────────────────
#  S&P500 変化率の後補完 (--fill-returns) パス修正のみ
# ─────────────────────────────────────────────────────────────────
def _load_sp500_cache(from_date: str, to_date: str) -> pd.Series:
    """MACRODATA-LAYER-CONSTRUCTION-1本番消費者切替（2026-08-12）:
    fred.get_series()直接呼び出しをcommon.macro_data.reader.get_series()
    経由に切替（fill_returns()が複数日分の履歴を必要とするため、単一値
    のfred_latest()ではなくget_series()を使う）。"""
    logger.info(f"S&P500 一括取得中 ({from_date} 〜 {to_date})...")
    if HAS_MACRO_DATA:
        try:
            records = _md_reader.get_series("SP500", start=from_date, end=to_date)
            if records:
                s = pd.Series(
                    {pd.Timestamp(r["as_of"]): float(r["value"]) for r in records}
                ).sort_index()
                if not s.empty:
                    logger.info(f"S&P500 (FRED): {len(s)} obs")
                    return s
        except Exception as e:
            logger.warning(f"S&P500 FRED: {e} → stooq fallback")

    try:
        d1 = from_date.replace("-", "")
        d2 = to_date.replace("-", "")
        url = f"https://stooq.com/q/d/l/?s=%5Espx&d1={d1}&d2={d2}&i=d"
        r = web_get(url, "stooq ^spx")
        r.raise_for_status()
        df = pd.read_csv(StringIO(r.text))
        df.columns = [c.strip() for c in df.columns]
        df["Date"] = pd.to_datetime(df["Date"])
        s = df.set_index("Date")["Close"].dropna()
        logger.info(f"S&P500 (stooq): {len(s)} obs")
        return s
    except Exception as e:
        logger.warning(f"S&P500 stooq: {e}")
        return pd.Series(dtype=float)

def _lookup_sp500(cache: pd.Series, target_date: date):
    return _lookup_sp500_with_asof(cache, target_date)[0]


def _lookup_sp500_with_asof(cache: pd.Series, target_date: date) -> tuple:
    """(target_date以前で直近の終値, その日付'YYYY-MM-DD')。無ければ(None, "")。"""
    if cache.empty:
        return None, ""
    td = pd.Timestamp(target_date)
    idx = cache.index
    if hasattr(idx, 'tz') and idx.tz is not None:
        idx = idx.tz_localize(None)
        cache = pd.Series(cache.values, index=idx)
    s = cache[cache.index <= td]
    if s.empty:
        return None, ""
    return round(float(s.iloc[-1]), 2), pd.Timestamp(s.index[-1]).strftime("%Y-%m-%d")

def fill_returns():
    events = load_events()
    if events.empty:
        logger.info("No events to fill.")
        return

    today = date.today()
    DAILY_INDS_SET = {'Yield Curve 10Y-2Y', 'HY Spread', 'VIX', 'Michigan Inflation 5Y'}
    need = events[
        (events["release_date"] != "") &
        (~events["indicator"].isin(DAILY_INDS_SET)) &
        (
            (events["sp500_t0"] == "") |
            (events["sp500_t1"] == "") |
            (events["sp500_t5"] == "") |
            (events["sp500_t10"] == "") |
            (events["sp500_t20"] == "")
        )
    ]
    if need.empty:
        logger.info("fill-returns: nothing to update.")
        return

    raw_min = pd.to_datetime(need["release_date"].min()).date()
    min_date = (raw_min - timedelta(days=7)).strftime("%Y-%m-%d")
    max_rd   = pd.to_datetime(need["release_date"].max()).date()
    max_date = min(today, max_rd + timedelta(days=45)).strftime("%Y-%m-%d")
    logger.info(f"fill-returns: {len(need)} rows need update ({need['release_date'].min()} 〜 {need['release_date'].max()})")

    sp_cache = _load_sp500_cache(min_date, max_date)
    if sp_cache.empty:
        logger.error("S&P500 cache empty. Cannot fill returns.")
        return

    updated = 0
    skip_no_sp0 = 0
    skip_future = 0
    skip_no_spn = 0
    DAILY_INDS = {'Yield Curve 10Y-2Y', 'HY Spread', 'VIX', 'Michigan Inflation 5Y'}

    for idx, row in need.iterrows():
        try:
            rd = datetime.strptime(row["release_date"], "%Y-%m-%d").date()
        except Exception as e:
            logger.warning(f"fill-returns: release_date parse error idx={idx} val={repr(row['release_date'])}: {e}")
            continue

        if not events.at[idx, "sp500_t0"]:
            sp0, sp0_asof = _lookup_sp500_with_asof(sp_cache, rd)
            if sp0:
                events.at[idx, "sp500_t0"] = str(sp0)
                events.at[idx, "sp500_t0_asof"] = sp0_asof
                updated += 1
            else:
                skip_no_sp0 += 1
                if skip_no_sp0 <= 3:
                    logger.warning(f"fill-returns: sp0 not found for {row['indicator']} {rd} (cache range: {sp_cache.index.min()} 〜 {sp_cache.index.max()})")
                continue

        t0_str = events.at[idx, "sp500_t0"]
        if not t0_str:
            continue
        try:
            float(t0_str)   # 数値でない sp500_t0 の行は t+N も書かない
        except (ValueError, TypeError):
            continue

        if row.get("indicator", "") in DAILY_INDS:
            continue

        # t+N の終値だけを書く（リターンの列 ret_t* は誰も読まないため2026-10-23に消した。sp500_t0 と sp500_tN から作り直せる）
        for n, col_sp in [
            (1,  "sp500_t1"),
            (5,  "sp500_t5"),
            (10, "sp500_t10"),
            (20, "sp500_t20"),
        ]:
            if events.at[idx, col_sp]:
                continue
            # t+N は NYSE の取引日で数える（2026-11-03 まで連邦の営業日だった。FINDINGS 2026-10-23・[[COMMON-PATH-GUARD-1]]）
            target_n = nyse_trading_days_add(rd, n)
            if target_n > today:
                skip_future += 1
                continue
            sp_n = _lookup_sp500(sp_cache, target_n)
            if sp_n is None:
                skip_no_spn += 1
                continue
            events.at[idx, col_sp]  = str(sp_n)
            updated += 1

    logger.info(f"fill-returns stats: skip_no_sp0={skip_no_sp0} skip_future={skip_future} skip_no_spn={skip_no_spn}")

    if updated:
        save_events(events)
        logger.info(f"fill-returns: {updated} cells updated.")
    else:
        logger.info("fill-returns: nothing to update.")

# ─────────────────────────────────────────────────────────────────
#  --recalc（サプライズ再計算）（変更なし）
# ─────────────────────────────────────────────────────────────────
def recalc(events: pd.DataFrame) -> pd.DataFrame:
    updated = 0
    for idx, row in events.iterrows():
        try:
            actual   = float(row["actual"])
            forecast = float(row["consensus"])
        except (ValueError, TypeError):
            continue
        src     = str(row.get("forecast_source", "") or "")
        new_sur = round(actual - forecast, 4)
        old_sur = row.get("surprise", "")

        if src == "actual_as_forecast" and forecast != actual:
            events.at[idx, "surprise"]       = str(new_sur)
            events.at[idx, "forecast_source"] = "user_retroactive"
            events.at[idx, "updated_at"]     = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            updated += 1
            logger.info(f"[RECALC] {row['event_id']}: {old_sur} → {new_sur}")
        elif src in ("user", "user_retroactive"):
            old_str = str(old_sur)
            if old_str != str(new_sur):
                events.at[idx, "surprise"]     = str(new_sur)
                events.at[idx, "updated_at"]   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                updated += 1
    logger.info(f"Recalc done: {updated} rows updated.")
    return events

# ─────────────────────────────────────────────────────────────────
#  fed_context.csv 更新（v5から継承）パス修正のみ
# ─────────────────────────────────────────────────────────────────
FOMC_CALENDAR_PATH = "/monetarypolicy/fomccalendars.htm"
FOMC_CACHE_PATH = _fomc_cal.CACHE_PATH   # 予定のページが取れた回の結果（取れない日の予備。テストは一時フォルダに向ける）
FOMC_SOURCE_CACHE = "cache"              # fed_context.csv の fomc_date_source: 予備（キャッシュ）の声明で判定した行の印


def find_latest_fomc_statement(target_date: date = None):
    """FOMCの予定のページ（fomccalendars.htm）から、target_date 以前に出た最新の声明の (日付'YYYY-MM-DD', パス)。
    取れなければ (None, None)。声明のリンクは出た後にだけ載るので、予定の会合（未来の日付）は拾わない。"""
    try:
        r = frb_get(FOMC_CALENDAR_PATH, "FOMC calendar")
        r.raise_for_status()
        html = r.text
    except Exception as e:
        logger.warning(f"FOMC calendar fetch: {e}")
        return None, None
    _fomc_cal.save_cache(html, path=FOMC_CACHE_PATH)   # 取れた回の結果を保存（取れない日の予備）
    limit = target_date.strftime("%Y%m%d") if target_date else "99999999"
    # 日付だけで並べる（同じ日の a.htm〈声明〉と a1.htm〈実施の注記〉は、ページの先に出る声明を選ぶ。2026-10-26 までと同じ）
    candidates = [(dt, path) for dt, path in _fomc_cal.parse_statements(html) if dt <= limit]
    if not candidates:
        return None, None
    best_dt, best_path = candidates[0]
    return datetime.strptime(best_dt, "%Y%m%d").strftime("%Y-%m-%d"), best_path


def fetch_latest_fomc_statement(target_date: date = None):
    """(声明の日付, 本文, 出どころ)。出どころは予定のページなら ""、取れずキャッシュ（予備）を使ったら FOMC_SOURCE_CACHE。
    以前の予備は決め打ちの日付の一覧で、実際の声明の日と合わず2026-05-07より後が無かった（FINDINGS 2026-10-26）"""
    fomc_date, found_path = find_latest_fomc_statement(target_date)
    source = ""
    if not found_path:
        fomc_date, found_path = _fomc_cal.latest_statement_from_cache(target_date, FOMC_CACHE_PATH)
        if found_path:
            source = FOMC_SOURCE_CACHE
            logger.warning(f"FOMCの予定のページが取れず、キャッシュ（予備）の声明 {fomc_date} を使う")

    if not found_path:
        return None, None, source

    try:
        r2 = frb_get(found_path, "FOMC statement")
        r2.raise_for_status()
        text = re.sub(r'<[^>]+>', ' ', r2.text)
        text = re.sub(r'\s+', ' ', text).strip()
        start = -1
        for marker in ["Recent indicators","The Federal Open Market Committee","Information received since"]:
            idx = text.find(marker)
            if idx != -1:
                start = idx
                break
        stmt_text = text[start:start+3000] if start != -1 else text[500:3500]
        return fomc_date, stmt_text, source
    except Exception as e:
        logger.warning(f"FOMC statement body: {e}")
        return None, None, source

# [[MACRO-PULSE-FOMC-REGIME-INVALID-1]]（2026-10-29）: REGIME・FRB主眼の値はこの3つずつだけ。
# 主眼のラベル（dominant_label）はここで主眼から決める（Grokには書かせない）
_VALID_REGIMES = ("EASING", "TIGHTENING", "BALANCED")
_CONCERN_LABELS = {"INFLATION_FOCUS": "物価重視", "EMPLOYMENT_FOCUS": "雇用重視", "BALANCED": "両睨み"}

def _fallback_regime(ff_current, zq_rate, cuts_implied):
    src = "DGS1数値ベース"
    if cuts_implied is None:
        regime, concern, reason = "BALANCED", "BALANCED", "データ取得失敗のためルールベース判定。"
    elif cuts_implied >= 1.0:
        regime, concern = "EASING", "EMPLOYMENT_FOCUS"
        reason = f"DGS1ベースで{cuts_implied:.1f}回の利下げを織り込み。EASING局面と判定（AI分析なし）。"
    elif cuts_implied <= -1.0:
        regime, concern = "TIGHTENING", "INFLATION_FOCUS"
        reason = f"DGS1ベースで{abs(cuts_implied):.1f}回の利上げを織り込み。TIGHTENING局面と判定（AI分析なし）。"
    else:
        regime, concern = "BALANCED", "BALANCED"
        reason = f"DGS1ベースの織り込みが{cuts_implied:+.1f}回でBALANCED局面と判定（AI分析なし）。"
    return {"regime": regime, "dominant_concern": concern, "dominant_label": _CONCERN_LABELS[concern],
            "ai_reason": reason, "regime_source": src}

def analyze_fomc_with_grok(fomc_date, stmt_text, ff_current, zq_rate, cuts_implied):
    api_key = os.environ.get("XAI_API_KEY", "")
    if not api_key:
        return _fallback_regime(ff_current, zq_rate, cuts_implied)
    prompt = f"""You are a Federal Reserve policy analyst. Analyze the following FOMC statement and market data.

FOMC Statement ({fomc_date}):
{stmt_text}

Market Context:
- Current FF Rate: {ff_current}%
- 1-year Treasury yield (FRED DGS1), used as a proxy for the expected policy rate 12 months ahead (no term-premium adjustment): {zq_rate}%
- Market-implied rate changes in 12M: {cuts_implied:+.1f} cuts (25bp each)

Allowed values (use ONLY these values; any other value is invalid):
- regime: choose by the direction the policy points, not by whether the rate changed.
  - EASING: the Committee cut the rate, or the statement signals that the next move is a cut
  - TIGHTENING: the Committee raised the rate, or the statement signals that the next move is a hike
  - BALANCED: the rate was held and the statement signals neither a cut nor a hike
  "Held" is not a value (do not answer HOLDING, HOLD, PAUSE, NEUTRAL, etc.). If the rate was held, choose one of the three above by the direction the statement signals.
- dominant_concern:
  - INFLATION_FOCUS: inflation is the Committee's main concern
  - EMPLOYMENT_FOCUS: employment (the labor market) is the Committee's main concern
  - BALANCED: the Committee weighs inflation and employment about equally

Respond ONLY in this exact JSON format (no markdown, no extra text):
{{"regime":"EASING or TIGHTENING or BALANCED","dominant_concern":"INFLATION_FOCUS or EMPLOYMENT_FOCUS or BALANCED","ai_reason":"日本語で100字以内で判断理由を記載。"}}"""
    try:
        text = grok_text([{"role": "user", "content": prompt}], GROK_MODEL, "MACRO PULSE FOMC", api_key=api_key,
                         max_tokens=1024, temperature=0.1)
    except ExternalApiError as e:
        logger.error(f"Grokの呼び出しに失敗しました (FOMC): {e}")
        text = None
    if not text:
        return _fallback_regime(ff_current, zq_rate, cuts_implied)
    raw = text.strip()
    m = re.search(r'\{.*\}', raw, re.DOTALL)
    if m:
        parsed = json.loads(m.group())
        if parsed.get("regime") not in _VALID_REGIMES:
            logger.warning(f"Grok returned invalid regime '{parsed.get('regime')}'. Using fallback.")
            return _fallback_regime(ff_current, zq_rate, cuts_implied)
        if parsed.get("dominant_concern") not in _CONCERN_LABELS:
            logger.warning(f"Grok returned invalid dominant_concern '{parsed.get('dominant_concern')}'. Using fallback.")
            return _fallback_regime(ff_current, zq_rate, cuts_implied)
        parsed["dominant_label"] = _CONCERN_LABELS[parsed["dominant_concern"]]
        parsed["regime_source"] = "FOMC声明分析（Grok）"
        return parsed
    logger.warning(f"No JSON found in Grok response (FOMC). Full response: {raw[:500]}")
    return _fallback_regime(ff_current, zq_rate, cuts_implied)

def update_fed_context(target_date: date):
    logger.info("=== Updating Fed Context ===")
    if os.path.exists(FED_CONTEXT_PATH):
        ctx_df = pd.read_csv(FED_CONTEXT_PATH, dtype=str).fillna("")
        # 旧CSV に存在しない列を補完
        for c in FED_CONTEXT_COLUMNS:
            if c not in ctx_df.columns:
                ctx_df[c] = ""
        # regime_source の後付け推定（既存行）
        if "regime_source" in ctx_df.columns:
            mask = ctx_df["regime_source"] == ""
            ctx_df.loc[mask, "regime_source"] = ctx_df.loc[mask, "ai_reason"].apply(
                lambda r: "DGS1数値ベース" if "AI分析なし" in str(r) else (
                    "FOMC声明分析（Grok）" if r else "DGS1数値ベース"))
    else:
        ctx_df = pd.DataFrame(columns=FED_CONTEXT_COLUMNS)

    zq_ticker, zq_price, zq_rate = get_zq_futures(target_date)
    ff_current = get_ff_current()
    if ff_current is None:
        ff_current = 3.625  # 現行誘導目標 3.50-3.75% の中心値（FRED取得失敗時の fallback）

    cuts_implied = None
    if zq_rate is not None and ff_current is not None:
        cuts_implied = round((ff_current - zq_rate) / 0.25, 2)

    record_month = target_date.strftime("%Y-%m")
    already = (not ctx_df.empty and "record_date" in ctx_df.columns and
               ctx_df["record_date"].str.startswith(record_month).any())

    def _n(v):
        return "" if v is None else str(v)

    # [[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]（2026-10-26）: その月の行があっても、行が判定に使った声明より新しい声明が
    # 出ていれば、声明を取り直してREGIME・主眼を判定し直し、同じ月の行を書き換える（record_dateは判定した日）
    last_idx = ctx_df[ctx_df["record_date"].str.startswith(record_month)].index[-1] if already else None
    rejudge = already and newer_fomc_statement(ctx_df.loc[last_idx, "fomc_date"], target_date) is not None

    def _update_rates(idx):
        ctx_df.loc[idx, "ff_current"] = str(ff_current)
        ctx_df.loc[idx, "updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if zq_rate is not None:
            ctx_df.loc[idx, "zq_ticker"]    = zq_ticker or ""
            ctx_df.loc[idx, "zq_price"]     = _n(zq_price)
            ctx_df.loc[idx, "zq_rate"]      = _n(zq_rate)
            ctx_df.loc[idx, "cuts_implied"] = _n(cuts_implied)

    if already and not rejudge:
        _update_rates(last_idx)
    else:
        fomc_date, stmt_text, fomc_source = fetch_latest_fomc_statement(target_date)
        if stmt_text:
            analysis = analyze_fomc_with_grok(
                fomc_date or target_date.strftime("%Y-%m-%d"),
                stmt_text, ff_current, zq_rate if zq_rate is not None else ff_current,
                cuts_implied if cuts_implied is not None else 0)
        else:
            analysis = _fallback_regime(ff_current, zq_rate, cuts_implied)
            fomc_date = target_date.strftime("%Y-%m-%d")

        new_row = {
            "record_date":      target_date.strftime("%Y-%m-%d"),
            "fomc_date":        fomc_date or "",
            "regime":           analysis.get("regime", "BALANCED"),
            "dominant_concern": analysis.get("dominant_concern", "BALANCED"),
            "dominant_label":   analysis.get("dominant_label", "両睨み"),
            "ff_current":       str(ff_current),
            "zq_ticker":        zq_ticker or "",
            "zq_price":         _n(zq_price),
            "zq_rate":          _n(zq_rate),
            "cuts_implied":     _n(cuts_implied),
            "ai_reason":        analysis.get("ai_reason", ""),
            "regime_source":    analysis.get("regime_source", "DGS1数値ベース"),
            "updated_at":       datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            # 予備（FOMCの予定のキャッシュ）の声明で判定した行は "cache"（[[EXTERNAL-SOURCE-CHANGE-WATCH-1]] A2）
            "fomc_date_source": fomc_source if stmt_text else "",
        }
        if rejudge and analysis.get("regime_source") != "FOMC声明分析（Grok）":
            # 声明の本文かGrokが取れなかった: 前の声明のGrokの判定を数値ベースで上書きしない（次の実行で取り直す）
            logger.warning(f"新しいFOMC声明（{fomc_date}）を判定し直せなかった。{record_month}の行は前の声明のまま")
            _update_rates(last_idx)
        elif rejudge:
            logger.info(f"新しいFOMC声明（{fomc_date}）で判定し直し、{record_month}の行を書き換える"
                        f"（前の声明 {ctx_df.loc[last_idx, 'fomc_date']}）")
            for k, v in new_row.items():
                ctx_df.loc[last_idx, k] = v
        else:
            ctx_df = pd.concat([ctx_df, pd.DataFrame([new_row])], ignore_index=True)

    os.makedirs(BASE_DATA_DIR, exist_ok=True)
    ctx_df.to_csv(FED_CONTEXT_PATH, index=False, encoding="utf-8")
    logger.info(f"Fed context saved: {FED_CONTEXT_PATH}")


def newer_fomc_statement(row_fomc_date: str, target_date: date):
    """行が判定に使った声明（row_fomc_date）より新しい声明が target_date 以前に出ていれば、その (日付, パス)。無ければ None。
    予定のページが取れないときも None（判定し直さない）。"""
    fomc_date, path = find_latest_fomc_statement(target_date)
    if fomc_date and fomc_date > str(row_fomc_date or ""):
        return fomc_date, path
    return None


def refresh_fed_context_on_new_statement(target_date: date) -> bool:
    """毎日の実行から呼ぶ（[[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]、2026-10-26）。最新の行の声明より新しい声明が
    出ていれば update_fed_context() で判定し直す（Grokを呼ぶ）。無ければ何も書かず、Grok・FREDも呼ばない。
    update_fed_context()は週1回の--update-scheduleだけなので、これが無いと会合の後の土曜まで反映されない。"""
    if not os.path.exists(FED_CONTEXT_PATH):
        return False
    try:
        fc = pd.read_csv(FED_CONTEXT_PATH, dtype=str).fillna("")
        last_fomc = fc.iloc[-1]["fomc_date"] if not fc.empty else ""
    except Exception as e:
        logger.warning(f"fed_context read: {e}")
        return False
    newer = newer_fomc_statement(last_fomc, target_date)
    if newer is None:
        logger.info(f"新しいFOMC声明なし（最新の行の声明 {last_fomc or '不明'}）")
        return False
    logger.info(f"新しいFOMC声明 {newer[0]}（最新の行の声明 {last_fomc}）→ Fed contextを判定し直す")
    update_fed_context(target_date)
    return True

# ─────────────────────────────────────────────────────────────────
#  週次AI解説（--weekly-analysis）
# ─────────────────────────────────────────────────────────────────
def load_weekly_analysis() -> pd.DataFrame:
    if not os.path.exists(WEEKLY_ANALYSIS_PATH):
        return pd.DataFrame(columns=WEEKLY_ANALYSIS_COLUMNS)
    try:
        df = pd.read_csv(WEEKLY_ANALYSIS_PATH, encoding="utf-8", dtype=str).fillna("")
        for c in WEEKLY_ANALYSIS_COLUMNS:
            if c not in df.columns:
                df[c] = ""
        # 不正行フィルタ（analysis_dateが空またはYYYY-MM-DD形式でない行を除去）
        df = df[df["analysis_date"].str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)]
        return df.reset_index(drop=True)
    except Exception as e:
        logger.warning(f"weekly_analysis.csv read error: {e}")
        return pd.DataFrame(columns=WEEKLY_ANALYSIS_COLUMNS)

def save_weekly_analysis(df: pd.DataFrame):
    os.makedirs(BASE_DATA_DIR, exist_ok=True)
    df = df.drop_duplicates(subset=["analysis_date"], keep="last")
    df = df.sort_values("analysis_date").reset_index(drop=True)
    df.to_csv(WEEKLY_ANALYSIS_PATH, index=False, encoding="utf-8")
    logger.info(f"weekly_analysis.csv saved: {WEEKLY_ANALYSIS_PATH} ({len(df)} rows)")

# ── スコア推移（画面のチャート・比較バー・L3スライダーが読む data/05_score_history.json）──────────────
# [[DUPLICATE-RULES-ZERO-EPIC-1]] 規則11（2026-11-29、Koichi決定）: 画面は過去日のスコアを計算せず、ここで書く系列を読む。
#   - 基準変更の線（05_weekly_analysis.csv で basis が入った最初の日 = basis_start）より前: 当時に記録された値（週次の行の score）だけ。
#     過去は作り直さない・記録の無い日は補間せず点を出さない（source=recorded）
#   - 線から後: STEP-RULES-1 の値（その日の events から _compute_current_score。一度書いた日は書き直さない。source=step_rules）
#   - recomputed（再計算の参考値）: 過去の指標データから全日のスコアを今の基準（STEP-RULES-1）で計算し直した系列（2026-11-29 追加）。
#     画面の線はこれ・点は上の記録（points）。記録の値とは別のキーで、毎回 events から計算し直す（記録は作り直さない）
SCORE_HISTORY_PATH = os.path.join(BASE_DATA_DIR, "05_score_history.json")


def build_score_history(weekly: pd.DataFrame, events: pd.DataFrame, target_date: date, existing: dict | None = None) -> dict:
    """スコア推移の中身（JSON にする dict）。weekly=05_weekly_analysis.csv、existing=前に書いた JSON（線より後の日は書き直さない）"""
    rows = weekly.sort_values("analysis_date") if weekly is not None and len(weekly) else weekly
    basis_rows = [] if rows is None else [r for _, r in rows.iterrows() if str(r.get("basis", "")).strip() == STEP_RULES_BASIS]
    basis_start = min((r["analysis_date"] for r in basis_rows), default=None)
    points: dict = {}
    if rows is not None:
        for _, r in rows.iterrows():
            d = str(r["analysis_date"])
            try:
                sc = int(float(r["score"]))
            except (ValueError, TypeError):
                continue
            if basis_start is None or d < basis_start:
                if not str(r.get("basis", "")).strip():
                    points[d] = {"date": d, "score": sc, "source": "recorded"}
            else:
                points[d] = {"date": d, "score": sc, "source": "step_rules"}      # 週次の行（基準が入っている）の値
    if basis_start is not None:
        for p_ in (existing or {}).get("points", []):
            if p_.get("source") == "step_rules" and p_["date"] >= basis_start and p_["date"] not in points:
                points[p_["date"]] = {"date": p_["date"], "score": p_["score"], "source": "step_rules"}
        d = datetime.strptime(basis_start, "%Y-%m-%d").date()
        while d <= target_date:
            ds = d.strftime("%Y-%m-%d")
            if ds not in points:
                sc = _compute_current_score(events, d)["score"]
                if sc is not None:
                    points[ds] = {"date": ds, "score": int(sc), "source": "step_rules"}
            d += timedelta(days=1)
    return {"basis": STEP_RULES_BASIS, "basis_start": basis_start, "points": [points[k] for k in sorted(points)]}


def build_recomputed_series(events: pd.DataFrame, end_date: date) -> list:
    """過去の指標データから、全日（暦日）のスコアを今の基準（STEP-RULES-1）で計算した系列 [[日付, スコア], ...]。
    スコアを出せない日（使える指標の重みが足りない日）は点が無い。各日は、その日までに公開済みの行だけで計算する（先読みしない）"""
    index = build_score_index(events)
    firsts = [arr[0][0] for arr in index.values() if arr]
    if not firsts:
        return []
    d = (_EPOCH + timedelta(milliseconds=min(firsts))).date()
    out = []
    while d <= end_date:
        sc = score_from_index(index, d)["score"]
        if sc is not None:
            out.append([d.strftime("%Y-%m-%d"), int(sc)])
        d += timedelta(days=1)
    return out


def build_current_block(index: dict, target_date: date) -> dict:
    """現在の8指標（画面のカード・ヘッダーの点）。画面は計算せずこれを読む（規則11）。value=None は使えない指標。
    score は段の表を境目の幅で補間した点（_step_score）、signal は段の名前（bull/neutral/caution/bear）"""
    cur = score_from_index(index, target_date)
    items = []
    for name, key in SCORE_INDICATOR_KEYS:
        info = cur["indicators"][key]
        item = {"key": key, "name": name, "value": info["value"], "date": info["date"], "trend": info["trend"],
                "weight": SCORE_WEIGHTS[key]}
        if info["value"] is not None:
            item["score"] = _step_score(key, info["value"], info["trend"])
            item["signal"] = _step_signal(key, info["value"], info["trend"])[1]
        items.append(item)
    return {"as_of": target_date.strftime("%Y-%m-%d"), "score": cur["score"], "weight_total": cur["weight_total"], "indicators": items}


def update_score_history(target_date: date, events: pd.DataFrame | None = None, path: str = SCORE_HISTORY_PATH) -> dict:
    """data/05_score_history.json を作り直して書く（線より前は記録だけ・線より後の既存の日は残す）"""
    from common.json_io import atomic_write_json
    existing = None
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                existing = json.load(f)
        except (OSError, ValueError):
            existing = None
    events = load_events() if events is None else events
    doc = build_score_history(load_weekly_analysis(), events, target_date, existing)
    doc["recomputed_basis"] = STEP_RULES_BASIS
    doc["recomputed"] = build_recomputed_series(events, target_date)
    doc["current"] = build_current_block(build_score_index(events), target_date)
    atomic_write_json(path, doc, indent=None)      # 約1万点の系列なので1行にまとめる（画面が読むだけ）
    return doc


_EPOCH = datetime(1970, 1, 1)

def _to_ms(dt: datetime) -> float:
    """datetime → ミリ秒（1970-01-01基準）。Windowsの timestamp() バグ回避。"""
    return (dt - _EPOCH).total_seconds() * 1000

_TZ_NY = ZoneInfo("America/New_York")


def _known_cutoff_utc(target_date: date) -> datetime:
    """target_date（米国の日付）の米国東部時間23:59:59をUTCに直した時刻（naive、UTC）。"""
    end_ny = datetime.combine(target_date, datetime.max.time().replace(microsecond=0), tzinfo=_TZ_NY)
    return end_ny.astimezone(timezone.utc).replace(tzinfo=None)


def _parse_updated_at_utc(v) -> datetime | None:
    """events.csvのupdated_at（'YYYY-MM-DD HH:MM:SS'、UTC）を読む。読めなければNone（除外しない）。"""
    s = str(v or "").strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def _parse_known_at_utc(v) -> datetime | None:
    """known_at（'YYYY-MM-DDTHH:MM:SSZ'、UTC）を読む（naive、UTC）。読めなければNone。"""
    s = str(v or "").strip()
    if not s:
        return None
    try:
        return datetime.strptime(s.rstrip("Z"), "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return None


# M-5 STEP 1: スコアを出すのに要る、使える指標の重みの合計（%）。index.html の SCORE_MIN_WEIGHT と同じ値
SCORE_MIN_WEIGHT = 50

# [[MACRO-PULSE-CARD-HEALTHBAR-MISMATCH-1]]（M-5 STEP 5）・[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則12（2026-11-29）: 8指標のスコアの段の定義の正は
# common/step_rules.py の MACRO_SIGNAL_STEPS。画面（index.html）は写しを持たず、ここから書き出す data/05_signal_steps.json を読む
from common.step_rules import MACRO_SIGNAL_STEPS as SIGNAL_STEPS, write_signal_steps_json   # noqa: E402


def _step_signal(key: str, val: float, trend_dir: int = 0) -> tuple:
    """SIGNAL_STEPS で (点数, 段の名前〈bull/neutral/caution/bear〉)。index.html の stepSignal() と同じ。"""
    d = SIGNAL_STEPS[key]
    for t in d["tiers"]:
        hit = val < t["x"] if t["cmp"] == "<" else val > t["x"] if t["cmp"] == ">" else val >= t["x"]
        if hit:
            tr = t.get("trend")
            if tr and trend_dir == tr["dir"]:
                return t["score"] + tr["add"], tr["signal"]
            return t["score"], t["signal"]
    return d["else"]["score"], d["else"]["signal"]


def _step_score(key: str, val: float, trend_dir: int = 0) -> float:
    """点数。境目の幅（SIGNAL_STEPS の各段の "w"）の中は直線補間（common/step_rules.py::ramp_score、L=3。
    [[MARKETPULSE-REVIEW-EPIC-1]] 順4）。段の名前（signal）は今までどおり段で決める（_step_signal）。幅の外は今までの段の点数と同じ"""
    from common.step_rules import ramp_score
    return ramp_score(SIGNAL_STEPS[key], val, trend_dir)


# 局面の境目（スコア）と、境目の幅（ヒステリシス。前の公開の局面から、境目を2pt越えたときだけ切り替える。
# MACRO の局面だけは、遅れを避けるため2pt〈試算は1〜3ptを比べた。3ptだと切り替えが1〜2日遅れる〉）
PHASE_BOUNDS = (30, 52, 70)
PHASE_LABELS = ("拡張", "踊り場", "後退入口", "後退")
PHASE_BAND = 2.0
from common.step_rules import BASIS_ID as STEP_RULES_BASIS   # 週次の行に書く「判定の基準」の版（画面のグラフに、基準を変えた日の線を引く）


def phase_of_score(score: float, prev_phase=None) -> str:
    """局面。prev_phase（前の公開の局面）があれば境目の幅つき（common/step_rules.py::hysteresis）、無ければその日の段の判定"""
    from common.step_rules import hysteresis
    return hysteresis(prev_phase, score, PHASE_BOUNDS, PHASE_LABELS, PHASE_BAND)


# スコアの8指標（events.csv の indicator 名 → キー）と重み
SCORE_INDICATOR_KEYS = [
    ('Yield Curve 10Y-2Y', 'yc'),
    ('HY Spread', 'hy'),
    ('Philadelphia Fed Manufacturing', 'philly'),
    ('Chicago Fed National Activity', 'cfnai'),
    ('Initial Claims 4W MA', 'claims'),
    ('Building Permits', 'cbcc2'),
    ('Michigan Consumer Sentiment', 'cbcc'),
    ('Sahm Rule Recession Indicator', 'sahm'),
]
SCORE_WEIGHTS = {'yc': 20, 'hy': 15, 'philly': 18, 'cfnai': 12, 'claims': 10, 'cbcc2': 10, 'cbcc': 8, 'sahm': 7}


def build_score_index(events: pd.DataFrame) -> dict:
    """events.csv から、スコアの8指標ごとの行の索引を作る（日ごとの計算を速くするため、1回だけ作る）。
    indicator → [(d_ms, actual, date_str, known_utc, rev_state)] を d_ms の昇順（同じ日は行の順）に並べたもの。
    rev_state: None＝改定値なし、(revised_at, 値 or None〈読めない〉)。target_date ごとの絞り込みは score_from_index"""
    wanted = {n for n, _ in SCORE_INDICATOR_KEYS}
    out: dict = {n: [] for n in wanted}
    for r in events.to_dict("records"):
        ind = r.get("indicator", "")
        actual_str = str(r.get("actual", "")).strip()
        date_str = str(r.get("release_date", "")).strip()
        if ind not in wanted or not actual_str or not date_str:
            continue
        try:
            val = float(actual_str)
            d_ms = _to_ms(datetime.strptime(date_str, "%Y-%m-%d"))
        except (ValueError, TypeError):
            continue
        known_utc = _parse_known_at_utc(r.get("known_at", "")) or _parse_updated_at_utc(r.get("updated_at", ""))
        rev_str = str(r.get("revised_actual", "")).strip()
        rev_at = _parse_known_at_utc(r.get("revised_at", ""))
        rev = None
        if rev_str and rev_at is not None:
            try:
                rev = (rev_at, float(rev_str))
            except (ValueError, TypeError):
                rev = (rev_at, None)       # 改定値が読めない行は、改定が有効な日には使わない（従来の動き）
        out[ind].append((d_ms, val, date_str, known_utc, rev))
    for ind in out:
        out[ind].sort(key=lambda x: x[0])
    return out


def _compute_current_score(events: pd.DataFrame, target_date: date, prev_phase=None) -> dict:
    """events.csv から target_date 時点のスコアと各指標の値を計算する。prev_phase: 前の公開の局面（局面の境目の幅に使う。
    無ければ、その日の段の判定＝初日・7日前や30日前の比較用の計算）。日ごとに何度も呼ぶときは build_score_index を1回作って
    score_from_index を呼ぶ（同じ計算）"""
    return score_from_index(build_score_index(events), target_date, prev_phase)


def score_from_index(index: dict, target_date: date, prev_phase=None) -> dict:
    """build_score_index の索引から target_date 時点のスコアと各指標の値を計算する（_compute_current_score の本体）。"""
    import bisect
    target_ms = _to_ms(datetime.combine(target_date, datetime.max.time()))
    known_cutoff_utc = _known_cutoff_utc(target_date)

    # [[MACRO-PULSE-CLAIMS-RELEASE-ID-WRONG-1]]・[[MACRO-PULSE-AI-DELTA-LOOKAHEAD-1]]:
    # 行は観測日に置くため、その日までに書き込まれた（＝公開済みの）行だけを使う
    # （index.htmlのidxLatestKnownAsOf()〈MACRO-BUG-1〉と同じ考え方の先読み除外）。
    # known_at（その値が使えるようになった時刻、無ければ updated_at。UTC）が、target_date の米国東部時間23:59:59をUTCに直した時刻より後の行は外す。
    # 計算日の時点で改定値が書かれていれば改定値を使う（M-3 STEP 2）。最新3点（トレンド用）だけ後ろから集める
    def last3(ind):
        arr = index.get(ind, [])
        hi = bisect.bisect_right(arr, target_ms, key=lambda x: x[0])
        got = []
        for k in range(hi - 1, -1, -1):
            d_ms, val, date_str, known_utc, rev = arr[k]
            if known_utc is not None and known_utc > known_cutoff_utc:
                continue
            if rev is not None and rev[0] <= known_cutoff_utc:
                if rev[1] is None:
                    continue
                val = rev[1]
            got.append((d_ms, val, date_str))
            if len(got) == 3:
                break
        got.reverse()
        return got

    def latest(ind):
        arr = last3(ind)
        return (arr[-1][1], arr[-1][2]) if arr else (None, None)

    def trend3(ind):
        arr = last3(ind)
        if len(arr) < 2:
            return 0, []
        changes = [arr[i][1] - arr[i - 1][1] for i in range(1, len(arr))]
        avg = sum(changes) / len(changes)
        return (1 if avg > 0 else -1 if avg < 0 else 0), changes

    indicators = {}
    score_inputs = []

    # 各指標の最新値を取得
    indicator_keys = SCORE_INDICATOR_KEYS
    weights = SCORE_WEIGHTS

    for ind_name, key in indicator_keys:
        val, val_date = latest(ind_name)
        trend_dir, _ = trend3(ind_name)
        indicators[key] = {'name': ind_name, 'value': val, 'date': val_date, 'trend': trend_dir}

        if val is None:
            continue

        # スコア計算（ヘルスバーと同じ段の表 SIGNAL_STEPS。カードは画面が Python の current を読む。MACRO-BUG-1 の
        # philly/claims のトレンド補正±10pt も表の trend に入っている）
        s = _step_score(key, val, trend_dir)

        score_inputs.append({'key': key, 'score': s, 'weight': weights.get(key, 0)})

    total_w = sum(si['weight'] for si in score_inputs)
    # M-3 STEP 3・M-5 STEP 1: 使える指標の重みの合計（8指標で100）が SCORE_MIN_WEIGHT 未満の日はスコアを出さない（None）。
    # 1996年より前はSahm Rule（重み7）だけでスコアが決まり、後退の後に88で高止まりしていた（M-4 STEP 1）
    if total_w < SCORE_MIN_WEIGHT:
        return {
            'score': None,
            'phase': 'データ不足',
            'indicators': indicators,
            'score_inputs': score_inputs,
            'weight_total': total_w,
        }
    raw_score = sum(si['score'] * si['weight'] for si in score_inputs) / total_w
    score = round(raw_score)

    phase = phase_of_score(score, prev_phase)

    return {
        'score': score,
        'phase': phase,
        'indicators': indicators,
        'score_inputs': score_inputs,
        'weight_total': total_w,
    }

# 型E（[[MARKETPULSE-REVIEW-EPIC-1]] 順2、2026-11-27）: AIの説明が計算と合わない（寄与0のフィラデルフィア連銀・失業保険申請を
# スコア変動の理由に挙げた）のは、AIに各指標の点数と寄与を渡していなかったため。計算の定義（SIGNAL_STEPS の点数×重み）から作る
INDICATOR_ALIASES = {
    "yc": ("イールドカーブ", "逆イールド", "10Y-2Y", "Yield Curve"),
    "hy": ("HYスプレッド", "HY Spread", "ハイイールド"),
    "philly": ("フィラデルフィア", "Philadelphia"),
    "cfnai": ("シカゴ連銀", "CFNAI", "Chicago Fed"),
    "claims": ("失業保険", "新規失業", "Initial Claims", "Claims"),
    "cbcc2": ("住宅着工", "建築許可", "Building Permits", "Permits"),
    "cbcc": ("ミシガン", "消費者信頼", "Michigan"),
    "sahm": ("サーム", "Sahm"),
}
CONTRIB_EPS = 0.05     # この値（pt）未満の寄与は0とみなす


def score_contributions(cur: dict, prev: dict) -> list:
    """スコアの前の時点（prev）からの変化を、指標ごとの寄与（pt）に分ける。score = Σ(点数×重み)/使える重みの合計 なので、
    指標の寄与 = 点数×重み/重みの合計（今）− 点数×重み/重みの合計（前）。全部足すと、丸める前のスコアの変化に一致する。
    戻り値: [{key, name, value, score_now, score_prev, weight, contribution, zero}]（寄与の絶対値の大きい順）。出せなければ []"""
    if not cur or not prev or cur.get("score") is None or prev.get("score") is None:
        return []
    now = {si["key"]: si for si in cur.get("score_inputs") or []}
    pre = {si["key"]: si for si in prev.get("score_inputs") or []}
    w_now, w_pre = cur.get("weight_total") or 0, prev.get("weight_total") or 0
    if not w_now or not w_pre:
        return []
    rows = []
    for key in sorted(set(now) | set(pre)):
        a, b = now.get(key), pre.get(key)
        c = ((a["score"] * a["weight"] / w_now) if a else 0.0) - ((b["score"] * b["weight"] / w_pre) if b else 0.0)
        info = (cur.get("indicators") or {}).get(key) or {}
        rows.append({"key": key, "name": info.get("name") or key, "value": info.get("value"),
                     "score_now": a["score"] if a else None, "score_prev": b["score"] if b else None,
                     "weight": (a or b)["weight"], "contribution": round(c, 2), "zero": abs(c) < CONTRIB_EPS})
    rows.sort(key=lambda r: -abs(r["contribution"]))
    return rows


def zero_contribution_mentions(text: str, contributions: list) -> list:
    """寄与0の指標を、文章（スコア変動の要因分析）が理由に挙げていないかの検査。挙げた指標の key の一覧"""
    out = []
    for r in contributions or []:
        if r["zero"] and any(a in (text or "") for a in INDICATOR_ALIASES.get(r["key"], ())):
            out.append(r["key"])
    return out


def _compute_score_change(events: pd.DataFrame, target_date: date, days_back: int) -> int:
    """N日前のスコアとの差分を計算"""
    past_date = target_date - timedelta(days=days_back)
    current = _compute_current_score(events, target_date)
    past = _compute_current_score(events, past_date)
    if current['score'] is None or past['score'] is None:
        return 0
    return current['score'] - past['score']

def _score_change_vs_prev_snapshot(score: int, target_date: date, wa_df: pd.DataFrame,
                                   max_gap_days: int = 13) -> int | None:
    """[[MACRO-PULSE-AI-DELTA-LOOKAHEAD-1]]: target_dateより前で直近の週次スナップショット（target_dateの
    max_gap_days日前以降）のスコアとの差。該当が無ければNone。"""
    if wa_df is None or wa_df.empty:
        return None
    t = target_date.strftime("%Y-%m-%d")
    lo = (target_date - timedelta(days=max_gap_days)).strftime("%Y-%m-%d")
    prev = wa_df[(wa_df["analysis_date"] < t) & (wa_df["analysis_date"] >= lo)].sort_values("analysis_date")
    for _, r in prev.iloc[::-1].iterrows():
        try:
            return int(score) - int(float(r["score"]))
        except (ValueError, TypeError):
            continue
    return None


def _get_recent_events_summary(events: pd.DataFrame, target_date: date, days: int = 7) -> list:
    """直近N日間の主要指標発表をサマリとして取得"""
    DAILY_INDS = {'Yield Curve 10Y-2Y', 'HY Spread', 'VIX', 'Michigan Inflation 5Y'}
    cutoff = (target_date - timedelta(days=days)).strftime("%Y-%m-%d")
    target_str = target_date.strftime("%Y-%m-%d")

    recent = []
    for _, r in events.iterrows():
        ind = str(r.get("indicator", "")).strip()
        rd = str(r.get("release_date", "")).strip()
        if ind in DAILY_INDS or not rd:
            continue
        if cutoff <= rd <= target_str:
            actual = r.get("actual", "")
            surprise = r.get("surprise", "")
            recent.append({
                'indicator': ind,
                'date': rd,
                'actual': actual,
                'surprise': surprise,
            })
    return sorted(recent, key=lambda x: x['date'], reverse=True)

def generate_weekly_analysis_with_grok(target_date: date, score_data: dict,
                                        recent_events: list,
                                        score_1w: int, score_1m: int,
                                        fed_context: dict,
                                        indicator_deltas: dict = None,
                                        contributions: list = None) -> dict:
    """xAI Grok APIで週次AI解説を生成"""
    api_key = os.environ.get("XAI_API_KEY", "")
    if not api_key:
        logger.warning("XAI_API_KEY not set. Generating fallback analysis.")
        return _fallback_weekly_analysis(target_date, score_data, score_1w, score_1m)

    # 指標サマリを構築（差分情報を含む）
    # 逆方向指標（値が上がると景気悪化）
    INVERSE_INDICATORS = {'HY Spread', 'Initial Claims 4W MA', 'Sahm Rule Recession Indicator'}

    ind_lines = []
    for key, info in score_data['indicators'].items():
        val = info['value']
        if val is None:
            continue
        trend_str = '↑上昇' if info['trend'] > 0 else '↓下降' if info['trend'] < 0 else '→横ばい'
        is_inverse = info['name'] in INVERSE_INDICATORS
        direction_note = '（※この指標は上昇=悪化、下降=改善）' if is_inverse else ''

        delta_info = ""
        if indicator_deltas and info['name'] in indicator_deltas:
            d = indicator_deltas[info['name']]
            # Initial Claimsは件数なので整数フォーマット
            if info['name'] == 'Initial Claims 4W MA':
                w = f"{d['delta_1w']:+,.0f}件" if d['delta_1w'] is not None else "N/A"
                m = f"{d['delta_1m']:+,.0f}件" if d['delta_1m'] is not None else "N/A"
            else:
                w = f"{d['delta_1w']:+.2f}" if d['delta_1w'] is not None else "N/A"
                m = f"{d['delta_1m']:+.2f}" if d['delta_1m'] is not None else "N/A"
            delta_info = f", 週差: {w}, 月差: {m}"
        # [[MACRO-PULSE-STALENESS-DISCLOSURE-GAP-1]]対応: 各指標の観測日を
        # 付記し、AI生成コメントが遅延データ（CFNAI・Building Permits等）を
        # 「直近」と誤って記述するリスクを防ぐ。info['date']は
        # _compute_current_score()のlatest()で値と同時に取得済み
        # （valがNoneでない場合はdateも必ず設定される）。
        obs_date = info.get('date') or '不明'
        ind_lines.append(f"  - {info['name']}: {val} (観測日: {obs_date}, トレンド: {trend_str}{delta_info}){direction_note}")

    # 点数と寄与（型E）: 計算の定義から作った数字だけを渡す。寄与0（点数が前の時点と同じ）の指標は理由に挙げさせない
    contrib_lines, zero_names = [], []
    for r in contributions or []:
        if r["score_now"] is None:
            continue
        prev_txt = "なし" if r["score_prev"] is None else str(r["score_prev"])
        tag = "（寄与0）" if r["zero"] else ""
        contrib_lines.append(f"  - {r['name']}: 点数 {r['score_now']}（1週前 {prev_txt}）, 重み {r['weight']}, 寄与 {r['contribution']:+.2f}pt{tag}")
        if r["zero"]:
            zero_names.append(r["name"])
    contrib_total = round(sum(r["contribution"] for r in contributions or []), 2)

    # 直近発表イベント
    event_lines = []
    for ev in recent_events[:10]:
        surp = ev['surprise']
        surp_str = f", サプライズ: {surp}" if surp else ""
        event_lines.append(f"  - {ev['date']} {ev['indicator']}: {ev['actual']}{surp_str}")

    # FED context
    regime = fed_context.get('regime', 'BALANCED')
    ff_rate = fed_context.get('ff_current', '—')
    cuts = fed_context.get('cuts_implied', '—')

    prompt = f"""あなたは米国マクロ経済の専門アナリストです。以下のデータに基づいて、個人投資家向けの週次景気解説を日本語で作成してください。

【重要】スコアの解釈ルール:
- このスコアは「景気後退リスク」を測るもので、0=景気好調（後退リスクなし）、100=景気後退の可能性が高い、です。
- スコアが低いほど景気は良好です。スコア24は「後退リスクが低い=景気が良い」という意味です。
- 「スコアが低い」ことをネガティブに表現しないでください。「リスクが低い」「良好」と表現してください。
- フェーズ: 0-30=拡張（好調）、30-52=踊り場、52-70=後退入口、70-100=後退

【重要】指標の方向性ルール:
- 多くの指標は「上昇=景気改善」だが、以下の3指標は逆方向（上昇=景気悪化）:
  - HY Spread: 上昇=信用リスク拡大=悪化、下降=改善
  - Initial Claims 4W MA: 上昇=失業増加=悪化、下降=改善
  - Sahm Rule Recession Indicator: 上昇=後退リスク上昇=悪化、下降=改善
- 差分を言及する際は、この方向性を踏まえて「改善」「悪化」を正しく使い分けてください。

■ 現在の景気後退リスクスコア: {score_data['score']}/100 (フェーズ: {score_data['phase']})
■ 先週比: {score_1w:+d}pt, 前月比: {score_1m:+d}pt （マイナス=改善、プラス=悪化）
■ FED政策局面: {regime}, FF金利: {ff_rate}%, 利下げ織り込み: {cuts}回

■ 8指標の最新値（週差=1週間前との差分、月差=1ヶ月前との差分）:
{chr(10).join(ind_lines)}

■ 8指標の点数と寄与（スコアの計算そのもの。寄与の合計 {contrib_total:+.2f}pt ＝ 1週前の計算とのスコアの差）:
{chr(10).join(contrib_lines) if contrib_lines else '  （計算できず）'}
【重要】スコアの変動の理由（factor_analysis）は、上の「寄与」が0でない指標だけを、寄与の絶対値の大きい順に挙げること。
寄与0の指標（{('、'.join(zero_names)) if zero_names else 'なし'}）は、値や週差が動いていても、スコアの変動の理由に挙げない（点数が変わらないため）。

■ 直近1週間の主要発表:
{chr(10).join(event_lines) if event_lines else '  なし'}

以下のJSON形式で回答してください（マークダウンなし、バッククォートなし）:
{{"summary":"全体の景気判断を3〜4文で簡潔に（150字以内）","factor_analysis":"スコア変動の要因分析を3〜5文で。各指標の差分データを根拠として言及すること（200字以内）","watchpoints":"今後1〜2週間で注視すべきポイントを2〜3個（200字以内）","indicator_comments":"Yield Curve 10Y-2Y:コメント;HY Spread:コメント;Philadelphia Fed Manufacturing:コメント;Chicago Fed National Activity:コメント;Initial Claims 4W MA:コメント;Building Permits:コメント;Michigan Consumer Sentiment:コメント;Sahm Rule Recession Indicator:コメント の形式で必ず半角セミコロン(;)で8個に区切る。各コメントは20字以内。句読点に全角セミコロンや。を使わないこと"}}"""

    used_model = GROK_MODEL
    logger.info(f"Grok weekly analysis: prompt length={len(prompt)} chars")
    try:
        text = grok_text([{"role": "user", "content": prompt}], GROK_MODEL, "MACRO PULSE 週次の解説", api_key=api_key,
                         max_tokens=4096, temperature=0.3)
    except ExternalApiError as e:
        logger.error(f"Grokの呼び出しに失敗しました（週次の解説）: {e}")
        text = None
    if not text:
        return _fallback_weekly_analysis(target_date, score_data, score_1w, score_1m)

    raw = text.strip()
    logger.info(f"Grok raw response length={len(raw)} chars, first 300: {raw[:300]}")
    m = re.search(r'\{.*\}', raw, re.DOTALL)
    if m:
        result = json.loads(m.group())
        # 寄与0の指標を理由に挙げていたら、1回だけ言い直させる（挙げたままなら最初の回答をそのまま出し、警告を残す）
        bad = zero_contribution_mentions(result.get("factor_analysis", ""), contributions)
        if bad:
            names = "・".join(INDICATOR_ALIASES[k][0] for k in bad)
            logger.warning(f"weekly analysis: 寄与0の指標を理由に挙げた（{names}）。言い直させる")
            try:
                text2 = grok_text([{"role": "user", "content": prompt + f"\n\n【修正指示】前の回答の factor_analysis は寄与0の指標（{names}）を理由に挙げていた。"
                                   "それらを除き、寄与が0でない指標だけで書き直し、同じJSON形式で全体を回答すること。"}],
                                  GROK_MODEL, "MACRO PULSE 週次の解説（言い直し）", api_key=api_key, max_tokens=4096, temperature=0.3)
                m2 = re.search(r'\{.*\}', (text2 or "").strip(), re.DOTALL)
                if m2:
                    result2 = json.loads(m2.group())
                    if not zero_contribution_mentions(result2.get("factor_analysis", ""), contributions):
                        result = result2
                    else:
                        logger.warning("weekly analysis: 言い直しでも寄与0の指標を挙げた。最初の回答を使う")
            except (ExternalApiError, ValueError) as e:
                logger.warning(f"weekly analysis: 言い直しに失敗（{type(e).__name__}）。最初の回答を使う")
        result["_used_model"] = used_model
        logger.info(f"Weekly analysis generated via Grok ({used_model}).")
        return result
    else:
        logger.warning(f"No JSON found in Grok response. Full response: {raw[:500]}")

    return _fallback_weekly_analysis(target_date, score_data, score_1w, score_1m)

def _fallback_weekly_analysis(target_date, score_data, score_1w, score_1m):
    """Grok失敗時のフォールバック"""
    score = score_data['score']
    phase = score_data['phase']
    direction = "改善" if score_1w < 0 else "悪化" if score_1w > 0 else "横ばい"

    return {
        "summary": f"景気後退リスクスコアは{score}/100（{phase}局面）。先週比{score_1w:+d}ptで{direction}傾向。AI解説は生成できませんでした（ルールベース判定）。",
        "factor_analysis": f"先週比{score_1w:+d}pt、前月比{score_1m:+d}ptの変動。{GROK_UNAVAILABLE_TEXT}。",
        "watchpoints": f"{GROK_UNAVAILABLE_TEXT}。各指標の個別トレンドを確認してください。",
        "indicator_comments": "",
    }

def run_weekly_analysis(target_date: date):
    """週次AI解説のメイン処理"""
    logger.info(f"=== Weekly Analysis | {target_date} ===")

    events = load_events()
    if events.empty:
        logger.warning("No events data. Skipping weekly analysis.")
        return

    # 現在のスコアと指標状態を計算
    score_data = _compute_current_score(events, target_date)
    if score_data['score'] is not None:
        # 局面の境目の幅（ヒステリシス）: 前の公開の局面は、前の週次の行（target_dateの13日前以降）の phase。無ければその日の段の判定
        _wa_prev = load_weekly_analysis()
        _prev_rows = _wa_prev[(_wa_prev["analysis_date"] < target_date.strftime("%Y-%m-%d"))
                              & (_wa_prev["analysis_date"] >= (target_date - timedelta(days=13)).strftime("%Y-%m-%d"))].sort_values("analysis_date")
        _prev_phase = _prev_rows.iloc[-1]["phase"] if not _prev_rows.empty and _prev_rows.iloc[-1]["phase"] in PHASE_LABELS else None
        score_data['phase'] = phase_of_score(score_data['score'], _prev_phase)
    if score_data['score'] is None:
        # M-3 STEP 3・M-5 STEP 1: 使える指標の重みが足りない。データ不足のスコアで週次スナップショットを書かない
        logger.warning("No usable indicator data (score=None). Skipping weekly analysis.")
        return
    # [[MACRO-PULSE-AI-DELTA-LOOKAHEAD-1]]: 週±は実際の前週の週次スナップショット（05_weekly_analysis.csvの前の行）との差。
    # 以前は_compute_score_change(events, target_date, 7)で7日前の時点を計算し直していたが、観測日で置いた月次指標が
    # 1週間前の時点にも入り（先読み）、直近12週すべてで0になっていた。前週のスナップショットが無いときだけ再計算する
    # （再計算もSTEP 2以降はupdated_atで先読みを除く）
    score_1w = _score_change_vs_prev_snapshot(score_data['score'], target_date, load_weekly_analysis())
    if score_1w is None:
        score_1w = _compute_score_change(events, target_date, 7)
    score_1m = _compute_score_change(events, target_date, 30)

    # 各指標の1週前・1ヶ月前との差分を計算
    score_data_1w = _compute_current_score(events, target_date - timedelta(days=7))
    score_data_1m = _compute_current_score(events, target_date - timedelta(days=30))
    indicator_deltas = {}
    for key, info in score_data['indicators'].items():
        val = info['value']
        if val is None:
            continue
        val_1w = score_data_1w['indicators'].get(key, {}).get('value')
        val_1m = score_data_1m['indicators'].get(key, {}).get('value')
        delta_1w = round(val - val_1w, 4) if val_1w is not None else None
        delta_1m = round(val - val_1m, 4) if val_1m is not None else None
        indicator_deltas[info['name']] = {
            'value': val,
            'delta_1w': delta_1w,
            'delta_1m': delta_1m,
        }

    # 直近1週間の発表イベント
    recent_events = _get_recent_events_summary(events, target_date, days=7)

    # FED context
    fed_context = {}
    if os.path.exists(FED_CONTEXT_PATH):
        try:
            fc = pd.read_csv(FED_CONTEXT_PATH, dtype=str).fillna("")
            if not fc.empty:
                fed_context = fc.iloc[-1].to_dict()
        except Exception:
            pass

    # Grok で解説生成
    analysis = generate_weekly_analysis_with_grok(
        target_date, score_data, recent_events, score_1w, score_1m, fed_context,
        indicator_deltas, contributions=score_contributions(score_data, score_data_1w)
    )

    # CSV に保存
    wa_df = load_weekly_analysis()
    # テキストフィールド内の改行・カンマ・ダブルクォートを安全な文字に置換
    # （フロントの簡易CSVパーサーはRFC 4180非準拠のため必要）
    def _sanitize(s):
        if not s:
            return s
        return (str(s)
                .replace('\n', ' ')
                .replace('\r', ' ')
                .replace('"', "'")
                .replace(',', '、')  # CSVカラム区切りとの誤認を防止
               )
    # indicator_deltas をセミコロン区切り文字列に変換
    # 形式: "指標名:値:週差:月差;..."
    deltas_str_parts = []
    for ind_name, d in indicator_deltas.items():
        w = f"{d['delta_1w']:+.2f}" if d['delta_1w'] is not None else "N/A"
        m = f"{d['delta_1m']:+.2f}" if d['delta_1m'] is not None else "N/A"
        deltas_str_parts.append(f"{ind_name}:{d['value']}:{w}:{m}")
    deltas_str = ";".join(deltas_str_parts)

    # DESIGN-13: マクロサプライズ検知
    _surprises = detect_macro_surprises(events, lookback_days=60)
    _surprises_str = ";".join(_surprises) if _surprises else ""

    new_row = {
        "analysis_date": target_date.strftime("%Y-%m-%d"),
        "score":         str(score_data['score']),
        "phase":         score_data['phase'],
        "summary":       _sanitize(analysis.get("summary", "")),
        "factor_analysis": _sanitize(analysis.get("factor_analysis", "")),
        "watchpoints":   _sanitize(analysis.get("watchpoints", "")),
        "indicator_comments": _sanitize(analysis.get("indicator_comments", "")),
        "indicator_deltas": _sanitize(deltas_str),
        "score_change_1w": str(score_1w),
        "score_change_1m": str(score_1m),
        "surprise_alerts": _sanitize(_surprises_str),
        "model":         analysis.get("_used_model", "grok-unknown"),
        "updated_at":    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "basis":         STEP_RULES_BASIS,
    }
    if _surprises:
        logger.info(f"[surprise] {len(_surprises)} alerts detected: {_surprises}")

    # 同日の既存行を上書き
    wa_df = wa_df[wa_df["analysis_date"] != target_date.strftime("%Y-%m-%d")]
    wa_df = pd.concat([wa_df, pd.DataFrame([new_row])], ignore_index=True)
    save_weekly_analysis(wa_df)

    # Discord通知
    _surprise_discord = ("\n\n⚡ **サプライズ検知:**\n" + "\n".join(f"• {a}" for a in _surprises)) if _surprises else ""
    discord_msg = (
        f"📊 **MACRO PULSE — 週次AI解説** ({target_date.strftime('%Y-%m-%d')})\n\n"
        f"**スコア: {score_data['score']}/100 ({score_data['phase']})** "
        f"(先週比{score_1w:+d} / 前月比{score_1m:+d}){_surprise_discord}\n\n"
        f"**総括:** {analysis.get('summary', '—')}\n\n"
        f"**要因分析:** {analysis.get('factor_analysis', '—')}\n\n"
        f"**注視ポイント:** {analysis.get('watchpoints', '—')}"
    )
    send_discord(discord_msg)
    logger.info("=== Weekly Analysis complete ===")

# ─────────────────────────────────────────────────────────────────
#  月次FRED指標の自動補完
#  スケジュール未登録 (Philly Fed / CFNAI / Sahm Rule 等) および
#  スケジュール済みだが FRED が空を返したイベントを毎日再試行する。
# ─────────────────────────────────────────────────────────────────
_MONTHLY_REFRESH_SET = {
    "Philadelphia Fed Manufacturing",
    "Chicago Fed National Activity",
    "NFP",
    "Initial Claims 4W MA",
    "Building Permits",
    "Sahm Rule Recession Indicator",
    "Michigan Consumer Sentiment",
}

def refresh_monthly_indicators(target_date: date, fin_ctx: dict,
                                schedule: pd.DataFrame, events: pd.DataFrame,
                                sp500_t0) -> list:
    """
    毎日の normal run で呼び出し、月次 FRED 指標を補完する。
    - FREDの最新観測日が events.csv に未登録または actual が空 → 新規追加
    - スケジュールに依存しないため Philly Fed / CFNAI / Sahm Rule も自動取得できる
    - 行はFREDの観測日に置く（M-3b。以前はscheduleの発表予定日の枠へ寄せていた）
    """
    new_rows = []
    for ind_name in _MONTHLY_REFRESH_SET:
        cfg = INDICATOR_CONFIG.get(ind_name, {})
        fred_id = cfg.get("fred_id", "")
        if not fred_id:
            continue

        val, obs_date = fred_latest(fred_id)
        if val is None or obs_date is None:
            continue

        # [[MACRO-PULSE-SLOT-ROWS-1]]（2026-10-04 指示書M-3b STEP 1）: 行は常にFREDの観測日に置く（NFPはPAYEMSの観測月の1日）。
        # 以前はscheduleの発表予定日の枠へ寄せており、枠の日付が観測日より後のため「最新の行」として選ばれ、後から書いた値
        # （確定値・改定値）が枠の日付の時点で使えたことになっていた。予定表はDiscordのリマインドなど予定に使う処理だけに残す
        release_date = obs_date
        existing = events[(events["indicator"] == ind_name) &
                          (events["release_date"] == release_date.strftime("%Y-%m-%d"))]
        if not existing.empty:
            actual_str = str(existing.iloc[0].get("actual", "")).strip()
            if actual_str not in ("", "nan"):
                continue  # 既に正常データあり → スキップ（改定値はapply_revisions()が書く）

        try:
            row = fetch_event_row(ind_name, target_date, fin_ctx, schedule, events)
            row["release_date"] = release_date.strftime("%Y-%m-%d")
            row["event_id"]     = make_event_id(ind_name, release_date)
            row["sp500_t0"] = str(sp500_t0) if sp500_t0 else ""
            new_rows.append(row)
            logger.info(f"[monthly-refresh] {ind_name}: obs={obs_date} val={val}")
            time.sleep(0.3)
        except Exception as e:
            logger.warning(f"[monthly-refresh] {ind_name}: {e}")

    if new_rows:
        logger.info(f"[monthly-refresh] {len(new_rows)} indicators refreshed.")
    return new_rows

def _store_values(fred_id: str) -> dict:
    """FRED系列ストアの全観測 {観測日: 値}。"""
    if not HAS_MACRO_DATA:
        return {}
    try:
        recs = _md_reader.get_series(fred_id) or []
    except Exception as e:
        logger.warning(f"[revisions] {fred_id}: {e}")
        return {}
    return {r["as_of"]: float(r["value"]) for r in recs if r.get("value") is not None}


def apply_revisions(events: pd.DataFrame) -> pd.DataFrame:
    """[[MACRO-PULSE-REVISION-NOT-APPLIED-1]]（2026-10-04 M-3 STEP 2）: refresh_monthly_indicators()は既に値のある
    観測の行を飛ばすため、改定値が入らなかった。観測日に置かれた既存の行について、FRED系列ストア（取得のたびに改定値で
    上書きされる）の値が、その行の今の値（revised_actual、無ければactual）と違えば、actualは変えずにrevised_actualと
    revised_at（書いた時刻）を書く。NFPはPAYEMSの水準から前月比を作って比べる。予定の枠の日付の行（観測日に置かれて
    いない行）は対象外。途中の改定は持たず、最新の改定値だけを持つ近似。"""
    if events is None or events.empty:
        return events
    for c in ("revised_actual", "revised_at"):
        if c not in events.columns:
            events[c] = ""
    now = _utc_now_str()
    changed = 0
    for ind, cfg in INDICATOR_CONFIG.items():
        fred_id = cfg.get("fred_id", "")
        if not fred_id:
            continue
        store = _store_values(fred_id)
        if not store:
            continue
        if ind == "NFP":
            ds = sorted(store)
            store = {d: round((store[d] - store[p]) * 1000) for p, d in zip(ds, ds[1:])}
        rows = events[(events["indicator"] == ind) & (events["actual"].astype(str).str.strip() != "")]
        for idx, r in rows.iterrows():
            v = store.get(r["release_date"])
            if v is None:
                continue
            cur = str(r.get("revised_actual", "")).strip() or str(r["actual"]).strip()
            try:
                if abs(float(cur) - float(v)) < 1e-9:
                    continue
            except ValueError:
                continue
            events.at[idx, "revised_actual"] = _fmt(v)
            events.at[idx, "revised_at"] = now
            changed += 1
    if changed:
        logger.info(f"[revisions] 改定値を書いた行: {changed}")
    return events


def _duplicate_risk_indicators(schedule: pd.DataFrame) -> set:
    """
    MACRO-NFP-1: run()内でscheduledループとrefresh_monthly_indicators()の
    両方から処理されうる指標（= 05_indicator_schedule.csvにも
    _MONTHLY_REFRESH_SETにも含まれる指標）のみを重複検出の対象にする。

    Sahm Rule / CFNAI等の平滑化指標は元々「隣接月で同値が続く」のが正常であり、
    一律に同値近接をNG扱いすると誤検知になるため対象外とする。

    [[MACRO-THRESHOLD-INCONSISTENCY-1]]対応（2026-09-10、05_audit.py::
    check_duplicate_events()から本体をこちらへ移動・単一化）: 元々は
    05_audit.py側にのみ実装されており、この関数が計算する「重複検出
    対象外の指標」判定がdedupe_new_rows()（実際にデータを捨てる本体）
    には反映されていなかった。このため、schedule未登録のSahm Rule・
    CFNAI MA3のような低カーディナリティ指標で、異なる観測月の正当な
    完全一致値がdedupe_new_rows()によって誤って除外されるリスクが
    残っていた（実データ確認: Sahm Ruleは930ヶ月中155件〈約17%〉が
    直前月と完全一致。CFNAI MA3は367ヶ月中1件。同一値の行をdedupe_new_
    rows()へ実際に投入し、正当な新規データが即座に誤除外されることを
    再現確認した）。監査側の判定とデータ書き込み側の判定を本関数へ
    一本化し、将来_MONTHLY_REFRESH_SET/schedule構成が変わっても両者が
    自動的に同期するようにした。
    """
    if schedule.empty:
        return set()
    scheduled_inds = set(schedule["indicator"].unique())
    return scheduled_inds & _MONTHLY_REFRESH_SET


# ─────────────────────────────────────────────────────────────────
#  MACRO-NFP-1: 同一FRED観測値の重複書き込み防止（防御的ガード）
# ─────────────────────────────────────────────────────────────────
def dedupe_new_rows(new_rows: list, events: pd.DataFrame, schedule: pd.DataFrame) -> list:
    """
    run()内で今回新規に追加しようとしている行(new_rows)のうち、
    「同一indicator×同一actual値×release_dateが指標のobs_to_release_lag以内」
    の行を重複とみなして後発分を除外する。

    scheduledループとrefresh_monthly_indicators()が同一実行内で
    同一FRED観測値を別々のevent_idスロットに書き込んでしまうケース
    （events_snapshot反映後も理論上残りうる取りこぼし）への
    最終防御ライン。既存events（保存済み）とも比較し、実行をまたいだ
    重複も検出する。

    _duplicate_risk_indicators(schedule)が返す集合に含まれない指標
    （scheduled未登録でrefresh_monthly_indicators()のみが単独処理する
    指標）は、value等価性による重複判定自体が構造的に成立しない
    （[[MACRO-THRESHOLD-INCONSISTENCY-1]]対応）ためスキップする。
    """
    if not new_rows:
        return new_rows

    risk_inds = _duplicate_risk_indicators(schedule)

    seen: list[tuple[str, float, date]] = []
    if events is not None and not events.empty:
        for _, r in events.iterrows():
            try:
                d = datetime.strptime(str(r["release_date"]), "%Y-%m-%d").date()
                v = float(r["actual"])
            except (ValueError, TypeError, KeyError):
                continue
            seen.append((r["indicator"], v, d))

    kept = []
    for row in new_rows:
        ind = row.get("indicator", "")
        try:
            av = float(row.get("actual", ""))
            rd = datetime.strptime(str(row["release_date"]), "%Y-%m-%d").date()
        except (ValueError, TypeError, KeyError):
            kept.append(row)
            continue

        if ind not in risk_inds:
            is_dup = False
        else:
            # refresh_monthly_indicators()のスケジュール窓判定は obs_date±(lag±14日) で
            # スロットを探すため、同一観測値の重複候補はraw obs_date基準の行（差0日）から
            # 窓上限（lag+14日）まで離れうる。窓の下限（lag-14日）ではなく上限側で
            # 比較しないと、このケース（MACRO-NFP-1で実際に発生）を取りこぼす。
            lag = INDICATOR_CONFIG.get(ind, {}).get("obs_to_release_lag", 35) + 14
            is_dup = any(
                s_ind == ind and abs(s_av - av) < 1e-6 and abs((s_rd - rd).days) <= lag
                for s_ind, s_av, s_rd in seen
            )
        if is_dup:
            logger.warning(
                f"[dedupe] {ind} {row.get('event_id')}: 同一観測値(actual={av})の"
                f"重複行を除外しました"
            )
            continue

        kept.append(row)
        seen.append((ind, av, rd))

    return kept

# ─────────────────────────────────────────────────────────────────
#  流動性モニター CSV 更新
#  【単位統一】全カラムを Millions USD で保存
#    WALCL (FED)  : FRED→Millions USD   そのまま
#    WTREGEN(TGA) : FRED→Millions USD   そのまま
#    RRPONTSYD    : FRED→Billions USD   × 1000 → Millions USD
#    WRBWFRBL     : FRED→Billions USD   × 1000 → Millions USD
#    M2SL         : FRED→Billions USD   そのまま（別単位・表示専用）
#  NET LIQUIDITY(兆USD) = (WALCL - WTREGEN - RRPONTSYD_M) / 1,000,000
# ─────────────────────────────────────────────────────────────────
LIQUIDITY_COLUMNS = [
    "date", "m2", "hy_spread", "fed_balance", "tga", "rrp", "net_liquidity",
    "reserve_balance", "stealth_signal",
    # DESIGN-12: 3層構造
    "stealth_absorb_weeks",   # 連続ステルス吸収週数
    "net_liq_decline_weeks",  # NET流動性連続減少週数
    "stealth_alert",          # 警戒アラート（|区切り）
    "sp500",                  # [[HOLLOW-RALLY-DEAD-1]]: S&P500終値レベル（日次、FRED "SP500"系列）
    # [[MACRO-PULSE-LIQUIDITY-DAILY-ROWS-AS-WEEKS-1]]: 週単位の判定の基準と、Hollow Rallyの入力
    "h41_date",               # 判定に使ったH.4.1の基準日（水曜）
    "net_liq_wow_pct",        # NET流動性の前週比（%、H.4.1の基準日どうし）
    "sp500_5d_pct",           # S&P500の5営業日リターン（%、FRED SP500の観測5本前と比較）
    # M-5 STEP 2: EASING関連の警戒（政策EASINGの効果が限定的・EASING認識の見直しを推奨）を判定したか。
    # 「判定」＝直近の週のWALCLが前週から増えた、「適用外」＝増えていない（供給が無い週は判定しない）、空＝週のデータ不足
    "easing_check",
    # M-5 STEP 4: M2の位置は名目の水準の順位（2023年以降の行の中）ではなく、前年比の1959年以降（前年比は1960-01〜）の分布の中の位置
    "m2_yoy_pct",             # M2（M2SL）の最新の観測月の前年比（%）
    "m2_yoy_pctile",          # その前年比が、1960-01以降の各月の前年比の何パーセンタイルか（以下の割合、0〜100の整数）
    # 型L（[[MARKETPULSE-REVIEW-EPIC-1]] 順1、2026-11-27）: その行の値が何日の観測か。FRED系列は1営業日遅れで公表されるので、
    # 行の日付より前になる（鮮度の判定は common/value_freshness.py。取れなかった・前の値を引き継いだ日は空＝「日付なし」）
    "sp500_asof",             # sp500 の観測日（FRED SP500）
    "hy_spread_asof",         # hy_spread の観測日（FRED BAMLH0A0HYM2）。carry-forwardした日は空
]

_WEEKLY_LIQ_SERIES = ("WALCL", "WTREGEN", "WDTGAL", "RRPONTSYD", "WRBWFRBL", "SP500")


def _fmt_pct(v) -> str:
    return "" if v is None else str(round(v, 4))


def _load_weekly_liquidity_series(asof: date) -> dict:
    """weekly_liquidity_state()の入力。common.macro_data.readerの保存値（公開済みの値だけ）を読む。"""
    out: dict = {}
    if not HAS_MACRO_DATA:
        return out
    start = (asof - timedelta(days=120)).strftime("%Y-%m-%d")
    for sid in _WEEKLY_LIQ_SERIES:
        try:
            recs = _md_reader.get_series(sid, start=start) or []
        except Exception as e:
            logger.warning(f"[Liquidity] {sid}: {e}")
            recs = []
        out[sid] = [(r["as_of"], float(r["value"])) for r in recs if r.get("value") is not None]
    return out


def weekly_liquidity_state(series: dict, asof: date, max_weeks: int = 9) -> dict:
    """[[MACRO-PULSE-LIQUIDITY-DAILY-ROWS-AS-WEEKS-1]]: ステルス流動性・連続週数・Hollow Rallyの入力を、
    H.4.1の基準日（水曜）の値で計算する。

    series: {系列ID: [(as_of 'YYYY-MM-DD', 値), ...]}（WALCL・WTREGEN〈無ければWDTGAL〉・WRBWFRBLは水曜の週次、
            RRPONTSYDは日次〈Billions〉、SP500は日次）。asof以前の値だけを使う。
    週ごとのNET流動性（兆ドル）=（WALCL − TGA − RRP×1000）/10^6（RRPは水曜以前の直近の値）。
    判定（以前の日次の判定と同じ規則を、前週と比べて適用）:
      supply: RRP減少 または TGA減少、absorb: RRP増加 かつ TGA増加、それ以外で準備預金増加ならsupply
      absorb_weeks: 直近から連続するabsorbの週数、decline_weeks: NET流動性が連続して減った週数
      absorb_exceeds_supply: 直近の週の（RRP増＋TGA増）>0 かつ WALCLの増加を上回る
    Hollow Rallyの入力: net_liq_wow_pct（NET流動性の前週比）、sp500_5d_pct（S&P500の5営業日リターン）
    """
    asof_s = asof.strftime("%Y-%m-%d")

    def _known(sid):
        return sorted((d, v) for d, v in series.get(sid, []) if d <= asof_s)

    def _at_or_before(pts, d):
        best = None
        for dd, v in pts:
            if dd <= d:
                best = v
            else:
                break
        return best

    walcl = _known("WALCL")
    tga_s = dict(_known("WTREGEN"))
    tga_alt = dict(_known("WDTGAL"))
    rsv_s = dict(_known("WRBWFRBL"))
    rrp_s = _known("RRPONTSYD")
    weeks = []
    for w, fed in walcl[-max_weeks:]:
        tga = tga_s.get(w, tga_alt.get(w))
        rrp_b = _at_or_before(rrp_s, w)
        if tga is None or rrp_b is None:
            continue
        rrp = rrp_b * 1000
        weeks.append({"w": w, "fed": fed, "tga": tga, "rrp": rrp, "rsv": rsv_s.get(w),
                      "nl": (fed - tga - rrp) / 1_000_000})

    signals = []
    for a, b in zip(weeks, weeks[1:]):
        rsv_inc = a["rsv"] is not None and b["rsv"] is not None and b["rsv"] > a["rsv"]
        if b["rrp"] < a["rrp"] or b["tga"] < a["tga"]:
            signals.append("supply")
        elif b["rrp"] > a["rrp"] and b["tga"] > a["tga"]:
            signals.append("absorb")
        elif rsv_inc:
            signals.append("supply")
        else:
            signals.append("neutral")
    absorb_weeks = 0
    for s in reversed(signals):
        if s != "absorb":
            break
        absorb_weeks += 1
    decline_weeks = 0
    for i in range(len(weeks) - 1, 0, -1):
        if weeks[i]["nl"] >= weeks[i - 1]["nl"]:
            break
        decline_weeks += 1
    absorb_exceeds = False
    wow = None
    walcl_increased = None
    if len(weeks) >= 2:
        a, b = weeks[-2], weeks[-1]
        walcl_increased = b["fed"] > a["fed"]
        vol = max(0, (b["rrp"] - a["rrp"]) + (b["tga"] - a["tga"]))
        absorb_exceeds = vol > 0 and vol > max(0, b["fed"] - a["fed"])
        if a["nl"]:
            wow = (b["nl"] - a["nl"]) / abs(a["nl"]) * 100
    sp = _known("SP500")
    sp5 = (sp[-1][1] - sp[-6][1]) / abs(sp[-6][1]) * 100 if len(sp) >= 6 and sp[-6][1] else None
    return {
        "h41_date": weeks[-1]["w"] if weeks else None,
        "signal": signals[-1] if signals else "neutral",
        "absorb_weeks": absorb_weeks,
        "decline_weeks": decline_weeks,
        "absorb_exceeds_supply": absorb_exceeds,
        "walcl_increased": walcl_increased,
        "net_liq_wow_pct": wow,
        "sp500_5d_pct": sp5,
    }


def m2_yoy_position(m2_series: list) -> tuple:
    """M-5 STEP 4: [(as_of, 値)]（M2SL、月次）から、最新の観測月の前年比（%）と、各月の前年比の分布（前年同月がある月、
    1960-01〜）の中で今の前年比以下の月の割合（パーセンタイル、index.html の pctRank() と同じ「以下」の数え方、四捨五入）。
    計算できなければ (None, None)。"""
    pts = {d: v for d, v in m2_series if v is not None}
    yoy = []
    for d in sorted(pts):
        prev = f"{int(d[:4]) - 1}{d[4:]}"
        if prev in pts and pts[prev]:
            yoy.append((d, (pts[d] / pts[prev] - 1) * 100))
    if not yoy:
        return None, None
    cur = yoy[-1][1]
    pctile = round(sum(1 for _, v in yoy if v <= cur) / len(yoy) * 100)
    return round(cur, 4), pctile


def _liquidity_alerts(wk: dict) -> tuple[list, str]:
    """weekly_liquidity_state() の結果から、ステルスの警戒アラート（リスト）と easing_check（判定／適用外／空）を作る。
    M-5 STEP 2: EASING関連の2つ（政策EASINGの効果が限定的・EASING認識の見直しを推奨）は、直近の週のWALCLが前週から
    増えた（政策の供給があった）週だけ判定する。増えていない週は供給額を0として扱うことになり、RRPかTGAが少しでも
    増えれば出ていた（全履歴の509日中341日、M-4 STEP 3）。"""
    easing_check = "" if wk.get("walcl_increased") is None else ("判定" if wk["walcl_increased"] else "適用外")
    alerts: list[str] = []
    if easing_check == "判定" and wk["absorb_weeks"] >= 4:
        alerts.append(f"政策EASINGの効果が限定的（ステルス吸収{wk['absorb_weeks']}週継続）")
    if wk["decline_weeks"] >= 3:
        alerts.append(f"実質的にTIGHTENINGに近い状態（NET流動性{wk['decline_weeks']}週連続減少）")
    if easing_check == "判定" and wk["absorb_exceeds_supply"]:
        alerts.append("EASING認識の見直しを推奨（ステルス吸収額が政策供給額を超過）")
    return alerts, easing_check


def update_liquidity_csv(target_date: date, sp500_val: float | None = None, sp500_asof: str = "") -> None:
    """流動性指標を FRED から取得して 05_liquidity.csv に追記・更新する。
    RRP / reserve_balance は Billions → Millions に変換して保存する。

    sp500_val: [[HOLLOW-RALLY-DEAD-1]]対応。呼び出し元run()が既に
    get_sp500(target_date)で取得済みの値を渡す（本関数内で新規に
    FRED取得を発生させない）。未取得（値なし）の日は空欄のまま保存する
    （carry-forwardしない。5営業日リターン計算に古い価格が紛れ込む
    ことを避けるため、他の週次系列とは異なり意図的に非補完とする）。
    """
    # M2マネーサプライ: 月次, Billions USD
    m2_val,  _ = fred_latest("M2SL")
    # M-5 STEP 4: 前年比とその位置（系列ストアのM2SL全体から）
    m2_yoy, m2_yoy_pctile = None, None
    if HAS_MACRO_DATA:
        try:
            _m2_all = [(r["as_of"], float(r["value"])) for r in (_md_reader.get_series("M2SL") or [])
                       if r.get("value") is not None]
            m2_yoy, m2_yoy_pctile = m2_yoy_position(_m2_all)
        except Exception as e:
            logger.warning(f"[Liquidity] M2 YoY: {e}")
    # FRBバランスシート (WALCL): 週次, Millions USD
    fed_val, _ = fred_latest("WALCL")
    # HYスプレッド (BAMLH0A0HYM2): 日次, %
    hy_val,  _hy_d = fred_latest("BAMLH0A0HYM2")
    hy_fetched = hy_val is not None      # carry-forward する前に、この日に取れた値かを残す（観測日の記録に使う）
    # TGA (WTREGEN): 週次, Millions USD — 代替: WDTGAL
    # （旧代替先"FTSD"はFRED上に系列が実在せず常に取得失敗する無効な
    # 系列コードだったと判明（[[MACRODATA-FETCH-FAILURE-VISIBILITY-
    # GAP-1]]FTSDケース、2026-08-13事実確認）。"WDTGAL"（Liabilities
    # and Capital: Deposits with F.R. Banks, Other Than Reserve
    # Balances: U.S. Treasury, General Account: Wednesday Level）へ
    # 2026-09-13に置換。WTREGEN（Week Average）と同一カテゴリ・同一
    # 期間・同一単位（Millions USD、週次）で集計方法のみ異なる（週平均
    # vs 水曜時点値）、実務上意味のあるフォールバック先と確認済み）
    tga_val, _ = fred_latest("WTREGEN")
    if tga_val is None:
        tga_val, _ = fred_latest("WDTGAL")
    # RRP (RRPONTSYD): 日次, Billions USD → × 1000 で Millions に統一
    rrp_b,   _ = fred_latest("RRPONTSYD")
    rrp_val    = round(rrp_b * 1000, 4) if rrp_b is not None else None   # Millions USD
    # 準備預金残高 (WRBWFRBL): 週次, Millions USD（FREDはMillions USD単位で返す）
    rsv_m,   _ = fred_latest("WRBWFRBL")
    rsv_val    = round(rsv_m, 4) if rsv_m is not None else None   # Millions USD（×1000 不要）

    if all(v is None for v in (m2_val, hy_val, fed_val)):
        logger.warning("[Liquidity] All series returned None. Skipping.")
        return

    # NET LIQUIDITY (兆USD) = (WALCL_M - WTREGEN_M - RRPONTSYD_M) / 1,000,000
    # rrp_val はすでに Millions に変換済み
    net_liq = None
    if fed_val is not None and tga_val is not None and rrp_val is not None:
        net_liq = round((fed_val - tga_val - rrp_val) / 1_000_000, 4)
    if net_liq is None:
        logger.warning(
            f"[Liquidity] net_liquidity skipped: "
            f"fed={fed_val} tga={tga_val} rrp_b={rrp_b}"
        )

    if os.path.exists(LIQUIDITY_PATH):
        try:
            df = pd.read_csv(LIQUIDITY_PATH, dtype=str).fillna("")
            for col in LIQUIDITY_COLUMNS:
                if col not in df.columns:
                    df[col] = ""
        except Exception as e:
            logger.warning(f"[Liquidity] CSV read error: {e}")
            df = pd.DataFrame(columns=LIQUIDITY_COLUMNS)
    else:
        df = pd.DataFrame(columns=LIQUIDITY_COLUMNS)

    date_str = target_date.strftime("%Y-%m-%d")

    # ── Carry-forward: 週次系列が今日 FRED から取得できない場合に直前値を補完 ──
    # 理由: WALCL/WTREGEN は木曜公表・RRPONTSYD は日次のため、非公表日は None になる。
    # fed/tga/rrp のどれか 1 つでも None だと net_liquidity が空欄になるため、
    # CSV に保存済みの直前値を使って計算できるようにする。
    _prev_df = df[df["date"] < date_str].sort_values("date")
    if not _prev_df.empty:
        def _carryforward(current_val, col_name, label):
            if current_val is not None:
                return current_val
            prev_rows = _prev_df[_prev_df[col_name] != ""]
            if not prev_rows.empty:
                carried = float(prev_rows.iloc[-1][col_name])
                logger.info(
                    f"[Liquidity] {label} carry-forward from "
                    f"{prev_rows.iloc[-1]['date']}: {carried}"
                )
                return carried
            return None
        fed_val = _carryforward(fed_val, "fed_balance",     "fed_balance")
        tga_val = _carryforward(tga_val, "tga",             "tga")
        rrp_val = _carryforward(rrp_val, "rrp",             "rrp")
        rsv_val = _carryforward(rsv_val, "reserve_balance", "reserve_balance")
        hy_val  = _carryforward(hy_val,  "hy_spread",       "hy_spread")

    # carry-forward 後に net_liq を再計算（初回計算で None だった場合に対応）
    if net_liq is None and fed_val is not None and tga_val is not None and rrp_val is not None:
        net_liq = round((fed_val - tga_val - rrp_val) / 1_000_000, 4)
        logger.info(f"[Liquidity] net_liquidity recomputed after carry-forward: {net_liq}")

    # ── ステルス流動性・連続週数・警戒アラート（週単位、H.4.1の基準日〈水曜〉の値で判定）──
    # [[MACRO-PULSE-LIQUIDITY-DAILY-ROWS-AS-WEEKS-1]]: 以前は05_liquidity.csvの直前の行（＝前日）と比べ、
    # 行の数を「週」と数えていた（10-02の「NET流動性3週連続減少」は3日の減少だった）。
    # WALCL・WTREGEN・WRBWFRBLは水曜の日付の週次系列、RRPONTSYDは日次（水曜以前の直近の値を使う）。
    _wk = weekly_liquidity_state(_load_weekly_liquidity_series(target_date), target_date)
    stealth_sig    = _wk["signal"]
    _absorb_weeks  = _wk["absorb_weeks"]
    _decline_weeks = _wk["decline_weeks"]

    # 警戒アラート文字列（|区切り）
    _alerts, _easing_check = _liquidity_alerts(_wk)

    new_row = {
        "date":             date_str,
        "m2":               str(round(m2_val,  4)) if m2_val  is not None else "",
        "hy_spread":        str(round(hy_val,  4)) if hy_val  is not None else "",
        "fed_balance":      str(round(fed_val, 4)) if fed_val is not None else "",
        "tga":              str(round(tga_val, 4)) if tga_val is not None else "",
        "rrp":              str(rrp_val)            if rrp_val is not None else "",
        "net_liquidity":    str(net_liq)            if net_liq is not None else "",
        "reserve_balance":  str(rsv_val)            if rsv_val is not None else "",
        "stealth_signal":   stealth_sig,
        "stealth_absorb_weeks":  str(_absorb_weeks),
        "net_liq_decline_weeks": str(_decline_weeks),
        "stealth_alert":         "|".join(_alerts),
        "sp500":                 str(sp500_val) if sp500_val is not None else "",
        "h41_date":              _wk["h41_date"] or "",
        "net_liq_wow_pct":       _fmt_pct(_wk["net_liq_wow_pct"]),
        "sp500_5d_pct":          _fmt_pct(_wk["sp500_5d_pct"]),
        "easing_check":          _easing_check,
        "m2_yoy_pct":            _fmt_pct(m2_yoy),
        "m2_yoy_pctile":         "" if m2_yoy_pctile is None else str(m2_yoy_pctile),
        "sp500_asof":            (sp500_asof or "") if sp500_val is not None else "",
        "hy_spread_asof":        _hy_d.isoformat() if (_hy_d is not None and hy_fetched) else "",
    }
    if _alerts:
        logger.info(f"[Stealth L3] alerts={_alerts}")

    update_cols = ["m2", "hy_spread", "fed_balance", "tga", "rrp", "net_liquidity",
                   "reserve_balance", "stealth_signal",
                   "stealth_absorb_weeks", "net_liq_decline_weeks", "stealth_alert",
                   "sp500", "h41_date", "net_liq_wow_pct", "sp500_5d_pct", "sp500_asof", "hy_spread_asof"]
    if date_str in df["date"].values:
        idx = df.index[df["date"] == date_str][0]
        for col in update_cols:
            if new_row[col]:
                df.at[idx, col] = new_row[col]
    else:
        df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)

    df = df.sort_values("date").reset_index(drop=True)
    os.makedirs(BASE_DATA_DIR, exist_ok=True)
    df.to_csv(LIQUIDITY_PATH, index=False, encoding="utf-8")

    JST = timezone(timedelta(hours=9))
    meta = {"generated_at": datetime.now(JST).strftime("%Y-%m-%dT%H:%M:%S+09:00")}
    meta_path = os.path.join(BASE_DATA_DIR, "05_meta.json")
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f)

    logger.info(
        f"[Liquidity] Saved {date_str}: "
        f"m2={new_row['m2']} fed={new_row['fed_balance']} "
        f"tga={new_row['tga']} rrp_M={new_row['rrp']} net_liq={new_row['net_liquidity']} "
        f"rsv_M={new_row['reserve_balance']} stealth={stealth_sig} sp500={new_row['sp500']}"
    )

# ─────────────────────────────────────────────────────────────────
#  メインオーケストレーター
# ─────────────────────────────────────────────────────────────────
def run(target_date: date, test_mode: bool = False, do_recalc: bool = False,
        do_update_schedule: bool = False, do_remind: bool = False,
        do_fill_returns: bool = False, do_weekly_analysis: bool = False):
    _run_impl(target_date, test_mode, do_recalc, do_update_schedule, do_remind, do_fill_returns, do_weekly_analysis)
    # 日次の実行と週次の解説の後に、画面が読むスコア推移を更新する（途中の return の後でも必ず通る）
    if not (test_mode or do_recalc or do_update_schedule or do_remind or do_fill_returns):
        try:
            update_score_history(target_date)
        except Exception as e:
            logger.error(f"スコア推移の更新: {e}\n{traceback.format_exc()}")


def _run_impl(target_date: date, test_mode: bool = False, do_recalc: bool = False,
              do_update_schedule: bool = False, do_remind: bool = False,
              do_fill_returns: bool = False, do_weekly_analysis: bool = False):
    logger.info(f"=== MACRO PULSE v6.0 | {target_date} | recalc={do_recalc} | "
                f"update_schedule={do_update_schedule} | remind={do_remind} | "
                f"fill_returns={do_fill_returns} | weekly_analysis={do_weekly_analysis} ===")

    ensure_schedule_csv()
    schedule = load_schedule()
    events   = load_events()
    write_signal_steps_json(BASE_DATA_DIR)   # 画面が読む段の表（正は common/step_rules.py。中身が同じなら何も変わらない）

    if do_remind:
        remind_manual_indicators(target_date)
        return

    if do_weekly_analysis:
        run_weekly_analysis(target_date)
        return

    if do_update_schedule:
        logger.info("=== UPDATE SCHEDULE MODE ===")
        fred_api_key = os.environ.get("FRED_API_KEY", "")
        if not fred_api_key:
            logger.error("FRED_API_KEY not set.")
            sys.exit(1)
        update_schedule(fred_api_key)
        update_fed_context(target_date)
        remind_missing_actuals(target_date)
        logger.info("=== Schedule + Fed Context update complete ===")
        return

    if do_recalc:
        logger.info("=== RECALC MODE ===")
        updated = recalc(events)
        save_events(updated)
        return

    if do_fill_returns:
        logger.info("=== FILL RETURNS MODE ===")
        fill_returns()
        return

    # [[MACRO-PULSE-FED-REGIME-MONTHLY-LAG-1]]: 新しいFOMC声明が出ていれば、その日のうちにREGIME・主眼を判定し直す
    try:
        refresh_fed_context_on_new_statement(target_date)
    except Exception as e:
        logger.error(f"Fed contextの判定し直し: {e}\n{traceback.format_exc()}")

    fin_ctx  = get_financial_context(target_date)
    sp500_t0, sp500_t0_asof = get_sp500_with_asof(target_date)
    logger.info(f"Financial context: {fin_ctx}")
    logger.info(f"S&P500 t0: {sp500_t0} (as of {sp500_t0_asof or '不明'})")

    date_str  = target_date.strftime("%Y-%m-%d")
    scheduled = schedule[schedule["release_date"] == date_str].to_dict("records")
    logger.info(f"Scheduled today: {[r['indicator'] for r in scheduled]}")

    new_rows = []

    for sched in scheduled:
        ind = sched["indicator"]
        if INDICATOR_CONFIG.get(ind, {}).get("daily"):
            continue

        override = None
        raw = str(sched.get("actual", "")).strip()
        if raw and raw.lower() not in ("", "nan"):
            try:
                override = float(raw)
            except ValueError:
                pass

        try:
            row = fetch_event_row(ind, target_date, fin_ctx, schedule, events, override)
            row["sp500_t0"] = str(sp500_t0) if sp500_t0 else ""
            new_rows.append(row)
            time.sleep(0.5)
        except Exception as e:
            logger.error(f"[{ind}]: {e}\n{traceback.format_exc()}")

    for ind_name in ["Yield Curve 10Y-2Y", "HY Spread", "VIX"]:
        try:
            row = fetch_event_row(ind_name, target_date, fin_ctx, schedule, events)
            row["sp500_t0"] = str(sp500_t0) if sp500_t0 else ""
            new_rows.append(row)
        except Exception as e:
            logger.error(f"[{ind_name}]: {e}")

    # 月次FRED指標の自動補完（スケジュール未登録・空actual の再試行）
    # MACRO-NFP-1: 上のscheduledループで追加済みの行を反映したスナップショットを渡す。
    # 素の events のまま渡すと、同一実行内で追加された行が見えず、
    # 同一FRED観測値が別のevent_idスロットに二重書き込みされる（BUG再発防止）。
    events_snapshot = (
        pd.concat([events, pd.DataFrame(new_rows, columns=EVENTS_COLUMNS)], ignore_index=True)
        if new_rows else events
    )
    new_rows.extend(
        refresh_monthly_indicators(target_date, fin_ctx, schedule, events_snapshot, sp500_t0)
    )
    # M-3 STEP 5: この実行が書いたsp500_t0の観測日
    for row in new_rows:
        if sp500_t0 and row.get("sp500_t0") == str(sp500_t0):
            row["sp500_t0_asof"] = sp500_t0_asof
    # M-3 STEP 2: 既存の行の改定値（actualは変えない）
    events = apply_revisions(events)

    if not new_rows:
        logger.info("No rows to add.")
        return

    # MACRO-NFP-1: 同一indicator×同一actual値×近接release_dateの重複行を除外する
    new_rows = dedupe_new_rows(new_rows, events, schedule)

    if not new_rows:
        logger.info("No rows to add after dedup.")
        return

    new_rows = _keep_first_known_at(new_rows, events)
    new_df = pd.DataFrame(new_rows, columns=EVENTS_COLUMNS)
    key_new = set(new_df["event_id"])
    existing_filtered = events[~events["event_id"].isin(key_new)]
    combined = pd.concat([existing_filtered, new_df], ignore_index=True)
    save_events(combined)

    # 流動性モニター更新（スコア計算には影響しない参考情報）
    # [[HOLLOW-RALLY-DEAD-1]]: sp500_t0は本関数冒頭で既にget_sp500()
    # 取得済みのため、update_liquidity_csv()内で再取得せずそのまま渡す
    update_liquidity_csv(target_date, sp500_t0, sp500_t0_asof)

    logger.info("=== Run complete ===")

# ─────────────────────────────────────────────────────────────────
#  Entry Point
# ─────────────────────────────────────────────────────────────────
def default_target_date(now_utc: datetime) -> date:
    """[[MACRO-PULSE-RUN-DATE-UTC-SHIFT-1]]: 実行の対象日（米国の日付）を起動時刻から決める。
    米国東部時間の日付を使い、17:00より前なら直前の営業日（土日・連邦の祝日を除く）にする。
    以前はワークフローが`--date $(date -u +%Y-%m-%d)`を渡しており、22:15 UTCのcronが遅れてUTCの0時を
    またぐと（直近20回すべて）予定日の翌日になっていた。"""
    ny = now_utc.astimezone(_TZ_NY)
    d = ny.date()
    if ny.hour < 17:
        d = previous_us_federal_business_day(d - timedelta(days=1))
    return d


def main():
    from common.notify import consume_notify_flag
    consume_notify_flag()      # --notify（手元の実行でも Discord に送る）。付けなければ GitHub Actions の中だけ送る
    p = argparse.ArgumentParser(description="MACRO PULSE v6.0")
    p.add_argument("--test",            action="store_true")
    p.add_argument("--recalc",          action="store_true", help="Recalculate surprises")
    p.add_argument("--update-schedule", action="store_true", help="Update schedule + fed context")
    p.add_argument("--remind",          action="store_true", help="Send Discord reminders for today's manual indicators")
    p.add_argument("--fill-returns",    action="store_true", help="Backfill S&P500 t+N returns")
    p.add_argument("--weekly-analysis", action="store_true", help="Generate weekly AI commentary")
    p.add_argument("--date", type=str, default=None,
                   help="YYYY-MM-DD（省略時: 起動時刻の米国東部時間の日付。17:00より前なら直前の営業日）")
    args = p.parse_args()
    target = (datetime.strptime(args.date, "%Y-%m-%d").date()
              if args.date else default_target_date(datetime.now(timezone.utc)))
    run(target,
        test_mode=args.test,
        do_recalc=args.recalc,
        do_update_schedule=args.update_schedule,
        do_remind=args.remind,
        do_fill_returns=args.fill_returns,
        do_weekly_analysis=args.weekly_analysis)

if __name__ == "__main__":
    main()