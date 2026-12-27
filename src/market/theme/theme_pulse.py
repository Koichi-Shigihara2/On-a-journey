"""THEME Pulse（docs/market-monitor/theme/）のデータを作る: テーマごとの規模・永続性・時期、テーマの移り変わり、
新しいテーマの候補（始まりかけの箱）と、その記録。

読むもの: config/theme_ledger.json（手で直すテーマの台帳）、common/market_data/daily/（日足。台帳の仲間は fetcher の
get_theme_tickers で日足の対象に入る）、common/market_data/attributes/（業種。S&P500 の業種の箱を作る）、
common/market_data/_sp500_constituents_cache.json（S&P500 の構成銘柄）。
SEC から取るもの（SEC_USER_AGENT_EMAIL が要る。取れなければ前回の控えを使う）: 仲間の売上（companyconcept）と、
決算書類の全文検索の件数（efts。テーマの言葉が仲間以外の会社にも広がったか）。

定義と検証（2026-12-25。スクリプトと結果は /mnt/project-files/theme-backtest/definition/・predict/）:
- そろって動く（共振）: 仲間の「週ごとの S&P500 との差」の26週の相関の平均が 0.25 以上。
- 強さが続く（持続）: 26週で市場より強く、仲間の6割以上が市場に勝っている。これが13週続いて、13週目に共振が 0.25 以上なら
  「テーマになった」。始まりは強さが続いた最初の週。8週以内にまた始まったものは同じ回とする。
- 共振・持続・売上の伸びは、続く本物と流行を見分けなかった（17の箱。成立後26週の市場との差の中央は本物+4%・流行+32%）。
  見分けたのは「広がり」（決算書類の言及が2四半期続けて前年の1.5倍）だけで、9回中8回が本物。ただし時期は教えない。
- 予想: 半年前に当てる手がかりは無かった。いちばん効いたのは「13週で市場+10%・仲間の6割が市場に勝つ」で、26週以内に
  始まる率が 17の箱で 36%（平時19%）、S&P500 の業種で 28%（平時15%）。前半・後半とも 1.4〜2.4倍。当たっても26週後の
  市場との差の中央はほぼ0なので、候補は買いの合図ではない（早めに調べ始めるための一覧）。
- 過熱（上がった後）は売りの合図にならなかった（テーマの検証、2026-12-13）。「上がった後」は時期の目安として出すだけ。

使い方: python src/market/theme/theme_pulse.py [--no-sec]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.json_io import atomic_write_json, load_json_or_default  # noqa: E402

LEDGER_PATH = os.path.join(_REPO_ROOT, "config", "theme_ledger.json")
DAILY_DIR = os.path.join(_REPO_ROOT, "common", "market_data", "daily")
ATTR_DIR = os.path.join(_REPO_ROOT, "common", "market_data", "attributes")
SP500_CACHE = os.path.join(_REPO_ROOT, "common", "market_data", "_sp500_constituents_cache.json")
DATA_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "theme", "data")
OUT_PATH = os.path.join(DATA_DIR, "theme.json")
LOG_PATH = os.path.join(DATA_DIR, "theme_candidates_log.json")
REVENUE_CACHE = os.path.join(DATA_DIR, "theme_revenue.json")
MENTION_CACHE = os.path.join(DATA_DIR, "theme_mentions.json")
JST = timezone(timedelta(hours=9))
BENCH = "SPY"

# 定義の数字（検証で1回で決めた値）
WIN = 26              # 共振・持続を見る週数
CORR_MIN = 0.25       # そろって動く
SHARE_MIN = 0.6       # 仲間の6割以上が市場に勝つ
FORM_WEEKS = 13       # 13週続いたらテーマになった
MERGE_GAP = 8         # 8週以内の再開は同じ回
EARLY_EX13 = 0.10     # 13週で市場+10%（候補の手がかり）
LATE_WEEKS = 26       # テーマになって26週を超えたら「上がった後」
LATE_EX26 = 0.50      # 半年で市場+50%以上も「上がった後」
MIN_MEMBERS = 3       # 箱の計算に要る銘柄数
INDUSTRY_MIN = 5      # 業種の箱に要る S&P500 の銘柄数
SPREAD_MULT = 1.5     # 広がり: 前年の同じ四半期の1.5倍
SPREAD_MIN_N = 20     # 広がり: 件数が20以上
REV_FAST = 0.20       # 売上の伸びが速い: 前年比+20%以上
CAND_HORIZON = 26     # 候補の当たり外れを見る週数

# 検証の結果（過去の事実なので固定。出どころは /mnt/project-files/theme-backtest/predict/results_predict.txt）
BACKTEST = {
    "early_signal": {"themes": {"rate": 36, "base": 19, "n_starts": 51}, "industries": {"rate": 28, "base": 15, "n_starts": 76},
                     "halves": "前半（〜2021年）2.4倍・後半（2022年〜）1.7倍（業種は 2.4倍・1.4倍）", "coverage": 87,
                     "fwd26_median": 0},
    "definition": {"pos_fwd26": 4, "neg_fwd26": 32, "pos_fwd52": 0, "neg_fwd52": -10, "spread_hits": 8, "spread_n": 9},
    "others": [
        {"name": "法案が委員会を通過（13週内）", "lift": 1.5, "note": "後半は1.3倍に弱まる"},
        {"name": "法案が片方の院を通過（13週内）", "lift": 1.6, "note": "後半1.5倍"},
        {"name": "大統領令・布告", "lift": 1.7, "note": "言葉で拾うので混じりものが多い"},
        {"name": "政府の発注が前年の1.5倍", "lift": 1.1, "note": "前半0.4倍・後半1.8倍で安定しない"},
        {"name": "売上+20%以上で加速", "lift": 0.9, "note": "育った後に点く"},
        {"name": "決算書類の言及が前年の1.5倍", "lift": 0.7, "note": "育った後に点く"},
    ],
}

Week = Tuple[int, int]

INDUSTRY_JA = {   # yfinance の業種の日本語（無いものは英語のまま出す）
    "Diagnostics & Research": "検査・研究受託",
    "Software - Infrastructure": "基盤ソフト",
    "Information Technology Services": "ITサービス",
    "Financial Data & Stock Exchanges": "金融データ・取引所",
    "Insurance Brokers": "保険仲介",
    "Telecom Services": "通信",
    "Discount Stores": "ディスカウント小売",
    "Restaurants": "外食",
    "Medical Devices": "医療機器",
    "Household & Personal Products": "家庭用品・化粧品",
    "Medical Instruments & Supplies": "医療器具・用品",
    "Insurance - Property & Casualty": "損害保険",
    "Aerospace & Defense": "航空宇宙・防衛",
    "Travel Services": "旅行サービス",
    "REIT - Specialty": "REIT（特殊）",
    "Integrated Freight & Logistics": "物流",
    "Utilities - Regulated Electric": "電力（規制）",
    "REIT - Residential": "REIT（住宅）",
    "Oil & Gas E&P": "石油・ガス開発",
    "Computer Hardware": "コンピューター機器",
    "Healthcare Plans": "医療保険",
    "Electronic Components": "電子部品",
    "Semiconductor Equipment & Materials": "半導体装置・材料",
    "Drug Manufacturers - General": "大手製薬",
    "Entertainment": "娯楽・メディア",
    "Communication Equipment": "通信機器",
    "Software - Application": "業務ソフト",
    "Credit Services": "カード・与信",
    "Specialty Retail": "専門小売",
    "Scientific & Technical Instruments": "計測機器",
    "Asset Management": "資産運用",
    "Specialty Chemicals": "特殊化学",
    "Specialty Industrial Machinery": "産業機械",
    "Packaging & Containers": "包装・容器",
    "REIT - Retail": "REIT（商業施設）",
    "Packaged Foods": "加工食品",
    "Banks - Diversified": "大手銀行",
    "Capital Markets": "証券・投資銀行",
    "Semiconductors": "半導体",
    "Building Products & Equipment": "建材・設備",
    "Banks - Regional": "地方銀行",
    "Oil & Gas Integrated": "石油（総合）",
    "Aerospace": "航空宇宙",
    "Medical Care Facilities": "病院・介護施設",
    "Utilities - Diversified": "電力・ガス（総合）",
    "Railroads": "鉄道",
    "Insurance - Life": "生命保険",
    "Internet Retail": "ネット小売",
    "Internet Content & Information": "ネットの情報・広告",
    "Biotechnology": "バイオ",
    "Auto Parts": "自動車部品",
    "Engineering & Construction": "建設・エンジニアリング",
    "Oil & Gas Midstream": "石油・ガスの輸送",
    "Beverages - Non-Alcoholic": "飲料",
    "Residential Construction": "住宅建設",
    "Chemicals": "化学",
    "Specialty Business Services": "業務サービス",
    "Insurance - Diversified": "保険（総合）",
    "Farm & Heavy Construction Machinery": "農機・建機",
    "Industrial Distribution": "産業向け卸",
    "Semiconductors & Related Devices": "半導体",
    "Electrical Equipment & Parts": "電機・部品",
    "Medical Distribution": "医薬品卸",
    "REIT - Healthcare Facilities": "REIT（医療施設）",
    "Resorts & Casinos": "リゾート・カジノ",
    "REIT - Industrial": "REIT（物流施設）",
    "Farm Products": "農産物",
    "Airlines": "航空会社",
    "Oil & Gas Refining & Marketing": "石油精製",
    "Oil & Gas Equipment & Services": "油田サービス",
    "Agricultural Inputs": "肥料・農薬",
    "Utilities - Independent Power Producers": "独立系発電",
    "Building Materials": "建築資材",
    "Auto Manufacturers": "自動車",
    "Apparel Retail": "衣料小売",
    "Advertising Agencies": "広告",
    "Footwear & Accessories": "靴・服飾雑貨",
    "Conglomerates": "複合企業",
    "Drug Manufacturers - Specialty & Generic": "専門・後発薬",
    "Consulting Services": "コンサルティング",
    "Security & Protection Services": "警備・防犯",
    "Tools & Accessories": "工具",
    "Beverages - Brewers": "ビール",
    "Waste Management": "廃棄物処理",
    "Steel": "鉄鋼",
    "Confectioners": "菓子",
    "Utilities - Regulated Gas": "ガス（規制）",
    "Tobacco": "たばこ",
    "Home Improvement Retail": "住宅用品小売",
    "Real Estate Services": "不動産サービス",
    "Health Information Services": "医療情報サービス",
    "Lodging": "ホテル",
    "Copper": "銅",
    "Electronic Gaming & Multimedia": "ゲーム",
    "REIT - Diversified": "REIT（総合）",
    "Consumer Electronics": "家電・端末",
    "Leisure": "レジャー",
    "Grocery Stores": "食品スーパー",
    "Food Distribution": "食品卸",
    "Luxury Goods": "高級品",
    "Airports & Air Services": "空港・航空サービス",
    "Insurance - Reinsurance": "再保険",
    "Shell Companies": "SPAC など",
    "REIT - Office": "REIT（オフィス）",
    "Furnishings, Fixtures & Appliances": "家具・住宅設備",
    "Utilities - Regulated Water": "水道",
    "Beverages - Wineries & Distilleries": "ワイン・蒸留酒",
    "Trucking": "トラック輸送",
    "Mortgage Finance": "住宅ローン",
    "Personal Services": "個人向けサービス",
    "Apparel Manufacturing": "衣料製造",
    "Pollution & Treatment Controls": "環境・水処理",
    "Auto & Truck Dealerships": "自動車販売",
    "Gold": "金",
    "Rental & Leasing Services": "レンタル・リース",
    "REIT - Hotel & Motel": "REIT（ホテル）",
    "Solar": "太陽光",
}



# ── 週足 ─────────────────────────────────────────────────────────

def weekly_closes(records: List[Dict[str, Any]]) -> Dict[Week, Tuple[str, float]]:
    """日足の行 → ISO週ごとの最後の終値（日付・値）。終値の無い行は飛ばす。"""
    out: Dict[Week, Tuple[str, float]] = {}
    for r in records:
        c, d = r.get("close"), r.get("date")
        if c is None or not d or (isinstance(c, float) and math.isnan(c)) or c <= 0:
            continue
        k = date.fromisoformat(d).isocalendar()[:2]
        if k not in out or d > out[k][0]:
            out[k] = (d, float(c))
    return out


def load_weekly(symbol: str, daily_dir: str = DAILY_DIR) -> Dict[Week, Tuple[str, float]]:
    payload = load_json_or_default(os.path.join(daily_dir, f"{symbol}.json"), {})
    return weekly_closes(payload.get("records") or [])


def drop_before_listing(weekly: Dict[str, Dict[Week, Tuple[str, float]]], listed: Dict[str, str]) -> Dict[str, Dict[Week, Tuple[str, float]]]:
    """台帳の listed（SPAC との合併で上場した日）より前の週を外す。合併前の空き箱（約10ドルでほぼ動かない）の値段を
    会社の値動きとして数えないため（2026-12-25: LUNR・OKLO・RGTI・PL などで、2021〜2024年の移り変わりがずれていた）。"""
    out = dict(weekly)
    for t, d in listed.items():
        if t.startswith("_") or t not in out:
            continue
        out[t] = {k: v for k, v in out[t].items() if v[0] >= d}
    return out


def _corr(a: List[float], b: List[float]) -> Optional[float]:
    ma, mb = statistics.fmean(a), statistics.fmean(b)
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va <= 0 or vb <= 0:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb)


# ── 箱の計算 ─────────────────────────────────────────────────────

def group_series(members: Dict[str, Dict[Week, Tuple[str, float]]], bench: Dict[Week, Tuple[str, float]],
                 weeks: List[Week]) -> Optional[Dict[str, Any]]:
    """箱（テーマ・業種）の週ごとの値: 市場との差の累積 R・共振 C1・26週の差 E26・勝ちの割合 SH/SH13・強さの週数 streak。"""
    px = {t: [m.get(w, (None, None))[1] for w in weeks] for t, m in members.items() if m}
    if len(px) < MIN_MEMBERS:
        return None
    n = len(weeks)
    sp = [bench[w][1] for w in weeks]
    ex: Dict[str, List[Optional[float]]] = {}
    for t, p in px.items():
        e: List[Optional[float]] = [None]
        for i in range(1, n):
            e.append(p[i] / p[i - 1] - sp[i] / sp[i - 1] if p[i] and p[i - 1] else None)
        ex[t] = e
    R, avail = [1.0], [False]
    for i in range(1, n):
        rs = [ex[t][i] for t in px if ex[t][i] is not None]
        if len(rs) >= 2:
            R.append(R[-1] * (1 + statistics.fmean(rs)))
            avail.append(True)
        else:
            R.append(R[-1])
            avail.append(False)

    def share(i: int, k: int) -> Optional[float]:
        rel = [(p[i] / p[i - k]) / (sp[i] / sp[i - k]) for p in px.values() if p[i] and p[i - k]]
        return sum(r > 1 for r in rel) / len(rel) if len(rel) >= 2 else None

    C1: List[Optional[float]] = [None] * n
    E26: List[Optional[float]] = [None] * n
    SH: List[Optional[float]] = [None] * n
    SH13: List[Optional[float]] = [None] * n
    E13: List[Optional[float]] = [None] * n
    E4: List[Optional[float]] = [None] * n
    def back(i: int, k: int) -> Optional[float]:   # k週の市場との差（その間ずっと2銘柄以上そろっているときだけ）
        if i < k or not all(avail[i - k + 1:i + 1]):
            return None
        return R[i] / R[i - k] - 1

    for i in range(n):
        E4[i] = back(i, 4)
        E13[i] = back(i, 13)
        if E13[i] is not None:
            SH13[i] = share(i, 13)
        if i < WIN:
            continue
        mem = [t for t in px if all(ex[t][j] is not None for j in range(i - WIN + 1, i + 1))]
        if len(mem) >= MIN_MEMBERS:
            cs = [c for a in range(len(mem)) for b in range(a + 1, len(mem))
                  if (c := _corr(ex[mem[a]][i - WIN + 1:i + 1], ex[mem[b]][i - WIN + 1:i + 1])) is not None]
            C1[i] = statistics.fmean(cs) if cs else None
        if all(avail[i - WIN + 1:i + 1]):
            E26[i] = R[i] / R[i - WIN] - 1
            SH[i] = share(i, WIN)
    strong = [E26[i] is not None and E26[i] > 0 and (SH[i] or 0) >= SHARE_MIN for i in range(n)]
    streak = [0] * n
    for i in range(n):
        streak[i] = (streak[i - 1] + 1 if i else 1) if strong[i] else 0
    short = sorted(t for t, p in px.items() if sum(1 for x in p[-WIN:] if x) < WIN)   # 直近26週の日足がそろわない仲間（計算から一部抜ける）
    return {"R": R, "C1": C1, "E26": E26, "E13": E13, "E4": E4, "SH": SH, "SH13": SH13, "streak": streak,
            "members": sorted(px), "short": short}


def episodes(g: Dict[str, Any]) -> List[Dict[str, int]]:
    """テーマになった回: 強さが FORM_WEEKS 週以上続き、FORM_WEEKS 週目に共振が CORR_MIN 以上。
    start＝強さの最初の週、formed＝成立の週、end＝強さの最後の週（続いていれば最新週）。MERGE_GAP 週以内の再開はつなぐ。"""
    st, C1, n = g["streak"], g["C1"], len(g["streak"])
    out: List[Dict[str, int]] = []
    i = 0
    while i < n:
        if st[i] == 1:
            j = i
            while j + 1 < n and st[j + 1] > 0:
                j += 1
            k = i + FORM_WEEKS - 1
            if j - i + 1 >= FORM_WEEKS and C1[k] is not None and C1[k] >= CORR_MIN:
                if out and i - out[-1]["end"] <= MERGE_GAP:
                    out[-1]["end"] = j
                else:
                    out.append({"start": i, "formed": k, "end": j})
            i = j + 1
        else:
            i += 1
    return out


EARLY_NAME = "13週で市場+10%・仲間の6割が勝ち"


def early_signals(g: Dict[str, Any], i: int) -> List[str]:
    """候補の手がかり（その週に点いているもの）。効き目は BACKTEST の数字。"""
    s: List[str] = []
    e13, sh13, c1, e4, e26 = g["E13"][i], g["SH13"][i], g["C1"][i], g["E4"][i], g["E26"][i]
    if e13 is not None and sh13 is not None and e13 >= EARLY_EX13 and sh13 >= SHARE_MIN:
        s.append(EARLY_NAME)
    if c1 is not None and c1 >= CORR_MIN:
        s.append("そろって動く")
    if e4 is not None and e4 >= 0.15:
        s.append("4週で市場+15%の急騰")
    if e26 is not None and e26 < 0:
        lo = min(g["R"][max(0, i - 51):i + 1])
        if g["R"][i] >= 1.2 * lo:
            s.append("52週の底から+20%（半年ではまだ負け）")
    return s


def state_at(g: Dict[str, Any], eps: List[Dict[str, int]], i: int) -> Dict[str, Any]:
    """その週の状態: theme（テーマになっている）・bud（始まりかけ）・faded（26週以内に崩れた）・none。"""
    cur = next((e for e in eps if e["formed"] <= i <= e["end"] and g["streak"][i] > 0), None)
    if cur:
        weeks = i - cur["start"] + 1
        e26 = g["E26"][i]
        late = weeks > LATE_WEEKS or (e26 is not None and e26 >= LATE_EX26)
        return {"key": "late" if late else "fit", "weeks": weeks, "start": cur["start"], "formed": cur["formed"]}
    st = g["streak"][i]
    sig = early_signals(g, i)
    if EARLY_NAME in sig:   # 検証した手がかり（13週で市場+10%・仲間の6割が勝ち）が点いている箱だけ
        return {"key": "bud", "weeks": st, "signals": sig}
    past = [e for e in eps if e["end"] < i]
    if past and i - past[-1]["end"] <= 26:
        return {"key": "faded", "weeks": 0, "ended": past[-1]["end"]}
    return {"key": "none", "weeks": 0}


STATE_NAMES = {"fit": "今とらえる時期", "late": "上がった後", "bud": "始まりかけ（芽）", "faded": "勢いが途切れた", "none": "テーマではない"}
KEEP_NAME = "勢いが途切れた（テーマ性は残っている）"   # 途切れた箱のうち、永続性の根拠（広がり・売上の速い伸び）があるもの


def theme_kept(spread_on: Optional[bool], revenue_history: List[Dict[str, Any]]) -> Optional[str]:
    """勢いが途切れた箱に「テーマ性は残っている」と書ける根拠。広がりあり（決算書類の言及が2四半期続けて前年の1.5倍。
    過去に続いたテーマを見分けた唯一の条件）か、直近2四半期とも売上が前年比+20%以上（検証では本物と流行を分けなかった）。"""
    if spread_on:
        return "話の広がり（決算書類の言及）"
    last2 = [h.get("yoy") for h in revenue_history[:2]]
    if len(last2) == 2 and all(y is not None and y >= REV_FAST for y in last2):
        return f"売上の伸び（直近の四半期 前年比{last2[0] * 100:+.0f}%）"
    return None


# ── 売上（SEC） ───────────────────────────────────────────────────

REV_TAGS = ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet",
            "RevenueFromContractWithCustomerIncludingAssessedTax"]


def quarter_key(end: str) -> str:
    d = date.fromisoformat(end)
    return f"{d.year}Q{(d.month - 1) // 3 + 1}"


def quarterly_revenue(units: List[Dict[str, Any]]) -> Dict[str, float]:
    """companyconcept の USD の行 → 四半期の売上（暦の四半期の名前で）。3か月の行を使い、無い第4四半期は
    1年の行から同じ年度の3四半期を引いて作る。同じ期間が何度も出たら、最初に出た値（訂正前）ではなく最新の提出を使う。"""
    q: Dict[Tuple[str, str], Tuple[float, str]] = {}
    fy: Dict[Tuple[str, str], Tuple[float, str]] = {}
    for x in units:
        s, e, v, f = x.get("start"), x.get("end"), x.get("val"), x.get("filed", "")
        if not s or not e or v is None:
            continue
        days = (date.fromisoformat(e) - date.fromisoformat(s)).days
        book = q if 80 <= days <= 100 else fy if 350 <= days <= 380 else None
        if book is None:
            continue
        if (s, e) not in book or f > book[(s, e)][1]:
            book[(s, e)] = (float(v), f)
    out: Dict[str, float] = {quarter_key(e): v for (s, e), (v, _) in q.items()}
    for (s, e), (v, _) in fy.items():
        k = quarter_key(e)
        if k in out:
            continue
        inside = [qv for (qs, qe), (qv, _) in q.items() if qs >= s and qe < e and
                  (date.fromisoformat(qs) - date.fromisoformat(s)).days >= -5]
        if len(inside) == 3:
            out[k] = v - sum(inside)
    return out


def _prev_year(k: str) -> str:
    return f"{int(k[:4]) - 1}{k[4:]}"


def _quarters_back(k: str, n: int) -> List[str]:
    y, q = int(k[:4]), int(k[5])
    out = []
    for _ in range(n):
        out.append(f"{y}Q{q}")
        q -= 1
        if q == 0:
            y, q = y - 1, 4
    return out


def revenue_summary(rev: Dict[str, Dict[str, float]], tickers: List[str]) -> Dict[str, Any]:
    """仲間の売上: 直近4四半期の合計（規模）、その前年比、前年比+20%以上が続いた四半期の数（永続性の材料）。
    仲間ごとに最新の四半期が違うので、各社の最新の4四半期を足す。前年比は前年の同じ4四半期がそろう会社だけ。"""
    ttm = ttm0 = 0.0
    used, missing = [], []
    for t in tickers:
        r = rev.get(t) or {}
        if not r:
            missing.append(t)
            continue
        last = max(r)
        ks = _quarters_back(last, 4)
        if not all(k in r for k in ks):
            missing.append(t)
            continue
        ttm += sum(r[k] for k in ks)
        if all(_prev_year(k) in r for k in ks):
            ttm0 += sum(r[_prev_year(k)] for k in ks)
            used.append(t)
    # 四半期ごとの前年比（その四半期と前年の同じ四半期の両方がある会社の合計）
    allq = sorted({k for t in tickers for k in (rev.get(t) or {})}, reverse=True)
    streak = 0
    hist = []
    for k in allq[:12]:
        num = sum(rev[t][k] for t in tickers if k in (rev.get(t) or {}) and _prev_year(k) in rev[t])
        den = sum(rev[t][_prev_year(k)] for t in tickers if k in (rev.get(t) or {}) and _prev_year(k) in rev[t])
        g = num / den - 1 if den > 0 else None
        hist.append({"q": k, "yoy": g})
    for h in hist:
        if h["yoy"] is not None and h["yoy"] >= REV_FAST:
            streak += 1
        else:
            break
    growth = None
    if used:
        cur_used = sum(sum(rev[t][k] for k in _quarters_back(max(rev[t]), 4)) for t in used)
        growth = cur_used / ttm0 - 1 if ttm0 > 0 else None
    return {"ttm": ttm or None, "growth": growth, "fast_quarters": streak, "history": hist[:8], "missing": missing}


def fetch_revenue(tickers: List[str], cache: Dict[str, Any]) -> Dict[str, Any]:
    from common.external_api import sec_get
    ct = sec_get("https://www.sec.gov/files/company_tickers.json", "company_tickers", expect_json=True).json()
    cik = {v["ticker"].upper(): int(v["cik_str"]) for v in ct.values()}
    out = dict(cache)
    for t in tickers:
        c = cik.get(t) or cik.get(t.replace(".", "-"))
        if not c:
            continue
        best: Dict[str, float] = {}
        for tag in REV_TAGS:
            r = sec_get(f"https://data.sec.gov/api/xbrl/companyconcept/CIK{c:010d}/us-gaap/{tag}.json", f"{t} {tag}")
            if r.status_code != 200:
                continue
            q = quarterly_revenue((r.json().get("units") or {}).get("USD") or [])
            if q and (not best or max(q) > max(best)):   # いちばん新しい四半期まである項目を使う
                best = q
        if best:
            out[t] = {k: best[k] for k in sorted(best)[-16:]}
    return out


# ── 広がり（SEC の全文検索） ──────────────────────────────────────

def quarter_ranges(today: date, start_year: int = 2017) -> List[Tuple[str, str, str]]:
    out = []
    for y in range(start_year, today.year + 1):
        for q, (a, b) in enumerate([("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31")]):
            s = date.fromisoformat(f"{y}-{a}")
            if s > today:
                break
            out.append((f"{y}Q{q + 1}", f"{y}-{a}", min(f"{y}-{b}", today.isoformat())))
    return out


def fetch_mentions(terms: List[str], cache: Dict[str, Any], today: date) -> Dict[str, Any]:
    """言葉ごと・四半期ごとの決算書類（10-K・10-Q・8-K）の件数。済んだ四半期は控えを使い、今と前の四半期は取り直す。"""
    from common.external_api import sec_get
    out = {k: dict(v) for k, v in cache.items()}
    qs = quarter_ranges(today)
    recent = {q[0] for q in qs[-2:]}
    for term in terms:
        row = out.setdefault(term, {})
        for lab, a, b in qs:
            if lab in row and lab not in recent:
                continue
            r = sec_get("https://efts.sec.gov/LATEST/search-index", f"efts {term} {lab}",
                        params={"q": term, "forms": "10-K,10-Q,8-K", "dateRange": "custom", "startdt": a, "enddt": b},
                        expect_json=True)
            if r.status_code == 200:
                row[lab] = int(r.json()["hits"]["total"]["value"])
    return out


def spread_judgment(series: Dict[str, int], today: date) -> Dict[str, Any]:
    """済んだ四半期で、直近2四半期とも前年の同じ四半期の1.5倍以上で件数20以上なら「広がりあり」。"""
    cur = f"{today.year}Q{(today.month - 1) // 3 + 1}"
    done = sorted(k for k in series if k < cur)
    hist = [{"q": k, "n": series[k]} for k in done[-8:]]
    if len(done) < 6:
        return {"on": None, "history": hist, "partial": series.get(cur)}

    def up(k: str) -> bool:
        n, n0 = series.get(k), series.get(_prev_year(k))
        return n is not None and n0 is not None and n >= SPREAD_MIN_N and n >= SPREAD_MULT * max(n0, 1)

    last2 = done[-2:]
    ratio = None
    n_last, n0 = series.get(done[-1]), series.get(_prev_year(done[-1]))
    if n_last is not None and n0:
        ratio = n_last / n0
    return {"on": all(up(k) for k in last2), "history": hist, "partial": series.get(cur), "ratio": ratio, "last": done[-1]}


# ── 候補の記録 ───────────────────────────────────────────────────

def update_log(log: Dict[str, Any], week_end: str, cands: List[Dict[str, Any]]) -> Dict[str, Any]:
    """今週の候補を1行積む（同じ週の行は置き換える）。過去の行は変えない。"""
    entries = [e for e in log.get("entries", []) if e.get("week") != week_end]
    entries.append({"week": week_end, "candidates": [{k: c[k] for k in ("id", "kind", "name", "weeks", "ex13", "signals")} for c in cands]})
    entries.sort(key=lambda e: e["week"])
    return {"_about": "THEME Pulse の新しいテーマの候補の記録（毎週1行・追記だけ）。26週たったら、その間にテーマになったか"
                      "（強さが13週続いた）を theme.json の candidate_check で確かめる。", "entries": entries}


def check_log(log: Dict[str, Any], groups: Dict[str, Dict[str, Any]], week_index: Dict[str, int], last_i: int) -> Dict[str, Any]:
    """記録した候補のその後: 26週たった候補のうち、その26週の間にテーマになった割合と、26週の市場との差。"""
    done, hit, fwd = 0, 0, []
    pending = 0
    for e in log.get("entries", []):
        i = week_index.get(e["week"])
        if i is None:
            continue
        for c in e["candidates"]:
            g = groups.get(c["id"])
            if not g:
                continue
            if i + CAND_HORIZON > last_i:
                pending += 1
                continue
            done += 1
            if any(i < ep["formed"] <= i + CAND_HORIZON for ep in g["eps"]):
                hit += 1
            fwd.append(g["series"]["R"][i + CAND_HORIZON] / g["series"]["R"][i] - 1)
    return {"done": done, "hit": hit, "pending": pending, "fwd26_median": statistics.median(fwd) if fwd else None}


def past_candidates(groups: Dict[str, Dict[str, Any]], n: int) -> Dict[str, Any]:
    """同じ決まりで過去に出た候補（始まりかけになった最初の週。前の候補から13週以内は同じ回）の、その後26週。"""
    rows = []
    for gid, g in groups.items():
        s = g["series"]
        last = -99
        for i in range(WIN, n - CAND_HORIZON):
            stt = state_at(s, g["eps"], i)
            if stt["key"] != "bud":
                continue
            if i - last <= FORM_WEEKS:
                last = i
                continue
            last = i
            rows.append({"id": gid, "kind": g["kind"], "hit": any(i < ep["formed"] <= i + CAND_HORIZON for ep in g["eps"]),
                         "fwd": s["R"][i + CAND_HORIZON] / s["R"][i] - 1})
    out = {}
    for kind in ("theme", "industry"):   # 自動の箱は仲間が週ごとに変わるので、今の仲間で過去を数えない（検証の数字は AUTO_BACKTEST）
        r = [x for x in rows if x["kind"] == kind]
        out[kind] = {"n": len(r), "hit": sum(x["hit"] for x in r),
                     "fwd26_median": statistics.median([x["fwd"] for x in r]) if r else None}
    return out


# ── まとめ ──────────────────────────────────────────────────────

def industry_groups(attr_dir: str = ATTR_DIR, sp500_path: str = SP500_CACHE) -> Dict[str, List[str]]:
    tickers = load_json_or_default(sp500_path, {}).get("tickers") or []
    g: Dict[str, List[str]] = {}
    for t in tickers:
        a = load_json_or_default(os.path.join(attr_dir, f"{t}.json"), {})
        ind = a.get("industry")
        if ind:
            g.setdefault(ind, []).append(t)
    return {k: sorted(v) for k, v in g.items() if len(v) >= INDUSTRY_MIN}


# ── 自動の箱（値動きのそろい方で銘柄を束ねる） ───────────────────────────

AUTO_LOOK = 78      # 束ねるのに使う週数（52週より箱が続き、寄せ集めが減った。2026-12-27 の比べ）
AUTO_CUT = 0.40     # 束の中の相関の平均の下限（平均連結）
AUTO_SPLIT = 0.55   # 10銘柄以上の束は、この相関で束ね直して中を分ける（20銘柄を超える束も分けて拾う）
AUTO_MIN, AUTO_MAX = 4, 20
AUTO_PURE = 0.5     # いちばん多い業種が仲間のこの割合未満なら「業種がばらばら」
AUTO_SAME = 0.5     # 前の週の箱と仲間の重なり（重なり÷合わせた数）がこれ以上なら同じ箱とみなす
# 検証（/mnt/project-files/theme-backtest/auto/、2022-07〜2026-10 の18時点、仲間は各時点で固定して先読みなし）
# 方法は前半（束ねる時点が2023年まで）で選び、後半（2024年〜）で確かめた。15とおりの比べは auto2.py・r2〜r4。
AUTO_BACKTEST = {"cand_rate": 38, "cand_base": 13, "cand_n": 195, "halves": "前半（〜2023年）3.1倍・後半（2024年〜）3.0倍",
                 "fwd26_median": "前半−2%・後半−8%", "industry_rate": 28, "industry_base": 9, "hand_rate": 38, "hand_base": 18,
                 "keep13_half": 61, "keep13_half_old": 31, "mixed": 27, "mixed_old": 41}


def stock_universe(attr_dir: str = ATTR_DIR, extra: Optional[List[str]] = None) -> List[str]:
    """自動の箱に使う株: 業種（sector）のある銘柄（ETF・指数・先物は業種が無いので外れる）と台帳の仲間。"""
    out = set(extra or [])
    for f in os.listdir(attr_dir) if os.path.isdir(attr_dir) else []:
        if f.endswith(".json") and load_json_or_default(os.path.join(attr_dir, f), {}).get("sector"):
            out.add(f[:-5])
    out.discard(BENCH)
    return sorted(out)


def auto_clusters(weekly: Dict[str, Dict[Week, Tuple[str, float]]], bench: Dict[Week, Tuple[str, float]], weeks: List[Week],
                  stocks: List[str]) -> List[List[str]]:
    """最新の AUTO_LOOK 週の「週ごとの S&P500 との差」がそろって動く銘柄の束（4〜20銘柄）。"""
    import numpy as np
    from scipy.cluster.hierarchy import fcluster, linkage
    from scipy.spatial.distance import squareform
    w = weeks[-(AUTO_LOOK + 1):]
    if len(w) < AUTO_LOOK + 1:
        return []
    sp = np.array([bench[k][1] for k in w])
    rows, names = [], []
    for t in stocks:
        m = weekly.get(t) or {}
        if not all(k in m for k in w):
            continue
        p = np.array([m[k][1] for k in w])
        x = p[1:] / p[:-1] - sp[1:] / sp[:-1]
        if x.std() > 0:
            rows.append((x - x.mean()) / x.std())
            names.append(t)
    if len(names) < AUTO_MIN:
        return []
    corr = np.corrcoef(np.array(rows))

    def cut(idx: List[int], level: float) -> List[List[int]]:
        d = np.clip(1 - corr[np.ix_(idx, idx)], 0, 2)
        np.fill_diagonal(d, 0)
        lab = fcluster(linkage(squareform(d, checks=False), "average"), 1 - level, "distance")
        return [[idx[j] for j in range(len(idx)) if lab[j] == k] for k in sorted(set(lab))]

    out = []
    for g in cut(list(range(len(names))), AUTO_CUT):
        parts = [p for p in cut(g, AUTO_SPLIT) if len(p) >= AUTO_MIN] if len(g) >= 10 else [g]
        if len(g) >= 10 and not parts and len(g) <= AUTO_MAX:
            parts = [g]
        out += [sorted(names[j] for j in p) for p in parts if AUTO_MIN <= len(p) <= AUTO_MAX]
    return sorted(out)


def _overlap(a: List[str], b: List[str]) -> float:
    sa, sb = set(a), set(b)
    return len(sa & sb) / len(sa | sb) if sa | sb else 0.0


def auto_name(members: List[str], ledger: Dict[str, Any], attr_dir: str = ATTR_DIR) -> Tuple[str, Optional[str], bool]:
    """箱の名前（機械が付けた目安）と、重なる台帳のテーマ、業種がばらばらか。
    台帳のテーマの仲間を2社以上かつ3分の1以上含むならその名前（複数なら並べる）。無ければ、いちばん多い業種が仲間の半分以上なら
    その業種の名前、半分未満なら「業種がばらばら」と時価総額の大きい2社の名前。"""
    hand = [th for th in ledger.get("themes", []) if len(set(th["tickers"]) & set(members)) >= max(2, len(th["tickers"]) / 3)]
    hand.sort(key=lambda th: -len(set(th["tickers"]) & set(members)))
    at = {t: load_json_or_default(os.path.join(attr_dir, f"{t}.json"), {}) for t in members}
    inds = [at[t].get("industry") for t in members if at[t].get("industry")]
    top = max(set(inds), key=inds.count) if inds else None
    mixed = bool(inds) and len(inds) >= 3 and inds.count(top) / len(inds) < AUTO_PURE and not hand
    if hand:
        return "・".join(th["name"] for th in hand), hand[0]["id"], False
    if mixed:
        big = sorted(members, key=lambda t: -(at[t].get("market_cap") or 0))[:2]
        return "業種がばらばら（" + "・".join(big) + " など）", None, True
    return (INDUSTRY_JA.get(top, top) if top else "業種なし"), None, False


def match_previous(clusters: List[List[str]], prev: List[Dict[str, Any]], week_end: str) -> List[Dict[str, Any]]:
    """前回の箱と仲間が AUTO_SAME 以上重なれば同じ id と「見つけた週」を引き継ぐ。無ければ新しい id。"""
    out, used = [], set()
    for m in clusters:
        best = max(prev, key=lambda p: _overlap(m, p.get("members", [])), default=None)
        if best and best["id"] not in used and _overlap(m, best["members"]) >= AUTO_SAME:
            used.add(best["id"])
            out.append({"id": best["id"], "found": best.get("found", week_end), "members": m})
        else:
            out.append({"id": "auto:" + week_end + ":" + "-".join(m[:3]), "found": week_end, "members": m})
    return out


def _r(x: Optional[float], n: int = 3) -> Optional[float]:
    return None if x is None else round(x, n)


def build(ledger: Dict[str, Any], weekly: Dict[str, Dict[Week, Tuple[str, float]]], industries: Dict[str, List[str]],
          revenue: Dict[str, Any], mentions: Dict[str, Any], log: Dict[str, Any], now: datetime,
          stocks: Optional[List[str]] = None, prev_auto: Optional[List[Dict[str, Any]]] = None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    bench = weekly[BENCH]
    weekly = drop_before_listing(weekly, ledger.get("listed") or {})
    weeks = sorted(bench)
    n = len(weeks)
    week_end = [bench[w][0] for w in weeks]
    widx = {d: i for i, d in enumerate(week_end)}
    today = date.fromisoformat(week_end[-1])
    groups: Dict[str, Dict[str, Any]] = {}
    for th in ledger["themes"]:
        s = group_series({t: weekly.get(t) or {} for t in th["tickers"]}, bench, weeks)
        if s:
            groups[th["id"]] = {"kind": "theme", "name": th["name"], "series": s, "eps": episodes(s)}
    for name, tks in industries.items():
        s = group_series({t: weekly.get(t) or {} for t in tks}, bench, weeks)
        if s:
            groups["ind:" + name] = {"kind": "industry", "name": INDUSTRY_JA.get(name, name), "series": s, "eps": episodes(s)}
    last = n - 1
    auto = match_previous(auto_clusters(weekly, bench, weeks, stocks), prev_auto or [], week_end[last]) if stocks else []
    for a in auto:
        s = group_series({t: weekly.get(t) or {} for t in a["members"]}, bench, weeks)
        if s:
            name, hand_id, mixed = auto_name(a["members"], ledger)
            groups[a["id"]] = {"kind": "auto", "name": name, "hand": hand_id, "mixed": mixed, "series": s, "eps": episodes(s), "found": a["found"]}

    themes_out = []
    for th in ledger["themes"]:
        g = groups.get(th["id"])
        if not g:
            themes_out.append({"id": th["id"], "name": th["name"], "demand": th.get("demand"), "tickers": th["tickers"],
                               "state": {"key": "na", "name": "判定しない（日足が足りない）"}})
            continue
        s, eps = g["series"], g["eps"]
        stt = state_at(s, eps, last)
        rv = revenue_summary(revenue, th["tickers"])
        term = (th.get("terms") or [None])[0]
        sp = spread_judgment(mentions.get(term) or {}, today) if term else {"on": None, "history": []}
        others = [{"term": t, **spread_judgment(mentions.get(t) or {}, today)} for t in (th.get("terms") or [])[1:]]
        themes_out.append({
            "id": th["id"], "name": th["name"], "demand": th.get("demand"), "tickers": th["tickers"], "used": s["members"],
            "short_history": s["short"],
            "state": {**{k: v for k, v in stt.items() if k in ("key", "weeks", "signals")},
                      "name": KEEP_NAME if stt["key"] == "faded" and theme_kept(sp.get("on"), rv["history"]) else STATE_NAMES[stt["key"]],
                      "kept": theme_kept(sp.get("on"), rv["history"]) if stt["key"] == "faded" else None,
                      "start": week_end[stt["start"]] if "start" in stt else None,
                      "formed": week_end[stt["formed"]] if "formed" in stt else None,
                      "ended": week_end[stt["ended"]] if "ended" in stt else None},
            "timing": {"ex26": _r(s["E26"][last]), "ex13": _r(s["E13"][last]), "ex4": _r(s["E4"][last]),
                       "share26": _r(s["SH"][last], 2), "corr": _r(s["C1"][last], 2), "streak": s["streak"][last]},
            "scale": {"revenue_ttm": rv["ttm"], "revenue_growth": _r(rv["growth"]), "missing": rv["missing"]},
            "durability": {"spread": {"term": term, **sp}, "other_terms": others, "fast_quarters": rv["fast_quarters"],
                           "revenue_history": [{"q": h["q"], "yoy": _r(h["yoy"])} for h in rv["history"]]},
            "episodes": [{"start": week_end[e["start"]], "formed": week_end[e["formed"]],
                          "end": week_end[e["end"]] if e["end"] < last else None} for e in eps],
            "events": sorted(th.get("events") or [], key=lambda e: e["date"], reverse=True),
        })

    # 新しいテーマの候補（始まりかけの箱）
    cands = []
    for gid, g in groups.items():
        s = g["series"]
        stt = state_at(s, g["eps"], last)
        if stt["key"] != "bud":
            continue
        cands.append({"id": gid, "kind": g["kind"], "name": g["name"], "weeks": s["streak"][last], "ex13": _r(s["E13"][last]),
                      "ex26": _r(s["E26"][last]), "corr": _r(s["C1"][last], 2), "signals": stt.get("signals", []),
                      "members": s["members"] if g["kind"] != "theme" else None})
    cands.sort(key=lambda c: (-c["weeks"], -(c["ex13"] or -9)))
    new_log = update_log(log, week_end[last], cands)

    # 移り変わり（テーマの台帳の箱だけ、週ごとの状態）
    code = {"none": 0, "faded": 0, "bud": 1, "fit": 2, "late": 3}
    start_i = next((i for i in range(n) if weeks[i] >= (2021, 27)), 0)
    timeline = {"weeks": week_end[start_i:], "rows": []}
    for th in ledger["themes"]:
        g = groups.get(th["id"])
        if not g:
            continue
        timeline["rows"].append({"id": th["id"], "name": th["name"],
                                 "codes": [code[state_at(g["series"], g["eps"], i)["key"]] for i in range(start_i, n)],
                                 "rel": [round(g["series"]["R"][i] / g["series"]["R"][start_i], 4) for i in range(start_i, n)]})

    industries_out = []
    for gid, g in groups.items():
        if g["kind"] != "industry":
            continue
        s = g["series"]
        stt = state_at(s, g["eps"], last)
        industries_out.append({"name": g["name"], "n": len(s["members"]), "state": stt["key"], "state_name": STATE_NAMES[stt["key"]],
                               "weeks": s["streak"][last], "ex26": _r(s["E26"][last]), "ex13": _r(s["E13"][last]),
                               "corr": _r(s["C1"][last], 2)})
    industries_out.sort(key=lambda x: ({"fit": 0, "late": 1, "bud": 2, "faded": 3, "none": 4}[x["state"]], -(x["ex26"] or -9)))

    auto_out = []
    for gid, g in groups.items():
        if g["kind"] != "auto":
            continue
        s = g["series"]
        stt = state_at(s, g["eps"], last)
        auto_out.append({"id": gid, "name": g["name"], "hand": g["hand"], "mixed": g["mixed"], "found": g["found"], "members": s["members"],
                         "state": stt["key"], "state_name": STATE_NAMES[stt["key"]], "weeks": s["streak"][last],
                         "theme_weeks": stt.get("weeks") if stt["key"] in ("fit", "late") else None,
                         "start": week_end[stt["start"]] if "start" in stt else None,
                         "ex26": _r(s["E26"][last]), "ex13": _r(s["E13"][last]), "corr": _r(s["C1"][last], 2)})
    auto_out.sort(key=lambda x: ({"fit": 0, "late": 1, "bud": 2, "faded": 3, "none": 4}[x["state"]], -(x["ex26"] or -9)))

    out = {
        "generated_at": now.astimezone(JST).isoformat(timespec="minutes"),
        "as_of": week_end[last],
        "rules": {"win": WIN, "corr_min": CORR_MIN, "share_min": SHARE_MIN, "form_weeks": FORM_WEEKS, "early_ex13": EARLY_EX13,
                  "late_weeks": LATE_WEEKS, "late_ex26": LATE_EX26, "spread_mult": SPREAD_MULT, "spread_min_n": SPREAD_MIN_N,
                  "rev_fast": REV_FAST, "industry_min": INDUSTRY_MIN},
        "themes": themes_out,
        "candidates": cands,
        "candidate_check": {"logged": check_log(new_log, groups, widx, last), "past": past_candidates(groups, n)},
        "industries": industries_out,
        "auto": {"boxes": auto_out, "rules": {"look": AUTO_LOOK, "cut": AUTO_CUT, "split": AUTO_SPLIT, "min": AUTO_MIN, "max": AUTO_MAX, "same": AUTO_SAME, "pure": AUTO_PURE},
                 "backtest": AUTO_BACKTEST},
        "timeline": timeline,
        "backtest": BACKTEST,
    }
    return out, new_log


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-sec", action="store_true", help="SEC から取らず、控えだけで作る")
    args = ap.parse_args()
    now = datetime.now(timezone.utc)
    ledger = load_json_or_default(LEDGER_PATH, {"themes": []})
    industries = industry_groups()
    stocks = stock_universe(extra=[t for th in ledger["themes"] for t in th["tickers"]])
    symbols = {BENCH} | set(stocks) | {t for v in industries.values() for t in v}
    weekly = {t: load_weekly(t) for t in sorted(symbols)}
    if not weekly.get(BENCH):
        raise SystemExit("[ERROR] SPY の日足が無い")
    revenue = load_json_or_default(REVENUE_CACHE, {}).get("tickers", {})
    mentions = load_json_or_default(MENTION_CACHE, {}).get("terms", {})
    if not args.no_sec:
        try:
            revenue = fetch_revenue(sorted({t for th in ledger["themes"] for t in th["tickers"]}), revenue)
        except Exception as e:  # 取れなければ控えで作る（画面は止めない）
            print(f"[WARN] 売上の取得に失敗（控えを使う）: {e}")
        try:
            today = datetime.now(JST).date()
            mentions = fetch_mentions(sorted({t for th in ledger["themes"] for t in th.get("terms") or []}), mentions, today)
        except Exception as e:
            print(f"[WARN] 決算書類の件数の取得に失敗（控えを使う）: {e}")
    log = load_json_or_default(LOG_PATH, {"entries": []})
    prev_auto = (load_json_or_default(OUT_PATH, {}).get("auto") or {}).get("boxes") or []
    out, new_log = build(ledger, weekly, industries, revenue, mentions, log, now, stocks=stocks, prev_auto=prev_auto)
    os.makedirs(DATA_DIR, exist_ok=True)
    atomic_write_json(REVENUE_CACHE, {"_about": "THEME Pulse の仲間の四半期の売上の控え（SEC companyconcept、USD）", "tickers": revenue})
    atomic_write_json(MENTION_CACHE, {"_about": "THEME Pulse の言葉ごと・四半期ごとの決算書類（10-K・10-Q・8-K）の件数の控え（SEC 全文検索）",
                                      "terms": mentions})
    atomic_write_json(LOG_PATH, new_log)
    atomic_write_json(OUT_PATH, out)
    print(f"THEME Pulse: {out['as_of']} テーマ{len(out['themes'])}・候補{len(out['candidates'])}・業種{len(out['industries'])}・自動の箱{len(out['auto']['boxes'])}")


if __name__ == "__main__":
    main()
