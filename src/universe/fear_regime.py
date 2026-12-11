#!/usr/bin/env python3
"""恐怖の局面（F&G が低いとき）の候補（[[FEAR-REGIME-CANDIDATE-SCREEN-1]]、docs/architecture/FEAR_REGIME_SCREEN_STEP0.md 案1）。

規則（しきい値・条件）は**この上の定数の1か所**。画面（浅い段の一覧ページ・Market Pulse）は出力の JSON（`fear_regime.json`）を読むだけで、
規則を持たない（JSON の `rules` に定数から作った文章を入れる）。

- 局面の判定: F&G が 25以下の営業日が 2日続けば「出す」、30超の営業日が 3日続けば「しまう」（途中は前の状態のまま）
- 深い段の候補（条件 A）: 上振れ余地の自分比が上位10%・理論株価の30日変化が ±10%以内・funda 70以上・希薄化 10%未満。EPS の改定の印を付ける（除外しない）
- 浅い段の「昇格の候補」: 倍率（PER）の自分比が下位10%・売上成長 10%以上・FCF 利回り 0超・希薄化 10%未満。欠けた指標は除外せず
  「判定できない」に分ける。funda・IV は昇格の後に確かめる
- 検証中の候補（過去の検証は3局面だけ。高ベータに偏る）。判定（BUY 等）の語は使わない。出力にも判定を入れない
- 毎週の候補の一覧と F&G を1ファイル（`fear_regime_log.json`）に残す。形は HUMAN-JUDGMENT-LOG-1 と同じ（日付・銘柄・向き・理由1行を、
  同じ物差し〈score_verifier の 30・60・90日後の S&P500 超過〉で比べられるよう、入りの株価・S&P500 の値つき）

使い方: python src/universe/fear_regime.py [--today YYYY-MM-DD] [--out-dir DIR]
"""
import argparse
import bisect
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]

# ━━━ 規則の定数（ここだけ。画面・文書はここから読む）━━━
FG_ON_MAX = 25            # F&G がこの値以下
FG_ON_DAYS = 2            # の営業日が続けば「出す」
FG_OFF_MIN = 30           # F&G がこの値より大きい
FG_OFF_DAYS = 3           # 営業日が続けば「しまう」
FG_STRONG_MAX = 20        # 20以下は「強い」の印だけ（候補は同じ）

DEEP_UPSIDE_PCTL_MIN = 0.90      # 上振れ余地が自分の記録（全行）の上位10%
DEEP_IV_CHANGE_BAND = 0.10       # 理論株価の30日変化 ±10%以内
DEEP_IV_DAYS = 30
DEEP_FUNDA_MIN = 70
DEEP_DILUTION_MAX = 10.0         # 希薄化（年率%）がこれ未満（TANUKI の high 未満）
DEEP_MIN_HISTORY_ROWS = 30

SHALLOW_PER_OWN_PCTL_MAX = 10.0  # PER の自分比（0〜100）がこれ以下
SHALLOW_REVENUE_GROWTH_MIN = 10.0
SHALLOW_FCF_YIELD_MIN = 0.0      # これより大きい
SHALLOW_DILUTION_MAX = 10.0

# EPS 予想の改定の印（[[EPS-REVISION-OUTLOOK-MARK-1]] の規則B、2026-11-28 決定）。見通しの悪化の確認（遅れて追う印。予測ではない）
EPS_PERIOD = "0q"
EPS_DROP_MAX = -0.05             # 当四半期の予想 EPS が30日前比 −5%以下
EPS_NET_REV_MAX = -3             # または、正味の改定（上−下）が −3件以下
EPS_DROP_WITH_NET_MAX = -0.02    # かつ予想 EPS が −2%以下

NOTICE = "検証中の候補（過去の検証は3局面だけ。高ベータに偏る）。買いの判断ではなく、確認の出発点"

TANUKI_DIR = REPO / "docs" / "value-monitor" / "tanuki_valuation" / "data"
DATA_DIR = REPO / "docs" / "value-monitor" / "universe_screen" / "data"
FG_SOURCE = REPO / "docs" / "market-monitor" / "market-pulse" / "data" / "market_data.json"
SUMMARY = DATA_DIR / "shallow_summary.json"
OUT_NAME = "fear_regime.json"
LOG_NAME = "fear_regime_log.json"


def rules_text() -> dict:
    """画面に出す規則の文章（定数から作る。画面側に規則を持たせない）"""
    return {
        "regime": f"F&G が {FG_ON_MAX} 以下の営業日が {FG_ON_DAYS} 日続けば出す／{FG_OFF_MIN} 超が {FG_OFF_DAYS} 営業日続けばしまう（{FG_STRONG_MAX} 以下は「強い」の印）",
        "deep": [f"上振れ余地が自分の記録の上位 {round((1 - DEEP_UPSIDE_PCTL_MIN) * 100)}%",
                 f"理論株価の{DEEP_IV_DAYS}日変化が ±{round(DEEP_IV_CHANGE_BAND * 100)}% 以内",
                 f"funda {DEEP_FUNDA_MIN} 以上", f"希薄化 年率 {DEEP_DILUTION_MAX:g}% 未満"],
        "shallow": [f"PER の自分比が下位 {SHALLOW_PER_OWN_PCTL_MAX:g}%（0〜100）以下", f"売上成長 {SHALLOW_REVENUE_GROWTH_MIN:g}% 以上",
                    f"FCF 利回り {SHALLOW_FCF_YIELD_MIN:g}% 超", f"希薄化 年率 {SHALLOW_DILUTION_MAX:g}% 未満",
                    "funda・理論株価の確認は、深い段に昇格した後"],
        "eps_mark": (f"当四半期の予想 EPS が30日前比 {round(EPS_DROP_MAX * 100)}% 以下、または、正味の改定が {EPS_NET_REV_MAX} 件以下かつ "
                     f"{round(EPS_DROP_WITH_NET_MAX * 100)}% 以下。印は除外ではなく「見通しの悪化の確認」"),
    }


def _jl(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# ━━━ 局面の判定 ━━━
def fg_series(path=FG_SOURCE) -> dict:
    """営業日（月〜金）ごとの F&G（その日の最後の値）。週末の行は数えない"""
    out = {}
    for x in _jl(path):
        f = x.get("fear_greed") or {}
        d = (x.get("date") or "")[:10]
        if f.get("score") is not None and d and date.fromisoformat(d).weekday() < 5:
            out[d] = float(f["score"])
    return dict(sorted(out.items()))


def fear_state(series: dict) -> dict:
    """局面（出す／しまう）。25以下が2営業日続いたら on、30超が3営業日続いたら off、それ以外は前の状態のまま"""
    on, since, low, high = False, None, 0, 0
    for d, v in series.items():
        low = low + 1 if v <= FG_ON_MAX else 0
        high = high + 1 if v > FG_OFF_MIN else 0
        if not on and low >= FG_ON_DAYS:
            on, since = True, d
        elif on and high >= FG_OFF_DAYS:
            on, since = False, None
    last = max(series) if series else None
    v = series.get(last)
    return {"on": on, "since": since, "date": last, "fg": v, "strong": bool(on and v is not None and v <= FG_STRONG_MAX),
            "streak_low": low, "streak_high": high}


# ━━━ 深い段の候補（条件 A）━━━
def eps_mark(attr: dict):
    """EPS 予想の改定の印。取れなければ None（確認できない）"""
    est = (attr or {}).get("estimates") or {}
    tr = (est.get("eps_trend") or {}).get(EPS_PERIOD) or {}
    rv = (est.get("eps_revisions") or {}).get(EPS_PERIOD) or {}
    cur, old = tr.get("current"), tr.get("ago_30d")
    if not cur or not old:
        return None
    chg = cur / old - 1
    net = (rv.get("up_30d") or 0) - (rv.get("down_30d") or 0)
    return {"marked": bool(chg <= EPS_DROP_MAX or (net <= EPS_NET_REV_MAX and chg <= EPS_DROP_WITH_NET_MAX)),
            "eps_change_pct": round(chg * 100, 1), "net_revisions": net}


def _last_le(rows, d):
    i = bisect.bisect_right([r[0] for r in rows], d) - 1
    return rows[i] if i >= 0 else None


def deep_candidates(as_of: str, tanuki_dir=TANUKI_DIR, repo=REPO) -> list:
    names = _jl(repo / "docs" / "common" / "company_names.json") if (repo / "docs/common/company_names.json").exists() else {}
    out = []
    for p in sorted(Path(tanuki_dir).iterdir()):
        t = p.name
        if not (p / "history.json").exists() or not (p / "score_history.json").exists():
            continue
        rows = sorted((r["date"][:10], r["upside_percent"], r["intrinsic_value_per_share"]) for r in _jl(p / "history.json")
                      if r.get("upside_percent") is not None and r.get("intrinsic_value_per_share") is not None
                      and r["date"][:10] <= as_of)
        if len(rows) < DEEP_MIN_HISTORY_ROWS:
            continue
        cur = rows[-1]
        pctl = sum(1 for r in rows if r[1] <= cur[1]) / len(rows)
        old = _last_le(rows, (date.fromisoformat(as_of) - timedelta(days=DEEP_IV_DAYS)).isoformat())
        if not old or old[2] <= 0:
            continue
        ivch = cur[2] / old[2] - 1
        sh = sorted((r["date"][:10], r.get("funda_score")) for r in _jl(p / "score_history.json") if r["date"][:10] <= as_of)
        funda = sh[-1][1] if sh else None
        try:
            dil = _jl(p / "latest.json").get("financial_health", {}).get("dilution_3yr_annual_pct")
        except Exception:  # noqa: BLE001
            dil = None
        if not (pctl >= DEEP_UPSIDE_PCTL_MIN and abs(ivch) <= DEEP_IV_CHANGE_BAND and funda is not None
                and funda >= DEEP_FUNDA_MIN and (dil is None or dil < DEEP_DILUTION_MAX)):
            continue
        try:
            mark = eps_mark(_jl(repo / "common" / "market_data" / "attributes" / f"{t}.json"))
        except Exception:  # noqa: BLE001
            mark = None
        out.append({"ticker": t, "name": names.get(t), "upside_pctl": round(pctl * 100, 1), "upside_pct": round(cur[1], 1),
                    "iv_change_pct": round(ivch * 100, 1), "funda": funda, "dilution_pct": dil, "eps_mark": mark})
    return out


# ━━━ 浅い段の「昇格の候補」━━━
def shallow_candidates(rows: list, exclude=()) -> tuple:
    """(候補, 判定できない)。合わないと分かった銘柄だけ外す。欠けた指標は「判定できない」（理由つき）"""
    conds = (("per_own_pctl", lambda x: x <= SHALLOW_PER_OWN_PCTL_MAX), ("revenue_growth_pct", lambda x: x >= SHALLOW_REVENUE_GROWTH_MIN),
             ("fcf_yield_pct", lambda x: x > SHALLOW_FCF_YIELD_MIN), ("dilution_annual_pct", lambda x: x < SHALLOW_DILUTION_MAX))
    ok, unk = [], []
    for r in rows:
        if r.get("status") != "ok" or r["ticker"] in exclude:
            continue
        missing, fail = [], False
        for k, f in conds:
            v = r.get(k)
            if v is None:
                missing.append(k)
            elif not f(v):
                fail = True
                break
        if fail:
            continue
        base = {"ticker": r["ticker"], "name": r.get("name"), "per_own_pctl": r.get("per_own_pctl"),
                "revenue_growth_pct": r.get("revenue_growth_pct"), "fcf_yield_pct": r.get("fcf_yield_pct"),
                "dilution_annual_pct": r.get("dilution_annual_pct"), "eps_mark": None}
        try:
            base["eps_mark"] = eps_mark(_jl(REPO / "common" / "market_data" / "attributes" / f"{r['ticker']}.json"))
        except Exception:  # noqa: BLE001
            pass
        if missing:
            base["unknown"] = [{"metric": k, "kind": (r.get("missing") or {}).get(k, {}).get("kind"),
                                "text": (r.get("missing") or {}).get(k, {}).get("text")} for k in missing]
            unk.append(base)
        else:
            ok.append(base)
    return ok, unk


# ━━━ 出力と記録 ━━━
def _price_on_or_before(sym: str, d: str):
    p = REPO / "common" / "market_data" / "daily" / f"{sym}.json"
    if not p.exists():
        return None
    rows = sorted((r["date"], r["close"]) for r in _jl(p)["records"]
                  if isinstance(r.get("close"), (int, float)) and r["close"] > 0 and not r.get("_no_yahoo_bar") and r["date"] <= d)
    return rows[-1][1] if rows else None


def iso_week(d: str) -> str:
    y, w, _ = date.fromisoformat(d).isocalendar()
    return f"{y}-W{w:02d}"


def update_log(log: dict, payload: dict, price_fn=_price_on_or_before) -> dict:
    """毎週の候補の一覧と F&G を1ファイルに。weeks＝週ごとの1行（局面の週は最も恐怖が強かった日を残す）、
    judgments＝局面のあいだの候補を（週・銘柄・出どころ）で1回ずつ。形は HUMAN-JUDGMENT-LOG-1（日付・銘柄・向き・理由1行）＋入りの値"""
    log.setdefault("_schema_version", "1.0")
    log["_description"] = ("毎週の恐怖の局面の候補と F&G の記録（src/universe/fear_regime.py が書く）。weeks は週ごとの1行、judgments は局面のあいだの候補"
                           "（HUMAN-JUDGMENT-LOG-1 と同じ形: date・ticker・direction・reason に、入りの株価 entry_price と S&P500 の値 spx_price を足した。"
                           "30・60・90日後の S&P500 超過で比べる）。direction は long_candidate（買いの判断ではなく確認の出発点）")
    weeks, judg = log.setdefault("weeks", []), log.setdefault("judgments", [])
    st, d = payload["state"], payload["as_of"]
    wk = iso_week(d)
    row = {"week": wk, "date": d, "fg": st["fg"], "on": st["on"], "since": st["since"],
           "deep": [c["ticker"] for c in payload["deep"]], "shallow": [c["ticker"] for c in payload["shallow"]]}
    old = next((w for w in weeks if w["week"] == wk), None)
    if old is None:
        weeks.append(row)
    elif not (old["on"] and not row["on"]) and not (old["on"] and row["on"] and (old["fg"] or 100) <= (row["fg"] or 100)):
        weeks[weeks.index(old)] = row
    if st["on"]:
        seen = {(j["week"], j["ticker"], j["source"]) for j in judg}
        spx = price_fn("^GSPC", d)
        for src, lst, why in (("fear_regime:deep", payload["deep"], "深い段の条件（上振れ余地の自分比・IV 安定・funda・希薄化）"),
                              ("fear_regime:shallow", payload["shallow"], "浅い段の昇格の候補（PER の自分比・成長・FCF・希薄化）")):
            for c in lst:
                if (wk, c["ticker"], src) in seen:
                    continue
                judg.append({"date": d, "week": wk, "ticker": c["ticker"], "source": src, "direction": "long_candidate",
                             "reason": why + ("・EPS 改定の印あり" if (c.get("eps_mark") or {}).get("marked") else ""),
                             "entry_price": price_fn(c["ticker"], d), "spx_price": spx, "fg": st["fg"]})
    weeks.sort(key=lambda w: w["week"])
    return log


def build(as_of: str, series=None, summary_rows=None, tanuki_dir=TANUKI_DIR) -> dict:
    series = fg_series() if series is None else series
    state = fear_state({k: v for k, v in series.items() if k <= as_of})
    deep = deep_candidates(as_of, tanuki_dir)
    rows = summary_rows if summary_rows is not None else _jl(SUMMARY)["rows"]
    ok, unk = shallow_candidates(rows, exclude={c["ticker"] for c in deep})
    return {"generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "as_of": as_of, "notice": NOTICE,
            "rules": rules_text(), "state": state, "deep": deep, "shallow": ok, "shallow_unknown": unk}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--today", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    ap.add_argument("--out-dir", default=str(DATA_DIR))
    a = ap.parse_args(argv)
    payload = build(a.today)
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / OUT_NAME).write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    lp = out / LOG_NAME
    log = update_log(_jl(lp) if lp.exists() else {}, payload)
    lp.write_text(json.dumps(log, ensure_ascii=False, indent=1), encoding="utf-8")
    s = payload["state"]
    print(f"{a.today}: F&G {s['fg']}（{s['date']}）局面={'出す' if s['on'] else 'しまう'} 深い段 {len(payload['deep'])}・"
          f"浅い段 {len(payload['shallow'])}・判定できない {len(payload['shallow_unknown'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
