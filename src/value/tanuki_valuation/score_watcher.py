"""
src/value/tanuki_valuation/score_watcher.py
TANUKI SCORE 変化検知スクリプト（ACTION-10）

TANUKI VALUATIONパイプライン実行後に呼び出す。
前回通知時との差分を比較し、仮説検証に影響する変化のみ Discord へ通知する。

検知対象:
  - tanuki_score の変化（BUY / HOLD / TRIM / SELL / PASS）
  - upside_percent の ±10pt 以上の変化
  - funda_score の ±10pt 以上の変化
  - HypeCore stage の変化（poc.json の最新月）

状態管理:
  docs/value-monitor/tanuki_valuation/data/.watcher_state.json
  に「前回通知時の状態」を保存し、重複通知を防ぐ。

計算方法の変更（[[LAYER3-RETENTION-PERIOD-1]]、2026-10-14追加）:
  latest.json（HypeCoreのstageは{TICKER}_poc.json）に計算方法の変更の印
  （"method_change"、common/method_change.py）がある実行では、その変化を
  「計算方法の変更による変化」として、相場の変化とは別の節で通知する。
  2026-11-02（[[METHOD-CHANGE-PUBLISH-TIMING-1]]）: 新しい形の件（config/method_change.json の scope つき）は、
  印のある銘柄の変化のうち、scopeの項目（fields）に当たるものだけを🛠の節に入れ、
  「計算方法の分（scopeの before→after、株価を固定した試算）」と「残り（相場等）」に分けて出す。
  scopeの項目に当たらない変化と、印の無い銘柄の変化は相場の節。scopeの無い件・古い形は今までどおり全部🛠

使用方法:
    python score_watcher.py
    python score_watcher.py NVDA PLTR   # 特定銘柄のみ
"""

import json
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path


REPO_ROOT   = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from common import method_change as _method_change  # noqa: E402  計算方法の変更のscope
DATA_DIR    = REPO_ROOT / "docs" / "value-monitor" / "tanuki_valuation" / "data"
HYPE_DIR    = REPO_ROOT / "docs" / "value-monitor" / "hypecore" / "data"
STATE_FILE  = DATA_DIR / ".watcher_state.json"

UPSIDE_THRESHOLD = 10.0   # 乖離率変化の通知閾値（pt）
FUNDA_THRESHOLD  = 10     # ファンダスコア変化の通知閾値（pt）

JST = timezone(timedelta(hours=9))


def get_tickers(targets: list[str]) -> list[str]:
    if targets:
        return [t.upper() for t in targets]
    path = DATA_DIR / "tickers.json"
    if not path.exists():
        return []
    return json.loads(path.read_text(encoding="utf-8")).get("tickers", [])


def load_state() -> dict:
    if not STATE_FILE.exists():
        return {}
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def load_latest(ticker: str) -> dict:
    path = DATA_DIR / ticker / "latest.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def load_hype_method_change(ticker: str) -> str | None:
    """HypeCoreの{TICKER}_poc.jsonの計算方法の変更の印（無ければNone）"""
    path = HYPE_DIR / f"{ticker}_poc.json"
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8")).get("method_change")
    except Exception:
        return None


def load_hype_stage(ticker: str) -> tuple[int | None, str]:
    """最新月の (stage, stage_label) を返す"""
    path = HYPE_DIR / f"{ticker}_poc.json"
    if not path.exists():
        return None, ""
    monthly = json.loads(path.read_text(encoding="utf-8")).get("monthly", [])
    if not monthly:
        return None, ""
    last = monthly[-1]
    return last.get("stage"), last.get("stage_label", "")


def _swing_note(swing: dict, seen: dict) -> str:
    """latest.json の fcf_swing のうち、まだ通知していない分を1行にする"""
    parts = []
    b, c = swing.get("base"), swing.get("cagr_max")
    if b and b != seen.get("base"):
        parts.append(f"FCFの基準 {b['before'] / 1e9:.2f}B → {b['after'] / 1e9:.2f}B（{b['method_before']} → {b['method_after']}）")
    if c and c != seen.get("cagr_max"):
        x = lambda v: "—" if v is None else f"{v:.0%}"
        parts.append(f"成長の上限 CAGR_max {x(c['before'])} → {x(c['after'])}（段 {c['stage_before']} → {c['stage_after']}）")
    return "、".join(parts)


def detect_changes(ticker: str, prev_state: dict) -> tuple[list[dict], dict]:
    """
    前回通知状態との差分を検知する。
    戻り値: (変化リスト, 今回の状態dict)
    """
    latest = load_latest(ticker)
    if not latest:
        return [], prev_state

    cur_score  = latest.get("tanuki_score")
    # 株価欠損による判定不能（UNDETERMINED、2026-09-26）は観測なしとして扱い、
    # 通知せず前回状態も更新しない（翌日の「UNDETERMINED→BUY」等の誤通知を防ぐ）。
    # 理論株価が0以下の判定不能（undetermined_reason == iv_nonpositive）は、銘柄の評価の変化なので通常どおり通知する
    if cur_score == "UNDETERMINED" and latest.get("undetermined_reason") != "iv_nonpositive":
        return [], prev_state
    cur_funda  = latest.get("funda_score")
    cur_upside = latest.get("upside_percent")
    cur_stage, cur_label = load_hype_stage(ticker)

    new_state = {
        "tanuki_score": cur_score,
        "funda_score":  cur_funda,
        "upside_percent": cur_upside,
        "hype_stage":   cur_stage,
        "hype_label":   cur_label,
        "fcf_swing":    latest.get("fcf_swing"),
        "checked_at":   datetime.now(JST).strftime("%Y-%m-%d"),
    }

    # 前回通知状態がなければ現状を初期値として記録（初回は通知しない）
    if not prev_state:
        return [], new_state

    changes = []

    # ── 1. tanuki_score 変化 ──
    prev_score = prev_state.get("tanuki_score")
    if cur_score and prev_score and cur_score != prev_score:
        changes.append({
            "type":    "score",
            "label":   "判定変化",
            "detail":  f"{prev_score} → **{cur_score}**",
            "comment": latest.get("score_comment", ""),
        })

    # ── 2. upside_percent 変化 ──
    prev_upside = prev_state.get("upside_percent")
    if cur_upside is not None and prev_upside is not None:
        delta = cur_upside - prev_upside
        if abs(delta) >= UPSIDE_THRESHOLD:
            arrow = "▲" if delta > 0 else "▼"
            changes.append({
                "type":   "upside",
                "label":  "乖離率 大幅変化",
                "detail": f"{prev_upside:+.1f}% → {cur_upside:+.1f}% ({arrow}{abs(delta):.1f}pt)",
            })

    # ── 3. funda_score 変化 ──
    prev_funda = prev_state.get("funda_score")
    if cur_funda is not None and prev_funda is not None:
        delta = cur_funda - prev_funda
        if abs(delta) >= FUNDA_THRESHOLD:
            arrow = "▲" if delta > 0 else "▼"
            changes.append({
                "type":   "funda",
                "label":  "ファンダスコア変化",
                "detail": f"{prev_funda} → {cur_funda} ({arrow}{abs(delta)}pt)",
            })

    # ── 4. HypeCore stage 変化 ──
    prev_stage = prev_state.get("hype_stage")
    prev_label = prev_state.get("hype_label", "")
    if cur_stage is not None and prev_stage is not None and cur_stage != prev_stage:
        changes.append({
            "type":   "hype",
            "label":  "HypeCoreフェーズ転換",
            "detail": f"Phase{prev_stage}({prev_label}) → **Phase{cur_stage}({cur_label})**",
        })

    # 計算方法の変更の印（latest.json・poc.json）を各変化に付ける。
    # scopeつきの件は、変化の項目がscopeの項目に当たるときだけ付け、計算方法の分と残りを添える
    prev_vals = {"score": prev_score, "upside": prev_upside, "funda": prev_funda, "hype": prev_stage}
    cur_vals = {"score": cur_score, "upside": cur_upside, "funda": cur_funda, "hype": cur_stage}
    mc_latest = latest.get("method_change")
    mc_hype = load_hype_method_change(ticker)
    for c in changes:
        mc = mc_hype if c["type"] == "hype" else mc_latest
        if mc:
            _attach_method_change(c, ticker, mc, prev_vals[c["type"]], cur_vals[c["type"]], latest)

    # FCF の基準・成長の上限の大きな動き（参考。判定は fcf_swing.py。新しい印のときだけ1回通知する）
    swing = latest.get("fcf_swing")
    if swing and swing != prev_state.get("fcf_swing"):
        note = _swing_note(swing, prev_state.get("fcf_swing") or {})
        if note:
            changes.append({"type": "swing", "label": "大きな動き（参考）", "detail": note})

    return changes, new_state


# 変化の種類 → scopeの項目（latest.jsonのキー、HypeCoreは "hype.stage"）。upsideは理論株価の変化でも動く
_TYPE_FIELDS = {
    "score": ("tanuki_score",),
    "upside": ("upside_percent", "intrinsic_value_per_share"),
    "funda": ("funda_score",),
    "hype": ("hype.stage",),
}


def _fmt(v) -> str:
    if isinstance(v, float):
        return f"{v:,.2f}"
    return "—" if v is None else str(v)


# 価格に依らない項目（理論株価・ファンダ・判定の入力）。この項目の「残り」は相場ではなく、試算と公開の値の違い
# （試算は SEC・Grok・Alpha Vantage を呼ばず、EPS等の入力が公開と違うことがある。FCF-DEFINITION-SINGLE-SOURCE-1-3 の SOUN は
# 60→35 の全部が計算方法の分だったのに「60→50／残り −15」と出た。[[METHOD-CHANGE-NOTICE-ACCURACY-1]]、2026-11-27）
_PRICE_FREE = {"funda"}


def _iv_gap_note(scope: dict, latest: dict | None) -> str:
    """試算の理論株価（scopeのafter）と公開の理論株価が0.5%超違うとき、その文。upside の「残り」に株価の変化と試算の違いが混ざるため"""
    if not latest or "intrinsic_value_per_share" not in scope["fields"]:
        return ""
    est, pub = scope["after"].get("intrinsic_value_per_share"), latest.get("intrinsic_value_per_share")
    try:
        if est is None or pub is None or abs(est - pub) / max(abs(pub), 1e-9) <= 0.005:
            return ""
    except TypeError:
        return ""
    return f"／※試算の理論株価 {_fmt(est)} と公開の {_fmt(pub)} が違う（試算の入力の違い。残りの一部は相場ではない）"


def _method_part(ctype: str, scope: dict, prev, cur, latest: dict | None = None) -> str:
    """scopeの before→after（計算方法の分）と、実際の変化との差（残り）の文"""
    fields = [f for f in _TYPE_FIELDS[ctype] if f in scope["fields"]]
    b, a = scope["before"], scope["after"]
    parts = [f"{f} {_fmt(b.get(f))} → {_fmt(a.get(f))}" for f in fields]
    text = "計算方法の分（株価を固定した試算）: " + "・".join(parts)
    f0 = fields[0]
    if ctype in ("upside", "funda") and f0 != "intrinsic_value_per_share":
        try:
            method = a.get(f0) - b.get(f0)
            rest = (cur - prev) - method
            if ctype in _PRICE_FREE:
                # ファンダは株価に依らない: 残りは相場ではなく、試算と公開の値の違い
                text += ("／残り: なし" if abs(rest) < 1e-9 else
                         f"／残り（試算と公開の違い）: {rest:+.1f}pt（ファンダは株価に依らないので相場の変化ではない。試算の入力が公開と違う）")
            else:
                text += f"／残り（相場等）: {rest:+.1f}" + ("pt" if ctype == "upside" else "")
                text += _iv_gap_note(scope, latest)
        except TypeError:
            text += "／残り（相場等）: —"
    elif ctype in ("score", "hype"):
        if (b.get(f0), a.get(f0)) == (prev, cur):
            text += "／残り（相場等）: なし"
        else:
            text += f"／残り（相場等）: {_fmt(a.get(f0))} → {_fmt(cur)}"
    else:
        text += "／残り（相場等）: 理論株価以外（株価等）"
    return text


def _attach_method_change(c: dict, ticker: str, mc: str, prev, cur, latest: dict | None = None) -> None:
    covered: list[str] = []
    notes: list[str] = []
    for cid in [i for i in mc.split(",") if i]:
        scope = _method_change.scope_for(cid, ticker)
        if scope == _method_change.ALL:
            covered.append(cid)
        elif scope and any(f in scope["fields"] for f in _TYPE_FIELDS[c["type"]]):
            covered.append(cid)
            notes.append(f"{cid} {_method_part(c['type'], scope, prev, cur, latest if c['type'] != 'hype' else None)}")
    if covered:
        c["method_change"] = ",".join(covered)
        if notes:
            c["method_note"] = "／".join(notes)


def build_discord_message(ticker_changes: dict[str, list[dict]]) -> str:
    if not ticker_changes:
        return ""

    total = sum(len(v) for v in ticker_changes.values())
    now   = datetime.now(JST).strftime("%Y-%m-%d %H:%M")
    lines = [
        f"📊 **TANUKI SCORE 変化検知** `{now}` — {len(ticker_changes)}銘柄 / {total}件",
        "",
    ]

    priority = {"score": 0, "hype": 1, "upside": 2, "funda": 3}

    def _section(selected: dict[str, list[dict]]) -> None:
        for ticker, changes in sorted(selected.items()):
            sorted_changes = sorted(changes, key=lambda c: priority.get(c["type"], 9))
            lines.append(f"**{ticker}**")
            for c in sorted_changes:
                comment = f"　*{c['comment']}*" if c.get("comment") else ""
                lines.append(f"　{c['label']}: {c['detail']}{comment}")
                if c.get("method_note"):
                    lines.append(f"　　{c['method_note']}")
            lines.append("")

    market = {t: [c for c in cs if not c.get("method_change")] for t, cs in ticker_changes.items()}
    market = {t: cs for t, cs in market.items() if cs}
    method = {t: [c for c in cs if c.get("method_change")] for t, cs in ticker_changes.items()}
    method = {t: cs for t, cs in method.items() if cs}
    if not method:
        _section(market)
    else:
        if market:
            lines.append("📈 **相場の変化**")
            lines.append("")
            _section(market)
        ids = sorted({i for cs in method.values() for c in cs for i in c["method_change"].split(",")})
        lines.append(f"🛠 **計算方法の変更による変化**（{', '.join(ids)}）— 相場の変化ではありません")
        lines.append("")
        _section(method)

    lines.append("*長期投資仮説の検証に影響する変化のみ通知しています*")
    return "\n".join(lines)


def post_discord(message: str) -> bool:
    """Discord に送る。実体は common/notify.py（GitHub Actions の中か --notify のときだけ送る。2026-11-29）"""
    from common.notify import post_discord as _post
    return _post(message)


def main():
    from common.notify import consume_notify_flag
    consume_notify_flag()      # --notify（手元の実行でも Discord に送る）
    targets = sys.argv[1:]
    tickers = get_tickers(targets)
    if not tickers:
        print("監視対象銘柄が見つかりません")
        sys.exit(1)

    print(f"=== TANUKI SCORE 変化検知 ({len(tickers)}銘柄) ===")

    state = load_state()
    new_state = {}
    ticker_changes: dict[str, list[dict]] = {}

    for ticker in tickers:
        prev = state.get(ticker, {})
        changes, cur_state = detect_changes(ticker, prev)
        new_state[ticker] = cur_state
        if changes:
            ticker_changes[ticker] = changes
            for c in changes:
                print(f"  {ticker}: [{c['type']}] {c['label']} — {c['detail']}")

    # 変化があった銘柄の state のみ更新（変化なし銘柄も new_state に含めて上書き）
    state.update(new_state)
    save_state(state)

    if not ticker_changes:
        print("変化なし")
        return

    print(f"\n変化あり: {len(ticker_changes)}銘柄")
    message = build_discord_message(ticker_changes)
    if post_discord(message):
        print("Discord通知: 送信完了")
    elif not os.environ.get("DISCORD_WEB_HOOK", ""):
        print("Discord通知: スキップ（DISCORD_WEB_HOOK未設定）")
    else:
        print("Discord通知: ❌ 送信失敗（HTTPステータスはstderr参照）")

    # GitHub Actions サマリー
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write("\n## TANUKI SCORE 変化検知\n\n")
            for ticker, changes in ticker_changes.items():
                f.write(f"**{ticker}**\n")
                for c in changes:
                    f.write(f"- {c['label']}: {c['detail']}\n")
                f.write("\n")


if __name__ == "__main__":
    main()
