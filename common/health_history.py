"""System Health の問題ごとの継続日数の記録と、通知の昇格（2026-11-29、11-23〜29 の6日間気づけなかった事故への対応）。

背景: System Health は毎回 Discord に1行を送っていたが、⚠️ の3件が毎日ほぼ同じ文面で続き、新しい問題か続いている問題かが
区別できず、GitHub 上も「⚠️ が1つでもあれば失敗」で毎日 failure が日常になり、6日間誰も直さなかった。

方式:
  - 問題ごと（項目の文字、[P] は検知した件ごと）に、最初に出た日と連続の日数を `common/_health_history.json` に残す
    （System_Health.yml が `--write-history` で毎日書いて commit する。手元の実行は読むだけで書かない）
  - 通知に「⚠️ 3件（うち 🆕 1件、最長6日連続）」の形で出す。前の記録に無い問題が 🆕
  - 確認済みの台帳に入っていない ⚠️ が ESCALATE_DAYS 日（3日）続いたら 🔴 に上げる（誰も直していない問題の昇格）
  - 台帳に入れた ⚠️ は数えない（昇格もしない。⚪ で「確認済み」と出す。元から🔴の問題は台帳があっても🔴）。台帳は
      [P] ExternalChange … 既存の config/external_change_acknowledged.json（kind・ticker・match の対象ごと。台帳に入った件は
                          そもそも問題に出ない）
      それ以外の項目 … config/system_health_acknowledged.json。key は「項目」（M＝その項目のすべての対象）か
                          「項目:対象」（M:CEG＝その銘柄だけ。同じ項目の別の銘柄は止まらない）。review_by を過ぎたら効かない
  - 問題の単位: 結果に targets（{対象: 重大度}）がある項目（今は [M] の銘柄）は「項目:対象」を1件ずつ、無い項目は項目の文字
  - 終了コードは 🔴 があるときだけ 1（⚠️ だけなら 0）。GitHub の失敗は本当に直す物があるときだけ鳴る
"""
from __future__ import annotations

import json
import os
from datetime import date
from typing import Any, Dict, Iterable, List, Optional

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HISTORY_PATH = os.path.join(_REPO, "common", "_health_history.json")
ACK_PATH = os.path.join(_REPO, "config", "system_health_acknowledged.json")
WARN_LEDGER_PATH = os.path.join(_REPO, "config", "warn_acknowledged.json")   # [M] の SEC_LAG（WARN-60 の ticker＋accn）。ここに登録すれば M:{ticker} も確認済みになる（台帳の二重の整理、2026-12-07）
ESCALATE_DAYS = 3        # 台帳に無い ⚠️ がこの日数続いたら 🔴
KEEP_DAYS = 45           # 記録に残す日数


def load_history(path: Optional[str] = None) -> Dict[str, Any]:
    """記録 {"days": [{"date", "keys": {問題のキー: 重大度}}], "problems": {...}}。無い・読めなければ空"""
    try:
        with open(path or HISTORY_PATH, encoding="utf-8") as f:
            doc = json.load(f)
        if isinstance(doc, dict) and isinstance(doc.get("days"), list):
            return doc
    except (OSError, ValueError):
        pass
    return {"days": [], "problems": {}}


def load_ack(today: str, path: Optional[str] = None, warn_path: Optional[str] = None) -> Dict[str, dict]:
    """確認済みの台帳（項目の文字 → 台帳の行）。review_by を過ぎた行は効かない"""
    try:
        with open(path or ACK_PATH, encoding="utf-8") as f:
            rows = json.load(f).get("acknowledged") or []
    except (OSError, ValueError):
        return {}
    out = {}
    # [M] の確認済み（SEC_LAG）は WARN-60 の台帳（config/warn_acknowledged.json、rcc の CHECK-60 と freshness.acknowledged_accns も読む）が
    # 正。ここでは同じ登録を M:{ticker} として読む（同じ「確認済み」を2か所に別の形で登録しない）。review_by は書いてあれば効く。
    # この台帳に入れた accn は [M] の CRITICAL の判定からも外れる（freshness.acknowledged_accns）。この台帳の行が優先ではない
    # （system_health_acknowledged.json に同じ key があればそちら）
    try:
        with open(warn_path or WARN_LEDGER_PATH, encoding="utf-8") as f:
            warn_rows = json.load(f).get("acknowledged") or []
    except (OSError, ValueError):
        warn_rows = []
    for r in warn_rows:
        if r.get("check") != "WARN-60" or not r.get("ticker"):
            continue
        if r.get("review_by") and r["review_by"] < today:
            continue
        out.setdefault(f"M:{r['ticker']}", {"key": f"M:{r['ticker']}", "review_by": r.get("review_by"),
                                           "comment": r.get("comment", ""), "source": "warn_acknowledged.json"})
    for r in rows:
        if not r.get("key"):
            continue
        if r.get("review_by") and r["review_by"] < today:
            continue
        out[r["key"]] = r
    return out


def problem_keys(results: Dict[str, dict], p: Optional[dict] = None) -> Dict[str, dict]:
    """今回の問題の一覧 {キー: {"item", "severity", "text"}}。項目（A〜R）の重大度が0より大きいものを1件ずつ。
    [P] は台帳に無い新しい件を1件ずつ（kind・ticker・match）と、FOMC のキャッシュが古い場合を別の問題にする。
    結果に targets（{対象: 重大度}）がある項目（[M] の銘柄）は「項目:対象」（M:CEG）を1件ずつ。対象ごとに台帳・継続日数が付く"""
    out: Dict[str, dict] = {}
    for letter, r in results.items():
        sev = r.get("severity", 0)
        if sev <= 0:
            continue
        if letter == "P" and p:
            new = list(p.get("new") or [])
            for x in new:
                out[f"P:{x.get('kind')}:{x.get('ticker')}:{x.get('match')}"] = {
                    "item": "P", "severity": sev, "text": f"{x.get('kind')} {x.get('ticker')} {x.get('match')}"}
            if "FOMC" in (p.get("detail") or ""):
                out["P:fomc_cache"] = {"item": "P", "severity": sev, "text": "FOMCのキャッシュが古い"}
            if any(k.startswith("P:") for k in out):
                continue
        targets = r.get("targets")
        if targets:
            for tg, tsev in sorted(targets.items()):
                out[f"{letter}:{tg}"] = {"item": letter, "severity": min(sev, tsev) if tsev else sev,
                                         "text": f"{tg} {str(r.get('short', ''))[:120]}"}
            continue
        out[letter] = {"item": letter, "severity": sev, "text": str(r.get("short", ""))[:140]}
    return out


def _days_between(a: str, b: str) -> int:
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def track(history: Dict[str, Any], today: str, problems: Dict[str, dict], ack: Dict[str, dict]) -> Dict[str, dict]:
    """問題ごとに最初に出た日・連続の日数・🆕・昇格を決める。history は today より前の日だけを見る（同じ日の再実行でも同じ結果）。
    戻り値 {キー: {item, text, severity〈昇格後〉, raw_severity, first_seen, streak_days, new, escalated, acknowledged}}"""
    prev = sorted((d for d in history.get("days", []) if d.get("date") and d["date"] < today), key=lambda d: d["date"])
    latest = prev[-1] if prev else None
    out: Dict[str, dict] = {}
    for key, pr in problems.items():
        present_prev = latest is not None and key in latest.get("keys", {})
        first = today
        if present_prev:
            for d in reversed(prev):
                if key in d.get("keys", {}):
                    first = d["date"]
                else:
                    break
        streak = _days_between(first, today) + 1
        # 台帳に入れる単位: 「項目:対象」（M:CEG。その銘柄だけ）か、項目の文字（M。その項目のすべての対象）。
        # 台帳が止めるのは ⚠️ だけ（元から🔴の問題は台帳があっても🔴のまま）
        acked = (key in ack or pr["item"] in ack) and pr["severity"] < 2
        sev = pr["severity"]
        escalated = False
        if acked:
            sev = 0
        elif sev == 1 and streak >= ESCALATE_DAYS:
            sev, escalated = 2, True
        out[key] = {"item": pr["item"], "text": pr["text"], "severity": sev, "raw_severity": pr["severity"],
                    "first_seen": first, "streak_days": streak, "new": not present_prev, "escalated": escalated,
                    "acknowledged": acked}
    return out


def apply_to_results(results: Dict[str, dict], tracked: Dict[str, dict]) -> None:
    """項目の重大度・絵文字・短い説明を、記録に合わせて直す（昇格・確認済み・🆕・継続日数）。results を書き換える"""
    by_item: Dict[str, List[dict]] = {}
    for t in tracked.values():
        by_item.setdefault(t["item"], []).append(t)
    for letter, ts in by_item.items():
        r = results.get(letter)
        if r is None:
            continue
        counted = [t for t in ts if not t["acknowledged"]]
        if not counted:                       # 全部が確認済み: 数えない（⚪）
            r["severity"] = 0
            r["icon"] = "⚪"
            r["short"] = f"{r.get('short', '')}（確認済み）"
            continue
        sev = max(t["severity"] for t in counted)
        r["severity"] = sev
        note = []
        if any(t["new"] for t in counted):
            note.append("🆕")
        longest = max(t["streak_days"] for t in counted)
        if longest >= 2:
            note.append(f"{longest}日連続")
        if any(t["escalated"] for t in counted):
            r["icon"] = "🔴"
            note.append(f"{ESCALATE_DAYS}日以上続くため🔴に昇格")
        if note:
            r["short"] = f"{r.get('short', '')}（{'・'.join(note)}）"


def counted(tracked: Dict[str, dict]) -> List[dict]:
    """数える問題（確認済みを除く）"""
    return [t for t in tracked.values() if not t["acknowledged"] and t["severity"] > 0]


def summary_text(tracked: Dict[str, dict]) -> str:
    """通知の見出し「⚠️ 3件（うち 🆕 1件、最長6日連続）」。問題が無ければ空。🔴 があれば「🔴 1件・⚠️ 2件（…）」"""
    cs = counted(tracked)
    if not cs:
        return ""
    red = sum(1 for t in cs if t["severity"] >= 2)
    warn = len(cs) - red
    head = "・".join(x for x in ([f"🔴 {red}件"] if red else []) + ([f"⚠️ {warn}件"] if warn else []))
    return f"{head}（うち 🆕 {sum(1 for t in cs if t['new'])}件、最長{max(t['streak_days'] for t in cs)}日連続）"


def save_history(history: Dict[str, Any], today: str, problems: Dict[str, dict], tracked: Dict[str, dict],
                 overall: int, path: Optional[str] = None) -> Dict[str, Any]:
    """今日の分を記録に書く（同じ日は置き換える）。KEEP_DAYS より古い日は捨てる。書いた内容を返す"""
    days = [d for d in history.get("days", []) if d.get("date") != today]
    days.append({"date": today, "overall": overall, "keys": {k: v["severity"] for k, v in problems.items()}})
    days = sorted(days, key=lambda d: d["date"])[-KEEP_DAYS:]
    doc = {
        "_comment": "System Health の問題ごとの継続日数（common/health_history.py）。System_Health.yml が毎日書く。"
                    "days＝日ごとの問題のキーと重大度、problems＝最新の日の問題ごとの最初に出た日・連続の日数・🆕・昇格。"
                    "朝の確認では、🔴・🆕・3日以上続く ⚠️ を読んで報告する（CLAUDE_CODE_START.md「毎朝の確認」）",
        "last_run": today,
        "overall": overall,
        "problems": {k: {x: v[x] for x in ("item", "text", "severity", "first_seen", "streak_days", "new", "escalated", "acknowledged")}
                     for k, v in tracked.items()},
        "days": days,
    }
    from common.json_io import atomic_write_json
    atomic_write_json(path or HISTORY_PATH, doc)
    return doc
