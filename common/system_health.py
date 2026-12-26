"""
common/system_health.py
全システム健全性チェック + 毎朝Discord通知

使用方法:
    python common/system_health.py         # 全チェック実行
    python common/system_health.py --quiet # Discord通知のみ（コンソール省略）

終了コード:
    0 = HEALTHY（問題なし）
    1 = WARNING（軽微な問題あり）
    2 = CRITICAL（重大問題あり）
"""

import argparse
import glob
import json
import math
import os
import re
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Optional

# repo root を sys.path に追加（common/ から見て1段上）
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from common.sec_data.audit import (
    audit_beta_drift,
    get_registered_tickers,
    post_discord,
    run_audit,
)
from common.sec_data import tickers as _tickers_mod
# 取得の失敗の重大度の表（[L]・[M]のFETCH_FAILED・[O]の欠け。[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）
from common import fetch_failure as _ff
from common.iv_withheld import withheld_reason
# [[QUALITY-GATES-EPIC-1]]ゲート4（旧TICKER-AUDIT-1想定機能⑤）: P4-CIKOrphan
# チェック・monitor_tickers.yaml読み込みロジックを再利用する（2026-09-05）。
# 独立に再実装せず、既存の唯一の実装を再利用することでロジックの重複・
# 乖離を防ぐ。
from common.sec_data.registration_validator import (
    Issues as _RegIssues,
    check_p4_orphan_configs as _check_p4_orphan_configs,
    _load_monitor_tickers,
)

_TANUKI_DATA = os.path.join(_REPO_ROOT, "docs", "value-monitor", "tanuki_valuation", "data")
_DOCS_ROOT   = os.path.join(_REPO_ROOT, "docs")
_SS_RESULTS  = os.path.join(_DOCS_ROOT, "value-monitor", "stonks-silo", "data", "results.json")
_WORKFLOWS_DIR = os.path.join(_REPO_ROOT, ".github", "workflows")
_PORTFOLIO_JSON = os.path.join(_DOCS_ROOT, "portfolio", "data", "portfolio.json")
_MACRO_DATA_VIOLATIONS_LOG = os.path.join(_REPO_ROOT, "common", "macro_data", "macro_data_violations_log.json")
_MACRO_DATA_SERIES_META = os.path.join(_REPO_ROOT, "common", "macro_data", "series_meta.json")

_STALE_DAYS  = 7   # この日数以上古いデータを「stale」と判定
_GH_API_BASE = "https://api.github.com"

# ── check_k_ticker_audit()用の定数 ────────────────────────────────────
# ①: status=candidateのまま放置とみなす閾値（日）。旧TICKER-AUDIT-1原案の
# 「status=test」は現行cik_lookup.csvに存在せず、candidateが唯一の
# test相当の値（tickers.py _INVALID_STATUSESのコメント参照）。2026-09-05確認
_STALE_CANDIDATE_DAYS = 30
# ②: 検証由来のregistration_source値。旧TICKER-AUDIT-1原案の
# 「moomoo_screening」は現行データに存在しない列挙値のため、実際に
# 使われている値（technical_screening）に合わせた。2026-09-05確認
_SCREENING_REGISTRATION_SOURCES = {"technical_screening"}


# ── git log でファイルの最終コミット日時を取得 ──────────────────────
def _git_last_commit_date(rel_path: str) -> Optional[date]:
    try:
        result = subprocess.run(
            ["git", "log", "-1", "--format=%ci", "--", rel_path],
            capture_output=True, text=True, cwd=_REPO_ROOT, timeout=10,
        )
        line = result.stdout.strip()
        if not line:
            return None
        return datetime.fromisoformat(line[:19]).date()
    except Exception:
        return None


# ── A. SEC データ健全性 ──────────────────────────────────────────────
def check_a_sec(tickers: list[str]) -> tuple[str, bool, str]:
    critical, warning = run_audit(tickers)
    n_crit   = len(critical)
    n_warn   = len(warning)
    ok       = n_crit == 0
    icon     = "✅" if ok else "⚠️ " if n_warn and not n_crit else "🔴"
    detail   = f"警告{n_warn}件 / 重大{n_crit}件"
    label    = f"{icon} {detail}"
    return label, ok, detail


# ── B. score_history.json 整合性 ─────────────────────────────────────
def check_b_score_history(tickers: list[str]) -> tuple[str, bool, str]:
    missing, stale = [], []
    today = date.today()
    for t in tickers:
        sh_path = os.path.join(_TANUKI_DATA, t, "score_history.json")
        if not os.path.exists(sh_path):
            missing.append(t)
            continue
        try:
            entries = json.load(open(sh_path, encoding="utf-8"))
        except Exception:
            missing.append(t)
            continue
        if not entries:
            stale.append(t)
            continue
        latest = max(e.get("date", "2000-01-01") for e in entries)
        if (today - date.fromisoformat(latest)).days > _STALE_DAYS:
            stale.append(t)

    total  = len(tickers)
    n_miss = len(missing)
    n_stale= len(stale)
    ok     = n_miss == 0 and n_stale == 0
    icon   = "✅" if ok else "⚠️ "
    detail = f"{total - n_miss}/{total}件存在 / 古いデータ{n_stale}件"
    if missing:
        detail += f" (未作成: {', '.join(missing[:5])}{'…' if len(missing) > 5 else ''})"
    return f"{icon} {detail}", ok, detail


# ── C. latest.json 必須フィールド欠損 ───────────────────────────────
def check_c_latest(tickers: list[str]) -> tuple[str, bool, str]:
    broken = []
    for t in tickers:
        lp = os.path.join(_TANUKI_DATA, t, "latest.json")
        if not os.path.exists(lp):
            broken.append(t)
            continue
        try:
            d = json.load(open(lp, encoding="utf-8"))
        except Exception:
            broken.append(t)
            continue
        price = (d.get("components") or {}).get("current_price")
        # 意図して理論株価を出していない銘柄（basis_recast_pending の印あり: HON・APP）は、上昇余地が None でも欠損に数えない。
        # 判定・株価が無い、印なしで上昇余地が無い、は今までどおり欠損
        upside_missing = d.get("upside_percent") is None and not withheld_reason(d)
        if (d.get("tanuki_score") is None
                or upside_missing
                or price is None):
            broken.append(t)

    n   = len(broken)
    ok  = n == 0
    icon = "✅" if ok else "⚠️ "
    detail = f"欠損{n}件" + (f"（{', '.join(broken[:5])}{'…' if n > 5 else ''}）" if broken else "")
    return f"{icon} {detail}", ok, detail


# ── D. ワークフロー出力データの鮮度チェック ─────────────────────────
def check_d_actions() -> tuple[str, bool, str]:
    # ワークフロー別にチェックするデータ出力ファイル（repo_root基準の相対パス）
    checks = [
        ("MarketPulse", "docs/market-monitor/market-pulse/data/market_data.json"),
        ("TANUKI",      "docs/value-monitor/tanuki_valuation/data/tickers.json"),
        ("StonksSilo",  "docs/value-monitor/stonks-silo/data/results.json"),
        ("MacroPulse",  "docs/market-monitor/macro-pulse/data/05_fed_context.csv"),
    ]
    stale = []
    today = date.today()
    for name, rel_path in checks:
        last = _git_last_commit_date(rel_path)
        if last is None:
            continue
        if (today - last).days > _STALE_DAYS:
            stale.append(f"{name}({(today - last).days}日)")

    ok     = len(stale) == 0
    icon   = "✅" if ok else "⚠️ "
    detail = "全ワークフロー正常" if ok else f"7日超 {len(stale)}件: {', '.join(stale)}"
    return f"{icon} {detail}", ok, detail


# ── E. Stonks Silo 健全性 ────────────────────────────────────────────
def check_e_silo() -> tuple[str, bool, str]:
    if not os.path.exists(_SS_RESULTS):
        return "⚠️  results.json未作成", False, "results.json未作成"
    try:
        data = json.load(open(_SS_RESULTS, encoding="utf-8"))
    except Exception as e:
        return f"🔴 読み込みエラー: {e}", False, str(e)

    ss_date  = (data.get("generated_at") or "")[:10]
    tickers  = data.get("tickers") or {}
    null_ue  = sum(
        1 for td in tickers.values()
        if (td.get("deficit_quality") or {}).get("unit_economics_score") is None
    )
    ok      = True
    icon    = "✅"
    detail  = f"更新{ss_date or '不明'} / UEスコアnull {null_ue}件"
    return f"{icon} {detail}", ok, detail


_HYPE_STALE_DAYS = 14  # HypeCore 鮮度閾値（日）
_EPS_STALE_DAYS  = 14  # EPS ANALYZER 鮮度閾値（日）
_TAIL_CTRL       = os.path.join(_REPO_ROOT, "docs", "portfolio", "tail", "data", "ctrl")
_TAIL_POSITIONS  = os.path.join(_REPO_ROOT, "docs", "portfolio", "tail", "data", "positions")
_HYPE_DATA       = os.path.join(_REPO_ROOT, "docs", "value-monitor", "hypecore", "data")
_EPS_SUMMARY     = os.path.join(_REPO_ROOT, "docs", "value-monitor", "adjusted_eps_analyzer", "data", "summary.json")
_BETA_CONFIG     = os.path.join(_REPO_ROOT, "config", "beta_config.json")
_SEGMENT_CONFIG  = os.path.join(_REPO_ROOT, "config", "segment_config.json")
_MATURITY_CONFIG = os.path.join(_REPO_ROOT, "config", "maturity_config.json")


# ── F. TANUKI TAIL ctrl データ存在確認 ──────────────────────────────
def check_f_tail() -> tuple[str, bool, str]:
    if not os.path.exists(_TAIL_POSITIONS):
        return "⚠️  positions ディレクトリ未作成", False, "positions dir missing"

    thesis_tickers = [
        f.replace("_thesis.json", "")
        for f in os.listdir(_TAIL_POSITIONS)
        if f.endswith("_thesis.json")
    ]

    missing_ctrl = [
        t for t in thesis_tickers
        if not os.path.exists(os.path.join(_TAIL_CTRL, t, "latest.json"))
    ]

    total  = len(thesis_tickers)
    n_miss = len(missing_ctrl)
    rss_failed = _rss_fetch_failed()
    ok     = n_miss == 0 and not rss_failed
    icon   = "✅" if ok else "⚠️ "
    detail = f"{total - n_miss}/{total}件 ctrl/latest.json 存在"
    if missing_ctrl:
        detail += f" (不足: {', '.join(missing_ctrl)})"
    if rss_failed:
        detail = f"RSSの取得失敗 {len(rss_failed)}銘柄 ({', '.join(rss_failed)}) / " + detail
    return f"{icon} {detail}", ok, detail


def _rss_fetch_failed(path: Optional[str] = None) -> list:
    """TAIL の RSS Monitor の直近の全銘柄の実行で、取得に失敗した銘柄（edgar_rss_monitor.py が書く。記録が無ければ空）。"""
    path = path or os.path.join(os.path.dirname(_TAIL_POSITIONS), "rss_fetch_status.json")
    try:
        with open(path, encoding="utf-8") as f:
            return list(json.load(f).get("failed") or [])
    except (OSError, ValueError):
        return []


# ── G. HypeCore poc.json 健全性・鮮度 ────────────────────────────────
def check_g_hypecore() -> tuple[str, bool, str]:
    poc_files = glob.glob(os.path.join(_HYPE_DATA, "*_poc.json"))
    if not poc_files:
        return "⚠️  poc.jsonなし", False, "poc.json not found"

    inf_tickers: list[str] = []
    newest_date: date | None = None
    today = date.today()

    for f in poc_files:
        ticker = os.path.basename(f).replace("_poc.json", "")
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue

        gen_at = (d.get("generated_at") or "")[:10]
        if gen_at:
            try:
                gd = date.fromisoformat(gen_at)
                if newest_date is None or gd > newest_date:
                    newest_date = gd
            except ValueError:
                pass

        for entry in d.get("monthly", []):
            if ticker in inf_tickers:
                break
            for v in entry.values():
                if isinstance(v, float) and (math.isinf(v) or math.isnan(v)):
                    inf_tickers.append(ticker)
                    break

    stale_days = (today - newest_date).days if newest_date else None
    stale = stale_days is not None and stale_days > _HYPE_STALE_DAYS
    n_inf = len(inf_tickers)

    ok   = n_inf == 0 and not stale
    icon = "✅" if ok else "⚠️ "
    parts = [f"最終更新: {newest_date or '不明'}({stale_days if stale_days is not None else '?'}日経過)"]
    if n_inf:
        parts.append(f"Inf混入: {', '.join(inf_tickers[:3])}{'…' if n_inf > 3 else ''}")
    if stale:
        parts.append(f"{stale_days}日更新なし(閾値{_HYPE_STALE_DAYS}日)")
    detail = " / ".join(parts)
    return f"{icon} {detail}", ok, detail


# ── H. config 整合性チェック ──────────────────────────────────────────
def check_h_config() -> tuple[str, bool, str]:
    # all_tickersはsegment/maturity configの孤立エントリ検出のため意図的に
    # フラグ無視の全登録銘柄（監査目的）。tanuki_tickersはtickers.py経由に統一
    # （ZS-TICKERS-LEAK-1: 独自にCSVを読んでフラグ判定する重複実装を解消）。
    # all_tickers取得も[[TICKER-LOADING-UNIFICATION-1]]でtickers.py経由に
    # 統一（2026-09-05、旧csv.DictReader直接パースを置換。意味は完全に
    # 同一＝フラグ無視の全登録銘柄）。
    all_tickers    = set(_tickers_mod.get_all_tickers())
    tanuki_tickers = _tickers_mod.get_tanuki_tickers()

    beta_data      = json.load(open(_BETA_CONFIG, encoding="utf-8"))
    beta_overrides = set(beta_data.get("overrides", {}).keys())

    segment_data  = json.load(open(_SEGMENT_CONFIG, encoding="utf-8"))
    segment_ticks = [k for k in segment_data if not k.startswith("_")]

    maturity_data  = json.load(open(_MATURITY_CONFIG, encoding="utf-8"))
    maturity_ticks = [k for k in maturity_data if not k.startswith("_")]

    missing_beta  = [t for t in tanuki_tickers if t not in beta_overrides]
    orphaned_seg  = [t for t in segment_ticks if t not in all_tickers]
    orphaned_mat  = [t for t in maturity_ticks if t not in all_tickers]

    ok   = not missing_beta and not orphaned_seg and not orphaned_mat
    icon = "✅" if ok else "⚠️ "
    parts: list[str] = []
    if missing_beta:
        parts.append(f"beta未登録({len(missing_beta)}件): {', '.join(missing_beta[:3])}{'…' if len(missing_beta) > 3 else ''}")
    if orphaned_seg:
        parts.append(f"segment孤立: {', '.join(orphaned_seg)}")
    if orphaned_mat:
        parts.append(f"maturity孤立: {', '.join(orphaned_mat)}")
    detail = "整合OK" if ok else " / ".join(parts)
    return f"{icon} {detail}", ok, detail


# ── I. EPS ANALYZER summary.json 鮮度・カバレッジ・今回作り直されていない行 ────────────────────
# [[EPS-SILENT-TICKER-FAILURE-1]]（2026-10-11）: summary.jsonは前回の行にマージするため、失敗した銘柄の
# 古い行が残り、鮮度とカバレッジだけでは銘柄ごとの失敗が見えなかった。run_status（全銘柄の実行の記録、
# pipeline.pyのrun()が書く）があれば、eps=trueの銘柄のうちgenerated_atがrun_status.started_atより前の行
# （generated_atの無い行を含む）を「未更新」として⚠️にする。run_statusが無いsummary.json（実装前の形、
# 次の全銘柄の実行で付く）では、この判定をせず✅のまま詳細に「run_status無し」と出す（誤検知しない）。
# 重大度は他の項目と同じく`_item_severity()`（ラベルの⚠️→1）で決まる（[[SYSHEALTH-SEVERITY-MISMATCH-1]]）
def _parse_iso_utc(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _check_i(path: Optional[str] = None, eps_tickers: Optional[list] = None,
             today: Optional[date] = None) -> dict:
    path = path or _EPS_SUMMARY

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail}

    if not os.path.exists(path):
        return result("⚠️  summary.json未作成", False, "summary.json not found")

    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception as e:
        return result(f"🔴 読み込みエラー: {e}", False, str(e))

    last_updated = (data.get("last_updated") or "")[:10]
    tickers_list = data.get("tickers", [])
    today = today or date.today()

    stale_days: int | None = None
    stale = False
    if last_updated:
        try:
            upd_date = date.fromisoformat(last_updated)
            stale_days = (today - upd_date).days
            stale = stale_days > _EPS_STALE_DAYS
        except ValueError:
            pass

    # eps=true のティッカーが summary.json に含まれているかカバレッジ確認
    # （ZS-TICKERS-LEAK-1: tickers.py経由に統一）
    eps_tickers    = set(eps_tickers if eps_tickers is not None else _tickers_mod.get_eps_tickers())
    rows           = {e["ticker"]: e for e in tickers_list if isinstance(e, dict) and "ticker" in e}
    missing_eps    = sorted(eps_tickers - set(rows))

    # 今回の全銘柄の実行で作り直されていない行（失敗した銘柄の前回の行）
    run_status = data.get("run_status") if isinstance(data.get("run_status"), dict) else None
    started = _parse_iso_utc(run_status.get("started_at")) if run_status else None
    not_regenerated: list[str] = []
    if started is not None:
        for t in sorted(eps_tickers & set(rows)):
            gen = _parse_iso_utc(rows[t].get("generated_at"))
            if gen is None or gen < started:
                not_regenerated.append(t)

    ok   = not stale and not missing_eps and not not_regenerated
    icon = "✅" if ok else "⚠️ "
    parts = [f"更新{last_updated or '不明'}({stale_days if stale_days is not None else '?'}日経過)"]
    if stale:
        parts.append(f"{stale_days}日更新なし(閾値{_EPS_STALE_DAYS}日)")
    if missing_eps:
        parts.append(f"未収録({len(missing_eps)}件): {', '.join(missing_eps[:3])}{'…' if len(missing_eps) > 3 else ''}")
    if run_status is None or started is None:
        parts.append("run_status無し（作り直されていない行の判定は次の全銘柄の実行から）")
    elif not_regenerated:
        reasons = {f.get("ticker"): f.get("reason") for f in run_status.get("failed") or [] if isinstance(f, dict)}
        listed = [f"{t}({reasons[t]})" if reasons.get(t) else t for t in not_regenerated]
        parts.append(f"{run_status['started_at'][:10]}の実行で未更新{len(not_regenerated)}件: {', '.join(listed)}")
    else:
        parts.append(f"{run_status['started_at'][:10]}の実行で全{len(eps_tickers & set(rows))}銘柄を更新")
    detail = " / ".join(parts)
    return result(f"{icon} {detail}", ok, detail)


def check_i_eps() -> tuple[str, bool, str]:
    r = _check_i()
    return r["label"], r["ok"], r["detail"]


# ── J. ワークフローの実行状況チェック ────────────────────────────────
# [[DATA-FRESHNESS-MONITORING-FUTURE-IDEA-1]]対応（2026-08-30）。
# SEC_Data_Updateが2週連続でConsistency Check Gateに失敗し、約3週間
# データ更新が誰にも気づかれず滞留した実例を受けて追加。
#
# 2026-10-07 書き直し（[[SYSHEALTH-CRONRUNS-GUARD-CANCELLED-1]]・[[EXTERNAL-TRIGGER-DOWNSTREAM-UNCHECKED-1]]）:
# - 対象: scripts/gen_update_schedule.py::load_workflows()（UPDATE_SCHEDULE.mdの一覧と同じYAMLの読み方）で、
#   cronのあるワークフローと、workflow_runで起動する下流（Market Pulse・Stonks Silo・TANUKI VALUATION等）。
#   以前は正規表現で各ファイルの最初のcronだけを拾い、cronの無い下流は監視の対象外だった
# - 想定間隔: cronごとの閾値の最短。workflow_runの下流は起動元の閾値を継ぐ（両方あれば短い方）
# - 一覧の取り方: `created>=期間の始め`で取り、成否はここで見る。以前の`per_page=1&status=completed`は
#   GitHubの絞り込みの結果が古いことがあり（MACRO_PULSEで09-24の実行が返り、実際の最新は10-06）、
#   成功している日にも「未実行超過」を出していた
# - 判定（cancelled・skippedは数えない。Market Data Dailyのガードによる正常な取り消しを失敗にしない）:
#   🔴 失敗: 取り消し・スキップを除いた最新の実行が失敗で、その実行より前の12時間以内に成功が無い
#   ⚠️ 直前に成功あり: 同じく最新の実行が失敗だが、前の12時間以内に成功がある（取得済みの後の重複起動・保険の起動の失敗など）
#   🔴 成功なし: 想定間隔の期間に成功が1本も無い
#   ⚪ 初回待ち: 期間内の実行が0件で、現在が初回の予定時刻＋12時間（`_J_FIRST_RUN_GRACE_HOURS`）より前（新設のワークフロー。
#      [[SYSHEALTH-CRONRUNS-NEVER-RUN-1]]、2026-10-11）。初回の予定時刻＝GitHub Actions APIのワークフローの登録日時（created_at）の後に、
#      YAMLのcronが最初に発火する時刻（workflow_runの下流は起動元のcronで同じ計算）。12時間の猶予はGitHubの定時実行の遅れのため
#      （TANUKI_TAIL_SEC_Ctrlの初回は約4時間20分遅れた）で、幅は⚠️の「直前12時間以内に成功」と同じ。
#      猶予の終わりちょうど以降も0件なら、登録日時が取れないときと同じく成功なし
#   全体の重大度（終了コード）は各項目の判定の最大（✅・⚪→0、⚠️→1、🔴→2。[[SYSHEALTH-SEVERITY-MISMATCH-1]]、`_overall_severity()`）
#
# 頻度推定はcron式の day-of-month / day-of-week フィールドを見る簡易
# ヒューリスティックであり、厳密なcronパーサではない（本用途では
# 「毎日/週数回/毎週/毎月」の粗い分類で十分なため、新規ライブラリは
# 追加していない）。
def _parse_cron_threshold_days(cron_expr: str) -> tuple[str, int]:
    """cron式から (頻度ラベル, 許容日数（この日数を超えたら stale）) を推定する。"""
    fields = cron_expr.split()
    if len(fields) != 5:
        return "不明", 3
    _, _, dom, _, dow = fields
    if dom != "*":
        return "月次", 40
    if dow == "*":
        return "毎日", 3
    days: set[int] = set()
    for part in dow.split(","):
        part = part.strip()
        if "-" in part:
            a, b = part.split("-")
            days.update(range(int(a), int(b) + 1))
        elif part.isdigit():
            days.add(int(part))
    if len(days) >= 2:
        return "週数回", 4
    return "週次", 10


_SELF_WORKFLOW_FILE = "System_Health.yml"  # 実行環境調査で判明: 本ワークフローは
# check F/G等のWARNINGでもexit 1になり毎日のようにrun自体がfailure表示に
# なる設計（意図的な「REDで通知」挙動）のため、これを他ワークフローと
# 同列の「失敗」として監視対象に含めるとcheck Jが常時RED化し信号として
# 機能しなくなる。自己を監視対象から除外する（自身が完全に動かなく
# なった場合の検知はこの仕組みの原理的な限界として残る）。

_J_FAIL_CONCLUSIONS = {"failure", "timed_out", "startup_failure"}
_J_IGNORED_CONCLUSIONS = {"cancelled", "skipped"}   # ガードによる取り消し・起動元が成功しなかった下流
_J_COVER_HOURS = 12   # 失敗の前のこの時間内に成功があれば⚠️（🔴にしない）
_J_FIRST_RUN_GRACE_HOURS = _J_COVER_HOURS   # 実行0件の新設は、初回の予定時刻からこの時間を過ぎるまで⚪初回待ち（GitHubの定時実行の遅れ）
_J_MAX_PAGES = 5


def _gen_update_schedule():
    scripts_dir = os.path.join(_REPO_ROOT, "scripts")
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import gen_update_schedule as _gus
    return _gus


def _load_workflow_defs(wf_dir: str = _WORKFLOWS_DIR) -> list[dict]:
    """scripts/gen_update_schedule.py::load_workflows()（UPDATE_SCHEDULE.mdの生成元）でYAMLを読む。"""
    return _gen_update_schedule().load_workflows(wf_dir)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _cron_next_fire(expr: str, after: datetime) -> Optional[datetime]:
    """cron式（UTC）が after より後に最初に発火する時刻。読めない式は None。
    日と曜日の両方を指定した式は「どちらか」に一致する日（GitHubの実際の動き、[[BETA-CONFIG-CRON-DOM-DOW-OR-1]]で実測）。"""
    expand = _gen_update_schedule()._expand
    try:
        mi, hr, dom, mon, dow = expr.split()
        mins = expand(mi, 0, 59) or list(range(60))
        hrs = expand(hr, 0, 23) or list(range(24))
        doms, mons, dows = expand(dom, 1, 31), expand(mon, 1, 12), expand(dow, 0, 7)
    except ValueError:
        return None
    dows = None if dows is None else {d % 7 for d in dows}
    start = after.astimezone(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
    for i in range(400):
        d = start.date() + timedelta(days=i)
        if mons is not None and d.month not in mons:
            continue
        dom_ok = doms is None or d.day in doms
        dow_ok = dows is None or d.isoweekday() % 7 in dows
        day_ok = (dom_ok or dow_ok) if (doms is not None and dows is not None) else (dom_ok and dow_ok)
        if not day_ok:
            continue
        for h in hrs:
            for m in mins:
                t = datetime(d.year, d.month, d.day, h, m, tzinfo=timezone.utc)
                if t >= start:
                    return t
    return None


def _first_due(fname: str, by_file: dict, registered: datetime, seen: frozenset = frozenset()) -> Optional[datetime]:
    """登録日時の後の初回の予定時刻: 自身のcronと、workflow_runの起動元のcronが最初に発火する時刻の早い方。"""
    w = by_file.get(fname)
    if w is None or fname in seen:
        return None
    cands = [_cron_next_fire(c, registered) for c in w.get("crons") or []]
    cands += [_first_due(up, by_file, registered, seen | {fname}) for up in w.get("after_files") or []]
    cands = [c for c in cands if c is not None]
    return min(cands) if cands else None


def _discover_monitored_workflows(wfs: list[dict]) -> list[tuple[str, str, int]]:
    """監視するワークフロー (ファイル名, 頻度の説明, 許容日数)。cronがあるものと、workflow_runで起動する下流。
    手動・pushだけで動くものと、System_Health.yml自身は対象外。"""
    by_file = {w["file"]: w for w in wfs}
    memo: dict[str, Optional[tuple[str, int]]] = {}

    def threshold(fname: str, seen: frozenset) -> Optional[tuple[str, int]]:
        if fname in memo:
            return memo[fname]
        w = by_file.get(fname)
        if w is None or fname in seen:
            return None
        cands = [_parse_cron_threshold_days(c) for c in w["crons"]]
        for up in w["after_files"]:
            t = threshold(up, seen | {fname})
            if t is not None:
                cands.append((f"連鎖（{up}）", t[1]))
        best = min(cands, key=lambda x: x[1]) if cands else None
        memo[fname] = best
        return best

    out = []
    for w in wfs:
        if w["file"] == _SELF_WORKFLOW_FILE:
            continue
        t = threshold(w["file"], frozenset())
        if t is not None:
            out.append((w["file"], t[0], t[1]))
    return out


def _get_repo_slug() -> Optional[str]:
    try:
        result = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            capture_output=True, text=True, cwd=_REPO_ROOT, timeout=10,
        )
        url = result.stdout.strip()
        m = re.search(r"github\.com[:/]([^/]+/[^/.]+?)(?:\.git)?$", url)
        return m.group(1) if m else None
    except Exception:
        return None


def _fetch_runs_since(repo_slug: str, workflow_file: str, since: date) -> list[dict]:
    """指定ワークフローの、since（UTCの日付）以降に作られた実行の一覧。
    `status`では絞らない（絞り込みの結果が古いことがある。上の説明を参照）。GITHUB_TOKENがあれば認証付き。"""
    import urllib.request

    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "On-a-journey-system-health",
    }
    token = os.environ.get("GITHUB_TOKEN", "")
    if token:
        headers["Authorization"] = f"token {token}"
    runs: list[dict] = []
    for page in range(1, _J_MAX_PAGES + 1):
        url = (f"{_GH_API_BASE}/repos/{repo_slug}/actions/workflows/"
               f"{workflow_file}/runs?created=%3E%3D{since.isoformat()}&per_page=100&page={page}")
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        batch = data.get("workflow_runs") or []
        runs.extend(batch)
        if len(batch) < 100 or len(runs) >= (data.get("total_count") or 0):
            break
    return runs


def _fetch_workflow_created_at(repo_slug: str, workflow_file: str) -> Optional[datetime]:
    """GitHub Actions APIのワークフローの登録日時（created_at）。取れなければ None。"""
    import urllib.request

    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "On-a-journey-system-health",
    }
    token = os.environ.get("GITHUB_TOKEN", "")
    if token:
        headers["Authorization"] = f"token {token}"
    try:
        req = urllib.request.Request(f"{_GH_API_BASE}/repos/{repo_slug}/actions/workflows/{workflow_file}",
                                     headers=headers)
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return datetime.fromisoformat((data.get("created_at") or "").replace("Z", "+00:00"))
    except Exception:
        return None


def _run_time(run: dict) -> Optional[datetime]:
    try:
        return datetime.fromisoformat((run.get("created_at") or "").replace("Z", "+00:00"))
    except ValueError:
        return None


def _judge_runs(runs: list[dict]) -> tuple[str, str]:
    """期間内の実行の一覧から ("ok" | "failed" | "covered" | "no_success", 詳細)。"""
    done = [r for r in runs if r.get("status", "completed") == "completed" and _run_time(r) is not None]
    done.sort(key=_run_time, reverse=True)
    successes = [r for r in done if r.get("conclusion") == "success"]
    acted = [r for r in done if r.get("conclusion") not in _J_IGNORED_CONCLUSIONS]
    if acted and acted[0].get("conclusion") in _J_FAIL_CONCLUSIONS:
        last = acted[0]
        t = _run_time(last)
        stamp = t.strftime("%m-%d %H:%M UTC")
        cover = [s for s in successes if t - timedelta(hours=_J_COVER_HOURS) <= _run_time(s) < t]
        if cover:
            prev = _run_time(cover[0]).strftime("%m-%d %H:%M")
            return "covered", f"{last.get('conclusion')} {stamp}、直前の成功 {prev}"
        return "failed", f"{last.get('conclusion')} {stamp}"
    if not successes:
        return "no_success", ""
    return "ok", ""


def _check_j() -> dict:
    """[J]の判定。label・ok・detailに加え、CRITICAL（🔴）かどうかを返す。"""
    def result(label, ok, detail, critical=False):
        severity = _item_severity(label, ok)
        icon = "⚪" if severity == 0 and label.startswith("⚪") else _SEVERITY_ICON[severity]
        return {"label": label, "ok": ok, "detail": detail, "critical": critical, "severity": severity, "icon": icon}

    try:
        wf_defs = _load_workflow_defs()
        monitored = _discover_monitored_workflows(wf_defs)
    except Exception as e:
        return result(f"⚠️  ワークフロー定義を読めない（{e}）", False, f"workflow defs unreadable: {e}")
    if not monitored:
        return result("⚠️  監視するワークフロー未検出", True, "no workflows to monitor")

    repo_slug = _get_repo_slug()
    if not repo_slug:
        return result("⚠️  リポジトリ特定不可（スキップ）", True, "repo slug not found")

    failed: list[str] = []
    covered: list[str] = []
    no_success: list[str] = []
    waiting: list[str] = []
    unchecked: list[str] = []
    now = _utcnow()
    today = now.date()
    by_file = {w["file"]: w for w in wf_defs}

    for fname, freq_label, threshold_days in monitored:
        try:
            runs = _fetch_runs_since(repo_slug, fname, today - timedelta(days=threshold_days))
        except Exception:
            unchecked.append(fname)
            continue
        state, info = _judge_runs(runs)
        if state == "failed":
            failed.append(f"{fname}({info})")
        elif state == "covered":
            covered.append(f"{fname}({info})")
        elif state == "no_success":
            due = None
            if not runs:
                registered = _fetch_workflow_created_at(repo_slug, fname)
                due = _first_due(fname, by_file, registered) if registered else None
            grace_end = due + timedelta(hours=_J_FIRST_RUN_GRACE_HOURS) if due is not None else None
            if grace_end is not None and now < grace_end:
                waiting.append(f"{fname}（初回予定 {due.strftime('%m-%d %H:%M')} UTC・猶予 {grace_end.strftime('%m-%d %H:%M')} UTCまで）")
            else:
                no_success.append(f"{fname}({threshold_days}日間に成功なし/{freq_label})")

    critical = bool(failed or no_success)
    ok = not (failed or no_success or covered)
    icon = "🔴" if critical else ("⚠️ " if covered else ("⚪" if waiting else "✅"))
    parts = [f"{len(monitored)}件監視"]
    if failed:
        parts.append(f"失敗{len(failed)}件: {', '.join(failed)}")
    if no_success:
        parts.append(f"成功なし{len(no_success)}件: {', '.join(no_success)}")
    if covered:
        parts.append(f"失敗（直前に成功あり）{len(covered)}件: {', '.join(covered)}")
    if waiting:
        parts.append(f"初回待ち{len(waiting)}件: {', '.join(waiting)}")
    if unchecked:
        parts.append(f"確認不可{len(unchecked)}件（API到達不可等、異常扱いしない）")
    if ok and not unchecked and not waiting:
        parts.append("すべて正常")
    detail = " / ".join(parts)
    return result(f"{icon} {detail}", ok, detail, critical)


# ── K. 銘柄棚卸しレポート（[[QUALITY-GATES-EPIC-1]]ゲート4） ───────────
def _portfolio_tickers() -> set[str]:
    """docs/portfolio/data/portfolio.jsonの全ブローカー・全ポジションから
    保有中の銘柄集合を返す（ファイル不在・パースエラー時は空集合）。"""
    try:
        with open(_PORTFOLIO_JSON, encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return set()
    result: set[str] = set()
    for broker in (data or {}).get("brokers", {}).values():
        result.update(broker.get("positions", {}).keys())
    return result


def check_k_ticker_audit() -> tuple[str, bool, str]:
    """[[QUALITY-GATES-EPIC-1]]ゲート4（付録「元[TICKER-AUDIT-1]」の
    想定機能①②⑤⑥）: 銘柄棚卸しレポート。判断は自動化せず、候補一覧の
    可視化のみを行う（想定機能④: status変更・retired化等は一切行わない）。

    ①status=candidate（現行cik_lookup.csvにおける唯一のtest相当値）かつ
      登録から`_STALE_CANDIDATE_DAYS`超の銘柄を「見直し候補」として一覧化
    ②registration_source=technical_screening（現行データでの検証由来値）
      かつportfolio.jsonに保有記載のない銘柄を抽出
    ⑤registration_validator.py::check_p4_orphan_configs()のP4-CIKOrphan
      チェック結果を集約する（WARNレベルのため運用上見落とされてきた
      経緯があるため、他のチェックと同じ目立つ形式で出力する）
    ⑥monitor_tickers.yamlとcik_lookup.csvの件数差・銘柄差分を検出する
      （[[TICKER-SOURCE-UNIFY-1]]で根本原因は解消済みだが、安全網として残す）

    想定機能③（実装場所）は本関数自体がその決定の実装。
    """
    rows  = _tickers_mod.get_all_rows()
    today = date.today()

    # ①
    stale_candidates: list[str] = []
    for r in rows:
        if r.get("status", "").strip().lower() != "candidate":
            continue
        reg_date_str = r.get("registered_date", "").strip()
        if not reg_date_str:
            continue
        try:
            reg_date = date.fromisoformat(reg_date_str)
        except ValueError:
            continue
        if (today - reg_date).days > _STALE_CANDIDATE_DAYS:
            stale_candidates.append(r["ticker"])
    stale_candidates.sort()

    # ②
    held = _portfolio_tickers()
    screening_no_position: list[str] = []
    for r in rows:
        if r.get("registration_source", "").strip() not in _SCREENING_REGISTRATION_SOURCES:
            continue
        if r["ticker"] not in held:
            screening_no_position.append(r["ticker"])
    screening_no_position.sort()

    # ⑤
    reg_issues  = _RegIssues()
    monitor_set = set(_load_monitor_tickers())
    _check_p4_orphan_configs(reg_issues, monitor_set)
    orphan_warnings = [msg for sev, cat, msg in reg_issues.all() if cat == "P4-CIKOrphan"]

    # ⑥
    # 登録簿で status が retired・provisioning の銘柄は、monitor_tickers.yaml から外れていて正しい（登録の側の定義 tickers._INVALID_STATUSES）。
    # cik_lookup.csv の行は消さない（抹消の履歴）。2026-11-23 の14銘柄の抹消の後、毎日「cik_lookupのみ14件」を誤警告していた
    cik_set       = {r["ticker"] for r in rows
                     if r.get("status", "").strip().lower() not in _tickers_mod._INVALID_STATUSES}
    only_in_cik     = sorted(cik_set - monitor_set)
    only_in_monitor = sorted(monitor_set - cik_set)

    ok = not (stale_candidates or screening_no_position or orphan_warnings
              or only_in_cik or only_in_monitor)
    icon = "✅" if ok else "⚠️ "
    parts: list[str] = []
    if stale_candidates:
        parts.append(
            f"①見直し候補(candidate>{_STALE_CANDIDATE_DAYS}日){len(stale_candidates)}件: "
            f"{', '.join(stale_candidates[:5])}{'…' if len(stale_candidates) > 5 else ''}"
        )
    if screening_no_position:
        parts.append(
            f"②検証由来・無保有{len(screening_no_position)}件: "
            f"{', '.join(screening_no_position[:5])}{'…' if len(screening_no_position) > 5 else ''}"
        )
    if orphan_warnings:
        parts.append(
            f"⑤P4-CIKOrphan{len(orphan_warnings)}件: "
            f"{'; '.join(orphan_warnings[:2])}{'…' if len(orphan_warnings) > 2 else ''}"
        )
    if only_in_cik or only_in_monitor:
        diff_bits = []
        if only_in_cik:
            diff_bits.append(f"cik_lookupのみ{len(only_in_cik)}件({', '.join(only_in_cik[:3])})")
        if only_in_monitor:
            diff_bits.append(f"monitor_tickersのみ{len(only_in_monitor)}件({', '.join(only_in_monitor[:3])})")
        parts.append("⑥同期漏れ: " + " / ".join(diff_bits))
    detail = "該当なし（棚卸し正常）" if ok else " / ".join(parts)
    return f"{icon} {detail}", ok, detail


# ── L. common/macro_data/ 系列単位のfetch失敗検知 ───────────────────
# [[MACRODATA-FETCH-FAILURE-VISIBILITY-GAP-1]]対応（2026-09-19）。
# fetch_all_series()は系列単位の例外・取得失敗を内部で捕捉するため
# ジョブ自体は常にsuccessで終わり、Check J（ワークフロー実行状況）では
# 検知できない。common/macro_data/fetcher.py側で追加したfetch_status
# （"ok"/"failed"）をmacro_data_violations_log.jsonから読むだけの軽量
# チェック（新規ロジックなし）。FTSDのような「常に失敗し続ける系列」を
# 放置しないための可視化が目的。
# 重大度は取得の失敗の表（common/fetch_failure.py::judge、[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）: 取得する全系列
# （書き手 fetcher.fetch_all_series が回す series_meta.json の系列。ログに残る昔の系列〈CFNAI・FTSD〉は数えない）が失敗、
# または同じ系列の失敗が2日以上続けば🔴、一部の失敗で1日目なら⚠️。続いた日数はログの failed_since（書き手が残す）から。
# 以前は数に関係なく⚠️で、FREDの全25系列の失敗が10-25〜10-30の6日続いても🔴にならなかった
def _check_l(path: Optional[str] = None, meta_path: Optional[str] = None, now: Optional[datetime] = None) -> dict:
    path = path or _MACRO_DATA_VIOLATIONS_LOG
    meta_path = meta_path or _MACRO_DATA_SERIES_META
    now = now or _utcnow()

    def result(label, ok, detail, critical=False):
        return {"label": label, "ok": ok, "detail": detail, "critical": critical}

    if not os.path.exists(path):
        return result("⚠️  macro_data_violations_log.json未作成（スキップ）", True, "log not found (skip)")
    try:
        with open(path, encoding="utf-8") as f:
            log = json.load(f)
    except Exception as e:
        return result(f"🔴 読み込みエラー: {e}", False, str(e), True)
    try:
        with open(meta_path, encoding="utf-8") as f:
            targets = list(json.load(f))
    except (OSError, ValueError):
        targets = list(log)
    entries = {s: log[s] for s in targets if isinstance(log.get(s), dict)}
    failed = _ff.days_by_item(entries, now, lambda e: e.get("fetch_status") == "failed")
    sev, _row = _ff.judge(len(targets), failed)
    detail = _ff.describe(len(targets), failed, "系列")
    return result(f"{_ff.ICON[sev]} {detail}", sev == 0, detail, sev == 2)


def check_l_macro_data() -> tuple[str, bool, str]:
    r = _check_l()
    return r["label"], r["ok"], r["detail"]


# ── M. SECの一次データの鮮度（[[SEC-FETCH-CACHE-MTIME-CI-1]]、2026-10-10） ──
# SEC_Data_UpdateがSEC APIを一度も呼ばずにsuccessで終わり続け、company_facts.jsonが
# 2026-08-30から更新されていなかった（[J]はワークフローの成否しか見ないため検知できなかった）。
# update.pyが書くcommon/sec_data/data/_freshness.jsonを読むだけ（ネットワークを使わない）。
# 閾値はcommon/sec_data/freshness.pyの定数（CHECK-60と共有）。
# 🔴（CRITICAL）: _freshness.jsonが無い・generated_at（全銘柄の実行の時刻）が古い・
#   FETCH_FAILEDが全銘柄の一定割合以上・SEC_LAGが提出日から一定日数を超えた銘柄がある
# ⚠️ : FETCH_FAILEDがある（割合は閾値未満）・SEC_LAGがCHECK-60の日数を超えている
# FAILED（取得からTTMまでのどこかで失敗し、出力を前回の状態に戻した銘柄。[[SEC-UPDATE-EXIT1-BLOCKS-ALL-1]]、2026-10-15）:
#   全銘柄のfreshness.FAILED_EXIT_RATIOを超えたら🔴、それ以下でも1件あれば⚠️（update.pyの終了コードと同じ境目）
def _check_m(path: Optional[str] = None, now: Optional[datetime] = None,
             ack_path: Optional[str] = None) -> dict:
    """ack_path: 確認済みの台帳（既定はconfig/warn_acknowledged.json）。WARN-60で銘柄＋accnを
    登録したSEC_LAGの提出は、CRITICAL・⚠️の判定から外し、詳細に「確認済み」と表示する。"""
    from common.sec_data import freshness as fr

    def result(label, ok, detail, critical=False):
        return {"label": label, "ok": ok, "detail": detail, "critical": critical}

    try:
        doc = fr.load(path)
    except Exception as e:
        return result(f"🔴 {fr.FRESHNESS_FILENAME}を読めない（{e}）", False, f"unreadable: {e}", True)
    if doc is None:
        return result(f"🔴 {fr.FRESHNESS_FILENAME}が無い", False, "freshness file not found", True)

    now = now or datetime.now(timezone.utc)
    today = now.date()
    tickers = doc.get("tickers") or {}
    n = len(tickers)
    counts = fr.count_statuses(tickers)
    critical_parts: list[str] = []
    warn_parts: list[str] = []

    gen = doc.get("generated_at")
    try:
        gen_dt = datetime.strptime(gen, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if gen else None
    except ValueError:
        gen_dt = None
    run_problem = False
    if gen_dt is None:
        critical_parts.append("全銘柄の実行の記録なし")
        run_problem = True
    else:
        age = (now - gen_dt).total_seconds() / 86400
        if age > fr.FRESHNESS_MAX_AGE_DAYS:
            critical_parts.append(f"全銘柄の実行が{age:.1f}日前（{gen}）")
            run_problem = True

    # FETCH_FAILED（取得の失敗）は取得の失敗の表（common/fetch_failure.py::judge）で決める: 全銘柄が失敗、または同じ銘柄の
    # 失敗が2日（2回の定時）以上続けば🔴、一部の失敗で1日目なら⚠️。続いた日数は_freshness.jsonのfailed_since（freshness.write が残す）から。
    # 以前は全銘柄の10%以上で🔴（[[CHECK-REFERENCE-DEFINITION-1]]、2026-11-03）
    ff_days = _ff.days_by_item(tickers, now, lambda e: e.get("status") == fr.FETCH_FAILED)
    if ff_days:
        sev_ff, row_ff = _ff.judge(n, ff_days)
        cont = [t for t, d in sorted(ff_days.items()) if d >= _ff.CONTINUED_DAYS]
        msg = f"FETCH_FAILED {len(ff_days)}/{n}件: {', '.join(sorted(ff_days))}" + (
            f"（{_ff.CONTINUED_DAYS}日以上: {', '.join(f'{t}({ff_days[t]}日)' for t in cont)}）" if cont else "")
        (critical_parts if sev_ff == 2 else warn_parts).append(msg)

    failed_t = sorted(t for t, e in tickers.items() if e.get("status") == fr.FAILED)
    if failed_t:
        msg = "FAILED {}/{}件（前回の状態のまま）: {}".format(
            len(failed_t), n, ", ".join(f"{t}({tickers[t].get('failed_stage') or '?'})" for t in failed_t))
        if n and len(failed_t) / n > fr.FAILED_EXIT_RATIO:
            critical_parts.append(msg)
        else:
            warn_parts.append(msg)

    acked = fr.acknowledged_accns(ack_path)
    lag_crit, lag_warn, lag_ok, lag_acked = [], [], [], []
    targets: dict = {}      # 問題の対象ごとの重大度（health_history の「M:CEG」の単位）。1=⚠️・2=🔴
    for t_ in ff_days:
        targets[t_] = max(targets.get(t_, 0), 2 if (ff_days and sev_ff == 2) else 1)
    for t_ in failed_t:
        targets[t_] = 2 if (n and len(failed_t) / n > fr.FAILED_EXIT_RATIO) else max(targets.get(t_, 0), 1)
    for t, e in sorted(tickers.items()):
        if e.get("status") != fr.SEC_LAG:
            continue
        acked_here = [p["accn"] for p in e.get("pending") or [] if (t, p.get("accn")) in acked]
        if acked_here:
            lag_acked.append(f"{t}({fr.max_pending_lag(e, today)}日・{', '.join(acked_here)})")
        lag = fr.max_pending_lag(e, today, exclude_accns=acked_here)
        if lag is None:
            continue  # 未反映の提出がすべて確認済み
        label = f"{t}({lag}日)"
        if lag > fr.SEC_LAG_CRITICAL_DAYS:
            lag_crit.append(label)
            targets[t] = 2
        elif lag > fr.SEC_LAG_WARN_DAYS:
            lag_warn.append(label)
            targets[t] = max(targets.get(t, 0), 1)
        else:
            lag_ok.append(label)
    if lag_crit:
        critical_parts.append(f"SEC_LAG {fr.SEC_LAG_CRITICAL_DAYS}日超{len(lag_crit)}件: {', '.join(lag_crit)}")
    if lag_warn:
        warn_parts.append(f"SEC_LAG {fr.SEC_LAG_WARN_DAYS}日超{len(lag_warn)}件: {', '.join(lag_warn)}")

    critical = bool(critical_parts)
    ok = not (critical_parts or warn_parts)
    icon = "🔴" if critical else ("⚠️ " if warn_parts else "✅")
    parts = [f"{n}銘柄（REFRESHED {counts[fr.REFRESHED]}・SEC_LAG {counts[fr.SEC_LAG]}・"
             f"FETCH_FAILED {counts[fr.FETCH_FAILED]}・FAILED {counts[fr.FAILED]}）"] + critical_parts + warn_parts
    if lag_ok:
        parts.append(f"SEC_LAG {fr.SEC_LAG_WARN_DAYS}日以内: {', '.join(lag_ok)}")
    if lag_acked:
        parts.append(f"SEC_LAG 確認済み{len(lag_acked)}件: {', '.join(lag_acked)}")
    detail = " / ".join(parts)
    out = result(f"{icon} {detail}", ok, detail, critical)
    if run_problem:
        targets["_run"] = 2      # 銘柄ではない問題（全銘柄の実行が古い・記録なし）は「M:_run」
    out["targets"] = targets
    return out


# ── N. 見出しの積み足しの鮮度（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ①、2026-11-01） ──
# docs/market-monitor/market-pulse/data/headlines/YYYY-MM-DD.json の fetches（取得の記録。新しい記事か変更があった回だけ書く）の
# 最新の fetched_at を見る。6時間ごとの取得（Market_Pulse_Headlines.yml）と夜のMarket Pulseの回が書く。
# 12時間より古ければ⚠️、24時間より古ければ🔴。フォルダが無ければ未作成（スキップ、⚠️・問題に数えない）
_HEADLINES_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "market-pulse", "data", "headlines")
HEADLINES_WARN_HOURS = 12
HEADLINES_NG_HOURS = 24
_HEADLINES_SCAN_FILES = 5   # 名前（日付）の新しい順にこの数のファイルを見る（未来の日付の記事だけのファイルがあっても取得の記録を拾う）


def _check_n(data_dir: Optional[str] = None, now: Optional[datetime] = None) -> dict:
    data_dir = data_dir or _HEADLINES_DIR
    now = now or _utcnow()

    def result(label, ok, detail, critical=False):
        return {"label": label, "ok": ok, "detail": detail, "critical": critical}

    if not os.path.isdir(data_dir):
        return result("⚠️  見出しのフォルダ未作成（スキップ）", True, "headlines dir not found (skip)")
    dates = sorted((n[:-5] for n in os.listdir(data_dir) if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", n)), reverse=True)
    latest = None
    latest_run = None
    for date_et in dates[:_HEADLINES_SCAN_FILES]:
        try:
            with open(os.path.join(data_dir, f"{date_et}.json"), encoding="utf-8") as f:
                doc = json.load(f)
        except Exception as e:
            return result(f"🔴 見出しのファイルを読めない: {date_et}.json（{e}）", False, f"unreadable {date_et}.json: {e}", True)
        for fe in doc.get("fetches") or []:
            try:
                t = datetime.strptime(fe.get("fetched_at") or "", "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if latest is None or t > latest:
                latest, latest_run = t, fe.get("run")
    if latest is None:
        return result("🔴 見出しの取得の記録なし", False, "no fetches", True)
    age_h = (now - latest).total_seconds() / 3600
    detail = f"最新の取得 {latest.strftime('%m-%d %H:%M')} UTC（{age_h:.1f}時間前・{latest_run}）"
    if age_h > HEADLINES_NG_HOURS:
        return result(f"🔴 {detail}・{HEADLINES_NG_HOURS}時間超", False, detail, True)
    if age_h > HEADLINES_WARN_HOURS:
        return result(f"⚠️  {detail}・{HEADLINES_WARN_HOURS}時間超", False, detail)
    return result(f"✅ {detail}", True, detail)


# ── O. 5分足の日ごとの保存（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ②、2026-11-01） ──
# docs/market-monitor/market-pulse/data/intraday/YYYY-MM-DD.json は夜のMarket Pulseの回が書く。
# 引けを過ぎた直近のNYSEの取引日のファイルが無ければ⚠️（Yahooの5分足は60日で消えるので、気づけば次の回で取り直せる）。
# 欠けた銘柄（missing、取得の失敗）の重大度は取得の失敗の表（common/fetch_failure.py::judge、[[CHECK-REFERENCE-DEFINITION-1]]、
# 2026-11-03）: 全銘柄が欠け、または同じ銘柄が2取引日以上続けて欠ければ🔴、一部で1日目なら⚠️（以前は詳細に出すだけで✅）。
# 続いた日数は前の取引日のファイルの missing から数える。フォルダが無ければ未作成（スキップ）
_INTRADAY_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "market-pulse", "data", "intraday")


def _check_o(data_dir: Optional[str] = None, now: Optional[datetime] = None) -> dict:
    data_dir = data_dir or _INTRADAY_DIR
    now = now or _utcnow()

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail, "critical": False}

    if not os.path.isdir(data_dir):
        return result("⚠️  5分足のフォルダ未作成（スキップ）", True, "intraday dir not found (skip)")
    from common.market_data.calendar_universe import nyse_latest_closed_day
    date_et = nyse_latest_closed_day(now)
    if date_et is None:
        return result("✅ 直近の取引日なし", True, "no closed trading day")
    if not os.path.exists(os.path.join(data_dir, f"{date_et}.json")):
        return result(f"⚠️  直近の取引日 {date_et} の5分足のファイルが無い", False, f"{date_et}: ファイルなし")
    try:
        with open(os.path.join(data_dir, f"{date_et}.json"), encoding="utf-8") as f:
            doc = json.load(f)
    except Exception as e:
        return result(f"⚠️  5分足のファイルを読めない: {date_et}.json（{e}）", False, f"unreadable {date_et}.json: {e}")
    n = len(doc.get("tickers") or {})
    missing = doc.get("missing") or {}
    detail = f"{date_et}: {n}本" + (f"・欠け {', '.join(f'{k}({v})' for k, v in missing.items())}" if missing else "")
    if not missing:
        return result(f"✅ {detail}", True, detail)
    days = {k: _intraday_missing_days(data_dir, date_et, k) for k in missing}
    sev, _row = _ff.judge(n + len(missing), days)
    cont = [k for k in sorted(days) if days[k] >= _ff.CONTINUED_DAYS]
    if cont:
        detail += f"（{_ff.CONTINUED_DAYS}取引日以上: {', '.join(f'{k}({days[k]}日)' for k in cont)}）"
    r = result(f"{_ff.ICON[sev]} {detail}", False, detail)
    r["critical"] = sev == 2
    return r


def _intraday_missing_days(data_dir: str, date_et, ticker: str, max_back: int = 30) -> int:
    """date_et を含めて、ticker が missing に続けて入っている取引日の数（前の取引日のファイルが無ければそこで止める）。"""
    from common.market_data.calendar_universe import nyse_trading_days
    d0 = date.fromisoformat(str(date_et))
    days = [date.fromisoformat(str(x)[:10]) for x in nyse_trading_days(d0 - timedelta(days=max_back * 2), d0)]
    n = 0
    for d in sorted((x for x in days if x <= d0), reverse=True)[:max_back]:
        try:
            with open(os.path.join(data_dir, f"{d.isoformat()}.json"), encoding="utf-8") as f:
                miss = json.load(f).get("missing") or {}
        except (OSError, ValueError):
            break
        if ticker not in miss:
            break
        n += 1
    return max(1, n)


# ── P. 外の変化・ばらつき（[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]、2026-11-04） ──
# 取得元の変化を直さずに検知して知らせる欄。件は common/external_watch.py が集める（SECのCIK・タグの途切れ・切り替え・候補外・
# 期末の数日違い、先物の限月の欄の異常、yfinanceの業種の変化〈業種のマスター〉）。台帳（config/external_change_acknowledged.json）に無い新しい件があれば⚠️
# （common/fetch_failure.py::judge_external）。MACRO PULSEのFOMCの予定のキャッシュが古ければ⚠️（judge_stale）。🔴にはしない
def _check_p(today: Optional[date] = None, fomc_cache_path: Optional[str] = None, source_watch_path: Optional[str] = None,
             daily_dir: Optional[str] = None, ledger_path: Optional[str] = None,
             sector_master_path: Optional[str] = None) -> dict:
    from common import external_watch
    from common.fetch_failure import judge_external, judge_stale
    from common.macro_data import fomc_calendar
    kw = {"path": fomc_cache_path} if fomc_cache_path else {}
    reasons = fomc_calendar.staleness(today, **kw)
    sev_f, row_f = judge_stale(reasons)
    items = external_watch.collect(source_watch_path, daily_dir, sector_master_path)
    ledger = external_watch.load_ledger(ledger_path) if ledger_path else external_watch.load_ledger()
    new, ack = external_watch.split(items, ledger)
    sev_e, row_e = judge_external(len(new))
    sev = max(sev_f, sev_e)
    head = f"{len(items)}件検知（確認済み{len(ack)}・新しい件{len(new)}）"
    problems = []
    if sev_e:
        problems.append(f"{external_watch.summarize(new)}（{row_e}）")
    if sev_f:
        problems.append(f"{'・'.join(reasons)}（{row_f}）")
    if sev:
        return {"label": f"⚠️  {head} / " + " / ".join(problems), "ok": False,
                "detail": f"新しい件{len(new)}" + (" ・FOMCのキャッシュが古い" if sev_f else ""), "severity": sev, "critical": False,
                "new": new}
    return {"label": f"✅ {head} / {fomc_calendar.summary(today, **kw)}", "ok": True, "detail": "", "severity": 0,
            "critical": False, "new": []}


# ── Q. 値の日付・鮮度（Market Pulse・MACRO PULSE。common/value_freshness.py の判定を読む） ───────────
_MP_DATA = os.path.join(_DOCS_ROOT, "market-monitor", "market-pulse", "data", "latest.json")   # 最新のエントリだけ（履歴は読まない）
_MACRO_LIQUIDITY = os.path.join(_DOCS_ROOT, "market-monitor", "macro-pulse", "data", "05_liquidity.csv")


def _check_q(mp_path: Optional[str] = None, liq_path: Optional[str] = None) -> dict:
    """[[MARKETPULSE-REVIEW-EPIC-1]] 順1（型L、2026-11-27）。画面と同じ部品（common/value_freshness.py）で、値の日付が「期待する日」より
    古いものを数える。Market Pulse: 最新のエントリの data_quality.as_of を、そのエントリの実行時刻〈data_freshness.checked_at〉と
    期待する終値日で判定し直す（日経はYahooの確定の遅れ、HYスプレッドはFREDの1営業日遅れを見込む）。日付の無い入力は「日付なし」。
    MACRO PULSE: 05_liquidity.csv の最新の行の sp500_asof・hy_spread_asof（列が無い・空の間は問題にしない）"""
    from datetime import timedelta as _td, timezone as _tz
    from common import value_freshness as vfresh
    from common.market_data.calendar_universe import nyse_latest_closed_day
    problems, parts = [], []
    try:
        with open(mp_path or _MP_DATA, encoding="utf-8") as f:
            loaded = json.load(f)
        last = loaded[-1] if isinstance(loaded, list) else loaded      # latest.json は1エントリ（dict）。履歴（配列）も読める
        dq = last.get("data_quality") or {}
        checked = (last.get("data_freshness") or {}).get("checked_at")
        now = datetime.strptime(checked, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_tz.utc) if checked else None
        exp = dq.get("expected_close_date")
        if now is None or not exp or not dq.get("as_of"):
            parts.append("MarketPulse: 判定に必要な日付なし")
        else:
            res = vfresh.assess(dq["as_of"], now, exp)
            stale = [k for k, v in res.items() if v["status"] == "stale"]
            nodate = [k for k, v in res.items() if v["status"] == "unknown"]
            if stale:
                problems.append("MarketPulse古い: " + "・".join(f"{k}({res[k]['as_of']}<{res[k]['expected']})" for k in stale))
            if nodate:
                problems.append("MarketPulse日付なし: " + "・".join(nodate))
            parts.append(f"MarketPulse {len(res)}要素中 古い{len(stale)}・日付なし{len(nodate)}")
    except Exception as e:  # noqa: BLE001
        problems.append(f"MarketPulse読めない: {type(e).__name__}")
    try:
        if not os.path.exists(liq_path or _MACRO_LIQUIDITY):
            raise FileNotFoundError
        import pandas as _pd
        rows = _pd.read_csv(liq_path or _MACRO_LIQUIDITY, dtype=str, encoding="utf-8").fillna("").to_dict("records")
        if rows and "sp500_asof" in rows[0]:
            row = [r for r in rows if r.get("sp500_asof") or r.get("hy_spread_asof")]
            if not row:
                parts.append("MacroPulse: 日付の列は有るが値はまだ無い（次の実行から）")
            else:
                r = row[-1]
                now = datetime.fromisoformat(r["date"]).replace(tzinfo=_tz.utc) + _td(days=1)
                us_exp = nyse_latest_closed_day(now, lookback_days=10)
                res = vfresh.assess({"S&P500（FRED）": r.get("sp500_asof") or None, "HYスプレッド": r.get("hy_spread_asof") or None}, now, us_exp)
                stale = [k for k, v in res.items() if v["status"] == "stale"]
                if stale:
                    problems.append("MacroPulse古い: " + "・".join(f"{k}({res[k]['as_of']}<{res[k]['expected']})" for k in stale))
                parts.append(f"MacroPulse {r['date']}の行 古い{len(stale)}")
        else:
            parts.append("MacroPulse: 日付の列なし（次の実行から）")
    except FileNotFoundError:
        parts.append("MacroPulse: 05_liquidity.csv なし")
    except Exception as e:  # noqa: BLE001
        problems.append(f"MacroPulse読めない: {type(e).__name__}")
    if problems:
        return {"label": "⚠️  " + " / ".join(problems), "ok": False, "detail": " / ".join(problems), "severity": 1, "critical": False}
    return {"label": "✅ " + " / ".join(parts), "ok": True, "detail": "", "severity": 0, "critical": False}


# ── Discord 1行サマリー ───────────────────────────────────────────────
def discord_notify_label(sent: bool) -> str:
    """post_discord()の戻り値（bool）を「送信完了／未設定／送信失敗」の3状態で
    表示する。[[DISCORD-NOTIFY-403-SILENT-1]]: 従来は未設定と送信失敗（403）を
    同じ「未設定またはスキップ」で表示していたため、通知が一度も届いていない
    ことに気付けなかった。"""
    if sent:
        return "Discord通知: 送信完了"
    from common.notify import notify_allowed, skip_label
    if not notify_allowed():
        return f"Discord通知: {skip_label()}"
    if not os.environ.get("DISCORD_WEB_HOOK", ""):
        return "Discord通知: DISCORD_WEB_HOOK 未設定（スキップ）"
    return "Discord通知: ❌ 送信失敗（HTTPステータスはstderr参照）"


# ── S. 大きく動いた日の事後分析の材料（[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③、2026-12-16） ──
# docs/market-monitor/market-pulse/data/materials/YYYY-MM-DD.json は夜のMarket Pulseの回が起動した日だけ書く。
# 直近 _MATERIALS_DAYS 取引日（開始日以降）のうち起動した日にファイルが無ければ⚠️、置いてあるファイルが読めない・キーが欠けていれば⚠️。
# 起動の判定は postmortem_materials.trigger（1か所）を使う。🔴にはしない（--date で作り直せる。外の取得は Yahoo・FRED・FRB）
_MATERIALS_DIR = os.path.join(_REPO_ROOT, "docs", "market-monitor", "market-pulse", "data", "materials")
_MATERIALS_START = "2026-12-16"
_MATERIALS_DAYS = 5
_MATERIALS_KEYS = ("date_et", "trigger", "M", "X", "C", "E", "H", "missing")


def _check_s(data_dir: Optional[str] = None, now: Optional[datetime] = None, trigger=None) -> dict:
    data_dir = data_dir or _MATERIALS_DIR
    now = now or _utcnow()

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail, "critical": False}

    from common.market_data import calendar_universe as cu
    if trigger is None:
        from src.market.market_pulse.postmortem_materials import trigger
    names = sorted(n for n in (os.listdir(data_dir) if os.path.isdir(data_dir) else []) if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", n))
    problems = []
    last_missing = 0
    for n in names:
        try:
            with open(os.path.join(data_dir, n), encoding="utf-8") as f:
                doc = json.load(f)
            lost = [k for k in _MATERIALS_KEYS if k not in doc]
            if lost:
                problems.append(f"{n[:-5]}のキーが欠け（{', '.join(lost)}）")
            else:
                last_missing = len(doc["missing"])
        except Exception as e:
            problems.append(f"{n[:-5]}を読めない（{type(e).__name__}）")
    latest = cu.nyse_latest_closed_day(now)
    for d in cu.nyse_trading_days_ending(latest, _MATERIALS_DAYS) if latest else []:
        if d < _MATERIALS_START or f"{d}.json" in names:
            continue
        try:
            t = trigger(d)
        except Exception as e:
            problems.append(f"{d}の起動を判定できない（{type(e).__name__}）")
            continue
        if t and t.get("fired"):
            problems.append(f"起動した日 {d} の材料が無い")
    if problems:
        detail = " / ".join(problems)
        return result(f"⚠️  {detail}", False, detail)
    detail = f"材料 {len(names)}日分" + (f"（最新 {names[-1][:-5]}・欠け {last_missing}件）" if names else "")
    return result(f"✅ {detail}", True, detail)


# ── T. 開示の本文の保存（[[STONKS-DEFICIT-REALITY-EPIC-1]] ③、2026-12-17） ──
# common/filing_text/data/ は週1の SEC_Data_Update（と週1の TAIL の SEC Items）が足す。対象（STONKS SILO ∪ 保有・TAIL）の
# 銘柄ごとに、SEC の提出の一覧（submissions.json）の最新の対象期末の 10-K・10-Q が保存にあるか、最新の書類の節が取れているかを見る。
# 対象期末で比べる（訂正の 10-K/A・10-Q/A は元と同じ対象期末なので、誤って出ない）。🔴にはしない
def _check_t(data_dir: Optional[str] = None, sec_data_dir: Optional[str] = None, tickers: Optional[list] = None) -> dict:
    from common.filing_text import store
    sec_data_dir = sec_data_dir or os.path.join(_REPO_ROOT, "common", "sec_data", "data")

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail, "critical": False}

    try:
        tickers = tickers if tickers is not None else store.target_tickers()
    except Exception as e:
        detail = f"対象の銘柄を読めない（{type(e).__name__}）"
        return result(f"⚠️  {detail}", False, detail)
    problems, documents, proxies, presses = [], 0, 0, 0
    for t in tickers:
        records = [store.read_record(t, period, accn, data_dir) for accn, period in store.stored(t, data_dir).items()]
        if any(r is None for r in records):
            problems.append(f"{t} の保存に読めないファイル")
        records = [r for r in records if r]
        documents += len(records)
        proxies += sum(r["form"] == store.PROXY_FORM for r in records)
        presses += sum(r["form"] == store.PRESS_FORM for r in records)
        periodic = sorted((r for r in records if r["form"] in store.PERIODIC_FORMS), key=lambda r: r["report_date"])
        if not periodic:
            problems.append(f"{t} の 10-K・10-Q の保存が無い")
            continue
        latest = periodic[-1]
        lost = [k for k in ("mda", "risk_factors") if latest["sections"].get(k, {}).get("status") == "missing"]
        if lost:
            problems.append(f"{t} {latest['period']} の節が取れない（{', '.join(lost)}）")
        try:
            with open(os.path.join(sec_data_dir, t, "submissions.json"), encoding="utf-8") as f:
                filed = max(json.load(f)["accn_to_reportdate"].values())
        except (OSError, ValueError, KeyError):
            continue
        if filed > latest["report_date"]:
            problems.append(f"{t} の {filed} 期の書類が保存に無い")
    if problems:
        detail = " / ".join(problems)
        return result(f"⚠️  {detail}", False, detail)
    detail = f"{len(tickers)}銘柄・{documents}本（うち DEF 14A {proxies}本・決算の発表文 {presses}本）"
    return result(f"✅ {detail}", True, detail)


def _check_u(out_dir: Optional[str] = None, data_dir: Optional[str] = None, tickers: Optional[list] = None) -> dict:
    """リスクの印（common/risk_marks.py、docs/common/risk_marks/）の本番の読み手（[[STONKS-DEFICIT-REALITY-EPIC-1]] ④）。
    対象の銘柄ごとに、印のファイルが無い・最新の 10-K・10-Q の期が保存の本文より古い・規則の版が古いなら⚠️（🔴にはしない。
    次の SEC_Data_Update で作り直す）。詳細に今ある印（疑義あり・欠陥あり・ATM）を並べる。"""
    from common import risk_marks as rm
    from common.filing_text import store

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail, "critical": False}

    try:
        tickers = tickers if tickers is not None else store.target_tickers()
    except Exception as e:
        detail = f"対象の銘柄を読めない（{type(e).__name__}）"
        return result(f"⚠️  {detail}", False, detail)
    problems, marked = [], []
    for t in tickers:
        saved = rm.load(t, out_dir)
        if saved is None:
            problems.append(f"{t} の印のファイルが無い")
            continue
        periodic = [r for r in (store.read_record(t, p, a, data_dir) for a, p in store.stored(t, data_dir).items())
                    if r and r["form"] in store.PERIODIC_FORMS]
        newest = max(periodic, key=lambda r: (r["report_date"], r["filing_date"]), default=None)
        if newest and saved.get("latest_period") != newest["period"]:
            problems.append(f"{t} の印は {saved.get('latest_period')} まで（保存の本文は {newest['period']}）")
        if saved.get("rule_version") != rm.RULE_VERSION:
            problems.append(f"{t} の印の規則の版が古い")
        now = [k for k, v in (saved.get("latest") or {}).items() if v in ("doubt", "identified", "program")]
        # DEF 14A（委任状）の印: 保存の最新の DEF 14A まで作ってあるか。今ある印（関連当事者・親族・議決権の集中）も並べる
        proxies = [r for r in (store.read_record(t, p, a, data_dir) for a, p in store.stored(t, data_dir).items()) if r and r["form"] == store.PROXY_FORM]
        newest_proxy = max(proxies, key=lambda r: r["filing_date"], default=None)
        proxy = saved.get("proxy") or {}
        if newest_proxy and proxy.get("accession") != newest_proxy["accession"]:
            problems.append(f"{t} の印は DEF 14A {proxy.get('period') or '未作成'} まで（保存の本文は {newest_proxy['period']}）")
        now += [f"{k}={v}" for k, v in (proxy.get("latest") or {}).items() if v not in ("none", "none_stated")]
        if now:
            marked.append(f"{t}:{'・'.join(now)}")
    if problems:
        detail = " / ".join(problems)
        return result(f"⚠️  {detail}", False, detail)
    detail = f"{len(tickers)}銘柄 最新の印あり: {', '.join(marked) if marked else 'なし'}"
    return result(f"✅ {detail}", True, detail)


def _check_v(out_dir: Optional[str] = None, data_dir: Optional[str] = None, tickers: Optional[list] = None) -> dict:
    """弱気の筋書き（common/ai_reference/bear_story_build.py、docs/common/ai_reference/bear_story/）の本番の読み手
    （[[EXPECTATIONS-INVESTING-EPIC-1]] ③ 案B）。保有銘柄ごとに、ファイルが無い・保存の最新の 10-K・10-Q より古い・プロンプトの版が古いなら⚠️
    （🔴にはしない。次の TAIL RSS Monitor で作り直す）。詳細に点の数・検査で捨てた点の数を並べる（捨てた点が多いと材料か指示が悪い）。"""
    from common.ai_reference import bear_story_build as bs
    from common.filing_text import store

    def result(label, ok, detail):
        return {"label": label, "ok": ok, "detail": detail, "critical": False}

    try:
        tickers = tickers if tickers is not None else store.press_tickers()
    except Exception as e:
        detail = f"対象の銘柄を読めない（{type(e).__name__}）"
        return result(f"⚠️  {detail}", False, detail)
    problems, lines = [], []
    for t in tickers:
        saved, basis = bs.load(t, out_dir), bs.basis_for(t, data_dir)
        if basis is None:
            continue
        if saved is None:
            problems.append(f"{t} の弱気の筋書きのファイルが無い")
            continue
        sb = saved.get("basis") or {}
        if sb.get("prompt_version") != basis["prompt_version"]:
            problems.append(f"{t} の弱気の筋書きのプロンプトの版が古い")
        elif sb.get("accession") != basis["accession"]:
            problems.append(f"{t} の弱気の筋書きは {sb.get('period')} まで（保存の本文は {basis['period']}）")
        lines.append(f"{t}:点{len(saved.get('points') or [])}・捨{len(saved.get('dropped') or [])}")
    if problems:
        detail = " / ".join(problems)
        return result(f"⚠️  {detail}", False, detail)
    detail = f"{len(lines)}銘柄 最新 {', '.join(lines)}"
    return result(f"✅ {detail}", True, detail)


def build_one_line(run_date: str, results: dict, summary: str = "") -> str:
    """Discord の1行。summary は「⚠️ 3件（うち 🆕 1件、最長6日連続）」（common/health_history.py）。あれば状態の後ろに置く"""
    severity = _overall_severity(results)
    globe, status = _OVERALL_HEAD[severity], _OVERALL_WORD[severity]
    parts = []
    labels = {
        "A": "SEC", "B": "Score", "C": "Latest", "D": "Actions", "E": "Silo",
        "F": "Tail", "G": "Hype", "H": "Config", "I": "EPS", "J": "CronRuns",
        "K": "TickerAudit", "L": "MacroData", "M": "SecFresh", "N": "Headlines", "O": "Intraday",
        "P": "ExtChange", "Q": "Fresh", "R": "DailyVal", "S": "Materials", "T": "FilingText", "U": "RiskMarks", "V": "BearStory",
    }
    for key, label in labels.items():
        r = results.get(key, {})
        sev = _result_severity(r)
        icon = r.get("icon") or _SEVERITY_ICON[sev]
        extra = f"{r.get('short','')}" if (sev or icon == "⚪") else ""
        parts.append(f"{label}{icon}{extra}")

    head = f"{globe} System Health {run_date}: {status}"
    if summary:
        head += f" | {summary}"
    return f"{head} | {' '.join(parts)}"


# ── 全体の重大度（[[SYSHEALTH-SEVERITY-MISMATCH-1]]、2026-10-11） ──────────
# 各項目の判定（✅・⚪→0、⚠️→1、🔴→2）の最大を全体の重大度とし、Discordの先頭の絵文字・文言・各欄の絵文字・
# Overallの行・終了コードをすべてこの値から出す。以前は先頭（全項目のokだけで🟢/🔴）・文言（HEALTHY/WARNINGの2通り）・
# 各欄（✅/⚠️の2通り）・終了コード（A・J・Mのcriticalだけを見る）が別々の判定から出ていて、10-11は🔴・WARNING・⚠️・2と食い違った
_SEVERITY_ICON = {0: "✅", 1: "⚠️", 2: "🔴"}
_OVERALL_HEAD = {0: "🟢", 1: "🟡", 2: "🔴"}
_OVERALL_WORD = {0: "HEALTHY", 1: "WARNING", 2: "CRITICAL"}


def _item_severity(label: str, ok: bool) -> int:
    """項目の判定: 問題なし（ok）→0、ラベルが🔴→2、それ以外の問題→1。
    okでも⚠️で始まるラベル（「未作成（スキップ）」等）は従来どおり問題に数えない。"""
    if ok:
        return 0
    return 2 if label.lstrip().startswith("🔴") else 1


def _result_severity(r: dict) -> int:
    if "severity" in r:
        return r["severity"]
    return 0 if r.get("ok", True) else 1


def _overall_severity(results: dict) -> int:
    return max((_result_severity(r) for r in results.values()), default=0)


def _exit_code(severity: int) -> int:
    """終了コード: 🔴（重大度2）があるときだけ1、⚠️だけなら0（2026-11-29。GitHub の失敗は本当に直す物があるときだけ鳴らす）"""
    return 1 if severity >= 2 else 0


def _overall_text(severity: int, n_problem: int) -> str:
    if severity == 0:
        return "✅ HEALTHY"
    return f"{_SEVERITY_ICON[severity]} {_OVERALL_WORD[severity]}（問題{n_problem}件）"


# ── メイン ───────────────────────────────────────────────────────────
_DAILY_DIR = os.path.join(_REPO_ROOT, "common", "market_data", "daily")
_SPLIT_SKIPS = os.path.join(_REPO_ROOT, "common", "market_data", "_split_reconcile_skips.json")


def _volume_zero_expected(symbol: str) -> bool:
    """出来高が0なのが普通の銘柄（指数・為替・先物・ドル指数）。『volume must be > 0』の印は想定内として数える"""
    return symbol.startswith("^") or symbol.endswith(("=X", "=F")) or symbol.startswith("DX-Y")


def _expected_warning(symbol: str, warning: str) -> bool:
    """想定内の印: 出来高0が普通の銘柄の『volume must be > 0』、為替（=X）の high ≥ close ≥ low の違反
    （為替は終値を別の気配で付けるため、Yahooの今の値でも high/low の外に終値が出る日がある。2026-11-28）"""
    if warning.startswith("volume must be > 0") and _volume_zero_expected(symbol):
        return True
    return warning.startswith("expected high >= close >= low") and symbol.endswith("=X")


def _split_skips_text(today: date, skips_path: Optional[str] = None, new_days: int = 14) -> tuple:
    """split_reconcile の走査で、連続性の確認により当てなかった銘柄（common/market_data/_split_reconcile_skips.json）。
    (全件数, 新しい件〈first_seen が new_days 日以内〉の表示の一覧)。表示: 銘柄・境の日付・比・割り戻したときの終値の動き"""
    try:
        with open(skips_path or _SPLIT_SKIPS, encoding="utf-8") as f:
            skips = (json.load(f) or {}).get("skips") or {}
    except (OSError, ValueError):
        return 0, []
    new = []
    for sym, k in sorted(skips.items()):
        try:
            fresh = date.fromisoformat(str(k.get("first_seen"))[:10]) >= today - timedelta(days=new_days)
        except ValueError:
            fresh = True
        if fresh:
            new.append(f"{sym} 境{k.get('boundary')} 比{k.get('ratio'):g} {k.get('date')}の終値が1日で{float(k.get('move', 0)):+.0%}（連続性で割り戻しを止めた）")
    return len(skips), new


def _check_r(today: Optional[date] = None, daily_dir: Optional[str] = None, window_days: int = 90, new_days: int = 7,
             skips_path: Optional[str] = None) -> dict:
    """日足の検証の印（common/market_data/daily/{T}.json の行の `_validation_warnings`。取得時の検証で、保存はするが印を付ける）。
    直近 window_days 日の印の行数・銘柄数を数え、**想定内**（出来高0が普通の指数・為替・先物の volume の印、為替の high ≥ close ≥ low の違反）と**それ以外**に分ける。
    それ以外の印が直近 new_days 日の行に新しく出ていたら ⚠️（銘柄・日付・印の種類）。過去の日足は書き換えない（2026-11-28）"""
    today = today or date.today()
    ddir = daily_dir or _DAILY_DIR
    win_from, new_from = today - timedelta(days=window_days), today - timedelta(days=new_days)
    expected_rows = other_rows = 0
    syms_other: set = set()
    new_items = []
    try:
        files = sorted(glob.glob(os.path.join(ddir, "*.json")))
        for fp in files:
            sym = os.path.basename(fp)[:-5]
            with open(fp, encoding="utf-8") as f:
                doc = json.load(f)
            rows = next((v for v in doc.values() if isinstance(v, list) and v and isinstance(v[0], dict) and "date" in v[0]), [])                 if isinstance(doc, dict) else (doc if isinstance(doc, list) else [])
            for r in rows:
                warns = r.get("_validation_warnings") or []
                if not warns:
                    continue
                try:
                    d = date.fromisoformat(str(r.get("date"))[:10])
                except ValueError:
                    continue
                if d < win_from:
                    continue
                others = [w for w in warns if not _expected_warning(sym, w)]
                if others:
                    other_rows += 1
                    syms_other.add(sym)
                    if d >= new_from:
                        kind = others[0].split(" (got")[0][:40]
                        new_items.append(f"{sym} {d.isoformat()} {kind}")
                else:
                    expected_rows += 1
    except Exception as e:  # noqa: BLE001
        return {"label": f"⚠️  日足を読めない: {type(e).__name__}", "ok": False, "detail": "日足を読めない", "severity": 1, "critical": False}
    head = (f"直近{window_days}日の印 {other_rows + expected_rows}行（想定内 {expected_rows}・それ以外 {other_rows}行/{len(syms_other)}銘柄）")
    n_skips, new_skips = _split_skips_text(today, skips_path)
    if n_skips:
        head += f" / 割り戻しの[SKIP] {n_skips}件"
    if new_skips:
        more_s = " / ".join(new_skips[:2]) + (f" ほか{len(new_skips) - 2}件" if len(new_skips) > 2 else "")
        new_items_label = f" / 新しい[SKIP] {len(new_skips)}件: {more_s}"
    else:
        new_items_label = ""
    if new_skips and not new_items:
        return {"label": f"⚠️  {head}{new_items_label}", "ok": False, "detail": f"新しいSKIP{len(new_skips)}件", "severity": 1,
                "critical": False, "new": new_skips}
    if new_items:
        more = f" ほか{len(new_items) - 3}件" if len(new_items) > 3 else ""
        shown = "、".join(new_items[:3]) + more
        return {"label": f"⚠️  {head} / 直近{new_days}日の新しい印 {len(new_items)}件: {shown}{new_items_label}", "ok": False,
                "detail": f"新しい印{len(new_items)}件" + (f"・新しいSKIP{len(new_skips)}件" if new_skips else ""), "severity": 1,
                "critical": False, "new": new_items + new_skips}
    return {"label": f"✅ {head} / 直近{new_days}日の新しい印0", "ok": True, "detail": "", "severity": 0, "critical": False, "new": []}


def main() -> int:
    from common.notify import consume_notify_flag
    consume_notify_flag()      # --notify（手元の実行でも Discord に送る）。付けなければ GitHub Actions の中だけ送る
    parser = argparse.ArgumentParser(description="全システム健全性チェック")
    parser.add_argument("--quiet", action="store_true", help="コンソール出力を省略")
    parser.add_argument("--write-history", action="store_true",
                        help="問題ごとの継続日数の記録（common/_health_history.json）に今日の分を書く（System_Health.yml だけが付ける。"
                             "付けない実行は記録を読むだけで書かない）")
    args = parser.parse_args()

    today    = date.today().isoformat()
    tickers  = get_registered_tickers()

    if not args.quiet:
        print(f"\n=== System Health Check {today} ===")

    # 各チェック実行
    label_a, ok_a, det_a = check_a_sec(tickers)
    label_b, ok_b, det_b = check_b_score_history(tickers)
    label_c, ok_c, det_c = check_c_latest(tickers)
    label_d, ok_d, det_d = check_d_actions()
    label_e, ok_e, det_e = check_e_silo()
    label_f, ok_f, det_f = check_f_tail()
    label_g, ok_g, det_g = check_g_hypecore()
    label_h, ok_h, det_h = check_h_config()
    label_i, ok_i, det_i = check_i_eps()
    j = _check_j()
    label_j, ok_j, det_j = j["label"], j["ok"], j["detail"]
    label_k, ok_k, det_k = check_k_ticker_audit()
    label_l, ok_l, det_l = check_l_macro_data()
    m = _check_m()
    label_m, ok_m, det_m = m["label"], m["ok"], m["detail"]
    n = _check_n()
    label_n, ok_n, det_n = n["label"], n["ok"], n["detail"]
    o = _check_o()
    label_o, ok_o, det_o = o["label"], o["ok"], o["detail"]
    p = _check_p()
    label_p, ok_p, det_p = p["label"], p["ok"], p["detail"]
    q = _check_q()
    label_q, ok_q, det_q = q["label"], q["ok"], q["detail"]
    r = _check_r()
    label_r, ok_r, det_r = r["label"], r["ok"], r["detail"]
    s_ = _check_s()
    label_s, ok_s, det_s = s_["label"], s_["ok"], s_["detail"]
    t_ = _check_t()
    label_t, ok_t, det_t = t_["label"], t_["ok"], t_["detail"]
    u_ = _check_u()
    label_u, ok_u, det_u = u_["label"], u_["ok"], u_["detail"]
    v_ = _check_v()
    label_v, ok_v, det_v = v_["label"], v_["ok"], v_["detail"]

    results = {
        "A": {"ok": ok_a, "short": det_a.split("件")[0] + "件" if "件" in det_a else det_a[:10]},
        "B": {"ok": ok_b, "short": det_b.split("件")[0] + "件" if "件" in det_b else det_b[:10]},
        "C": {"ok": ok_c, "short": det_c.split("）")[0] + "）" if "）" in det_c else det_c[:10]},
        "D": {"ok": ok_d, "short": det_d[:20]},
        "E": {"ok": ok_e, "short": det_e[:20]},
        "F": {"ok": ok_f, "short": det_f[:20]},
        "G": {"ok": ok_g, "short": det_g[:20]},
        "H": {"ok": ok_h, "short": det_h[:20]},
        "I": {"ok": ok_i, "short": det_i[:20]},
        # J・Kは切らない（どのワークフロー・銘柄かが通知から読めるように。[[SYSHEALTH-CRONRUNS-GUARD-CANCELLED-1]]）
        "J": {"ok": ok_j, "short": det_j},
        "K": {"ok": ok_k, "short": det_k},
        # Lも切らない（件数と先頭の系列名を全部の形で。以前は20文字で切って「BAMLH0A0H」になっていた）
        "L": {"ok": ok_l, "short": det_l},
        # Mも切らない（どの銘柄・何日かが通知から読めるように）
        "M": {"ok": ok_m, "short": det_m, "targets": m.get("targets") or {}},
        # N（見出しの積み足しの鮮度、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ①）も切らない（最新の取得の時刻が読めるように）
        "N": {"ok": ok_n, "short": det_n},
        # O（5分足の日ごとの保存、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ②）も切らない
        "O": {"ok": ok_o, "short": det_o},
        # P（外の変化・ばらつき、[[EXTERNAL-SOURCE-CHANGE-WATCH-1]]）も切らない（何が古いかが通知から読めるように）
        "P": {"ok": ok_p, "short": det_p},
        # Q（値の日付・鮮度、[[MARKETPULSE-REVIEW-EPIC-1]] 順1）も切らない（何が古いかが通知から読めるように）
        "Q": {"ok": ok_q, "short": det_q},
        # R（日足の検証の印、2026-11-28）も切らない（銘柄・日付が通知から読めるように）
        "R": {"ok": ok_r, "short": det_r},
        # S（大きく動いた日の事後分析の材料、[[MARKETPULSE-MOVE-POSTMORTEM-EPIC-1]] ③）も切らない
        "S": {"ok": ok_s, "short": det_s},
        # T（開示の本文の保存、[[STONKS-DEFICIT-REALITY-EPIC-1]] ③）も切らない（どの銘柄かが通知から読めるように）
        "T": {"ok": ok_t, "short": det_t},
        # U（リスクの印、[[STONKS-DEFICIT-REALITY-EPIC-1]] ④）も切らない（どの銘柄にどの印かが通知から読めるように）
        "U": {"ok": ok_u, "short": det_u},
        # V（弱気の筋書き、[[EXPECTATIONS-INVESTING-EPIC-1]] ③ 案B）も切らない（どの銘柄が古いかが通知から読めるように）
        "V": {"ok": ok_v, "short": det_v},
    }
    labels = {"A": label_a, "B": label_b, "C": label_c, "D": label_d, "E": label_e, "F": label_f, "G": label_g,
              "H": label_h, "I": label_i, "J": label_j, "K": label_k, "L": label_l, "M": label_m,
              "N": label_n, "O": label_o, "P": label_p, "Q": label_q, "R": label_r, "S": label_s, "T": label_t, "U": label_u, "V": label_v}
    for key, r in results.items():
        r["severity"] = _item_severity(labels[key], r["ok"])
    # Jは自身の判定（⚪初回待ちを含む）の絵文字をそのまま使う
    results["J"]["severity"] = j.get("severity", results["J"]["severity"])
    results["J"]["icon"] = j.get("icon") or _SEVERITY_ICON[results["J"]["severity"]]

    # 問題ごとの継続日数・🆕・3日続いたら🔴への昇格・確認済みの台帳（common/health_history.py）
    from common import health_history as hh
    problems = hh.problem_keys(results, p)
    history = hh.load_history()
    ack = hh.load_ack(today)
    tracked = hh.track(history, today, problems, ack)
    hh.apply_to_results(results, tracked)
    summary = hh.summary_text(tracked)
    severity  = _overall_severity(results)
    n_problem = len(hh.counted(tracked))
    if args.write_history:
        hh.save_history(history, today, problems, tracked, severity)

    if not args.quiet:
        print(f"[A] SEC Data:      {label_a}")
        print(f"[B] ScoreHistory:  {label_b}")
        print(f"[C] Latest JSON:   {label_c}")
        print(f"[D] Actions:       {label_d}")
        print(f"[E] StonksSilo:    {label_e}")
        print(f"[F] TailCtrl:      {label_f}")
        print(f"[G] HypeCore:      {label_g}")
        print(f"[H] Config:        {label_h}")
        print(f"[I] EPS Analyzer:  {label_i}")
        print(f"[J] CronRuns:      {label_j}")
        print(f"[K] TickerAudit:   {label_k}")
        print(f"[L] MacroData:     {label_l}")
        print(f"[M] SecFreshness:  {label_m}")
        print(f"[N] Headlines:     {label_n}")
        print(f"[O] Intraday:      {label_o}")
        print(f"[P] ExternalChange: {label_p}")
        print(f"[Q] Freshness:     {label_q}")
        print(f"[R] DailyValidation: {label_r}")
        print(f"[S] Materials:     {label_s}")
        print(f"[T] FilingText:    {label_t}")
        print(f"[U] RiskMarks:     {label_u}")
        print(f"Overall: {_overall_text(severity, n_problem)}")
        if summary:
            print(f"継続: {summary}")
        for key, tr in sorted(tracked.items(), key=lambda kv: (-kv[1]["severity"], kv[1]["first_seen"])):
            mark = "⚪確認済み" if tr["acknowledged"] else ("🔴" if tr["severity"] >= 2 else "⚠️")
            print(f"  {mark}{' 🆕' if tr['new'] else ''} [{tr['item']}] {tr['text'][:70]}（{tr['first_seen']}から{tr['streak_days']}日連続"
                  f"{'・3日以上続くため昇格' if tr['escalated'] else ''}）")
        print()

    # Discord 通知
    one_line = build_one_line(today, results, summary)
    sent = post_discord(one_line)
    if not args.quiet:
        print(discord_notify_label(sent))

    # 終了コードは🔴があるときだけ1（⚠️だけなら0。2026-11-29: ⚠️が1つでも1にしていたため、11-23から毎日 failure になり
    # 失敗が日常になって6日間気づけなかった）。🔴は、SEC content異常（Aの重大）・ワークフロー異常（Jの🔴）・SECの一次データの鮮度（Mの🔴）・
    # 台帳に無い⚠️が3日続いた問題の昇格（common/health_history.py）
    return _exit_code(severity)


if __name__ == "__main__":
    sys.exit(main())
