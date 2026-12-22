"""
common/sec_data/roic.py

ROIC（投下資本利益率）計算の共有モジュール。
[[HYPECORE-EXPECTATION-FRAMEWORK-EPIC-1]]④実装（2026-09-23）で、
`src/value/tanuki_valuation/pipeline.py::_calc_roic_wacc_ratio()`から
切り出した。TANUKI VALUATION（Moat Score・RICE-1 vc_factor向け、最新
1年のみ）・EPS Analyzer（経営者実行力評価の参考指標向け、複数年の
トレンド）の両方から呼び出される。

ROIC = NOPAT / Invested_Capital
NOPAT = Operating_Income × (1 - 21%)（実効税率固定）
Invested_Capital = Equity + Net_Debt（総資本 - 現金）

**投下資本の材料の作り方はこのファイルの invested_capital_parts() の1か所**（[[ROIC-PERIOD-MIX-1]]、2026-12-20）。
TANUKI の ROIC・g_fundamental（pipeline._calc_g_fundamental）・EPS Analyzer の ROIC の推移（execution_metrics）・
reader.get_net_cash の長期債務の確認が呼ぶ。別の期の値での代用はしない（以前は年次の長期債務が None か 0 のとき最新四半期の
債務、年次の営業利益が None のとき直近4四半期の TTM 営業利益で代用し、GEV で期が混ざって ROIC が 21%〈正しくは 41%〉に出ていた）。
年次の長期債務が None のときは、その年次の申告の貸借対照表に借入金の行が無いと bs_lines が確かめた期だけ 0
（lt_debt_basis="bs_lines_no_row"）。確かめられない期は ROIC を欠けにして理由 "debt_unconfirmed" を返す。
"""
import json
import os
from typing import Callable, Optional


def invested_capital(equity: float, total_debt: float, cash: float) -> float:
    """投下資本 = 純資産 + 有利子負債 − 現金（この式を書くのはここだけ。CHECK-INV-3 の invested_capital）"""
    return equity + total_debt - cash


def _record_end(bs_lines, rec: dict) -> Optional[str]:
    """申告の貸借対照表の当期の時点。現金の行が無い申告（GEV）は、載っている行のいちばん新しい時点"""
    ds = [d for (_k, d) in bs_lines.record_values(rec)]
    return max(ds) if ds else None


def _layer3_has_long_term_debt(ticker: str, end: Optional[str]) -> bool:
    """Layer3 の long_term_debt に、期末 end の値（0 でも）があるか（どの申告の値でも）。作れなければ False"""
    if not end:
        return False
    try:
        import contextlib
        import io
        from .layer3_builder import build_ticker_store
        with contextlib.redirect_stdout(io.StringIO()):
            store = build_ticker_store(ticker)
        entries = ((store or {}).get("fields") or {}).get("long_term_debt", {}).get("entries") or []
        return any(e.get("end") == end and e.get("val") is not None for e in entries)
    except Exception:
        return False


def resolve_long_term_debt(ticker: str, data_dir: str, ann: dict) -> tuple:
    """年次ファイルの長期債務を、別の期で代用せずに決める。戻り値: (値 or None, 根拠)

    根拠: "reported"（年次の値。明示の 0 を含む）・"bs_lines_no_row"（年次の値は None だが、その年次の申告の貸借対照表に
    借入金の行も近い名前の行も無いと bs_lines が確かめた＝0）・"unconfirmed"（確かめられない＝値は None）

    「行なし」は、その年次の申告1つの貸借対照表だけを見た判定。Layer3 に同じ期末の値が（あとの申告の比較列などで）
    あるなら 0 とは言えないので "unconfirmed" にする（GEV FY2025: 10-K に行が無く、2026Q3 の 10-Q の比較列に 265M）
    """
    bs = ann.get("bs") or {}
    v = bs.get("long_term_debt")
    if v is not None:
        return v, "reported"
    prov = ann.get("bs_provenance") or {}
    accn = None
    for k in ("stockholders_equity", "total_equity", "cash_and_equivalents"):
        accn = (prov.get(k) or {}).get("accn")
        if accn:
            break
    if accn:
        from . import bs_lines
        recs = bs_lines.load_records(ticker, data_dir)
        rec = recs.get(accn)
        if rec and rec.get("status") == "ok" and rec.get("concepts") and \
                "long_term_debt" in bs_lines.zero_fields_with_10k(rec, recs):
            if _layer3_has_long_term_debt(ticker, _record_end(bs_lines, rec)):
                return None, "unconfirmed"
            return 0.0, "bs_lines_no_row"
    return None, "unconfirmed"


def invested_capital_parts(ticker: str, repo_root: str, year: Optional[int] = None,
                           stop_at_loss: bool = False) -> tuple:
    """投下資本の材料（営業利益・純資産・長期債務・短期債務・現金）を年次ファイル1つから作る（1か所）。

    戻り値: (材料の dict, "ok") または (None, 理由コード)。dict は year・oi・equity・lt_debt・st_debt・cash・lt_debt_basis。
    stop_at_loss=True のとき、NOPAT<=0（営業赤字）は "reported_negative_oi"（ROIC 用。g_fundamental は自分で判定する）。
    理由コード: no_sec_dir・no_annual_data・year_not_found・no_operating_income・reported_negative_oi・
    missing_equity_data・missing_cash_data・debt_unconfirmed・exception
    """
    sec_dir = os.path.join(repo_root, "common", "sec_data", "data", ticker)
    if not os.path.exists(sec_dir):
        return None, "no_sec_dir"
    years = sorted([
        int(fn[7:11]) for fn in os.listdir(sec_dir)
        if fn.startswith("annual_") and fn.endswith(".json") and fn[7:11].isdigit()
    ])
    if not years:
        return None, "no_annual_data"
    target_year = year if year is not None else years[-1]
    if year is not None and year not in years:
        return None, "year_not_found"
    try:
        with open(os.path.join(sec_dir, f"annual_{target_year}.json"), encoding="utf-8") as f:
            ann = json.load(f)
        pl = ann.get("pl", {})
        bs = ann.get("bs", {})
        oi = pl.get("operating_income")
        if oi is None:
            return None, "no_operating_income"      # TTM の代用はしない（別の期・別の定義）
        if stop_at_loss and oi * (1 - 0.21) <= 0:
            return None, "reported_negative_oi"
        _equity_se = bs.get("stockholders_equity")
        _equity_te = bs.get("total_equity")
        _cash_raw = bs.get("cash_and_equivalents")
        if _equity_se is None and _equity_te is None:
            return None, "missing_equity_data"
        if _cash_raw is None:
            return None, "missing_cash_data"
        lt_debt, basis = resolve_long_term_debt(ticker, os.path.join(repo_root, "common", "sec_data", "data"), ann)
        if lt_debt is None:
            return None, "debt_unconfirmed"
        return {
            "year": target_year, "oi": oi,
            "equity": _equity_se or _equity_te or 0,
            "lt_debt": lt_debt, "lt_debt_basis": basis,
            "st_debt": bs.get("short_term_debt") or 0,
            "cash": _cash_raw,
        }, "ok"
    except Exception:
        return None, "exception"


def calc_roic_wacc_ratio(
    ticker: str,
    repo_root: str,
    wacc_rm: float = 0.10,
    year: Optional[int] = None,
) -> tuple:
    """年次データから ROIC/WACC_Rm を計算（RICE-1 価値創造係数）

    戻り値: (ROIC/wacc_rm または None, 理由コード)
    （例: ROIC=15%・WACC=10% → (1.5, "ok")）

    Args:
        ticker: 銘柄コード
        repo_root: リポジトリルート（`common/sec_data/data/{ticker}/`の
                    親を特定するため）
        wacc_rm: WACC（Rmベース、デフォルト10%）
        year: 対象年度を明示指定する場合（複数年トレンド計算向け）。
                    Noneの場合は最新年度を自動選択する（従来動作）

    [[MOAT-SCORE-PARTIAL-NULL-1]]: 理由コードはcalculate_moat_score()が
    Noneの原因別に扱い（真の赤字は算入、それ以外は除外）を判定するために
    使う。RICE-1側（vc_factor）は理由コードを見ず、値がNoneかどうかのみで
    判定するため、本変更による既存挙動への影響はない。

    理由コード一覧:
      "ok"                      - 正常算出
      "reported_negative_oi"    - operating_incomeは取得できたがNOPAT<=0（真の赤字）
      "no_operating_income"     - operating_income自体が取得不能（標準タグ・
                                   parser.py再構成〈[[OPERATING-INCOME-
                                   EXTRACTION-GAP-1]]〉・TTMフォールバック
                                   いずれも失敗。2026-08-16時点で該当0件だが
                                   将来発生しうる真の欠損）
      "debt_unconfirmed"        - 年次の長期債務が None で、貸借対照表に行が無いと確かめられない
                                   （別の期で代用せず ROIC を欠けにする。moat は除外扱い）
      "missing_equity_data"/"missing_cash_data" - BS項目欠損
      "negative_invested_capital" - 投下資本が非正（自社株買い等で自己資本が
                                   大幅マイナスの銘柄。実際に赤字なのではなく
                                   測定不能なだけ）
      "roic_non_positive"       - ROICが0以下（invested_capital算出後の異常値）
      "roic_diverged_over10"    - ROICが1000%以上（測定アーティファクトの
                                   疑い。2026-08-16時点で該当0件、未検証）
      "no_sec_dir"/"no_annual_data"/"exception" - データ自体が存在しない
      "year_not_found"          - `year`を明示指定したが該当年度のannual
                                   JSONが存在しない
    """
    p, reason = invested_capital_parts(ticker, repo_root, year, stop_at_loss=True)
    if p is None:
        return None, reason
    try:
        nopat = p["oi"] * (1 - 0.21)
        ic = invested_capital(p["equity"], p["lt_debt"] + p["st_debt"], p["cash"])
        if ic <= 0:
            return None, "negative_invested_capital"
        roic = nopat / ic
        if roic <= 0:
            return None, "roic_non_positive"
        if roic >= 10.0:
            return None, "roic_diverged_over10"
        return roic / wacc_rm, "ok"
    except Exception:
        return None, "exception"
