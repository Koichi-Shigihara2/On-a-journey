"""Layer3（と normalized）の保持期間を、読み手が要る長さから決める（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段0、2026-11-11）。

年数を手で書かない。読み手の側の定数（ここ1か所）から導く:
  - ROE_AVG_YEARS: 年次を一番長く読む読み手＝reader.get_roe_avg_detail（TANUKIのROE平均）の年数
  - TTM_POINTS: TTMの系列の点数（ttm_calculator.calc_ttm_series の n_periods。約1年ずつ遡る）
四半期: TTMの最後の点は (点数-1) 年前の四半期末から、その4四半期（1年）と提出の遅れ（0.75年）に及ぶ
年次: 年次を読む年数と、四半期の期間に1年足した年数（Q4の逆算に要る）の長い方
"""
import math

ROE_AVG_YEARS = 10
TTM_POINTS = 6
FILING_LAG_YEARS = 0.75

QUARTERLY_YEARS = math.ceil((TTM_POINTS - 1) + 1 + FILING_LAG_YEARS)
# 確認済みの 0 を過去に遡って探す読み手（reader._lookup_last_confirmed_zero_year、年数に上限が無い）が要る年数。
# 2026-12-19 の測定で101銘柄の最大は13年前（ANET の短期債務・長期債務）。上限を超えたらテスト（tests/test_retention.py）が落ちる
ZERO_LOOKUP_YEARS = 13

ANNUAL_YEARS = max(ROE_AVG_YEARS, ZERO_LOOKUP_YEARS, QUARTERLY_YEARS) + 1


# ── 保持期間の起点（[[LAYER3-RETENTION-ANCHOR-1]]、2026-12-27） ──
# 以前は「今日 − 年数×365日」で切っていたため、日付が進むだけで古い期が外れ、保存済みのファイルと作り直した値が食い違った（CHECK-31 / NG-31）。
# 起点は「その銘柄の company_facts の 10-K・10-Q（10-K/A 等を含む）の報告期末のうち最新の日」。銘柄ごとに1つで、タグごとには求めない
# （申告の止まったタグの古い値が残るため）。表紙の日付（dei）と、提出日より後の期末は使わない。年数（QUARTERLY_YEARS・ANNUAL_YEARS）は変えない。
# instance 由来の行（instance_facts.json）は update.py が company_facts に足して保存するので、company_facts だけを見れば足りる。
import contextlib
import contextvars
import datetime as _dt
from typing import Any, Dict, Iterator, Optional, Tuple

_ANCHOR: "contextvars.ContextVar[Optional[str]]" = contextvars.ContextVar("retention_anchor", default=None)
_ANCHOR_FORMS = ("10-K", "10-Q")


class RetentionAnchorError(ValueError):
    """保持期間の起点が求められない（10-K・10-Q の報告期末が company_facts に無い）。黙って今日には戻さない"""


def retention_anchor(company_facts: Optional[Dict[str, Any]]) -> str:
    """その銘柄の保持期間の起点（ISO 日付）。起点を求めるのはここ1か所。"""
    best = ""
    for taxonomy, concepts in ((company_facts or {}).get("facts") or {}).items():
        if taxonomy == "dei":
            continue                                    # 表紙の日付は提出の後の日付になる
        for body in (concepts or {}).values():
            for rows in ((body or {}).get("units") or {}).values():
                for r in rows:
                    end, filed = r.get("end"), r.get("filed")
                    if not end or not filed or not str(r.get("form") or "").startswith(_ANCHOR_FORMS):
                        continue
                    if end > filed:                     # 提出日より後の期末（将来の満期日など）は報告期ではない
                        continue
                    if end > best:
                        best = end
    if not best:
        raise RetentionAnchorError("company_facts に 10-K・10-Q の報告期末が無く、保持期間の起点を決められない")
    _dt.date.fromisoformat(best)
    return best


def cutoffs(anchor: str, quarterly_years: float, annual_years: float) -> Tuple[str, str]:
    """起点から数えた四半期・年次の切り日（これ以降の期末を残す）"""
    a = _dt.date.fromisoformat(anchor)
    return ((a - _dt.timedelta(days=quarterly_years * 365)).isoformat(),
            (a - _dt.timedelta(days=annual_years * 365)).isoformat())


@contextlib.contextmanager
def anchor_scope(company_facts: Optional[Dict[str, Any]] = None, anchor: Optional[str] = None) -> Iterator[str]:
    """この中で _process_entries が使う起点を決める（銘柄の入口で1回）。anchor を直接渡せるのはテスト用"""
    a = anchor or retention_anchor(company_facts)
    token = _ANCHOR.set(a)
    try:
        yield a
    finally:
        _ANCHOR.reset(token)


def current_anchor() -> str:
    a = _ANCHOR.get()
    if a is None:
        raise RetentionAnchorError("保持期間の起点が決まっていない（銘柄の入口で anchor_scope を通していない）。今日には戻さない")
    return a


def anchored(get_company_facts):
    """銘柄の入口の関数に付ける。呼び出しの引数から company_facts を取り（get_company_facts(*args, **kwargs)）、その銘柄の起点を決めて中を呼ぶ。
    company_facts が None なら起点は要らない（関数がそのまま None を返す）。関数の名前・呼び方は変わらない"""
    import functools

    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            cf = get_company_facts(*args, **kwargs)
            if cf is None:
                return fn(*args, **kwargs)
            with anchor_scope(cf):
                return fn(*args, **kwargs)
        return wrapper
    return deco
