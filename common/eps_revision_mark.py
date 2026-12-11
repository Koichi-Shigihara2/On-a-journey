"""EPS 予想の改定の印（[[EPS-REVISION-OUTLOOK-MARK-1]]、2026-12-11 実装）。判定は**この1か所**。

目的は「見通しの悪化の確認（遅れて追う印）」。予測とは書かない。**表示だけ**で、理論株価・funda・判定・stage は変えない（method_change に登録しない）。
読み手: 恐怖の局面（src/universe/fear_regime.py）・TANUKI VALUATION の個別画面（stock.html）・TANUKI SCORE。画面は latest.json の
`eps_revision_mark` を読むだけで、規則の数字を持たない。

規則B（2026-11-28 Koichi 決定）: 当四半期（0q）の予想 EPS が30日前比 −5% 以下、または、正味の改定（上−下、30日）が −3件以下かつ予想 EPS が −2% 以下。
元は common/market_data の attributes/{T}.json の `estimates`（eps_trend・eps_revisions。Market Data Weekly で週1回、監視銘柄だけ）。
取れない銘柄は None（「確認できない」）。
"""
from __future__ import annotations

from typing import Optional

PERIOD = "0q"
EPS_DROP_MAX = -0.05             # 当四半期の予想 EPS が30日前比 −5% 以下
NET_REV_MAX = -3                 # または、正味の改定（上−下）が −3件以下
EPS_DROP_WITH_NET_MAX = -0.02    # かつ予想 EPS が −2% 以下

LABEL = "見通し悪化の印"
RULE_TEXT = (f"当四半期の予想 EPS が30日前比 {round(EPS_DROP_MAX * 100)}% 以下、または、正味の改定（上−下）が {NET_REV_MAX} 件以下かつ "
             f"{round(EPS_DROP_WITH_NET_MAX * 100)}% 以下。見通しの悪化の確認（遅れて追う印）であって、予測ではない")


def evaluate(estimates: Optional[dict]) -> Optional[dict]:
    est = estimates or {}
    tr = (est.get("eps_trend") or {}).get(PERIOD) or {}
    rv = (est.get("eps_revisions") or {}).get(PERIOD) or {}
    cur, old = tr.get("current"), tr.get("ago_30d")
    if not cur or not old:
        return None
    chg = cur / old - 1
    up, dn = rv.get("up_30d") or 0, rv.get("down_30d") or 0
    net = up - dn
    out = {"marked": bool(chg <= EPS_DROP_MAX or (net <= NET_REV_MAX and chg <= EPS_DROP_WITH_NET_MAX)),
           "eps_change_pct": round(chg * 100, 1), "net_revisions": net, "up_30d": up, "down_30d": dn}
    if est.get("fetched_at"):
        out["estimates_fetched_at"] = est["fetched_at"]
    return out


def build(ticker: str) -> Optional[dict]:
    try:
        from common.market_data.reader import get_attributes
        return evaluate((get_attributes(ticker) or {}).get("estimates"))
    except Exception:
        return None
