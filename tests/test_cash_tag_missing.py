"""
tests/test_cash_tag_missing.py

[[CASH-TAG-MISSING-1]]の回帰テスト。

tag_definitions.py::TAG_CANDIDATES["CASH_AND_EQUIVALENTS"]へASU 2016-18
対応タグ（CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents）
を追加し、GEV/SITM等（従来3タグのいずれも報告していない銘柄）の
cash_and_equivalents欠落を解消した。一方、CPRT/HEIは従来タグ
（CashAndCashEquivalentsAtCarryingValue）が引き続き機能しているにも
かかわらず新タグの方が新しい年度まで報告されているため、無対応だと
_extract_values_best_candidate()の「最新annual年が新しい候補が全期間の
勝者になる」設計により機能していた期間まで過大計上（制限付き現金混入）
に置き換わってしまう。quarterly.py::TICKER_RESTRICTIONSのcash_concept
上書きで両銘柄を既存タグへ固定し、この回帰を防いでいる。

実行方法:
    python -m pytest tests/test_cash_tag_missing.py -v
"""

from common.sec_data.tag_definitions import TAG_CANDIDATES
from common.sec_data.ticker_overrides import TICKER_RESTRICTIONS


def _entry(start, end, val, fy, accn="0000000000-00-000001", fp="FY", form="10-K", filed=None):
    return {
        "start": start, "end": end, "val": val, "accn": accn,
        "fp": fp, "fy": fy, "form": form, "filed": filed or (end + "T00:00:00"),
    }


class TestNewTagRegisteredAsCandidate:
    def test_new_asu_tag_present_in_candidates(self):
        assert (
            "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
            in TAG_CANDIDATES["CASH_AND_EQUIVALENTS"]
        )


class TestCprtHeiPinnedToOriginalTag:
    """CPRT/HEI型: 新タグの方が新しい年度まで報告されているケースの
    シミュレーション。オーバーライド無しではより新しい候補が全期間の
    勝者になってしまうが、cash_concept上書きで既存タグに固定される"""

    def _make_us_gaap(self):
        return {
            "CashAndCashEquivalentsAtCarryingValue": {"units": {"USD": [
                _entry("2019-01-01", "2019-12-31", 500_000_000, fy=2019),
            ]}},
            "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents": {"units": {"USD": [
                _entry("2019-01-01", "2019-12-31", 520_000_000, fy=2019),
                _entry("2025-01-01", "2025-12-31", 900_000_000, fy=2025),
            ]}},
        }

    def test_cprt_and_hei_cash_pins_removed_in_7e(self):
        """段7e（2026-12-23）: Layer3 の期ごとの優先順位マージで旧規則の問題は起きない。CPRT は FY2023 の10-Kから貸借対照表の
        現金の行のタグ自体が制限付き現金入りに替わったので、固定すると2023年以降が欠けていた"""
        assert "cash_concept" not in TICKER_RESTRICTIONS.get("CPRT", {})
        assert "HEI" not in TICKER_RESTRICTIONS
