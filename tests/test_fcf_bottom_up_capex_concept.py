"""
tests/test_fcf_bottom_up_capex_concept.py

[[FCF-CONVRATE-LOWER-DIVERGENCE-1]]ボトムアップFCF移行の一環。

LYFTはCAPITAL_EXPENDITURE標準候補4タグ（PaymentsToAcquireProperty
PlantAndEquipment等）を一度も申告しておらず、実際に計上しているのは
候補リスト外のCapitalizedComputerSoftwareAdditionsのみ（company_facts.json
で実測確認済み）。quarterly.py::TICKER_RESTRICTIONS["LYFT"]["capex_concept"]
でLYFT限定オーバーライドとし、parser.py::_parse_company_facts()（の
capital_expenditure抽出箇所）でそのタグのみを使用するよう配線した。

グローバル候補リストへ追加しなかった理由: 他21銘柄（AAPL/AMZN/APP等）も
同タグを申告しており、うちAPPは既存のquarterly.py::TICKER_RESTRICTIONS
["APP"]["exclude"]=["CapEx"]（TTM側限定の除外設定）と意図せず干渉する
リスクがあるため。

あわせて決済/フロート型事業（LYFT/PAYS/FLYW）の運転資本を可視化する
開示専用フィールド（insurance_reserves/restricted_cash、DCF計算には
未使用）の追加も回帰テストする。

実行方法:
    python -m pytest tests/test_fcf_bottom_up_capex_concept.py -v
"""

from common.sec_data.ticker_overrides import TICKER_RESTRICTIONS
from common.sec_data.tag_definitions import TAG_CANDIDATES


def _entry(start, end, val, fy, accn="0000000000-00-000001", fp="FY", form="10-K", filed=None):
    return {
        "start": start, "end": end, "val": val, "accn": accn,
        "fp": fp, "fy": fy, "form": form, "filed": filed or (end + "T00:00:00"),
    }


class TestLyftCapexConceptOverride:
    def test_lyft_override_removed_and_vz_loar_are_per_ticker(self):
        """[[FCF-DEFINITION-SINGLE-SOURCE-1]] 段1（2026-11-02）: LYFTの上書き（ソフトウェアの資産化、2024・2025年は0）はやめ、
        10-Kの値をfact_overrides.jsonに。VZ・LOARはCF計算書のCapExの行が候補外のタグで、銘柄別のcapex_concept
        （全体の候補に足すとFCX・VZの過去の値が変わる）"""
        assert "capex_concept" not in TICKER_RESTRICTIONS.get("LYFT", {})
        assert "VZ" not in TICKER_RESTRICTIONS   # 2026-11-23に登録を抹消（UNIVERSE-REBALANCE-2026Q4-1）
        assert "LOAR" not in TICKER_RESTRICTIONS   # 段7e（2026-12-23）に外した。cf_lines（申告のCF計算書の行）が値を持つ
        for tag in ("PaymentsToAcquireOtherProductiveAssets", "PaymentsForProceedsFromProductiveAssets"):
            assert tag not in TAG_CANDIDATES["CAPITAL_EXPENDITURE"]
