"""
common/sec_data/ticker_overrides.py
責務: 銘柄ごとの固定（Layer3 の設定）。どのタグを採るか・どの項目を使わないかを、銘柄ごとに引用つきの理由と一緒に持つ。
（[[PARSER-LAYER3-SINGLE-SOURCE-1]] 段7e、2026-12-23。それまでは quarterly.py の TICKER_RESTRICTIONS だった。parser.py の廃止で、表だけ移した）

読み手: layer3_builder.py（概念の差し替え・追加・除外・cross_filing_tags）・quarterly.py（normalized の経路）・reader.py（ファイナンス・リース）。
固定した理由と、機械的な判定を5条件試した記録は docs/architecture/PARSER_LAYER3_STAGE7E_STEP0.md §2・§2.2。
fact_overrides.json（引用つきの事実の差し替え）は年次のセルにしか当てられないので、四半期・TTM に値を持つ固定はここに置く。
キー: exclude（項目を使わない）・*_concept（そのタグだけを採る）・*_concept_fallback（固定したタグに値が無い期だけ使う）・
cogs_concept（候補の末尾に足す）・cross_filing_tags（期とフォームを指定した合算）・note（注記だけ。読み手なし）。
"""

# 銘柄別の固定（ハードコード。固定の理由はそれぞれのコメントに残す）
TICKER_RESTRICTIONS: dict[str, dict] = {
    # MSFT: D&A は使わない（段7e、2026-12-23。固定の理由を原本で確かめた）。
    # CF計算書の行は「Depreciation, amortization, and other」（FY2026 10-K accn 0001193125-26-323660 の R6:
    # FY2026 38,534・FY2025 29,433・FY2024 20,958〈百万ドル〉）で、us-gaap の D&A の合計タグは company_facts に無い。
    # 外すと Depreciation＋AmortizationOfIntangibleAssets の部分和（FY2025 28.0B・FY2024 20.0B）が入り、行より小さい。
    # 初期 commit（2026-05-07 d6420c5e3d）からの固定。2026-09-24 に Layer3 がこの表を読み始めて効く
    "MSFT":  {"exclude": ["DA"]},
    # 金融系: Revenueタグを銀行固有のタグに上書き
    # 【調査済み 2026-05-20】
    # SOFIは "Revenues" タグを申告していない。
    # フォールバックで RevenueFromContractWithCustomerExcludingAssessedTax(~130M, 手数料のみ)と
    # RevenuesNetOfInterestExpense(~1100M, 全社収益)が同一end/start/filedでマージされ、
    # max(filed)が不定になるため採用タグがランダムになる。
    # → revenue_concept で RevenuesNetOfInterestExpense に固定することが必須。
    # SOFI-DATA-1（2026-06-24発見・2026-07-13パイプライン恒久化）:
    # 銀行免許取得後（2022年以降）LongTermDebt/LongTermDebtNoncurrentタグの
    # 申告を停止し、短期+長期合算タグDebtLongtermAndShorttermCombinedAmountに
    # 移行。standard fallbackへの追加はAVGO/VZ等の無関係な既存LTDebtデータにも
    # 波及することを検証で確認したため、SOFI限定のticker_restrictionsとした。
    # FY52WEEK-BS-STI-OVERRIDE-DESIGN-1（2026-07-19）: short_term_investments
    # もBS本体「Investment securities」全体を表すOtherInvestmentsタグに固定。
    # 当初想定していたAvailableForSaleSecuritiesDebtSecuritiesはAFS分類分の
    # サブセット（FY2025時点で95.3%のみ）しか捕捉できず、残差はNote 15
    # （公正価値ヒエラルキー）に含まれる非AFS分類の資産担保証券・残余持分
    # （証券化VIE由来）であることを一次情報で確認済み。OtherInvestmentsは
    # BS「Investment securities」合計と全期間で完全一致する。
    "SOFI": {
        "revenue_concept": "RevenuesNetOfInterestExpense",
        "ltdebt_concept": "DebtLongtermAndShorttermCombinedAmount",
        "sti_concept": "OtherInvestments",
        "note": "フィンテック銀行。Revenuesタグなし。フォールバックが"
                "RevenueFromContract(130M=手数料のみ)とRevenuesNetOfInterest(1100M=全社収益)を"
                "混在させ採用タグが不定になる。revenue_conceptで単一タグに固定が必須。"
                "LTDebtも2022年以降LongTermDebt系タグの申告を停止しており"
                "ltdebt_conceptで単一タグに固定が必須。short_term_investmentsは"
                "非分類BS（流動/非流動を区分しない銀行持株会社）のため"
                "sti_conceptで単一タグ（OtherInvestments、BS合計と完全一致）に固定。",
    },
    # BUG-REV-SPAC-1 (2026-06-12 修正)
    # IONQの2022年10-KにおいてRevenuesタグが$1,235M (SPAC関連資金調達額) を誤タグして報告している。
    # merge_all_tags=True + 同一end_date (2022-12-31) でRevenuesが先頭タグのため勝ち、
    # 正しい営業収益RevenueFromContractWithCustomer($11.1M)が採用されない。
    # → revenue_conceptで正しいタグに固定。
    "IONQ": {
        "revenue_concept": "RevenueFromContractWithCustomerExcludingAssessedTax",
        "note": "量子コンピューティング企業。2022年10-KのRevenuesタグが"
                "SPAC調達金($1,235M)を誤タグ。正しい営業収益は"
                "RevenueFromContractWithCustomerExcludingAssessedTax($11.1M)。",
    },
    # FY52WEEK-BS-STI-OVERRIDE-DESIGN-1（2026-07-19）:
    # short_term_investmentsのXBRL_MAPPING標準候補群（Current接尾辞系タグ）は
    # KLAC/TER/Vいずれも数年前に申告停止済みで機能しない。かつ正しいタグが
    # 汎用的な名称（他銘柄でも別の意味で広く使われる）のためグローバル候補
    # リストへは追加せず、ticker限定のsti_conceptで固定する。
    "KLAC": {
        "sti_concept": "AvailableForSaleSecuritiesDebtSecurities",
        "note": "BACKLOG当初想定のAvailableForSaleSecuritiesDebtSecuritiesCurrent"
                "は2021-03-31を最後に申告停止済みの死んだタグ。'Current'接尾辞なしの"
                "AvailableForSaleSecuritiesDebtSecuritiesが現在も継続申告されており、"
                "BS「Marketable securities」の99.0%（FY2025）に一致（残差は"
                "EquitySecuritiesFvNiCost約$22.9Mの株式性有価証券、本タグの対象外）。",
    },
    "TER": {
        "sti_concept": "AvailableForSaleSecuritiesDebtMaturitiesWithinOneYearFairValue",
        "note": "標準候補群（AvailableForSaleSecuritiesCurrent等）は2021年以降"
                "申告停止済み。満期別内訳の「1年以内」タグがBS「Marketable "
                "securities」（FY2025: $28,247K）と完全一致（誤差ゼロ）。",
    },
    "V": {
        "sti_concept": "Investments",
        "note": "標準候補群は2020年以降申告停止済み。'Investments'タグ（'Current'"
                "接尾辞なしの汎用名）がBS流動資産側「Investment securities」"
                "（FY2025: $1,833,000,000）と完全一致。他9銘柄（ADSK/BSY/CEG/"
                "CRWV/DELL/LRCX/LYFT/MO/ONDS）も同タグを別の意味で申告している"
                "ため、V限定オーバーライドとして厳格運用し、グローバル候補"
                "リストには絶対に追加しないこと。",
    },
    # CASH-TAG-MISSING-1（2026-08-30）: cash_and_equivalentsの候補リストへ
    # CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents（ASU
    # 2016-18対応タグ、制限付き現金を含む）を追加した際、CPRT・HEIは
    # 従来のCashAndCashEquivalentsAtCarryingValueが引き続き機能して
    # いるにもかかわらず、新タグの方が直近年度まで新しく報告されている
    # ため_extract_values_best_candidate()の「最新annual年が新しい候補が
    # 全期間の勝者になる」設計により、機能していた期間まで制限付き現金
    # 混入の過大計上に置き換わってしまうことを全105銘柄シミュレーション
    # で確認した。両銘柄はcash_concept明示指定で既存タグへ固定する
    # （sti_concept等と同型のticker限定オーバーライド）。
    # CPRT: 売上原価だけ固定する。
    # 現金の固定（cash_concept=CashAndCashEquivalentsAtCarryingValue）は段7e（2026-12-23）で外した。FY2023 の10-K（2023-09-28）から
    # 貸借対照表の現金の行のタグ自体が CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents になった（bs_lines の
    # concepts で確認）ため、固定すると2023年以降が欠けていた。Layer3 の期ごとの優先順位マージでは、外しても2022年以前は変わらない。
    # LAYER3-COGS-CANDIDATE-TAG-EXPANSION-1（2026-09-06）:
    # CPRTの「Cost of vehicle sales」はCostDirectMaterialタグで
    # 申告されている（company_facts.jsonにFY2018から全期間存在、
    # 標準候補6タグのいずれにも含まれない）。CostDirectMaterialは
    # 名称が汎用的で、LYFT（部品費約$9M、COGSとは無関係の少額項目）
    # 等でも別の意味で申告されているため、グローバル候補リストへは
    # 追加せずticker限定オーバーライドとする。
    "CPRT": {
        "cogs_concept": "CostDirectMaterial",
        "note": "cogs_conceptはCostDirectMaterial（Cost of vehicle sales、"
                "全期間存在）に固定。LYFT等がCostDirectMaterialを別の意味"
                "（COGSとは無関係の少額の部品費）で申告しているため、"
                "グローバル候補リストへは追加しない。",
    },
    # LAYER3-COGS-CANDIDATE-TAG-EXPANSION-1（2026-09-06）: CEG「Purchased
    # power and fuel」はCostDirectMaterialタグ（CPRTと同一タグ、
    # company_facts.jsonにFY2020から全期間存在）で申告されている。
    # CPRTと同じ理由でグローバル候補リストへは追加せず、ticker限定
    # オーバーライドとする。
    "CEG": {
        "cogs_concept": "CostDirectMaterial",
        "note": "「Purchased power and fuel」がCostDirectMaterialタグで"
                "全期間申告されている。CostDirectMaterialは他銘柄（LYFT等）"
                "で全く異なる少額項目に使われているため、グローバル候補"
                "リストへは追加せずCPRTと同じくticker限定オーバーライドと"
                "する。",
    },
    # LAYER3-COGS-CANDIDATE-TAG-EXPANSION-1（2026-09-06）: JOBY「Cost of
    # Revenue」はOtherCostAndExpenseOperatingタグ（company_facts.jsonに
    # 2021年から全期間存在）で申告されている。
    #
    # 【VSTには適用しない、意図的な除外】: VSTも同タグ（「Operating
    # costs」$2,803M、FY2025）を申告しているが、原価の最大コンポーネント
    # （Fuel/Purchased Power costs、約76%相当）がVista固有のカスタム
    # 拡張タグvistra:CostOfFuelPurchasedPowerAndDeliveryのため、
    # OtherCostAndExpenseOperating単独では原価の24%程度しか捕捉できない。
    # 部分回収した値をcost_of_revenueとして採用すると、gross_margin計算上
    # 実態より大幅に良好なマージンを表示してしまうミスリードになるため、
    # VSTはcogs_conceptを設定せずNoneのまま維持する方が誠実と判断した
    # （2026-09-04付BACKLOG登録時の判断を実装時も踏襲）。
    "JOBY": {
        "cogs_concept": "OtherCostAndExpenseOperating",
        "note": "「Cost of Revenue」がOtherCostAndExpenseOperatingタグで"
                "全期間申告されている（2021年〜、2025年Blade買収以降のみ"
                "有意な値を持つ点に注意——過去年度との時系列比較〈gross"
                "margin trend等〉に不連続が生じる）。OtherCostAndExpense"
                "Operatingは他銘柄（AMZN/CAKE/CAT/FCX/KO/LMT/META/RCAT等）"
                "で全く異なる少額の会計項目に使われていることを全105銘柄"
                "相当のcompany_facts.json横断チェックで確認済みのため、"
                "グローバル候補リストへは追加せずJOBY限定オーバーライドと"
                "する。VSTは同タグを申告しているが、原価の76%相当が別の"
                "カスタムタグのため意図的に適用しない（本ファイル冒頭の"
                "コメント参照）。",
    },
    # NVDA-STI-TAG-UNIDENTIFIED-1（2026-07-19実装・対応方針①採用）:
    # ANOMALY-PATTERN-CATALOG-1 型C（資産クラス変化・当年度未タグ化型）。
    # FY2026第1四半期に非上場投資先1社が上場したことで、BS「Marketable
    # securities」の内訳に上場株式の公正価値が混入し、単一タグでの捕捉が
    # 不可能になった（KLAC/TER/V/SOFIのsti_conceptのような単一タグ差替えでは
    # 解決しない）。
    #
    # cross_filing_tags: ticker × period × field を明示指定した場合のみ、
    # 指定されたXBRL概念タグ群を「指定end_date・指定form」で直接検索し合算する
    # （parser.py::_apply_cross_filing_tags/_find_entry_by_end_date参照）。
    # 通常の_collect_own_data_annual/_instantが持つ`form in (10-K, 10-K/A)`
    # フィルタ・accn_reportdate自己一致チェックはグローバルには一切変更せず、
    # 本テーブルに明示登録された組み合わせにのみ迂回を適用する。
    #
    # periodがint（例: 2026）の場合はannualバケツ、str（例: "2027Q1"、
    # parser.pyのquarter_key形式 f"{fy}{fp}"）の場合はquarterlyバケツを上書きする。
    "NVDA": {
        "cross_filing_tags": {
            "short_term_investments": (
                {
                    # FY2026（FYE 2026-01-25）annual: 10-K本体BSの流動資産
                    # 「Marketable securities $51,951M」は単一のus-gaapタグで
                    # companyfactsに現れない。後続10-Q（Q1 FY2027 accn
                    # 0001045810-26-000052／Q2 accn -000075）が比較年度末値として
                    # 開示した`DebtSecuritiesCurrent`（$39,065M）＋
                    # `EquitySecuritiesFvNi`（$12,886M）の合算が10-K BSの
                    # $51,951Mと完全一致するため、両タグをform=10-Qで参照する
                    # （=真のクロスfiling参照）。
                    # 2026-07-19の初回登録（[[NVDA-STI-TAG-UNIDENTIFIED-1]]）は
                    # 債券部分に`AvailableForSaleSecuritiesDebtSecurities`
                    # （$39,520M、満期1年超の非流動分を含むAFS総額）を使っており
                    # $52,406M（+0.88%）の近似値だった。2026-09-25（[[BBAI-RDW-
                    # RUNWAY-VERIFICATION-1]]後続）に流動分のみのタグへ是正し
                    # 残差0となったため、approx_residual_pctは登録しない。
                    "period": 2026,
                    "end_date": "2026-01-25",
                    "components": (
                        {"tag": "DebtSecuritiesCurrent", "forms": ("10-Q",)},
                        {"tag": "EquitySecuritiesFvNi", "forms": ("10-Q",)},
                    ),
                },
                {
                    # 2027Q1（Q1 FY2027、end 2026-04-26）: 両タグとも当該10-Q
                    # 自身（accn 0001045810-26-000052、form=10-Q）のown data。
                    # 既存の_extract_values_best_candidate()は複数タグを同時に
                    # 合算する機構を持たない（freshness最良の1タグのみを採用する
                    # 設計）ため、本テーブルの同一の合算ロジックを転用する。
                    # 10-Q BSの流動「Marketable debt securities $37,098M」
                    # 「Marketable equity securities $30,237M」（計$67,335M）と
                    # 一致する`DebtSecuritiesCurrent`＋`EquitySecuritiesFvNi`を
                    # 使う（2026-09-25是正。初回登録のAvailableForSaleSecurities
                    # DebtSecurities $39,233Mは非流動分を含み$69,470Mと+$2,135M
                    # 過大だった）。
                    "period": "2027Q1",
                    "end_date": "2026-04-26",
                    "components": (
                        {"tag": "DebtSecuritiesCurrent", "forms": ("10-Q",)},
                        {"tag": "EquitySecuritiesFvNi", "forms": ("10-Q",)},
                    ),
                },
                {
                    # 2027Q2（Q2 FY2027、end 2026-07-26）: [[BBAI-RDW-RUNWAY-
                    # VERIFICATION-1]]後続（2026-09-25）で未登録による欠損
                    # （short_term_investments=0扱い）を発見し追加。10-Q原本
                    # （accn 0001045810-26-000075）のBS流動資産「Marketable debt
                    # securities $34,143M」「Marketable equity securities
                    # $42,783M」と一致する`DebtSecuritiesCurrent`＋
                    # `EquitySecuritiesFvNi`（計$76,926M）を採用する。
                    # `AvailableForSaleSecuritiesDebtSecurities`（本期$46,900M）
                    # は満期1年超の非流動分を含むAFS総額で、BSの流動行とは一致
                    # しないため使わない（本期で判明し、上2期も同構成へ是正）。
                    # タグ構成は将来の期で再び変わりうるため、全期一律適用には
                    # せず期ごとの明示登録（BS原本との照合付き）を維持する。新四半期の登録漏れは
                    # report_consistency_check.pyのCHECK-49で検知する。
                    "period": "2027Q2",
                    "end_date": "2026-07-26",
                    "components": (
                        {"tag": "DebtSecuritiesCurrent", "forms": ("10-Q",)},
                        {"tag": "EquitySecuritiesFvNi", "forms": ("10-Q",)},
                    ),
                },
            ),
        },
        "note": "FY2026(FYE 2026-01-25)以降、非上場投資先の上場に伴う資産再分類で"
                "short_term_investmentsが単一タグで捕捉不可（型C）。cross_filing_tags"
                "でDebtSecuritiesCurrent+EquitySecuritiesFvNiを合算する（各期BS原本の"
                "流動Marketable securitiesと一致確認済み）。annual FY2026は後続10-Qの"
                "比較年度値を参照するクロスfiling参照。詳細はBACKLOG_DONE.md "
                "[[NVDA-STI-TAG-UNIDENTIFIED-1]]・[[BBAI-RDW-RUNWAY-VERIFICATION-1]]参照。",
    },
}
