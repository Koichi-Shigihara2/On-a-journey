"""
TANUKI VALUATION - Calculator Module
Koichi式株価評価モデル v6.2

v6.2 追加エクスポート:
- determine_fcf_base
- FCFBaseResult
- DEFAULT_FCF_BASE_THRESHOLD
"""

from .wacc import (
    calculate_wacc, get_default_beta, WACCResult,
    SECTOR_DEFAULT_BETA, DEFAULT_RISK_FREE_RATE, DEFAULT_MARKET_RETURN,
)

from .growth import (
    determine_growth_rate, get_segment_growth,
    calculate_fcf_cagr, GrowthResult,
)

from .dcf import (
    calculate_two_stage_dcf, calculate_three_stage_dcf,
    calculate_dcf_with_varying_wacc, calculate_dcf_with_varying_years,
    DCFResult, ThreeStageDCFResult,
    DEFAULT_HIGH_GROWTH_YEARS, DEFAULT_TERMINAL_GROWTH,
)

from .adjustments import (
    adjust_fcf, is_structural_deficit, adjust_rpo, calculate_alpha,
    calculate_intrinsic_value, calculate_per_share_value, calculate_upside,
    calculate_growth_option_pv, determine_fcf_base,
    calculate_moat_score, MoatScoreResult,
    FCFAdjustmentResult, RPOAdjustmentResult, AlphaResult,
    GrowthOptionResult, FCFBaseResult,
    DEFAULT_RETENTION_RATE, DEFAULT_ALPHA_CAP,
    DEFAULT_RPO_DISCOUNT_RATE, DEFAULT_FCF_FLOOR_RATIO,
    DEFAULT_FCF_BASE_THRESHOLD,
)

from .sensitivity import (
    calculate_sensitivity_matrix, create_sensitivity_calc_func,
    format_matrix_for_display, SensitivityResult,
)

from .scenarios import (
    calculate_scenario_valuations, create_scenario_calc_func,
    format_scenario_for_display, ScenarioResult, ScenarioValuation,
    DEFAULT_BEAR_MULTIPLIER, DEFAULT_BULL_MULTIPLIER,
)

from .future_values import (
    calculate_future_values, calculate_return_metrics,
)
from .rice import (
    calculate_rice, RICEResult, RICEScenario,
)

from .residual_income import (
    is_financial_institution_ticker, load_rotce_inputs, calculate_residual_income,
)

from .fcf_outlier_ai import (
    assess_transient_qualitative,
)

__all__ = [
    # WACC
    "calculate_wacc", "get_default_beta", "WACCResult",
    "SECTOR_DEFAULT_BETA", "DEFAULT_RISK_FREE_RATE", "DEFAULT_MARKET_RETURN",
    # Growth
    "determine_growth_rate", "get_segment_growth",
    "calculate_fcf_cagr", "GrowthResult",
    # DCF
    "calculate_two_stage_dcf", "calculate_three_stage_dcf",
    "calculate_dcf_with_varying_wacc", "calculate_dcf_with_varying_years",
    "DCFResult", "ThreeStageDCFResult",
    "DEFAULT_HIGH_GROWTH_YEARS", "DEFAULT_TERMINAL_GROWTH",
    # Adjustments
    "adjust_fcf", "is_structural_deficit", "adjust_rpo", "calculate_alpha",
    "calculate_intrinsic_value", "calculate_per_share_value", "calculate_upside",
    "calculate_growth_option_pv", "determine_fcf_base",
    "calculate_moat_score", "MoatScoreResult",
    "FCFAdjustmentResult", "RPOAdjustmentResult", "AlphaResult",
    "GrowthOptionResult", "FCFBaseResult",
    "DEFAULT_RETENTION_RATE", "DEFAULT_ALPHA_CAP",
    "DEFAULT_RPO_DISCOUNT_RATE", "DEFAULT_FCF_FLOOR_RATIO",
    "DEFAULT_FCF_BASE_THRESHOLD",
    # Sensitivity
    "calculate_sensitivity_matrix", "create_sensitivity_calc_func",
    "format_matrix_for_display", "SensitivityResult",
    # Scenarios
    "calculate_scenario_valuations", "create_scenario_calc_func",
    "format_scenario_for_display", "ScenarioResult", "ScenarioValuation",
    "DEFAULT_BEAR_MULTIPLIER", "DEFAULT_BULL_MULTIPLIER",
    # Future Values
    "calculate_future_values", "calculate_return_metrics",
    "calculate_rice", "RICEResult", "RICEScenario",
    # 残余利益モデル（[[RESIDUAL-INCOME-MODEL-1]]、金融〈融資の会社〉のメインの理論株価。[[TANUKI-FIN-2]] の FCFE を置き換えた）
    "is_financial_institution_ticker", "load_rotce_inputs", "calculate_residual_income",
    # FCF Outlier Qualitative Assessment（[[FCF-OUTLIER-QUAL-1]]、参考表示専用）
    "assess_transient_qualitative",
]

__version__ = "8.0.0"
