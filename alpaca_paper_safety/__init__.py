"""Execution-safety layer for automated Alpaca trading."""

from .safety import (
    ApiGuard,
    PlannedOrder,
    SafetyConfig,
    TradeState,
    TradeStateMachine,
    TradingHaltedError,
    TradingInterruptedError,
    TradingSafetyError,
    check_account_drawdown,
    check_daily_loss_circuit_breaker,
    check_open_orders,
    compute_order_fingerprint,
    enforce_max_turnover,
    execute_orders_with_safety,
    filter_buys_by_buying_power,
    recompute_remaining_targets,
)

__version__ = "0.1.0"

__all__ = [
    "ApiGuard",
    "PlannedOrder",
    "SafetyConfig",
    "TradeState",
    "TradeStateMachine",
    "TradingHaltedError",
    "TradingInterruptedError",
    "TradingSafetyError",
    "check_account_drawdown",
    "check_daily_loss_circuit_breaker",
    "check_open_orders",
    "compute_order_fingerprint",
    "enforce_max_turnover",
    "execute_orders_with_safety",
    "filter_buys_by_buying_power",
    "recompute_remaining_targets",
]
