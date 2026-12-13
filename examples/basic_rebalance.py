"""Minimal rebalance flow with the safety layer.

Dry by default: set ALPACA_API_KEY / ALPACA_SECRET_KEY and pass --execute
to submit to the Alpaca *paper* account. Never point this at live trading
without reviewing every guard.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from alpaca_paper_safety import (
    ApiGuard,
    PlannedOrder,
    SafetyConfig,
    TradeStateMachine,
    check_account_drawdown,
    check_daily_loss_circuit_breaker,
    check_open_orders,
    execute_orders_with_safety,
)

BASE = "https://paper-api.alpaca.markets/v2"


def main() -> None:
    execute = "--execute" in sys.argv
    headers = {
        "APCA-API-KEY-ID": os.environ["ALPACA_API_KEY"],
        "APCA-API-SECRET-KEY": os.environ["ALPACA_SECRET_KEY"],
    }
    sm = TradeStateMachine(state_path="trading_state.json")
    api = ApiGuard(requests.Session(), headers, sm)
    cfg = SafetyConfig()

    trade_date = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    sm.begin_run(trade_date, persist=execute)

    account = api.call("GET", f"{BASE}/account").json()
    equity = float(account["equity"])
    last_equity = float(account["last_equity"])

    halted, dd, _ = check_account_drawdown(sm, equity, cfg.max_account_drawdown, persist=execute)
    if halted:
        print(f"HALTED: drawdown {dd:.2%}. Manual review required.")
        return

    positions = {
        p["symbol"]: float(p["qty"])
        for p in api.call("GET", f"{BASE}/positions").json()
    }
    tripped, daily_ret, liquidation = check_daily_loss_circuit_breaker(
        sm, equity, last_equity, cfg.max_daily_loss, positions, prices={}, persist=execute,
    )
    if tripped:
        print(f"Circuit breaker: daily return {daily_ret:.2%}, liquidation plan: {liquidation}")
        return

    if check_open_orders(api, BASE):
        print("Unresolved open orders exist; resolve before a new round.")
        return

    clock = api.call("GET", f"{BASE}/clock").json()
    market_open = bool(clock["is_open"])

    # Your strategy produces target orders; here is one fractional example.
    orders = [
        PlannedOrder(
            symbol="NVDA", qty=1.366, side="buy", price=200.0,
            target_weight=0.036, reason="example", notional_usd=273.17,
        )
    ]
    if not execute:
        print(f"Dry run. market_open={market_open}, planned: {orders}")
        return

    result = execute_orders_with_safety(
        api, BASE, sm, trade_date, orders, positions, cfg=cfg, market_open=market_open,
    )
    print("Result:", result)


if __name__ == "__main__":
    main()
