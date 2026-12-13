# alpaca-paper-safety

An execution-safety layer for automated trading on [Alpaca](https://alpaca.markets/)
(paper or live). Your strategy decides *what* to trade; this library makes
order execution hard to get wrong.

It was extracted from a running paper-trading system after the usual
incidents: a cron job that ran twice, orders submitted on a Sunday that a
fill-timeout loop then cancelled, a small account where whole shares made
equal-weight targets impossible. Each guard below exists because something
actually went wrong without it.

## Guards

- **Idempotent orders** — every order gets a deterministic fingerprint
  (date, symbol, side, quantity/notional, target weight). The same order is
  never submitted twice, even if the job reruns.
- **State machine** — `IDLE → PLANNING → ORDERS_SUBMITTED → FILLED`, persisted
  atomically to JSON. A round interrupted mid-flight blocks the next run
  instead of silently doubling up. Halts require manual acknowledgement.
- **Market-closed queueing** — market orders submitted while the market is
  closed queue at the broker for the next session. The fill-polling/timeout
  logic is skipped, so queued orders are not cancelled by your own code.
  The next run reconciles the round from broker state.
- **Fractional / notional orders** — size positions by dollars, so a
  $7,500 account can hold 12 equal-weight positions in $400 stocks.
- **Circuit breakers** — daily-loss liquidation trigger (default −3%),
  account max-drawdown halt from high-water mark (default −10%),
  single-day turnover cap (default 50% of equity), buying-power check.
- **API failure halt** — N consecutive API errors (default 3) halt trading
  instead of retrying blindly.
- **Partial-fill accounting** — fills are polled to a terminal state or
  timeout-cancelled; actual positions are updated by filled quantity, and
  remaining deltas vs target are recomputed exactly.

## Install

```bash
pip install git+https://github.com/ww708027-cpu/z-z-z
```

Requires Python ≥ 3.10 and `requests`.

## Usage

```python
import os
import requests

from alpaca_paper_safety import (
    ApiGuard, PlannedOrder, SafetyConfig, TradeStateMachine,
    check_open_orders, execute_orders_with_safety,
)

BASE = "https://paper-api.alpaca.markets/v2"
headers = {
    "APCA-API-KEY-ID": os.environ["ALPACA_API_KEY"],
    "APCA-API-SECRET-KEY": os.environ["ALPACA_SECRET_KEY"],
}

sm = TradeStateMachine(state_path="trading_state.json")
api = ApiGuard(requests.Session(), headers, sm)

sm.begin_run("2026-12-14")                 # raises if halted/interrupted
assert not check_open_orders(api, BASE)    # no unresolved broker orders

orders = [
    PlannedOrder(symbol="NVDA", qty=1.366, side="buy", price=200.0,
                 target_weight=0.036, reason="rebalance",
                 notional_usd=273.17),     # fractional: sized by dollars
]
result = execute_orders_with_safety(
    api, BASE, sm, "2026-12-14", orders, actual_positions={},
    cfg=SafetyConfig(), market_open=True,  # False on weekends: queue, don't cancel
)
print(result["actual_positions"])
```

See [`examples/basic_rebalance.py`](examples/basic_rebalance.py) for a fuller
flow including the drawdown and daily-loss checks.

## Tests

```bash
python -m unittest discover -s tests
```

All tests run against a mocked Alpaca session — no network, no keys.

## Disclaimer

This is execution plumbing, not investment advice. Paper-trade first.
The authors are not responsible for losses from using this software.

## License

MIT
