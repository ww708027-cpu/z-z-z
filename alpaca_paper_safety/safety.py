"""Execution-safety layer for automated Alpaca trading (paper or live).

Extracted from a running paper-trading system. The strategy that decides
*what* to trade lives elsewhere; this module only makes order execution
hard to get wrong:

- TradeStateMachine: atomic JSON state, blocks duplicate/interrupted rounds
- Order fingerprint idempotency: the same order is never submitted twice
- ApiGuard: consecutive API failures auto-halt trading
- Buying-power check, daily-loss circuit breaker, max-drawdown halt
- Single-day turnover cap
- Fill polling with partial-fill accounting and timeout cancellation
- Fractional / notional-dollar orders for small accounts
- Market-closed queueing: weekend orders queue for the next session
  instead of being cancelled by the fill-timeout logic
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from datetime import datetime, timezone
import requests

DEFAULT_STATE_PATH = Path.cwd() / "trading_state.json"


class TradeState:
    IDLE = "IDLE"
    PLANNING = "PLANNING"
    ORDERS_SUBMITTED = "ORDERS_SUBMITTED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    ERROR = "ERROR"
    HALTED = "HALTED"


TERMINAL_ORDER_STATUSES = {"filled", "canceled", "cancelled", "expired", "rejected", "suspended"}
BLOCKING_RUN_STATES = {TradeState.PLANNING, TradeState.ORDERS_SUBMITTED, TradeState.PARTIALLY_FILLED}
HALTED_STATES = {TradeState.HALTED, TradeState.ERROR}


class TradingSafetyError(RuntimeError):
    """Base error for trading safety blocks."""


class TradingHaltedError(TradingSafetyError):
    """Raised when trading is halted due to drawdown, daily loss, or API errors."""


class TradingInterruptedError(TradingSafetyError):
    """Raised when a previous session was interrupted mid-flight."""


@dataclass
class SafetyConfig:
    max_daily_loss: float = 0.03
    max_account_drawdown: float = 0.10
    max_daily_turnover: float = 0.50
    buying_power_buffer: float = 1.02
    order_timeout_sec: float = 300.0
    poll_interval_sec: float = 2.0
    max_consecutive_api_errors: int = 3


@dataclass
class PlannedOrder:
    symbol: str
    qty: float  # shares; fractional allowed when notional_usd is set (estimate at plan price)
    side: str  # "buy" | "sell"
    price: float
    target_weight: float
    reason: str
    fingerprint: str = ""
    # Fractional orders are submitted to Alpaca by dollar amount (notional),
    # not share count. None means a regular whole-share qty order.
    notional_usd: Optional[float] = None

    @property
    def notional(self) -> float:
        if self.notional_usd is not None:
            return float(self.notional_usd)
        return float(self.qty) * float(self.price)


def compute_order_fingerprint(
    trade_date: str,
    symbol: str,
    side: str,
    qty: float,
    target_weight: float,
    notional_usd: Optional[float] = None,
) -> str:
    """Deterministic SHA-256 idempotency fingerprint for an order."""
    notional_part = f"{float(notional_usd):.2f}" if notional_usd is not None else ""
    payload = (
        f"{trade_date}|{symbol.upper()}|{side.lower()}|{float(qty):.6f}|"
        f"{notional_part}|{round(float(target_weight), 6):.6f}"
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


class TradeStateMachine:
    """Persistent atomic state machine tracking rebalance lifecycle and safety halts."""

    def __init__(self, state_path: Path = DEFAULT_STATE_PATH):
        self.state_path = Path(state_path)
        self.data: Dict[str, Any] = self._load_or_init()

    def _default_data(self) -> Dict[str, Any]:
        return {
            "state": TradeState.IDLE,
            "run_id": None,
            "trade_date": None,
            "updated_at": None,
            "equity_peak": 0.0,
            "day_start_equity": None,
            "consecutive_api_errors": 0,
            "submitted_fingerprints": {},
            "active_orders": [],
            "halt_reason": None,
            "error_message": None,
            "manual_ack_required": False,
        }

    def _load_or_init(self) -> Dict[str, Any]:
        if not self.state_path.exists():
            return self._default_data()
        try:
            loaded = json.loads(self.state_path.read_text(encoding="utf-8"))
            base = self._default_data()
            base.update(loaded)
            return base
        except Exception as exc:
            data = self._default_data()
            data["state"] = TradeState.ERROR
            data["error_message"] = f"Corrupt state file: {exc}"
            data["manual_ack_required"] = True
            return data

    def save_atomic(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.data["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        tmp_path = self.state_path.with_name(f".{self.state_path.name}.tmp.{os.getpid()}")
        tmp_path.write_text(json.dumps(self.data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp_path, self.state_path)

    @property
    def state(self) -> str:
        return str(self.data["state"])

    def transition(
        self,
        new_state: str,
        *,
        halt_reason: Optional[str] = None,
        error_message: Optional[str] = None,
        manual_ack: Optional[bool] = None,
        persist: bool = True,
    ) -> None:
        self.data["state"] = new_state
        if halt_reason is not None:
            self.data["halt_reason"] = halt_reason
        if error_message is not None:
            self.data["error_message"] = error_message
        if manual_ack is not None:
            self.data["manual_ack_required"] = manual_ack
        if persist:
            self.save_atomic()

    def reset_halt(self) -> None:
        """Manually acknowledge and clear HALTED/ERROR/interrupted state."""
        self.data["state"] = TradeState.IDLE
        self.data["halt_reason"] = None
        self.data["error_message"] = None
        self.data["manual_ack_required"] = False
        self.data["consecutive_api_errors"] = 0
        self.data["active_orders"] = []
        self.save_atomic()

    def begin_run(self, trade_date: str, *, ack_reset: bool = False, persist: bool = True) -> str:
        """Validate prior state before allowing a new rebalance planning cycle."""
        cur = self.state
        if cur in HALTED_STATES:
            if not ack_reset:
                reason = self.data.get("halt_reason") or self.data.get("error_message") or "unspecified"
                raise TradingHaltedError(
                    f"Trading is in {cur} state (reason: {reason}). "
                    "Manual review required; pass --ack-reset after resolving before resuming."
                )
            self.reset_halt()
        elif cur in BLOCKING_RUN_STATES:
            if not ack_reset:
                raise TradingInterruptedError(
                    f"Previous rebalance on {self.data.get('trade_date')} interrupted in state={cur} "
                    f"(active_orders={len(self.data.get('active_orders') or [])}). "
                    "Refusing duplicate round; inspect broker orders and pass --ack-reset to resume."
                )
            self.reset_halt()

        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.data["run_id"] = run_id
        self.data["trade_date"] = trade_date
        self.data["active_orders"] = []
        self.data["queued_market_closed"] = False
        self.transition(TradeState.PLANNING, persist=persist)
        return run_id

    def is_duplicate_fingerprint(self, trade_date: str, fingerprint: str) -> bool:
        day_map = (self.data.get("submitted_fingerprints") or {}).get(trade_date) or {}
        return fingerprint in day_map

    def record_submitted_order(self, trade_date: str, order_info: Dict[str, Any], *, persist: bool = True) -> None:
        fp_map = self.data.setdefault("submitted_fingerprints", {})
        day_map = fp_map.setdefault(trade_date, {})
        day_map[order_info["fingerprint"]] = {
            "order_id": order_info.get("order_id"),
            "symbol": order_info.get("symbol"),
            "side": order_info.get("side"),
            "qty": order_info.get("qty"),
            "status": order_info.get("status", "submitted"),
        }
        # Keep only active_orders updated
        existing = [o for o in self.data.get("active_orders", []) if o.get("fingerprint") != order_info["fingerprint"]]
        existing.append(order_info)
        self.data["active_orders"] = existing
        if persist:
            self.save_atomic()


class ApiGuard:
    """Wraps Alpaca HTTP requests and halts trading after N consecutive API failures."""

    def __init__(
        self,
        session: requests.Session,
        headers: Dict[str, str],
        sm: TradeStateMachine,
        max_consecutive_errors: int = 3,
        persist: bool = True,
    ):
        self.session = session
        self.headers = headers
        self.sm = sm
        self.max_consecutive_errors = max_consecutive_errors
        self.persist = persist

    def call(self, method: str, url: str, **kwargs) -> requests.Response:
        kwargs.setdefault("timeout", 15)
        try:
            resp = self.session.request(method, url, headers=self.headers, **kwargs)
            if resp.status_code in (401, 403, 429) or resp.status_code >= 500 or resp.status_code >= 400:
                raise requests.HTTPError(f"HTTP {resp.status_code}: {resp.text[:200]}", response=resp)
            self.sm.data["consecutive_api_errors"] = 0
            if self.persist:
                self.sm.save_atomic()
            return resp
        except Exception as exc:
            cnt = int(self.sm.data.get("consecutive_api_errors", 0)) + 1
            self.sm.data["consecutive_api_errors"] = cnt
            if cnt >= self.max_consecutive_errors:
                self.sm.transition(
                    TradeState.HALTED,
                    halt_reason=f"API failed {cnt} consecutive times: {exc}",
                    error_message=str(exc),
                    manual_ack=True,
                    persist=self.persist,
                )
                raise TradingHaltedError(f"Auto-HALTED after {cnt} consecutive Alpaca API errors: {exc}") from exc
            if self.persist:
                self.sm.save_atomic()
            raise


def check_open_orders(api: ApiGuard, base_url: str) -> List[dict]:
    """Fetch currently open broker orders on startup."""
    resp = api.call("GET", f"{base_url}/orders", params={"status": "open"})
    data = resp.json()
    return data if isinstance(data, list) else []


def check_account_drawdown(
    sm: TradeStateMachine,
    equity: float,
    max_drawdown: float,
    *,
    persist: bool = True,
) -> Tuple[bool, float, float]:
    """Update high-water mark and check account-level drawdown limit."""
    prev_peak = float(sm.data.get("equity_peak") or 0.0)
    peak = max(prev_peak, float(equity))
    sm.data["equity_peak"] = peak
    dd = (float(equity) / peak - 1.0) if peak > 0 else 0.0
    if persist:
        sm.save_atomic()
    if dd <= -abs(max_drawdown):
        sm.transition(
            TradeState.HALTED,
            halt_reason=f"Account drawdown {dd:.2%} breached limit {-abs(max_drawdown):.2%} (peak=${peak:,.2f}, equity=${equity:,.2f})",
            manual_ack=True,
            persist=persist,
        )
        return True, dd, peak
    return False, dd, peak


def check_daily_loss_circuit_breaker(
    sm: TradeStateMachine,
    equity: float,
    last_equity: Optional[float],
    max_daily_loss: float,
    current_pos: Dict[str, float],
    prices: Dict[str, float],
    *,
    persist: bool = True,
) -> Tuple[bool, float, List[PlannedOrder]]:
    """Trigger circuit breaker & protective liquidation plan if daily drawdown <= -max_daily_loss."""
    ref = float(last_equity) if (last_equity and float(last_equity) > 0) else float(sm.data.get("day_start_equity") or equity)
    if sm.data.get("day_start_equity") is None:
        sm.data["day_start_equity"] = ref
    daily_ret = (float(equity) / ref - 1.0) if ref > 0 else 0.0
    if daily_ret <= -abs(max_daily_loss):
        liq_orders = [
            PlannedOrder(
                symbol=sym,
                qty=float(qty),
                side="sell",
                price=float(prices.get(sym, 0.0)),
                target_weight=0.0,
                reason="daily_loss_circuit_breaker",
            )
            for sym, qty in sorted(current_pos.items())
            if qty > 0
        ]
        sm.transition(
            TradeState.HALTED,
            halt_reason=f"Daily loss {daily_ret:.2%} breached circuit breaker {-abs(max_daily_loss):.2%}",
            manual_ack=True,
            persist=persist,
        )
        return True, daily_ret, liq_orders
    return False, daily_ret, []


def _trim_order_to_dollars(o: PlannedOrder, avail: float, reason_suffix: str) -> Tuple[Optional[PlannedOrder], Optional[PlannedOrder]]:
    """Trim an order to fit `avail` dollars. Returns (kept, rejected_remainder).

    Fractional (notional) orders trim by dollars; whole-share orders trim by
    whole shares (legacy behaviour, unchanged).
    """
    if o.notional_usd is not None:
        if avail < 1.0:  # Alpaca fractional minimum notional is $1
            return None, o
        kept = PlannedOrder(
            o.symbol, avail / max(o.price, 1e-8), o.side, o.price, o.target_weight,
            f"{o.reason}{reason_suffix}", o.fingerprint, notional_usd=round(avail, 2),
        )
        rem_usd = float(o.notional_usd) - avail
        rejected = (
            PlannedOrder(o.symbol, rem_usd / max(o.price, 1e-8), o.side, o.price, o.target_weight,
                         "turnover_limit_exceeded", notional_usd=round(rem_usd, 2))
            if rem_usd >= 1.0 else None
        )
        return kept, rejected
    trim_qty = int(avail // max(o.price, 1e-8))
    if trim_qty >= 1:
        kept = PlannedOrder(o.symbol, trim_qty, o.side, o.price, o.target_weight, f"{o.reason}{reason_suffix}", o.fingerprint)
        rem = o.qty - trim_qty
        rejected = (
            PlannedOrder(o.symbol, rem, o.side, o.price, o.target_weight, "turnover_limit_exceeded")
            if rem > 0 else None
        )
        return kept, rejected
    return None, o


def enforce_max_turnover(
    sells: List[PlannedOrder],
    buys: List[PlannedOrder],
    equity: float,
    max_turnover: float,
) -> Tuple[List[PlannedOrder], List[PlannedOrder], List[PlannedOrder]]:
    """Enforce single-day turnover <= max_turnover * equity (prioritize sells, then buys)."""
    max_notional = max(0.0, float(equity) * float(max_turnover))
    used = 0.0
    kept_sells: List[PlannedOrder] = []
    kept_buys: List[PlannedOrder] = []
    rejected: List[PlannedOrder] = []

    for orders, kept_list in ((sells, kept_sells), (buys, kept_buys)):
        for o in orders:
            if used + o.notional <= max_notional + 1e-6:
                kept_list.append(o)
                used += o.notional
            else:
                avail = max(0.0, max_notional - used)
                kept, rem = _trim_order_to_dollars(o, avail, "_turn_capped")
                if kept is not None:
                    kept_list.append(kept)
                    used += kept.notional
                if rem is not None:
                    rejected.append(rem)

    return kept_sells, kept_buys, rejected


def filter_buys_by_buying_power(
    buys: List[PlannedOrder],
    buying_power: float,
    buffer_ratio: float = 1.02,
) -> Tuple[List[PlannedOrder], List[PlannedOrder]]:
    """Ensure planned buys do not exceed buying_power / buffer_ratio."""
    avail = max(0.0, float(buying_power) / max(float(buffer_ratio), 1.0))
    accepted: List[PlannedOrder] = []
    skipped: List[PlannedOrder] = []
    used = 0.0
    for o in buys:
        if used + o.notional <= avail + 1e-6:
            accepted.append(o)
            used += o.notional
        elif o.notional_usd is not None:
            # Fractional buy: trim by dollars (Alpaca minimum notional $1).
            rem_dollars = max(0.0, avail - used)
            if rem_dollars >= 1.0:
                accepted.append(
                    PlannedOrder(o.symbol, rem_dollars / max(o.price, 1e-8), o.side, o.price, o.target_weight,
                                 f"{o.reason}_bp_capped", notional_usd=round(rem_dollars, 2))
                )
                used += rem_dollars
                rem_usd = float(o.notional_usd) - rem_dollars
                if rem_usd >= 1.0:
                    skipped.append(
                        PlannedOrder(o.symbol, rem_usd / max(o.price, 1e-8), o.side, o.price, o.target_weight,
                                     "insufficient_buying_power", notional_usd=round(rem_usd, 2))
                    )
            else:
                skipped.append(o)
        else:
            rem_dollars = max(0.0, avail - used)
            fit_qty = int(rem_dollars // max(o.price, 1e-8))
            if fit_qty >= 1 and fit_qty * o.price >= 200.0:
                accepted.append(PlannedOrder(o.symbol, fit_qty, o.side, o.price, o.target_weight, f"{o.reason}_bp_capped"))
                used += fit_qty * o.price
                skipped.append(PlannedOrder(o.symbol, o.qty - fit_qty, o.side, o.price, o.target_weight, "insufficient_buying_power"))
            else:
                skipped.append(o)
    return accepted, skipped


def recompute_remaining_targets(
    target_qty_map: Dict[str, float],
    actual_positions: Dict[str, float],
    prices: Dict[str, float],
) -> Dict[str, float]:
    """After partial fills/cancellations, compute exact remaining share delta vs target."""
    deltas: Dict[str, float] = {}
    for sym, tgt_qty in target_qty_map.items():
        cur_qty = float(actual_positions.get(sym, 0.0))
        diff = float(tgt_qty) - cur_qty
        if abs(diff) > 1e-9 and prices.get(sym, 0.0) > 0 and abs(diff) * prices[sym] >= 1.0:
            deltas[sym] = diff
    return deltas


def execute_orders_with_safety(
    api: ApiGuard,
    base_url: str,
    sm: TradeStateMachine,
    trade_date: str,
    orders: List[PlannedOrder],
    actual_positions: Dict[str, float],
    *,
    cfg: Optional[SafetyConfig] = None,
    clock_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
    market_open: Optional[bool] = None,
) -> Dict[str, Any]:
    """Submit orders with fingerprint idempotency, poll fills, cancel on timeout, and update actual positions.

    When market_open is False (weekend/holiday/after close), orders queue at
    the broker for the next regular session: skip fill polling and timeout
    cancellation entirely, leaving state ORDERS_SUBMITTED for reconciliation
    on the next run. Cancelling queued orders would silently void the round.
    """
    cfg = cfg or SafetyConfig()
    submitted_records: List[Dict[str, Any]] = []
    skipped_duplicates: List[str] = []

    if not orders:
        sm.transition(TradeState.FILLED)
        return {"records": [], "skipped_duplicates": [], "actual_positions": dict(actual_positions)}

    for o in orders:
        fp = o.fingerprint or compute_order_fingerprint(
            trade_date, o.symbol, o.side, o.qty, o.target_weight, notional_usd=o.notional_usd
        )
        o.fingerprint = fp
        if sm.is_duplicate_fingerprint(trade_date, fp):
            print(f"[WARN][Idempotency] Skipping duplicate order {o.side.upper()} {o.qty:g} {o.symbol} (fp={fp})")
            skipped_duplicates.append(fp)
            continue

        payload: Dict[str, Any] = {
            "symbol": o.symbol,
            "side": o.side,
            "type": "market",
            "time_in_force": "day",
            "client_order_id": fp,
        }
        if o.notional_usd is not None:
            # Fractional order by dollar amount (Alpaca: notional XOR qty).
            payload["notional"] = f"{float(o.notional_usd):.2f}"
        elif float(o.qty).is_integer():
            payload["qty"] = str(int(o.qty))
        else:
            payload["qty"] = f"{float(o.qty):.6f}".rstrip("0").rstrip(".")
        resp = api.call("POST", f"{base_url}/orders", json=payload)
        res = resp.json()
        rec = {
            "order_id": res.get("id"),
            "symbol": o.symbol,
            "side": o.side,
            "qty": float(o.qty),
            "notional_usd": o.notional_usd,
            "filled_qty": float(res.get("filled_qty") or 0),
            "filled_avg_price": float(res["filled_avg_price"]) if res.get("filled_avg_price") else None,
            "status": str(res.get("status", "new")).lower(),
            "fingerprint": fp,
        }
        sm.record_submitted_order(trade_date, rec)
        submitted_records.append(rec)

    if not submitted_records:
        sm.transition(TradeState.CANCELLED if skipped_duplicates else TradeState.FILLED)
        return {"records": [], "skipped_duplicates": skipped_duplicates, "actual_positions": dict(actual_positions)}

    sm.transition(TradeState.ORDERS_SUBMITTED)

    if market_open is False:
        # Queued for next regular session; do not poll or cancel. Positions
        # are reconciled from the broker on the next run. The flag lets the
        # next run distinguish this from a crash mid-flight (which blocks).
        sm.data["queued_market_closed"] = True
        sm.save_atomic()
        print(f"[INFO][Safety] Market closed: {len(submitted_records)} order(s) queued for next session; skipping fill polling.")
        return {
            "records": submitted_records,
            "skipped_duplicates": skipped_duplicates,
            "actual_positions": dict(actual_positions),
            "final_state": sm.state,
            "queued_market_closed": True,
        }

    # Poll order status until all terminal or timeout
    start_t = clock_fn()
    pending = {r["order_id"]: r for r in submitted_records if r["status"] not in TERMINAL_ORDER_STATUSES}

    while pending and (clock_fn() - start_t) < cfg.order_timeout_sec:
        sleep_fn(cfg.poll_interval_sec)
        for oid in list(pending.keys()):
            r = api.call("GET", f"{base_url}/orders/{oid}").json()
            rec = pending[oid]
            rec["status"] = str(r.get("status", rec["status"])).lower()
            rec["filled_qty"] = float(r.get("filled_qty") or rec["filled_qty"] or 0)
            if r.get("filled_avg_price"):
                rec["filled_avg_price"] = float(r["filled_avg_price"])
            if rec["status"] in TERMINAL_ORDER_STATUSES:
                pending.pop(oid)

    # Cancel any timed-out orders; failure to cancel transitions to ERROR and halts!
    for oid, rec in list(pending.items()):
        print(f"[WARN][Timeout] Order {oid} ({rec['side']} {rec['qty']} {rec['symbol']}) timed out after {cfg.order_timeout_sec}s; cancelling...")
        try:
            api.call("DELETE", f"{base_url}/orders/{oid}")
        except Exception as exc:
            sm.transition(
                TradeState.ERROR,
                error_message=f"Failed to cancel timed-out order {oid} ({rec['symbol']}): {exc}",
                halt_reason=f"Cancel failure on {oid}",
                manual_ack=True,
            )
            raise TradingSafetyError(f"Order cancellation failed for {oid}: {exc}") from exc

        # Re-read final fill state after cancellation
        final_r = api.call("GET", f"{base_url}/orders/{oid}").json()
        rec["filled_qty"] = float(final_r.get("filled_qty") or rec["filled_qty"] or 0)
        if final_r.get("filled_avg_price"):
            rec["filled_avg_price"] = float(final_r["filled_avg_price"])
        if 0 < rec["filled_qty"] < rec["qty"] * 0.99:
            rec["status"] = "partially_filled"
        else:
            rec["status"] = str(final_r.get("status", "canceled")).lower()

    # Update actual positions strictly by filled_qty (never assume full fill)
    updated_pos = dict(actual_positions)
    any_partial = False
    all_filled = True
    any_filled = False
    for rec in submitted_records:
        fq = float(rec["filled_qty"])
        if fq > 0:
            any_filled = True
            sym = rec["symbol"]
            delta = fq if rec["side"] == "buy" else -fq
            new_qty = max(0.0, float(updated_pos.get(sym, 0.0)) + delta)
            updated_pos[sym] = 0.0 if new_qty < 1e-9 else round(new_qty, 9)
        # Notional (fractional) orders fill to a share count set by the fill
        # price, so "filled" status is authoritative; share orders compare qty.
        complete = rec["status"] == "filled" or fq >= float(rec["qty"]) * 0.99
        if not complete:
            all_filled = False
            if fq > 0:
                any_partial = True

    if all_filled and submitted_records:
        sm.transition(TradeState.FILLED)
    elif any_partial or (any_filled and not all_filled):
        sm.transition(TradeState.PARTIALLY_FILLED)
    else:
        sm.transition(TradeState.CANCELLED)

    sm.data["active_orders"] = []
    sm.save_atomic()
    return {
        "records": submitted_records,
        "skipped_duplicates": skipped_duplicates,
        "actual_positions": updated_pos,
        "final_state": sm.state,
    }
