"""Standalone tests for alpaca_paper_safety (mocked Alpaca session, no network)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from alpaca_paper_safety import (
    ApiGuard,
    PlannedOrder,
    SafetyConfig,
    TradeState,
    TradeStateMachine,
    TradingHaltedError,
    TradingInterruptedError,
    check_account_drawdown,
    enforce_max_turnover,
    execute_orders_with_safety,
    filter_buys_by_buying_power,
)

BASE = "https://paper-api.alpaca.markets/v2"


class _Resp:
    def __init__(self, status_code: int, payload):
        self.status_code = status_code
        self._payload = payload
        self.text = str(payload)

    def json(self):
        return self._payload


class _MockSession:
    """Minimal Alpaca mock: orders fill immediately unless a flow is given."""

    def __init__(self, order_flow=None, fail=False):
        self.order_flow = order_flow or {}
        self.fail = fail
        self.posts = []
        self.cancelled = []
        self._orders = {}
        self._seq = 0

    def request(self, method, url, headers=None, **kwargs):
        if self.fail:
            return _Resp(500, {"message": "boom"})
        if method == "POST" and url.endswith("/orders"):
            payload = kwargs.get("json") or {}
            self.posts.append(payload)
            self._seq += 1
            oid = f"order-{self._seq}"
            qty = payload.get("qty")
            notional = payload.get("notional")
            flow = self.order_flow.get(payload["symbol"])
            if flow:
                status, filled = flow[0]
            else:
                status = "filled"
                filled = float(qty) if qty is not None else 1.5
            self._orders[oid] = {
                "id": oid,
                "symbol": payload["symbol"],
                "side": payload["side"],
                "qty": qty,
                "notional": notional,
                "status": status,
                "filled_qty": str(filled),
                "_flow": list(flow[1:]) if flow else [],
            }
            return _Resp(200, {k: v for k, v in self._orders[oid].items() if not k.startswith("_")})
        if method == "GET" and "/orders/" in url:
            oid = url.rsplit("/", 1)[-1]
            order = self._orders[oid]
            if order["_flow"]:
                status, filled = order["_flow"].pop(0)
                order["status"] = status
                order["filled_qty"] = str(filled)
            return _Resp(200, {k: v for k, v in order.items() if not k.startswith("_")})
        if method == "DELETE" and "/orders/" in url:
            oid = url.rsplit("/", 1)[-1]
            self.cancelled.append(oid)
            if oid in self._orders:
                self._orders[oid]["status"] = "canceled"
            return _Resp(204, {})
        if method == "GET" and url.endswith("/orders"):
            return _Resp(200, [])
        raise AssertionError(f"unexpected {method} {url}")


def _order(symbol="AAPL", qty=10.0, side="buy", price=200.0, weight=0.1, notional_usd=None):
    return PlannedOrder(
        symbol=symbol, qty=qty, side=side, price=price,
        target_weight=weight, reason="test", notional_usd=notional_usd,
    )


class TestSafety(unittest.TestCase):
    def _setup(self, tmp, session=None):
        sm = TradeStateMachine(state_path=Path(tmp) / "state.json")
        sess = session or _MockSession()
        api = ApiGuard(sess, {}, sm)
        return sm, sess, api

    def test_duplicate_order_is_never_submitted_twice(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp)
            sm.begin_run("2026-12-14")
            execute_orders_with_safety(api, BASE, sm, "2026-12-14", [_order()], {}, market_open=True)
            self.assertEqual(len(sess.posts), 1)
            sm.begin_run("2026-12-14")
            res = execute_orders_with_safety(api, BASE, sm, "2026-12-14", [_order()], {}, market_open=True)
            self.assertEqual(len(sess.posts), 1)  # fingerprint blocked the duplicate
            self.assertEqual(len(res["skipped_duplicates"]), 1)

    def test_interrupted_round_blocks_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp)
            sm.begin_run("2026-12-14")
            sm.transition(TradeState.ORDERS_SUBMITTED)
            with self.assertRaises(TradingInterruptedError):
                sm.begin_run("2026-12-15")

    def test_partial_fill_timeout_cancels_and_accounts(self):
        with tempfile.TemporaryDirectory() as tmp:
            flow = {"AAPL": [("new", 0), ("partially_filled", 4)]}
            sm, sess, api = self._setup(tmp, _MockSession(order_flow=flow))
            sm.begin_run("2026-12-14")
            cfg = SafetyConfig(order_timeout_sec=10.0, poll_interval_sec=1.0)
            ticks = iter([0.0, 5.0, 11.0, 12.0, 13.0])
            res = execute_orders_with_safety(
                api, BASE, sm, "2026-12-14", [_order(qty=10.0)], {},
                cfg=cfg, clock_fn=lambda: next(ticks, 99.0), sleep_fn=lambda s: None,
                market_open=True,
            )
            self.assertEqual(len(sess.cancelled), 1)
            self.assertEqual(res["actual_positions"]["AAPL"], 4.0)

    def test_fractional_order_submitted_by_notional(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp)
            sm.begin_run("2026-12-14")
            order = _order(symbol="NVDA", qty=1.366, price=200.0, notional_usd=273.17)
            execute_orders_with_safety(api, BASE, sm, "2026-12-14", [order], {}, market_open=True)
            self.assertEqual(sess.posts[0]["notional"], "273.17")
            self.assertNotIn("qty", sess.posts[0])

    def test_market_closed_orders_queue_without_cancel(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp)
            sm.begin_run("2026-12-13")
            res = execute_orders_with_safety(
                api, BASE, sm, "2026-12-13", [_order()], {}, market_open=False,
            )
            self.assertTrue(res["queued_market_closed"])
            self.assertEqual(sess.cancelled, [])
            self.assertEqual(sm.state, TradeState.ORDERS_SUBMITTED)
            self.assertTrue(sm.data.get("queued_market_closed"))

    def test_api_failures_auto_halt(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp, _MockSession(fail=True))
            for _ in range(2):
                with self.assertRaises(Exception):
                    api.call("GET", f"{BASE}/account")
            with self.assertRaises(TradingHaltedError):
                api.call("GET", f"{BASE}/account")
            self.assertEqual(sm.state, TradeState.HALTED)

    def test_drawdown_halt_and_turnover_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            sm, sess, api = self._setup(tmp)
            halted, _, _ = check_account_drawdown(sm, 100_000.0, 0.10)
            self.assertFalse(halted)
            halted, dd, _ = check_account_drawdown(sm, 89_000.0, 0.10)
            self.assertTrue(halted)
            self.assertAlmostEqual(dd, -0.11, places=3)

            orders = [_order(symbol=f"S{i}", qty=100.0, price=100.0) for i in range(10)]
            kept_sells, kept_buys, dropped = enforce_max_turnover([], orders, 100_000.0, 0.50)
            total = sum(o.notional for o in kept_buys)
            self.assertLessEqual(total, 50_000.0 + 1e-6)
            self.assertTrue(dropped)

    def test_buying_power_filter(self):
        orders = [_order(symbol="AAPL", qty=100.0, price=200.0)]  # $20,000
        kept, dropped = filter_buys_by_buying_power(orders, buying_power=10_000.0, buffer_ratio=1.02)
        self.assertLessEqual(sum(o.notional for o in kept), 10_000.0 / 1.02 + 1e-6)


if __name__ == "__main__":
    unittest.main()
