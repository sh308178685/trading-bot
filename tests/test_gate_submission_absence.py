from unittest import mock
import importlib
import sys
import unittest

import ccxt
# Other discovery modules register lightweight package stubs.
for name in ("trading", "trading.exchanges"):
    module = sys.modules.get(name)
    if module is not None and not getattr(module, "__path__", None):
        sys.modules.pop(name)
        importlib.import_module(name)

from trading.exchanges.gate import GateExchangeAdapter
from trading.gate_submission_absence import (
    AUTH_WINDOW, MAX_TRADE_LOOKBACK, RESCAN_DELAY, TRADE_QUERY_WINDOW, VISIBILITY_DELAY,
)


SYMBOL = "BTC/USDT:USDT"
CONTRACT = "BTC_USDT"
CLIENT = "t-martin-0123"
CREATED = 1_800_000_000


def make_adapter():
    adapter = GateExchangeAdapter({"apiKey": "test-key", "secret": "test-secret",
                                   "sandbox": False, "symbol": SYMBOL, "wsEnabled": False})
    rest = adapter.rest
    setattr(rest, "market", mock.Mock(return_value={
        "id": CONTRACT, "settleId": "usdt", "swap": True,
    }))
    for name in ("Orders", "OrdersTimerange", "PriceOrders", "MyTradesTimerange"):
        setattr(rest, f"privateFuturesGetSettle{name}", mock.Mock(return_value=[]))
    setattr(rest, "privateFuturesGetSettleAccounts", mock.Mock(return_value={
        "currency": "USDT", "user": 42,
    }))
    return adapter


def prepare(gate, *, conditional=False, side="buy"):
    intent = {"client_oid": CLIENT, "side": side, "created_at": CREATED}
    gate.prepare_submission(intent, conditional=conditional, symbol=SYMBOL)
    return intent


def can_release(gate, intent, *, conditional=False):
    return gate.submission_absence_confirmed(intent, conditional=conditional, symbol=SYMBOL)


def prime(gate, intent, clock):
    safe_after = intent["gate_submission"]["last_receipt"] + VISIBILITY_DELAY
    wall, monotonic = clock
    wall.return_value = safe_after + 1
    gate.rest.fetch_time = lambda: wall.return_value * 1000

    def advance():
        wall.return_value += RESCAN_DELAY + 1
        monotonic.return_value += RESCAN_DELAY + 1

    return advance


def order(order_id, *, text="api", size=1, created=CREATED):
    return {"id": order_id, "contract": CONTRACT, "create_time": created,
            "size": size, "text": text, "user": 42}


class TestGateSubmissionAbsence(unittest.TestCase):
    def setUp(self):
        self.gate = make_adapter()
        wall = mock.Mock(return_value=CREATED)
        monotonic = mock.Mock(return_value=100)
        self.clock = wall, monotonic
        for name, value in (("time", wall), ("monotonic", monotonic)):
            patcher = mock.patch("trading.gate_submission_absence.time." + name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_ordinary_post_embeds_expiry_and_blocks_second_signature(self):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate)
        gate.rest.nonce = lambda: CREATED * 1000
        fetch = mock.Mock(return_value={"id": 1})
        gate.rest.fetch = fetch
        request = {"settle": "usdt", "contract": CONTRACT, "size": 1, "text": CLIENT}
        with gate.submission_deadline(intent):
            gate.rest.privateFuturesPostSettleOrders(request)
            with self.assertRaisesRegex(RuntimeError, "saved submission scope"):
                gate.rest.privateFuturesPostSettleOrders(request)
        fetch.assert_called_once()
        expires = fetch.call_args.args[2]["X-Gate-Exptime"]
        assert expires == str(intent["gate_submission"]["last_receipt"] * 1000)
        assert "X-Gate-Exptime" not in gate.rest.headers

    def test_price_post_validates_actual_signing_time_and_nested_identity(self):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate, conditional=True, side="long")
        scope = intent["gate_submission"]
        assert scope["last_receipt"] - scope["last_signature"] == AUTH_WINDOW
        now = mock.Mock(return_value=(scope["last_signature"] + 1) * 1000)
        gate.rest.nonce = now
        fetch = mock.Mock(return_value={"id": 1})
        gate.rest.fetch = fetch
        request = {"settle": "usdt", "initial": {"contract": CONTRACT, "size": -1, "text": CLIENT}}
        with gate.submission_deadline(intent):
            with self.assertRaisesRegex(RuntimeError, "saved submission scope"):
                gate.rest.privateFuturesPostSettlePriceOrders(request)
            now.return_value = CREATED * 1000
            with self.assertRaisesRegex(RuntimeError, "saved submission scope"):
                gate.rest.privateFuturesPostSettlePriceOrders({**request, "initial": {
                    **request["initial"], "text": "t-unrelated",
                }})
            gate.rest.privateFuturesPostSettlePriceOrders(request)
        fetch.assert_called_once()
        assert "X-Gate-Exptime" not in fetch.call_args.args[2]

    def test_two_full_scans_needed_and_unrelated_orders_do_not_block_true(self):
        self._two_full_scans_needed_and_unrelated_orders_do_not_block(True)

    def test_two_full_scans_needed_and_unrelated_orders_do_not_block_false(self):
        self._two_full_scans_needed_and_unrelated_orders_do_not_block(False)

    def _two_full_scans_needed_and_unrelated_orders_do_not_block(self, conditional):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate, conditional=conditional)
        advance = prime(gate, intent, clock)
        rows = [order(1, text="t-someone-else"), order(2, size=-1),
                order(3, created=CREATED - 250)]
        gate.rest.privateFuturesGetSettleOrdersTimerange.side_effect = lambda params: rows[params["offset"]:]
        assert not can_release(gate, intent, conditional=conditional)
        assert not can_release(gate, intent, conditional=conditional)
        advance()
        assert can_release(gate, intent, conditional=conditional)
        open_orders_calls = gate.rest.privateFuturesGetSettleOrders.call_args_list
        assert [call.args[0]["status"] for call in open_orders_calls] == ["open", "open"]
        assert [call.args[0]["offset"] for call in gate.rest.privateFuturesGetSettleOrdersTimerange.call_args_list] == [0, 3, 0, 3]
        assert gate.rest.privateFuturesGetSettleMyTradesTimerange.call_count == 2
        expected = ["open", "finished", "open", "finished"] if conditional else []
        assert [call.args[0]["status"] for call in gate.rest.privateFuturesGetSettlePriceOrders.call_args_list] == expected

    def test_uncertain_evidence_blocks_and_resets_first_scan_history(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('history')

    def test_uncertain_evidence_blocks_and_resets_first_scan_price(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('price')

    def test_uncertain_evidence_blocks_and_resets_first_scan_trade(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('trade')

    def test_uncertain_evidence_blocks_and_resets_first_scan_repeated_page(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('repeated_page')

    def test_uncertain_evidence_blocks_and_resets_first_scan_network_error(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('network_error')

    def test_uncertain_evidence_blocks_and_resets_first_scan_wrong_account(self):
        self._uncertain_evidence_blocks_and_resets_first_scan('wrong_account')

    def _uncertain_evidence_blocks_and_resets_first_scan(self, source):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate, conditional=True)
        advance = prime(gate, intent, clock)
        assert not can_release(gate, intent, conditional=True)
        advance()
        endpoints = {
            "history": gate.rest.privateFuturesGetSettleOrdersTimerange,
            "price": gate.rest.privateFuturesGetSettlePriceOrders,
            "trade": gate.rest.privateFuturesGetSettleMyTradesTimerange,
            "repeated_page": gate.rest.privateFuturesGetSettleOrders,
            "network_error": gate.rest.privateFuturesGetSettleMyTradesTimerange,
            "wrong_account": gate.rest.privateFuturesGetSettleAccounts,
        }
        endpoint = endpoints[source]
        original = endpoint.return_value
        if source == "history":
            # A small first page is no reason to skip the later indistinguishable order.
            endpoint.side_effect = lambda p: [order(1, size=-1)] if p["offset"] == 0 else [order(2)]
        elif source == "price":
            endpoint.return_value = [{"id": 2, "user": 42, "create_time": CREATED,
                                      "initial": {"contract": CONTRACT, "size": 1, "text": "api"}}]
        elif source == "trade":
            endpoint.return_value = [{**order(2), "trade_id": 90, "order_id": 2}]
        elif source == "repeated_page":
            endpoint.return_value = [order(3, size=-1)]
        elif source == "network_error":
            endpoint.side_effect = ccxt.NetworkError("timeout")
        else:
            endpoint.return_value = {"user": 99, "currency": "USDT"}
        assert not can_release(gate, intent, conditional=True)
        endpoint.return_value = original
        endpoint.side_effect = None
        advance()
        assert not can_release(gate, intent, conditional=True)

    def test_refuses_legacy_acknowledged_expired_or_different_credentials(self):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate)
        advance = prime(gate, intent, clock)
        legacy = {"client_oid": CLIENT, "side": "buy"}
        assert not can_release(gate, legacy)
        assert not can_release(gate, {**intent, "order_id": "1"})
        assert not can_release(gate, intent, conditional=True)
        assert not gate.submission_absence_confirmed(intent, conditional=False, symbol="ETH/USDT:USDT")
        gate.rest.apiKey = "different-key"
        assert not can_release(gate, intent)
        assert not gate.rest.privateFuturesGetSettleAccounts.called
        gate.rest.apiKey = "test-key"
        advance()
        clock[0].return_value += MAX_TRADE_LOOKBACK
        assert not can_release(gate, intent)
        assert not gate.rest.privateFuturesGetSettleAccounts.called

    def test_offline_over_one_day_rechecks_live_orders_and_every_trade_window_false(self):
        self._offline_over_one_day_rechecks_live_orders_and_every_trade_window(False)

    def test_offline_over_one_day_rechecks_live_orders_and_every_trade_window_true(self):
        self._offline_over_one_day_rechecks_live_orders_and_every_trade_window(True)

    def _offline_over_one_day_rechecks_live_orders_and_every_trade_window(self, has_fill):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate, conditional=True)
        advance = prime(gate, intent, clock)
        clock[0].return_value += TRADE_QUERY_WINDOW + 600
        fill_time = CREATED + TRADE_QUERY_WINDOW + 100

        def list_trades(params):
            if params["from"] <= fill_time <= params["to"] and not params["offset"]:
                return [{**order(17, created=fill_time, size=1 if has_fill else -1),
                         "trade_id": 20, "order_id": 17}]
            return []

        gate.rest.privateFuturesGetSettleMyTradesTimerange.side_effect = list_trades
        assert not can_release(gate, intent, conditional=True)
        advance()
        assert can_release(gate, intent, conditional=True) is not has_fill
        assert not gate.rest.privateFuturesGetSettleOrdersTimerange.called
        assert all(call.args[0]["status"] == "open"
                   for call in gate.rest.privateFuturesGetSettlePriceOrders.call_args_list)

    def test_recent_cancelled_zero_fill_order_does_not_block(self):
        gate = self.gate
        clock = self.clock
        intent = prepare(gate)
        advance = prime(gate, intent, clock)
        cancelled = {**order(12), "status": "finished", "finish_as": "cancelled", "left": "1", "fill_price": "0"}
        gate.rest.privateFuturesGetSettleOrdersTimerange.side_effect = lambda p: [] if p["offset"] else [cancelled]
        assert not can_release(gate, intent)
        advance()
        assert can_release(gate, intent)

    def test_positive_lookup_uses_raw_price_order_identity_over_generic_api(self):
        gate = self.gate
        row = {"id": "7", "clientOrderId": "api", "info": {"initial": {"text": CLIENT}}}
        mapped = gate._find_order_by_client_identity([row], CLIENT)
        assert mapped["id"] == "7"
        assert mapped["clientOrderId"] == CLIENT
