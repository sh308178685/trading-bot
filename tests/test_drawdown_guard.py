"""No account connection. Test completed candles, order races and server receipts."""
from copy import deepcopy
from unittest import TestCase, mock
import pandas as pd

from test_last_fill_safety import make_bot
from test_disaster_stop import GateStub, make_bot as stop_bot, ReceiptLost
from trading import disaster_stop as stops, drawdown_guard as guard

T = 1796862900000  # 2026-12-10 08:35 CST


def frame(d=1, volume=400):
    rows = []
    for i in range(121):
        c = 50000 - d * i * 2
        rows.append(dict(timestamp=T + (i-120)*guard.BAR, high=c+1, low=c-1, close=c,
                         volume=volume if i == 119 else 100))
    return pd.DataFrame(rows)


def prepare(side="long"):
    bot = make_bot(side=side, layer=1, last_fill=50000, source="trade_history", order_id="first")
    bot.drawdown_guard_enabled = True
    bot.symbol = "BTC/USDT:USDT"
    bot.state.cycle_first_order_id = "first"
    bot.state.cycle_first_client_oid = "t-martin-first"
    bot.state.last_fill_time = str(T - 3 * guard.BAR)
    bot.state.last_fill_amount = bot.state.last_known_contracts = .0013
    bot.fetch_ohlcv_df = mock.Mock(return_value=frame(1 if side == "long" else -1))
    mark = 49750 if side == "long" else 50250
    pos = dict(symbol=bot.symbol, side=side, contracts=.0013, markPrice=mark, entryPrice=50000)
    bot._live_price_from_ws = mock.Mock(return_value=mark)
    bot.get_active_position = mock.Mock(return_value=pos)
    bot.fetch_open_orders = mock.Mock(return_value=[])
    bot.close_position = mock.Mock(return_value=True)
    bot._wait_for_position_close = mock.Mock(return_value=True)
    bot._finalize_full_exit = mock.Mock(return_value=True)
    return bot, pos


@mock.patch("trading.drawdown_guard.time.time", return_value=T/1000+12)
class GuardTests(TestCase):
    def test_incomplete_or_missing_never_triggers(self, clock):
        base = frame()
        expected = guard.observe(base, T+3000)
        base.loc[120, ["high", "low", "close", "volume"]] = [1e9, 0, 0, 1e9]
        self.assertEqual(guard.observe(base, T+3000), expected)
        for invalid in (base.iloc[:-1], base.drop(25), base.iloc[::-1]):
            with self.assertRaises(ValueError):
                guard.observe(invalid, T+3000)
        bot, pos = prepare()
        bot.fetch_ohlcv_df.return_value = None
        # PHASE1: missing data never pauses the layer-2/3 adds.
        self.assertFalse(bot._breakout_add_blocked(pos))
        bot.state.phase = "PHASE2"
        self.assertTrue(bot._breakout_add_blocked(pos))
        self.assertFalse(guard.manage(bot, pos))
        bot.close_position.assert_not_called()

    def test_risk_scope(self, clock):
        cfg = dict(symbol="BTC/USDT:USDT", exchange="gate", timeframe="5m", active_profile="plan_a_3x_7layer")
        self.assertTrue(guard.configured(cfg))
        for key, value in (("exchange","bitget"),("timeframe","1h"),("drawdown_guard_enabled",False)):
            self.assertFalse(guard.configured(dict(cfg, **{key:value})))

    def test_phase1_keeps_add_and_early_exit_cancels_it_with_proof(self, clock):
        bot, pos = prepare()
        bot.state.pending_layer = 2
        bot.state.pending_entry_order_id = "add"
        bot.state.pending_entry_client_oid = "t-martin-add"
        bot._cancel_entry_orders = mock.Mock(return_value=True)
        bot._cancel_owned_open_orders = mock.Mock(return_value=True)
        add = dict(id="add", symbol=bot.symbol, clientOrderId="t-martin-add", side="buy", reduceOnly=False)
        bot.fetch_open_orders.return_value = [add]
        # PHASE1 never pre-cancels the structural layer-2 add, but still records the break.
        self.assertFalse(bot._hold_breakout_adds(pos, [add]))
        bot._cancel_entry_orders.assert_not_called()
        self.assertTrue(bot.state.drawdown["break_ms"])
        # Cancel outcome unproven: no close, tracking kept.
        bot._resolve_missing_pending_entry_order = mock.Mock(return_value="unknown")
        guard.manage(bot, pos)
        bot._cancel_owned_open_orders.assert_called_with([add])
        bot.close_position.assert_not_called()
        self.assertEqual(bot.state.pending_entry_order_id, "add")
        # Zero fill proven: same cycle cancels, clears tracking and closes at once.
        bot._resolve_missing_pending_entry_order.return_value = "canceled_zero_fill"
        self.assertTrue(guard.manage(bot, pos))
        bot.close_position.assert_called_once_with(pos)

    def test_early_exit_aborts_when_add_fills_during_cancel(self, clock):
        bot, pos = prepare()
        bot.state.pending_layer = 2
        bot.state.pending_entry_order_id = "add"
        bot.state.pending_entry_client_oid = "t-martin-add"
        bot._cancel_owned_open_orders = mock.Mock(return_value=True)
        bot._resolve_missing_pending_entry_order = mock.Mock(return_value="canceled_zero_fill")
        add = dict(id="add", symbol=bot.symbol, clientOrderId="t-martin-add", side="buy", reduceOnly=False)
        bot.fetch_open_orders.return_value = [add]
        bot._hold_breakout_adds(pos, [add])
        bot.get_active_position.return_value = dict(pos, contracts=.0031)
        guard.manage(bot, pos)
        bot._resolve_missing_pending_entry_order.assert_not_called()
        bot.close_position.assert_not_called()

    def test_phase2_only_pauses_and_cancels_adds(self, clock):
        bot, pos = prepare()
        bot.state.layer = 2
        bot.state.pending_layer = 3
        bot.state.pending_entry_order_id = "add"
        bot.state.pending_entry_client_oid = "t-martin-add"
        bot._cancel_entry_orders = mock.Mock(return_value=True)
        add = dict(id="add", symbol=bot.symbol, clientOrderId="t-martin-add", side="buy", reduceOnly=False)
        self.assertFalse(bot._hold_breakout_adds(pos, [add]))
        bot._cancel_entry_orders.assert_not_called()
        self.assertTrue(bot.state.drawdown["paused"])
        # First three layers filled -> PHASE2: adverse 5m trend pauses and cancels the add.
        bot.state.layer, bot.state.pending_layer = 3, 4
        self.assertTrue(bot._hold_breakout_adds(pos, [add]))
        bot._cancel_entry_orders.assert_called_once_with([add])

    def test_phase1_ignores_failed_breakout_pause(self, clock):
        bot, pos = prepare()
        bot.state.layer = 2
        with mock.patch.object(guard, "hold", return_value=False), \
                mock.patch("trading.breakout_guard.add_blocked", return_value=True):
            self.assertFalse(bot._breakout_add_blocked(pos))
            bot.state.phase = "PHASE2"
            self.assertTrue(bot._breakout_add_blocked(pos))

    def test_pause_until_two_recovery_closes_and_no_exit_on_low_volume(self, clock):
        bot, pos = prepare()
        bot.state.phase = "PHASE2"
        bot.fetch_ohlcv_df.return_value = frame(volume=100)
        self.assertTrue(bot._hold_breakout_adds(pos))
        self.assertFalse(guard.manage(bot, pos))
        bot.close_position.assert_not_called()
        with mock.patch.object(guard, "_observation", return_value=dict(stamp=T, low=1, high=5, rvol=1,
                               points=[(1, 2, 49), (3, 2, 55)])) as obs:
            self.assertTrue(bot._breakout_add_blocked(pos))
            obs.return_value["points"] = [(3, 2, 55), (4, 2, 60)]
            self.assertFalse(bot._breakout_add_blocked(pos))

    def test_first_layer_both_sides_and_no_cooldown(self, clock):
        for side in ("long", "short"):
            bot, pos = prepare(side)
            self.assertFalse(bot._hold_breakout_adds(pos))
            self.assertTrue(guard.manage(bot, pos))
            bot.close_position.assert_called_once_with(pos)
            self.assertFalse(bot._reentry_cooldown_check(side)["blocked"])

    def test_no_stop_from_pre_entry_bars_or_expired_signal(self, clock):
        bot, pos = prepare()
        bot.state.last_fill_time = str(T-guard.BAR)
        self.assertFalse(bot._hold_breakout_adds(pos))
        self.assertFalse(bot.state.drawdown["break_ms"])
        bot.state.last_fill_time = str(T-3*guard.BAR)
        bot._hold_breakout_adds(pos)
        self.assertTrue(bot.state.drawdown["break_ms"])
        clock.return_value = T/1000+93
        guard.manage(bot, pos)
        bot.close_position.assert_not_called()

    def test_live_recheck_with_add_fill_error_or_rebound(self, clock):
        for kind in ("fill", "api", "flat", "opposite", "rebound", "foreign"):
            bot, pos = prepare()
            bot._hold_breakout_adds(pos)
            if kind == "fill":
                bot.get_active_position.return_value = dict(pos, contracts=.0031)
            if kind == "api":
                bot.get_active_position.return_value = bot._POSITION_API_ERROR
            if kind == "flat":
                bot.get_active_position.return_value = None
            if kind == "opposite":
                bot.get_active_position.return_value = dict(pos, side="short")
            if kind == "rebound":
                bot._live_price_from_ws.side_effect = [49750, 50001]
            if kind == "foreign":
                bot.fetch_open_orders.return_value = [dict(id="foreign", clientOrderId="mine")]
            guard.manage(bot, pos)
            bot.close_position.assert_not_called()

    def test_never_stop_multiple_layers(self, clock):
        bot, pos = prepare()
        bot.state.layer = 2
        self.assertFalse(bot._hold_breakout_adds(pos))
        self.assertFalse(guard.manage(bot, pos))
        bot.close_position.assert_not_called()

    def test_deep_latch_and_repricing(self, clock):
        bot, pos = prepare()
        bot.state.layer = 4
        bot.wick_prearm_enabled = False
        bot.exchange.supports_confirmed_stops = True
        bot.fee_rate = .0005
        pos.update(info=dict(realised_pnl="-.02"))
        self.assertTrue(bot._hold_breakout_adds(pos))
        self.assertTrue(bot.state.drawdown["deep"])
        with mock.patch.object(stops, "reconcile_rebound") as remote:
            self.assertFalse(guard.manage(bot, pos))
            remote.assert_called_once()
            bot.state.cycle_first_order_id = "different"
            guard.manage(bot, pos)
            remote.assert_called_once()
        bot.close_position.assert_not_called()


class ReboundGate(GateStub):
    def create_trigger_order(self, symbol, side, amount, trigger, price, ref, kind, opts, trigger_direction):
        assert opts["reduceOnly"] is True and trigger_direction == "take_profit"
        assert ref == "last_price" and kind == "market"
        response = self.place_position_stop_loss(symbol, position={"contracts":amount},
                     hold_side="long" if side == "sell" else "short", trigger_price=trigger,
                     trigger_type=ref, execute_price=0., client_oid=opts["clientOrderId"])
        self.orders[-1]["info"]["trigger"]["rule"] = 1 if side == "sell" else 2
        if getattr(self, "lose_rebound", False):
            raise ReceiptLost()
        return response


class ReboundTests(TestCase):
    def test_cost_basis_tick_and_funding(self):
        pos = dict(side="long", contracts=.0092, entryPrice=48757.534782608695,
                   info=dict(pnl_fund="-0.017475578376", pnl_fee="-0.089713864", pnl_pnl=0))
        target = guard.rebound_price(pos, .1, .0005)
        self.assertTrue(48793.6 < target < 48805.9)
        self.assertGreater(guard.rebound_price(dict(pos, info=dict(realised_pnl="-.20")), .1, .0005), target)
        short = guard.rebound_price(dict(pos, side="short"), .1, .0005)
        self.assertLess(short, 48720)
        with self.assertRaises((KeyError, ValueError)):
            guard.rebound_price(dict(pos, info={}), .1, .0005)

    def test_rebound_does_not_replace_hard_stop_or_duplicate_on_restart(self):
        for side, price, second in [("long", 101, 102), ("short", 99, 98)]:
            bot, pos = stop_bot(side, ReboundGate())
            bot._live_price_from_ws = lambda *args, **kw: 100
            self.assertEqual(stops.reconcile_hard(bot, pos), "covered")
            stops.reconcile_rebound(bot, pos, price)
            bot.state = deepcopy(bot.state)
            stops.reconcile_rebound(bot, pos, price)
            self.assertEqual(len(bot.exchange.trace), 2)
            stops.reconcile_rebound(bot, pos, second)
            self.assertEqual(bot.exchange.trace[-2:], [("place","3"),("cancel","2")])
            self.assertTrue(stops.has_cover(bot, pos, bot.exchange.orders))
            self.assertTrue(stops.owned_server_stop(bot, bot.exchange.orders[-1]))
            self.assertFalse(stops.disaster_order(bot.exchange.orders[-1],bot))

    def test_unknown_ack_never_reposts(self):
        bot, pos = stop_bot(exchange=ReboundGate())
        bot._live_price_from_ws = lambda *args, **kw: 100
        self.assertEqual(stops.reconcile_hard(bot, pos), "covered")
        bot.exchange.lose_rebound = True
        with self.assertRaises(ReceiptLost):
            stops.reconcile_rebound(bot, pos, 101)
        self.assertIn("rebound", bot.state.server_stop_intents)
        stops.reconcile_rebound(bot, pos, 101)
        self.assertEqual(len(bot.exchange.trace), 2)
        self.assertNotIn("rebound", bot.state.server_stop_intents)
