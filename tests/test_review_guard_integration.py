import unittest
from unittest import mock

from test_last_fill_safety import make_bot


class GuardIntegrationTests(unittest.TestCase):
    def test_fast_confirmation_uses_the_real_dataframe_loader(self):
        bot = make_bot()
        bot.sr_timeframe, bot.timeframe = "1h", "5m"
        bot.sr_gate_fast_confirm_enabled = True
        bot.sr_gate_fast_confirm_bars = 2

        def fetch(symbol, timeframe, limit):
            close = 104 if timeframe == "5m" else 100
            return [[i, close-1, close+1, close-2, close, 1] for i in range(limit)]

        bot.exchange.fetch_ohlcv = mock.Mock(side_effect=fetch)
        self.assertEqual(bot._sr_breakout_confirmation_timeframe(103, "long"), "5m")
        bot.sr_gate_fast_confirm_enabled = False
        self.assertEqual(bot._sr_breakout_confirmation_timeframe(103, "long"), "")

    def test_pause_exit_mode_requires_durable_current_cycle_and_multiple_layers(self):
        bot = make_bot()
        bot.state.cycle_first_client_oid = "first"
        anchor = {"side":"long", "cycle_client_oid":"first", "paused":True}
        bot.state.cycle_breakout_anchor = anchor
        self.assertTrue(bot._confirmed_breakout_pause("long", 2))
        self.assertFalse(bot._confirmed_breakout_pause("long", 1))
        self.assertFalse(bot._confirmed_breakout_pause("short", 2))
        bot.state.cycle_first_client_oid = "next"
        self.assertFalse(bot._confirmed_breakout_pause("long", 2))
        bot.state.cycle_first_client_oid = "first"
        anchor["paused"] = False
        self.assertFalse(bot._confirmed_breakout_pause("long", 2))

    def test_boundary_hold_returns_before_any_cancel_or_rebuild(self):
        bot = make_bot()
        bot._breakout_add_blocked = mock.Mock(return_value=None)
        bot.fetch_open_orders = mock.Mock()
        bot._cancel_entry_orders = mock.Mock()
        position = {"side":"long", "contracts":1}
        self.assertTrue(bot._hold_breakout_adds(position))
        bot._breakout_add_blocked.assert_called_once_with(position, defer_boundary=True)
        bot.fetch_open_orders.assert_not_called()
        bot._cancel_entry_orders.assert_not_called()
