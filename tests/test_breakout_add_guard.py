import unittest
from unittest import mock

from test_last_fill_safety import make_bot


class BreakoutAddOrderTests(unittest.TestCase):
    def setUp(self):
        self.bot = make_bot()
        self.bot.state.cycle_first_order_id = 'first'
        self.bot.state.cycle_first_client_oid = 't-martin-first'
        self.bot.state.pending_entry_order_id = 'next'
        self.bot.state.pending_entry_client_oid = 't-martin-next'
        self.bot.state.pending_layer = 3
        self.bot.state.last_known_contracts = 2
        self.bot._breakout_add_blocked = mock.Mock(return_value=True)
        self.bot._cancel_entry_orders = mock.Mock(return_value=False)
        self.bot._resolve_missing_pending_entry_order = mock.Mock(return_value='unknown')
        self.bot._clear_pending_entry_tracking = mock.Mock()
        self.position = {'side': 'long', 'contracts': 2}
        self.add = dict(id='next', clientOrderId='t-martin-next', side='buy', amount=1,
                        symbol=self.bot.symbol, type='limit', reduceOnly=False)

    def test_cancel_exact_add_and_leave_tracking_for_fill_reconciliation(self):
        rows = [dict(self.add, id='stop', reduceOnly=True, side='sell'),
                dict(self.add, id='manual', clientOrderId='external'), self.add]
        self.assertTrue(self.bot._hold_breakout_adds(self.position, rows))
        self.bot._cancel_entry_orders.assert_called_once_with([self.add])
        self.bot._clear_pending_entry_tracking.assert_not_called()

    def test_contradictory_records_and_first_order_cannot_be_cancelled(self):
        for change in ({'clientOrderId':'external'}, {'id':'first'}, {'reduceOnly':True},
                       {'symbol':'BTC/USDT:USDT'}, {'side':'sell'}):
            with self.subTest(change=change):
                self.assertTrue(self.bot._hold_breakout_adds(self.position, [dict(self.add, **change)]))
                self.bot._cancel_entry_orders.assert_not_called()

    def test_disappeared_add_not_released_on_fill_race_or_unknown_status(self):
        self.assertTrue(self.bot._hold_breakout_adds(dict(self.position, contracts=2.5), []))
        self.bot._resolve_missing_pending_entry_order.assert_not_called()
        self.assertTrue(self.bot._hold_breakout_adds(self.position, []))
        self.bot._clear_pending_entry_tracking.assert_not_called()
        self.bot._resolve_missing_pending_entry_order.return_value = 'canceled_zero_fill'
        self.assertTrue(self.bot._hold_breakout_adds(self.position, []))
        self.bot._clear_pending_entry_tracking.assert_called_once()

    def test_resume_uses_regular_order_maintenance(self):
        self.bot._breakout_add_blocked.return_value = False
        self.assertFalse(self.bot._hold_breakout_adds(self.position, [self.add]))
        self.bot._cancel_entry_orders.assert_not_called()
