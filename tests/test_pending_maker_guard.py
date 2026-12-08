import unittest
from unittest import mock

from trading import pending_maker
from test_last_fill_safety import make_bot


class PendingMakerTests(unittest.TestCase):
    def setUp(self):
        self.bot = make_bot(layer=1)
        self.now = 1_800_000_100_000
        timer = mock.patch('trading.pending_maker.time.time', side_effect=lambda: self.now / 1000)
        timer.start()
        self.addCleanup(timer.stop)
        self.state = self.bot.state
        self.state.pending_entry_order_id = self.state.cycle_first_order_id = '1'
        self.state.pending_entry_client_oid = self.state.cycle_first_client_oid = 't-martin-maker'
        self.state.maker_reentry_after = {}
        self.state.cycle_maker_guard = dict(cycle_client_oid='t-martin-maker', side='long',
                                           price=100., armed_at_ms=self.now, atr=2., timeframe='5m')
        self.order = dict(id='1', clientOrderId='t-martin-maker', symbol=self.bot.symbol,
                          side='buy', type='limit', reduceOnly=False, status='open', filled=0., amount=1.)
        self.bot.fetch_open_orders = mock.Mock(return_value=[self.order])
        self.bot.get_active_position = mock.Mock(return_value=None)
        self.bot._cancel_entry_orders = mock.Mock()
        self.bot._price_step = lambda: .01

    def check(self, price):
        return pending_maker.check_open(self.bot, [self.order], price)

    def test_favorable_excursion_latches_and_does_not_repost_in_same_bar(self):
        self.assertFalse(self.check(101.99))
        self.assertTrue(self.check(102))
        self.bot._cancel_entry_orders.assert_called_once_with([self.order])
        self.assertTrue(self.check(100))
        self.assertEqual(self.bot._cancel_entry_orders.call_count, 2)
        self.assertEqual(self.state.pending_entry_order_id, '1')
        self.assertTrue(pending_maker.reentry_blocked(self.bot, 'long'))
        self.assertFalse(pending_maker.reentry_blocked(self.bot, 'short'))
        self.now = self.state.maker_reentry_after['long']
        self.assertFalse(pending_maker.reentry_blocked(self.bot, 'long'))

    def test_restarted_short_expires_even_if_price_missing(self):
        self.state.position_side = self.state.cycle_maker_guard['side'] = 'short'
        self.order['side'] = 'sell'
        self.assertFalse(self.check(101))
        self.now += 599999
        self.assertFalse(self.check(None))
        self.now += 1
        self.assertTrue(self.check(None))
        self.bot._cancel_entry_orders.assert_called_once_with([self.order])

    def test_deep_structure_limit_uses_original_market_and_structure_lifetime(self):
        self.state.cycle_maker_guard.update(price=95, reference_price=100, lifetime_ms=3600000)
        self.now += 600001
        self.assertFalse(self.check(100.5))
        self.now += 3000000
        self.assertTrue(self.check(100.5))
        self.bot._cancel_entry_orders.assert_called_once_with([self.order])

    def test_short_excursion_is_measured_downward(self):
        self.state.position_side = self.state.cycle_maker_guard['side'] = 'short'
        self.order['side'] = 'sell'
        self.assertFalse(self.check(105))
        self.assertTrue(self.check(98))

    def test_races_and_contradictory_fresh_orders_preserve_identity(self):
        for changes in ({'filled': .5}, {'filled': None}, {'symbol': 'BTC/EUR'}, {'id':'other'},
                        {'clientOrderId':'foreign'}, {'reduceOnly':True}, {'side':'sell'}, {'status':'closed'}):
            with self.subTest(changes=changes):
                self.bot.fetch_open_orders.return_value = [dict(self.order, **changes)]
                self.assertTrue(self.check(105))
                self.bot._cancel_entry_orders.assert_not_called()
                self.assertEqual(self.state.cycle_first_order_id, '1')
        self.bot.get_active_position.return_value = {'side':'long','contracts':.5}
        self.bot.fetch_open_orders.return_value = [self.order]
        self.assertTrue(self.check(105))
        self.bot._cancel_entry_orders.assert_not_called()

    def test_legacy_cycles_and_later_layers_unaffected(self):
        self.state.pending_layer = 2
        self.assertFalse(self.check(105))
        self.state.pending_layer = 1
        self.state.cycle_maker_guard = None
        self.assertFalse(self.check(105))
        self.bot.get_active_position.assert_not_called()

    def test_failed_persistence_does_not_send_cancel_or_lose_retry(self):
        self.bot._save_runtime_state = mock.Mock(side_effect=OSError('disk'))
        with self.assertRaises(OSError):
            self.check(105)
        self.assertNotIn('expired_reason', self.state.cycle_maker_guard)
        self.assertEqual(self.state.maker_reentry_after, {})
        self.bot._cancel_entry_orders.assert_not_called()
