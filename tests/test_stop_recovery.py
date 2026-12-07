from contextlib import contextmanager
from copy import deepcopy
from unittest import TestCase, mock

import ccxt
from requests.exceptions import ConnectTimeout

from test_disaster_stop import GateStub, ReceiptLost, make_bot
from trading import disaster_stop as stops


class RecoveryGate(GateStub):
    def __init__(self):
        super().__init__()
        self.failure = None
        self.submission_absence_confirmed = mock.Mock(return_value=False)

    def place_position_stop_loss(self, *args, **kwargs):
        if self.failure:
            raise self.failure
        return super().place_position_stop_loss(*args, **kwargs)

    def fetch_order_by_client_id_authoritative(self, client, symbol):
        try:
            return super().fetch_order_by_client_id_authoritative(client, symbol)
        except StopIteration:
            raise ccxt.OrderNotFound(client) from None


class StopRecoveryTests(TestCase):
    def setUp(self):
        self.exchange = RecoveryGate()
        self.bot, self.position = make_bot(exchange=self.exchange)

    def test_proof_of_absence_releases_intent_after_fresh_position_check(self):
        self.exchange.failure = ccxt.RequestTimeout('lost response')
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        intent = self.bot.state.server_stop_intents['hard']
        self.assertGreater(intent['created_at'], 0)

        self.exchange.failure = None
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        self.assertIs(self.bot.state.server_stop_intents['hard'], intent)
        self.exchange.submission_absence_confirmed.assert_called_once_with(
            intent, conditional=True, symbol=self.bot.symbol)

        self.exchange.submission_absence_confirmed.return_value = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        self.assertFalse(self.bot.state.server_stop_intents)
        self.assertEqual(self.exchange.trace, [])
        self.position['contracts'] = .08
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'covered')
        self.assertEqual(self.exchange.orders[0]['amount'], .08)

    def test_flat_profit_intent_can_clear_after_absence_proof(self):
        self.exchange.failure = ccxt.RequestTimeout('lost response')
        kwargs = dict(hold_side='long', trigger_price=103.2, trigger_type='last_price', execute_price=0)
        with self.assertRaises(ccxt.RequestTimeout):
            stops.place_profit(self.bot, self.position, kwargs)
        self.assertFalse(stops.flat_intents_settled(self.bot))
        self.assertIn('profit', self.bot.state.server_stop_intents)
        self.exchange.submission_absence_confirmed.return_value = True
        self.assertTrue(stops.flat_intents_settled(self.bot))
        self.assertFalse(self.bot.state.server_stop_intents)
        self.assertEqual(self.exchange.trace, [])

    def test_acknowledged_stop_needs_an_exact_terminal_read(self):
        self.exchange.hide = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        self.assertEqual(self.bot.state.server_stop_intents['hard']['order_id'], '1')
        self.exchange.submission_absence_confirmed.return_value = True
        with mock.patch.object(self.exchange, 'fetch_order', side_effect=ccxt.OrderNotFound('1')):
            self.assertFalse(stops.flat_intents_settled(self.bot))
        self.exchange.submission_absence_confirmed.assert_not_called()
        self.exchange.archive['1']['status'] = 'unknown'
        self.assertFalse(stops.flat_intents_settled(self.bot))
        self.exchange.archive['1'].update(status='closed', triggerExecutionOrderId='child')
        self.bot._journal_update = mock.Mock()
        self.assertTrue(stops.flat_intents_settled(self.bot))
        self.bot._journal_update.assert_called_once()
        self.assertEqual(self.bot._journal_update.call_args.args[1]['triggerExecutionOrderId'], 'child')

    def test_legacy_intent_recovers_exact_identity_before_flat_cancel(self):
        self.exchange.lose_response = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        self.bot.state.server_stop_intents['hard'].pop('created_at')
        row, = self.exchange.orders
        self.assertTrue(stops.owned_server_stop(self.bot, row))
        stops.remember_open_intents(self.bot, [row])
        self.assertEqual(self.bot.state.server_stop_intents['hard']['order_id'], '1')
        self.exchange.cancel_position_stop_loss(self.bot.symbol, order_id='1')
        row.update(clientOrderId='api', symbol=self.bot.symbol)
        row['info']['initial']['text'] = 'api'
        self.assertTrue(stops.flat_intents_settled(self.bot))
        self.exchange.submission_absence_confirmed.assert_not_called()

    def test_legacy_generic_tag_cannot_supply_acknowledgement(self):
        self.exchange.lose_response = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        intent = self.bot.state.server_stop_intents['hard']
        intent.pop('created_at')
        row, = self.exchange.orders
        row.update(clientOrderId='api', symbol=self.bot.symbol)
        row['info']['initial']['text'] = 'api'
        self.assertFalse(stops.owned_server_stop(self.bot, row))
        stops.remember_open_intents(self.bot, [row])
        self.assertNotIn('order_id', intent)
        self.assertFalse(stops.flat_intents_settled(self.bot))

    def test_exact_client_echo_cannot_confirm_terminal_wrong_stop(self):
        self.exchange.lose_response = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        self.exchange.cancel_position_stop_loss(self.bot.symbol, order_id='1')
        self.exchange.archive['1'].update(amount=2)
        self.exchange.submission_absence_confirmed.return_value = True
        self.assertFalse(stops.flat_intents_settled(self.bot))
        self.exchange.submission_absence_confirmed.assert_not_called()

    def test_tracked_client_wrong_shape_does_not_fall_back_to_prefix_ownership(self):
        from test_last_fill_safety import martin

        self.exchange.lose_response = True
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
        row, = self.exchange.orders
        row['amount'] = 2
        self.assertTrue(stops.tracked_server_id(self.bot, row))
        self.assertFalse(stops.disaster_order(row, self.bot))
        self.assertFalse(martin.MartinBot._is_owned_exit_order(self.bot, row))
        stops.remember_open_intents(self.bot, [row])
        self.assertNotIn('order_id', self.bot.state.server_stop_intents['hard'])

    def test_only_definite_failure_clears_immediately(self):
        for failure, should_clear in [
            (ccxt.InvalidOrder('invalid size'), True),
            (ConnectTimeout('could not connect'), True),
            (ccxt.DuplicateOrderId('duplicate client order id'), False),
            (ccxt.RequestTimeout('lost response'), False),
        ]:
            with self.subTest(failure=failure):
                self.bot.state.server_stop_intents.clear()
                self.exchange.failure = failure
                self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'unknown')
                self.assertEqual(not self.bot.state.server_stop_intents, should_clear)

    def test_intent_is_persisted_before_guarded_post(self):
        saves = []
        self.bot._save_runtime_state.side_effect = lambda: saves.append(
            deepcopy(self.bot.state.server_stop_intents))

        def prepare(intent, *, conditional, symbol):
            self.assertTrue(conditional)
            self.assertEqual(symbol, self.bot.symbol)
            intent['submission_deadline'] = intent['created_at'] + 10

        @contextmanager
        def deadline(intent):
            self.assertEqual(saves[-1]['hard'], intent)
            self.assertIn('submission_deadline', intent)
            self.assertEqual(self.exchange.trace, [])
            yield
            self.assertEqual(self.exchange.trace, [('place', '1')])

        self.exchange.prepare_submission = prepare
        self.exchange.submission_deadline = deadline
        self.assertEqual(stops.reconcile_hard(self.bot, self.position), 'covered')
