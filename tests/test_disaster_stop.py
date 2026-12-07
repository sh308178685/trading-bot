"""Offline Gate disaster-stop and exit regression tests."""
from copy import deepcopy
from threading import Event, RLock
from types import SimpleNamespace
from unittest import TestCase, mock

from trading import disaster_stop as stops


class ReceiptLost(Exception):
    pass


class GateStub:
    supports_confirmed_stops = True

    def __init__(self):
        self.orders, self.archive, self.trace = [], {}, []
        self.lose_response = False
        self.hide = False

    def fetch_open_orders(self, symbol):
        return [] if self.hide else deepcopy(self.orders)

    def price_to_precision(self, symbol, value):
        return str(round(value, 1))

    def place_position_stop_loss(self, symbol, *, position, hold_side, trigger_price,
                                 trigger_type, execute_price, client_oid):
        oid = str(len(self.archive) + 1)
        row = dict(id=oid, clientOrderId=client_oid, amount=position['contracts'],
                   status='open', reduceOnly=True, side='sell' if hold_side == 'long' else 'buy',
                   info={'initial': {'price': execute_price, 'text': client_oid},
                         'trigger': {'price': trigger_price,
                                     'price_type': 1 if trigger_type == 'mark_price' else 0,
                                     'rule': 2 if hold_side == 'long' else 1}})
        self.trace.append(('place', oid))
        self.orders.append(row)
        self.archive[oid] = row
        if self.lose_response:
            raise ReceiptLost()
        return {'id': oid}

    def cancel_position_stop_loss(self, symbol, *, order_id):
        self.trace.append(('cancel', order_id))
        self.archive[order_id]['status'] = 'canceled'
        self.orders = [o for o in self.orders if o['id'] != order_id]

    def fetch_order(self, oid, symbol, params):
        return deepcopy(self.archive[oid])

    def fetch_order_by_client_id_authoritative(self, client, symbol):
        return next(deepcopy(r) for r in self.archive.values() if r['clientOrderId'] == client)


def make_bot(side='long', exchange=None, state=None):
    pos = dict(side=side, contracts=.07, entryPrice=100.3, markPrice=100.3, leverage=4)
    bot = SimpleNamespace(
        exchange=exchange or GateStub(), symbol='BTC/USDT:USDT',
        action_lock=RLock(), state_lock=RLock(), _exit_in_progress=Event(),
        state=state or SimpleNamespace(server_stop_intents={}), max_loss_pct=.13, leverage=4,
        _price_step=lambda: .1, _save_runtime_state=mock.Mock(), _POSITION_API_ERROR=object(),
        get_active_position=lambda: deepcopy(pos))
    return bot, pos


class DisasterStops(TestCase):
    def test_side_reference_rounding_and_restart(self):
        for side, threshold in [('long', 97.1), ('short', 103.5)]:
            with self.subTest(side=side):
                bot, pos = make_bot(side)
                self.assertEqual(stops.reconcile_hard(bot, pos), 'covered')
                row, = bot.exchange.orders
                self.assertEqual(float(row['info']['trigger']['price']), threshold)
                self.assertTrue(stops.has_cover(bot, pos, [row]))
                restarted, recovered = make_bot(side, bot.exchange)
                self.assertEqual(stops.reconcile_hard(restarted, recovered), 'covered')
                self.assertEqual(bot.exchange.trace, [('place', '1')])

    def test_changed_size_and_average_keep_old_until_new_visible(self):
        bot, pos = make_bot()
        self.assertEqual(stops.reconcile_hard(bot, pos), 'covered')
        pos.update(contracts=.11, entryPrice=98.)
        bot.exchange.lose_response = True
        self.assertEqual(stops.reconcile_hard(bot, pos), 'unknown')
        self.assertEqual(bot.exchange.trace, [('place','1'), ('place','2')])
        self.assertIn('hard', bot.state.server_stop_intents)
        restarted, now = make_bot(exchange=bot.exchange,state=deepcopy(bot.state))
        now.update(pos)
        self.assertEqual(stops.reconcile_hard(restarted, now), 'covered')
        self.assertEqual(bot.exchange.trace, [('place','1'), ('place','2'), ('cancel','1')])

    def test_no_retry_while_remote_view_missing_or_unsettled(self):
        bot, pos = make_bot()
        bot.exchange.hide = True
        for _ in range(2):
            self.assertEqual(stops.reconcile_hard(bot, pos), 'unknown')
        self.assertEqual(bot.exchange.trace, [('place','1')])
        self.assertFalse(stops.flat_intents_settled(bot))
        bot.exchange.cancel_position_stop_loss(bot.symbol, order_id='1')
        self.assertTrue(stops.flat_intents_settled(bot))

    def test_crossed_and_wrong_rule_do_not_count_as_coverage(self):
        bot, pos = make_bot()
        pos['markPrice'] = 97.0
        self.assertEqual(stops.reconcile_hard(bot, pos), 'breached')
        self.assertFalse(bot.exchange.trace)
        pos['markPrice'] = 100
        self.assertEqual(stops.reconcile_hard(bot, pos), 'covered')
        row, = bot.exchange.orders
        row['info']['trigger']['rule'] = 1
        self.assertFalse(stops.has_cover(bot, pos, [row]))
        row['info']['trigger']['rule'] = 2
        row['reduceOnly'] = False
        self.assertFalse(stops.has_cover(bot, pos, [row]))

    def test_profit_lost_ack_recovered_without_touching_disaster_stop(self):
        bot, pos = make_bot()
        self.assertEqual(stops.reconcile_hard(bot, pos), 'covered')
        kwargs = dict(hold_side='long', trigger_price=103.2, trigger_type='last_price', execute_price=0)
        bot.exchange.lose_response = True
        with self.assertRaises(ReceiptLost):
            stops.place_profit(bot, pos, kwargs)
        restarted, now = make_bot(exchange=bot.exchange, state=deepcopy(bot.state))
        confirmed = stops.place_profit(restarted, now, kwargs)
        self.assertEqual(confirmed['id'], '2')
        self.assertEqual(confirmed['confirmedPrice'], 103.2)
        self.assertEqual(bot.exchange.trace, [('place','1'), ('place','2')])


class ApiPlaceholderTests(TestCase):
    def setUp(self):
        self.bot, self.pos = make_bot('short')
        spec = stops.hard_spec(self.bot, self.pos)
        self.intent = dict(spec, client='t-martin-hs-ours', order_id='41')
        self.row = {
            'id':'41', 'status':'open', 'symbol':'BTC/USDT:USDT', 'clientOrderId':'api',
            'side':'buy', 'amount':self.pos['contracts'], 'reduceOnly':True, 'type':'trigger',
            'info':{'initial':{'text':'api','contract':'BTC_USDT','price':'0'},
                    'trigger':{'price_type':1, 'rule':1, 'price':str(spec['price'])}},
        }
        self.bot.exchange.orders = [self.row]
        self.bot.exchange.archive = {'41':self.row}
        self.bot.state.server_stop_intents = {'hard':deepcopy(self.intent)}

    def test_old_ack_migrates_to_persisted_ownership_without_submitting(self):
        self.assertTrue(stops.has_cover(self.bot,self.pos,[self.row]))
        self.assertEqual(stops.reconcile_hard(self.bot,self.pos),'covered')
        self.assertEqual(self.bot.exchange.trace, [])
        self.assertFalse(self.bot.state.server_stop_intents)
        self.assertEqual(self.bot.state.server_stop_receipts['41']['symbol'], self.bot.symbol)
        from test_last_fill_safety import martin
        from dataclasses import asdict
        saved = asdict(martin.RuntimeState(server_stop_receipts=self.bot.state.server_stop_receipts))
        restarted, pos = make_bot('short', self.bot.exchange, martin.RuntimeState(**saved))
        self.assertTrue(martin.MartinBot._is_owned_exit_order(restarted, self.row))
        self.assertTrue(stops.has_cover(restarted, pos, [self.row]))
        self.assertEqual(stops.reconcile_hard(restarted,pos), 'covered')
        self.assertEqual(self.bot.exchange.trace, [])
        pos.update(contracts=.09)
        self.assertEqual(stops.reconcile_hard(restarted,pos), 'covered')
        self.assertEqual(self.bot.exchange.trace,[('place','2'),('cancel','41')])
        self.assertNotIn('41',restarted.state.server_stop_receipts)

    def test_no_ack_never_adopts_foreign_or_retries_unknown_submission(self):
        del self.bot.state.server_stop_intents['hard']['order_id']
        self.assertFalse(stops.disaster_order(self.row,self.bot))
        self.assertFalse(stops.has_cover(self.bot,self.pos,[self.row]))
        self.assertEqual(stops.reconcile_hard(self.bot,self.pos),'unknown')
        self.assertEqual(self.bot.exchange.trace, [])

    def test_crosscheck_ack_contract_direction_rule_quantity_price_and_client(self):
        variants = []
        for field, wrong in [('id','foreign'), ('symbol','ETH/USDT:USDT'), ('side','sell'),
                             ('amount',1000),('reduceOnly',False)]:
            row = deepcopy(self.row)
            row[field] = wrong
            variants.append(row)
        for key, value in [('price','1'), ('price_type',0), ('rule',2)]:
            row = deepcopy(self.row)
            row['info']['trigger'][key]=value
            variants.append(row)
        for key, value in [('text','t-user-elsewhere'), ('contract','ETH_USDT'), ('price','5')]:
            row = deepcopy(self.row)
            row['info']['initial'][key]=value
            variants.append(row)
        row=deepcopy(self.row)
        row.pop('symbol')
        row['info']['initial'].pop('contract')
        variants.append(row)
        for row in variants:
            with self.subTest(row=row):
                self.assertFalse(stops.owned_server_stop(self.bot,row))
                self.assertFalse(stops.has_cover(self.bot,self.pos,[row]))

    def test_api_not_a_shared_ownership_or_cancel_verification_key(self):
        from test_last_fill_safety import martin
        bot = martin.MartinBot.__new__(martin.MartinBot)
        bot.state = martin.RuntimeState(server_stop_intents={'hard':self.intent},
                                       protective_stop_client_oid='api')
        bot.exchange = self.bot.exchange
        bot.symbol = self.bot.symbol
        foreign = deepcopy(self.row)
        foreign['id']='99'
        self.assertTrue(bot._is_owned_exit_order(self.row))
        self.assertTrue(bot._is_exit_protection(self.row))
        self.assertFalse(bot._is_owned_exit_order(foreign))
        bot.exchange.cancel_orders=mock.Mock()
        bot.fetch_open_orders=lambda: [foreign]
        self.assertTrue(bot._cancel_owned_open_orders([self.row]))
        bot.exchange.cancel_orders.assert_called_once()
        self.row['status']='canceled'
        self.assertTrue(stops.flat_intents_settled(self.bot))

    def test_profit_ack_uses_real_local_client_identity(self):
        self.intent['client']='t-martin-ps-ours'
        self.bot.state.server_stop_intents={'profit':self.intent}
        row=stops.place_profit(self.bot,self.pos,{})
        self.assertEqual(row['confirmedClientId'],'t-martin-ps-ours')
        self.assertTrue(stops.owned_server_stop(self.bot,self.row))
        self.assertFalse(stops.disaster_order(self.row,self.bot))


class ExitOrderTests(TestCase):
    def bot(self):
        from test_last_fill_safety import martin
        bot = martin.MartinBot.__new__(martin.MartinBot)
        bot.state = martin.RuntimeState(protective_stop_order_id='protect')
        bot.action_lock = RLock()
        bot._exit_in_progress = Event()
        bot._write_live_snapshot = mock.Mock()
        bot._cancel_owned_open_orders = mock.Mock(return_value=True)
        bot._wait_for_position_close = mock.Mock(return_value=False)
        bot.close_position = mock.Mock(return_value={'id':'close'})
        bot.get_active_position = lambda: {'side':'long','contracts':1}
        bot.sync_state_with_exchange = mock.Mock()
        bot.exchange = SimpleNamespace()
        return bot

    def test_exit_keeps_protective_order_if_positions_or_orders_uncertain(self):
        stop = dict(id='protect', type='trigger', reduceOnly=True)
        for orders in [None, [stop], [stop, {'id':'manual'}]]:
            with self.subTest(orders=orders):
                bot = self.bot()
                bot.fetch_open_orders = lambda: orders
                self.assertFalse(bot._execute_exit_pipeline('risk'))
                bot._cancel_owned_open_orders.assert_not_called()
                self.assertEqual(bot.close_position.call_count, int(orders == [stop]))

    def test_finalizer_keeps_protection_until_exchange_confirms_zero(self):
        bot = self.bot()
        bot.fetch_open_orders = lambda: [dict(id='protect',type='trigger',reduceOnly=True)]
        self.assertFalse(bot._finalize_full_exit('risk'))
        bot._cancel_owned_open_orders.assert_not_called()
