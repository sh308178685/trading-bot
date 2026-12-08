from threading import Event, RLock
import unittest
from unittest.mock import Mock

from test_strong_trend_entry import ctx, make_bot, martin


class StrongTrendMaturityTests(unittest.TestCase):
    def test_hot_band_uses_nearest_valid_structure_in_every_entry_mode(self):
        price = 65000.0
        sr = {'support': [64400.0, 64974.0, 64700.0], 'resistance': [65600.0, 65026.0, 65300.0]}
        for mode in ('passive_limit', 'market', 'marketable_limit'):
            bot = make_bot(strong_trend_entry_mode=mode, level_offset_pct=0.0004)
            for side, rsi, order_side, expected in (
                ('long', 70.0, 'buy', 64700.0 * 1.0004),
                ('short', 30.0, 'sell', 65300.0 * 0.9996),
            ):
                with self.subTest(mode=mode, side=side):
                    context = ctx(signal=side.upper(), price=price, rsi=rsi)
                    self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan(side, context))
                    plan = bot._build_first_entry_plan(side, price, sr, context)
                    self.assertFalse(plan['blocked'])
                    self.assertEqual(plan['source'], 'strong_trend_structure_pullback')
                    self.assertEqual(plan['entry_type'], 'limit')
                    self.assertEqual(plan['order_side'], order_side)
                    self.assertAlmostEqual(plan['entry_price'], expected)

    def test_missing_invalid_or_too_near_structure_skips_entry(self):
        bot = make_bot(strong_trend_entry_mode='passive_limit', level_offset_pct=0.0004)
        price = 10000.0
        for side, rsi, key, other_key, wrong_side, just_inside_tick in (
            ('long', 73.0, 'support', 'resistance', 10012.0, 9995.96),
            ('short', 27.0, 'resistance', 'support', 9988.0, 10004.04),
        ):
            offset = 1.0004 if side == 'long' else 0.9996
            near_level = just_inside_tick / offset
            bot._price_to_precision = lambda value: round(value, 1)
            for sr in (None, {other_key: [wrong_side]}, {key: [near_level, wrong_side, float('inf'), None]}):
                with self.subTest(side=side, sr=sr):
                    plan = bot._build_first_entry_plan(side, price, sr, ctx(signal=side.upper(), rsi=rsi, atr=10.0))
                    self.assertTrue(plan['blocked'])
                    self.assertEqual(plan['entry_price'], 0.0)

    def test_hot_high_or_falling_adx_does_not_fall_back_to_clamped_quote(self):
        bot = make_bot(level_offset_pct=0.0004)
        for adx, series in ((50.0, [48.0, 50.0]), (38.0, [40.0, 38.0])):
            with self.subTest(adx=adx, series=series):
                context = ctx(adx=adx, adx_series=series, rsi=28.0)
                plan = bot._build_first_entry_plan('short', 78000.0, {'resistance': [79000.0]}, context)
                self.assertFalse(plan['blocked'])
                self.assertAlmostEqual(plan['entry_price'], 79000.0 * 0.9996)

    def test_just_outside_hot_band_keeps_passive_maker(self):
        bot = make_bot(strong_trend_entry_mode='passive_limit', level_offset_pct=0.0004)
        for side, rsi, factor in (('long', 69.99, 0.9998), ('short', 30.01, 1.0002)):
            with self.subTest(side=side):
                plan = bot._build_first_entry_plan(side, 78000.0, None, ctx(signal=side.upper(), rsi=rsi))
                self.assertEqual(plan['source'], 'strong_trend_passive_maker')
                self.assertAlmostEqual(plan['entry_price'], 78000.0 * factor)

    def test_non_strong_signals_keep_their_structure_fallback(self):
        for bot, context in (
            (make_bot(), ctx(signal='LONG', adx=33.9, rsi=72.0)),
            (make_bot(strong_trend_entry_enabled=False), ctx(signal='LONG', rsi=72.0)),
            (make_bot(), dict(ctx(signal='LONG', adx=18.0, rsi=25.0), market_state='RANGE_MEAN_REVERSION')),
        ):
            with self.subTest(context=context):
                plan = bot._build_first_entry_plan('long', 78000.0, None, context)
                self.assertEqual(plan['source'], 'no_structure_fallback')

    def test_hard_extremes_and_waterfall_exemption_keep_their_thresholds(self):
        bot = make_bot()
        bot._waterfall_override_check = Mock(return_value={'confirmed': False})
        for side, inside, outside in (('long', 75.0, 75.01), ('short', 25.0, 24.99)):
            with self.subTest(side=side):
                self.assertFalse(bot._rsi_extreme_gate_check(side, ctx(signal=side.upper(), rsi=inside))['blocked'])
                self.assertTrue(bot._rsi_extreme_gate_check(side, ctx(signal=side.upper(), rsi=outside))['blocked'])
        bot._waterfall_override_check.return_value = {'confirmed': True}
        self.assertFalse(bot._rsi_extreme_gate_check('short', ctx(rsi=24.99))['blocked'])

    def test_live_entry_path_uses_rounded_price_for_sizing_and_skips_missing_structure(self):
        bot = make_bot(strong_trend_entry_mode='passive_limit', level_offset_pct=0.0004)
        bot.min_balance = 1.0
        bot.first_order_ratio = 0.02
        bot.leverage = 5.0
        bot._exit_in_progress = Event()
        bot.action_lock = RLock()
        bot.state_lock = RLock()
        bot.state = martin.RuntimeState()
        bot.get_balance_snapshot = lambda: {'equity': 1000.0}
        bot._calculate_order_margin = lambda desired, *_: desired
        bot.fetch_open_orders = lambda: []
        bot._has_pending_entry_order = lambda *args, **kwargs: False
        bot.get_active_position = lambda: None
        bot.find_support_resistance = Mock(return_value=None)
        bot._price_to_precision = lambda value: round(value, 1)
        bot._normalize_amount = Mock(side_effect=lambda value: round(value, 5))
        bot._submit_entry_order = Mock(return_value={'id': 'limit-1'})
        bot._save_runtime_state = Mock()
        bot._write_live_snapshot = Mock()
        for gate in (
            '_reentry_cooldown_check', '_wave_reset_gate_check', '_htf_trend_gate_check',
            '_volume_flow_gate_check', '_derivatives_flow_gate_check', '_v_reversal_gate_check',
            '_ema_stretch_gate_check', '_sr_entry_gate_check', '_break_memory_gate_check',
            '_mr_breakout_gate_check', '_adx_regime_shift_check',
        ):
            setattr(bot, gate, Mock(return_value={'blocked': False}))

        price = 65000.0
        context = ctx(rsi=27.0, price=price)
        self.assertFalse(bot.place_first_order('short', price, context))
        bot._normalize_amount.assert_not_called()
        bot._submit_entry_order.assert_not_called()

        bot.find_support_resistance.return_value = {'support': [], 'resistance': [65300.0]}
        self.assertTrue(bot.place_first_order('short', price, context))
        rounded_price = 65273.9
        bot._normalize_amount.assert_called_once_with(100.0 / rounded_price)
        bot._submit_entry_order.assert_called_once_with(
            'sell', round(100.0 / rounded_price, 5), rounded_price, '首仓',
            order_type='limit', intent_layer=1, intent_equity=1000.0, breakout_anchor=None,
            maker_guard=dict(side='short', price=rounded_price, atr=context['atr'],
                             reference_price=price, lifetime_ms=600000, timeframe='5m'),
        )
