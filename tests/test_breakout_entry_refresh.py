import unittest

from test_sr_entry_gate import TREND_DOWN_SHORT, TREND_UP_LONG, make_gate_bot, make_ohlcv_df


class BreakoutEntryRefreshTests(unittest.TestCase):
    def test_long_breakout_cannot_bypass_new_resistance(self):
        bot = make_gate_bot(closed_closes=[48088.7, 48553.6], live_close=48508.4)
        old = {'side': 'long', 'level': 47967.1, 'breakout_price': 48127.27}
        bot._sr_gate_watch = dict(old)
        sr = {'current_price': 48508.4, 'atr': 640.68, 'key_resistance': [48655.8, 51347.45]}
        preview = bot._sr_entry_gate_check('long', TREND_UP_LONG, sr, simulate=True)
        self.assertTrue(preview['blocked'])
        self.assertEqual(preview['level'], 48655.8)
        self.assertEqual(bot._sr_gate_watch, old)
        self.assertNotIn('breakout_anchor', preview)
        self.assertEqual(bot._sr_entry_gate_check('long', TREND_UP_LONG, sr), preview)
        self.assertEqual(bot._sr_gate_watch['level'], 48655.8)

    def test_short_breakout_cannot_bypass_new_support(self):
        bot = make_gate_bot(closed_closes=[103.0, 100.5], live_close=99.6)
        bot._sr_gate_watch = {'side': 'short', 'level': 102., 'breakout_price': 101.5}
        sr = {'current_price': 99.6, 'atr': 2., 'key_support': [99., 95.]}
        result = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertTrue(result['blocked'])
        self.assertEqual(bot._sr_gate_watch['level'], 99.)
        bot.fetch_ohlcv_df = lambda **kwargs: make_ohlcv_df([99., 98.2, 99.2])
        result = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertFalse(result['blocked'])
        self.assertEqual(result['breakout_anchor'], {
            'side': 'short', 'level': 99., 'breakout_price': 98.5, 'timeframe': '1h',
        })

    def test_old_confirmed_level_retained_if_next_level_far_or_missing(self):
        for levels in ([], [103.], [110.], [103., 110.]):
            with self.subTest(levels=levels):
                bot = make_gate_bot(closed_closes=[103., 104.], live_close=104.2)
                old = {'side': 'long', 'level': 103., 'breakout_price': 103.5}
                bot._sr_gate_watch = dict(old)
                sr = {'current_price': 104.2, 'atr': 2., 'key_resistance': levels}
                result = bot._sr_entry_gate_check('long', TREND_UP_LONG, sr)
                self.assertEqual(result['breakout_anchor'], {**old, 'timeframe': '1h'})
                self.assertIsNone(bot._sr_gate_watch)
                self.assertNotIn('breakout_anchor', bot._sr_entry_gate_check(
                    'long', TREND_UP_LONG, {**sr, 'key_resistance': []}))

    def test_fast_confirmation_attaches_its_actual_timeframe(self):
        bot = make_gate_bot(side_config={'sr_gate_fast_confirm_enabled': True, 'timeframe': '5m'})
        dfs = {'1h': make_ohlcv_df([101., 102., 105.]),
               '5m': make_ohlcv_df([103., 104., 104.3, 102.8])}
        bot.fetch_ohlcv_df = lambda timeframe, limit: dfs[timeframe]
        result = bot._sr_entry_gate_check('long', TREND_UP_LONG, {
            'current_price': 102.8, 'atr': 2., 'key_resistance': [103.],
        })
        self.assertEqual(result['breakout_anchor']['timeframe'], '5m')
        self.assertTrue(bot._sr_gate_closed_break_confirmed(103.5, 'long'))
        dfs['5m'] = make_ohlcv_df([102., 103.2, 103.3, 105.])
        self.assertFalse(bot._sr_gate_closed_break_confirmed(103.5, 'long'))
