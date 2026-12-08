import threading
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from trading.breakout_guard import add_blocked


HOUR = 3_600_000
END = 1_800_000_000_000


class BreakoutGuardTests(unittest.TestCase):
    def setUp(self):
        self.now = END + 60_000
        patcher = mock.patch('trading.breakout_guard.time.time', side_effect=lambda: self.now / 1000)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.anchor = dict(side='long', level=100, breakout_price=102, timeframe='1h',
                           cycle_client_oid='t-case', armed_at_ms=END - HOUR - 500)
        self.state = SimpleNamespace(cycle_breakout_anchor=self.anchor, cycle_first_client_oid='t-case')
        self.bot = SimpleNamespace(state=self.state, symbol='BTC/USDT:USDT', state_lock=threading.RLock(),
                                   action_lock=threading.RLock(), _timeframe_seconds=lambda _: 3600,
                                   _save_runtime_state=mock.Mock(), fetch_ohlcv_df=mock.Mock())
        self.pos = {'side': 'long'}

    def frame(self, closes, live=999, end=END):
        start = end - len(closes) * HOUR
        rows = [(start + i * HOUR, price) for i, price in enumerate([*closes, live])]
        return pd.DataFrame(rows, columns=['timestamp', 'close'])

    def bars(self, closes, live=999, end=END):
        self.bot.fetch_ohlcv_df.return_value = self.frame(closes, live, end)

    def check(self):
        return add_blocked(self.bot, self.pos)

    def test_long_invalidates_at_close_and_recovers_only_beyond_buffer(self):
        self.bars([104, 99], live=110)
        self.assertTrue(self.check())
        self.assertTrue(self.state.cycle_breakout_anchor['paused'])
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], END)
        self.assertTrue(self.check())
        self.bot.fetch_ohlcv_df.assert_called_once()
        self.bot._save_runtime_state.assert_called_once()
        for hour, close, paused in [(1, 101, True), (2, 102, True), (3, 103, False)]:
            self.now += HOUR
            self.bars([close], end=END + hour * HOUR)
            self.assertEqual(self.check(), paused)

    def test_short_is_symmetric_and_ignores_live_recovery(self):
        self.pos['side'] = self.anchor['side'] = 'short'
        self.anchor['breakout_price'] = 98
        self.bars([96, 100.1], live=96)
        self.assertTrue(self.check())
        self.now += HOUR
        self.bars([98.5], end=END + HOUR)
        self.assertTrue(self.check())
        self.now += HOUR
        self.bars([97], end=END + 2 * HOUR)
        self.assertFalse(self.check())

    def test_does_not_apply_pre_entry_close_or_live_excursion(self):
        self.anchor['armed_at_ms'] = END + 1
        self.bars([97, 99], live=95)
        self.assertFalse(self.check())
        self.bot._save_runtime_state.assert_not_called()
        self.now += HOUR
        self.bars([101], live=95, end=END + HOUR)
        self.assertFalse(self.check())

    def test_restart_replays_intermediate_failed_close_in_deadband(self):
        self.anchor.update(last_close_ms=END - 3 * HOUR, armed_at_ms=END - 4 * HOUR, paused=False)
        self.bars([104, 98, 101], live=105)
        self.assertTrue(self.check())

    def test_missing_candle_requires_fresh_confirmation(self):
        self.anchor.update(last_close_ms=END - 5 * HOUR, armed_at_ms=END - 6 * HOUR)
        self.bars([101])
        self.assertTrue(self.check())
        self.now += HOUR
        self.bars([104], end=END + HOUR)
        self.assertFalse(self.check())

    def test_stale_or_unsorted_candles_and_fetch_failures_hold(self):
        stale = self.frame([103], end=END-HOUR)
        reversed_rows = self.frame([103, 104]).iloc[::-1]
        invalid = self.frame([float('nan')])
        for rows in (stale, reversed_rows, invalid, None):
            with self.subTest():
                self.bot._breakout_candle_cache = None
                self.bot.fetch_ohlcv_df.return_value = rows
                self.assertTrue(self.check())
                self.assertFalse(self.bot._save_runtime_state.called)
        self.bot._breakout_candle_cache = None
        self.bot.fetch_ohlcv_df.side_effect = RuntimeError('unavailable')
        self.assertTrue(self.check())

    def test_cache_rechecks_at_boundary_even_on_api_failure(self):
        self.bars([103])
        self.assertFalse(self.check())
        self.bot.fetch_ohlcv_df.return_value = None
        self.now = END + HOUR
        self.assertTrue(self.check())
        self.assertEqual(self.bot.fetch_ohlcv_df.call_count, 2)
        self.now += 1000
        self.assertTrue(self.check())
        self.assertEqual(self.bot.fetch_ohlcv_df.call_count, 2)
        self.now += 5000
        self.bars([104], end=END + HOUR)
        self.assertFalse(self.check())

    def test_persistence_failure_keeps_pause_and_retries(self):
        self.anchor.update(paused=True, last_close_ms=END-HOUR)
        self.bars([103])
        self.bot._save_runtime_state.side_effect = OSError('disk')
        self.assertTrue(self.check())
        self.assertIs(self.state.cycle_breakout_anchor, self.anchor)
        self.bot._save_runtime_state.side_effect = None
        self.assertFalse(self.check())
        self.assertFalse(self.state.cycle_breakout_anchor['paused'])

    def test_cannot_apply_slow_read_to_replacement_cycle(self):
        def replace(**_kwargs):
            self.bot.state = SimpleNamespace(cycle_breakout_anchor=None, cycle_first_client_oid='new')
            return self.frame([103])

        self.bot.fetch_ohlcv_df.side_effect = replace
        self.assertTrue(self.check())
        self.bot._save_runtime_state.assert_not_called()

    def test_no_anchor_leaves_existing_cycles_and_unbound_anchor_holds(self):
        self.state.cycle_first_client_oid = 'another'
        self.assertTrue(self.check())
        self.state.cycle_breakout_anchor = None
        self.assertFalse(self.check())
        self.bot.fetch_ohlcv_df.assert_not_called()

    def test_invalid_levels_wrong_side_or_timeframe_never_enable_adds(self):
        for field, value in [('breakout_price', 98), ('side', 'short'), ('level', float('nan')),
                             ('timeframe', '1M'), ('armed_at_ms', self.now + HOUR)]:
            with self.subTest(field=field):
                self.state.cycle_breakout_anchor = dict(self.anchor, **{field: value})
                self.bars([104])
                self.assertTrue(self.check())
                self.assertFalse(self.bot._save_runtime_state.called)
