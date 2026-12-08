import threading
import unittest
from types import SimpleNamespace
from unittest import mock

import pandas as pd

from trading.breakout_guard import add_blocked


HOUR = 3_600_000
ROLLOVER = 1_800_000_000_000


class BreakoutClockSkewTests(unittest.TestCase):
    def setUp(self):
        self.now = ROLLOVER - 1500
        clock = mock.patch('trading.breakout_guard.time.time', side_effect=lambda: self.now / 1000)
        clock.start()
        self.addCleanup(clock.stop)
        self.anchor = dict(
            side='long', level=100, breakout_price=102, timeframe='1h',
            cycle_client_oid='t-skew', armed_at_ms=ROLLOVER - 2 * HOUR + 1,
            last_close_ms=ROLLOVER - HOUR, paused=False,
        )
        self.state = SimpleNamespace(cycle_breakout_anchor=self.anchor, cycle_first_client_oid='t-skew')
        self.bot = SimpleNamespace(
            state=self.state, symbol='BTC/USDT:USDT', state_lock=threading.RLock(),
            action_lock=threading.RLock(), _timeframe_seconds=lambda _: 3600,
            _save_runtime_state=mock.Mock(), fetch_ohlcv_df=mock.Mock(),
        )
        self.position = {'side': 'long'}

    def candles(self, closing_price, *, include_next=True):
        rows = [(ROLLOVER - 2 * HOUR, 105), (ROLLOVER - HOUR, closing_price)]
        if include_next:
            rows.append((ROLLOVER, 200))
        self.bot.fetch_ohlcv_df.return_value = pd.DataFrame(rows, columns=['timestamp', 'close'])

    def decision(self, *, existing=False):
        return add_blocked(self.bot, self.position, defer_boundary=existing)

    def test_future_successor_defers_without_applying_the_preceding_close(self):
        self.candles(99)
        self.assertIsNone(self.decision(existing=True))
        self.assertIs(self.decision(), True)
        self.assertIs(self.state.cycle_breakout_anchor, self.anchor)
        self.bot._save_runtime_state.assert_not_called()

        self.now = ROLLOVER
        self.assertIs(self.decision(existing=True), True)
        self.assertTrue(self.state.cycle_breakout_anchor['paused'])
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], ROLLOVER)

    def test_late_successor_defers_and_retries_as_soon_as_it_is_available(self):
        self.now = ROLLOVER + 800
        self.candles(103, include_next=False)
        self.assertIsNone(self.decision(existing=True))
        self.assertIs(self.decision(), True)
        self.bot._save_runtime_state.assert_not_called()

        self.candles(103)
        self.assertIs(self.decision(), False)
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], ROLLOVER)

    def test_existing_pause_waits_for_confirmed_recovery(self):
        self.anchor['paused'] = True
        self.candles(103)
        self.assertIs(self.decision(existing=True), True)
        self.bot._save_runtime_state.assert_not_called()

        self.now = ROLLOVER + 1000
        self.candles(103, include_next=False)
        self.assertIs(self.decision(existing=True), True)
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], ROLLOVER - HOUR)
        self.bot._save_runtime_state.assert_not_called()

        self.candles(103)
        self.assertIs(self.decision(existing=True), False)
        self.assertFalse(self.state.cycle_breakout_anchor['paused'])
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], ROLLOVER)

    def test_prior_verified_invalidation_can_still_cancel_during_rollover(self):
        self.anchor['last_close_ms'] = 0
        self.candles(103)
        self.bot.fetch_ohlcv_df.return_value.loc[0, 'close'] = 99
        self.assertIs(self.decision(existing=True), True)
        self.assertTrue(self.state.cycle_breakout_anchor['paused'])
        self.assertEqual(self.state.cycle_breakout_anchor['last_close_ms'], ROLLOVER - HOUR)

    def test_material_staleness_and_bad_future_data_preserve_cancel_behavior(self):
        for offset, include_next in [(-2500, True), (2500, False)]:
            with self.subTest(offset=offset):
                self.bot._breakout_candle_cache = None
                self.now = ROLLOVER + offset
                self.candles(103, include_next=include_next)
                self.assertIs(self.decision(existing=True), True)
        self.bot._breakout_candle_cache = None
        self.now = ROLLOVER - 500
        self.candles(103)
        self.bot.fetch_ohlcv_df.return_value.loc[2, 'timestamp'] += 100
        self.assertIs(self.decision(existing=True), True)
        self.bot._breakout_candle_cache = None
        self.bot.fetch_ohlcv_df.side_effect = RuntimeError('exchange unavailable')
        self.assertIs(self.decision(existing=True), True)
        self.bot._save_runtime_state.assert_not_called()

    def test_verified_cache_expires_before_possible_exchange_rollover(self):
        self.now = ROLLOVER - 3000
        self.candles(99, include_next=False)
        self.assertIs(self.decision(), False)
        self.assertIs(self.decision(existing=True), False)
        self.bot.fetch_ohlcv_df.assert_called_once()

        self.now = ROLLOVER - 1500
        self.candles(99)
        self.assertIs(self.decision(), True)
        self.assertEqual(self.bot.fetch_ohlcv_df.call_count, 2)
        self.bot._save_runtime_state.assert_not_called()
