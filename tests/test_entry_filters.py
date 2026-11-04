"""首仓入场过滤单元测试：RSI 极端过滤 + 同方向重入冷却。

场景：
- RSI 恐慌超卖 -> 趋势空拦截；RSI 修复 -> 放行
- RSI 狂拉超买 -> 趋势多拦截（对称）
- 均值回归 / 过滤关闭 / 无数据 -> 不拦截（fail-open）
- 冷却期内同方向拦截、反方向放行、过期放行、关闭放行
- SR 闸门 zone 放宽到 0.75xATR 后，原 0.5xATR 圈外的擦边位置也会被拦
"""

import importlib.util
import json
import sys
import time
import types
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent

# 与既有测试一致：屏蔽 live-exchange 可选依赖
trading_package = types.ModuleType("trading")
trading_package.__path__ = [str(ROOT / "trading")]
exchange_module = types.ModuleType("trading.exchanges")
exchange_module.create_exchange_adapter = lambda config: None
runtime_config_module = types.ModuleType("trading.runtime_config")
runtime_config_module.load_runtime_config = lambda path, default=None: default or {}
sys.modules.setdefault("trading", trading_package)
sys.modules.setdefault("trading.exchanges", exchange_module)
sys.modules.setdefault("trading.runtime_config", runtime_config_module)

module_path = ROOT / "scripts" / "martin-bot.py"
spec = importlib.util.spec_from_file_location("martin_bot_entry_filter_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}
TREND_UP_LONG = {'market_state': 'TREND_UP', 'signal': 'LONG'}
RANGE_MR_SHORT = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'SHORT'}


def make_filter_bot(tmp_path=None, **attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.sr_timeframe = '1h'
    bot.sr_entry_gate_enabled = True
    bot.sr_gate_zone_atr_multiplier = 0.75
    bot.sr_gate_breakout_buffer_atr_multiplier = 0.25
    bot.sr_gate_breakout_confirm_bars = 1
    bot._sr_gate_watch = None
    bot.rsi_extreme_entry_filter_enabled = True
    bot.rsi_extreme_oversold_block = 25.0
    bot.rsi_extreme_overbought_block = 75.0
    bot.reentry_cooldown_minutes = 45.0
    bot._last_cycle_end_ts = 0.0
    bot._last_cycle_side = None
    if tmp_path is not None:
        bot.entry_gate_state_file = Path(tmp_path) / 'entry-gate-state.json'
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


def make_ohlcv_df(closes, start_ts=1700000000000, step_ms=3600000):
    rows = []
    price = 100.0
    for i, close in enumerate(closes):
        rows.append({
            'timestamp': start_ts + i * step_ms,
            'open': price,
            'high': max(price, close) * 1.001,
            'low': min(price, close) * 0.999,
            'close': close,
            'volume': 10.0,
        })
        price = close
    return pd.DataFrame(rows)


class RsiExtremeFilterTests(unittest.TestCase):
    def test_oversold_blocks_trend_short(self):
        bot = make_filter_bot()
        ctx = dict(TREND_DOWN_SHORT, rsi=13.9)  # 今早实况
        res = bot._rsi_extreme_gate_check('short', ctx)
        self.assertTrue(res['blocked'])
        self.assertIn('超卖', res['reason'])

    def test_recovered_rsi_allows_short(self):
        bot = make_filter_bot()
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT, rsi=35.0))
        self.assertFalse(res['blocked'])

    def test_overbought_blocks_trend_long(self):
        bot = make_filter_bot()
        res = bot._rsi_extreme_gate_check('long', dict(TREND_UP_LONG, rsi=82.0))
        self.assertTrue(res['blocked'])
        self.assertIn('超买', res['reason'])

    def test_mean_reversion_not_affected(self):
        bot = make_filter_bot()
        res = bot._rsi_extreme_gate_check('short', dict(RANGE_MR_SHORT, rsi=5.0))
        self.assertFalse(res['blocked'])

    def test_disabled_allows(self):
        bot = make_filter_bot(rsi_extreme_entry_filter_enabled=False)
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT, rsi=13.9))
        self.assertFalse(res['blocked'])

    def test_no_context_fail_open(self):
        bot = make_filter_bot()
        self.assertFalse(bot._rsi_extreme_gate_check('short', None)['blocked'])
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT))
        self.assertFalse(res['blocked'])  # 无 rsi 字段 -> fail-open


class ReentryCooldownTests(unittest.TestCase):
    def test_same_side_blocked_within_cooldown(self):
        bot = make_filter_bot()
        bot._last_cycle_end_ts = time.time() - 10 * 60
        bot._last_cycle_side = 'short'
        res = bot._reentry_cooldown_check('short')
        self.assertTrue(res['blocked'])
        self.assertGreater(res['remaining_minutes'], 30)

    def test_opposite_side_allowed(self):
        bot = make_filter_bot()
        bot._last_cycle_end_ts = time.time() - 10 * 60
        bot._last_cycle_side = 'short'
        self.assertFalse(bot._reentry_cooldown_check('long')['blocked'])

    def test_expired_allows(self):
        bot = make_filter_bot()
        bot._last_cycle_end_ts = time.time() - 50 * 60  # 超过45分钟
        bot._last_cycle_side = 'short'
        self.assertFalse(bot._reentry_cooldown_check('short')['blocked'])

    def test_disabled_allows(self):
        bot = make_filter_bot(reentry_cooldown_minutes=0.0)
        bot._last_cycle_end_ts = time.time()
        bot._last_cycle_side = 'short'
        self.assertFalse(bot._reentry_cooldown_check('short')['blocked'])

    def test_record_and_reload_persistence(self):
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            bot = make_filter_bot(tmp_path=td)
            bot.state = types.SimpleNamespace(position_side='short')
            bot._record_cycle_end()
            self.assertTrue(bot.entry_gate_state_file.exists())
            fresh = make_filter_bot(tmp_path=td)
            fresh._load_entry_gate_state()
            self.assertEqual(fresh._last_cycle_side, 'short')
            self.assertGreater(fresh._last_cycle_end_ts, 0)
            # 冷却期对新实例生效
            self.assertTrue(fresh._reentry_cooldown_check('short')['blocked'])

    def test_record_ignores_unknown_side(self):
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            bot = make_filter_bot(tmp_path=td)
            bot.state = types.SimpleNamespace(position_side=None)
            bot._record_cycle_end()
            self.assertEqual(bot._last_cycle_end_ts, 0.0)


class ZoneWidenedTests(unittest.TestCase):
    """0.75xATR 圈：原 0.5xATR 圈外擦边位置也会被拦（今早 249.6 vs 249.5 场景）。"""

    def _gate_bot(self, zone_mult):
        bot = martin.MartinBot.__new__(martin.MartinBot)
        bot.symbol = "BTC/USDT:USDT"
        bot.sr_timeframe = '1h'
        bot.sr_entry_gate_enabled = True
        bot.sr_gate_zone_atr_multiplier = zone_mult
        bot.sr_gate_breakout_buffer_atr_multiplier = 0.25
        bot.sr_gate_breakout_confirm_bars = 1
        bot._sr_gate_watch = None
        # atr=499 -> 0.5x=249.5, 0.75x=374.25；支撑80740，价格80989.6：距离249.6（今早实况）
        sr = {
            'current_price': 80989.6,
            'atr': 499.0,
            'support': [80740.0, 80200.0],
            'resistance': [81400.0, 81900.0],
        }
        bot.find_support_resistance = lambda **kwargs: dict(sr)
        df = make_ohlcv_df([80995.0, 80992.0] + [80989.6])
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: df.copy()
        return bot

    def test_old_zone_just_misses(self):
        bot = self._gate_bot(0.5)
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertFalse(res['blocked'])  # 复现今早漏网

    def test_widened_zone_catches(self):
        bot = self._gate_bot(0.75)
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertTrue(res['blocked'])


if __name__ == '__main__':
    unittest.main()
