"""首仓入场闸门单元测试：EMA 拉伸闸 + 破位记忆闸。

2026-10-25 场景复盘：
- 暴跌后 RSI 刚爬回阈值即开空，两单都开在离 EMA20 拉伸 ~2.4×ATR 的位置被 V 反打套
- 第一单蹭支撑止盈（支撑刚被验证有效），几分钟后在离支撑 140 点处再开空 → 没等破位确认

覆盖：
- 拉伸闸：趋势空拉伸拦截 / 趋势多对称拦截 / 回踩内放行 / 非趋势与均值回归不管 /
  关闭与无数据 fail-open
- 破位记忆：记录贴近支撑/阻力的离场、未破位前拦同向、收盘破位确认放行并清记忆、
  价格远离作废、反向不适用、TTL 过期、确认K线不可用保守拦截、关闭放行、持久化往返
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
spec = importlib.util.spec_from_file_location("martin_bot_stretch_break_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}
TREND_UP_LONG = {'market_state': 'TREND_UP', 'signal': 'LONG'}
RANGE_MR_SHORT = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'SHORT'}


class _State:
    def __init__(self, side):
        self.position_side = side


def make_bot(tmp_path=None, **attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.sr_timeframe = '1h'
    bot.fast_ema_period = 20
    bot.slow_ema_period = 50
    bot.ema_stretch_gate_enabled = True
    bot.ema_stretch_atr_multiplier = 1.5
    bot.break_memory_enabled = True
    bot.break_memory_zone_atr_multiplier = 0.5
    bot.break_memory_invalidate_atr_multiplier = 1.0
    bot.break_memory_ttl_sec = 172800.0
    bot.sr_gate_breakout_buffer_atr_multiplier = 0.25
    bot.sr_gate_breakout_confirm_bars = 1
    bot._break_memory = None
    if tmp_path is not None:
        bot.entry_gate_state_file = Path(tmp_path) / 'entry-gate-state.json'
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


def trend_ctx(price, ema_fast, atr, base=TREND_DOWN_SHORT):
    ctx = dict(base)
    ctx.update({'price': price, 'ema_fast': ema_fast, 'atr': atr, 'rsi': 30.0, 'adx': 40.0})
    return ctx


# =========================================================
# A. EMA 拉伸闸
# =========================================================
class TestEmaStretchGate(unittest.TestCase):
    def test_short_stretched_blocks(self):
        # 2026-10-25 场景: EMA20 头顶 700 点, 5m ATR 250 -> 2.8×ATR, 必须拦
        bot = make_bot()
        result = bot._ema_stretch_gate_check('short', trend_ctx(79400.0, 80100.0, 250.0))
        self.assertTrue(result['blocked'])
        self.assertIn('拉伸过大', result['reason'])

    def test_short_pullback_allows(self):
        bot = make_bot()
        result = bot._ema_stretch_gate_check('short', trend_ctx(80000.0, 80100.0, 250.0))
        self.assertFalse(result['blocked'])

    def test_long_stretched_blocks_symmetric(self):
        bot = make_bot()
        result = bot._ema_stretch_gate_check(
            'long', trend_ctx(80800.0, 80100.0, 250.0, base=TREND_UP_LONG)
        )
        self.assertTrue(result['blocked'])
        self.assertIn('不追多', result['reason'])

    def test_long_pullback_allows(self):
        bot = make_bot()
        result = bot._ema_stretch_gate_check(
            'long', trend_ctx(80200.0, 80100.0, 250.0, base=TREND_UP_LONG)
        )
        self.assertFalse(result['blocked'])

    def test_mean_reversion_not_restricted(self):
        bot = make_bot()
        ctx = trend_ctx(79400.0, 80100.0, 250.0, base=RANGE_MR_SHORT)
        result = bot._ema_stretch_gate_check('short', ctx)
        self.assertFalse(result['blocked'])
        self.assertIn('非趋势', result['reason'])

    def test_disabled_allows(self):
        bot = make_bot(ema_stretch_gate_enabled=False)
        result = bot._ema_stretch_gate_check('short', trend_ctx(79400.0, 80100.0, 250.0))
        self.assertFalse(result['blocked'])

    def test_missing_data_fail_open(self):
        bot = make_bot()
        self.assertFalse(bot._ema_stretch_gate_check('short', None)['blocked'])
        self.assertFalse(bot._ema_stretch_gate_check('short', trend_ctx(79400.0, 80100.0, 0.0))['blocked'])

    def test_boundary_exact_threshold_allows(self):
        # 偏差恰好等于阈值不拦（严格大于才拦）: 偏差300 = 1.5×200
        bot = make_bot()
        result = bot._ema_stretch_gate_check('short', trend_ctx(79800.0, 80100.0, 200.0))
        self.assertFalse(result['blocked'])


# =========================================================
# B. 破位记忆闸
# =========================================================
class TestBreakMemoryGate(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bot = make_bot(self.tmp.name)
        self.bot._sr_breakout_confirmation_timeframe = lambda price, side: ''
        self.bot._break_memory = {
            'side': 'short',
            'level': 79218.0,
            'breakout_price': 79155.0,
            'atr': 300.0,
            'recorded_ts': time.time(),
        }

    def test_short_memory_blocks_until_break(self):
        # 复盘场景: 止盈位支撑 79218 未破, 在 79356 再开空必须被拦
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79356.0, 'atr': 300.0}
        )
        self.assertTrue(result['blocked'])
        self.assertIn('破位确认', result['reason'])

    def test_break_confirmed_allows_and_clears(self):
        self.bot._sr_breakout_confirmation_timeframe = lambda price, side: '5m'
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79100.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])
        self.assertIn('破位', result['reason'])
        self.assertEqual(result['breakout_anchor'], {
            'side': 'short', 'level': 79218.0, 'breakout_price': 79155.0, 'timeframe': '5m',
        })
        self.assertIsNone(self.bot._break_memory)

    def test_price_rally_far_invalidates(self):
        # 价格反弹离开支撑超过 1×ATR(记录) -> 结构已变, 记忆作废
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79700.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])
        self.assertIsNone(self.bot._break_memory)

    def test_opposite_side_memory_not_applied(self):
        result = self.bot._break_memory_gate_check(
            'long', TREND_UP_LONG, {'current_price': 79300.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])
        self.assertIn('反向', result['reason'])

    def test_ttl_expiry_clears(self):
        self.bot._break_memory['recorded_ts'] = time.time() - 172801.0
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79300.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])
        self.assertIsNone(self.bot._break_memory)

    def test_confirm_data_unavailable_blocks_conservatively(self):
        self.bot._sr_breakout_confirmation_timeframe = lambda price, side: None
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79300.0, 'atr': 300.0}
        )
        self.assertTrue(result['blocked'])
        self.assertIn('保守拦截', result['reason'])

    def test_non_trend_not_restricted(self):
        result = self.bot._break_memory_gate_check(
            'short', RANGE_MR_SHORT, {'current_price': 79300.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])

    def test_disabled_allows(self):
        self.bot.break_memory_enabled = False
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79300.0, 'atr': 300.0}
        )
        self.assertFalse(result['blocked'])

    def test_long_memory_symmetric(self):
        self.bot._break_memory = {
            'side': 'long',
            'level': 80700.0,
            'breakout_price': 80775.0,
            'atr': 300.0,
            'recorded_ts': time.time(),
        }
        result = self.bot._break_memory_gate_check(
            'long', TREND_UP_LONG, {'current_price': 80500.0, 'atr': 300.0}
        )
        self.assertTrue(result['blocked'])

    def test_simulate_does_not_mutate(self):
        self.bot._sr_breakout_confirmation_timeframe = lambda price, side: '1h'
        result = self.bot._break_memory_gate_check(
            'short', TREND_DOWN_SHORT, {'current_price': 79100.0, 'atr': 300.0}, simulate=True
        )
        self.assertFalse(result['blocked'])
        self.assertIsNotNone(self.bot._break_memory)


# =========================================================
# 记录与持久化
# =========================================================
class TestBreakMemoryRecordAndPersist(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bot = make_bot(self.tmp.name)
        self.bot.state = _State('short')
        self.bot._last_cycle_end_ts = 0.0
        self.bot._last_cycle_side = None
        self.bot._structure_tp_sr_cache = {'at': 0.0, 'sr': None}
        self.bot.structure_tp_sr_refresh_sec = 60.0
        self.bot._structure_tp_sr = lambda: {
            'current_price': 79300.0,
            'atr': 300.0,
            'support': [79218.0, 78900.0],
            'resistance': [80700.0],
        }

    def test_record_near_support(self):
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        mem = self.bot._break_memory
        self.assertIsNotNone(mem)
        self.assertEqual(mem['side'], 'short')
        self.assertEqual(mem['level'], 79218.0)
        self.assertAlmostEqual(mem['breakout_price'], 79218.0 - 75.0, places=6)
        self.assertAlmostEqual(mem['atr'], 300.0, places=6)

    def test_no_record_when_far_from_level(self):
        self.bot._structure_tp_sr = lambda: {
            'current_price': 80000.0,
            'atr': 300.0,
            'support': [79218.0],
            'resistance': [80700.0],
        }
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        self.assertIsNone(self.bot._break_memory)

    def test_record_long_near_resistance(self):
        self.bot.state = _State('long')
        self.bot._structure_tp_sr = lambda: {
            'current_price': 80780.0,
            'atr': 300.0,
            'support': [79218.0],
            'resistance': [80700.0],
        }
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        mem = self.bot._break_memory
        self.assertIsNotNone(mem)
        self.assertEqual(mem['side'], 'long')
        self.assertEqual(mem['level'], 80700.0)

    def test_record_disabled_noop(self):
        self.bot.break_memory_enabled = False
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        self.assertIsNone(self.bot._break_memory)

    def test_record_survives_reload(self):
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        self.bot._last_cycle_end_ts = time.time()
        self.bot._last_cycle_side = 'short'
        fresh = make_bot(self.tmp.name)
        fresh.entry_gate_state_file = self.bot.entry_gate_state_file
        fresh._load_entry_gate_state()
        self.assertIsNotNone(fresh._break_memory)
        self.assertEqual(fresh._break_memory['level'], 79218.0)
        # 清除后落盘 -> 重启无记忆
        fresh._clear_break_memory('测试清除')
        again = make_bot(self.tmp.name)
        again.entry_gate_state_file = self.bot.entry_gate_state_file
        again._load_entry_gate_state()
        self.assertIsNone(again._break_memory)

    def test_no_side_no_record(self):
        self.bot.state = _State('')
        self.bot._maybe_record_break_memory(self.bot._structure_tp_sr()["current_price"])
        self.assertIsNone(self.bot._break_memory)


if __name__ == '__main__':
    unittest.main()
