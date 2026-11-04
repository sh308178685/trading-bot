"""结构收紧止盈（structure TP）单元测试。

场景：
- 空头贴近支撑 / 多头贴近阻力 -> 激活阈值压到成本地板、回撤容忍砍半
- 远离结构位 -> 原样返回
- 关闭 / 无方向 / 无SR / 无ATR / SR异常 -> fail-open
- 回撤地板 clamp、激活阈值只降不升
- 状态转换只打一次日志
- _build_risk_context 集成：调整值进入风控上下文
"""

import importlib.util
import io
import sys
import time
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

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
spec = importlib.util.spec_from_file_location("martin_bot_structure_tp_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


DEFAULT_SR = {
    'current_price': 98.6,
    'atr': 2.0,  # zone = 1.0
    'support': [98.0, 95.0],
    'resistance': [103.0, 106.0],
}


def make_bot(sr=DEFAULT_SR, enabled=True):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.structure_tp_enabled = enabled
    bot.structure_tp_zone_atr_multiplier = 0.5
    bot.structure_tp_drawdown_multiplier = 0.5
    bot.structure_tp_trail_ratio_floor = 0.05
    bot.structure_tp_sr_refresh_sec = 60.0
    # 成本地板组件：max(0.005, 0.005, 2*0.0005*3+0.001=0.004) = 0.005
    bot.trailing_activation_min_pct = 0.005
    bot.protective_stop_min_profit_pct = 0.005
    bot.fee_rate = 0.0005
    bot.leverage = 3.0
    bot._structure_tp_last_active = False
    bot._structure_tp_sr_cache = {'at': time.time(), 'sr': sr}
    bot.find_support_resistance = mock.Mock(return_value=sr)
    return bot


class TestStructureTpAdjust(unittest.TestCase):
    def test_short_near_support_tightens(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertTrue(info['active'])
        self.assertAlmostEqual(activate, 0.005)
        self.assertAlmostEqual(trail, 0.155)
        self.assertAlmostEqual(info['level'], 98.0)
        self.assertAlmostEqual(info['distance'], 0.6)
        self.assertAlmostEqual(info['zone'], 1.0)

    def test_short_far_from_support_unchanged(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('short', 100.5, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)
        self.assertEqual(trail, 0.31)

    def test_long_near_resistance_tightens(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('long', 102.4, 0.009, 0.31)
        self.assertTrue(info['active'])
        self.assertAlmostEqual(activate, 0.005)
        self.assertAlmostEqual(trail, 0.155)
        self.assertAlmostEqual(info['level'], 103.0)

    def test_long_far_from_resistance_unchanged(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('long', 101.0, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)
        self.assertEqual(trail, 0.31)

    def test_disabled_keeps_values(self):
        bot = make_bot(enabled=False)
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)
        self.assertEqual(trail, 0.31)

    def test_no_side_keeps_values(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values(None, 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)
        self.assertEqual(trail, 0.31)

    def test_sr_none_fails_open(self):
        bot = make_bot(sr=None)
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)

    def test_sr_exception_fails_open(self):
        bot = make_bot()
        with mock.patch.object(bot, '_structure_tp_sr', side_effect=RuntimeError("boom")):
            activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)

    def test_zero_atr_fails_open(self):
        bot = make_bot(sr={'current_price': 98.6, 'atr': 0.0, 'support': [98.0], 'resistance': []})
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)

    def test_no_levels_fails_open(self):
        bot = make_bot(sr={'current_price': 98.6, 'atr': 2.0, 'support': [], 'resistance': []})
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)

    def test_trail_ratio_floor_clamp(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.08)
        self.assertTrue(info['active'])
        self.assertAlmostEqual(trail, 0.05)

    def test_activation_never_raises_above_floor(self):
        # 深层已把激活压到 0.004（低于地板）时，结构收紧不得反向抬高
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('short', 98.6, 0.004, 0.31)
        self.assertTrue(info['active'])
        self.assertEqual(activate, 0.004)
        self.assertAlmostEqual(trail, 0.155)

    def test_activation_floor_respects_config_min(self):
        bot = make_bot()
        bot.trailing_activation_min_pct = 0.006
        activate, _, info = bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
        self.assertTrue(info['active'])
        self.assertAlmostEqual(activate, 0.006)

    def test_zero_price_fails_open(self):
        bot = make_bot()
        activate, trail, info = bot._structure_tp_adjust_values('short', 0.0, 0.009, 0.31)
        self.assertFalse(info['active'])
        self.assertEqual(activate, 0.009)

    def test_transition_logs_once(self):
        bot = make_bot()
        out = io.StringIO()
        with redirect_stdout(out):
            bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
            self.assertIn('结构收紧激活', out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            bot._structure_tp_adjust_values('short', 98.6, 0.009, 0.31)
            self.assertNotIn('结构收紧激活', out.getvalue())
            self.assertNotIn('结构收紧解除', out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            bot._structure_tp_adjust_values('short', 100.5, 0.009, 0.31)
            self.assertIn('结构收紧解除', out.getvalue())


class TestStructureTpContext(unittest.TestCase):
    def _make_bot(self, sr):
        bot = make_bot(sr=sr)
        bot.state = martin.RuntimeState(symbol=bot.symbol)
        bot.state.position_side = 'short'
        bot.state.layer = 1
        bot.trailing_activation_layer_multipliers = [1.0]
        bot.trailing_drawdown_layer_multipliers = [1.0]
        bot.trailing_activation_max_pct = 0.01
        bot.trailing_drawdown_min_ratio = 0.10
        rows = []
        price = 99.0
        for i in range(60):
            rows.append({
                'timestamp': 1700000000000 + i * 60000,
                'open': price,
                'high': price * 1.001,
                'low': price * 0.999,
                'close': price,
                'volume': 10.0,
            })
        frame = pd.DataFrame(rows)
        frame['adx'] = 22.0
        frame['atr'] = 2.5  # 波动率~2.5% -> vol_mult=1.1，动态激活=0.55%，与地板0.5%可区分
        bot.fetch_ohlcv_df = mock.Mock(return_value=frame)
        bot.add_indicators = mock.Mock(return_value=frame)
        return bot

    def test_context_includes_structure_info(self):
        bot = self._make_bot(DEFAULT_SR)
        context = bot._build_risk_context(position_side='short', layer=1)
        self.assertIsNotNone(context)
        self.assertIn('structure_tp', context)
        info = context['structure_tp']
        self.assertTrue(info['active'])
        self.assertAlmostEqual(info['level'], 98.0)
        # ADX22 -> adx_mult=1.0, vol~2.5% -> vol_mult=1.1，动态激活0.55%，贴近支撑后压到地板0.5%
        self.assertAlmostEqual(context['activate_pct'], 0.005)
        # 0.31 * 0.5 = 0.155
        self.assertAlmostEqual(context['trail_ratio'], 0.155)

    def test_context_far_from_structure_unchanged(self):
        bot = self._make_bot(DEFAULT_SR)
        context = bot._build_risk_context(position_side='long', layer=1)
        info = context['structure_tp']
        self.assertFalse(info['active'])
        # 多头距阻力 103 较远，保持动态值 0.55%
        self.assertAlmostEqual(context['activate_pct'], 0.0055, places=6)


if __name__ == '__main__':
    unittest.main()
