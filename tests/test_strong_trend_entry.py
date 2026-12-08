"""强趋势首仓闸单元测试：ADX带(34~42) + RSI动能确认 + ADX不回落才允许激进追趋势。

覆盖 `_first_entry_should_use_aggressive_trend_plan` 与 `_build_first_entry_plan` 的强趋势分支：
- 关闭 / 无上下文 / 信号不匹配 / ADX<下限 → 不激进
- ADX在带内 + RSI确认 + ADX抬升 → 激进（market 或 marketable_limit）
- ADX>上限（趋势末端不追尾）→ 不激进
- 空单RSI过高 / 多单RSI过低（动能不符）→ 不激进
- ADX正在回落 → 不激进
- RSI缺失(rsi<=0) / adx_series不足2根 → 对应守卫跳过
- max_adx<=0 → 关闭上限
"""

import importlib.util
import sys
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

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
spec = importlib.util.spec_from_file_location("martin_bot_strong_trend_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


def make_bot(**attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.strong_trend_entry_enabled = True
    bot.strong_trend_entry_adx = 34.0
    bot.strong_trend_max_adx = 42.0
    bot.strong_trend_entry_mode = 'marketable_limit'
    bot.strong_trend_limit_offset_pct = 0.0003
    bot.strong_trend_short_max_rsi = 42.0
    bot.strong_trend_long_min_rsi = 58.0
    bot.level_offset_pct = 0.0025
    bot.strong_trend_pullback_atr_ratio = 0.15
    bot.strong_trend_max_pullback_pct = 0.0015
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


def ctx(signal='SHORT', adx=38.0, rsi=35.0, atr=400.0, adx_series=None, price=78000.0):
    if adx_series is None:
        adx_series = [36.0, 38.0]  # 默认抬升
    return {
        'market_state': 'TREND_DOWN' if signal == 'SHORT' else 'TREND_UP',
        'signal': signal,
        'price': price,
        'rsi': rsi,
        'adx': adx,
        'atr': atr,
        'adx_series': adx_series,
    }


class AggressivePlanGateTests(unittest.TestCase):
    def test_in_band_rising_adx_allows(self):
        bot = make_bot()
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('short', ctx()))

    def test_disabled_blocks(self):
        bot = make_bot(strong_trend_entry_enabled=False)
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', ctx()))

    def test_no_context_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', None))

    def test_signal_mismatch_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('long', ctx(signal='SHORT')))

    def test_adx_below_floor_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(adx=33.9)))

    def test_adx_above_cap_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(adx=42.1)))

    def test_max_adx_zero_disables_cap(self):
        bot = make_bot(strong_trend_max_adx=0.0)
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(adx=61.0)))

    def test_short_high_rsi_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(rsi=45.0)))
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(rsi=42.0)))

    def test_long_low_rsi_blocks(self):
        bot = make_bot()
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('long', ctx(signal='LONG', rsi=55.0)))
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('long', ctx(signal='LONG', rsi=58.0)))

    def test_rsi_thresholds_configurable(self):
        bot = make_bot(strong_trend_short_max_rsi=35.0)
        self.assertFalse(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(rsi=40.0)))

    def test_falling_adx_blocks(self):
        bot = make_bot()
        self.assertFalse(
            bot._first_entry_should_use_aggressive_trend_plan('short', ctx(adx_series=[40.0, 38.0]))
        )

    def test_missing_rsi_skips_guard(self):
        bot = make_bot()
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(rsi=0.0)))

    def test_short_adx_series_skips_guard(self):
        bot = make_bot()
        self.assertTrue(bot._first_entry_should_use_aggressive_trend_plan('short', ctx(adx_series=[38.0])))


class BuildPlanTests(unittest.TestCase):
    def test_marketable_limit_offset_direction(self):
        bot = make_bot()
        plan = bot._build_first_entry_plan('short', 78000.0, None, ctx())
        self.assertEqual(plan['entry_type'], 'limit')
        self.assertEqual(plan['source'], 'strong_trend_marketable_limit')
        self.assertAlmostEqual(plan['entry_price'], 78000.0 * (1 - 0.0003), places=6)
        self.assertEqual(plan['order_side'], 'sell')

        plan = bot._build_first_entry_plan('long', 78000.0, None, ctx(signal='LONG', rsi=65.0))
        self.assertEqual(plan['order_side'], 'buy')
        self.assertAlmostEqual(plan['entry_price'], 78000.0 * (1 + 0.0003), places=6)

    def test_market_mode(self):
        bot = make_bot(strong_trend_entry_mode='market')
        plan = bot._build_first_entry_plan('short', 78000.0, None, ctx())
        self.assertEqual(plan['entry_type'], 'market')
        self.assertEqual(plan['source'], 'strong_trend_market')
        self.assertEqual(plan['entry_price'], 78000.0)

    def test_out_of_band_falls_back_to_structure(self):
        bot = make_bot()
        plan = bot._build_first_entry_plan('short', 78000.0, None, ctx(adx=61.0))
        self.assertNotIn('strong_trend', plan['source'])


if __name__ == '__main__':
    unittest.main()
