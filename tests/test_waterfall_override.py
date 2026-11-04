"""瀑布流放行单元测试：区分持续瀑布与插针。

场景：
- 持续瀑布（收盘逐级走低 + 最新阴线收最低区）→ RSI极端/EMA拉伸闸门放行
- 插针形态（最新收盘K线长下影收中上部）→ 照常拦截
- 收盘未逐级走低（有反弹K线）→ 拦截
- 放行关闭 / K线不可用 → 保守拦截（fail-closed）
- 多单对称（瀑布拉升 + 插针顶）
"""

import importlib.util
import sys
import types
import unittest
from pathlib import Path

import pandas as pd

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
spec = importlib.util.spec_from_file_location("martin_bot_waterfall_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT', 'rsi': 10.7}
TREND_UP_LONG = {'market_state': 'TREND_UP', 'signal': 'LONG', 'rsi': 88.0}


def rows_from(candles):
    """candles: list of (open, high, low, close)，最后一根视为未收盘K线。"""
    return pd.DataFrame([
        {'timestamp': 1_700_000_000_000 + i * 3_600_000, 'open': o, 'high': h,
         'low': lo, 'close': c, 'volume': 10.0}
        for i, (o, h, lo, c) in enumerate(candles)
    ])


# 2026-10-30 早间实况改编：瀑布（阴线收盘贴最低）
WATERFALL_SHORT = rows_from([
    (79100.0, 79150.0, 78700.0, 79004.0),
    (79010.0, 79251.0, 78601.0, 78987.0),
    (78982.0, 79000.0, 77870.0, 77970.0),   # pos 0.09 阴线
    (77970.0, 78260.0, 76783.0, 76982.0),   # 未收盘，不参与
])

# 插针：最新收盘K线长下影收在中上部
PIN_SHORT = rows_from([
    (79100.0, 79150.0, 78700.0, 79004.0),
    (79010.0, 79251.0, 78601.0, 78987.0),
    (78982.0, 79000.0, 77000.0, 78750.0),   # pos 0.875 长下影修复
    (78750.0, 78800.0, 78000.0, 78400.0),   # 未收盘
])

# 中途有反弹K线：窗口内收盘未逐级走低（反弹在最近3根收盘之内）
BOUNCE_SHORT = rows_from([
    (79100.0, 79150.0, 78700.0, 79004.0),
    (79004.0, 79080.0, 78700.0, 78810.0),   # 阴跌
    (78810.0, 79786.0, 78554.0, 79004.0),   # 反弹阳线收盘更高（在窗口内）
    (78982.0, 79000.0, 77870.0, 77970.0),   # pos 0.09 阴线
    (77970.0, 78260.0, 76783.0, 76982.0),   # 未收盘
])

# 多单瀑布（拉升）：收盘逐级走高 + 最新阳线收最高区
WATERFALL_LONG = rows_from([
    (100.0, 104.0, 99.5, 103.0),
    (103.0, 106.5, 102.5, 106.0),
    (106.0, 110.0, 105.8, 109.6),           # pos 0.95 阳线
    (109.6, 112.0, 108.0, 111.5),           # 未收盘
])


def make_waterfall_bot(df=None, **attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.sr_timeframe = '1h'
    bot.waterfall_override_enabled = True
    bot.waterfall_confirm_bars = 3
    bot.waterfall_close_pos_threshold = 0.30
    bot.rsi_extreme_entry_filter_enabled = True
    bot.rsi_extreme_oversold_block = 35.0
    bot.rsi_extreme_overbought_block = 65.0
    bot.ema_stretch_gate_enabled = True
    bot.ema_stretch_atr_multiplier = 1.5
    bot.fast_ema_period = 20
    bot._waterfall_override_cache = None
    if df is not None:
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100, _df=df: _df
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


class WaterfallDetectorTests(unittest.TestCase):
    def test_waterfall_short_confirmed(self):
        bot = make_waterfall_bot(WATERFALL_SHORT)
        res = bot._waterfall_override_check('short')
        self.assertTrue(res['confirmed'])
        self.assertAlmostEqual(res['close_pos'], 0.0885, places=3)

    def test_pin_not_confirmed(self):
        bot = make_waterfall_bot(PIN_SHORT)
        res = bot._waterfall_override_check('short')
        self.assertFalse(res['confirmed'])
        self.assertIn('插针', res['reason'])

    def test_bounce_closes_not_confirmed(self):
        bot = make_waterfall_bot(BOUNCE_SHORT)
        res = bot._waterfall_override_check('short')
        self.assertFalse(res['confirmed'])
        self.assertIn('未逐级走低', res['reason'])

    def test_no_data_fail_closed(self):
        bot = make_waterfall_bot(None)
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: None
        res = bot._waterfall_override_check('short')
        self.assertFalse(res['confirmed'])

    def test_disabled_not_confirmed(self):
        bot = make_waterfall_bot(WATERFALL_SHORT, waterfall_override_enabled=False)
        res = bot._waterfall_override_check('short')
        self.assertFalse(res['confirmed'])

    def test_waterfall_long_confirmed(self):
        bot = make_waterfall_bot(WATERFALL_LONG)
        res = bot._waterfall_override_check('long')
        self.assertTrue(res['confirmed'])


class RsiGateWaterfallOverrideTests(unittest.TestCase):
    def test_waterfall_allows_oversold_short(self):
        bot = make_waterfall_bot(WATERFALL_SHORT)
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT))
        self.assertFalse(res['blocked'])
        self.assertIn('瀑布流放行', res['reason'])

    def test_pin_still_blocks_oversold_short(self):
        bot = make_waterfall_bot(PIN_SHORT)
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT))
        self.assertTrue(res['blocked'])
        self.assertIn('超卖', res['reason'])

    def test_bounce_still_blocks_oversold_short(self):
        bot = make_waterfall_bot(BOUNCE_SHORT)
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT))
        self.assertTrue(res['blocked'])

    def test_waterfall_allows_overbought_long(self):
        bot = make_waterfall_bot(WATERFALL_LONG)
        res = bot._rsi_extreme_gate_check('long', dict(TREND_UP_LONG))
        self.assertFalse(res['blocked'])
        self.assertIn('瀑布流放行', res['reason'])

    def test_override_off_still_blocks(self):
        bot = make_waterfall_bot(WATERFALL_SHORT, waterfall_override_enabled=False)
        res = bot._rsi_extreme_gate_check('short', dict(TREND_DOWN_SHORT))
        self.assertTrue(res['blocked'])


class StretchGateWaterfallOverrideTests(unittest.TestCase):
    def make_ctx(self, price, ema, atr):
        return {'market_state': 'TREND_DOWN', 'signal': 'SHORT',
                'price': price, 'ema_fast': ema, 'atr': atr, 'rsi': 10.0}

    def test_waterfall_allows_stretched_short(self):
        bot = make_waterfall_bot(WATERFALL_SHORT)
        # 偏离 1400 > 1.5*900=1350，正常会拦
        ctx = self.make_ctx(price=77000.0, ema=78400.0, atr=900.0)
        res = bot._ema_stretch_gate_check('short', ctx)
        self.assertFalse(res['blocked'])
        self.assertIn('瀑布流放行', res['reason'])

    def test_pin_still_blocks_stretched_short(self):
        bot = make_waterfall_bot(PIN_SHORT)
        ctx = self.make_ctx(price=77000.0, ema=78400.0, atr=900.0)
        res = bot._ema_stretch_gate_check('short', ctx)
        self.assertTrue(res['blocked'])
        self.assertIn('拉伸过大', res['reason'])

    def test_normal_stretch_unaffected(self):
        bot = make_waterfall_bot(WATERFALL_SHORT)
        ctx = self.make_ctx(price=78000.0, ema=78400.0, atr=900.0)  # 偏离400<1350
        res = bot._ema_stretch_gate_check('short', ctx)
        self.assertFalse(res['blocked'])


if __name__ == '__main__':
    unittest.main()
