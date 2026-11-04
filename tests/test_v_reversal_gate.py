"""V反转闸单元测试：洗盘后V型反弹禁止趋势追空（顶部对称）。

场景：
- 洗盘(RSI<=20) + 从窗口低点反弹>=0.5xATR → 拦截趋势空
- 反弹幅度不足 → 放行（V反弹未确立）
- 无洗盘（RSI未到极端）→ 放行
- 价格跌回低点附近（反弹夭折）→ 放行
- 顶部对称：狂热(RSI>=80) + 从高点回落 → 拦截趋势多
- 闸门关闭 / 无数据 / 非趋势状态 → fail-open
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
spec = importlib.util.spec_from_file_location("martin_bot_v_reversal_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


def build_df(steps, start=80000.0, wick=80.0, live_close=None):
    """steps: 每根已收盘K线的收盘变化列表；live_close: 未收盘K线现价。"""
    rows = []
    prev = start
    ts = 1_700_000_000_000
    for step in steps:
        c = prev + step
        rows.append({'timestamp': ts, 'open': prev, 'high': max(prev, c) + wick,
                     'low': min(prev, c) - wick, 'close': c, 'volume': 10.0})
        prev = c
        ts += 300_000
    if live_close is not None:
        rows.append({'timestamp': ts, 'open': prev, 'high': max(prev, live_close) + wick,
                     'low': min(prev, live_close) - wick, 'close': live_close, 'volume': 10.0})
    return pd.DataFrame(rows)


# 瀑布洗盘36根(-120/根)后反弹3根(+150/根)，RSI窗口内低至~0
DUMP_THEN_BOUNCE = build_df([-120.0] * 36 + [150.0] * 3, live_close=76950.0)
# 温和阴跌（夹阳线，无洗盘级超卖：RSI~33）
MILD_DIP = build_df([-20.0, +10.0] * 20, live_close=79750.0)
# 狂热拉升40根后回落3根（夹杂小回调让RSI可计算）
PUMP_THEN_DROP = build_df([60.0] * 20 + [-15.0] + [60.0] * 19 + [-130.0] * 3, live_close=80200.0)

TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}
TREND_UP_LONG = {'market_state': 'TREND_UP', 'signal': 'LONG'}
RANGE_MR_SHORT = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'SHORT'}


def make_vr_bot(df=None, **attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.timeframe = '5m'
    bot.fast_ema_period = 20
    bot.slow_ema_period = 50
    bot.rsi_period = 14
    bot.atr_period = 14
    bot.adx_period = 14
    bot.v_reversal_gate_enabled = True
    bot.v_reversal_lookback_bars = 48
    bot.v_reversal_washout_rsi_short = 20.0
    bot.v_reversal_washout_rsi_long = 80.0
    bot.v_reversal_bounce_atr_multiplier = 0.5
    if df is not None:
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100, _df=df: _df
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


def ctx(price, atr=400.0, base=TREND_DOWN_SHORT):
    return dict(base, price=price, atr=atr, rsi=25.0, ema_fast=78000.0, ema_slow=78700.0)


class VReversalShortTests(unittest.TestCase):
    def test_v_bounce_blocks_short(self):
        bot = make_vr_bot(DUMP_THEN_BOUNCE)
        low = float(DUMP_THEN_BOUNCE['low'].iloc[:-1].min())  # 已收盘窗口最低
        res = bot._v_reversal_gate_check('short', ctx(price=low + 300.0))  # 300 >= 0.5*400
        self.assertTrue(res['blocked'])
        self.assertIn('V反弹', res['reason'])
        self.assertLessEqual(res['washout_rsi'], 20.0)

    def test_small_bounce_not_blocked(self):
        bot = make_vr_bot(DUMP_THEN_BOUNCE)
        low = float(DUMP_THEN_BOUNCE['low'].iloc[:-1].min())
        res = bot._v_reversal_gate_check('short', ctx(price=low + 100.0))  # 100 < 200
        self.assertFalse(res['blocked'])
        self.assertIn('未确立', res['reason'])

    def test_bounce_failed_back_at_lows(self):
        bot = make_vr_bot(DUMP_THEN_BOUNCE)
        low = float(DUMP_THEN_BOUNCE['low'].iloc[:-1].min())
        res = bot._v_reversal_gate_check('short', ctx(price=low + 50.0))
        self.assertFalse(res['blocked'])

    def test_no_washout_not_blocked(self):
        bot = make_vr_bot(MILD_DIP)
        res = bot._v_reversal_gate_check('short', ctx(price=79750.0))
        self.assertFalse(res['blocked'])
        self.assertIn('无洗盘', res['reason'])

    def test_disabled_fail_open(self):
        bot = make_vr_bot(DUMP_THEN_BOUNCE, v_reversal_gate_enabled=False)
        res = bot._v_reversal_gate_check('short', ctx(price=77000.0))
        self.assertFalse(res['blocked'])

    def test_no_data_fail_open(self):
        bot = make_vr_bot()
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: None
        res = bot._v_reversal_gate_check('short', ctx(price=77000.0))
        self.assertFalse(res['blocked'])

    def test_range_mr_not_affected(self):
        bot = make_vr_bot(DUMP_THEN_BOUNCE)
        res = bot._v_reversal_gate_check('short', ctx(price=77000.0, base=RANGE_MR_SHORT))
        self.assertFalse(res['blocked'])


class VReversalLongTests(unittest.TestCase):
    def test_v_top_blocks_long(self):
        bot = make_vr_bot(PUMP_THEN_DROP)
        high = float(PUMP_THEN_DROP['high'].iloc[:-1].max())  # 已收盘窗口最高
        res = bot._v_reversal_gate_check('long', ctx(price=high - 300.0, atr=400.0,
                                                    base=TREND_UP_LONG))
        self.assertTrue(res['blocked'])
        self.assertIn('V反转', res['reason'])

    def test_small_drop_not_blocked(self):
        bot = make_vr_bot(PUMP_THEN_DROP)
        high = float(PUMP_THEN_DROP['high'].iloc[:-1].max())
        res = bot._v_reversal_gate_check('long', ctx(price=high - 100.0, atr=400.0,
                                                    base=TREND_UP_LONG))
        self.assertFalse(res['blocked'])


if __name__ == '__main__':
    unittest.main()
