"""SR 入场闸门（支撑/阻力破位确认）单元测试。

场景：
- 趋势空贴支撑 -> 拦截，等 1h 收盘破位
- 收盘破位确认 -> 放行
- 盘中插针跌破但收盘收回 -> 继续拦截
- 趋势多贴阻力对称
- 均值回归 / 闸门关闭 / 无数据 -> 不拦截（fail-open）
- simulate 模式只读，不改 watch 状态
"""

import importlib.util
import sys
import types
import unittest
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
spec = importlib.util.spec_from_file_location("martin_bot_sr_gate_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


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


def make_gate_bot(
    side_config=None,
    sr=None,
    closed_closes=None,
    live_close=None,
):
    """closed_closes 是已收盘K线（从旧到新），live_close 是当前未收盘K线。"""
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.sr_timeframe = '1h'
    bot.sr_entry_gate_enabled = True
    bot.sr_gate_zone_atr_multiplier = 0.5
    bot.sr_gate_breakout_buffer_atr_multiplier = 0.25
    bot.sr_gate_breakout_confirm_bars = 1
    bot._sr_gate_watch = None
    if side_config:
        for k, v in side_config.items():
            setattr(bot, k, v)

    default_sr = {
        'current_price': 98.6,
        'atr': 2.0,          # zone = 1.0, buffer = 0.5
        'support': [98.0, 95.0],
        'resistance': [103.0, 106.0],
    }
    if sr is not None:
        default_sr.update(sr)
    bot.find_support_resistance = lambda **kwargs: dict(default_sr)

    df = make_ohlcv_df(list(closed_closes or [98.4, 98.2]) + [live_close or 98.6])
    bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: df.copy()
    return bot


TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}
TREND_UP_LONG = {'market_state': 'TREND_UP', 'signal': 'LONG'}
RANGE_MR_SHORT = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'SHORT'}


class SRGateCoreTests(unittest.TestCase):
    def test_short_near_support_blocked_and_watch_set(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2], live_close=98.6)  # 收盘 98.2 > 破位线 97.5
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, None)
        # sr=None 走 fail-open，先用 find_support_resistance 结果验证主路径
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, bot.find_support_resistance()
        )
        self.assertTrue(res['blocked'])
        self.assertTrue(res['active'])
        self.assertAlmostEqual(res['level'], 98.0)
        self.assertAlmostEqual(res['breakout_price'], 97.5)
        self.assertEqual(bot._sr_gate_watch['level'], 98.0)
        self.assertIn('支撑', res['reason'])

    def test_short_confirmed_breakout_released(self):
        bot = make_gate_bot(closed_closes=[98.4, 97.2], live_close=97.4)  # 最后收盘 97.2 < 97.5
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, bot.find_support_resistance()
        )
        self.assertFalse(res['blocked'])
        self.assertIsNone(bot._sr_gate_watch)
        self.assertIn('放行', res['reason'])

    def test_watch_then_confirmed_release_flow(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2], live_close=98.6)
        sr = bot.find_support_resistance()
        first = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertTrue(first['blocked'])

        # 盘中插针：价格跌破支撑但收盘价仍在破位线上方
        wick_sr = dict(sr)
        wick_sr['current_price'] = 97.2
        second = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, wick_sr)
        self.assertTrue(second['blocked'])
        self.assertIn('破位确认', second['reason'])

        # 新一根 1h 收盘跌破 97.5 -> 放行
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: make_ohlcv_df(
            [98.4, 97.0, 97.2]
        )
        third = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, wick_sr)
        self.assertFalse(third['blocked'])
        self.assertIsNone(bot._sr_gate_watch)

    def test_wick_below_level_but_close_recovers_still_blocked(self):
        # 收盘收回支撑上方（插针保护核心场景）
        bot = make_gate_bot(closed_closes=[98.4, 98.6], live_close=97.8)
        sr = dict(bot.find_support_resistance())
        sr['current_price'] = 97.8  # 盘中已低于支撑 98.0
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertTrue(res['blocked'])

    def test_long_near_resistance_blocked_symmetric(self):
        bot = make_gate_bot(
            sr={'current_price': 102.4},  # 距阻力 103.0 仅 0.6 < zone 1.0
            closed_closes=[102.2, 102.5],  # 收盘 < 破位线 103.5
            live_close=102.4,
        )
        res = bot._sr_entry_gate_check('long', TREND_UP_LONG, bot.find_support_resistance())
        self.assertTrue(res['blocked'])
        self.assertAlmostEqual(res['level'], 103.0)
        self.assertAlmostEqual(res['breakout_price'], 103.5)
        self.assertEqual(bot._sr_gate_watch['side'], 'long')
        self.assertIn('阻力', res['reason'])

    def test_long_confirmed_breakout_released(self):
        bot = make_gate_bot(
            sr={'current_price': 102.4},
            closed_closes=[102.2, 103.9],  # 收盘 103.9 > 103.5
            live_close=102.4,
        )
        res = bot._sr_entry_gate_check('long', TREND_UP_LONG, bot.find_support_resistance())
        self.assertFalse(res['blocked'])
        self.assertIsNone(bot._sr_gate_watch)

    def test_mean_reversion_not_gated(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        res = bot._sr_entry_gate_check(
            'short', RANGE_MR_SHORT, bot.find_support_resistance()
        )
        self.assertFalse(res['blocked'])
        self.assertIn('不受闸门限制', res['reason'])

    def test_gate_disabled_not_blocked(self):
        bot = make_gate_bot(side_config={'sr_entry_gate_enabled': False})
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, bot.find_support_resistance()
        )
        self.assertFalse(res['blocked'])

    def test_price_far_from_level_not_blocked(self):
        bot = make_gate_bot(
            sr={'current_price': 101.2},  # 距支撑 98.0 = 3.2 > zone 1.0
            closed_closes=[98.4, 98.2],
        )
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertFalse(res['blocked'])
        self.assertIn('超 zone', res['reason'])

    def test_no_levels_fail_open(self):
        bot = make_gate_bot(sr={'support': [], 'resistance': []})
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertFalse(res['blocked'])

    def test_sr_none_fail_open(self):
        bot = make_gate_bot()
        bot.find_support_resistance = lambda **kwargs: None
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, None)
        self.assertFalse(res['blocked'])

    def test_atr_zero_fail_open(self):
        bot = make_gate_bot(sr={'atr': 0.0})
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertFalse(res['blocked'])

    def test_confirm_candles_unavailable_blocks_conservatively(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: None
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, bot.find_support_resistance()
        )
        self.assertTrue(res['blocked'])
        self.assertIn('保守拦截', res['reason'])

    def test_confirm_bars_two_requires_both_closed_below(self):
        bot = make_gate_bot(side_config={'sr_gate_breakout_confirm_bars': 2})
        # 最后一根收盘 97.0 < 97.5，但倒数第二根 98.1 > 97.5 -> 不确认
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: make_ohlcv_df(
            [99.0, 98.1, 97.0, 97.2]
        )
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertTrue(res['blocked'])

        # 两根都收在 97.5 下方 -> 放行
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: make_ohlcv_df(
            [99.0, 97.2, 97.0, 97.2]
        )
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, bot.find_support_resistance())
        self.assertFalse(res['blocked'])

    def test_price_back_above_zone_clears_watch(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        sr = bot.find_support_resistance()
        self.assertTrue(bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)['blocked'])
        # 价格反弹远离支撑 98.0 + zone 1.0 = 99.0 以上
        away_sr = dict(sr)
        away_sr['current_price'] = 99.5
        res = bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, away_sr)
        self.assertFalse(res['blocked'])
        self.assertIsNone(bot._sr_gate_watch)

    def test_side_change_invalidates_watch(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        sr = bot.find_support_resistance()
        self.assertTrue(bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)['blocked'])
        # 方向切到 long：旧 watch 失效，按阻力逻辑重新评估（102.4 贴阻力）
        long_sr = dict(sr)
        long_sr['current_price'] = 102.4
        res = bot._sr_entry_gate_check('long', TREND_UP_LONG, long_sr)
        self.assertTrue(res['blocked'])
        self.assertEqual(bot._sr_gate_watch['side'], 'long')
        self.assertAlmostEqual(bot._sr_gate_watch['level'], 103.0)

    def test_simulate_does_not_mutate_watch(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        sr = bot.find_support_resistance()
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, sr, simulate=True
        )
        self.assertTrue(res['blocked'])
        self.assertIsNone(bot._sr_gate_watch)  # simulate 不落 watch

        # 真实调用落 watch，随后 simulate 的放行也不清 watch
        bot._sr_entry_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertIsNotNone(bot._sr_gate_watch)
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: make_ohlcv_df([98.4, 97.0, 97.2])
        res = bot._sr_entry_gate_check(
            'short', TREND_DOWN_SHORT, sr, simulate=True
        )
        self.assertFalse(res['blocked'])
        self.assertIsNotNone(bot._sr_gate_watch)  # simulate 未清除


class PlaceFirstOrderGateTests(unittest.TestCase):
    def _make_place_bot(self):
        bot = make_gate_bot(closed_closes=[98.4, 98.2])
        bot.state = martin.RuntimeState(symbol=bot.symbol)
        bot.state_lock = __import__('threading').RLock()
        bot.action_lock = __import__('threading').RLock()
        bot._exit_in_progress = __import__('threading').Event()
        bot.min_balance = 2.0
        bot.get_balance_snapshot = lambda: {'equity': 500.0}
        bot.fetch_open_orders = lambda: []
        bot._has_pending_entry_order = lambda order_side: False
        bot.first_order_ratio = 0.02
        bot.leverage = 3
        bot._calculate_order_margin = lambda desired, snap, tag: 10.0
        bot.get_trend_context = lambda: dict(TREND_DOWN_SHORT, price=98.6, adx=40.0, atr=2.0)
        return bot

    def test_place_first_order_blocked_by_gate(self):
        bot = self._make_place_bot()
        submitted = []
        bot._submit_entry_order = lambda *a, **k: submitted.append((a, k)) or {'id': 'x'}
        ok = bot.place_first_order('short', 98.6)
        self.assertFalse(ok)
        self.assertEqual(submitted, [])

    def test_place_first_order_passes_after_breakout(self):
        bot = self._make_place_bot()
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: make_ohlcv_df([98.4, 97.0, 97.2])
        submitted = []
        bot._submit_entry_order = lambda *a, **k: submitted.append((a, k)) or {
            'id': 'x', 'amount': 0.01,
        }
        bot._build_first_entry_plan = lambda *a, **k: {
            'entry_type': 'limit', 'entry_price': 98.6, 'source': 'test',
        }
        bot._price_to_precision = lambda p: p
        bot._normalize_amount = lambda amt: amt
        bot.get_active_position = lambda: None
        bot._save_runtime_state = lambda: None
        bot._write_live_snapshot = lambda **k: None
        ok = bot.place_first_order('short', 98.6)
        self.assertTrue(ok)
        self.assertEqual(len(submitted), 1)


if __name__ == '__main__':
    unittest.main()
