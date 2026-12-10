"""2026-12-10 07:55 50409.9 多单被套复盘回归测试：
1. 刚收盘的5m逆向大实体K线换线瞬间延续拦截（防07:54拦截、07:55:04失忆接飞刀）；
2. 近3根5m连续逆向收线累计跌幅/涨幅达标且未收回前K开盘价时拦截；
3. 波段重置“健康破高/健康破低”必须校验当前与前一根K线方向顺势，禁止下跌回落反触发破高解锁。
"""

import importlib.util
import sys
import time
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
spec = importlib.util.spec_from_file_location("martin_bot_counter_wave_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


def make_bot(**attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.timeframe = "5m"
    bot.fast_ema_period = 20
    bot.slow_ema_period = 50
    bot.rsi_period = 14
    bot.atr_period = 14
    bot.adx_period = 14
    bot.v_reversal_gate_enabled = True
    bot.v_reversal_lookback_bars = 12
    bot.v_reversal_washout_rsi_short = 20.0
    bot.v_reversal_washout_rsi_long = 80.0
    bot.v_reversal_bounce_atr_multiplier = 0.80
    bot.live_candle_counter_atr_ratio = 0.45
    bot.waterfall_override_enabled = False
    bot.wave_reset_enabled = True
    bot.wave_reset_pullback_atr_multiplier = 0.75
    bot.wave_reset_retrace_atr_multiplier = 0.45
    bot.wave_reset_breakout_atr_multiplier = 0.30
    bot.wave_reset_min_pullback_sec = 180.0
    bot.ema_stretch_exhaustion_long_rsi = 68.0
    bot.ema_stretch_exhaustion_short_rsi = 32.0
    bot._persist_entry_gate_state = lambda: None
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


class ClosedCounterCandleCarryoverTests(unittest.TestCase):
    def _base_rows(self, count=22, price=50500.0, rsi=58.0, atr=156.0):
        return [
            {
                "open": price - 5.0,
                "high": price + 20.0,
                "low": price - 20.0,
                "close": price,
                "volume": 100.0,
                "rsi": rsi,
                "atr": atr,
            }
            for _ in range(count)
        ]

    def test_long_blocked_right_after_strong_bearish_5m_close(self):
        """复现 12-10 07:55:04：07:50 刚收 -94.4 大阴线，07:55 换线第4秒禁止追多。"""
        bot = make_bot()
        rows = self._base_rows()
        # 07:50 强阴线收盘：O=50524.6, C=50430.2 (-94.4 >= 0.45*156.3=70.3)
        rows.append({
            "open": 50524.6, "high": 50539.8, "low": 50404.7, "close": 50430.2,
            "volume": 300.0, "rsi": 60.1, "atr": 156.3,
        })
        # 07:55 新K线刚开盘：O=50430.1, C=50430.1
        rows.append({
            "open": 50430.1, "high": 50442.0, "low": 50425.0, "close": 50430.1,
            "volume": 50.0, "rsi": 55.1, "atr": 156.3,
        })
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check("long", {
            "market_state": "TREND_UP", "price": 50430.1, "atr": 156.3,
            "rsi": 55.1, "ema_fast": 50331.9,
        })
        self.assertTrue(res["blocked"])
        self.assertIn("刚收盘5mK线强力阴线砸盘", res["reason"])

        # 现价强势收回前阴实体一半以上 (>= 50430.2 + 47.2 = 50477.4) 时解除拦截
        res_reclaimed = bot._v_reversal_gate_check("long", {
            "market_state": "TREND_UP", "price": 50485.0, "atr": 156.3,
            "rsi": 60.0, "ema_fast": 50331.9,
        })
        self.assertFalse(res_reclaimed["blocked"])

    def test_short_blocked_right_after_strong_bullish_5m_close(self):
        """对称校验：刚收盘5m强阳反抽，换线瞬间禁止追空。"""
        bot = make_bot()
        rows = self._base_rows(price=46500.0, rsi=42.0, atr=160.0)
        rows.append({
            "open": 46400.0, "high": 46520.0, "low": 46390.0, "close": 46500.0,
            "volume": 300.0, "rsi": 48.0, "atr": 160.0,
        })
        rows.append({
            "open": 46500.0, "high": 46510.0, "low": 46490.0, "close": 46495.0,
            "volume": 50.0, "rsi": 47.0, "atr": 160.0,
        })
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check("short", {
            "market_state": "TREND_DOWN", "price": 46495.0, "atr": 160.0,
            "rsi": 47.0, "ema_fast": 46600.0,
        })
        self.assertTrue(res["blocked"])
        self.assertIn("刚收盘5mK线强力阳线反抽", res["reason"])

        # 跌回前阳半幅下方 (<= 46450) 后放行
        res_ok = bot._v_reversal_gate_check("short", {
            "market_state": "TREND_DOWN", "price": 46440.0, "atr": 160.0,
            "rsi": 43.0, "ema_fast": 46600.0,
        })
        self.assertFalse(res_ok["blocked"])

    def test_three_consecutive_counter_bars_block_even_if_single_bar_below_thresh(self):
        """单根实体未超0.45*ATR，但连收3根阴线累计回落达标且未收回前阴开盘 -> 拦截追多。"""
        bot = make_bot()
        rows = self._base_rows(price=50600.0, rsi=60.0, atr=150.0)
        # 每根 -45 (< 0.45*150=67.5)，但3根累计 -135 >= 1.5*67.5=101.25
        rows.append({"open": 50600.0, "high": 50610.0, "low": 50550.0, "close": 50555.0, "volume": 120.0, "rsi": 58.0, "atr": 150.0})
        rows.append({"open": 50555.0, "high": 50560.0, "low": 50505.0, "close": 50510.0, "volume": 120.0, "rsi": 55.0, "atr": 150.0})
        rows.append({"open": 50510.0, "high": 50515.0, "low": 50460.0, "close": 50465.0, "volume": 120.0, "rsi": 52.0, "atr": 150.0})
        rows.append({"open": 50465.0, "high": 50475.0, "low": 50460.0, "close": 50470.0, "volume": 60.0, "rsi": 52.5, "atr": 150.0})
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check("long", {
            "market_state": "TREND_UP", "price": 50470.0, "atr": 150.0,
            "rsi": 52.5, "ema_fast": 50350.0,
        })
        self.assertTrue(res["blocked"])
        self.assertIn("连续收阴回落", res["reason"])

        # 一旦重新站上第3根阴线开盘价 50510 -> 放行
        res_ok = bot._v_reversal_gate_check("long", {
            "market_state": "TREND_UP", "price": 50515.0, "atr": 150.0,
            "rsi": 56.0, "ema_fast": 50350.0,
        })
        self.assertFalse(res_ok["blocked"])


class WaveResetBreakoutMomentumTests(unittest.TestCase):
    def test_long_falling_candle_cannot_trigger_healthy_breakout_reset(self):
        """复现 12-10 07:52：高位连阴回落使乖离率缩小时，禁止误判为“健康破高”清除波段重置锁。"""
        bot = make_bot(v_reversal_gate_enabled=False)
        bot._last_cycle_side = "long"
        bot._last_cycle_exit_price = 50341.10
        bot._last_cycle_end_ts = time.time() - 1080.0

        # 07:52:16：现价 50493.4 虽高于 50341.1+45 且 RSI<68 且 dist_to_ema<=1.1*ATR，但正在收阴砸盘
        ctx_falling = {
            "market_state": "TREND_UP",
            "signal": "LONG",
            "price": 50493.4,
            "live_open": 50524.6,
            "prev_open": 50539.7,
            "prev_close": 50524.5,
            "ema_fast": 50335.0,
            "atr": 153.0,
            "rsi": 62.0,
        }
        res = bot._wave_reset_gate_check("long", ctx_falling)
        self.assertTrue(res["blocked"])
        self.assertEqual(bot._last_cycle_exit_price, 50341.10)

        # 07:55:04：换线瞬间价格等于新开盘，但前一根刚收大阴且现价低于前阴开盘 -> 依然禁止破高解锁
        ctx_after_red = dict(
            ctx_falling,
            price=50430.1,
            live_open=50430.1,
            prev_open=50524.6,
            prev_close=50430.2,
        )
        res2 = bot._wave_reset_gate_check("long", ctx_after_red)
        self.assertTrue(res2["blocked"])
        self.assertEqual(bot._last_cycle_exit_price, 50341.10)

        # 真正顺势收阳推进时正常放行并清除锚点
        ctx_rising = dict(
            ctx_falling,
            price=50485.0,
            live_open=50440.0,
            prev_open=50410.0,
            prev_close=50440.0,
        )
        res3 = bot._wave_reset_gate_check("long", ctx_rising)
        self.assertFalse(res3["blocked"])
        self.assertEqual(bot._last_cycle_exit_price, 0.0)

    def test_short_bouncing_candle_cannot_trigger_healthy_breakdown_reset(self):
        """对称校验：空单离场后反抽阳线不得误触发“健康破低”解锁。"""
        bot = make_bot(v_reversal_gate_enabled=False)
        bot._last_cycle_side = "short"
        bot._last_cycle_exit_price = 47000.0
        bot._last_cycle_end_ts = time.time() - 600.0

        ctx_bouncing = {
            "market_state": "TREND_DOWN",
            "signal": "SHORT",
            "price": 46900.0,
            "live_open": 46870.0,
            "prev_open": 46840.0,
            "prev_close": 46870.0,
            "ema_fast": 47020.0,
            "atr": 150.0,
            "rsi": 40.0,
        }
        res = bot._wave_reset_gate_check("short", ctx_bouncing)
        self.assertTrue(res["blocked"])
        self.assertEqual(bot._last_cycle_exit_price, 47000.0)

        # 顺势收阴破低时正常放行
        ctx_falling = dict(
            ctx_bouncing,
            price=46880.0,
            live_open=46910.0,
            prev_open=46950.0,
            prev_close=46910.0,
        )
        res_ok = bot._wave_reset_gate_check("short", ctx_falling)
        self.assertFalse(res_ok["blocked"])
        self.assertEqual(bot._last_cycle_exit_price, 0.0)


if __name__ == "__main__":
    unittest.main()
