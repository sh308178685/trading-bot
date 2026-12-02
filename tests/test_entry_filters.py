import shutil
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




class Round11AntiTrapTests(unittest.TestCase):
    """2026-11-14 晚间 67245 多单复盘回归测试。"""

    def test_wave_reset_blocks_immediate_reentry_inside_ema_band(self):
        bot = make_filter_bot(
            wave_reset_enabled=True,
            fast_ema_period=20,
            wave_reset_pullback_atr_multiplier=0.75,
            wave_reset_min_pullback_sec=180.0,
            wave_reset_retrace_atr_multiplier=0.45,
            v_reversal_gate_enabled=False,
        )
        bot._last_cycle_side = 'long'
        bot._last_cycle_exit_price = 67285.2
        bot._last_cycle_end_ts = time.time() - 2.0  # 刚平仓 2 秒
        ctx = {
            'market_state': 'TREND_UP',
            'signal': 'LONG',
            'price': 67271.9,
            'ema_fast': 67233.26,
            'atr': 90.0,
            'rsi': 55.0,
        }
        res = bot._wave_reset_gate_check('long', ctx)
        self.assertTrue(res['blocked'])
        self.assertEqual(bot._last_cycle_exit_price, 67285.2)

        # 3分钟后且真正回踩到 EMA20 或回撤 >= 0.45*ATR 时放行
        bot._last_cycle_end_ts = time.time() - 240.0
        ctx_retrace = dict(ctx, price=67233.0)
        res_ok = bot._wave_reset_gate_check('long', ctx_retrace)
        self.assertFalse(res_ok['blocked'])
        self.assertEqual(bot._last_cycle_exit_price, 0.0)

    def test_htf_trend_gate_blocks_5m_long_under_1h_bear_trend(self):
        bot = make_filter_bot(
            htf_trend_gate_enabled=True,
            htf_trend_gate_atr_buffer=0.15,
            fast_ema_period=20,
            slow_ema_period=50,
        )
        # 构造 1h 持续下跌行情（EMA20 < EMA50，且当前价低于 1h EMA20）
        closes = [70000.0 - i * 45.0 for i in range(70)]
        df_1h = make_ohlcv_df(closes)
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: df_1h.copy()
        ctx = {'market_state': 'TREND_UP', 'signal': 'LONG', 'price': closes[-1]}
        res = bot._htf_trend_gate_check('long', ctx)
        self.assertTrue(res['blocked'])
        self.assertIn('空头压制', res['reason'])

    def test_phase2_counter_trend_lowers_activation_threshold(self):
        bot = make_filter_bot(
            fee_rate=0.0005,
            leverage=3,
            trailing_activation_min_pct=0.0045,
            protective_stop_min_profit_pct=0.005,
            trailing_activation_max_pct=0.0075,
            trailing_drawdown_min_ratio=0.10,
            trailing_activation_layer_multipliers=[1.0, 0.9, 0.8, 0.7],
            trailing_drawdown_layer_multipliers=[1.0, 0.92, 0.84, 0.76],
            phase2_trailing_activation_min_pct=0.0032,
        )
        act, trail = bot._dynamic_tp_values(
            adx=53.7,
            volatility_pct=0.0042,
            layer=3,
            counter_trend=True,
            phase='PHASE2',
        )
        self.assertAlmostEqual(act, 0.0032)
        self.assertLessEqual(trail, 0.16)


class Round12HtfStructureFallbackTests(unittest.TestCase):
    """2026-11-15 多周期结构自动升维（5m -> 1h -> 4h -> 1d -> 3d）回归测试。"""

    def test_structure_timeframes_cascade_up_to_3d(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            sr_fallback_timeframes=['4h', '1d', '3d'],
        )
        self.assertEqual(bot._structure_timeframes_for_layer(1), ['1h', '4h', '1d', '3d'])
        self.assertEqual(bot._structure_timeframes_for_layer(2), ['5m', '1h', '4h', '1d', '3d'])
        self.assertEqual(bot._structure_timeframes_for_layer(5), ['1h', '4h', '1d', '3d'])

    def test_select_structure_cascades_to_3d_when_small_tfs_lack_deep_support(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            sr_fallback_timeframes=['4h', '1d', '3d'],
            level_offset_pct=0.0004,
            structure_refresh_threshold=0.008,
        )
        bot.state = types.SimpleNamespace(symbol='BTC/USDT:USDT', last_fill_price=0.0, last_fill_price_source='', last_fill_order_id='', unresolved_fill_order_id='', position_side='long')
        bot.state.last_fill_price = 63634.9
        bot.state.last_fill_price_source = 'trade_history'
        bot.state.last_fill_order_id = 'ord-l4'
        bot.state.unresolved_fill_order_id = ''
        bot._phase_config = lambda phase=None: {'layer_min_gap_pct': 0.02}

        sr_map = {
            '5m': {'timeframe': '5m', 'support': [62600.0], 'resistance': [], 'atr': 120.0},
            '1h': {'timeframe': '1h', 'support': [62671.0], 'resistance': [], 'atr': 420.0},
            '4h': {'timeframe': '4h', 'support': [], 'resistance': [], 'atr': 950.0},
            '1d': {'timeframe': '1d', 'support': [62507.6], 'resistance': [], 'atr': 2100.0},
            '3d': {'timeframe': '3d', 'support': [62507.6, 62235.2, 59902.0, 59100.1], 'resistance': [], 'atr': 3800.0},
        }
        bot.find_support_resistance = lambda timeframe=None, **kw: sr_map.get(str(timeframe))

        price, sr = bot._select_structure_entry_price(
            'long',
            layer_num=5,
            current_price=62900.0,
            avg_price=65415.12,
            phase='PHASE2',
        )
        self.assertIsNotNone(price)
        self.assertEqual(sr['timeframe'], '3d')
        self.assertAlmostEqual(price, 59902.0 * 1.0004, places=2)

    def test_stabilize_does_not_keep_old_midair_atr_order_over_htf_structure(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            structure_refresh_threshold=0.008,
            leverage=3,
        )
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._normalize_amount = lambda a: round(float(a), 4)
        plan = {
            'side': 'long',
            'order_side': 'buy',
            'amount': 0.0014,
            'entry_price': 59925.9,
            'execute_price': 59925.9,
            'trigger_price': 0.0,
            'avg_price': 65415.12,
            'source': 'STRUCTURE',
            'sr': {'timeframe': '3d', 'support': [59902.0]},
        }
        bot.state = types.SimpleNamespace(symbol='BTC/USDT:USDT', last_fill_price=0.0, last_fill_price_source='', last_fill_order_id='', unresolved_fill_order_id='', position_side='long')
        bot.state.position_side = 'long'
        existing_orders = [{'side': 'buy', 'price': 61407.6, 'amount': 0.0014, 'type': 'limit'}]
        res = bot._stabilize_plan_with_existing_entry(plan, existing_orders, current_price=62900.0)
        self.assertEqual(res['execute_price'], 59925.9)
        self.assertFalse(res.get('sticky_existing_price', False))


class Round13VolumeAndDerivativesFlowTests(unittest.TestCase):
    """2026-11-15 1w周线保底 + RVOL量能门 + Gate衍生品(Taker LSR/OI/资金费率/盘口)流向门回归测试。"""

    def test_structure_timeframes_include_1w_ultimate_fallback(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            sr_fallback_timeframes=['4h', '1d', '3d', '1w'],
        )
        self.assertEqual(bot._structure_timeframes_for_layer(2), ['5m', '1h', '4h', '1d', '3d', '1w'])
        self.assertEqual(bot._structure_timeframes_for_layer(5), ['1h', '4h', '1d', '3d', '1w'])

    def test_volume_flow_gate_blocks_low_rvol_and_weak_directional_volume(self):
        bot = make_filter_bot(
            volume_flow_gate_enabled=True,
            volume_gate_min_rvol=0.65,
            volume_gate_directional_min_ratio=0.80,
        )
        # 1) RVOL < 0.65 缩量假突破直接拦截
        ctx_low_rvol = {
            'market_state': 'TREND_UP',
            'signal': 'LONG',
            'rvol': 0.52,
            'up_vol_sum': 500.0,
            'down_vol_sum': 400.0,
        }
        res1 = bot._volume_flow_gate_check('long', ctx_low_rvol)
        self.assertTrue(res1['blocked'])
        self.assertIn('RVOL=0.52', res1['reason'])

        # 2) RVOL 虽过 0.65 但 < 1.05，且阳线量远小于阴线量（缩量反抽诱多）拦截
        ctx_weak_up = {
            'market_state': 'TREND_UP',
            'signal': 'LONG',
            'rvol': 0.82,
            'up_vol_sum': 300.0,
            'down_vol_sum': 600.0,
        }
        res2 = bot._volume_flow_gate_check('long', ctx_weak_up)
        self.assertTrue(res2['blocked'])
        self.assertIn('缩量反抽诱多', res2['reason'])

        # 3) 放量真突破放行
        ctx_strong = {
            'market_state': 'TREND_UP',
            'signal': 'LONG',
            'rvol': 1.35,
            'up_vol_sum': 900.0,
            'down_vol_sum': 400.0,
        }
        res3 = bot._volume_flow_gate_check('long', ctx_strong)
        self.assertFalse(res3['blocked'])

    def test_derivatives_flow_gate_blocks_short_covering_and_adverse_taker_flow(self):
        bot = make_filter_bot(
            derivatives_flow_gate_enabled=True,
            derivatives_long_min_taker_lsr=0.72,
            derivatives_short_max_taker_lsr=1.38,
            derivatives_oi_drop_block_pct=0.0035,
            funding_rate_extreme_block=0.0004,
            orderbook_gate_enabled=True,
            orderbook_long_min_bid_ask_ratio=0.38,
            orderbook_short_max_bid_ask_ratio=2.60,
        )
        ctx_long = {'market_state': 'TREND_UP', 'signal': 'LONG'}

        # 1) 主动卖盘碾压 (taker_lsr = 0.60 < 0.72) -> 拦截做多
        bot._fetch_derivatives_snapshot = lambda: {
            'taker_lsr': 0.60,
            'oi_change_pct': 0.001,
            'funding_rate': 0.0001,
            'bid_ask_ratio': 1.1,
        }
        r1 = bot._derivatives_flow_gate_check('long', ctx_long)
        self.assertTrue(r1['blocked'])
        self.assertIn('Taker LSR=0.60', r1['reason'])

        # 2) 空头平仓减仓反抽 (OI 下降 -0.45% <= -0.35% 且 LSR=0.88 < 0.95) -> 拦截做多
        bot._fetch_derivatives_snapshot = lambda: {
            'taker_lsr': 0.88,
            'oi_change_pct': -0.0045,
            'funding_rate': 0.0001,
            'bid_ask_ratio': 1.1,
        }
        r2 = bot._derivatives_flow_gate_check('long', ctx_long)
        self.assertTrue(r2['blocked'])
        self.assertIn('空头平仓减仓反抽', r2['reason'])

        # 3) 增仓放量真突破 -> 放行
        bot._fetch_derivatives_snapshot = lambda: {
            'taker_lsr': 1.25,
            'oi_change_pct': 0.004,
            'funding_rate': 0.0001,
            'bid_ask_ratio': 1.2,
        }
        r3 = bot._derivatives_flow_gate_check('long', ctx_long)
        self.assertFalse(r3['blocked'])




class Round14DeepLayerLockAndShallowEscapeTests(unittest.TestCase):
    """2026-11-15 第3层禁降级/禁下移 + PHASE2合理跨度选点 + 第2/3层变盘0.30%逃生测试。"""

    def test_layer3_locks_out_closer_move_while_allowing_stranded_far_recalibration(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            structure_refresh_threshold=0.008,
            structure_max_layer_gap_pct=0.032,
            deep_layer_lock_closer_move=True,
            leverage=3,
        )
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._normalize_amount = lambda a: round(float(a), 4)
        bot.state = types.SimpleNamespace(
            symbol='BTC/USDT:USDT',
            last_fill_price=64818.9,
            last_fill_price_source='trade_history',
            last_fill_order_id='ord-l2',
            unresolved_fill_order_id='',
            position_side='short',
            pending_layer=3,
        )
        # 1) 第3层原挂单 66374.4 (距 64818.9 约 2.40% <= 3.2%)，不允许被拉近到 65253.9
        plan_l3 = {
            'layer_num': 3,
            'phase': 'PHASE1',
            'side': 'short',
            'order_side': 'sell',
            'amount': 0.0008,
            'entry_price': 65253.9,
            'execute_price': 65253.9,
            'trigger_price': 0.0,
            'avg_price': 64619.61,
            'source': 'STRUCTURE',
            'sr': {'timeframe': '1h', 'resistance': [65280.0]},
        }
        existing_l3 = [{'side': 'sell', 'price': 66374.4, 'amount': 0.0008, 'type': 'limit'}]
        res_l3 = bot._stabilize_plan_with_existing_entry(plan_l3, existing_l3, current_price=65166.0)
        self.assertEqual(res_l3['execute_price'], 66374.4)
        self.assertTrue(res_l3.get('sticky_existing_price', False))

        # 2) 第4层原挂单 68734.7 (距 65253.9 达 5.33% > 3.2%)，允许校准回合理 1h 阻力位 67113.9
        bot.state.last_fill_price = 65253.9
        bot.state.pending_layer = 4
        plan_l4 = {
            'layer_num': 4,
            'phase': 'PHASE2',
            'side': 'short',
            'order_side': 'sell',
            'amount': 0.001,
            'entry_price': 67113.9,
            'execute_price': 67113.9,
            'trigger_price': 0.0,
            'avg_price': 64861.24,
            'source': 'STRUCTURE',
            'sr': {'timeframe': '1h', 'resistance': [67140.8]},
        }
        existing_l4 = [{'side': 'sell', 'price': 68734.7, 'amount': 0.001, 'type': 'limit'}]
        res_l4 = bot._stabilize_plan_with_existing_entry(plan_l4, existing_l4, current_price=65390.0)
        self.assertEqual(res_l4['execute_price'], 67113.9)
        self.assertFalse(res_l4.get('sticky_existing_price', False))

    def test_phase2_layer4_selects_in_band_1h_resistance_without_overjumping(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            sr_fallback_timeframes=['4h', '1d', '3d', '1w'],
            level_offset_pct=0.0004,
            structure_refresh_threshold=0.008,
            structure_max_layer_gap_pct=0.032,
            phase_switch_layer=4,
        )
        bot.state = types.SimpleNamespace(
            symbol='BTC/USDT:USDT',
            last_fill_price=65253.9,
            last_fill_price_source='trade_history',
            last_fill_order_id='ord-l3',
            unresolved_fill_order_id='',
            position_side='short',
        )
        bot._phase_config = lambda phase=None: {'layer_min_gap_pct': 0.018}
        sr_1h = {
            'timeframe': '1h',
            'support': [64254.6],
            'resistance': [65560.1, 66164.0, 67140.8, 68762.18],
            'atr': 450.0,
        }
        bot.find_support_resistance = lambda timeframe=None, **kw: sr_1h
        price, sr = bot._select_structure_entry_price(
            'short',
            layer_num=4,
            current_price=65390.5,
            avg_price=64861.24,
            phase='PHASE2',
        )
        self.assertIsNotNone(price)
        self.assertAlmostEqual(price, 67140.8 * (1 - 0.0004), places=2)

    def test_shallow_layer2_counter_trend_lowers_activation_to_30bps(self):
        bot = make_filter_bot(
            fee_rate=0.0005,
            leverage=3,
            trailing_activation_min_pct=0.0045,
            protective_stop_min_profit_pct=0.005,
            trailing_activation_max_pct=0.0075,
            trailing_drawdown_min_ratio=0.10,
            trailing_activation_layer_multipliers=[1.0, 0.9, 0.8, 0.7],
            trailing_drawdown_layer_multipliers=[1.0, 0.92, 0.84, 0.76],
            phase2_trailing_activation_min_pct=0.0032,
            shallow_counter_trailing_activation_pct=0.0032,
        )
        act, trail = bot._dynamic_tp_values(
            adx=42.0,
            volatility_pct=0.0038,
            layer=2,
            counter_trend=True,
            phase='PHASE1',
        )
        self.assertAlmostEqual(act, 0.0032)
        self.assertLessEqual(trail, 0.16)




class Round15PositionPeakAtrTests(unittest.TestCase):
    """2026-11-17 修复开仓前历史K线老高低点污染 ATR 追踪止盈线回归测试。"""

    def test_build_risk_context_clamps_recent_high_to_position_peak_for_long(self):
        bot = make_filter_bot(
            leverage=3,
            atr_period=14,
            fast_ema_period=20,
            slow_ema_period=50,
            rsi_period=14,
            adx_period=14,
            trailing_activation_min_pct=0.0045,
            protective_stop_min_profit_pct=0.005,
            trailing_activation_max_pct=0.0075,
            trailing_drawdown_min_ratio=0.10,
            trailing_activation_layer_multipliers=[1.0, 0.9, 0.8],
            trailing_drawdown_layer_multipliers=[1.0, 0.92, 0.84],
            phase2_trailing_activation_min_pct=0.0032,
            shallow_counter_trailing_activation_pct=0.0032,
            structure_tp_enabled=False,
        )
        bot.state = types.SimpleNamespace(
            position_side='long',
            layer=2,
            phase='PHASE1',
            entry_price=64633.11,
            best_profit_pct=0.0034,
            trailing_peak_profit_pct=0.0034,
            last_fill_time='',
        )
        # 构造过去30根K线包含开仓前历史高点 65662.30，当前反弹价 64706.00
        rows = []
        for i in range(80):
            base_p = 64500.0 + i * 2.5
            high_v = 65662.30 if i == 60 else base_p + 80.0
            close_v = 64706.0 if i == 79 else base_p + 20.0
            rows.append({
                'open': base_p,
                'high': high_v,
                'low': base_p - 80.0,
                'close': close_v,
                'volume': 100.0 + i,
            })
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda limit=80, **kw: df.copy()
        ctx = bot._build_risk_context(position_side='long', layer=2)
        self.assertIsNotNone(ctx)
        # 极值高点应被钳制在持仓周期实际最高价 (~64706.36) 而非历史老高点 65662.30
        self.assertLess(ctx['recent_high'], 64800.0)
        self.assertLess(ctx['trail_price'], ctx['current_price'])




class Round16SmartLoggingAndEventLedgerTests(unittest.TestCase):
    """2026-11-17 结构位日志去重、轮询心跳降频与 martin-events.jsonl 事件账本测试。"""

    def test_classify_and_record_event_writes_compact_jsonl_and_dedupes_gates(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmpdir:
            ev_file = Path(tmpdir) / 'events.jsonl'
            gate_state = {}
            r1 = martin.classify_and_record_event(
                "📋 首仓: BUY 0.0006 @ 65000.0 (保证金 13.77 USDT, 来源 test)",
                events_file=ev_file,
                gate_dedupe_state=gate_state,
            )
            self.assertIsNotNone(r1)
            self.assertEqual(r1['type'], 'first_order')

            g1 = martin.classify_and_record_event(
                "⏸ 量能确认拦截首仓: 当前相对量能 RVOL=0.58 < 0.65（成交量萎缩），拒绝缩量假突破追空",
                events_file=ev_file,
                gate_dedupe_state=gate_state,
            )
            g2 = martin.classify_and_record_event(
                "⏸ 量能确认拦截首仓: 当前相对量能 RVOL=0.55 < 0.65（成交量萎缩），拒绝缩量假突破追空",
                events_file=ev_file,
                gate_dedupe_state=gate_state,
            )
            self.assertIsNotNone(g1)
            self.assertIsNone(g2)

            lines = ev_file.read_text(encoding='utf-8').strip().splitlines()
            self.assertEqual(len(lines), 2)

    def test_tee_stream_throttles_duplicate_idle_polling_while_passing_events(self):
        import io
        primary = io.StringIO()
        log_buf = io.StringIO()
        tee = martin.TeeStream(primary, log_buf, heartbeat_sec=300.0)
        for _ in range(5):
            tee.write("--- [状态: IDLE] ---\n")
            tee.write("📊 价格=64800.00 EMA20=64700.00\n")
            tee.write("等待信号...\n")
        tee.write("📋 首仓: SELL 0.0006 @ 64850.0\n")
        output_lines = [l for l in log_buf.getvalue().splitlines() if l.strip()]
        self.assertEqual(len(output_lines), 4)
        self.assertIn("📋 首仓:", output_lines[-1])




class Round17ProfileSwitchAndUltraStaleEscapeTests(unittest.TestCase):
    """2026-11-17 策略档位一键切换 (9层保守 vs 方案A 5x/5层) 与 60m 横盘撤退测试。"""

    def test_switch_profile_updates_config_between_9layer_and_plan_a(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_p = Path(tmpdir) / 'config.json'
            shutil.copy2(ROOT / 'config' / 'config.json', cfg_p)
            bot = make_filter_bot()
            bot.config_path = cfg_p

            k1 = bot.switch_profile('9layer')
            self.assertEqual(k1, 'conservative_3x_9layer')
            c1 = json.loads(cfg_p.read_text(encoding='utf-8'))
            self.assertEqual(c1['leverage'], 3)
            self.assertEqual(c1['max_layers'], 9)
            self.assertAlmostEqual(c1['first_order_ratio'], 0.025)
            self.assertAlmostEqual(c1['max_loss_pct'], 0.50)

            k2 = bot.switch_profile('plan_a')
            self.assertEqual(k2, 'plan_a_5x_5layer')
            c2 = json.loads(cfg_p.read_text(encoding='utf-8'))
            self.assertEqual(c2['leverage'], 5)
            self.assertEqual(c2['max_layers'], 5)
            self.assertAlmostEqual(c2['first_order_ratio'], 0.05)
            self.assertAlmostEqual(c2['max_loss_pct'], 0.10)

    def test_layer1_ultra_stale_sideways_allows_near_breakeven_exit(self):
        from datetime import datetime, timedelta
        bot = make_filter_bot(
            layer1_stale_escape_enabled=True,
            layer1_stale_escape_minutes=45.0,
            layer1_stale_breakeven_pct=0.0026,
            layer1_ultra_stale_escape_minutes=60.0,
            layer1_ultra_stale_min_profit_pct=-0.0005,
        )
        past_70m = (datetime.now() - timedelta(minutes=70)).isoformat(timespec='seconds')
        bot.state = types.SimpleNamespace(
            layer=1,
            activated=False,
            last_fill_time=past_70m,
            position_side='short',
        )
        pos = {'side': 'short', 'contracts': 0.0006}
        ctx = {'adx': 16.4, 'rsi': 53.0, 'counter_trend': False}
        self.assertTrue(bot._check_layer1_stale_escape(pos, -0.0002, ctx))




class Round18SwingTpAndMakerFirstEntryTests(unittest.TestCase):
    """2026-11-18 方案A波段止盈保底锁(0.90% ROE)与强趋势首仓贴盘口 Maker 挂单测试。"""

    def test_strong_trend_passive_limit_places_maker_order_on_correct_side(self):
        bot = make_filter_bot(
            strong_trend_entry_enabled=True,
            strong_trend_entry_adx=34.0,
            strong_trend_max_adx=50.0,
            strong_trend_short_max_rsi=42.0,
            strong_trend_long_min_rsi=58.0,
            strong_trend_entry_mode='passive_limit',
            level_offset_pct=0.0004,
        )
        ctx_long = {'market_state': 'TREND_UP', 'signal': 'LONG', 'adx': 38.0, 'rsi': 62.0, 'atr': 150.0}
        plan_l = bot._build_first_entry_plan('long', 65000.0, {'support': [64500.0], 'resistance': [65500.0]}, ctx_long)
        self.assertEqual(plan_l['source'], 'strong_trend_passive_maker')
        self.assertLess(plan_l['entry_price'], 65000.0)
        self.assertGreater(plan_l['entry_price'], 64980.0)

        ctx_short = {'market_state': 'TREND_DOWN', 'signal': 'SHORT', 'adx': 38.0, 'rsi': 38.0, 'atr': 150.0}
        plan_s = bot._build_first_entry_plan('short', 65000.0, {'support': [64500.0], 'resistance': [65500.0]}, ctx_short)
        self.assertEqual(plan_s['source'], 'strong_trend_passive_maker')
        self.assertGreater(plan_s['entry_price'], 65000.0)
        self.assertLess(plan_s['entry_price'], 65020.0)

    def test_layer1_profit_lock_floor_prevents_exit_below_90bps(self):
        bot = make_filter_bot(
            leverage=5,
            fee_rate=0.0005,
            max_loss_pct=0.15,
            trailing_activation_min_pct=0.0135,
            trailing_activation_max_pct=0.022,
            protective_stop_min_profit_pct=0.012,
            trailing_profit_lock_floor_pct=0.009,
            trailing_min_abs_drawdown_pct=0.0022,
            wick_prearm_enabled=False,
        )
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='long',
            layer=1,
            phase='PHASE1',
            activated=True,
            best_profit_pct=0.0140,
            trailing_peak_profit_pct=0.0140,
            active_trailing_drawdown_ratio=0.35,
            entry_price=64000.0,
        )
        import threading
        bot.state_lock = threading.RLock()
        bot._save_runtime_state = lambda *a, **kw: None
        bot._live_price_from_ws = lambda *a, **kw: 64112.0
        # 峰值 1.40% ROE，虽然 35% 回撤比例算出来允许回撤 0.49% (到 0.91%)，若掉到 0.88% ROE (< 0.90% 保底锁) 必须立即触发平仓
        bot._position_profit_pct = lambda *a, **kw: 0.0088
        bot._refresh_realtime_risk_context = lambda *a, **kw: {
            'layer': 1,
            'adx': 35.0,
            'volatility_pct': 0.0025,
            'activate_pct': 0.0135,
            'trail_ratio': 0.35,
            'current_price': 64112.0,
            'trail_price': 63500.0,
            'trail_desc': 'test',
        }
        bot._arm_protective_stop = lambda *a, **kw: False
        bot._live_price_from_ws = lambda *a, **kw: 0.0
        bot._clear_wick_prearm = lambda *a, **kw: None
        self.assertTrue(bot.check_trailing_tp({'side': 'long', 'contracts': 0.0021, 'markPrice': 64112.0}))




class Round19CrossTfSpacingAndLogDedupeTests(unittest.TestCase):
    """2026-11-18 第十九轮：跨周期(5m->1h)间距ATR基准统一与TeeStream双粘性行独立节流测试。"""

    def test_tee_stream_separates_sticky_amount_and_sticky_price_dedupe(self):
        import io
        primary = io.StringIO()
        log_buf = io.StringIO()
        tee = martin.TeeStream(primary, log_buf, heartbeat_sec=300.0)
        line_amt = "🧷 第2层加仓数量保持不动: 沿用现有挂单数量 0.0024，新候选数量 0.0024 偏差未超过 1.00%\n"
        line_prc = "🧷 第2层加仓挂单保持不动: 沿用现有挂单价 65153.60，新候选价 65153.60 未明显更优\n"
        line_dep = "--- 部署 [long] 首仓 ---\n"

        # 第一次轮询：均放行
        tee.write(line_amt + line_prc + line_dep)
        first_out = log_buf.getvalue()
        self.assertEqual(first_out.count("数量保持不动"), 1)
        self.assertEqual(first_out.count("挂单保持不动"), 1)
        self.assertEqual(first_out.count("--- 部署 [long] 首仓 ---"), 1)

        # 第二次、第三次轮询（300s内）：互相不覆盖签名，均应被抑制
        tee.write(line_amt + line_prc + line_dep)
        tee.write(line_amt + line_prc + line_dep)
        second_out = log_buf.getvalue()
        self.assertEqual(second_out.count("数量保持不动"), 1)
        self.assertEqual(second_out.count("挂单保持不动"), 1)
        self.assertEqual(second_out.count("--- 部署 [long] 首仓 ---"), 1)

    def test_add_order_plan_uses_base_timeframe_atr_when_sr_falls_back_to_1h(self):
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            leverage=5,
            min_balance=2.0,
            phase1_layer_min_gap_pct=0.006,
            phase1_layer_min_gap_atr_multiplier=1.2,
        )
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=1,
            phase='PHASE1',
            entry_price=64336.1,
            last_fill_price=64336.1,
            last_fill_price_source='trade_history',
            last_fill_order_id='ord-1',
            initial_balance=551.8,
        )
        import threading
        bot._exit_in_progress = threading.Event()
        bot.price_precision = 0.1
        bot.amount_precision = 0.0001
        bot._has_verified_last_fill_price = lambda: True
        bot._ensure_verified_last_fill_price = lambda *a, **kw: True
        bot._position_matches_verified_fill_anchor = lambda *a, **kw: True
        bot._current_phase = lambda *a, **kw: 'PHASE1'
        bot._phase_config = lambda phase=None: {
            'phase': 'PHASE1',
            'max_layers': 3,
            'first_order_ratio': 0.05,
            'layer_multipliers': [1, 1.15, 1.35],
            'layer_index_offset': 0,
            'layer_min_gap_pct': 0.006,
            'layer_min_gap_atr_multiplier': 1.2,
            'layer_trigger_base_pct': 0.006,
            'layer_trigger_atr_multiplier': 1.2,
        }
        # 模拟 5m 没找到候选、回退到 1h 结构（1h ATR=530），但主周期 5m ATR=110
        bot._select_structure_entry_price = lambda *a, **kw: (
            65153.6,
            {'timeframe': '1h', 'atr': 530.0, 'resistance': [65153.6], 'support': [64085.1]},
        )
        bot._extract_latest_atr = lambda **kw: (110.0, 64476.5)
        bot.get_balance_snapshot = lambda: {'equity': 551.8, 'safe_tradable_margin': 520.0}
        bot._calculate_order_margin = lambda desired, snap, label: desired
        bot._normalize_amount = lambda amt: round(amt, 4)
        bot._price_to_precision = lambda p: round(p, 1)

        plan = bot._build_add_order_plan(
            2,
            64476.5,
            position={'side': 'short', 'entryPrice': 64336.1, 'contracts': 0.0021},
        )
        self.assertIsNotNone(plan)
        # spacing_ratio 应按 5m ATR (110 * 1.2 / 64476.5 = 0.205%) 与 base_pct (0.60%) 取 max = 0.006，而不是 1h ATR (530*1.2/64476.5 = 0.986%)
        self.assertAlmostEqual(plan['spacing_ratio'], 0.006, places=4)
        # 因此原本在 5m 挂出的 64779.3 (+0.689%) 依然合法，不会被误判间距不足而撤单
        existing_plan = dict(plan, entry_price=64779.3, execute_price=64779.3, sticky_existing_price=True)
        self.assertTrue(bot._is_add_order_plan_spacing_valid(existing_plan))




class Round21LiveVReversalAndStopBoundaryTests(unittest.TestCase):
    """2026-11-21 第二十一轮：当前未收盘K线盘中插针V反拦截 + 补仓单禁止挂在硬止损线外测试。"""

    def test_v_reversal_blocks_intrabar_flash_crash_bounce_on_live_candle(self):
        import pandas as pd
        bot = make_filter_bot(
            timeframe='5m',
            v_reversal_gate_enabled=True,
            v_reversal_lookback_bars=24,
            v_reversal_washout_rsi_short=20.0,
            v_reversal_bounce_atr_multiplier=0.80,
            waterfall_override_enabled=False,
        )
        # 前29根收盘K线温和下跌（RSI=30），最后1根未收盘K线盘中插针砸至55344(RSI=19.1)后反弹至55830
        rows = []
        price = 57000.0
        for i in range(29):
            price -= 40.0
            rows.append({
                'open': price + 20.0,
                'high': price + 30.0,
                'low': price - 20.0,
                'close': price,
                'volume': 100.0,
                'rsi': 32.0,
                'atr': 250.0,
            })
        # 最后一根未收盘K线：插针底55344，现价已反弹+486点到55830
        rows.append({
            'open': 55800.0,
            'high': 55860.0,
            'low': 55344.0,
            'close': 55830.0,
            'volume': 500.0,
            'rsi': 24.0,
            'atr': 250.0,
        })
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check('short', {
            'market_state': 'TREND_DOWN',
            'price': 55830.0,
            'atr': 250.0,
            'rsi': 24.0,
            'ema_fast': 56060.0,
        })
        self.assertTrue(res['blocked'], f"Expected intrabar V-bounce to be blocked, got: {res}")
        self.assertAlmostEqual(res['extreme_price'], 55344.0)

    def test_structure_entry_rejects_far_fallback_beyond_hard_stop_loss(self):
        bot = make_filter_bot(
            leverage=5,
            max_loss_pct=0.10,
            level_offset_pct=0.0004,
            phase1_layer_min_gap_pct=0.006,
            structure_max_layer_gap_pct=0.020,
            sr_timeframe='1h',
            timeframe='5m',
        )
        # 第2层后均价 56146，末次成交 56405，5x 下 -10% 硬止损价约 57269；1h 阻力只有 59378（远超硬止损）
        bot._structure_timeframes_for_layer = lambda layer_num: ['1h']
        bot.find_support_resistance = lambda timeframe='1h': {
            'timeframe': timeframe,
            'resistance': [59378.8],
            'support': [55477.3],
            'atr': 500.0,
        }
        bot.state = martin.RuntimeState(last_fill_price=56405.5, phase='PHASE1')
        bot._phase_config = lambda phase=None: {'layer_min_gap_pct': 0.006}
        price, sr = bot._select_structure_entry_price(
            side='short',
            layer_num=3,
            current_price=56438.8,
            avg_price=56146.12,
        )
        # 必须拒绝 59355 远端结构位，返回 None 让外层回退到 ATR 合理间距补仓
        self.assertIsNone(price)




class Round22CounterCandleAndHtfRsiHardLockTests(unittest.TestCase):
    """2026-11-22 第二十二轮：实盘5m强反抽K线禁逆势追单 + 1h大周期极端RSI禁追地板/天花板测试。"""

    def test_v_reversal_blocks_short_against_strong_live_bullish_candle(self):
        import pandas as pd
        bot = make_filter_bot(
            timeframe='5m',
            v_reversal_gate_enabled=True,
            v_reversal_lookback_bars=24,
            v_reversal_washout_rsi_short=20.0,
            v_reversal_bounce_atr_multiplier=0.80,
            live_candle_counter_atr_ratio=0.45,
            waterfall_override_enabled=False,
        )
        rows = []
        p = 58000.0
        for _ in range(29):
            p -= 20.0
            rows.append({'open': p + 10.0, 'high': p + 15.0, 'low': p - 15.0, 'close': p, 'volume': 100.0, 'rsi': 38.0, 'atr': 200.0})
        # 当前未收盘5mK线开盘55650，现价拉到55830（+180 >= 0.45*200=90）
        rows.append({'open': 55650.0, 'high': 55840.0, 'low': 55600.0, 'close': 55830.0, 'volume': 300.0, 'rsi': 35.0, 'atr': 200.0})
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check('short', {
            'market_state': 'TREND_DOWN',
            'price': 55830.0,
            'atr': 200.0,
            'rsi': 35.0,
            'ema_fast': 56000.0,
        })
        self.assertTrue(res['blocked'])
        self.assertIn('强力阳线反抽', res['reason'])

    def test_htf_trend_gate_blocks_long_when_1h_rsi_extreme_overbought(self):
        import pandas as pd
        bot = make_filter_bot(
            htf_trend_gate_enabled=True,
            sr_timeframe='1h',
            fast_ema_period=20,
            slow_ema_period=50,
            atr_period=14,
            htf_rsi_extreme_oversold_block=26.0,
            htf_rsi_extreme_overbought_block=74.0,
        )
        # 连续65根1h单边拉升K线 -> 1h RSI > 85
        rows = []
        p = 55000.0
        for _ in range(65):
            o = p
            p += 120.0
            rows.append({'open': o, 'high': p + 30.0, 'low': o - 10.0, 'close': p, 'volume': 500.0})
        df_htf = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df_htf

        res = bot._htf_trend_gate_check('long', {
            'market_state': 'TREND_UP',
            'price': p,
        })
        self.assertTrue(res['blocked'])
        self.assertIn('极端超买', res['reason'])




class Round23StructureDynamicTpAnd3x7ProfileTests(unittest.TestCase):
    """2026-11-24 第二十三轮：方案A(3x 7层) + 行情结构动态止盈（真空期放宽/贴墙提前激活/RSI狂热锁利）测试。"""

    def test_open_space_boosts_trail_ratio_and_rsi_climax_tightens_it(self):
        bot = make_filter_bot(
            leverage=3,
            fee_rate=0.0005,
            trailing_activation_min_pct=0.008,
            protective_stop_min_profit_pct=0.0054,
            structure_tp_enabled=True,
            structure_tp_zone_atr_multiplier=0.35,
            structure_tp_drawdown_multiplier=0.72,
            structure_tp_trail_ratio_floor=0.05,
            structure_tp_early_activation_pct=0.0055,
            structure_tp_open_space_atr_multiplier=0.80,
            structure_tp_open_space_drawdown_boost=1.25,
            rsi_tp_tighten_overbought=78.0,
            rsi_tp_tighten_oversold=22.0,
        )
        bot.state = martin.RuntimeState(layer=1)
        bot._structure_tp_last_active = False
        # 1h ATR=500，阻力远在 62000（距现价 61200 有 800 > 0.8*500=400）
        bot._structure_tp_sr = lambda: {'atr': 500.0, 'resistance': [62000.0], 'support': [60000.0]}

        # 场景1：前方真空 + 正常 RSI=62 -> 放宽回撤容忍 (0.25 * 1.25 = 0.3125)
        act1, trail1, info1 = bot._structure_tp_adjust_values(
            'long', 61200.0, 0.010, 0.25, layer=1, counter_trend=False, rsi=62.0
        )
        self.assertAlmostEqual(act1, 0.010)
        self.assertAlmostEqual(trail1, 0.3125, places=4)
        self.assertTrue(info1.get('open_space_boosted'))

        # 场景2：同样真空，但 5m RSI=82 狂热插针见顶 -> 主动收紧回撤锁利 (0.25 * 0.72 = 0.18)
        act2, trail2, info2 = bot._structure_tp_adjust_values(
            'long', 61200.0, 0.010, 0.25, layer=1, counter_trend=False, rsi=82.0
        )
        self.assertAlmostEqual(trail2, 0.18, places=4)
        self.assertTrue(info2.get('rsi_climax_tightened'))

        # 场景3：逼近前方阻力墙 62000（距离 120 <= 0.35*500=175）-> 提前下探激活阈值至 0.55%
        act3, trail3, info3 = bot._structure_tp_adjust_values(
            'long', 61880.0, 0.010, 0.25, layer=1, counter_trend=False, rsi=66.0
        )
        self.assertTrue(info3.get('active'))
        self.assertAlmostEqual(act3, 0.0055, places=4)
        self.assertAlmostEqual(trail3, 0.18, places=4)




class Round24PreTpBreakevenAndDynamicSizingTests(unittest.TestCase):
    """2026-11-24 第二十四轮：提前保本护城河 + 目标解套均价动态反推补仓量测试。"""

    def test_pre_tp_breakeven_arms_exchange_stop_before_trailing_activation(self):
        bot = make_filter_bot(
            leverage=3,
            protective_stop_enabled=True,
            protective_stop_min_profit_pct=0.0054,
            protective_stop_profit_lock_ratio=0.62,
            pre_tp_breakeven_enabled=True,
            pre_tp_breakeven_trigger_pct=0.0055,
            pre_tp_breakeven_lock_pct=0.0024,
        )
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='long',
            layer=1,
            activated=False,
            best_profit_pct=0.0058,
            entry_price=60000.0,
        )
        armed_calls = []
        bot._arm_protective_stop = lambda pos, **kw: (armed_calls.append(kw) or True)

        # 未激活移动止盈前，浮盈达 0.58% >= 0.55% -> 应触发提前保本挂单，锁 +0.24% ROE
        ok = bot._maybe_arm_pre_tp_breakeven({'side': 'long', 'entryPrice': 60000.0, 'contracts': 0.0011}, 0.0058, source="WS")
        self.assertTrue(ok)
        self.assertEqual(len(armed_calls), 1)
        self.assertAlmostEqual(armed_calls[0]['override_lock_profit_pct'], 0.0024, places=4)

        # 验证 _protective_stop_target 正确按 +0.24% ROE 计算多单保护价: 60000 * (1 + 0.0024/3) = 60048.0
        bot.price_precision = 0.1
        bot._price_to_precision = lambda p: round(p, 1)
        target = bot._protective_stop_target(
            {'side': 'long', 'entryPrice': 60000.0, 'contracts': 0.0011, 'leverage': 3},
            current_profit_pct=0.0058,
            best_profit_pct=0.0058,
            override_lock_profit_pct=0.0024,
        )
        self.assertIsNotNone(target)
        self.assertAlmostEqual(target['trigger_price'], 60048.0, places=1)

    def test_dynamic_target_avg_sizing_scales_with_distance_within_guardrails(self):
        import threading
        bot = make_filter_bot(
            timeframe='5m',
            sr_timeframe='1h',
            leverage=3,
            min_balance=2.0,
            price_precision=0.1,
            amount_precision=0.0001,
            dynamic_target_avg_sizing_enabled=True,
            dynamic_target_rebound_base=0.44,
            dynamic_target_rebound_min=0.36,
            dynamic_sizing_min_scale=0.85,
            dynamic_sizing_max_scale=1.50,
            phase1_layer_min_gap_pct=0.006,
            phase1_layer_min_gap_atr_multiplier=1.2,
        )
        bot._exit_in_progress = threading.Event()
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='long',
            layer=1,
            phase='PHASE1',
            entry_price=60000.0,
            last_fill_price=60000.0,
            last_fill_price_source='trade_history',
            last_fill_order_id='ord-1',
            initial_balance=550.0,
        )
        bot._has_verified_last_fill_price = lambda: True
        bot._guard_verified_anchor_for_position = lambda *a, **kw: True
        bot._current_phase = lambda *a, **kw: 'PHASE1'
        bot._phase_config = lambda phase=None: {
            'phase': 'PHASE1',
            'max_layers': 3,
            'first_order_ratio': 0.04,
            'layer_multipliers': [1, 1.15, 1.35],
            'layer_index_offset': 0,
            'layer_min_gap_pct': 0.006,
            'layer_min_gap_atr_multiplier': 1.2,
            'layer_trigger_base_pct': 0.006,
            'layer_trigger_atr_multiplier': 1.2,
        }
        # 第2层挂在 58800（跌2.0%），目标反弹比 k=0.41 -> 需要 Q_add = 0.0011 * (0.59/0.41) = 0.001583 BTC -> margin ~31.0 U
        # 基准保证金 = 550 * 0.04 * 1.15 = 25.3 U -> 动态结果 31.0 U 在 [21.5, 37.95] 护栏内，明显大于静态基准 25.3 U
        bot._select_structure_entry_price = lambda *a, **kw: (58800.0, {'timeframe': '5m', 'atr': 150.0, 'support': [58800.0], 'resistance': []})
        bot._extract_latest_atr = lambda **kw: (150.0, 59500.0)
        bot.get_balance_snapshot = lambda: {'equity': 550.0, 'safe_tradable_margin': 500.0}
        captured_margins = []
        bot._calculate_order_margin = lambda desired, snap, label: (captured_margins.append(desired) or desired)
        bot._normalize_amount = lambda amt: round(amt, 4)
        bot._price_to_precision = lambda p: round(p, 1)

        plan = bot._build_add_order_plan(
            2,
            59500.0,
            position={'side': 'long', 'entryPrice': 60000.0, 'contracts': 0.0011},
        )
        self.assertIsNotNone(plan)
        self.assertEqual(len(captured_margins), 1)
        base_margin = 550.0 * 0.04 * 1.15
        self.assertGreater(captured_margins[0], base_margin * 1.10)
        self.assertLessEqual(captured_margins[0], base_margin * 1.50 + 1e-6)




class Round25GateSafetyOverrideAndEarlyWallBufferTests(unittest.TestCase):
    """2026-11-25 第二十五轮：GateOrderTradeSafetyMixin 透传 override_lock_profit_pct + 贴墙提前激活回撤缓冲测试。"""

    def test_gate_mixin_protective_stop_target_accepts_override_lock_profit_pct(self):
        from trading.gate_order_trade_safety import GateOrderTradeSafetyMixin

        class DummyGateBot(GateOrderTradeSafetyMixin, martin.MartinBot):
            pass

        bot = DummyGateBot.__new__(DummyGateBot)
        bot.leverage = 3
        bot.price_precision = 0.1
        bot.protective_stop_min_profit_pct = 0.0054
        bot.protective_stop_profit_lock_ratio = 0.62
        bot.trailing_min_abs_drawdown_pct = 0.0018
        bot.state = martin.RuntimeState(layer=1, best_profit_pct=0.0058)
        bot._is_gate_exchange = lambda: True
        bot._price_to_precision = lambda p: round(p, 1)

        target = bot._protective_stop_target(
            {'side': 'short', 'entryPrice': 60000.0, 'contracts': 0.0011, 'leverage': 3},
            current_profit_pct=0.0058,
            best_profit_pct=0.0058,
            override_lock_profit_pct=0.0024,
        )
        self.assertIsNotNone(target)
        # 空单锁定 +0.24% ROE @ 3x => 60000 * (1 - 0.0024/3) = 59952.0
        self.assertAlmostEqual(target['trigger_price'], 59952.0, places=1)

    def test_early_wall_activation_retains_drawdown_buffer_above_fee_floor(self):
        import threading
        bot = make_filter_bot(
            leverage=3,
            fee_rate=0.0005,
            trailing_activation_min_pct=0.0080,
            trailing_profit_lock_floor_pct=0.0054,
            trailing_min_abs_drawdown_pct=0.0018,
            protective_stop_enabled=False,
        )
        bot.state_lock = threading.RLock()
        bot._save_runtime_state = lambda *a, **kw: None
        bot._clear_wick_prearm = lambda *a, **kw: None
        bot._arm_protective_stop = lambda *a, **kw: False
        bot._live_price_from_ws = lambda *a, **kw: 0.0
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=1,
            activated=True,
            best_profit_pct=0.0057,
            trailing_peak_profit_pct=0.0057,
            active_trailing_drawdown_ratio=0.18,
            entry_price=59500.0,
        )
        # 模拟贴支撑提前激活到 0.57% 后仅小幅回撤 0.05% 到 0.52%：
        # 过去会被 0.54% 掐死成 0.03% 秒洗；修复后应至少留出 0.18% 缓冲，不会在 0.52% 被洗掉
        pos = {'side': 'short', 'entryPrice': 59500.0, 'markPrice': 59396.9, 'contracts': 0.0011, 'leverage': 3}
        bot.get_active_position = lambda: pos
        bot._calculate_profit_pct = lambda *a, **kw: 0.0052
        bot._build_risk_context = lambda *a, **kw: {
            'adx': 25.0,
            'volatility_pct': 0.004,
            'activate_pct': 0.0055,
            'trail_ratio': 0.18,
            'current_price': 59396.9,
            'atr': 120.0,
            'atr_stop_price': 60000.0,
        }
        triggered = bot.check_trailing_tp(pos)
        self.assertFalse(triggered)


class Round27SafetyFeeAndGateTests(unittest.TestCase):
    """2026-11-26 第二十七轮：Gate先挂后撤零裸奔止损+双基准钳制、WS假新鲜修复、Maker优先平仓、SR跨位防自锁与单测事件隔离测试。"""

    def test_gate_protective_stop_places_new_before_canceling_old_and_survives_rejection(self):
        import threading
        from trading.gate_order_trade_safety import GateOrderTradeSafetyMixin

        class DummyGateBot(GateOrderTradeSafetyMixin, martin.MartinBot):
            pass

        bot = DummyGateBot.__new__(DummyGateBot)
        bot.symbol = 'BTC/USDT:USDT'
        bot.leverage = 3
        bot.protective_stop_enabled = True
        bot.protective_stop_min_profit_pct = 0.0054
        bot.protective_stop_profit_lock_ratio = 0.65
        bot.protective_stop_update_step_pct = 0.001
        bot.protective_stop_trigger_type = 'mark_price'
        bot.protective_stop_execute_price = 0.0
        bot.trailing_min_abs_drawdown_pct = 0.0018
        bot.state_lock = threading.RLock()
        bot.action_lock = threading.RLock()
        bot._exit_in_progress = threading.Event()
        bot._save_runtime_state = lambda *a, **kw: None
        bot._write_live_snapshot = lambda *a, **kw: None
        bot._new_client_order_id = lambda: 'cid-new'
        bot._is_gate_exchange = lambda: True

        pos = {'side': 'short', 'entryPrice': 60000.0, 'contracts': 0.0011, 'leverage': 3, 'info': {}}
        bot.get_active_position = lambda: pos
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=1,
            best_profit_pct=0.012,
            protective_stop_active=True,
            protective_stop_order_id='stop-be',
            protective_stop_client_oid='cid-be',
            protective_stop_price=59952.0,
        )

        call_order = []

        class MockGateExchange:
            name = 'gate'
            _supports_position_hint = True
            should_fail_place = True

            def modify_tpsl_order(self, *a, **kw):
                raise NotImplementedError()

            def place_position_stop_loss(self, *a, **kw):
                call_order.append(('place', kw.get('position') is not None))
                if self.should_fail_place:
                    raise RuntimeError('gate {"code":"1027","label":"AUTO_TRIGGER_PRICE_GREATE_MARK"}')
                return {'id': 'stop-tighter', 'clientOrderId': kw.get('client_oid')}

            def cancel_position_stop_loss(self, *a, **kw):
                call_order.append(('cancel', kw.get('order_id')))
                return {'id': kw.get('order_id'), 'status': 'canceled'}

        bot.exchange = MockGateExchange()

        # 1) 新单遭遇 1027 拒单时：旧保本单绝不被撤销，且进入退避冷却不刷屏
        self.assertFalse(bot._arm_protective_stop(pos, 0.010, 'WS移动止盈激活', best_profit_pct=0.012, trail_ratio=0.25))
        self.assertEqual(call_order, [('place', True)])
        self.assertTrue(bot.state.protective_stop_active)
        self.assertEqual(bot.state.protective_stop_order_id, 'stop-be')
        self.assertGreater(bot._protective_stop_retry_after, 0.0)
        # 冷却期内重复调用立即短路，不再打 API
        self.assertFalse(bot._arm_protective_stop(pos, 0.010, 'WS移动止盈激活', best_profit_pct=0.012, trail_ratio=0.25))
        self.assertEqual(len(call_order), 1)

        # 2) 冷却结束后重试成功：先挂新单 stop-tighter，再撤旧单 stop-be
        call_order.clear()
        bot._protective_stop_retry_after = 0.0
        bot.exchange.should_fail_place = False
        self.assertTrue(bot._arm_protective_stop(pos, 0.010, 'WS移动止盈激活', best_profit_pct=0.012, trail_ratio=0.25))
        self.assertEqual(call_order, [('place', True), ('cancel', 'stop-be')])
        self.assertEqual(bot.state.protective_stop_order_id, 'stop-tighter')

    def test_gate_dual_basis_blocks_premature_breakeven_when_mark_lags_last_price(self):
        from trading.gate_order_trade_safety import GateOrderTradeSafetyMixin

        class DummyGateBot(GateOrderTradeSafetyMixin, martin.MartinBot):
            pass

        bot = DummyGateBot.__new__(DummyGateBot)
        bot.leverage = 3
        bot.pre_tp_breakeven_enabled = True
        bot.pre_tp_breakeven_trigger_pct = 0.0055
        bot.pre_tp_breakeven_lock_pct = 0.0030
        bot.state = martin.RuntimeState(bot_state='IN_STRATEGY', position_side='short', layer=1, activated=False, best_profit_pct=0.0060)
        bot._is_gate_exchange = lambda: True
        bot._live_price_from_ws = lambda *a, **kw: 60380.0   # +0.595% ROE
        mark_holder = {'px': 60460.0}                        # +0.198% ROE (lags lastPr)
        bot._live_mark_price_from_ws = lambda *a, **kw: mark_holder['px']
        armed = []
        bot._arm_protective_stop = lambda *a, **kw: armed.append(kw) or True
        pos = {'side': 'short', 'entryPrice': 60500.0, 'contracts': 0.0011, 'leverage': 3}

        self.assertFalse(bot._maybe_arm_pre_tp_breakeven(pos, 0.00595, source='WS'))
        self.assertEqual(len(armed), 0)

        mark_holder['px'] = 60415.0  # +0.421% ROE > 0.30% + 0.05%
        self.assertTrue(bot._maybe_arm_pre_tp_breakeven(pos, 0.00595, source='WS'))
        self.assertEqual(len(armed), 1)

    def test_ws_is_fresh_requires_real_inbound_frames_not_outbound_ping(self):
        import time as _time
        from trading.exchanges.gate import GateWebSocketClient
        ws = GateWebSocketClient({'wsEnabled': False, 'wsFreshSeconds': 15})
        now = _time.time()
        with ws._lock:
            ws._status['public']['last_message_at'] = now - 20.0
            ws._status['public']['last_pong_at'] = now - 20.0
        self.assertFalse(ws.is_fresh('public'))

        # 收到服务端 Pong 且距上次业务推送未超 60s -> 视为鲜活
        ws._handle_raw_message(json.dumps({'channel': 'futures.pong'}))
        self.assertTrue(ws.is_fresh('public'))

        # 若业务推送已断流超过 60s（即使有 Pong），也必须判定失活回退 REST
        with ws._lock:
            ws._status['public']['last_message_at'] = _time.time() - 75.0
        self.assertFalse(ws.is_fresh('public'))

    def test_close_position_maker_first_fills_or_falls_back_to_taker(self):
        import threading
        bot = make_filter_bot(exit_maker_first_enabled=True, exit_maker_wait_seconds=0.5)
        bot.symbol = 'BTC/USDT:USDT'
        bot.config = {'close_slippage_pct': 0.001}
        bot.action_lock = threading.RLock()
        bot.price_precision = 0.1
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._normalize_amount = lambda a: round(float(a), 4)
        bot._live_price_from_ws = lambda *a, **kw: 60400.0

        orders_created = []
        mode = {'maker_status': 'closed'}

        class DummyEx:
            def fetch_ticker(self, sym):
                return {'bid': 60399.5, 'ask': 60400.5, 'last': 60400.0}

            def fetch_order(self, oid, sym):
                if oid == 'ord-1':
                    return {'id': oid, 'status': mode['maker_status'], 'filled': 0.0011 if mode['maker_status'] == 'closed' else 0.0}
                return {'id': oid, 'status': 'closed', 'filled': 0.0011}

            def cancel_order(self, oid, sym):
                return {'id': oid, 'status': 'canceled'}

        bot.exchange = DummyEx()
        bot._create_order_idempotent = lambda otype, side, amt, price, params=None: (
            orders_created.append((otype, side, amt, price, dict(params or {})))
            or {'id': f'ord-{len(orders_created)}'}
        )

        # 1) Maker 一档挂单成交 -> 不发 Taker 单
        pos = {'side': 'short', 'contracts': 0.0011}
        bot.close_position(pos, prefer_maker=True)
        self.assertEqual(len(orders_created), 1)
        self.assertTrue(orders_created[0][4].get('postOnly'))
        self.assertAlmostEqual(orders_created[0][3], 60399.5)

        # 2) Maker 被 POC 撤单 -> 自动无缝回退 Taker 限价单
        orders_created.clear()
        mode['maker_status'] = 'canceled'
        bot.close_position(pos, prefer_maker=True)
        self.assertEqual(len(orders_created), 2)
        self.assertTrue(orders_created[0][4].get('postOnly'))
        self.assertFalse(orders_created[1][4].get('postOnly', False))
        self.assertGreater(orders_created[1][3], 60400.5)

    def test_sr_gate_clears_role_flipped_vp_watch_and_ignores_unclosed_vp_pierce(self):
        bot = make_filter_bot(
            sr_timeframe='1h',
            sr_entry_gate_enabled=True,
            sr_gate_zone_atr_multiplier=0.45,
            sr_gate_breakout_buffer_atr_multiplier=0.25,
            sr_gate_breakout_confirm_bars=1,
        )
        # 1h 已收盘均在 60608.46 下方（60540, 60510），最后一根未收盘盘中短暂摸到 60621.1
        df_1h = pd.DataFrame([
            {'timestamp': 1700000000000 + idx * 3600_000, 'open': c, 'high': c + 15.0, 'low': c - 15.0, 'close': c, 'volume': 50.0}
            for idx, c in enumerate([60580.0, 60540.0, 60510.0, 60621.1])
        ])
        bot.fetch_ohlcv_df = lambda timeframe=None, limit=100: df_1h.copy()
        trend_ctx = {'market_state': 'TREND_DOWN', 'signal': 'SHORT', 'ema_fast': 60610.0, 'atr': 120.0, 'rsi': 40.0}

        # 盘中上刺 VP 60608.46 时，不应将未站稳的上方 VP 误锁为支撑
        sr_spike = {
            'current_price': 60621.10,
            'atr': 600.0,
            'vp_levels': [60608.46, 61045.94],
            'key_support': [60608.46, 60000.0],
            'key_resistance': [61045.94],
        }
        res1 = bot._sr_entry_gate_check('short', trend_ctx, sr_spike)
        self.assertFalse(res1['blocked'])
        self.assertIsNone(bot._sr_gate_watch)

        # 即便旧内存中残留了 60608.46 的 watch，当价格回落至 60596.30（重回 60608.46 下方阻力侧），也应立即解锁
        bot._sr_gate_watch = {'side': 'short', 'level': 60608.46, 'breakout_price': 60458.46}
        sr_back_below = {
            'current_price': 60596.30,
            'atr': 600.0,
            'vp_levels': [60608.46, 61045.94],
            'key_support': [60000.0],
            'key_resistance': [60608.46, 61045.94],
        }
        res2 = bot._sr_entry_gate_check('short', trend_ctx, sr_back_below)
        self.assertFalse(res2['blocked'])
        self.assertIsNone(bot._sr_gate_watch)

    def test_tee_stream_default_never_touches_production_events_file(self):
        import io, tempfile
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_prod = Path(tmpdir) / 'prod-events.jsonl'
            old_events = martin.EVENTS_FILE
            martin.EVENTS_FILE = fake_prod
            try:
                tee = martin.TeeStream(io.StringIO(), io.StringIO(), heartbeat_sec=300.0)
                tee.write("📋 首仓: SELL 0.0006 @ 64850.0\n")
                tee.flush()
                self.assertFalse(fake_prod.exists())
            finally:
                martin.EVENTS_FILE = old_events

    def test_dynamic_sizing_step_tolerance_unified_across_all_entry_checks(self):
        bot = make_filter_bot(
            dynamic_target_avg_sizing_enabled=True,
            entry_amount_refresh_tolerance=0.01,
            structure_refresh_threshold=0.008,
            leverage=3,
        )
        bot.amount_precision = 0.0001
        bot._market = lambda: {'precision': {'amount': 0.0001, 'price': 0.1}, 'limits': {'amount': {'min': 0.0001}}}
        bot._normalize_amount = lambda a: round(float(a), 4)
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._is_add_order_plan_spacing_valid = lambda p: True

        orders = [{'id': 'o1', 'side': 'sell', 'type': 'limit', 'amount': 0.0011, 'price': 61000.0}]
        plan = {
            'order_side': 'sell',
            'side': 'short',
            'amount': 0.0012,
            'entry_price': 61000.0,
            'execute_price': 61000.0,
            'trigger_price': 0.0,
            'avg_price': 60500.0,
            'layer_margin': 24.4,
        }
        s1 = bot._stabilize_plan_amount_with_existing_entry(plan, orders)
        self.assertAlmostEqual(s1['amount'], 0.0011)
        self.assertTrue(bot._entry_orders_match_plan(orders, plan))
        s2 = bot._preserve_existing_entry_price_for_amount_rebuild(plan, orders, 60600.0)
        self.assertFalse(s2.get('sticky_existing_price_for_rebuild', False))
        self.assertEqual(bot._entry_order_refresh_reason(orders, plan), "")

    def test_place_first_order_always_invokes_class_method_pending_check_without_extra_rest(self):
        import threading
        from unittest import mock

        bot = make_filter_bot(first_order_ratio=0.04, leverage=3, min_balance=2.0)
        bot.symbol = 'BTC/USDT:USDT'
        bot.state_lock = threading.RLock()
        bot.action_lock = threading.RLock()
        bot._exit_in_progress = threading.Event()
        bot.get_balance_snapshot = lambda: {'equity': 550.0}
        bot._calculate_order_margin = lambda desired, snap, tag: 22.0

        open_order_calls = []
        bot.fetch_open_orders = lambda: open_order_calls.append(1) or []

        # 1) 实例字典中无覆盖时，类方法 _has_pending_entry_order 仍必被调用（本地残留挂单身份拦截，且不二次请求 fetch_open_orders）
        self.assertNotIn('_has_pending_entry_order', bot.__dict__)
        bot.state = martin.RuntimeState(bot_state='IDLE', pending_entry_order_id='local-pending-1')
        self.assertFalse(bot.place_first_order('short', 61000.0))
        self.assertEqual(len(open_order_calls), 1)

        # 2) 类级别 patch (不在实例 __dict__ 中) 同样能正常生效拦截
        open_order_calls.clear()
        bot.state = martin.RuntimeState(bot_state='IDLE')
        with mock.patch.object(martin.MartinBot, '_has_pending_entry_order', return_value=True) as patched_chk:
            self.assertFalse(bot.place_first_order('short', 61000.0))
            patched_chk.assert_called_once_with('sell', open_orders=[])
        self.assertEqual(len(open_order_calls), 1)

    def test_preserve_existing_price_recomputes_dynamic_margin_without_ping_pong(self):
        bot = make_filter_bot(
            dynamic_target_avg_sizing_enabled=True,
            dynamic_target_rebound_base=0.44,
            dynamic_target_rebound_min=0.36,
            dynamic_sizing_min_scale=0.85,
            dynamic_sizing_max_scale=1.50,
            entry_amount_refresh_tolerance=0.01,
            structure_refresh_threshold=0.008,
            leverage=3,
            first_order_ratio=0.04,
            phase1_first_order_ratio=0.04,
            phase1_max_layers=3,
            phase1_layer_multipliers=[1.0, 1.15, 1.35],
        )
        bot.amount_precision = 0.0001
        bot._market = lambda: {'precision': {'amount': 0.0001, 'price': 0.1}, 'limits': {'amount': {'min': 0.0001}}}
        bot._normalize_amount = lambda a: round(float(a), 4)
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._is_add_order_plan_spacing_valid = lambda p: True
        bot._is_sane_pending_entry_price = lambda p: True
        bot._is_structure_price_valid_for_side = lambda side, cur, avg, price: price > max(cur, avg)
        bot._phase_config = lambda phase: {
            'first_order_ratio': 0.04,
            'max_layers': 3,
            'layer_multipliers': [1.0, 1.15, 1.35],
        }
        bot._calculate_order_margin = lambda desired, snap, label: desired

        position = {'side': 'short', 'contracts': 0.001, 'entryPrice': 60477.6}
        orders = [{'id': 'l2-1', 'side': 'sell', 'type': 'limit', 'amount': 0.0012, 'price': 60893.4}]
        # 候选价短暂跳到 61585.9 时 gap>=1.8% 触发 gap_step=0.03，按 61585.9 算出 amount=0.0014
        far_desired, _ = bot._compute_desired_add_layer_margin(
            phase_cfg=bot._phase_config('PHASE1'),
            layer_num=2,
            phase_layer_index=1,
            base_equity=550.23,
            position=position,
            avg_price=60477.6,
            entry_price=61585.9,
        )
        plan = {
            'phase': 'PHASE1',
            'layer_num': 2,
            'phase_layer_index': 1,
            'order_side': 'sell',
            'side': 'short',
            'amount': bot._normalize_amount((far_desired * 3.0) / 61585.9),
            'entry_price': 61585.9,
            'execute_price': 61585.9,
            'trigger_price': 0.0,
            'source': 'STRUCTURE',
            'sr': {'timeframe': '1h'},
            'avg_price': 60477.6,
            'current_price': 60550.0,
            'layer_margin': far_desired,
            'base_equity': 550.23,
            'balance_snapshot': {'safe_tradable_margin': 450.0},
            'position': position,
        }
        self.assertAlmostEqual(plan['amount'], 0.0014)
        rebuilt = bot._preserve_existing_entry_price_for_amount_rebuild(plan, orders, 60550.0)
        # 沿用 60893.4 旧价重算后目标数量回到 0.0013，与现有 0.0012 相差 1 步在容差内，必须保持原单不撤单重挂
        self.assertFalse(rebuilt.get('sticky_existing_price_for_rebuild', False))
        self.assertTrue(rebuilt.get('sticky_existing_price', False))
        self.assertAlmostEqual(rebuilt['execute_price'], 60893.4)
        self.assertAlmostEqual(rebuilt['amount'], 0.0012)
        self.assertTrue(bot._entry_orders_match_plan(orders, rebuilt))

    def test_orderbook_wall_cooldown_blocks_single_poll_flicker_and_clears_after_confirmed_recovery(self):
        from unittest import mock

        bot = make_filter_bot(
            derivatives_flow_gate_enabled=True,
            orderbook_gate_enabled=True,
            orderbook_short_max_bid_ask_ratio=2.60,
            orderbook_wall_cooldown_sec=180.0,
            orderbook_wall_clear_confirm_polls=2,
        )
        ctx_short = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}

        with mock.patch.object(martin.time, 'time', return_value=1000.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 0.90,
                'oi_change_pct': 0.002,
                'funding_rate': 0.0001,
                'bid_ask_ratio': 5.76,
            }
            r1 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertTrue(r1['blocked'])
            self.assertIn('托盘墙过厚', r1['reason'])

        # 22 秒后瞬时回落到 2.30（仍偏买方且未过冷却）-> 必须继续拦截
        with mock.patch.object(martin.time, 'time', return_value=1022.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 0.90,
                'oi_change_pct': 0.002,
                'funding_rate': 0.0001,
                'bid_ask_ratio': 2.30,
            }
            r2 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertTrue(r2['blocked'])
            self.assertIn('记忆冷却中', r2['reason'])

        # 单次采样跌到健康区 1.50（第 1/2 次确认）-> 仍拦截防闪断，第 2/2 次连续健康后提前放行
        with mock.patch.object(martin.time, 'time', return_value=1042.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 0.90,
                'oi_change_pct': 0.002,
                'funding_rate': 0.0001,
                'bid_ask_ratio': 1.50,
            }
            r3 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertTrue(r3['blocked'])
            self.assertIn('恢复确认=1/2', r3['reason'])

        with mock.patch.object(martin.time, 'time', return_value=1062.0):
            r4 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertFalse(r4['blocked'])

    def test_tee_stream_throttles_phase1_cap_and_max_layer_warnings(self):
        import io
        buf = io.StringIO()
        tee = martin.TeeStream(io.StringIO(), buf, heartbeat_sec=300.0)
        msg = "⚠️ 已达 PHASE1 阶段上限 3，等待亏损达到 5.00% 或更深层级后再切到 PHASE2\n"
        tee.write(msg)
        tee.write("\n")
        tee.write(msg)
        tee.write("\n")
        lines = [ln for ln in buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(lines), 1)

    def test_sync_state_preserves_layer3_under_dynamic_target_avg_sizing(self):
        import threading

        bot = make_filter_bot(
            dynamic_target_avg_sizing_enabled=True,
            dynamic_sizing_max_scale=1.50,
            first_order_ratio=0.04,
            leverage=3,
            max_layers=7,
            layer_multipliers=[1.0, 1.15, 1.35, 1.65, 2.0, 2.5, 3.1],
        )
        bot.symbol = 'BTC/USDT:USDT'
        bot.state_lock = threading.RLock()
        bot.action_lock = threading.RLock()
        bot.state = martin.RuntimeState(
            symbol='BTC/USDT:USDT',
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=3,
            pending_layer=3,
            phase='PHASE1',
            last_phase='PHASE1',
            entry_price=61124.17,
            initial_balance=550.23,
            last_known_contracts=0.0045,
            last_fill_price=61585.9,
            last_fill_order_id='36028841445100542',
            last_fill_amount=0.0021,
            last_fill_price_source='trade_history',
        )
        position = {
            'side': 'short',
            'contracts': 0.0045,
            'entryPrice': 61124.17,
            'markPrice': 61580.0,
        }
        bot._fetch_active_position = lambda suppress_error=False: (True, position)
        bot.fetch_open_orders = lambda: []
        bot._force_sync_position_side = lambda *args, **kwargs: True
        bot._cancel_wrong_direction_entry_orders = lambda *args, **kwargs: True
        bot.get_wallet_balance = lambda: 550.18
        bot._current_phase = lambda pos, current_price=0.0: 'PHASE2' if bot.state.layer >= 4 else 'PHASE1'
        bot._repair_phase2_start_layer = lambda: False
        bot._normalize_amount = lambda a: round(float(a), 4)
        bot._ensure_verified_last_fill_price = lambda *args, **kwargs: True
        bot._write_live_snapshot = lambda *args, **kwargs: None
        bot._save_runtime_state = lambda: None

        # 静态 estimate_current_layer 会因 0.0045 > 0.004348 估成 4 层，但动态补仓包络校验必须保住真实 layer=3
        self.assertEqual(bot.estimate_current_layer(0.0045, 61124.17, 550.23), 4)
        bot.sync_state_with_exchange()
        self.assertEqual(bot.state.layer, 3)
        self.assertEqual(bot.state.phase, 'PHASE1')




class Round28MultiLayerTrailingStopTests(unittest.TestCase):
    """2026-11-28 第二十八轮：多层解套两段式移动止损（锁+0.26%保本 + 28%呼吸空间吃大波段）测试。"""

    def test_multi_layer_trailing_stop_widens_drawdown_and_holds_pullback_above_breakeven(self):
        import threading
        bot = make_filter_bot(
            leverage=3,
            fee_rate=0.0005,
            maker_fee_rate=0.0002,
            phase2_trailing_activation_min_pct=0.0050,
            shallow_counter_trailing_activation_pct=0.0050,
            max_loss_pct=0.20,
            multi_layer_trailing_stop_enabled=True,
            multi_layer_trailing_drawdown_ratio=0.28,
            multi_layer_breakeven_lock_pct=0.0026,
            multi_layer_trailing_min_buffer_pct=0.0024,
            trailing_drawdown_min_ratio=0.10,
            trailing_drawdown_layer_multipliers=[1.0, 0.92, 0.84, 0.76],
            protective_stop_enabled=False,
        )
        bot.config = {'maker_fee_rate': 0.0002}
        act, trail = bot._dynamic_tp_values(adx=26.0, volatility_pct=0.01, layer=3, counter_trend=True, phase='PHASE2')
        self.assertAlmostEqual(act, 0.0050, places=4)
        self.assertGreaterEqual(trail, 0.28)

        bot.state_lock = threading.RLock()
        bot._save_runtime_state = lambda *a, **kw: None
        bot._clear_wick_prearm = lambda *a, **kw: None
        bot._arm_protective_stop = lambda *a, **kw: False
        bot._live_price_from_ws = lambda *a, **kw: 0.0
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=3,
            phase='PHASE2',
            activated=True,
            best_profit_pct=0.0052,
            trailing_peak_profit_pct=0.0052,
            active_trailing_drawdown_ratio=0.28,
            entry_price=61124.2,
        )
        pos = {'side': 'short', 'entryPrice': 61124.2, 'markPrice': 61050.8, 'contracts': 0.0045, 'leverage': 3}
        bot.get_active_position = lambda: pos
        bot._calculate_profit_pct = lambda *a, **kw: 0.0036
        bot._build_risk_context = lambda *a, **kw: {
            'adx': 26.0, 'volatility_pct': 0.01, 'activate_pct': 0.0050,
            'trail_ratio': 0.28, 'current_price': 61050.8, 'atr': 150.0, 'trail_price': 62000.0,
        }
        self.assertFalse(bot.check_trailing_tp(pos))

        pos2 = {'side': 'short', 'entryPrice': 61124.2, 'markPrice': 61073.3, 'contracts': 0.0045, 'leverage': 3}
        bot.get_active_position = lambda: pos2
        bot._calculate_profit_pct = lambda *a, **kw: 0.0025
        bot._build_risk_context = lambda *a, **kw: {
            'adx': 26.0, 'volatility_pct': 0.01, 'activate_pct': 0.0050,
            'trail_ratio': 0.28, 'current_price': 61073.3, 'atr': 150.0, 'trail_price': 62000.0,
        }
        self.assertTrue(bot.check_trailing_tp(pos2))




class Round30VReversalLiveReleaseGuardTests(unittest.TestCase):
    """2026-11-30 第三十轮：V反转提前解除必须校验当前实盘K线未重新反抽/砸盘。"""

    def test_v_reversal_short_does_not_release_when_live_candle_turns_bullish(self):
        import pandas as pd
        bot = make_filter_bot(
            timeframe='5m',
            v_reversal_gate_enabled=True,
            v_reversal_lookback_bars=24,
            v_reversal_washout_rsi_short=20.0,
            v_reversal_bounce_atr_multiplier=0.80,
            live_candle_counter_atr_ratio=0.45,
            waterfall_override_enabled=False,
        )
        rows = []
        for _ in range(25):
            rows.append({'open': 59300.0, 'high': 59350.0, 'low': 59250.0, 'close': 59280.0, 'volume': 100.0, 'rsi': 40.0, 'atr': 170.0})
        # 07:05 洗盘插针底 58739 (RSI=11.4)
        rows.append({'open': 59210.0, 'high': 59265.0, 'low': 58739.0, 'close': 59090.0, 'volume': 800.0, 'rsi': 11.4, 'atr': 170.0})
        # 07:15 暴力反抽至 59213
        rows.append({'open': 58941.0, 'high': 59240.0, 'low': 58932.0, 'close': 59213.2, 'volume': 340.0, 'rsi': 35.0, 'atr': 170.0})
        # 07:20 横盘微跌 39 点小阴线
        rows.append({'open': 59213.2, 'high': 59247.4, 'low': 59082.3, 'close': 59173.8, 'volume': 250.0, 'rsi': 38.0, 'atr': 170.0})
        # 07:25 当前未收盘K线已重新翻红拉升至 59233.7（涨幅 +59.8 < 0.45*170=76.5，但已吞没前一根小阴线）
        rows.append({'open': 59173.9, 'high': 59240.0, 'low': 59170.5, 'close': 59233.7, 'volume': 240.0, 'rsi': 44.0, 'atr': 170.0})
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check('short', {
            'market_state': 'TREND_DOWN',
            'price': 59233.7,
            'atr': 170.0,
            'rsi': 44.0,
            'ema_fast': 59353.4,
        })
        self.assertTrue(res['blocked'], f"Expected V-reversal to stay blocked when live bar turns bullish, got: {res}")


class Round31OrderbookWallTuningTests(unittest.TestCase):
    """2026-12-01 第三十一轮：盘口采样深度50档、阈值0.30/3.30、60s冷却与强势反转即时解锁。"""

    def test_fetch_derivatives_snapshot_uses_configured_orderbook_depth_limit(self):
        from unittest import mock

        bot = make_filter_bot(
            orderbook_gate_enabled=True,
            orderbook_depth_limit=50,
        )
        bot.symbol = 'BTC/USDT:USDT'
        captured = {}

        class DummyExchange:
            def fetch_order_book(self, symbol, limit=20):
                captured['symbol'] = symbol
                captured['limit'] = limit
                # 前20档卖单占优(ratio=0.10)，但后30档有厚买单使前50档整体买/卖比=1.10
                bids = [[60000.0 - i * 0.1, 1.0 if i < 20 else 10.0] for i in range(60)]
                asks = [[60000.1 + i * 0.1, 10.0 if i < 20 else 3.0] for i in range(60)]
                return {'bids': bids, 'asks': asks}

        bot.exchange = DummyExchange()
        with mock.patch.object(martin.time, 'time', return_value=2000.0):
            snap = bot._fetch_derivatives_snapshot()

        self.assertIsNotNone(snap)
        self.assertEqual(captured['limit'], 50)
        self.assertEqual(snap['orderbook_depth_limit'], 50)
        # bids[:50] = 20*1 + 30*10 = 320, asks[:50] = 20*10 + 30*3 = 290
        self.assertAlmostEqual(snap['bid_ask_ratio'], 320.0 / 290.0, places=4)

    def test_orderbook_wall_cooldown_long_strong_reversal_clears_immediately_while_weak_requires_two_polls(self):
        from unittest import mock

        bot = make_filter_bot(
            derivatives_flow_gate_enabled=True,
            orderbook_gate_enabled=True,
            orderbook_depth_limit=50,
            orderbook_long_min_bid_ask_ratio=0.30,
            orderbook_wall_cooldown_sec=60.0,
            orderbook_wall_clear_confirm_polls=2,
            orderbook_wall_strong_clear_long_ratio=1.20,
        )
        ctx_long = {'market_state': 'TREND_UP', 'signal': 'LONG'}

        # 1) 极端卖墙 (0.15 < 0.30) -> 拦截并进入冷却
        with mock.patch.object(martin.time, 'time', return_value=1000.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 1.10, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 0.15, 'orderbook_depth_limit': 50,
            }
            r1 = bot._derivatives_flow_gate_check('long', ctx_long)
            self.assertTrue(r1['blocked'])
            self.assertIn('盘口前50档', r1['reason'])

        # 2) 21秒后弱恢复到 0.70 (< 1.20) -> 仍需连续2轮确认，第1/2次继续拦截
        with mock.patch.object(martin.time, 'time', return_value=1021.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 1.10, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 0.70, 'orderbook_depth_limit': 50,
            }
            r2 = bot._derivatives_flow_gate_check('long', ctx_long)
            self.assertTrue(r2['blocked'])
            self.assertIn('恢复确认=1/2', r2['reason'])

        # 3) 重新触发卖墙后再强势反转到 1.45 (>= 1.20) -> 立即解锁放行
        with mock.patch.object(martin.time, 'time', return_value=1042.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 1.10, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 0.20, 'orderbook_depth_limit': 50,
            }
            r3 = bot._derivatives_flow_gate_check('long', ctx_long)
            self.assertTrue(r3['blocked'])

        with mock.patch.object(martin.time, 'time', return_value=1063.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 1.10, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 1.45, 'orderbook_depth_limit': 50,
            }
            r4 = bot._derivatives_flow_gate_check('long', ctx_long)
            self.assertFalse(r4['blocked'])

    def test_orderbook_wall_cooldown_short_strong_reversal_clears_immediately(self):
        from unittest import mock

        bot = make_filter_bot(
            derivatives_flow_gate_enabled=True,
            orderbook_gate_enabled=True,
            orderbook_depth_limit=50,
            orderbook_short_max_bid_ask_ratio=3.30,
            orderbook_wall_cooldown_sec=60.0,
            orderbook_wall_clear_confirm_polls=2,
            orderbook_wall_strong_clear_short_ratio=0.83,
        )
        ctx_short = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}

        # 买盘墙 4.10 > 3.30 -> 拦截
        with mock.patch.object(martin.time, 'time', return_value=2000.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 0.85, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 4.10, 'orderbook_depth_limit': 50,
            }
            r1 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertTrue(r1['blocked'])
            self.assertIn('盘口前50档', r1['reason'])

        # 21秒后强势反转为卖方占优 0.72 <= 0.83 -> 立即解锁放行
        with mock.patch.object(martin.time, 'time', return_value=2021.0):
            bot._fetch_derivatives_snapshot = lambda: {
                'taker_lsr': 0.85, 'oi_change_pct': 0.002, 'funding_rate': 0.0001,
                'bid_ask_ratio': 0.72, 'orderbook_depth_limit': 50,
            }
            r2 = bot._derivatives_flow_gate_check('short', ctx_short)
            self.assertFalse(r2['blocked'])


class Round32HtfWilderRsiAndEntryCadenceTests(unittest.TestCase):
    """2026-12-02 第三十二轮：1h RSI Wilder RMA 对齐、ADX 启动门槛 23 与 V 反 12 根窗口验证。"""

    def test_htf_rsi_uses_wilder_rma_avoiding_sma_false_overbought_spike(self):
        import pandas as pd

        bot = make_filter_bot(
            htf_trend_gate_enabled=True,
            sr_timeframe='1h',
            fast_ema_period=20,
            slow_ema_period=50,
            atr_period=14,
            rsi_period=14,
            htf_rsi_extreme_oversold_block=26.0,
            htf_rsi_extreme_overbought_block=74.0,
        )
        # 构造真实场景：前 51 根震荡且在第 49-50 根出现较大回撤(-350)，随后 14 根温和缓涨(+75 间夹小回调 -15)
        # SMA(14) 会在大阴线滑出 14 根窗口的瞬间虚飙到 >85 触发误锁；Wilder RMA 保留前期跌幅记忆，维持在 <74 正常区间
        closes = [60000.0]
        for i in range(48):
            closes.append(closes[-1] + (100.0 if i % 2 == 0 else -110.0))
        closes.append(closes[-1] - 380.0)
        closes.append(closes[-1] - 320.0)
        for i in range(14):
            closes.append(closes[-1] + (75.0 if i not in (4, 9) else -15.0))
        rows = [
            {'open': c - 20.0, 'high': c + 40.0, 'low': c - 40.0, 'close': c, 'volume': 500.0}
            for c in closes
        ]
        df_htf = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df_htf

        # 验证同样数据下旧 SMA RSI > 85，而新 Wilder RMA 不应被误判为极端超买
        delta = df_htf['close'].diff()
        sma_g = delta.clip(lower=0.0).rolling(14).mean().iloc[-1]
        sma_l = (-delta.clip(upper=0.0)).rolling(14).mean().iloc[-1]
        sma_rsi = 100.0 - (100.0 / (1.0 + sma_g / sma_l))
        self.assertGreater(sma_rsi, 85.0)

        res = bot._htf_trend_gate_check('long', {
            'market_state': 'TREND_UP',
            'price': closes[-1],
        })
        self.assertFalse(res['blocked'], f"Wilder RMA should not falsely block moderate climb: {res}")

    def test_trend_follow_adx_23_emits_long_signal_during_early_breakout(self):
        bot = make_filter_bot(
            trend_follow_enabled=True,
            trend_follow_adx_threshold=23.0,
            rsi_threshold=50.0,
            mean_reversion_enabled=False,
            trend_ema_min_spread_atr_ratio=0.18,
            mean_reversion_entry_atr_ratio=0.35,
            mean_reversion_adx_max=20.0,
            mean_reversion_long_rsi=35.0,
            mean_reversion_short_rsi=65.0,
        )
        row = {
            'close': 60200.0,
            'ema_fast': 60050.0,
            'ema_slow': 59900.0,
            'rsi': 62.0,
            'adx': 24.5,
            'atr': 120.0,
        }
        state, sig = bot._entry_bias_from_row(row)
        self.assertEqual((state, sig), ('TREND_UP', 'LONG'))

    def test_v_reversal_lookback_12_expires_climax_after_one_hour(self):
        import pandas as pd

        bot = make_filter_bot(
            timeframe='5m',
            v_reversal_gate_enabled=True,
            v_reversal_lookback_bars=12,
            v_reversal_washout_rsi_long=80.0,
            v_reversal_bounce_atr_multiplier=0.80,
            live_candle_counter_atr_ratio=0.45,
            waterfall_override_enabled=False,
        )
        rows = []
        # 20 根前有一次狂热冲顶 RSI=85 @ 60600，随后 15 根温和消化，已超出 12 根回看窗口
        for _ in range(10):
            rows.append({'open': 60200.0, 'high': 60250.0, 'low': 60150.0, 'close': 60220.0, 'volume': 100.0, 'rsi': 55.0, 'atr': 120.0})
        rows.append({'open': 60300.0, 'high': 60600.0, 'low': 60290.0, 'close': 60550.0, 'volume': 500.0, 'rsi': 85.0, 'atr': 120.0})
        for _ in range(15):
            rows.append({'open': 60350.0, 'high': 60400.0, 'low': 60320.0, 'close': 60370.0, 'volume': 150.0, 'rsi': 58.0, 'atr': 120.0})
        df = pd.DataFrame(rows)
        bot.fetch_ohlcv_df = lambda **kw: df
        bot.add_indicators = lambda d: d

        res = bot._v_reversal_gate_check('long', {
            'market_state': 'TREND_UP',
            'price': 60370.0,
            'atr': 120.0,
            'rsi': 58.0,
            'ema_fast': 60330.0,
        })
        self.assertFalse(res['blocked'], f"Climax older than 12 bars should expire: {res}")


class Round33StaleEscapeGuardPreTpAndMakerPriceTests(unittest.TestCase):
    """2026-12-02 第三十三轮：顺势推进免杀超时撤退、护城河 0.72%->0.42% 与 Maker 滞后报价防 POC 拒单。"""

    def test_stale_escape_skips_when_position_is_pushing_with_trend(self):
        import types
        from datetime import datetime, timedelta

        bot = make_filter_bot(
            layer1_stale_escape_enabled=True,
            layer1_stale_escape_minutes=45.0,
            layer1_ultra_stale_escape_minutes=60.0,
            layer1_stale_breakeven_pct=0.0038,
            layer1_ultra_stale_min_profit_pct=0.0038,
        )
        past_146m = (datetime.now() - timedelta(minutes=146)).isoformat(timespec='seconds')
        bot.state = types.SimpleNamespace(
            layer=1,
            activated=False,
            last_fill_time=past_146m,
            position_side='short',
        )
        pos_short = {'side': 'short', 'contracts': 0.001}
        # 空单持仓 146m 但正顺势下推 (RSI=32.9 < 45, 非逆势) -> 禁止超时强平放飞主浪
        self.assertFalse(
            bot._check_layer1_stale_escape(pos_short, 0.0040, {'adx': 37.3, 'rsi': 32.9, 'counter_trend': False})
        )
        # 若横盘钝化 (RSI=50.0，不在顺势推进区) 且盈利 >= 0.38% -> 仍正常微利撤退
        self.assertTrue(
            bot._check_layer1_stale_escape(pos_short, 0.0039, {'adx': 19.0, 'rsi': 50.0, 'counter_trend': False})
        )
        # 多单顺势上推 (RSI=60.0 > 55, 非逆势) -> 同样禁止超时强平
        bot.state.position_side = 'long'
        pos_long = {'side': 'long', 'contracts': 0.001}
        self.assertFalse(
            bot._check_layer1_stale_escape(pos_long, 0.0045, {'adx': 35.0, 'rsi': 60.0, 'counter_trend': False})
        )

    def test_pre_tp_breakeven_widened_to_72bps_trigger_and_42bps_lock(self):
        bot = make_filter_bot(
            leverage=3,
            protective_stop_enabled=True,
            protective_stop_min_profit_pct=0.0054,
            protective_stop_profit_lock_ratio=0.62,
            pre_tp_breakeven_enabled=True,
            pre_tp_breakeven_trigger_pct=0.0072,
            pre_tp_breakeven_lock_pct=0.0042,
        )
        bot.state = martin.RuntimeState(
            bot_state='IN_STRATEGY',
            position_side='short',
            layer=1,
            activated=False,
            best_profit_pct=0.0060,
            entry_price=59726.4,
        )
        armed_calls = []
        bot._arm_protective_stop = lambda pos, **kw: (armed_calls.append(kw) or True)
        pos = {'side': 'short', 'entryPrice': 59726.4, 'contracts': 0.0011}

        # 浮盈 0.60% < 0.72% -> 不提前挂紧保护单，留出呼吸空间
        self.assertFalse(bot._maybe_arm_pre_tp_breakeven(pos, 0.0060, source="WS"))
        self.assertEqual(len(armed_calls), 0)

        # 浮盈 0.74% >= 0.72% -> 挂单锁 +0.42% ROE
        bot.state.best_profit_pct = 0.0074
        self.assertTrue(bot._maybe_arm_pre_tp_breakeven(pos, 0.0074, source="WS"))
        self.assertEqual(len(armed_calls), 1)
        self.assertAlmostEqual(armed_calls[0]['override_lock_profit_pct'], 0.0042, places=4)

    def test_close_position_maker_clamps_lagged_rest_ticker_against_live_ws_price(self):
        import threading

        bot = make_filter_bot(exit_maker_first_enabled=True, exit_maker_wait_seconds=0.5)
        bot.symbol = 'BTC/USDT:USDT'
        bot.config = {'close_slippage_pct': 0.001}
        bot.action_lock = threading.RLock()
        bot.price_precision = 0.1
        bot._price_to_precision = lambda p: round(float(p), 1)
        bot._normalize_amount = lambda a: round(float(a), 4)

        orders_created = []

        class LaggedTickerEx:
            def __init__(self, bid, ask):
                self._bid = bid
                self._ask = ask

            def fetch_ticker(self, sym):
                return {'bid': self._bid, 'ask': self._ask, 'last': self._bid}

            def fetch_order(self, oid, sym):
                return {'id': oid, 'status': 'closed', 'filled': 0.001}

            def cancel_order(self, oid, sym):
                return {'id': oid, 'status': 'canceled'}

        bot._create_order_idempotent = lambda otype, side, amt, price, params=None: (
            orders_created.append((otype, side, amt, price, dict(params or {})))
            or {'id': f'ord-{len(orders_created)}'}
        )

        # 场景1：平空(buy)，WS 实时价已跌至 60440.8，但 REST ticker 滞后停在 bid=60454.0 -> 必须钳制到 60440.7 避免 POC 拒单
        bot._live_price_from_ws = lambda *a, **kw: 60440.8
        bot.exchange = LaggedTickerEx(bid=60454.0, ask=60454.1)
        bot.close_position({'side': 'short', 'contracts': 0.001}, prefer_maker=True)
        self.assertEqual(len(orders_created), 1)
        self.assertTrue(orders_created[0][4].get('postOnly'))
        self.assertAlmostEqual(orders_created[0][3], 60440.7, places=1)

        # 场景2：平多(sell)，WS 实时价已涨至 60500.0，但 REST ticker 滞后停在 ask=60485.0 -> 必须钳制到 60500.1
        orders_created.clear()
        bot._live_price_from_ws = lambda *a, **kw: 60500.0
        bot.exchange = LaggedTickerEx(bid=60484.9, ask=60485.0)
        bot.close_position({'side': 'long', 'contracts': 0.001}, prefer_maker=True)
        self.assertEqual(len(orders_created), 1)
        self.assertTrue(orders_created[0][4].get('postOnly'))
        self.assertAlmostEqual(orders_created[0][3], 60500.1, places=1)


if __name__ == '__main__':
    unittest.main()
