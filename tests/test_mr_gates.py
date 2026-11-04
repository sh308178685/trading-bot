"""首仓入场过滤单元测试：均值回归突破闸 + ADX 变盘熔断。

场景（2026-10-19 早上实盘复现）：
- 均值回归空单：现价越过全部 VP 结构位（单边拉升）-> 拦截
- 均值回归多单：现价跌破全部 VP 结构位（单边下杀）-> 拦截（对称）
- 价格仍在 VP 区间内 -> 放行（不误伤正常高抛低吸）
- 趋势/其他市场状态 -> 不受限制；关闭开关 / 无数据 -> fail-open
- ADX 近 N 根快速抬升 ≥ 阈值 -> 均值回归首仓拦截
- ADX 平稳 / 抬升不足 / 序列过短 -> 放行；趋势状态不受熔断限制
"""

import importlib.util
import sys
import types
import unittest
from pathlib import Path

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
spec = importlib.util.spec_from_file_location("martin_bot_mr_gate_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)

MR_SHORT = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'SHORT'}
MR_LONG = {'market_state': 'RANGE_MEAN_REVERSION', 'signal': 'LONG'}
TREND_DOWN_SHORT = {'market_state': 'TREND_DOWN', 'signal': 'SHORT'}


def make_bot(**attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.mr_breakout_gate_enabled = True
    bot.adx_regime_shift_enabled = True
    bot.adx_regime_shift_rise_block = 10.0
    bot.adx_regime_shift_lookback_bars = 6
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


def make_sr(price, vp_levels, atr=250.0):
    return {
        'current_price': price,
        'atr': atr,
        'vp_levels': list(vp_levels),
        'resistance': [x for x in vp_levels if x > price],
        'support': [x for x in vp_levels if x < price],
    }


class MrBreakoutGateTest(unittest.TestCase):
    # 2026-10-19 08:30 实况：价 82108，VP 全部在下方 -> 空单应拦
    def test_price_above_all_vp_blocks_short(self):
        sr = make_sr(82108.0, [81024.58, 81197.74, 81370.89, 81544.05, 81717.21])
        r = make_bot()._mr_breakout_gate_check('short', MR_SHORT, sr)
        self.assertTrue(r['blocked'])

    def test_price_below_all_vp_blocks_long(self):
        sr = make_sr(79900.0, [80500.0, 81000.0, 81500.0])
        r = make_bot()._mr_breakout_gate_check('long', MR_LONG, sr)
        self.assertTrue(r['blocked'])

    # 2026-10-19 05:40 开仓时实况：价 81084，上方还有 VP 位 81159 -> 不误伤
    def test_price_inside_vp_range_allows(self):
        sr = make_sr(81084.0, [80637.9, 81159.55, 81310.46, 81763.19])
        r = make_bot()._mr_breakout_gate_check('short', MR_SHORT, sr)
        self.assertFalse(r['blocked'])

    def test_trend_signal_not_affected(self):
        sr = make_sr(82108.0, [81717.21])
        r = make_bot()._mr_breakout_gate_check('short', TREND_DOWN_SHORT, sr)
        self.assertFalse(r['blocked'])

    def test_disabled_allows(self):
        sr = make_sr(82108.0, [81717.21])
        r = make_bot(mr_breakout_gate_enabled=False)._mr_breakout_gate_check('short', MR_SHORT, sr)
        self.assertFalse(r['blocked'])

    def test_no_sr_fail_open(self):
        r = make_bot()._mr_breakout_gate_check('short', MR_SHORT, None)
        self.assertFalse(r['blocked'])

    def test_empty_vp_fail_open(self):
        sr = make_sr(82108.0, [])
        r = make_bot()._mr_breakout_gate_check('short', MR_SHORT, sr)
        self.assertFalse(r['blocked'])


class AdxRegimeShiftTest(unittest.TestCase):
    # 2026-10-19 实况：开仓时 ADX 17 平稳 -> 放行（该单确实拦不住）
    def test_flat_adx_allows(self):
        ctx = dict(MR_SHORT, adx_series=[16.2, 16.8, 17.0, 16.5, 17.2, 17.0, 17.0])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])

    # 06:00 后实况：ADX 17 -> 69 快速抬升 -> 拦截接刀空单
    def test_fast_rise_blocks(self):
        ctx = dict(MR_SHORT, adx_series=[17.0, 18.5, 22.0, 31.0, 45.0, 58.0, 69.1])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertTrue(r['blocked'])

    def test_moderate_rise_allows(self):
        ctx = dict(MR_SHORT, adx_series=[17.0, 17.5, 18.0, 18.2, 19.0, 19.5, 20.5])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])

    def test_short_series_fail_open(self):
        ctx = dict(MR_SHORT, adx_series=[17.0])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])

    def test_trend_signal_not_affected(self):
        ctx = dict(TREND_DOWN_SHORT, adx_series=[17.0, 18.5, 22.0, 31.0, 45.0, 58.0, 69.1])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])

    def test_disabled_allows(self):
        ctx = dict(MR_SHORT, adx_series=[17.0, 18.5, 22.0, 31.0, 45.0, 58.0, 69.1])
        r = make_bot(adx_regime_shift_enabled=False)._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])

    def test_high_adx_but_falling_allows(self):
        # ADX 已到高位但斜率放缓（抬升 < 阈值）-> 放行，等趋势衰竭后均值回归可进场
        ctx = dict(MR_SHORT, adx_series=[69.0, 66.0, 63.0, 61.0, 60.5, 60.2, 60.0])
        r = make_bot()._adx_regime_shift_check('short', ctx)
        self.assertFalse(r['blocked'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
