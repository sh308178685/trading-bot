"""2026-12-12 PHASE2 第6/7层间距与硬止损边界冲突回归测试。

覆盖场景：
1. PHASE2 间距深度倍数封顶在 1.25x（L4=1.80%、L5=2.25%、L6=2.25%、L7=2.25%），
   修复旧版 L6=2.70% 导致合法结构选价区间为负宽度的问题；
2. L7（及极端 ATR 回退场景）经 _enforce_layer_spacing 与 _build_add_order_plan
   严格收敛在 85% 硬止损护栏内侧，且完整通过 _is_add_order_plan_spacing_valid；
3. 空单对称分支（L6/L7 严格低于空单硬止损线）；
4. L2~L5 既有行为保持不变。
"""

import importlib.util
import math
import sys
import threading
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
spec = importlib.util.spec_from_file_location("martin_bot_phase2_spacing_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


def make_phase2_bot(side="long", layer=5, last_fill=46547.7, avg_price=48053.66):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.timeframe = "5m"
    bot.sr_timeframe = "1h"
    bot.sr_fallback_timeframes = ["4h", "1d", "3d"]
    bot.leverage = 3
    bot.max_loss_pct = 0.20
    bot.min_balance = 5.0
    bot.first_order_ratio = 0.04
    bot.phase1_first_order_ratio = 0.04
    bot.phase1_max_layers = 3
    bot.phase1_layer_multipliers = [1.0, 1.15, 1.35]
    bot.phase1_layer_min_gap_pct = 0.006
    bot.phase1_layer_min_gap_atr_multiplier = 1.2
    bot.phase1_layer_trigger_base_pct = 0.006
    bot.phase1_layer_trigger_atr_multiplier = 1.2
    bot.phase2_extra_layers = 4
    bot.phase2_layer_multipliers = [1.65, 2.0, 2.5, 3.1]
    bot.layer_multipliers = [1.0, 1.15, 1.35, 1.65, 2.0, 2.5, 3.1]
    bot._exit_in_progress = threading.Event()
    bot.phase2_layer_min_gap_pct = 0.018
    bot.phase2_layer_min_gap_atr_multiplier = 1.4
    bot.phase2_layer_trigger_base_pct = 0.02
    bot.phase2_layer_trigger_atr_multiplier = 1.5
    bot.phase_switch_layer = 4
    bot.phase_switch_loss_pct = 0.05
    bot.max_layers = 7
    bot.level_offset_pct = 0.0004
    bot.structure_max_layer_gap_pct = 0.032
    bot.add_layer_base_offset_pct = 0.01
    bot.order_margin_safety_ratio = 0.95
    bot.dynamic_target_avg_sizing_enabled = False
    bot.price_precision = 0.1

    bot.state = martin.RuntimeState(
        symbol="BTC/USDT:USDT",
        position_side=side,
        layer=layer,
        phase="PHASE2",
        entry_price=avg_price,
        initial_balance=560.0,
        last_fill_price=last_fill,
        last_fill_order_id="ord-prev",
        last_fill_price_source="trade_history",
    )

    bot._market = lambda: {"precision": {"price": 0.1}, "limits": {"amount": {"min": 0.0001}}}
    bot._price_to_precision = lambda p: round(math.floor((float(p) / 0.1) + 1e-12) * 0.1, 1)
    bot._amount_to_precision = lambda a: round(float(a), 4)
    bot._guard_verified_anchor_for_position = lambda pos: True
    bot._current_phase = lambda pos, current_price=None: "PHASE2"
    bot.get_balance_snapshot = lambda: {"equity": 560.0, "safe_tradable_margin": 400.0}
    return bot


class Phase2DeepLayerSpacingTests(unittest.TestCase):
    def test_phase2_spacing_scale_caps_at_1_25_for_l6_and_l7_without_changing_l4_l5(self):
        bot = make_phase2_bot()
        g4 = bot._gap_ratio(48000.0, 100.0, depth_scale=0.25, layer_num=4, phase="PHASE2", kind="spacing")
        g5 = bot._gap_ratio(47000.0, 100.0, depth_scale=0.25, layer_num=5, phase="PHASE2", kind="spacing")
        g6 = bot._gap_ratio(46500.0, 100.0, depth_scale=0.25, layer_num=6, phase="PHASE2", kind="spacing")
        g7 = bot._gap_ratio(45500.0, 100.0, depth_scale=0.25, layer_num=7, phase="PHASE2", kind="spacing")

        self.assertAlmostEqual(g4, 0.0180, places=6)
        self.assertAlmostEqual(g5, 0.0225, places=6)
        self.assertAlmostEqual(g6, 0.0225, places=6)
        self.assertAlmostEqual(g7, 0.0225, places=6)

    def test_l6_restores_positive_structure_window_on_c50_state(self):
        """复现 C50 第5层均价 48053.66、末次成交 46547.7：第6层应在 45330.6~45500.4 区间内可选中结构支撑。"""
        bot = make_phase2_bot(side="long", layer=5, last_fill=46547.7, avg_price=48053.66)
        bot.find_support_resistance = lambda timeframe=None: {
            "timeframe": str(timeframe or "4h"),
            "support": [46046.3, 45420.0, 41692.8],
            "resistance": [48164.0],
            "atr": 450.0,
        }
        price, _sr = bot._select_structure_entry_price(
            "long",
            layer_num=6,
            current_price=46500.0,
            avg_price=48053.66,
            phase="PHASE2",
        )
        self.assertIsNotNone(price)
        self.assertAlmostEqual(price, 45420.0 * 1.0004, places=2)
        hard_stop = 48053.66 * (1.0 - 0.20 / 3.0)
        self.assertGreater(price, hard_stop)

    def test_l7_never_placed_beyond_hard_stop_and_passes_spacing_validation(self):
        """复现 L6 成交后挂 L7：即使 L6 成交价为 45290.9（均价 47253.9，硬止损 44103.7），L7 仍落在硬止损内侧且通过校验。"""
        avg6 = 47253.91
        l6_fill = 45290.9
        hard_stop_l6 = avg6 * (1.0 - 0.20 / 3.0)  # 44103.65
        safe_bound_l6 = avg6 * (1.0 - (0.20 / 3.0) * 0.85)  # 44576.19

        bot = make_phase2_bot(side="long", layer=6, last_fill=l6_fill, avg_price=avg6)
        bot.find_support_resistance = lambda timeframe=None: {
            "timeframe": str(timeframe or "4h"),
            "support": [41692.8],
            "resistance": [48164.0],
            "atr": 500.0,
        }
        # 即使 5m ATR 异常放大（如 600$），ATR 回退也不能把 L7 压到硬止损之外
        bot._select_atr_entry_price = lambda side, layer_num, current_price, avg_price: 43200.0
        bot._extract_latest_atr = lambda **kw: (120.0, 45250.0)

        plan = bot._build_add_order_plan(
            7,
            45250.0,
            position={"side": "long", "entryPrice": avg6, "contracts": 0.0190},
        )
        self.assertIsNotNone(plan)
        self.assertGreater(plan["execute_price"], hard_stop_l6 + 400.0)
        self.assertAlmostEqual(plan["execute_price"], safe_bound_l6, delta=0.2)
        self.assertLess(plan["execute_price"], l6_fill)
        self.assertTrue(bot._is_add_order_plan_spacing_valid(plan))

    def test_short_l7_stays_strictly_inside_hard_stop_and_passes_spacing_validation(self):
        """空单对称校验：L6 成交后 L7 挂单价必须严格低于空单硬止损线并满足间距校验。"""
        avg6 = 47000.0
        l6_fill = 48950.0
        hard_stop_l6 = avg6 * (1.0 + 0.20 / 3.0)  # 50133.33
        safe_bound_l6 = avg6 * (1.0 + (0.20 / 3.0) * 0.85)  # 49663.33

        bot = make_phase2_bot(side="short", layer=6, last_fill=l6_fill, avg_price=avg6)
        bot.find_support_resistance = lambda timeframe=None: {
            "timeframe": str(timeframe or "4h"),
            "support": [45000.0],
            "resistance": [53000.0],
            "atr": 500.0,
        }
        bot._select_atr_entry_price = lambda side, layer_num, current_price, avg_price: 51500.0
        bot._extract_latest_atr = lambda **kw: (120.0, 49000.0)

        plan = bot._build_add_order_plan(
            7,
            49000.0,
            position={"side": "short", "entryPrice": avg6, "contracts": 0.0190},
        )
        self.assertIsNotNone(plan)
        self.assertLess(plan["execute_price"], hard_stop_l6 - 400.0)
        self.assertAlmostEqual(plan["execute_price"], safe_bound_l6, delta=0.2)
        self.assertGreater(plan["execute_price"], l6_fill)
        self.assertTrue(bot._is_add_order_plan_spacing_valid(plan))


if __name__ == "__main__":
    unittest.main()
