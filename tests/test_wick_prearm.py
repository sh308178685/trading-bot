"""插针预挂单单元测试：wick prearm。

2026-10-26 09:46 案例：+0.59% 插针只持续几秒，20s 轮询采样不到 → 该激活没激活。
方案：未激活期间在交易所侧预挂 reduce-only 止盈方向条件单（last价触发、市价全平），
交易所 tick 级监听，零本地延迟。

覆盖：
- 目标价换算：short/long × 杠杆（保证金口径阈值 → 价格偏移）
- 首次部署 / 阈值价超步长重挂 / 仓位变化重挂 / 稳态不动
- 激活后清理 / 功能关闭清理 / 归属订单识别 / 异常 fail-open
"""

import importlib.util
import json
import sys
import threading
import time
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
spec = importlib.util.spec_from_file_location("martin_bot_wick_prearm_test", module_path)
martin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = martin
spec.loader.exec_module(martin)


class _State(martin.RuntimeState):
    pass


class FakeExchange:
    def __init__(self, contracts=0.0016, fail_place=False):
        self.contracts = contracts
        self.fail_place = fail_place
        self.placed = []
        self.canceled = []

    def get_active_position(self):
        return None

    def cancel_position_stop_loss(self, symbol, order_id=None, client_oid=None):
        self.canceled.append((order_id, client_oid))
        return {'id': order_id or 'x', 'status': 'canceled'}

    def place_position_take_profit(self, symbol, hold_side, trigger_price,
                                   trigger_type='last_price', execute_price=0.0,
                                   client_oid=None):
        if self.fail_place:
            raise RuntimeError('模拟下单失败')
        self.placed.append({
            'symbol': symbol, 'hold_side': hold_side, 'trigger_price': trigger_price,
            'trigger_type': trigger_type, 'execute_price': execute_price,
            'client_oid': client_oid,
        })
        return {'id': f'ord-{len(self.placed)}', 'clientOrderId': client_oid or ''}


def short_position(contracts=0.0016, entry=79510.10625, leverage=3):
    return {
        'side': 'short',
        'contracts': contracts,
        'entryPrice': entry,
        'leverage': leverage,
        'markPrice': entry,
    }


def make_bot(tmp=None, **attrs):
    bot = martin.MartinBot.__new__(martin.MartinBot)
    bot.symbol = "BTC/USDT:USDT"
    bot.leverage = 3
    bot.wick_prearm_enabled = True
    bot.wick_prearm_trigger_type = 'last_price'
    bot.wick_prearm_update_step_pct = 0.001
    bot.wick_prearm_phase2_only = True
    bot.action_lock = threading.RLock()
    bot.state_lock = threading.RLock()
    bot._exit_in_progress = threading.Event()
    bot.state = martin.RuntimeState(symbol=bot.symbol)
    bot.state.bot_state = 'IN_STRATEGY'
    bot.state.position_side = 'short'
    bot.state.activated = False
    bot.state.phase = 'PHASE2'
    bot._save_runtime_state = lambda: None
    bot._price_to_precision = lambda p: round(float(p), 1)
    bot._new_client_order_id = lambda: f't-martin-test-{int(time.time()*1000000)%100000}'
    bot._safe_float = martin.MartinBot._safe_float.__get__(bot)
    for k, v in attrs.items():
        setattr(bot, k, v)
    return bot


class TestTargetPrice(unittest.TestCase):
    def setUp(self):
        self.bot = make_bot()

    def test_short_target(self):
        # entry 79510, 阈值0.5%(保证金口径), 3x → 价格偏移0.1667% → 79377.4
        p = self.bot._wick_prearm_target_price(short_position(), 0.005)
        self.assertAlmostEqual(p, 79510.10625 * (1 - 0.005 / 3), places=6)

    def test_long_target(self):
        pos = short_position().copy(); pos['side'] = 'long'
        p = self.bot._wick_prearm_target_price(pos, 0.005)
        self.assertAlmostEqual(p, 79510.10625 * (1 + 0.005 / 3), places=6)

    def test_invalid_inputs(self):
        self.assertEqual(self.bot._wick_prearm_target_price(short_position(), 0.0), 0.0)
        self.assertEqual(self.bot._wick_prearm_target_price(short_position(), 0.15), 0.0)
        bad = short_position().copy(); bad['entryPrice'] = 0
        self.assertEqual(self.bot._wick_prearm_target_price(bad, 0.005), 0.0)


class TestEnsurePrearm(unittest.TestCase):
    def setUp(self):
        self.ex = FakeExchange()
        self.bot = make_bot()
        self.bot.exchange = self.ex
        self.bot.get_active_position = lambda: short_position()
        self.bot._POSITION_API_ERROR = object()

    def test_first_deploy(self):
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.assertEqual(len(self.ex.placed), 1)
        order = self.ex.placed[0]
        self.assertEqual(order['hold_side'], 'short')
        self.assertEqual(order['trigger_type'], 'last_price')
        self.assertAlmostEqual(order['trigger_price'], 79510.10625 * (1 - 0.0058 / 3), places=0)
        self.assertTrue(self.bot.state.wick_prearm_active)
        self.assertEqual(self.bot.state.wick_prearm_contracts, 0.0016)

    def test_stable_no_reorder(self):
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.bot._ensure_wick_prearm(short_position(), 0.0058)  # 完全一致
        self.bot._ensure_wick_prearm(short_position(), 0.00585)  # 阈值微变，价格步长内
        self.assertEqual(len(self.ex.placed), 1)
        self.assertEqual(len(self.ex.canceled), 0)

    def test_threshold_move_reorders(self):
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.bot._ensure_wick_prearm(short_position(), 0.0090)  # 阈值大变
        self.assertEqual(len(self.ex.placed), 2)
        self.assertEqual(len(self.ex.canceled), 1)
        self.assertAlmostEqual(self.ex.placed[1]['trigger_price'], 79510.10625 * (1 - 0.009 / 3), places=0)

    def test_position_grew_reorders(self):
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.bot.get_active_position = lambda: short_position(contracts=0.0024)
        self.bot._ensure_wick_prearm(short_position(contracts=0.0024), 0.0058)
        self.assertEqual(len(self.ex.placed), 2)
        self.assertEqual(self.bot.state.wick_prearm_contracts, 0.0024)

    def test_activated_skips(self):
        self.bot.state.activated = True
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.assertEqual(len(self.ex.placed), 0)

    def test_disabled_noop(self):
        self.bot.wick_prearm_enabled = False
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.assertEqual(len(self.ex.placed), 0)

    def test_phase1_new_position_skips_and_clears(self):
        # PHASE1 新趋势仓不预挂：保任移动止盈跟波段的能力
        self.bot.state.phase = 'PHASE1'
        self.bot.state.wick_prearm_active = True
        self.bot.state.wick_prearm_order_id = 'ord-stale'
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.assertEqual(len(self.ex.placed), 0)
        self.assertEqual(self.ex.canceled, [('ord-stale', None)])
        self.assertFalse(self.bot.state.wick_prearm_active)

    def test_phase1_restriction_off_places(self):
        self.bot.state.phase = 'PHASE1'
        self.bot.wick_prearm_phase2_only = False
        self.bot._ensure_wick_prearm(short_position(), 0.0058)
        self.assertEqual(len(self.ex.placed), 1)

    def test_place_failure_fail_open(self):
        self.ex.fail_place = True
        self.bot._ensure_wick_prearm(short_position(), 0.0058)  # 不应抛异常
        self.assertFalse(self.bot.state.wick_prearm_active)


class TestClearPrearm(unittest.TestCase):
    def setUp(self):
        self.ex = FakeExchange()
        self.bot = make_bot()
        self.bot.exchange = self.ex
        self.bot.state.wick_prearm_active = True
        self.bot.state.wick_prearm_order_id = 'ord-1'
        self.bot.state.wick_prearm_client_oid = 't-martin-abc'
        self.bot.state.wick_prearm_price = 79377.4
        self.bot.state.wick_prearm_contracts = 0.0016

    def test_clear_cancels_and_resets(self):
        self.assertTrue(self.bot._clear_wick_prearm(remote=True))
        self.assertEqual(self.ex.canceled, [('ord-1', 't-martin-abc')])
        self.assertFalse(self.bot.state.wick_prearm_active)
        self.assertEqual(self.bot.state.wick_prearm_order_id, '')
        self.assertEqual(self.bot.state.wick_prearm_price, 0.0)

    def test_clear_keeps_identity_on_cancel_failure(self):
        def boom(*a, **k):
            raise RuntimeError('网络炸了')
        self.ex.cancel_position_stop_loss = boom
        self.assertFalse(self.bot._clear_wick_prearm(remote=True))
        self.assertTrue(self.bot.state.wick_prearm_active)
        self.assertEqual(self.bot.state.wick_prearm_order_id, 'ord-1')

    def test_clear_noop_when_empty(self):
        fresh = make_bot()
        fresh.exchange = self.ex
        self.assertTrue(fresh._clear_wick_prearm(remote=True))
        self.assertEqual(len(self.ex.canceled), 0)


class TestOwnedExitOrder(unittest.TestCase):
    def test_prearm_order_is_owned(self):
        bot = make_bot()
        bot.exchange = FakeExchange()
        bot.state.wick_prearm_order_id = 'ord-9'
        bot.state.wick_prearm_client_oid = 't-martin-xyz'
        bot._is_owned_entry_order = lambda order: False
        bot._entry_order_identity = lambda order: (
            str(order.get('id', '')), str(order.get('clientOrderId', ''))
        )
        self.assertTrue(bot._is_owned_exit_order({'id': 'ord-9', 'clientOrderId': ''}))
        self.assertTrue(bot._is_owned_exit_order({'id': '', 'clientOrderId': 't-martin-xyz'}))
        self.assertFalse(bot._is_owned_exit_order({'id': 'foreign-1', 'clientOrderId': ''}))


class TestStatePersistence(unittest.TestCase):
    def test_runtime_roundtrip(self):
        bot = make_bot()
        bot.state.wick_prearm_active = True
        bot.state.wick_prearm_order_id = 'ord-7'
        bot.state.wick_prearm_client_oid = 't-martin-q'
        bot.state.wick_prearm_price = 79377.4
        bot.state.wick_prearm_contracts = 0.0016
        payload = {
            'wick_prearm_active': bot.state.wick_prearm_active,
            'wick_prearm_order_id': bot.state.wick_prearm_order_id,
            'wick_prearm_client_oid': bot.state.wick_prearm_client_oid,
            'wick_prearm_price': bot.state.wick_prearm_price,
            'wick_prearm_contracts': bot.state.wick_prearm_contracts,
        }
        restored = martin.RuntimeState(symbol='BTC/USDT:USDT', **{
            'wick_prearm_active': payload['wick_prearm_active'],
            'wick_prearm_order_id': payload['wick_prearm_order_id'],
            'wick_prearm_client_oid': payload['wick_prearm_client_oid'],
            'wick_prearm_price': payload['wick_prearm_price'],
            'wick_prearm_contracts': payload['wick_prearm_contracts'],
        })
        self.assertTrue(restored.wick_prearm_active)
        self.assertEqual(restored.wick_prearm_order_id, 'ord-7')


if __name__ == '__main__':
    unittest.main()
