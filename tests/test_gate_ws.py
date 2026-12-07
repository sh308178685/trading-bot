"""Gate WebSocket 客户端单元测试（消息解析 / 状态机 / 接口对齐）。

不连真实网络：直接喂 futures.tickers 原始负载给 _handle_raw_message，
验证 bot 侧 _live_price_from_ws 依赖的 lastPr 字段、freshness 语义、
pong/sub 处理与重连状态标记。
"""

import asyncio
import importlib
import sys
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

# 其他测试文件会注册无 __path__ 的桩包；这里确保拿到真实包结构，
# 否则 `from .base import` 相对导入在直接加载 gate.py 时失败
for _name in ("trading", "trading.exchanges"):
    _mod = sys.modules.get(_name)
    if _mod is None or not getattr(_mod, "__path__", None):
        sys.modules.pop(_name, None)
        sys.modules[_name] = importlib.import_module(_name)

from trading.exchanges import gate as gate_mod

GateWebSocketClient = gate_mod.GateWebSocketClient


def make_client(**config):
    cfg = {"wsEnabled": True, "symbol": "BTC/USDT:USDT", "settleCoin": "USDT"}
    cfg.update(config)
    return GateWebSocketClient(cfg)


TICKER_UPDATE = (
    '{"time":1761488000,"channel":"futures.tickers","event":"update",'
    '"result":{"contract":"BTC_USDT","last":"79353.6","mark_price":"79360.1",'
    '"index_price":"79358.0","change_percentage":"-1.23",'
    '"funding_rate":"0.0001","funding_next_apply":1761494400}}'
)


class TestParsing(unittest.TestCase):
    def setUp(self):
        self.c = make_client()
        self.assertEqual(self.c.inst_id, "BTC_USDT")

    def test_ticker_update_parsed(self):
        self.c._handle_raw_message(TICKER_UPDATE)
        t = self.c.get_ticker("BTC_USDT")
        self.assertIsNotNone(t)
        self.assertAlmostEqual(t["lastPr"], 79353.6)
        self.assertAlmostEqual(t["last"], 79353.6)
        self.assertAlmostEqual(t["markPx"], 79360.1)

    def test_result_list_payload(self):
        raw = '{"channel":"futures.tickers","event":"update","result":[' \
              '{"contract":"BTC_USDT","last":"79001.0","mark_price":"79005.0"}]}'
        self.c._handle_raw_message(raw)
        t = self.c.get_ticker("BTC_USDT")
        self.assertAlmostEqual(t["lastPr"], 79001.0)

    def test_other_contract_ignored(self):
        raw = '{"channel":"futures.tickers","event":"update",' \
              '"result":{"contract":"ETH_USDT","last":"3000.0"}}'
        self.c._handle_raw_message(raw)
        self.assertIsNone(self.c.get_ticker("BTC_USDT"))

    def test_pong_updates_status_not_ticker(self):
        self.c._handle_raw_message('{"channel":"futures.pong"}')
        snap = self.c.snapshot()
        self.assertIsNotNone(snap["public"]["last_pong_at"])
        self.assertIsNone(self.c.get_ticker("BTC_USDT"))

    def test_garbage_ignored(self):
        self.c._handle_raw_message("not json")
        self.c._handle_raw_message('{"channel":"futures.book","event":"update","result":{}}')
        self.assertIsNone(self.c.get_ticker("BTC_USDT"))


class TestConnectionLifecycle(unittest.IsolatedAsyncioTestCase):
    async def exercise_reconnect(self, failure):
        client = make_client(wsReconnectDelay=0)
        second_connected = asyncio.Event()

        async def first_stream():
            yield TICKER_UPDATE
            if failure == "receive":
                raise ConnectionError("receiver lost connection")
            if failure == "ping":
                await asyncio.Future()

        async def second_stream():
            second_connected.set()
            await asyncio.Future()
            yield TICKER_UPDATE

        def connection(stream):
            socket = mock.AsyncMock()
            socket.__aiter__.side_effect = stream
            cm = mock.MagicMock()
            cm.__aenter__.return_value = socket
            return cm

        first, second = connection(first_stream), connection(second_stream)
        original_ping_loop = client._ping_loop

        async def ping_loop(socket):
            if failure == "ping" and socket is first.__aenter__.return_value:
                raise ConnectionError("heartbeat send failed")
            await original_ping_loop(socket)

        with mock.patch.object(client, "_ping_loop", side_effect=ping_loop), mock.patch.object(
            gate_mod.websockets, "connect", side_effect=[first, second]
        ) as connect:
            worker = asyncio.create_task(client._connection_worker())
            try:
                await asyncio.wait_for(second_connected.wait(), timeout=2)
                self.assertEqual(connect.call_count, 2)
                self.assertEqual(client.snapshot()["public"]["reconnects"], 2)
                self.assertFalse(client.is_fresh("public"))
                self.assertIsNone(client.get_ticker(client.inst_id))
                second.__aenter__.return_value.send.assert_awaited_once()
            finally:
                worker.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await worker
            self.assertEqual(connect.call_count, 2)
            self.assertFalse(client.snapshot()["public"]["connected"])

    async def test_clean_peer_close_reconnects(self):
        await self.exercise_reconnect("clean")

    async def test_broken_receive_reconnects(self):
        await self.exercise_reconnect("receive")

    async def test_broken_heartbeat_reconnects_while_receive_waits(self):
        await self.exercise_reconnect("ping")

    async def test_normal_stop_does_not_reconnect(self):
        client = make_client(wsReconnectDelay=0)

        async def stream():
            client._stop_event.set()
            yield TICKER_UPDATE

        socket = mock.AsyncMock()
        socket.__aiter__.side_effect = stream
        cm = mock.MagicMock()
        cm.__aenter__.return_value = socket
        with mock.patch.object(gate_mod.websockets, "connect", return_value=cm) as connect:
            await asyncio.wait_for(client._connection_worker(), timeout=2)
        connect.assert_called_once()
        self.assertFalse(client.snapshot()["public"]["connected"])


class TestFreshness(unittest.TestCase):
    def test_fresh_after_message(self):
        c = make_client()
        self.assertFalse(c.is_fresh("public"))
        c._handle_raw_message(TICKER_UPDATE)
        self.assertTrue(c.is_fresh("public"))

    def test_stale_after_window(self):
        c = make_client(wsFreshSeconds=0.05)
        c._handle_raw_message(TICKER_UPDATE)
        time.sleep(0.1)
        self.assertFalse(c.is_fresh("public"))


class TestDisabled(unittest.TestCase):
    def test_disabled_client_noop_start(self):
        c = make_client(wsEnabled=False)
        self.assertFalse(c.enabled)
        c.start()  # 不应启动线程
        self.assertFalse(c._started)
        self.assertFalse(c.snapshot()["started"])


class TestBotInterfaceAlignment(unittest.TestCase):
    """bot 的 _live_price_from_ws 依赖：exchange.ws.enabled/is_fresh/get_ticker + lastPr"""

    def test_interface_shape(self):
        c = make_client()
        for attr in ("enabled", "start", "stop", "snapshot", "is_fresh", "get_ticker"):
            self.assertTrue(hasattr(c, attr))
        c._handle_raw_message(TICKER_UPDATE)
        ticker = c.get_ticker(c.inst_id)
        self.assertIn("lastPr", ticker)
        snap = c.snapshot()
        self.assertIn("public", snap)
        self.assertIn("private", snap)
        self.assertEqual(snap["inst_id"], "BTC_USDT")


if __name__ == "__main__":
    unittest.main()
