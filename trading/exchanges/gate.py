"""Gate.io USDT perpetual-futures adapter.

The strategy uses base-asset quantities while Gate's futures API uses contract
counts.  This adapter keeps that exchange-specific detail out of the strategy.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from copy import deepcopy
from decimal import Decimal, ROUND_DOWN
from typing import Any

import ccxt
import websockets

from trading.gate_submission_absence import (
    GateFuturesRest,
    submission_absence_confirmed,
    submission_deadline,
    submission_scope,
)

from .base import ExchangeAdapter


def _number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def _is_missing_auto_order_error(exc: Exception) -> bool:
    """Gate treats canceling an already-consumed auto order as error 1034."""
    if isinstance(exc, ccxt.OrderNotFound):
        return True
    if not isinstance(exc, ccxt.ExchangeError):
        return False

    message = str(exc or "")
    start = message.find("{")
    end = message.rfind("}")
    if start < 0 or end <= start:
        return False
    try:
        payload = json.loads(message[start : end + 1])
    except (TypeError, ValueError, json.JSONDecodeError):
        return False
    if not isinstance(payload, dict):
        return False
    return (
        str(payload.get("code") or "") == "1034"
        and str(payload.get("label") or "") == "AUTO_ORDER_NOT_FOUND"
    )


def _is_finished_order_lookup_error(exc: Exception) -> bool:
    """Return True only for Gate errors meaning the direct order view has expired."""
    if isinstance(exc, ccxt.OrderNotFound):
        return True
    if not isinstance(exc, (ccxt.InvalidOrder, ccxt.ExchangeError)):
        return False
    message = str(exc or "")
    start = message.find("{")
    end = message.rfind("}")
    if start < 0 or end <= start:
        return False
    try:
        payload = json.loads(message[start : end + 1])
    except (TypeError, ValueError, json.JSONDecodeError):
        return False
    label = str((payload or {}).get("label") or "").strip().upper()
    return label in {
        "ORDER_NOT_FOUND",
        "ORDER_CLOSED",
        "ORDER_CANCELLED",
        "ORDER_CANCELED",
        "ORDER_FINISHED",
    }


class GateWebSocketClient:
    """Gate USDT 合约公共行情 WebSocket 客户端（futures.tickers）。

    只订阅公共 ticker（last/mark 价），供 WS 实时风控（0.25s 级激活/止损检查）使用；
    私有通道不接入，仓位/挂单继续走 REST，与既有行为一致。
    接口对齐 BitgetWebSocketClient（enabled/start/stop/snapshot/is_fresh/get_ticker），
    ticker 负载同时携带 lastPr（Bitget 口径，bot 的 _live_price_from_ws 直接读）与 last。
    """

    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.enabled = bool(config.get("wsEnabled", False))
        self.symbol = str(config.get("symbol", "ETH/USDT:USDT"))
        self.inst_id = self.symbol.split(":")[0].replace("/", "_")
        self.fresh_seconds = float(config.get("wsFreshSeconds", 15))
        self.reconnect_delay = float(config.get("wsReconnectDelay", 3))
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._started = False
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._tasks: list[asyncio.Task[Any]] = []
        self._connection: Any = None
        self._url = f"wss://fx-ws.gateio.ws/v4/ws/{str(config.get('settleCoin', 'USDT')).lower()}"
        self._ticker: dict[str, dict[str, Any]] = {}
        self._status: dict[str, Any] = {
            "enabled": self.enabled,
            "transport": "websocket",
            "symbol": self.symbol,
            "inst_id": self.inst_id,
            "started": False,
            "public": self._make_channel_status(),
            "private": self._make_channel_status(),
        }

    def _make_channel_status(self) -> dict[str, Any]:
        return {
            "connected": False,
            "last_message_at": None,
            "last_pong_at": None,
            "last_error": None,
            "subscriptions": [],
            "reconnects": 0,
        }

    def start(self) -> None:
        if not self.enabled or self._started:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._thread_main, name="gate-ws", daemon=True)
        self._thread.start()
        self._started = True
        with self._lock:
            self._status["started"] = True

    def stop(self) -> None:
        if not self._started:
            return
        self._stop_event.set()
        if self._loop is not None:
            with contextlib.suppress(Exception):
                asyncio.run_coroutine_threadsafe(self._close_connection(), self._loop).result(timeout=5)
            for task in list(self._tasks):
                self._loop.call_soon_threadsafe(task.cancel)
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)
        self._thread = None
        self._loop = None
        self._tasks = []
        self._started = False
        with self._lock:
            self._status["started"] = False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return deepcopy(self._status)

    def is_fresh(self, channel: str) -> bool:
        chan = self.snapshot().get(channel, {})
        last_message = float(chan.get("last_message_at") or 0.0)
        if last_message <= 0:
            return False
        now = time.time()
        # 必须收到过真实业务推送且未超长静默，同时最近一次下行消息或服务端 Pong 在新鲜窗口内
        max_ticker_silence = max(self.fresh_seconds * 4.0, 60.0)
        if (now - last_message) > max_ticker_silence:
            return False
        last_inbound = max(last_message, float(chan.get("last_pong_at") or 0.0))
        return (now - last_inbound) <= self.fresh_seconds

    def get_ticker(self, inst_id: str) -> dict[str, Any] | None:
        with self._lock:
            payload = self._ticker.get(inst_id)
            return deepcopy(payload) if payload else None

    def _touch(self, channel: str = "public") -> None:
        with self._lock:
            self._status[channel]["last_message_at"] = time.time()

    def _set_channel_state(
        self,
        channel: str,
        connected: bool | None = None,
        last_error: str | None = None,
        bump_reconnect: bool = False,
    ) -> None:
        with self._lock:
            state = self._status[channel]
            if connected is not None:
                state["connected"] = connected
            if last_error is not None:
                state["last_error"] = last_error
            if bump_reconnect:
                state["reconnects"] = int(state.get("reconnects", 0)) + 1

    def _thread_main(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._tasks = [self._loop.create_task(self._connection_worker())]
        try:
            self._loop.run_forever()
        finally:
            with contextlib.suppress(Exception):
                self._loop.run_until_complete(self._close_connection())
                self._loop.run_until_complete(asyncio.sleep(0.05))
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            with contextlib.suppress(Exception):
                self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                self._loop.run_until_complete(asyncio.sleep(0.05))
            self._loop.close()

    async def _close_connection(self) -> None:
        if self._connection is not None:
            with contextlib.suppress(Exception):
                await self._connection.close()
            self._connection = None

    async def _connection_worker(self) -> None:
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(
                    self._url, ping_interval=None, close_timeout=5, open_timeout=10
                ) as websocket:
                    self._connection = websocket
                    self._set_channel_state("public", connected=True, bump_reconnect=True)
                    with self._lock:
                        self._status["public"]["last_error"] = None
                        self._status["public"]["connected_at"] = time.time()
                        self._status["public"]["subscriptions"] = [f"futures.tickers:{self.inst_id}"]
                    await self._subscribe(websocket)
                    tasks = [
                        asyncio.create_task(self._receive_messages(websocket)),
                        asyncio.create_task(self._ping_loop(websocket)),
                    ]
                    try:
                        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                        for task in done:
                            task.result()
                    finally:
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
            except Exception as exc:
                self._set_channel_state("public", last_error=str(exc))
            finally:
                self._connection = None
                with self._lock:
                    self._status["public"].update(
                        connected=False, last_message_at=None, last_pong_at=None,
                        subscriptions=[],
                    )
                    self._ticker.clear()

            if not self._stop_event.is_set():
                await asyncio.sleep(self.reconnect_delay)

    async def _receive_messages(self, websocket: Any) -> None:
        async for raw_message in websocket:
            if self._stop_event.is_set():
                break
            self._handle_raw_message(raw_message)

    async def _subscribe(self, websocket: Any) -> None:
        payload = {
            "time": int(time.time()),
            "channel": "futures.tickers",
            "event": "subscribe",
            "payload": [self.inst_id],
        }
        await websocket.send(json.dumps(payload))

    async def _ping_loop(self, websocket: Any) -> None:
        pong_timeout = max(self.fresh_seconds * 2.5, 35.0)
        while not self._stop_event.is_set():
            await asyncio.sleep(15)
            now = time.time()
            with self._lock:
                pub = self._status.get("public", {})
                last_inbound = max(
                    float(pub.get("last_message_at") or 0.0),
                    float(pub.get("last_pong_at") or 0.0),
                    float(pub.get("connected_at") or 0.0),
                )
            if last_inbound > 0 and (now - last_inbound) > pong_timeout:
                self._set_channel_state("public", connected=False, last_error="ws pong timeout")
                with contextlib.suppress(Exception):
                    await websocket.close()
                break
            await websocket.send(json.dumps({"time": int(now), "channel": "futures.ping"}))

    def _handle_raw_message(self, raw_message: Any) -> None:
        try:
            data = json.loads(raw_message)
        except (TypeError, ValueError):
            return
        channel = str(data.get("channel") or "")
        if channel == "futures.pong":
            with self._lock:
                self._status["public"]["last_pong_at"] = time.time()
            return
        if channel != "futures.tickers":
            return
        event = str(data.get("event") or "")
        result = data.get("result")
        if event not in ("update", "subscribe"):
            return
        rows = result if isinstance(result, list) else [result]
        for row in rows:
            if not isinstance(row, dict):
                continue
            contract = str(row.get("contract") or "")
            if not contract:
                continue
            last = _number(row.get("last"))
            ticker = {
                "instId": contract,
                "lastPr": last,
                "last": last,
                "markPx": _number(row.get("mark_price")),
                "fundingRate": _number(row.get("funding_rate")),
                "changePct": _number(row.get("change_percentage")),
            }
            with self._lock:
                self._ticker[contract] = ticker
        self._touch("public")


class GateExchangeAdapter(ExchangeAdapter):
    """REST adapter for Gate API v4 USDT perpetual futures."""

    _supports_position_hint = True
    supports_confirmed_stops = True

    def __init__(self, config: dict[str, Any]):
        super().__init__(config)
        self.symbol = str(config.get("symbol", "ETH/USDT:USDT"))
        # Gate v4 path parameters are lowercase (``/futures/usdt/...``).
        self.settle = str(config.get("settleCoin", "USDT")).lower()
        self.margin_mode = str(config.get("marginMode", "cross")).lower()
        if self.margin_mode == "crossed":
            self.margin_mode = "cross"
        self.rest = self._create_rest_client()
        self._markets: dict[str, dict[str, Any]] = {}
        self._submission_absence_observations: dict = {}
        # WS 公共行情（futures.tickers）：wsEnabled 开启时自动启动，供实时风控用
        self.inst_id = self.symbol.split(":")[0].replace("/", "_")
        self.ws = GateWebSocketClient(config)
        if self.ws.enabled:
            self.ws.start()

    def start(self) -> None:
        self.ws.start()

    def stop(self) -> None:
        self.ws.stop()

    @property
    def name(self) -> str:
        return "Gate.io"

    def __getattr__(self, name: str) -> Any:
        return getattr(self.rest, name)

    def _create_rest_client(self) -> ccxt.gate:
        client = GateFuturesRest({
            "apiKey": self.config.get("apiKey", ""),
            "secret": self.config.get("secretKey", self.config.get("secret", "")),
            "enableRateLimit": True,
            "options": {"defaultType": self.config.get("defaultType", "swap"), "defaultMarginMode": self.margin_mode},
        })
        if self.config.get("sandbox", True):
            client.set_sandbox_mode(True)
            # Gate's documented testnet REST host.  CCXT 4.4.92 still points
            # futures requests at the retired fx-api-testnet.gateio.ws host.
            testnet_url = "https://api-testnet.gateapi.io/api/v4"
            client.urls["api"]["public"]["futures"] = testnet_url
            client.urls["api"]["private"]["futures"] = testnet_url
        # Required by current Gate futures API versions for consistent size parsing.
        client.headers["X-Gate-Size-Decimal"] = "1"
        return client

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.rest.close()

    def ws_status(self) -> dict[str, Any]:
        status = self.ws.snapshot()
        status["exchange"] = self.name
        return status

    def load_markets(self, reload: bool = False, params: dict[str, Any] | None = None):
        if reload or not self.rest.markets:
            rows = self.rest.publicFuturesGetSettleContracts({"settle": self.settle, **(params or {})})
            self.rest.set_markets([self.rest.parse_contract_market(row, self.settle) for row in rows])
        if reload:
            self._markets.clear()
        return {symbol: self.market(symbol) for symbol in self.rest.markets}

    def market(self, symbol: str) -> dict[str, Any]:
        if symbol not in self._markets:
            raw = deepcopy(self.rest.market(symbol))
            contract_size = _number(raw.get("contractSize"), 1.0)
            # Strategy quantities are base units, not Gate contract counts.
            raw["precision"]["amount"] = _number(raw["precision"].get("amount"), 1.0) * contract_size
            raw["limits"]["amount"] = {
                key: (_number(value) * contract_size if value is not None else None)
                for key, value in raw["limits"].get("amount", {}).items()
            }
            raw["baseAmountContractSize"] = contract_size
            self._markets[symbol] = raw
        return self._markets[symbol]

    def _contract_size(self, symbol: str) -> float:
        return _number(self.market(symbol).get("baseAmountContractSize"), 1.0)

    def _contracts(self, symbol: str, amount: float) -> float:
        size = self._contract_size(symbol)
        if size <= 0:
            raise ValueError(f"Invalid Gate contract size for {symbol}")
        return float((Decimal(str(amount)) / Decimal(str(size))).to_integral_value(rounding=ROUND_DOWN))

    def _base_amount(self, symbol: str, contracts: Any) -> float:
        return abs(_number(contracts)) * self._contract_size(symbol)

    def amount_to_precision(self, symbol: str, amount: float) -> str:
        contracts = self._contracts(symbol, amount)
        return format(Decimal(str(contracts)) * Decimal(str(self._contract_size(symbol))), "f")

    def price_to_precision(self, symbol: str, price: float) -> str:
        return self.rest.price_to_precision(symbol, price)

    def set_leverage(self, leverage: int, symbol: str, params: dict[str, Any] | None = None):
        """Set leverage with Gate API v4's explicit cross-margin fields."""
        self.load_markets()
        market = self.rest.market(symbol)
        request: dict[str, Any] = {
            "settle": market["settleId"],
            "contract": market["id"],
        }
        if self.margin_mode == "cross":
            # Gate requires leverage=0 together with cross_leverage_limit.
            request.update({"leverage": "0", "cross_leverage_limit": str(leverage)})
        else:
            request["leverage"] = str(leverage)
        # ``marginMode`` is not an API parameter and makes Gate testnet return
        # a misleading INTERNAL error when it is passed through CCXT.
        request.update({key: value for key, value in (params or {}).items() if key == "pid"})
        return self.rest.privateFuturesPostSettlePositionsContractLeverage(request)

    def fetch_balance(self, params: dict[str, Any] | None = None):
        return self.rest.fetch_balance({"type": "swap", "settle": self.settle, **(params or {})})

    def fetch_positions(self, symbols: list[str] | None = None, params: dict[str, Any] | None = None):
        rows = self.rest.fetch_positions(symbols or [self.symbol], {"settle": self.settle, **(params or {})})
        result = []
        for row in rows:
            symbol = row.get("symbol") or self.symbol
            if symbol not in self.rest.markets:
                continue
            item = dict(row)
            item["contracts"] = self._base_amount(symbol, row.get("contracts"))
            entry, mark, pnl = _number(row.get("entryPrice")), _number(row.get("markPrice")), _number(row.get("unrealizedPnl"))
            margin = _number(row.get("collateral"))
            if margin > 0:
                item["percentage"] = pnl / margin * 100
            elif entry > 0 and mark > 0:
                direction = -1 if str(row.get("side", "")).lower() == "short" else 1
                item["percentage"] = direction * (mark - entry) / entry * _number(row.get("leverage"), 1) * 100
            result.append(item)
        return result

    def _map_order(self, row: dict[str, Any]) -> dict[str, Any]:
        item = dict(row)
        symbol = item.get("symbol") or self.symbol
        for field in ("amount", "filled", "remaining"):
            if item.get(field) is not None:
                item[field] = self._base_amount(symbol, item[field])
        info = item.get("info") or {}
        initial = info.get("initial") if isinstance(info.get("initial"), dict) else {}
        item["clientOrderId"] = self._order_client_identity(item)
        if item.get("reduceOnly") is None:
            if "is_reduce_only" in initial:
                item["reduceOnly"] = bool(initial.get("is_reduce_only"))
            elif "reduce_only" in initial:
                item["reduceOnly"] = bool(initial.get("reduce_only"))
            elif "is_close" in info and bool(info.get("is_close")):
                item["reduceOnly"] = True
            elif "close_size" in info and abs(_number(info.get("close_size"))) > 0:
                item["reduceOnly"] = True
        if item.get("triggerPrice") is not None or info.get("trigger"):
            item["type"] = "trigger"
            item["triggerOrderId"] = str(item.get("id") or info.get("id") or "")
            # Gate's trade_id is the ordinary order created after an auto order
            # triggers. me_order_id is a different TP/SL relationship and must
            # never be used as an entry-fill identity.
            execution_order_id = str(
                info.get("trade_id_string") or info.get("trade_id") or ""
            ).strip()
            if execution_order_id and execution_order_id != "0":
                item["triggerExecutionOrderId"] = execution_order_id
            related_order_id = str(
                info.get("me_order_id_string") or info.get("me_order_id") or ""
            ).strip()
            if related_order_id and related_order_id != "0":
                item["relatedOrderId"] = related_order_id
        return item

    def fetch_open_orders(self, symbol: str | None = None, since: int | None = None, limit: int | None = None, params: dict[str, Any] | None = None):
        options = {"settle": self.settle, **(params or {})}
        regular = self.rest.fetch_open_orders(symbol or self.symbol, since, limit, options)
        trigger = self.rest.fetch_open_orders(symbol or self.symbol, since, limit, {**options, "trigger": True})
        return [self._map_order(row) for row in regular + trigger]

    def create_order(self, symbol: str, type: str, side: str, amount: float, price: float | None = None, params: dict[str, Any] | None = None):
        options = {"settle": self.settle, "marginMode": self.margin_mode}
        options.update(params or {})
        return self._map_order(self.rest.create_order(symbol, type, side, self._contracts(symbol, amount), price, options))

    def prepare_submission(self, intent: dict[str, Any], *, conditional: bool, symbol: str) -> None:
        """Bind the saved intent to this contract, credential, and expiry before its POST."""
        scope = submission_scope(self, intent, conditional=conditional, symbol=symbol)
        if scope is not None:
            intent["gate_submission"] = scope

    def submission_deadline(self, intent: dict[str, Any]):
        return submission_deadline(self.rest, intent)

    def submission_absence_confirmed(self, intent: dict[str, Any], *, conditional: bool, symbol: str) -> bool:
        return submission_absence_confirmed(self, intent, conditional=conditional, symbol=symbol)

    def cancel_all_orders(self, symbol: str | None = None, params: dict[str, Any] | None = None):
        options = {"settle": self.settle, **(params or {})}
        normal = self.rest.cancel_all_orders(symbol or self.symbol, options)
        trigger = self.rest.cancel_all_orders(symbol or self.symbol, {**options, "trigger": True})
        return normal + trigger

    def cancel_orders(self, orders: list[dict[str, Any]], symbol: str | None = None):
        return [
            self._map_order(
                self.rest.cancel_order(
                    str(order["id"]),
                    symbol or self.symbol,
                    {"settle": self.settle, "trigger": order.get("type") == "trigger"},
                )
            )
            for order in orders if order.get("id")
        ]

    def fetch_order(self, id: str, symbol: str | None = None, params: dict[str, Any] | None = None):
        return self._map_order(self.rest.fetch_order(id, symbol or self.symbol, {"settle": self.settle, **(params or {})}))

    def fetch_order_authoritative(self, id: str, symbol: str | None = None):
        """Fetch a regular or auto order, including Gate's finished views."""
        resolved_symbol = symbol or self.symbol
        expected_id = str(id)
        direct_error: Exception | None = None

        # Auto-order IDs only exist in Gate's price-order endpoint.  Query both
        # namespaces explicitly; never guess that a missing regular ID was canceled.
        for trigger in (False, True):
            try:
                return self.fetch_order(
                    expected_id,
                    resolved_symbol,
                    {"trigger": True} if trigger else None,
                )
            except ccxt.ExchangeError as exc:
                recoverable = (
                    _is_finished_order_lookup_error(exc)
                    or (trigger and _is_missing_auto_order_error(exc))
                )
                if not recoverable:
                    raise
                if direct_error is None:
                    direct_error = exc

        for trigger in (False, True):
            rows = self.rest.fetch_closed_orders(
                resolved_symbol,
                None,
                100,
                {
                    "settle": self.settle,
                    **({"trigger": True} if trigger else {}),
                },
            ) or []
            for row in rows:
                info = row.get("info") or {}
                row_id = str(
                    row.get("id")
                    or row.get("orderId")
                    or info.get("id")
                    or ""
                )
                if row_id == expected_id:
                    return self._map_order(row)
        if direct_error is not None:
            raise direct_error
        raise ccxt.OrderNotFound(f"Gate order {expected_id} was not found")

    @staticmethod
    def _order_client_identity(row: dict[str, Any]) -> str:
        info = row.get("info") or {}
        initial = info.get("initial") if isinstance(info.get("initial"), dict) else {}
        fields = (row.get("clientOrderId"), initial.get("text"), info.get("text"), info.get("clientOrderId"))
        values = [str(value).strip() for value in fields if value]
        custom = {value for value in values if value.startswith("t-")}
        if len(custom) > 1:
            return ""
        return next(iter(custom)) if custom else next(iter(values), "")

    def _find_order_by_client_identity(
        self,
        rows: list[dict[str, Any]],
        expected_client_oid: str,
    ) -> dict[str, Any] | None:
        for row in rows:
            if self._order_client_identity(row) == expected_client_oid:
                return self._map_order(row)
        return None

    def fetch_order_by_client_id_authoritative(
        self,
        client_oid: str,
        symbol: str | None = None,
    ):
        """Resolve Gate's ``text`` client identity to its server order ID."""
        resolved_symbol = symbol or self.symbol
        expected_client_oid = str(client_oid or "").strip()
        if not expected_client_oid:
            raise ValueError("client_oid is required")
        direct_error: Exception | None = None
        try:
            direct = self.fetch_order(
                expected_client_oid,
                resolved_symbol,
                {"clientOrderId": expected_client_oid},
            )
            if self._order_client_identity(direct) == expected_client_oid:
                return direct
        except ccxt.ExchangeError as exc:
            if not _is_finished_order_lookup_error(exc):
                raise
            direct_error = exc

        matched = self._find_order_by_client_identity(
            self.fetch_open_orders(resolved_symbol) or [],
            expected_client_oid,
        )
        if matched is not None:
            return matched

        for trigger in (False, True):
            rows = self.rest.fetch_closed_orders(
                resolved_symbol,
                None,
                100,
                {
                    "settle": self.settle,
                    **({"trigger": True} if trigger else {}),
                },
            ) or []
            matched = self._find_order_by_client_identity(
                rows,
                expected_client_oid,
            )
            if matched is not None:
                return matched
        if isinstance(direct_error, ccxt.OrderNotFound):
            raise direct_error
        raise ccxt.OrderNotFound(
            f"Gate client order {expected_client_oid} was not found"
        ) from direct_error

    def create_trigger_order(self, symbol: str, side: str, amount: float, trigger_price: float, price: float | None = None, trigger_type: str = "mark_price", order_type: str = "limit", params: dict[str, Any] | None = None, trigger_direction: str = "stop") -> dict[str, Any]:
        # trigger_direction: "stop" -> stopLossPrice（止损方向触发）；
        # "take_profit" -> takeProfitPrice（止盈方向触发：buy 在价格≤触发价时触发，sell 在价格≥触发价时触发）
        options = {"settle": self.settle, "price_type": {"last_price": 0, "mark_price": 1, "index_price": 2}.get(trigger_type, 1)}
        options.update(params or {})
        unified_client_oid = options.pop("clientOrderId", "")
        legacy_client_oid = options.pop("clientOid", "")
        client_oid = str(
            unified_client_oid
            or legacy_client_oid
            or options.get("text")
            or ""
        ).strip()
        if client_oid:
            # CCXT 4.4.92 leaves this at the request root. Gate's futures
            # FuturesPriceTriggeredOrder schema requires ``initial.text``.
            options["text"] = client_oid
        self.rest.load_unified_status()
        market = self.rest.market(symbol)
        trigger_param = (
            {"takeProfitPrice": trigger_price}
            if str(trigger_direction).lower() in {"take_profit", "takeprofit", "tp"}
            else {"stopLossPrice": trigger_price}
        )
        request = self.rest.create_order_request(
            symbol,
            order_type,
            side,
            self._contracts(symbol, amount),
            price,
            {**options, **trigger_param},
        )
        initial = request.get("initial")
        if not isinstance(initial, dict):
            raise RuntimeError("Gate trigger order request is missing initial payload")
        request["initial"] = dict(initial)
        root_text = request.pop("text", "")
        root_client_oid = request.pop("clientOrderId", "")
        root_legacy_client_oid = request.pop("clientOid", "")
        request_text = str(
            root_text
            or root_client_oid
            or root_legacy_client_oid
            or client_oid
            or ""
        ).strip()
        if request_text:
            request["initial"]["text"] = request_text
        response = self.rest.privateFuturesPostSettlePriceOrders(request)
        mapped = self._map_order(self.rest.parse_order(response, market))
        mapped["type"] = "trigger"
        mapped.setdefault("triggerPrice", trigger_price)
        mapped.setdefault("amount", amount)
        mapped.setdefault("side", side)
        mapped.setdefault("price", price)
        if mapped.get("reduceOnly") is None and "reduceOnly" in options:
            mapped["reduceOnly"] = bool(options.get("reduceOnly"))
        # A direct acknowledgement with a server ID belongs to this exact POST.
        # A later open-order list cannot infer ownership from the generic "api" tag.
        if client_oid and (not mapped.get("clientOrderId") or
                           (mapped.get("id") and mapped["clientOrderId"] == "api")):
            mapped["clientOrderId"] = client_oid
        return mapped

    def place_position_take_profit(self, symbol: str, hold_side: str, trigger_price: float, trigger_type: str = "last_price", execute_price: float | None = 0.0, client_oid: str | None = None) -> dict[str, Any]:
        """持仓止盈方向的条件单（reduce-only，触发后市价平仓）。

        short 持仓 -> buy 触发价低于现价（价格 ≤ 触发价时触发）；
        long 持仓 -> sell 触发价高于现价（价格 ≥ 触发价时触发）。
        用于插针预挂：交易所侧 tick 级监听，不依赖本地轮询。
        """
        positions = self.fetch_positions([symbol])
        position = next((row for row in positions if _number(row.get("contracts")) > 0 and row.get("side") == hold_side), None)
        if not position:
            raise RuntimeError("Cannot place Gate take profit without an active position")
        side = "sell" if hold_side == "long" else "buy"
        options: dict[str, Any] = {"reduceOnly": True}
        if client_oid:
            options["clientOrderId"] = client_oid
        return self.create_trigger_order(symbol, side, _number(position["contracts"]), trigger_price, execute_price or None, trigger_type, "market" if not execute_price else "limit", options, trigger_direction="take_profit")

    def place_position_stop_loss(self, symbol: str, hold_side: str, trigger_price: float, trigger_type: str = "mark_price", execute_price: float | None = 0.0, client_oid: str | None = None, position: dict[str, Any] | None = None) -> dict[str, Any]:
        resolved_pos = (
            position
            if isinstance(position, dict)
            and _number(position.get("contracts")) > 0
            and str(position.get("side") or "").lower() == str(hold_side or "").lower()
            else None
        )
        if resolved_pos is None:
            positions = self.fetch_positions([symbol])
            resolved_pos = next((row for row in positions if _number(row.get("contracts")) > 0 and row.get("side") == hold_side), None)
        if not resolved_pos:
            raise RuntimeError("Cannot place Gate stop loss without an active position")
        side = "sell" if hold_side == "long" else "buy"
        options: dict[str, Any] = {"reduceOnly": True}
        if client_oid:
            options["clientOrderId"] = client_oid
        return self.create_trigger_order(symbol, side, _number(resolved_pos["contracts"]), trigger_price, execute_price or None, trigger_type, "market" if not execute_price else "limit", options)

    def modify_tpsl_order(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        # The strategy already cancels and recreates on modification failure. Gate's amend endpoint has a
        # different payload shape, so fail explicitly to take that safe, tested path.
        raise NotImplementedError("Gate conditional orders are replaced by cancel-and-recreate")

    def cancel_position_stop_loss(self, symbol: str | None = None, order_id: str | None = None, client_oid: str | None = None) -> dict[str, Any]:
        if not order_id:
            if client_oid:
                raise RuntimeError("Gate requires order_id to cancel a position stop loss")
            return {}
        try:
            return self.rest.cancel_order(
                order_id,
                symbol or self.symbol,
                {"settle": self.settle, "trigger": True},
            )
        except ccxt.ExchangeError as exc:
            if not _is_missing_auto_order_error(exc):
                raise
            # 保护单已成交或被 Gate 自动删除时，远端已达到“订单不存在”的
            # 目标状态。将精确的 1034 响应转换为幂等撤销成功。
            return {
                "id": order_id,
                "clientOrderId": client_oid or "",
                "status": "canceled",
                "alreadyAbsent": True,
                "info": {
                    "code": "1034",
                    "label": "AUTO_ORDER_NOT_FOUND",
                },
            }

    def fetch_ticker(self, symbol: str, params: dict[str, Any] | None = None):
        return self.rest.fetch_ticker(symbol, {"settle": self.settle, **(params or {})})

    def fetch_ohlcv(self, symbol: str, timeframe: str = "1m", since: int | None = None, limit: int | None = None, params: dict[str, Any] | None = None):
        return self.rest.fetch_ohlcv(symbol, timeframe, since, limit, {"settle": self.settle, **(params or {})})

    def fetch_my_trades(self, symbol: str | None = None, since: int | None = None, limit: int | None = None, params: dict[str, Any] | None = None):
        rows = self.rest.fetch_my_trades(symbol or self.symbol, since, limit, {"settle": self.settle, **(params or {})})
        return [self._map_order(row) for row in rows]

    def fetch_ledger(self, code: str | None = None, since: int | None = None, limit: int | None = None, params: dict[str, Any] | None = None):
        return self.rest.fetch_ledger(code, since, limit, {"settle": self.settle, **(params or {})})
