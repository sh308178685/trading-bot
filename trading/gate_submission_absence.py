"""Gate futures request expiry and conservative lost-acknowledgement recovery."""

from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from math import ceil, floor, isfinite
import re
import time

import ccxt


SIGN_WITHIN = 30
# Gate authenticates every signed request against a 60-second clock window.
AUTH_WINDOW = 60
VISIBILITY_DELAY = 30
RESCAN_DELAY = 8
# After the recent order-history window, prove no remaining order or fill instead.
RECENT_ORDER_HISTORY = 420
TRADE_QUERY_WINDOW = 86_400
MAX_TRADE_LOOKBACK = 30 * TRADE_QUERY_WINDOW
PAGE_SIZE = 100
MAX_PAGES = 20
_CLIENT_ID = re.compile(r"t-[A-Za-z0-9_.-]{1,28}\Z")
_active_submission = ContextVar("gate_active_submission", default=None)


class GateFuturesRest(ccxt.gate):
    def sign(self, path, api=(), method="GET", params=None, headers=None, body=None):
        params = params if params is not None else {}
        signed = super().sign(path, api, method, params, headers, body)
        active = _active_submission.get()
        if active is not None and active[0] is self and method == "POST":
            _, scope, state = active
            expected = "{settle}/price_orders" if scope["conditional"] else "{settle}/orders"
            payload = params.get("initial") if scope["conditional"] else params
            timestamp = int(signed["headers"]["Timestamp"])
            if (state["signed"] or tuple(api[:2]) != ("private", "futures")
                    or path != expected or not isinstance(payload, dict)
                    or payload.get("text") != scope["client_oid"]
                    or payload.get("contract") != scope["contract"]
                    or params.get("settle") != scope["settle"]
                    or _direction(payload) != scope["side"]
                    or not scope["earliest_signature"] <= timestamp <= scope["last_signature"]
                    or sha256(signed["headers"]["KEY"].encode()).hexdigest() != scope["key_digest"]
                    or not signed["url"].startswith(scope["host"] + "/futures/")):
                raise RuntimeError("Gate order cannot be signed within its saved submission scope")
            if not scope["conditional"]:
                # Gate documents the per-request header for direct futures orders.
                signed["headers"]["X-Gate-Exptime"] = str(scope["last_receipt"] * 1000)
            state["signed"] = True
        return signed


@contextmanager
def submission_deadline(rest, intent):
    scope = intent.get("gate_submission")
    if not scope:
        yield
        return
    if not isinstance(rest, GateFuturesRest) or _active_submission.get() is not None:
        raise RuntimeError("Gate order cannot establish its saved submission deadline")
    token = _active_submission.set((rest, scope, {"signed": False}))
    try:
        yield
    finally:
        _active_submission.reset(token)


def _direction(row):
    try:
        size = Decimal(str(row.get("size")))
    except InvalidOperation:
        return None
    if not size.is_finite() or size == 0 or row.get("auto_size"):
        return None
    return "buy" if size > 0 else "sell"


def submission_scope(adapter, intent, *, conditional, symbol):
    if not isinstance(adapter.rest, GateFuturesRest) or symbol != adapter.symbol:
        return None
    if intent.get("symbol", symbol) != symbol or intent.get("order_id"):
        return None
    created = intent.get("created_at")
    client_oid = intent.get("client_oid") or intent.get("client")
    holding_or_order_side = intent.get("side")
    side = {"buy": "buy", "sell": "sell", "long": "sell", "short": "buy"}.get(holding_or_order_side)
    if (type(created) not in (int, float) or not isfinite(created) or created < 1_000_000_000
            or not isinstance(client_oid, str) or not _CLIENT_ID.fullmatch(client_oid) or not side):
        return None
    market = adapter.rest.market(symbol)
    contract = market.get("id")
    host = adapter.rest.urls["api"]["private"]["futures"]
    key = adapter.rest.apiKey
    if (market.get("swap") is not True or market.get("settleId") != adapter.settle
            or not isinstance(contract, str) or not contract or not key
            or not isinstance(host, str) or not host.startswith("https://")):
        return None
    last_signature = floor(created + SIGN_WITHIN)
    return {
        "host": host.rstrip("/"), "key_digest": sha256(key.encode()).hexdigest(),
        "symbol": symbol, "settle": adapter.settle, "contract": contract, "conditional": conditional,
        "client_oid": client_oid, "side": side, "earliest_signature": floor(created) - 1,
        "last_signature": last_signature,
        "last_receipt": last_signature + (AUTH_WINDOW if conditional else 0),
    }


def _identifier(value):
    if type(value) not in (str, int) or not str(value).isascii() or not str(value).isdigit():
        raise ValueError("Gate returned an invalid identifier")
    return str(value)


def _read_pages(fetch, params, id_field, possible_match):
    seen_ids = set()
    for _ in range(MAX_PAGES):
        rows = fetch({**params, "limit": PAGE_SIZE, "offset": len(seen_ids)})
        if not isinstance(rows, list) or len(rows) > PAGE_SIZE:
            raise ValueError("Gate returned an invalid history page")
        if not rows:
            return True
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("Gate returned an invalid history record")
            row_id = _identifier(row.get(id_field) or row.get("id"))
            if row_id in seen_ids or possible_match(row):
                return False
            seen_ids.add(row_id)
    return False


def _finished_without_execution(row, *, conditional):
    if row.get("status") != "finished":
        return False
    if conditional:
        return (row.get("finish_as") in {"cancelled", "expired"}
                and all(row.get(field) in (None, 0, "0", "") for field in ("trade_id", "trade_id_string")))
    if row.get("finish_as") not in {"cancelled", "ioc", "stp", "poc", "fok"}:
        return False
    try:
        size, remaining, fill_price = (Decimal(str(row.get(field))) for field in ("size", "left", "fill_price"))
        return all(value.is_finite() for value in (size, remaining, fill_price)) and abs(size) == abs(remaining) and fill_price == 0
    except InvalidOperation:
        return False


def _possible_match(row, scope, earliest, *, user, conditional=False, trade=False,
                    finished=False, latest=None):
    data = row["initial"] if conditional else row
    if data["contract"] != scope["contract"]:
        raise ValueError("Gate history does not match the requested contract")
    if row.get("user") is not None and _identifier(row["user"]) != user:
        raise ValueError("Gate history does not match the authenticated futures account")
    created_at = float(row["create_time"])
    if not isfinite(created_at) or created_at <= 0:
        raise ValueError("Gate returned an invalid creation timestamp")
    if trade:
        _identifier(row["order_id"])
        if not earliest <= created_at <= latest:
            raise ValueError("Gate trades do not cover the requested time range")
    if finished and _finished_without_execution(row, conditional=conditional):
        return False
    texts = (data.get("text"), row.get("text"))
    if scope["client_oid"] in texts:
        return True
    if isinstance(texts[0], str) and _CLIENT_ID.fullmatch(texts[0]):
        return False
    # Generic text carries no identity, including on children of price orders.
    direction = _direction(data)
    return created_at >= earliest and direction in (None, scope["side"])


def _scan(rest, scope, earliest, server_time):
    args = {"settle": scope["settle"], "contract": scope["contract"]}
    account = rest.privateFuturesGetSettleAccounts({"settle": scope["settle"]})
    if str(account["currency"]).lower() != scope["settle"]:
        raise ValueError("Gate returned the wrong futures settlement account")
    user = _identifier(account["user"])
    recent = server_time - earliest < RECENT_ORDER_HISTORY
    latest = ceil(server_time)
    if scope["conditional"]:
        for status in (("open", "finished") if recent else ("open",)):
            if not _read_pages(rest.privateFuturesGetSettlePriceOrders, {**args, "status": status}, "id_string",
                               lambda row: _possible_match(row, scope, earliest, user=user, conditional=True,
                                                           finished=status == "finished")):
                return None
    if not _read_pages(rest.privateFuturesGetSettleOrders, {**args, "status": "open"}, "id",
                       lambda row: _possible_match(row, scope, earliest, user=user)):
        return None
    if recent and not _read_pages(rest.privateFuturesGetSettleOrdersTimerange,
                                  {**args, "from": earliest, "to": latest}, "id",
                                  lambda row: _possible_match(row, scope, earliest, user=user, finished=True)):
        return None
    # Adjacent windows share the boundary second. A skipped or truncated page
    # anywhere in the period prevents recovery, even if current positions are flat.
    for start in range(earliest, latest, TRADE_QUERY_WINDOW):
        end = min(start + TRADE_QUERY_WINDOW, latest)
        if not _read_pages(rest.privateFuturesGetSettleMyTradesTimerange, {**args, "from": start, "to": end},
                           "trade_id", lambda row: _possible_match(row, scope, start, user=user,
                                                                   trade=True, latest=end + 1)):
            return None
    return user


def submission_absence_confirmed(adapter, intent, *, conditional, symbol):
    """Require complete, repeated authenticated reads within the evidence window."""
    witness_key = None
    observations = vars(adapter).get("_submission_absence_observations")
    if observations is None:
        return False
    try:
        scope = intent.get("gate_submission")
        if not scope or scope != submission_scope(adapter, intent, conditional=conditional, symbol=symbol):
            return False
        witness_key = tuple(sorted(scope.items()))
        previous = observations.get(witness_key)
        now = time.monotonic()
        if previous and now - previous[0] < RESCAN_DELAY:
            return False
        earliest = scope["earliest_signature"] - AUTH_WINDOW - 1
        safe_after = scope["last_receipt"] + VISIBILITY_DELAY
        latest = earliest + MAX_TRADE_LOOKBACK
        if not safe_after - AUTH_WINDOW <= time.time() < latest + AUTH_WINDOW:
            observations.pop(witness_key, None)
            return False
        server_time = adapter.rest.fetch_time() / 1000
        if not safe_after < server_time < latest:
            observations.pop(witness_key, None)
            return False
        user = _scan(adapter.rest, scope, earliest, server_time)
        finished_at = adapter.rest.fetch_time() / 1000
        if not user or not server_time <= finished_at < latest:
            observations.pop(witness_key, None)
            return False
        if previous and previous[2] == user and server_time - previous[1] >= RESCAN_DELAY:
            observations.pop(witness_key, None)
            return True
        if len(observations) >= 32:
            observations.clear()
        observations[witness_key] = (time.monotonic(), finished_at, user)
        return False
    except (ccxt.BaseError, AttributeError, KeyError, TypeError, ValueError, OverflowError):
        if witness_key is not None:
            observations.pop(witness_key, None)
        return False
