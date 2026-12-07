"""Fee boundary for a marketable limit on an ordinary trailing exit."""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from math import isclose, isfinite
import time


TRAILING_EXITS = frozenset(("WS 回撤保护触发，执行总平仓", "轮询回撤保护，执行总平仓"))


def entry_fee_rate(bot, position, fallback):
    """Use actual quote-currency fees only for a fully matched single-entry position."""
    state = getattr(bot, "state", None)
    oid = str(getattr(state, "last_fill_order_id", "") or "")
    if not oid or getattr(state, "layer", 0) != 1 or (getattr(state, "cycle_first_order_id", "") or oid) != oid:
        return fallback
    rows = getattr(bot, "_live_snapshot_cache", {}).get("recent_trades") or []
    side = "buy" if position["side"] == "long" else "sell"
    currency = bot.symbol.partition(":")[0].split("/")[-1]
    seen, qty, cost, fees = set(), 0.0, 0.0, 0.0
    for row in rows:
        if str(row.get("order_id")) != oid:
            continue
        trade_id = row.get("id")
        fee_map = row.get("fill_fees")
        if (not trade_id or row.get("symbol") != bot.symbol or row.get("side") != side
                or row.get("reduce_only") or not isinstance(fee_map, dict) or set(fee_map) != {currency}):
            return fallback
        if trade_id in seen:
            continue
        seen.add(trade_id)
        try:
            size, price, fee = float(row["amount"]), float(row["price"]), float(fee_map[currency])
        except (TypeError, ValueError, KeyError, OverflowError):
            return fallback
        if not (size > 0 and price > 0 and isfinite(size) and isfinite(price) and isfinite(fee)):
            return fallback
        qty += size
        cost += size * price
        fees += fee
    if not cost or not isclose(qty, float(position["contracts"]), rel_tol=1e-8):
        return fallback
    if not isclose(cost / qty, float(position["entryPrice"]), rel_tol=1e-6):
        return fallback
    return max(fees / cost, 0.0)


def trailing_limit(bot, position, ticker, proposed):
    """Tighten only if the opposite quote can already cover estimated round-trip fees."""
    if getattr(bot, "_active_exit_reason", None) not in TRAILING_EXITS:
        return proposed
    try:
        side = position["side"]
        if side not in ("short", "long"):
            return proposed
        short = side == "short"
        quote = ticker.get("ask" if short else "bid")
        # A fresh REST response can lack an exchange timestamp. Only a real BBO
        # from that request is supplied by the caller. Reject dated/crossed quotes.
        stamp = ticker.get("timestamp")
        if stamp is not None and not (0 <= time.time() - float(stamp) / 1000 <= 5):
            return proposed
        if ticker.get("ask") is not None and ticker.get("bid") is not None:
            if not (0 < float(ticker["bid"]) <= float(ticker["ask"]) < float("inf")):
                return proposed
        taker = bot.fee_rate
        fallback = max(taker, getattr(bot, "maker_fee_rate", taker))
        terms = [position["entryPrice"], quote, proposed, bot._price_step(),
                 entry_fee_rate(bot, position, fallback), taker]
        entry, best, bound, tick, opening, closing = [Decimal(str(v)) for v in terms]
        if not all(v.is_finite() and v > 0 for v in (entry, best, bound, tick)):
            return proposed
        if not all(v.is_finite() and 0 <= v < 1 for v in (opening, closing)):
            return proposed
        if short:
            cap = entry * (1 - opening) / (1 + closing)
            cap = (cap / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
            if best <= cap < bound:
                return float(cap)
        else:
            floor = entry * (1 + opening) / (1 - closing)
            floor = (floor / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            if bound < floor <= best:
                return float(floor)
    except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError, AttributeError):
        # Missing/incomplete price evidence must not obstruct an exit.
        pass
    return proposed
