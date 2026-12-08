"""Expire an unfilled first-entry limit when its signal ages or price runs away."""
import math
import time


def _price(value):
    try:
        value = float(value)
    except (ValueError, TypeError, OverflowError):
        return 0.0
    return value if math.isfinite(value) and value > 0 else 0.0


def reentry_blocked(bot, side):
    deadlines = getattr(bot.state, 'maker_reentry_after', None) or {}
    return time.time() * 1000 < _price(deadlines.get(side))


def _expiry_reason(bot, guard, quote, now, interval):
    if guard.get('expired_reason'):
        return guard['expired_reason']
    armed = _price(guard.get('armed_at_ms'))
    lifetime = _price(guard.get('lifetime_ms')) or 2 * interval
    if armed and now >= armed + lifetime:
        return f'挂单已满 {lifetime / 60000:g} 分钟'
    price, atr, quote = (_price(v) for v in (
        guard.get('reference_price', guard.get('price')), guard.get('atr'), quote))
    if not (price and atr and quote):
        return ''
    distance = quote - price if guard['side'] == 'long' else price - quote
    if distance >= max(atr, _price(bot._price_step())):
        return '行情已顺着原方向离开提交时市价一个 ATR'
    return ''


def _open_target(bot, orders, guard, first_id):
    expected_side = 'buy' if guard['side'] == 'long' else 'sell'
    for order in orders:
        order_id, client = bot._entry_order_identity(order)
        if (order_id == first_id and client in ('', guard['cycle_client_oid'])
                and order.get('symbol') == bot.symbol and order.get('side') == expected_side
                and order.get('type') == 'limit' and order.get('reduceOnly') is False
                and order.get('status') == 'open' and not bot._is_exit_protection(order)
                and bot._is_owned_entry_order(order)):
            # A partially filled first entry belongs to live position management.
            # Missing fill data must never be treated as zero.
            try:
                if float(order['filled']) == 0:
                    return order
            except (ValueError, TypeError, KeyError):
                pass
    return None


def check_open(bot, open_orders, price):
    """Return True when expiry owns this iteration; normal reconciliation retains fill identity."""
    state = bot.state
    guard = getattr(state, 'cycle_maker_guard', None)
    if (not isinstance(guard, dict) or guard.get('side') not in ('long', 'short')
            or guard['side'] != state.position_side or state.layer != 1 or state.pending_layer != 1
            or not state.pending_entry_order_id or state.pending_entry_order_id != state.cycle_first_order_id
            or not guard.get('cycle_client_oid') or guard['cycle_client_oid'] != state.pending_entry_client_oid
            or guard['cycle_client_oid'] != state.cycle_first_client_oid or state.last_known_contracts > 0
            or state.last_fill_order_id or state.unresolved_fill_order_id):
        return False
    interval = bot._timeframe_seconds(guard.get('timeframe')) * 1000
    if not math.isfinite(interval) or interval <= 0:
        return False
    now = int(time.time() * 1000)
    first_id = state.cycle_first_order_id
    price = bot._live_price_from_ws(None, allow_rest=False) or price
    reason = _expiry_reason(bot, guard, price, now, interval)
    if not reason:
        return False

    with bot.action_lock:
        if (bot.state is not state or state.cycle_maker_guard is not guard or bot._exit_in_progress.is_set()
                or state.pending_entry_order_id != first_id or state.cycle_first_order_id != first_id
                or state.pending_entry_client_oid != guard['cycle_client_oid'] or state.pending_layer != 1):
            return True
        if _open_target(bot, open_orders, guard, first_id) is None:
            return True
        # Latch even if this cancellation fails or a later quote falls back to the limit.
        end_bar = int((now // interval + 1) * interval)
        if not guard.get('expired_reason') or state.maker_reentry_after.get(guard['side'], 0) < end_bar:
            with bot.state_lock:
                old_deadlines = state.maker_reentry_after
                state.cycle_maker_guard = dict(guard, expired_reason=reason)
                state.maker_reentry_after = {**old_deadlines, guard['side']: end_bar}
            try:
                bot._save_runtime_state()
            except Exception:
                with bot.state_lock:
                    state.cycle_maker_guard = guard
                    state.maker_reentry_after = old_deadlines
                raise
        if bot.get_active_position() is not None:
            return True
        fresh = bot.fetch_open_orders()
        order = _open_target(bot, fresh, guard, first_id) if fresh is not None else None
        if order is not None:
            print(f"⏸ 首仓撤单：{reason}，挂价 {guard['price']}，订单 {state.pending_entry_order_id}")
            bot._cancel_entry_orders([order])
        return True
