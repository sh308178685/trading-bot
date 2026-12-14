"""Confirm Gate server-side stops using the open price-order view before replacing cover."""
from contextlib import nullcontext
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import math
import time
import uuid

from trading.submission_outcome import definite_rejection, definitely_unsent


def supported(bot):
    return getattr(bot.exchange, 'supports_confirmed_stops', False) is True


def client_id(order):
    raw = order.get('info') or {}
    return str((raw.get('initial') or {}).get('text') or order.get('clientOrderId') or '')


def _same_symbol(bot, order, intent, require_scope):
    symbol = bot.symbol
    if intent.get('symbol', symbol) != symbol:
        return False
    raw = order.get('info') or {}
    contract = (raw.get('initial') or {}).get('contract') or raw.get('contract')
    expected_contract = symbol.partition(':')[0].replace('/', '_')
    canonical = order.get('symbol')
    if canonical and canonical != symbol:
        return False
    if contract and contract != expected_contract:
        return False
    return bool(canonical or contract) or not require_scope


def _identifies(bot, order, intent):
    # Gate may return "api" in both text fields even for a custom client ID.
    ack = str(intent.get('order_id') or '')
    if ack and str(order.get('id') or '') != ack:
        return False
    echo = client_id(order)
    if echo not in ('', 'api') and echo == intent['client']:
        return _same_symbol(bot, order, intent, require_scope=False)
    return bool(ack and echo in ('', 'api') and _same_symbol(bot, order, intent, require_scope=True))


def _known_receipt(bot, order, role=None):
    if not bot or not supported(bot):
        return False
    oid = str(order.get('id') or '')
    receipts = getattr(bot.state, 'server_stop_receipts', {})
    entries = [receipts.get(oid)] + [
        dict(intent, role=key) for key, intent in getattr(bot.state, 'server_stop_intents', {}).items()
    ]
    return any(record and (role is None or record.get('role') == role)
               and _identifies(bot, order, record) and matches(order, record)
               for record in entries)


def tracked_server_id(bot, order):
    """Identify records that need full stop validation before ownership can be used."""
    if not supported(bot):
        return False
    oid = str(order.get('id') or '')
    client = client_id(order)
    intents = getattr(bot.state, 'server_stop_intents', {}).values()
    return bool((oid and oid in getattr(bot.state, 'server_stop_receipts', {}))
                or any((oid and oid == str(intent.get('order_id') or ''))
                       or (client not in ('', 'api') and client == intent.get('client'))
                       for intent in intents))


def owned_server_stop(bot, order):
    return _known_receipt(bot, order)


def disaster_order(order, bot=None):
    if bot and tracked_server_id(bot, order):
        return _known_receipt(bot, order, 'hard')
    return client_id(order).startswith('t-martin-hs-')


def _journal_protection(bot, role, row, intent):
    update = getattr(bot, '_journal_update', None)
    if callable(update):
        reason = {'hard': '灾难止损', 'rebound': '深层保本退出'}.get(role, '盈利保护止损')
        update('order', row, 'protective_exit', reason, intent['client'], intent['price'], conditional=True)


def journal_finished_receipts(bot):
    """After flat confirmation, enrich exact stop receipts with Gate's execution child."""
    for receipt in list(getattr(bot.state, 'server_stop_receipts', {}).values()):
        try:
            _terminal(bot, receipt, receipt['role'])
        except Exception:
            continue


def _remember(bot, role, order, intent):
    _journal_protection(bot, role, order, intent)
    confirmed = dict(intent, symbol=bot.symbol, order_id=str(order['id']))
    record = dict(confirmed, role=role)
    with bot.state_lock:
        # Older snapshots carry the ACK in server_stop_intents only.
        if not hasattr(bot.state, 'server_stop_receipts'):
            bot.state.server_stop_receipts = {}
        if (bot.state.server_stop_receipts.get(record['order_id']) == record
                and bot.state.server_stop_intents.get(role) == confirmed):
            return
        bot.state.server_stop_intents[role] = confirmed
        bot.state.server_stop_receipts[record['order_id']] = record
    bot._save_runtime_state()


def remember_open_intents(bot, orders):
    """Persist an exact server ID recovered from an open stop before canceling it."""
    if not supported(bot):
        return
    with bot.action_lock:
        for role, intent in list(bot.state.server_stop_intents.items()):
            for row in orders:
                if _identifies(bot, row, intent) and matches(row, intent):
                    _remember(bot, role, row, intent)
                    break


def forget_receipt(bot, oid):
    with bot.state_lock:
        receipts = getattr(bot.state, 'server_stop_receipts', {})
        if receipts.pop(str(oid), None) is None:
            return
    bot._save_runtime_state()


def disaster_price(bot, pos):
    side = pos.get('side')
    lev = float(pos.get('leverage') or bot.leverage)
    if lev <= 0:
        lev = float(bot.leverage)
    entry, loss, lev, tick = map(lambda n: Decimal(str(n)), (
        pos['entryPrice'], bot.max_loss_pct, lev, bot._price_step()))
    if side not in ('long', 'short') or min(entry, loss, lev, tick) <= 0:
        raise ValueError('invalid Gate stop inputs')
    raw = entry * (1 - loss / lev if side == 'long' else 1 + loss / lev)
    rounding = ROUND_CEILING if side == 'long' else ROUND_FLOOR
    price = float((raw / tick).to_integral_value(rounding=rounding) * tick)
    if price <= 0 or not math.isfinite(price):
        raise ValueError('invalid Gate disaster stop price')
    return price


def matches(order, spec, *, require_open=True):
    raw = order.get('info') or {}
    trigger = raw.get('trigger') or {}
    initial = raw.get('initial') or {}
    long = spec['side'] == 'long'
    above = long if spec.get('take_profit') is True else not long
    if not (order.get('id') and (not require_open or str(order.get('status') or 'open').lower() == 'open')
            and order.get('reduceOnly') is True
            and order.get('side') == ('sell' if long else 'buy')
            and str(trigger.get('rule')) == ('1' if above else '2')
            and str(trigger.get('price_type')) == str({'last_price': 0, 'mark_price': 1, 'index_price': 2}[spec['reference']])):
        return False
    try:
        return (math.isclose(float(order.get('amount')), spec['amount'], rel_tol=1e-10)
                and math.isclose(float(trigger['price']), spec['price'], rel_tol=1e-12)
                and math.isclose(float(initial['price']), spec['execute'], rel_tol=1e-12))
    except (ValueError, TypeError, KeyError):
        return False


def _save_intent(bot, role, value):
    with bot.state_lock:
        if value is None:
            bot.state.server_stop_intents.pop(role, None)
        else:
            bot.state.server_stop_intents[role] = value
    bot._save_runtime_state()


def _lookup(bot, intent):
    import ccxt

    try:
        if intent.get('order_id'):
            return bot.exchange.fetch_order(str(intent['order_id']), bot.symbol, {'trigger': True})
        return bot.exchange.fetch_order_by_client_id_authoritative(intent['client'], bot.symbol)
    except Exception as exc:
        missing = getattr(bot.exchange, 'is_submission_lookup_missing', None)
        if isinstance(exc, ccxt.OrderNotFound) or (callable(missing) and missing(exc, conditional=True) is True):
            return None
        raise


def _finished(bot, row, intent, role):
    finished = (bool(row) and _identifies(bot, row, intent)
            and matches(row, intent, require_open=False)
            and str(row.get('status') or '').lower() in
            {'canceled', 'cancelled', 'closed', 'filled', 'expired', 'rejected'})
    if finished and row.get('triggerExecutionOrderId'):
        _journal_protection(bot, role, row, intent)
    return finished


def _terminal(bot, intent, role):
    return _finished(bot, _lookup(bot, intent), intent, role)


def _settled_without_open(bot, intent, role):
    row = _lookup(bot, intent)
    if row:
        return _finished(bot, row, intent, role)
    # A known ACK proves the order existed. Its exact terminal state still matters.
    absence = getattr(bot.exchange, 'submission_absence_confirmed', None)
    return (not intent.get('order_id') and callable(absence)
            and absence(intent, conditional=True, symbol=bot.symbol) is True)


def settle_pending(bot, role, orders):
    """Returns a confirmed open order/intent, or raises while acceptance remains unknown."""
    intent = bot.state.server_stop_intents.get(role)
    if not intent:
        return None
    for order in orders:
        if _identifies(bot, order, intent):
            if not matches(order, intent):
                raise RuntimeError('Gate stop visible but quantity, direction or trigger differs')
            _remember(bot, role, order, intent)
            return order, intent
    if _settled_without_open(bot, intent, role):
        _save_intent(bot, role, None)
        raise RuntimeError('Gate stop intent settled; refresh position before creating a successor')
    raise RuntimeError('Gate stop acceptance not yet reconciled')


def _submit(bot, role, spec, position):
    intent = dict(spec, symbol=bot.symbol, created_at=time.time(),
                  client='t-martin-' + {'hard': 'hs-', 'profit': 'ps-', 'rebound': 'be-'}[role] + uuid.uuid4().hex[:15])
    prepare = getattr(bot.exchange, 'prepare_submission', None)
    if callable(prepare):
        prepare(intent, conditional=True, symbol=bot.symbol)
    _save_intent(bot, role, intent)
    deadline = getattr(bot.exchange, 'submission_deadline', None)
    try:
        with deadline(intent) if callable(deadline) else nullcontext():
            if role == 'rebound':
                row = bot.exchange.create_trigger_order(
                    bot.symbol, 'sell' if spec['side'] == 'long' else 'buy',
                    spec['amount'], spec['price'], None, 'last_price', 'market',
                    {'reduceOnly': True, 'clientOrderId': intent['client']},
                    trigger_direction='take_profit')
            else:
                row = bot.exchange.place_position_stop_loss(
                    bot.symbol, hold_side=spec['side'], trigger_price=spec['price'],
                    trigger_type=spec['reference'], execute_price=spec['execute'],
                    client_oid=intent['client'], position=position)
    except Exception as exc:
        if definitely_unsent(exc) or definite_rejection(exc):
            _save_intent(bot, role, None)
        raise
    if (row or {}).get('id'):
        intent = dict(intent, order_id=str(row['id']))
        _save_intent(bot, role, intent)
    return settle_pending(bot, role, bot.exchange.fetch_open_orders(bot.symbol))


def place_profit(bot, position, kwargs):
    """Legacy trailing logic consumes the *confirmed* trigger, even after a lost ACK."""
    with bot.action_lock:
        if bot.state.server_stop_intents.get('profit'):
            result = settle_pending(bot, 'profit', bot.exchange.fetch_open_orders(bot.symbol))
        else:
            spec = dict(side=kwargs['hold_side'], amount=float(position['contracts']),
                        reference=kwargs['trigger_type'],
                        price=float(bot.exchange.price_to_precision(bot.symbol, kwargs['trigger_price'])),
                        execute=float(bot.exchange.price_to_precision(bot.symbol, kwargs['execute_price'])) if kwargs['execute_price'] else 0.)
            result = _submit(bot, 'profit', spec, position)
        order, intent = result
        if intent['side'] != position['side']:
            # The order is reduce-only and belongs to a previously confirmed opposite position.
            bot.exchange.cancel_position_stop_loss(bot.symbol, order_id=str(order['id']))
            raise RuntimeError('prior-side protective order cancellation sent; refresh position')
        return dict(order, confirmedPrice=intent['price'], confirmedClientId=intent['client'])


def finish_profit(bot):
    # Persist the adopted order identity and cleared write-ahead intent together.
    with bot.state_lock:
        bot.state.server_stop_intents.pop('profit', None)


def hard_spec(bot, pos):
    return dict(side=pos['side'], amount=float(pos['contracts']), price=disaster_price(bot, pos),
                reference='mark_price', execute=0.0)


def has_cover(bot, position, orders):
    if not supported(bot):
        return True
    spec = hard_spec(bot, position)
    return any(disaster_order(row, bot) and matches(row, spec) for row in orders)


def reconcile_hard(bot, position):
    if not supported(bot):
        return 'covered'
    try:
        with bot.action_lock:
            if bot._exit_in_progress.is_set():
                return 'unknown'
            # Every modifying decision uses a fresh authoritative position under the trade lock.
            current = bot.get_active_position()
            if (current is bot._POSITION_API_ERROR or not current
                    or current.get('side') != position.get('side')
                    or current.get('contracts') != position.get('contracts')):
                return 'unknown'
            spec = hard_spec(bot, current)
            mark = float(current.get('markPrice') or 0.)
            if not math.isfinite(mark) or mark <= 0:
                raise ValueError('Gate position has no usable mark price')
            if (spec['side'] == 'long' and mark <= spec['price']) or (spec['side'] == 'short' and mark >= spec['price']):
                return 'breached'
            orders = bot.exchange.fetch_open_orders(bot.symbol)
            pending = settle_pending(bot, 'hard', orders)
            cover = next((row for row in orders if disaster_order(row, bot) and matches(row, spec)), None)
            if pending:
                # Recovered active stop may cover an older size. Keep it live during replacement.
                _save_intent(bot, 'hard', None)
            if not cover:
                cover, _ = _submit(bot, 'hard', spec, current)
                _save_intent(bot, 'hard', None)
            for old in orders:
                if disaster_order(old, bot) and str(old['id']) != str(cover['id']):
                    bot.exchange.cancel_position_stop_loss(bot.symbol, order_id=str(old['id']))
                    forget_receipt(bot, old['id'])
            return 'covered'
    except Exception as exc:
        print(f"🛑 Gate 硬止损覆盖待确认，暂停新增仓位: {exc}")
        return 'unknown'


def reconcile_rebound(bot, position, price):
    """Use the same intent, readback and ownership proofs as the hard stop."""
    with bot.action_lock:
        if bot._exit_in_progress.is_set():
            return
        orders = bot.exchange.fetch_open_orders(bot.symbol)
        if not has_cover(bot, position, orders):
            raise RuntimeError('unconfirmed hard cover')
        spec = dict(side=position['side'], amount=float(position['contracts']), price=price,
                    reference='last_price', execute=0., take_profit=True)
        pending = settle_pending(bot, 'rebound', orders)
        if pending:
            _save_intent(bot, 'rebound', None)
        existing = [row for row in orders if _known_receipt(bot, row, 'rebound')]
        current = next((o for o in existing if matches(o, spec)), None)
        if not current:
            # An ID that vanished may have fired. Resolve it before another POST.
            known = {str(row['id']) for row in existing}
            for oid, receipt in list(bot.state.server_stop_receipts.items()):
                if receipt.get('role') != 'rebound' or oid in known:
                    continue
                if not _terminal(bot, receipt, 'rebound'):
                    raise RuntimeError('rebound status unknown')
                forget_receipt(bot, oid)
                raise RuntimeError('refresh position after completed rebound order')
            last = bot._live_price_from_ws(None, allow_rest=True)
            if not (0 < last < math.inf) or (last >= price if spec['side'] == 'long' else last <= price):
                # A take-profit trigger on the wrong side would be rejected.
                # The existing trailing and emergency exit paths stay active.
                raise RuntimeError('rebound trigger unavailable or already crossed')
            current, _ = _submit(bot, 'rebound', spec, position)
            _save_intent(bot, 'rebound', None)
            print(f"🎯 深层保本条件单已核实，{spec['side']} 触发价 {price:.2f} 数量 {spec['amount']}")
        for old in existing:
            if str(old['id']) != str(current['id']):
                bot.exchange.cancel_position_stop_loss(bot.symbol, order_id=str(old['id']))
                forget_receipt(bot, old['id'])


def flat_intents_settled(bot):
    if not supported(bot):
        return True
    # Do not discard a lost response on reset; its price order may still appear.
    for role, intent in list(bot.state.server_stop_intents.items()):
        try:
            if not _settled_without_open(bot, intent, role):
                return False
            _save_intent(bot, role, None)
        except Exception:
            return False
    return True
