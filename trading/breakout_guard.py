"""Maintain a breakout entry's add-order permission from completed candles."""
import math
import re
import time


def _closed_bars(bot, timeframe, interval, now):
    key = (bot.symbol, timeframe)
    cache = getattr(bot, '_breakout_candle_cache', None)
    if cache and cache[0] == key and cache[1] <= now < cache[2]:
        return cache[3]

    bars = None
    try:
        frame = bot.fetch_ohlcv_df(timeframe=timeframe, limit=64)
    except Exception:
        frame = None
    try:
        rows = [] if frame is None else list(frame[['timestamp', 'close']].itertuples(index=False, name=None))
        # Gate returns UTC opening times in ms. Require the following candle to
        # exist as well, so a local clock slightly ahead cannot close a live bar.
        now = int(time.time() * 1000)
        closed = []
        previous = None
        for opening, close in rows:
            start, price = int(opening), float(close)
            if (start != opening or start < 1_000_000_000_000 or start > now
                    or not math.isfinite(price) or price <= 0
                    or (previous and start <= previous[0])):
                raise ValueError('invalid candle')
            if previous and start == previous[0] + interval:
                closed.append((start, previous[1]))
            previous = (start, price)
        if closed and 0 <= now - closed[-1][0] < interval:
            bars = closed
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        pass
    until = bars[-1][0] + interval if bars else now + 5000
    bot._breakout_candle_cache = (key, now, until, bars)
    return bars


def _state_after_bars(anchor, bars, interval):
    """Replay missed closes, using a conservative starting state after a gap."""
    level, trigger = float(anchor['level']), float(anchor['breakout_price'])
    long = anchor['side'] == 'long'
    if (not all(math.isfinite(v) and v > 0 for v in (level, trigger))
            or (trigger < level if long else trigger > level)):
        raise ValueError('invalid breakout levels')
    armed = int(anchor.get('armed_at_ms', 0))
    last = int(anchor.get('last_close_ms', 0))
    if armed < 0 or last < 0 or last > bars[-1][0] or not isinstance(anchor.get('paused', False), bool):
        raise ValueError('invalid breakout state')
    paused = anchor.get('paused', False)
    cursor = max(armed, last)
    for end, close in bars:
        if end <= cursor:
            continue
        if end - interval > cursor:
            paused = True
        if (close < level if long else close > level):
            paused = True
        elif (close > trigger if long else close < trigger):
            paused = False
        cursor = last = end
    return paused, last


def add_blocked(bot, position):
    state = bot.state
    anchor = getattr(state, 'cycle_breakout_anchor', None)
    if anchor is None:
        return False
    if (not isinstance(anchor, dict) or not isinstance(position, dict)
            or anchor.get('side') not in ('long', 'short') or anchor['side'] != position.get('side')
            or not anchor.get('cycle_client_oid') or anchor['cycle_client_oid'] != getattr(state, 'cycle_first_client_oid', None)):
        return True
    timeframe = anchor.get('timeframe')
    if not isinstance(timeframe, str) or not re.fullmatch(r'[1-9]\d*[mhdw]', timeframe):
        return True
    try:
        now = int(time.time() * 1000)
        interval = int(bot._timeframe_seconds(timeframe) * 1000)
        if interval <= 0 or int(anchor.get('armed_at_ms', 0)) > now:
            return True
        bars = _closed_bars(bot, timeframe, interval, now)
        if not bars:
            return True
        paused, last = _state_after_bars(anchor, bars, interval)
    except (KeyError, TypeError, ValueError, OverflowError):
        return True

    # Recheck the cycle after REST returns. Hold the action lock through the
    # durable update so another add cannot observe an uncommitted resumption.
    with bot.action_lock:
        with bot.state_lock:
            if (bot.state is not state or state.cycle_breakout_anchor is not anchor
                    or state.cycle_first_client_oid != anchor['cycle_client_oid']):
                return True
            if last == anchor.get('last_close_ms', 0) and paused == anchor.get('paused', False):
                return paused
            updated = dict(anchor, paused=paused, last_close_ms=last)
            state.cycle_breakout_anchor = updated
        try:
            bot._save_runtime_state()
        except Exception as exc:
            with bot.state_lock:
                if state.cycle_breakout_anchor is updated:
                    state.cycle_breakout_anchor = anchor
            if getattr(bot, '_breakout_save_warning', None) != anchor['cycle_client_oid']:
                print(f"⚠️ 突破位状态保存失败，暂停加仓: {exc}")
                bot._breakout_save_warning = anchor['cycle_client_oid']
            return True
        bot._breakout_save_warning = None
        if paused != anchor.get('paused', False):
            action = '暂停加仓' if paused else '恢复加仓评估'
            print(f"🧭 {timeframe} 收盘 {bars[-1][1]:.2f}，原突破位 {anchor['level']}，{action}")
        return paused
