"""Brief confirmation for shallow trailing exits on a moving first layer."""
import math
import time


WINDOW = 3.0
BAR_MS = 300_000
MAX_GIVEBACK = 0.35


def trend(frame, side, leverage, activation, now):
    """Read indicators from completed candles only. Require the current successor."""
    try:
        if side not in ("long", "short") or frame is None or len(frame) < 80:
            return None
        end = int(now * 1000) // BAR_MS * BAR_MS
        if any(t != end - (79 - i) * BAR_MS for i, t in enumerate(frame["timestamp"].iloc[-80:])):
            return None
        closed = frame.iloc[-2]
        close, fast, slow, earlier, atr = map(float, (
            closed["close"], closed["ema_fast"], closed["ema_slow"], frame.iloc[-4]["ema_fast"], closed["atr"]))
        if not all(math.isfinite(x) and x > 0 for x in (close, fast, slow, earlier, atr, leverage, activation)):
            return None
        d = 1 if side == "long" else -1
        if (d * (fast - slow) <= 0 or d * (fast - earlier) <= 0 or d * (close - fast) <= 0
                or atr * leverage / close < min(activation * 0.55, 0.0045)):
            return None
        return dict(side=side, fast=fast, end=end, sampled=now)
    except (IndexError, KeyError, ValueError, TypeError, OverflowError):
        return None


def _eligible(bot, position, context, peak, current, now):
    s = bot.state
    evidence = (context or {}).get("tp_trend")
    if (not evidence or s.layer != 1 or s.phase != "PHASE1" or not s.activated
            or s.bot_state != "IN_STRATEGY" or not s.cycle_first_order_id
            or s.cycle_first_order_id != s.last_fill_order_id or s.unresolved_fill_order_id
            or s.entry_submission or (s.drawdown or {}).get("paused")
            or not s.protective_stop_active or not s.protective_stop_order_id
            or context.get("layer") != 1 or context.get("counter_trend", True)
            or evidence["side"] != s.position_side or position.get("side") != s.position_side
            or position.get("symbol") != bot.symbol
            or not math.isclose(float(position["contracts"]), s.last_known_contracts, rel_tol=1e-9)
            or not math.isclose(s.last_fill_amount, s.last_known_contracts, rel_tol=1e-8)
            or s.last_known_contracts <= 0 or not bot._risk_thread or not bot._risk_thread.is_alive()
            or bot._risk_stop_event.is_set() or bot._exit_in_progress.is_set()
            or not 0 <= now - evidence["sampled"] <= 2 * bot.ws_risk_context_refresh_sec
            or evidence["end"] != int(now * 1000) // BAR_MS * BAR_MS):
        return False
    floor = max(peak * (1 - MAX_GIVEBACK), bot.trailing_profit_lock_floor_pct,
                bot.protective_stop_min_profit_pct, 2 * bot.fee_rate * bot.leverage + 0.0002)
    if not (math.isfinite(peak) and peak >= bot.trailing_activation_min_pct and floor < current <= peak):
        return False
    # Gate's public WS drives the short window. Never rely on the slow polling
    # loop or on a fresh pong without a recent quote. Do not move server stops.
    ws = bot.exchange.ws
    public = ws.snapshot()["public"]
    if not public["connected"] or not 0 <= now - float(public["last_message_at"]) <= WINDOW:
        return False
    quote = ws.get_ticker(bot.exchange.inst_id)
    last, mark, stop = float(quote["lastPr"]), float(quote["markPx"]), float(s.protective_stop_price)
    if not all(math.isfinite(x) and x > 0 for x in (last, mark, stop)):
        return False
    d = 1 if s.position_side == "long" else -1
    return (d * (last - evidence["fast"]) > 0 and d * (mark - stop) > 0
            and bot._position_profit_pct(position, last) > floor)


def should_exit(bot, position, context, peak, current, limit, sampled):
    """Poll and WS share a monotonic deadline. No sleeps or order changes."""
    breached = peak > 0 and peak - current >= limit
    if not getattr(bot, "trend_tp_enabled", False):
        return breached
    try:
        with bot.state_lock:
            s = bot.state
            key = (id(s), s.cycle_first_order_id, s.position_side, s.layer, s.last_known_contracts)
            pending = getattr(bot, "_trend_tp_wait", None)
            if pending and pending[0] != key:
                pending = bot._trend_tp_wait = None
            if not breached:
                if pending and sampled >= pending[1]:
                    bot._trend_tp_wait = None
                    print("📈 顺势止盈确认期间收复回撤线，继续追踪")
                return False
            if not _eligible(bot, position, context, peak, current, time.time()):
                bot._trend_tp_wait = None
                return True
            first = min(sampled, pending[1]) if pending else sampled
            if not 0 <= time.monotonic() - first < WINDOW:
                return True
            if not pending:
                print(f"⏱ 顺势首仓触及回撤线，等待 {WINDOW:g} 秒确认，保留交易所保护")
            bot._trend_tp_wait = (key, first)
            return False
    except Exception:
        # An optional confirmation must never veto the original exit on missing data.
        return breached
