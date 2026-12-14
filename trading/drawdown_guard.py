"""Gate BTC 5m drawdown rules. No trading decisions from an unfinished candle."""
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import math
import time

from trading import disaster_stop

BAR = 300_000
EARLY_EXIT = "首仓放量破位止损，执行总平仓"
BUFFER = Decimal("0.0001")


def configured(config):
    return (config.get("drawdown_guard_enabled", True) is True
            and str(config.get("exchange", "")).lower() == "gate"
            and config.get("symbol") == "BTC/USDT:USDT"
            and config.get("timeframe") == "5m"
            and config.get("active_profile") == "plan_a_3x_7layer")


def observe(frame, now):
    """120 completed candles plus the successor, strictly contiguous and current."""
    stamp = now // BAR * BAR
    if frame is None or len(frame) < 121 or now - stamp < 2_000:
        raise ValueError("waiting for completed bars")
    tail = frame.iloc[-121:]
    times = list(tail["timestamp"])
    if any(t != stamp - (120 - i) * BAR for i, t in enumerate(times)):
        raise ValueError("missing or stale candles")
    prices, highs, lows, volumes = [], [], [], []
    for h, low, c, vol in tail.iloc[:-1][["high", "low", "close", "volume"]].itertuples(index=False, name=None):
        h, low, c, vol = map(float, (h, low, c, vol))
        if not (0 < low <= c <= h < math.inf and 0 <= vol < math.inf):
            raise ValueError("invalid candle")
        prices.append(c)
        highs.append(h)
        lows.append(low)
        volumes.append(vol)
    ema = prices[0]
    points = []
    for i, c in enumerate(prices):
        ema += (c - ema) * 2 / 51
        if i >= 118:
            delta = [prices[j] - prices[j - 1] for j in range(i - 13, i + 1)]
            movement = sum(abs(x) for x in delta)
            rsi = 100 * sum(max(0, x) for x in delta) / movement if movement else 50.
            points.append((c, ema, rsi))
    avg = sum(volumes[-20:]) / 20
    return dict(stamp=stamp, points=points, high=max(highs[-13:-1]), low=min(lows[-13:-1]),
                rvol=volumes[-1] / avg if avg else 0.)


def signal(obs, side):
    if side not in ("long", "short"):
        raise ValueError("invalid side")
    d = 1 if side == "long" else -1
    opposing = all(d * (c - ema) < 0 and d * (rsi - 50) <= -5 for c, ema, rsi in obs["points"])
    recovered = all(d * (c - ema) > 0 and d * (rsi - 50) >= 0 for c, ema, rsi in obs["points"])
    level = obs["low"] if d == 1 else obs["high"]
    broken = opposing and obs["rvol"] >= 2 and d * (obs["points"][-1][0] - level) < 0
    return opposing, recovered, broken, level


def _observation(bot):
    now = int(time.time() * 1000)
    cached = getattr(bot, "_drawdown_observation", None)
    if cached and cached["stamp"] == now // BAR * BAR and now % BAR >= 2000:
        return cached
    if now % BAR < 2000:
        return None
    frame = bot.fetch_ohlcv_df(timeframe="5m", limit=121)
    obs = observe(frame, int(time.time() * 1000))
    bot._drawdown_observation = obs
    return obs


def in_phase2(bot):
    """前三层（PHASE1）接满并进入 PHASE2 后，才允许逆势暂停/撤销补仓。"""
    state = bot.state
    try:
        layer = int(getattr(state, "layer", 0) or 0)
        limit = int(getattr(bot, "phase1_max_layers", 3) or 3)
    except (TypeError, ValueError):
        return True
    return str(getattr(state, "phase", "PHASE1") or "PHASE1").upper() == "PHASE2" or layer >= limit


def hold(bot, position, defer_boundary=False):
    """Used for startup, outstanding adds, final submission and size retries.

    The 5m state (pause / first-layer break / deep latch) is always recorded so the
    first-layer early stop and the deep rebound trigger keep working. Only PHASE2
    pauses or cancels adds; PHASE1 layers 2-3 keep their structural orders.
    """
    if not getattr(bot, "drawdown_guard_enabled", False):
        return False
    state = bot.state
    side, cycle = state.position_side, state.cycle_first_order_id
    if not cycle or not position or position.get("side") != side or state.layer < 1:
        return True
    phase2 = in_phase2(bot)
    try:
        obs = _observation(bot)
        old = state.drawdown or {}
        if old.get("cycle") != cycle or old.get("side") != side:
            old = {}
        if obs is None:
            if not phase2:
                return False
            return None if defer_boundary and not old.get("paused") else True
        adverse, recovered, broken, level = signal(obs, side)
        # A first-layer close requires two complete post-fill bars. Later adds
        # must not reset the trend or unpause an existing guard.
        if state.layer == 1:
            fill = bot._last_fill_timestamp_ms()
            if not (0 < fill <= obs["stamp"] - 2 * BAR):
                adverse = broken = False
        paused = adverse or (old.get("paused", False) and not recovered)
        deep = old.get("deep", False) or (state.layer >= 4 and adverse)
        new = dict(cycle=cycle, side=side, paused=paused, deep=deep,
                   break_ms=obs["stamp"] if broken and state.layer == 1 else 0,
                   level=level if broken and state.layer == 1 else 0.)
        with bot.action_lock:
            if (bot.state is not state or state.cycle_first_order_id != cycle
                    or state.position_side != side or bot._exit_in_progress.is_set()):
                return True
            if obs["stamp"] != int(time.time() * 1000) // BAR * BAR:
                return True if phase2 else False
            if new != old:
                with bot.state_lock:
                    state.drawdown = new
                try:
                    bot._save_runtime_state()
                except Exception:
                    with bot.state_lock:
                        state.drawdown = old
                    raise
                if phase2 and old.get("paused", False) != paused:
                    action = "暂停补仓" if paused else "恢复补仓评估"
                    print(f"🧭 马丁风控 {side} {action}，5m 收盘 {obs['points'][-1][0]:.2f}，RSI {obs['points'][-1][2]:.1f}")
                if new["break_ms"]:
                    print(f"🧭 首仓放量破位，前一小时边界 {level:.2f}，RVOL {obs['rvol']:.2f}")
            return paused if phase2 else False
    except Exception as exc:
        if not phase2:
            print(f"⚠️ 5m 风控数据待核实（PHASE1 不暂停补仓） {type(exc).__name__}")
            return False
        print(f"⚠️ 5m 风控数据待核实，暂停补仓 {type(exc).__name__}")
        return True


def same_position(bot, position):
    s = bot.state
    g = s.drawdown or {}
    return (bool(position) and position is not bot._POSITION_API_ERROR
            and s.bot_state == "IN_STRATEGY" and not s.entry_submission
            and position.get("symbol") == bot.symbol and bool(s.cycle_first_order_id)
            and g.get("cycle") == s.cycle_first_order_id
            and g.get("side") == s.position_side == position.get("side")
            and s.position_side in ("long", "short")
            and 0 < s.last_known_contracts < math.inf
            and math.isclose(float(position.get("contracts") or 0), s.last_known_contracts, rel_tol=1e-9)
            and bot._has_verified_last_fill_price()
            and bot._guard_verified_anchor_for_position(position))


def early_valid(bot, position, pending_ok=False):
    """Recheck under the exit lock after cancellation and the final REST position read.

    pending_ok: PHASE1 keeps the layer-2 add on the book; the exit pipeline cancels it
    and proves zero fill before the strict recheck (pending_ok=False) and the close.
    """
    s = bot.state
    g = s.drawdown or {}
    if (not g.get("break_ms") or not 0 <= time.time() * 1000 - g["break_ms"] <= 90_000
            or not g.get("paused") or s.layer != 1 or s.activated
            or (not pending_ok and (s.pending_entry_order_id or s.pending_entry_client_oid))
            or s.last_fill_order_id != s.cycle_first_order_id
            or not same_position(bot, position)
            or not math.isclose(s.last_fill_amount, s.last_known_contracts, rel_tol=1e-8)
            or not 0 < bot._last_fill_timestamp_ms() <= g["break_ms"] - 2 * BAR):
        return False
    mark = float(position.get("markPrice") or 0)
    last = bot._live_price_from_ws(None, allow_rest=True)
    entry = float(position.get("entryPrice") or 0)
    d = 1 if s.position_side == "long" else -1
    return (all(math.isfinite(x) and x > 0 for x in (entry, last, mark, g["level"]))
            and d * (last - entry) < 0 and d * (mark - entry) < 0
            and d * (last - g["level"]) < 0)


def rebound_price(position, tick, fee):
    """Current Gate position's net realised costs plus exit taker fee and 1 bp."""
    raw = position.get("info") or {}
    side = position.get("side")
    q, entry, tick, fee = (Decimal(str(x)) for x in (position["contracts"], position["entryPrice"], tick, fee))
    if (side not in ("long", "short") or not all(v.is_finite() and v > 0 for v in (q, entry, tick, fee))
            or fee >= 1):
        raise ValueError("invalid cost basis")
    if raw.get("realised_pnl") is not None:
        realised = Decimal(str(raw["realised_pnl"]))
    else:
        realised = sum(Decimal(str(raw[k])) for k in ("pnl_fee", "pnl_fund", "pnl_pnl"))
    if not realised.is_finite():
        raise ValueError("invalid realised costs")
    d = 1 if side == "long" else -1
    per_unit = max(Decimal(0), -realised) / q + entry * BUFFER
    target = (entry + d * per_unit) / (1 - d * fee)
    rounding = ROUND_CEILING if d == 1 else ROUND_FLOOR
    price = (target / tick).to_integral_value(rounding=rounding) * tick
    if not price.is_finite() or price <= 0:
        raise ValueError("invalid rebound trigger")
    return float(price)


def manage(bot, position):
    """After layer reconciliation and the add guard, before generating another add."""
    if not getattr(bot, "drawdown_guard_enabled", False):
        return False
    state = bot.state
    guard = state.drawdown or {}
    if not (guard.get("break_ms") or guard.get("deep")):
        return False
    try:
        with bot.action_lock:
            if bot.state is not state or bot._exit_in_progress.is_set() or not same_position(bot, position):
                return True
            if state.layer == 1:
                if early_valid(bot, position, pending_ok=True):
                    bot._execute_exit_pipeline(EARLY_EXIT, position, prefer_maker=False)
                    return True
                return False
            if state.layer >= 4 and guard.get("deep") and not state.activated:
                if not disaster_stop.supported(bot) or bot.wick_prearm_enabled:
                    return True
                live = bot.get_active_position()
                if not same_position(bot, live):
                    return True
                price = rebound_price(live, bot._price_step(), bot.fee_rate)
                disaster_stop.reconcile_rebound(bot, live, price)
        return False
    except Exception as exc:
        print(f"⚠️ 马丁分级风控待核验，保留原硬止损并暂停新补仓 {type(exc).__name__}")
        return True
