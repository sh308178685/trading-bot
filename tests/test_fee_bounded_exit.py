from types import SimpleNamespace
import unittest
from trading.exit_limit import trailing_limit


class FeeBoundedLimitTests(unittest.TestCase):
    def setUp(self):
        self.b = SimpleNamespace(state=SimpleNamespace(layer=1, last_fill_order_id="s1"),
                                 symbol="BTC/USDT:USDT", fee_rate=.0005, maker_fee_rate=.0002,
                                 _price_step=lambda: .1, _active_exit_reason="WS 回撤保护触发，执行总平仓")
        self.pos = dict(side="short", entryPrice=44598.8, contracts=.0014)
        self.row = dict(order_id="s1", id="f1", symbol=self.b.symbol, side="sell", amount=.0014,
                        price=44598.8, reduce_only=False, fill_fees={"USDT": "0.012487664"})
        self.b._live_snapshot_cache = {"recent_trades": [self.row]}

    def test_december_5_short_uses_fee_inclusive_tick(self):
        self.assertEqual(trailing_limit(self.b, self.pos, {"ask":44535.4}, 44579.94), 44567.5)
        self.assertEqual(trailing_limit(self.b, self.pos, {"ask":44512}, 44515), 44515)

    def test_missing_fee_evidence_uses_conservative_rate(self):
        self.row["fill_fees"] = None
        self.assertEqual(trailing_limit(self.b, self.pos, {"ask":44535.4}, 44579.94), 44554.2)

    def test_polling_long_rounds_up(self):
        self.b._active_exit_reason = "轮询回撤保护，执行总平仓"
        self.pos.update(side="long",entryPrice=100)
        self.assertEqual(trailing_limit(self.b,self.pos,{"bid":100.5},99.7),100.2)

    def test_underwater_quote_missing_quote_and_emergency_keep_exit(self):
        self.assertEqual(trailing_limit(self.b,self.pos,{"ask":44580},44625),44625)
        self.assertEqual(trailing_limit(self.b,self.pos,{},44625),44625)
        for reason in ("WS 止损触发，执行总平仓","轮询硬止损，执行总平仓",None):
            self.b._active_exit_reason = reason
            self.assertEqual(trailing_limit(self.b,self.pos,{"ask":44535.4},44579.94),44579.94)

    def test_stale_and_crossed_quotes_keep_exit(self):
        for ticker in ({"ask":44535.4, "timestamp":1000}, {"ask":44535.4,"bid":44600}):
            self.assertEqual(trailing_limit(self.b, self.pos, ticker, 44579.94), 44579.94)

    def test_live_close_path_sends_the_bounded_reduce_only_limit(self):
        from test_last_fill_safety import make_bot
        bot = make_bot("short", layer=1, order_id="s1")
        bot.symbol = self.b.symbol
        bot.fee_rate = self.b.fee_rate
        bot.maker_fee_rate = self.b.maker_fee_rate
        bot._active_exit_reason = self.b._active_exit_reason
        bot._live_snapshot_cache = self.b._live_snapshot_cache
        bot.config = {"close_slippage_pct": .001}
        bot._price_step = lambda: .1
        bot._normalize_amount = lambda size: size
        bot._live_price_from_ws = lambda *a, **kw: 44539.0
        bot.exchange.fetch_ticker = lambda symbol: {"ask":44535.4, "bid":44535.3}
        sent = []
        bot._create_order_idempotent = lambda *args: sent.append(args) or {"id":"close"}
        waits = []
        bot._resolve_limit_close_remainder = lambda oid, size, timeout_sec: waits.append(timeout_sec) or (True, 0)
        bot.close_position(self.pos)
        self.assertEqual(sent, [("limit", "buy", .0014, 44567.5, {"reduceOnly":True})])
        self.assertEqual(waits, [5.0])
