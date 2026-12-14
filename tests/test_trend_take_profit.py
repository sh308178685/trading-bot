"""Offline tests for the shared Gate trailing-exit confirmation."""
from types import SimpleNamespace
from unittest import TestCase, mock
import pandas as pd

from trading import trend_take_profit as tp
import test_last_fill_safety as fixtures


def candles(side="long"):
    d = 1 if side == "long" else -1
    return pd.DataFrame([
        dict(timestamp=1_800_000_000_000 - (79-i)*300000, close=50000+d*i, ema_fast=50000+d*i/2,
             ema_slow=50000, atr=180) for i in range(80)
    ])


class TrendEvidence(TestCase):
    def test_uses_closed_candles_only_in_both_directions(self):
        for side in ("long","short"):
            frame = candles(side)
            data = tp.trend(frame, side, 3, .008, 1800000010)
            self.assertEqual(data["side"], side)
            frame.loc[79, ["close","ema_fast","atr"]] = [0, float("nan"), 0]
            self.assertEqual(data, tp.trend(frame, side, 3, .008, 1800000010))
            self.assertIsNone(tp.trend(frame, "long" if side == "short" else "short", 3, .008, 1800000010))

    def test_quiet_flat_or_broken_data_keeps_original_rule(self):
        for key, value in (("atr",50),("ema_fast",50000),("close",49950),("timestamp",0),("atr",float("nan"))):
            frame = candles()
            frame.loc[78,key] = value
            self.assertIsNone(tp.trend(frame,"long",3,.008,1800000010))
        self.assertIsNone(tp.trend(candles(),"long",3,.008,1800000300))

    def test_normal_btc_5m_atr_now_qualifies(self):
        frame = candles()
        frame.loc[78, "atr"] = 100  # 100*3/50078 = 0.60% ROE, previously rejected by the 0.80% gate
        self.assertIsNotNone(tp.trend(frame, "long", 3, .008, 1800000010))
        frame.loc[78, "atr"] = 70   # 0.42% ROE remains too quiet
        self.assertIsNone(tp.trend(frame, "long", 3, .008, 1800000010))


class Confirmation(TestCase):
    def setUp(self):
        self.t = 10.
        self.bot = fixtures.TrailingTakeProfitTests._configured_bot(layer=1)
        b = self.bot
        b.trend_tp_enabled = True
        b.trailing_activation_min_pct = .008
        b.trailing_profit_lock_floor_pct = b.protective_stop_min_profit_pct = .0054
        b.trailing_min_abs_drawdown_pct = .0018
        b.ws_risk_context_refresh_sec = 5
        b.ws_risk_log_step_pct = .0025
        b._last_risk_log_profit_pct = 0
        b._risk_thread = mock.Mock()
        b._risk_thread.is_alive.return_value = True
        b._risk_stop_event = mock.Mock()
        b._risk_stop_event.is_set.return_value = False
        b.state.cycle_first_order_id = b.state.last_fill_order_id = "first"
        b.state.last_known_contracts = b.state.last_fill_amount = .0014
        b.state.activated = True
        b.state.best_profit_pct = b.state.trailing_peak_profit_pct = .012
        b.state.protective_stop_active = True
        b.state.protective_stop_order_id = "protect"
        b.state.protective_stop_price = 50100
        self.pos = dict(side="long", entryPrice=50000, contracts=.0014, markPrice=50140, symbol=b.symbol, leverage=3)
        self.ctx = dict(layer=1, counter_trend=False, tp_trend=tp.trend(candles(),"long",3,.008,1800000010),
                        adx=32, volatility_pct=.004, activate_pct=.008, trail_ratio=.25,
                        trail_price=49000, trail_desc="safe")
        b._refresh_realtime_risk_context = lambda *a,**kw:self.ctx
        b._realtime_position_snapshot = lambda:self.pos
        b._live_price_from_ws = lambda *a,**kw:self.pos["markPrice"]
        b._execute_exit_pipeline = mock.Mock()
        b._arm_protective_stop = mock.Mock()
        b.exchange.ws = mock.Mock()
        b.exchange.inst_id = "BTC_USDT"
        b.exchange.ws.snapshot.side_effect = lambda:{"public":{"connected":True, "last_message_at":1800000000+self.t}}
        b.exchange.ws.get_ticker.side_effect = lambda _:dict(lastPr=self.pos["markPrice"], markPx=self.pos["markPrice"])
        self.clock = SimpleNamespace(monotonic=lambda:self.t,time=lambda:1800000000+self.t)
        for module in (tp, fixtures.martin):
            patcher = mock.patch.object(module, "time", self.clock)
            patcher.start()
            self.addCleanup(patcher.stop)

    def decide(self):
        return tp.should_exit(self.bot,self.pos,self.ctx,.012,.0084,.003,self.t)

    def test_shared_ws_and_poll_no_double_wait(self):
        b = self.bot
        b._ws_risk_step()
        b._execute_exit_pipeline.assert_not_called()
        b._arm_protective_stop.assert_called_once()
        self.t += 2.6
        self.assertFalse(b.check_trailing_tp(self.pos))
        self.t += .5
        b._ws_risk_step()
        b._execute_exit_pipeline.assert_called_once()
        self.assertTrue(b.check_trailing_tp(self.pos))
        self.assertEqual(b.state.protective_stop_price,50100)
        self.assertEqual(b.state.active_trailing_drawdown_ratio,.25)

    def test_recovery_resets_confirmation_and_new_high_ratchets(self):
        self.assertFalse(self.bot.check_trailing_tp(self.pos))
        self.t += 1
        self.pos["markPrice"] = 50250
        self.assertFalse(self.bot.check_trailing_tp(self.pos))
        self.assertIsNone(self.bot._trend_tp_wait)
        self.assertAlmostEqual(self.bot.state.trailing_peak_profit_pct,.015)
        self.t += 2.5
        self.pos["markPrice"] = 50180
        self.assertFalse(self.bot.check_trailing_tp(self.pos))
        self.assertAlmostEqual(self.bot._trend_tp_wait[1],self.t)

    def test_short_symmetry_and_server_stop(self):
        self.bot.state.position_side = self.pos["side"] = "short"
        self.ctx["tp_trend"] = tp.trend(candles("short"),"short",3,.008,1800000010)
        self.pos["markPrice"] = 49860
        self.bot.state.protective_stop_price = 49900
        self.assertFalse(self.decide())
        self.bot.state.protective_stop_price = 49855
        self.assertTrue(self.decide())

    def test_soft_only_never_delay_atr_or_hard_stop(self):
        self.ctx["trail_price"] = 50200
        self.assertTrue(self.bot.check_trailing_tp(self.pos))
        self.assertEqual(self.bot._poll_exit_reason, "轮询 ATR 止盈")
        self.pos["markPrice"] = 39000
        self.assertTrue(self.bot.check_trailing_tp(self.pos))
        self.assertEqual(self.bot._poll_exit_reason, "轮询硬止损")

    def test_floors_and_short_or_missing_history(self):
        for peak,now in [(.012,.0078),(.012,.003),(.008,.0054),(.0075,.0055)]:
            self.assertTrue(tp.should_exit(self.bot,self.pos,self.ctx,peak,now,.0018,self.t))
        self.assertTrue(tp.should_exit(self.bot,self.pos,None,.012,.0084,.003,self.t))
        self.assertFalse(tp.should_exit(self.bot,self.pos,None,.012,.010,.003,self.t))
        self.assertTrue(tp.should_exit(self.bot,self.pos,self.ctx,.012,.0084,.003,self.t-3.1))

    def test_multiple_layers_unprotected_or_uncertain_use_original(self):
        for field, value in (("layer",2),("phase","PHASE2"),("drawdown",{"paused":True}),
                             ("last_known_contracts",.003),("protective_stop_active",False),
                             ("last_fill_order_id","other"),("unresolved_fill_order_id","pending")):
            with mock.patch.object(self.bot.state,field,value):
                self.assertTrue(self.decide(),field)
        self.ctx["counter_trend"] = True
        self.assertTrue(self.decide())

    def test_stale_quote_or_no_monitor_never_waits(self):
        self.bot._risk_thread.is_alive.return_value = False
        self.assertTrue(self.decide())
        self.bot._risk_thread.is_alive.return_value = True
        self.bot.exchange.ws.snapshot.side_effect = lambda:{"public":{"connected":True,"last_message_at":1800000000}}
        self.assertTrue(self.decide())
        self.bot.exchange.ws.snapshot.side_effect = RuntimeError()
        self.assertTrue(self.decide())

    def test_expired_evidence_and_disabled_mode(self):
        self.t += 11
        self.assertTrue(self.decide())
        self.t = 10.
        self.bot.trend_tp_enabled = False
        self.assertTrue(self.decide())

    def test_first_layer_only_and_unchanged_stop_on_gap(self):
        self.assertFalse(self.decide())
        self.pos["markPrice"] = 50110
        self.assertTrue(self.bot.check_trailing_tp(self.pos))
        self.assertEqual(self.bot._poll_exit_reason, "轮询回撤保护")
