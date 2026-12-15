"""Layer-1 trend trailing: temporary wall tightening and ATR breathing room (2026-12-14)."""
from unittest import TestCase

import test_last_fill_safety as fixtures


def ctx(**kw):
    base = dict(layer=1, counter_trend=False, base_trail_ratio=.25, trail_ratio=.25,
                atr=121.0, current_price=47024.5, structure_tp=dict(active=False))
    base.update(kw)
    return base


class WallRelease(TestCase):
    def setUp(self):
        self.bot = fixtures.TrailingTakeProfitTests._configured_bot(layer=1)
        self.bot.state.phase = "PHASE1"
        self.bot.state.active_trailing_drawdown_ratio = 0.0

    def test_wall_tightening_is_temporary_and_released_after_breakout(self):
        b = self.bot
        wall = ctx(trail_ratio=.125, structure_tp=dict(active=True))
        self.assertAlmostEqual(b._resolve_active_trail_ratio(wall, .125), .125)
        self.assertAlmostEqual(b.state.active_trailing_drawdown_ratio, .25)
        broken = ctx(trail_ratio=.35, structure_tp=dict(active=False, open_space_boosted=True))
        self.assertAlmostEqual(b._resolve_active_trail_ratio(broken, .35), .35)

    def test_rsi_climax_still_ratchets_permanently(self):
        b = self.bot
        climax = ctx(trail_ratio=.18, structure_tp=dict(active=False, rsi_climax_tightened=True))
        self.assertAlmostEqual(b._resolve_active_trail_ratio(climax, .18), .18)
        self.assertAlmostEqual(b.state.active_trailing_drawdown_ratio, .18)
        self.assertLess(b._resolve_active_trail_ratio(ctx(), .25), .25)

    def test_counter_trend_or_multi_layer_keeps_one_way_tightening(self):
        b = self.bot
        self.assertAlmostEqual(b._resolve_active_trail_ratio(ctx(counter_trend=True, trail_ratio=.125), .125), .125)
        self.assertAlmostEqual(b._resolve_active_trail_ratio(ctx(counter_trend=True, trail_ratio=.35), .35), .125)
        self.assertAlmostEqual(b._resolve_active_trail_ratio(None, .35), .125)


class AtrBreathingRoom(TestCase):
    def setUp(self):
        b = self.bot = fixtures.TrailingTakeProfitTests._configured_bot(layer=1)
        b.state.phase = "PHASE1"
        b.leverage, b.fee_rate = 3, .0005
        b.trend_layer1_atr_trail_enabled = True
        b.trend_layer1_atr_trail_multiplier = 1.4
        b.trend_layer1_atr_profit_floor_pct = .0032
        # live plan_a_3x_7layer protective-stop settings
        b.protective_stop_profit_lock_ratio = .62
        b.protective_stop_min_profit_pct = .0054
        b.trailing_min_abs_drawdown_pct = .0018

    def test_atr_room_only_for_layer1_trend_outside_wall_and_climax(self):
        b = self.bot
        self.assertAlmostEqual(b._trend_layer1_atr_drawdown_pct(ctx(), 47024.5), 121 / 47024.5 * 3 * 1.4)
        for bad in (ctx(counter_trend=True), ctx(structure_tp=dict(active=True)),
                    ctx(structure_tp=dict(rsi_climax_tightened=True)), ctx(atr=0), None):
            self.assertEqual(b._trend_layer1_atr_drawdown_pct(bad, 47024.5), 0.0)
        # Server stop keeps ATR room across temporary wall brushes, but still turns off on RSI climax.
        wall = ctx(structure_tp=dict(active=True))
        self.assertAlmostEqual(b._trend_layer1_atr_drawdown_pct(wall, 47024.5, ignore_wall=True), 121 / 47024.5 * 3 * 1.4)
        climax = ctx(structure_tp=dict(active=True, rsi_climax_tightened=True))
        self.assertEqual(b._trend_layer1_atr_drawdown_pct(climax, 47024.5, ignore_wall=True), 0.0)
        b.state.layer = 2
        self.assertEqual(b._trend_layer1_atr_drawdown_pct(ctx(), 47024.5), 0.0)
        b.state.layer = 1
        b.trend_layer1_atr_trail_enabled = False
        self.assertEqual(b._trend_layer1_atr_drawdown_pct(ctx(), 47024.5), 0.0)

    def test_server_stop_survives_dec14_1630_retest(self):
        """Short 47278.8, low 47024.5 at 16:25; 16:30 high 47132.3; 16:35 low 46833.0."""
        b = self.bot
        pos = dict(side="short", entryPrice=47278.8, contracts=.0013, leverage=3, markPrice=47024.5,
                   symbol=b.symbol)
        best = (47278.8 - 47024.5) / 47278.8 * 3
        atr_dd = b._trend_layer1_atr_drawdown_pct(ctx(), 47024.5)
        old = b._protective_stop_target(pos, best_profit_pct=best, trail_ratio=.25)
        new = b._protective_stop_target(pos, best_profit_pct=best, trail_ratio=.25, atr_buffer_pct=atr_dd)
        self.assertLess(old["trigger_price"], 47132.3)   # old stop washed out on the retest
        self.assertGreater(new["trigger_price"], 47132.3)  # ATR room rides through to 46833
        self.assertGreaterEqual(new["locked_profit_pct"], .0032 - 1e-12)  # net-profit floor kept

    def test_server_stop_ignores_temp_wall_and_survives_dec15_0435_retest(self):
        """Short 46686.7, low 46503.4 at 04:15 (brushes 1h support zone); 04:35 high 46632.6; 05:00 low 46120.1."""
        b = self.bot
        b.state.active_trailing_drawdown_ratio = 0.0
        pos = dict(side="short", entryPrice=46686.7, contracts=.0014, leverage=3, markPrice=46503.4,
                   symbol=b.symbol)
        best = (46686.7 - 46503.4) / 46686.7 * 3  # +1.18% ROE
        wall_ctx = ctx(base_trail_ratio=.35, trail_ratio=.25, atr=93.3, current_price=46503.4,
                       structure_tp=dict(active=True))
        soft_ratio = b._resolve_active_trail_ratio(wall_ctx, .25)
        srv_ratio = b._server_protective_trail_ratio(wall_ctx, soft_ratio)
        srv_atr_dd = b._trend_layer1_atr_drawdown_pct(wall_ctx, 46503.4, ignore_wall=True)
        self.assertAlmostEqual(soft_ratio, .25)
        self.assertAlmostEqual(srv_ratio, .35)
        old_wall_stop = b._protective_stop_target(pos, best_profit_pct=best, trail_ratio=soft_ratio)
        new_srv_stop = b._protective_stop_target(pos, best_profit_pct=best, trail_ratio=srv_ratio,
                                                 atr_buffer_pct=srv_atr_dd)
        self.assertLess(old_wall_stop["trigger_price"], 46576.4)   # old stop jumped to ~46568 and got swept at 04:18
        self.assertGreater(new_srv_stop["trigger_price"], 46632.6)  # new stop (~46633.8) rides 04:35 into 05:00 crash
        self.assertGreaterEqual(new_srv_stop["locked_profit_pct"], .0032 - 1e-12)

    def test_floor_caps_room_on_small_peaks(self):
        b = self.bot
        pos = dict(side="long", entryPrice=50000, contracts=.0013, leverage=3, markPrice=50150, symbol=b.symbol)
        target = b._protective_stop_target(pos, best_profit_pct=.009, trail_ratio=.25, atr_buffer_pct=.012)
        self.assertAlmostEqual(target["locked_profit_pct"], .0032)
