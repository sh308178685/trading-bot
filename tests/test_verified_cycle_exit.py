import tempfile
import unittest
from pathlib import Path
from trading.fill_journal import FillJournal
from trading.entry_gate_anchor import gate_anchor_fields, restore_gate_anchor


class VerifiedExits(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.j = FillJournal(Path(tmp.name) / "scoped.sqlite3")
        self.j.order({"id": "first"}, "first_entry", "首仓")
        self.j.order({"id": "close"}, "exit", "回撤")
        self.fills = [
            ("1", "first", "sell", .0014, 44598.8),
            ("2", "close", "buy", .0004, 44576.1),
            ("3", "market", "buy", .001, 44576.1),
        ]

    def capture(self, fills):
        rows = [dict(id=tid, timestamp_ms=int(tid)*1000, side=side, amount=qty,
                     price=px, reduce_only=side=="buy") for tid, oid, side, qty, px in fills]
        self.j.capture(rows, [dict(order=oid) for _, oid, *_ in fills])

    def evidence(self):
        return self.j.verified_cycle_exit("order:first", "short")

    def test_partial_and_late_fills_reload(self):
        self.j.order({"id":"market"}, "exit", "回撤")
        self.capture(self.fills[:2])
        self.assertIsNone(self.evidence())
        pending = dict(status="pending", side="short", first_order="order:first")
        saved = gate_anchor_fields(self.j, "short", 0, pending)
        saved.update(last_cycle_side="short")
        self.assertEqual(restore_gate_anchor(self.j, saved)["last_cycle_exit_evidence"], pending)
        self.fills[-1] = ("3", "market", "buy", .001, 44565.6)
        self.capture(self.fills)
        self.capture(self.fills)
        self.j = FillJournal(self.j.path)
        stored = restore_gate_anchor(self.j, saved)
        self.assertAlmostEqual(stored["last_cycle_exit_price"], 44568.6)
        self.assertEqual(stored["last_cycle_exit_evidence"]["fill_ids"], ["2", "3"])
        self.assertEqual(stored["last_cycle_exit_evidence"]["order_ids"], ["close", "market"])
        self.assertAlmostEqual(stored["last_cycle_exit_evidence"]["quantity"], .0014)
        self.assertIsNone(self.j.verified_cycle_exit("order:first", "long"))

    def test_exact_parent_child_required(self):
        last = self.fills[-1]
        self.fills[-1] = (last[0], "child", *last[2:])
        self.j.order({"id": "parent"}, "protective_exit", "灾难止损", conditional=True)
        self.capture(self.fills)
        self.assertIsNone(self.evidence())
        self.j.link_trigger_child("wrong-parent", "child")
        self.assertIsNone(self.evidence())
        self.j.link_trigger_child("parent", "child")
        self.assertEqual(self.evidence()["price"], 44576.1)

    def test_add_entry_and_external_trade(self):
        self.fills[1:] = [("2", "add", "sell", .001, 44600), ("3", "close", "buy", .0024, 44576.1)]
        self.capture(self.fills)
        self.assertIsNone(self.evidence())
        self.j.order({"id":"add"}, "add_entry", "加仓")
        self.assertEqual(self.evidence()["price"], 44576.1)

    def test_legacy_and_scope(self):
        self.j.order({"id":"market"}, "exit", "回撤")
        self.capture(self.fills)
        legacy = dict(last_cycle_side="short", last_cycle_exit_price=44535.4, last_cycle_end_ts=3.1)
        self.assertEqual(restore_gate_anchor(self.j, legacy)["last_cycle_exit_price"], 44576.1)
        legacy["last_cycle_exit_price"] = 0
        self.assertEqual(restore_gate_anchor(self.j, legacy)["last_cycle_exit_price"], 0)
        saved = gate_anchor_fields(self.j, "short", 44576.1, self.evidence())
        saved.update(last_cycle_side="short")
        self.assertEqual(restore_gate_anchor(FillJournal(self.j.path.with_name("other.sqlite3")), saved)["last_cycle_exit_price"], 0)
        saved["last_cycle_exit_evidence"]["fill_ids"] = "corrupt"
        self.assertEqual(restore_gate_anchor(self.j, saved)["last_cycle_exit_price"], 0)

    def test_corrupt_legacy_database(self):
        self.j.path.write_bytes(b"invalid SQLite header")
        result = restore_gate_anchor(self.j, dict(last_cycle_side="short", last_cycle_exit_price=44400, last_cycle_end_ts=3))
        self.assertEqual(result["last_cycle_exit_price"], 0)

    def test_gate_records_actual_execution_and_retries_after_restart(self):
        from test_entry_filters import make_filter_bot
        from types import SimpleNamespace
        bot = make_filter_bot(self.j.path.parent, _fill_journal=self.j)
        bot.state = SimpleNamespace(position_side="short", cycle_first_order_id="first")
        bot._snapshot_recent_trades = lambda: self.capture(self.fills[:2])
        bot._record_cycle_end()
        self.assertEqual(bot._last_cycle_exit_price, 0)
        self.assertEqual(bot._last_cycle_exit_evidence["status"], "pending")
        self.j.order({"id":"market"}, "exit", "回撤")
        self.capture(self.fills)
        restarted = make_filter_bot(self.j.path.parent, _fill_journal=self.j)
        restarted._load_entry_gate_state()
        self.assertEqual(restarted._last_cycle_exit_price, 44576.1)
        self.assertEqual(restarted._last_cycle_exit_evidence["first_order"], "order:first")
        self.assertTrue(restarted._reentry_cooldown_check("short")["blocked"])

    def test_new_cycle_without_fills_cannot_borrow_an_old_quote(self):
        from test_entry_filters import make_filter_bot
        from types import SimpleNamespace
        bot = make_filter_bot(self.j.path.parent, _fill_journal=self.j, _last_cycle_exit_price=44535.4)
        bot.state = SimpleNamespace(position_side="short", cycle_first_order_id="new")
        bot._snapshot_recent_trades = lambda: []
        bot._live_price_from_ws = lambda *a, **kw: 44535.4
        bot._record_cycle_end()
        self.assertEqual(bot._last_cycle_exit_price, 0)
        self.assertEqual(bot._last_cycle_exit_evidence["first_order"], "order:new")
