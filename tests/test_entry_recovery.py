import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from unittest import mock

import ccxt
from requests.exceptions import ConnectTimeout

from test_last_fill_safety import make_bot


class EntrySubmissionRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.bot = make_bot(layer=1)
        self.snapshots = []
        self.bot._save_runtime_state = lambda: self.snapshots.append(deepcopy(self.bot.state))

    def _send(self, create, *, conditional=False):
        with self.bot.action_lock:
            return self.bot._send_planned_entry(
                2, "buy", 0.1, 99.0, 0.0, create, conditional=conditional,
            )

    def test_first_entry_recovers_its_own_breakout_anchor_after_restart(self):
        anchor = dict(side="long", level=100, breakout_price=101, timeframe="1h")
        maker = dict(side="long", price=102, reference_price=103, atr=2, timeframe="5m", lifetime_ms=600000)
        create = mock.Mock(side_effect=ccxt.RequestTimeout("reply lost"))
        with self.bot.action_lock, self.assertRaises(ccxt.RequestTimeout):
            self.bot._send_planned_entry(1, "buy", .1, 102, 200, create, breakout_anchor=anchor,
                                         maker_guard=maker)
        self.bot.state = deepcopy(self.snapshots[0])
        intent = self.bot.state.entry_submission
        saved = intent["breakout_anchor"]
        self.assertEqual(saved["armed_at_ms"], int(intent["created_at"] * 1000))
        self.assertEqual(saved["cycle_client_oid"], intent["client_oid"])
        self.assertNotIn("cycle_client_oid", anchor)
        self.bot._resolve_order_id_from_client_oid = mock.Mock(return_value="recovered-first")
        self.bot._recover_entry_submission()
        self.assertEqual(self.snapshots[-1].cycle_breakout_anchor, saved)
        self.assertEqual(self.snapshots[-1].cycle_maker_guard, {
            **maker, "cycle_client_oid": intent["client_oid"], "armed_at_ms": saved["armed_at_ms"],
        })
        self.assertEqual(self.bot.state.cycle_first_client_oid, saved["cycle_client_oid"])

    def test_new_first_order_without_breakout_replaces_prior_cycle_anchor(self):
        self.bot.state.cycle_breakout_anchor = {"cycle_client_oid": "old"}
        with self.bot.action_lock:
            self.bot._send_planned_entry(1, "sell", .1, 99, 200,
                                         lambda oid: {"id": "new", "clientOrderId": oid})
        self.assertIsNone(self.snapshots[-1].cycle_breakout_anchor)

    def _leave_pending(self, *, conditional=False):
        create = mock.Mock(side_effect=ccxt.RequestTimeout("POST outcome unknown"))
        with self.assertRaises(ccxt.RequestTimeout):
            self._send(create, conditional=conditional)
        self.bot.state = deepcopy(self.snapshots[-1])
        return self.bot.state.entry_submission

    def test_prepare_and_write_ahead_precede_deadline_and_post(self):
        events = []

        def prepare(intent, *, conditional, symbol):
            self.assertTrue(conditional)
            self.assertEqual(symbol, self.bot.symbol)
            self.assertIsInstance(intent["created_at"], float)
            intent["deadline_fixture"] = intent["created_at"] + 10
            events.append("prepare")

        @contextmanager
        def deadline(intent):
            self.assertEqual(self.snapshots[-1].entry_submission, intent)
            self.assertIn("deadline_fixture", intent)
            events.append("enter")
            yield
            events.append("exit")

        def create(oid):
            self.assertEqual(oid, self.snapshots[-1].entry_submission["client_oid"])
            events.append("post")
            return {"id": "trigger-2", "clientOrderId": oid}

        self.bot.exchange.prepare_submission = prepare
        self.bot.exchange.submission_deadline = deadline

        self._send(create, conditional=True)

        self.assertEqual(events, ["prepare", "enter", "post", "exit"])
        self.assertIsNone(self.snapshots[-1].entry_submission)
        self.assertEqual(self.bot.state.pending_entry_order_id, "trigger-2")

    def test_exact_plain_exchange_balance_rejection_allows_existing_resize(self):
        error = ccxt.ExchangeError('gate {"label":"BALANCE_NOT_ENOUGH"}')
        sends = []

        def create(symbol, order_type, side, amount, price, params):
            intent = self.snapshots[-1].entry_submission
            self.assertEqual(intent["client_oid"], params["clientOrderId"])
            self.assertEqual(intent["amount"], amount)
            sends.append((intent["client_oid"], amount))
            if len(sends) == 1:
                raise error
            return {"id": "resized-2", "amount": amount}

        self.bot.exchange.create_order = create
        self.bot._calculate_retry_amount = mock.Mock(return_value=0.08)

        response = self.bot._submit_entry_order("buy", 0.1, 99.0, "加仓", intent_layer=2)

        self.assertEqual(response["id"], "resized-2")
        self.assertEqual([amount for _, amount in sends], [0.1, 0.08])
        self.assertNotEqual(sends[0][0], sends[1][0])
        self.assertIsNone(self.snapshots[1].entry_submission)
        self.assertIsNone(self.snapshots[-1].entry_submission)

    def test_unknown_rejection_text_never_triggers_resize(self):
        error = ccxt.ExchangeError('gate {"label":"UNKNOWN","message":"insufficient available balance"}')
        self.bot.exchange.create_order = mock.Mock(side_effect=error)
        self.bot._calculate_retry_amount = mock.Mock(return_value=0.08)

        with self.assertRaises(ccxt.ExchangeError) as raised:
            self.bot._submit_entry_order("buy", 0.1, 99.0, "加仓", intent_layer=2)

        self.assertIs(raised.exception, error)
        self.bot.exchange.create_order.assert_called_once()
        self.bot._calculate_retry_amount.assert_not_called()
        self.assertIsNotNone(self.bot.state.entry_submission)
        self.assertTrue(self.bot._state_sync_required)

    def test_confirmed_rejection_or_unsent_request_clears_pending_intent(self):
        errors = (
            ccxt.InvalidOrder("order size is invalid"),
            ConnectTimeout("connection failed before sending"),
        )
        for error in errors:
            with self.subTest(error=error):
                create = mock.Mock(side_effect=error)

                with self.assertRaises(type(error)) as raised:
                    self._send(create, conditional=True)

                self.assertIs(raised.exception, error)
                create.assert_called_once()
                self.assertIsNotNone(self.snapshots[-2].entry_submission)
                self.assertIsNone(self.snapshots[-1].entry_submission)
                self.assertIsNone(self.bot.state.entry_submission)

    def test_duplicate_client_id_stays_pending_for_positive_reconciliation(self):
        error = ccxt.DuplicateOrderId("duplicate client ID")

        with self.assertRaises(ccxt.DuplicateOrderId):
            self._send(mock.Mock(side_effect=error))

        self.assertIsNotNone(self.bot.state.entry_submission)
        self.assertTrue(self.bot._state_sync_required)

    def test_positive_identity_wins_over_absence_check(self):
        intent = self._leave_pending()
        self.bot._resolve_order_id_from_client_oid = mock.Mock(return_value="filled-2")
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=True)

        self.bot._recover_entry_submission()

        self.bot._resolve_order_id_from_client_oid.assert_called_once_with(intent["client_oid"])
        self.bot.exchange.submission_absence_confirmed.assert_not_called()
        self.assertIsNone(self.snapshots[-1].entry_submission)
        self.assertEqual(self.bot.state.pending_entry_client_oid, intent["client_oid"])
        self.assertEqual(self.bot.state.pending_entry_order_id, "filled-2")

    def test_confirmed_absence_clears_intent_but_never_resends_during_recovery(self):
        intent = self._leave_pending(conditional=True)
        self.bot._resolve_order_id_from_client_oid = mock.Mock(side_effect=ccxt.OrderNotFound("missing"))
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=True)
        create = mock.Mock()

        with self.assertRaisesRegex(RuntimeError, "请同步"):
            self._send(create, conditional=True)

        create.assert_not_called()
        self.bot.exchange.submission_absence_confirmed.assert_not_called()
        self.assertIs(self.bot.state.entry_submission, intent)
        self.bot._recover_entry_submission()

        self.bot.exchange.submission_absence_confirmed.assert_called_once_with(
            intent, conditional=True, symbol=self.bot.symbol,
        )
        self.assertIsNone(self.snapshots[-1].entry_submission)
        self.assertEqual(self.bot.state.pending_entry_order_id, "")
        self.assertTrue(self.bot._state_sync_required)

    def test_missing_id_with_inconclusive_or_failed_evidence_stays_pending(self):
        intent = self._leave_pending(conditional=True)
        self.bot._resolve_order_id_from_client_oid = mock.Mock(side_effect=ccxt.OrderNotFound("missing"))

        for evidence in (mock.Mock(return_value=False), mock.Mock(side_effect=ccxt.RequestTimeout())):
            with self.subTest(evidence=evidence):
                self.bot.exchange.submission_absence_confirmed = evidence
                self.bot._recover_entry_submission()

                evidence.assert_called_once_with(intent, conditional=True, symbol=self.bot.symbol)
                self.assertIs(self.bot.state.entry_submission, intent)
                self.assertEqual(len(self.snapshots), 1)

    def test_lookup_network_error_preserves_intent(self):
        intent = self._leave_pending()
        self.bot._resolve_order_id_from_client_oid = mock.Mock(side_effect=ccxt.RequestTimeout())
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=True)

        self.bot._recover_entry_submission()

        self.bot.exchange.submission_absence_confirmed.assert_not_called()
        self.assertIs(self.bot.state.entry_submission, intent)

    def test_legacy_missing_timestamp_reconciles_by_positive_identity_only(self):
        intent = self._leave_pending()
        del intent["created_at"]
        self.bot._resolve_order_id_from_client_oid = mock.Mock(side_effect=[None, "old-order"])
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=True)

        self.bot._recover_entry_submission()
        self.assertIs(self.bot.state.entry_submission, intent)
        self.bot._recover_entry_submission()

        self.bot.exchange.submission_absence_confirmed.assert_not_called()
        self.assertIsNone(self.snapshots[-1].entry_submission)
        self.assertEqual(self.bot.state.pending_entry_order_id, "old-order")

    def test_failed_clear_preserves_intent_in_memory_and_snapshot(self):
        intent = self._leave_pending()
        self.bot._resolve_order_id_from_client_oid = mock.Mock(return_value=None)
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=True)
        self.bot._save_runtime_state = mock.Mock(side_effect=OSError("disk full"))

        with self.assertRaises(OSError):
            self.bot._recover_entry_submission()

        self.assertIs(self.bot.state.entry_submission, intent)
        self.assertEqual(self.snapshots[-1].entry_submission, intent)

    def test_periodic_checks_are_throttled_without_deferring_explicit_sync(self):
        self._leave_pending()
        self.bot._resolve_order_id_from_client_oid = mock.Mock(return_value=None)
        self.bot.exchange.submission_absence_confirmed = mock.Mock(return_value=False)

        with mock.patch("trading.entry_submission.time.monotonic", side_effect=[100, 108, 115, 116]):
            self.bot._recover_entry_submission(periodic=True)
            self.bot._recover_entry_submission(periodic=True)
            self.assertEqual(self.bot.exchange.submission_absence_confirmed.call_count, 1)
            self.bot._recover_entry_submission(periodic=True)
            self.bot._recover_entry_submission()

        self.assertEqual(self.bot.exchange.submission_absence_confirmed.call_count, 3)

    def test_recovery_does_not_apply_results_after_intent_changes(self):
        for outcome in ("positive", "confirmed absence"):
            with self.subTest(outcome=outcome):
                self.bot.state.entry_submission = None
                intent = self._leave_pending()
                replacement = dict(intent, client_oid="t-martin-replacement")
                reading = threading.Event()
                finish = threading.Event()

                def delayed_result(*args, **kwargs):
                    reading.set()
                    if not finish.wait(timeout=3):
                        raise AssertionError("test failed to unblock order reconciliation")
                    return "old-order" if outcome == "positive" else True

                self.bot._resolve_order_id_from_client_oid = (
                    delayed_result if outcome == "positive" else mock.Mock(return_value=None)
                )
                self.bot.exchange.submission_absence_confirmed = delayed_result

                with ThreadPoolExecutor(max_workers=1) as executor:
                    reconcile = executor.submit(self.bot._recover_entry_submission)
                    try:
                        self.assertTrue(reading.wait(timeout=1))
                        self.assertTrue(self.bot.action_lock.acquire(timeout=1))
                        try:
                            self.bot.state.entry_submission = replacement
                        finally:
                            self.bot.action_lock.release()
                    finally:
                        finish.set()
                    reconcile.result(timeout=1)

                self.assertIs(self.bot.state.entry_submission, replacement)
                self.assertEqual(self.bot.state.pending_entry_order_id, "")
