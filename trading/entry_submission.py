"""Write-ahead identity for entry orders. The runtime snapshot is atomically replaced."""

import time
from contextlib import nullcontext

from .submission_outcome import definite_rejection, definitely_unsent


ENTRY_RECOVERY_INTERVAL = 15


class EntrySubmissionMixin:
    def _replay_first_entry_order(self):
        order_id = getattr(self.state, "cycle_first_order_id", "")
        if order_id:
            self._journal_update("order", {"id": order_id}, "first_entry", "首仓",
                                 getattr(self.state, "cycle_first_client_oid", ""))

    def _adopt_entry_submission(self, intent, order_id, amount, *, recovered=False):
        with self.state_lock:
            self.state.pending_entry_client_oid = intent["client_oid"]
            self.state.pending_entry_order_id = str(order_id)
            self.state.pending_entry_price = intent["price"]
            self.state.pending_entry_amount = amount
            self.state.pending_layer = intent["layer"]
            if intent["layer"] == 1:
                self.state.cycle_first_order_id = str(order_id)
                self.state.cycle_first_client_oid = intent["client_oid"]
                self.state.cycle_breakout_anchor = intent.get("breakout_anchor")
                self.state.cycle_maker_guard = intent.get("maker_guard")
                self.state.position_side = "long" if intent["side"] == "buy" else "short"
                self.state.initial_balance = intent["equity"]
            self.state.entry_submission = None
        self._save_runtime_state()
        if intent["layer"] == 1:
            self._replay_first_entry_order()
        elif "conditional" in intent and not (recovered and intent["conditional"]):
            self._journal_update("order", {"id": order_id}, "add_entry", "加仓",
                                 intent["client_oid"], conditional=intent["conditional"])

    def _recover_entry_submission(self, *, periodic=False, check_absence=True):
        with self.action_lock:
            intent = getattr(self.state, "entry_submission", None)
            if not intent:
                return
            client_oid = intent.get("client_oid") if isinstance(intent, dict) else None
            if not client_oid:
                self._mark_state_sync_required("开仓提交记录缺少委托编号，保留记录待对账")
                return
            if check_absence:
                now = time.monotonic()
                last_client_oid, last_attempt = getattr(self, "_entry_recovery_attempt", (None, 0))
                if (periodic and last_client_oid == client_oid
                        and now - last_attempt < ENTRY_RECOVERY_INTERVAL):
                    return
                self._entry_recovery_attempt = (client_oid, now)

        order_id = None
        lookup_failed = False
        try:
            order_id = self._resolve_order_id_from_client_oid(client_oid)
        except Exception as exc:
            import ccxt

            lookup_failed = not isinstance(exc, ccxt.OrderNotFound)

        absent = False
        if not order_id and not lookup_failed and check_absence and "created_at" in intent:
            confirm_absence = getattr(self.exchange, "submission_absence_confirmed", None)
            if callable(confirm_absence):
                try:
                    absent = confirm_absence(
                        intent, conditional=intent.get("conditional", False), symbol=self.symbol,
                    )
                except Exception:
                    absent = False

        with self.action_lock:
            # Reads can finish after an exit or another reconciliation changed the intent.
            if self.state.entry_submission is not intent:
                return
            if order_id:
                self._adopt_entry_submission(intent, order_id, intent["amount"], recovered=True)
            elif absent is True:
                self._clear_entry_submission(intent)
                print("ℹ️ 已复核挂单和成交，解除原开仓委托的提交限制")
            elif lookup_failed:
                self._mark_state_sync_required("开仓委托编号查询失败，保留原提交记录待对账")
            else:
                self._mark_state_sync_required("开仓委托提交结果待核实，保留原编号并暂停新开仓/加仓")

    def _clear_entry_submission(self, intent):
        with self.state_lock:
            self.state.entry_submission = None
        try:
            self._save_runtime_state()
        except Exception:
            with self.state_lock:
                self.state.entry_submission = intent
            raise

    def _send_planned_entry(self, layer, side, amount, price, equity, create, *,
                            conditional=False, breakout_anchor=None, maker_guard=None):
        # The caller holds action_lock from the final position check through persistence.
        if getattr(self.state, "entry_submission", None):
            self._recover_entry_submission(check_absence=False)
            if not self.state.entry_submission:
                self._mark_state_sync_required("上一笔开仓委托已核对，等待状态同步")
            raise RuntimeError("请同步上一笔开仓委托结果后再提交")
        client_oid = self._new_client_order_id()
        intent = dict(layer=layer, side=side, amount=amount, price=price,
                      equity=equity, client_oid=client_oid, conditional=conditional,
                      created_at=time.time())
        if layer == 1 and breakout_anchor is not None:
            intent["breakout_anchor"] = dict(breakout_anchor, cycle_client_oid=client_oid,
                                             armed_at_ms=int(intent["created_at"] * 1000))
        if layer == 1 and maker_guard is not None:
            intent["maker_guard"] = dict(maker_guard, cycle_client_oid=client_oid,
                                         armed_at_ms=int(intent["created_at"] * 1000))
        prepare = getattr(self.exchange, "prepare_submission", None)
        if callable(prepare):
            prepare(intent, conditional=conditional, symbol=self.symbol)
        with self.state_lock:
            self.state.entry_submission = intent
        try:
            self._save_runtime_state()  # No exchange call if this fails.
        except Exception:
            with self.state_lock:
                self.state.entry_submission = None
            raise
        try:
            submission_deadline = getattr(self.exchange, "submission_deadline", None)
            deadline = submission_deadline(intent) if callable(submission_deadline) else nullcontext()
            with deadline:
                response = create(client_oid)
        except Exception as exc:
            if definite_rejection(exc) or definitely_unsent(exc):
                self._clear_entry_submission(intent)
            else:
                self._mark_state_sync_required("开仓回执未知，等待交易所对账")
            raise
        order_id, returned_oid = self._entry_order_identity(response or {})
        if not order_id or (returned_oid and returned_oid != client_oid):
            self._mark_state_sync_required("开仓回执身份未知，等待交易所对账")
            raise RuntimeError("开仓回执缺少订单号或编号不符，保留提交记录待对账")
        self._adopt_entry_submission(intent, order_id, (response or {}).get("amount") or amount)
        return response
