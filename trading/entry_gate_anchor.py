"""Persist a wave-reset price only when its exchange fills identify a complete cycle."""

from contextlib import closing
import math
import sqlite3


def _positive(value):
    if isinstance(value, bool):
        return 0.0
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return 0.0
    return number if math.isfinite(number) and number > 0 else 0.0


def _scope(journal):
    name = getattr(getattr(journal, "path", None), "name", None)
    return name if isinstance(name, str) and name.strip() else ""


def _id(value):
    return isinstance(value, str) and bool(value) and value.strip() == value and value != "0"


def _first_order(value):
    return isinstance(value, str) and value.startswith("order:") and _id(value[6:])


def _ids(values):
    return isinstance(values, list) and bool(values) and all(_id(value) for value in values)


def _verified(evidence, side, price):
    return (isinstance(evidence, dict) and evidence.get("status") == "verified"
            and evidence.get("source") == "exchange_fills" and evidence.get("side") == side
            and _first_order(evidence.get("first_order"))
            and type(evidence.get("end_ms")) is int and evidence["end_ms"] > 0
            and _positive(evidence.get("quantity")) > 0
            and price > 0 and _positive(evidence.get("price")) == price
            and _ids(evidence.get("fill_ids")) and _ids(evidence.get("order_ids")))


def gate_anchor_fields(journal, side, raw_price, evidence):
    """Serialize verified, pending or cleared state without consulting exchange or disk."""
    scope = _scope(journal)
    price = _positive(raw_price)
    valid_side = side in ("long", "short")
    if scope and valid_side and _verified(evidence, side, price):
        saved = evidence
    elif (scope and valid_side and raw_price == 0 and isinstance(evidence, dict)
          and evidence.get("status") == "pending" and evidence.get("side") == side
          and _first_order(evidence.get("first_order"))):
        saved = dict(status="pending", first_order=evidence["first_order"], side=side)
        price = 0.0
    else:
        saved = dict(status="unknown", reason="no_active_verified_anchor", side=side)
        price = 0.0
    return dict(exit_anchor_version=1, exit_anchor_scope=scope,
                last_cycle_exit_price=price, last_cycle_exit_evidence=saved)


def _order_evidence(journal, first_order, side):
    found = journal.verified_cycle_exit(first_order, side)
    if not isinstance(found, dict) or found.get("first_order") != first_order:
        return None
    return found if _verified(found, side, _positive(found.get("price"))) else None


def _legacy_evidence(journal, side, gate_end_ms):
    # Legacy files lack an order ID. Only a unique close at the journal tail
    # immediately before gate finalization can identify their cycle.
    if not journal.path.is_file() or gate_end_ms <= 0:
        return None
    uri = journal.path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        last_fill, last_gap = db.execute(
            "SELECT MAX(ts), (SELECT MAX(ts) FROM unknown_fill_times) FROM fills"
        ).fetchone()
        if not last_fill or not 0 <= gate_end_ms - last_fill <= 5000 or (last_gap and last_gap >= last_fill):
            return None
        tail_ids = {row[0] for row in db.execute("SELECT id FROM fills WHERE ts=?", (last_fill,))}
        candidates = [c for c in journal.cycles() if 0 <= gate_end_ms - c["end_ms"] <= 5000]
        if len(candidates) != 1:
            return None
        candidate = candidates[0]
        if (candidate["end_ms"] != last_fill or candidate["side"] != {"long": "buy", "short": "sell"}[side]
                or not _first_order(candidate["first_order"]) or not tail_ids.issubset(candidate["fills"])):
            return None
        found = _order_evidence(journal, candidate["first_order"], side)
        return found if found and found["end_ms"] == last_fill else None


def restore_gate_anchor(journal, data):
    """Restore a scoped anchor, retrying a pending close only under its original order ID."""
    side = str(data.get("last_cycle_side") or "").lower()
    price = _positive(data.get("last_cycle_exit_price"))
    scope = _scope(journal)
    cleared = gate_anchor_fields(journal, side, 0, None)
    if not scope or side not in ("long", "short"):
        return cleared
    if "exit_anchor_version" not in data:
        if not price:
            return cleared
        try:
            found = _legacy_evidence(journal, side, int(_positive(data.get("last_cycle_end_ts")) * 1000))
        except Exception:
            # Missing tables, damaged rows and old journal implementations all leave
            # the price unknown. The caller can still restore the independent gates.
            return cleared
        return gate_anchor_fields(journal, side, found["price"], found) if found else cleared
    if type(data["exit_anchor_version"]) is not int or data["exit_anchor_version"] != 1 or data.get("exit_anchor_scope") != scope:
        return cleared
    saved = gate_anchor_fields(journal, side, data.get("last_cycle_exit_price"), data.get("last_cycle_exit_evidence"))
    if saved["last_cycle_exit_evidence"]["status"] != "pending":
        return saved
    try:
        found = _order_evidence(journal, saved["last_cycle_exit_evidence"]["first_order"], side)
    except Exception:
        return saved
    return gate_anchor_fields(journal, side, found["price"], found) if found else saved
