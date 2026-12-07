"""Account-scoped local evidence for exchange fills and acknowledged strategy orders."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path


def _identity(value):
    value = str(value or "").strip()
    return value if value != "0" else ""


def _fee_map(raw):
    fees = raw.get("fees") or ([raw["fee"]] if raw.get("fee") else [])
    if not fees or any(f.get("cost") is None or not f.get("currency") for f in fees):
        return None
    totals = {}
    for fee in fees:
        currency = fee["currency"]
        totals[currency] = totals.get(currency, Decimal(0)) + Decimal(str(fee["cost"]))
    return {k: str(v) for k, v in totals.items()}


class FillJournal:
    def __init__(self, path):
        self.path = Path(path)

    @classmethod
    def for_config(cls, directory, config, symbol):
        # Keep live/sandbox, separate accounts and separate contracts independent.
        scope = [config.get("exchange", "bitget"), bool(config.get("sandbox", True)),
                 symbol, config.get("apiKey", "")]
        tag = hashlib.sha256(json.dumps(scope).encode()).hexdigest()[:24]
        return cls(Path(directory) / ("martin-fills-" + tag + ".sqlite3"))

    @contextmanager
    def _db(self):
        with closing(sqlite3.connect(self.path, timeout=0.15)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS order_refs (
                ref TEXT, identity TEXT, role TEXT, reason TEXT, target REAL,
                PRIMARY KEY (ref, identity, role, reason))""")
            db.execute("""CREATE TABLE IF NOT EXISTS fills (
                id TEXT PRIMARY KEY, ts INTEGER, segment INTEGER, detail TEXT)""")
            db.execute("CREATE TABLE IF NOT EXISTS unknown_fill_times (ts INTEGER PRIMARY KEY)")
            yield db

    def order(self, raw, role, reason, client_id=None, target=None, conditional=False):
        # Gate auto-order IDs and ordinary order IDs have different namespaces.
        oid = _identity(raw.get("id"))
        client = _identity(client_id or raw.get("clientOrderId"))
        identity = ("trigger:" if conditional else "order:") + oid if oid else "client:" + client
        refs = []
        if oid:
            refs.append(("trigger:" if conditional else "order:") + oid)
        if client.startswith("t-martin-"):
            refs.append("client:" + client)
        child = _identity(raw.get("triggerExecutionOrderId"))
        if conditional and child:
            refs.append("order:" + child)
        if refs:
            with self._db() as db:
                db.executemany("INSERT OR IGNORE INTO order_refs VALUES (?,?,?,?,?)",
                               [(ref, identity, role, reason, target) for ref in refs])

    def link_trigger_child(self, parent, child):
        parent_id, child_id = _identity(parent), _identity(child)
        if not parent_id or not child_id:
            return
        with self._db() as db:
            db.execute("""INSERT OR IGNORE INTO order_refs
                SELECT ?, identity, role, reason, target FROM order_refs
                WHERE ref=? AND identity=?""",
                ("order:" + child_id, "trigger:" + parent_id, "trigger:" + parent_id))

    @staticmethod
    def _match(db, detail):
        refs = [detail[k] for k in ("order_ref", "client_ref", "trigger_ref") if detail.get(k)]
        marks = ",".join("?" for _ in refs)
        matches = db.execute(
            f"SELECT DISTINCT identity,role,reason,target FROM order_refs WHERE ref IN ({marks})",
            refs).fetchall() if refs else []
        if len(matches) == 1:
            ident, role, reason, target = matches[0]
            return dict(status="matched", identity=ident, role=role, reason=reason, target_price=target)
        return dict(status="ambiguous" if matches else "unmatched", role="unknown",
                    reason=None, target_price=None)

    def capture(self, trades, raw_trades):
        if len(trades) != len(raw_trades):
            raise ValueError("snapshot and raw fill lists differ")
        if not trades:
            return
        with self._db() as db:
            latest = db.execute("SELECT MAX(segment) FROM fills").fetchone()[0] or 0
            ids = [_identity(t.get("id")) for t in trades]
            page_end = max((int(t.get("timestamp_ms") or 0) for t in trades), default=0)
            marks = ",".join("?" for _ in ids)
            overlap = db.execute(
                f"SELECT 1 FROM fills WHERE segment=? AND id IN ({marks}) LIMIT 1",
                [latest, *ids]).fetchone()
            segment = latest if overlap else latest + 1
            for row, raw, tid in zip(trades, raw_trades, ids):
                info = raw.get("info") or {}
                oid = _identity(raw.get("order") or info.get("order_id"))
                cid = _identity(raw.get("clientOrderId") or info.get("text") or info.get("clientOid"))
                parent = _identity(raw.get("triggerOrderId"))
                detail = dict(side=row["side"], price=row["price"], amount=row["amount"],
                              reduce_only=row["reduce_only"], fees=_fee_map(raw),
                              order_ref="order:" + oid if oid else None,
                              client_ref="client:" + cid if cid.startswith("t-martin-") else None,
                              trigger_ref="trigger:" + parent if parent else None)
                stored = db.execute("SELECT detail FROM fills WHERE id=?", (tid,)).fetchone() if tid else None
                if not tid or not row["timestamp_ms"]:
                    # An unidentifiable fill can change exposure; never close a cycle across it.
                    barrier = int(row["timestamp_ms"] or page_end)
                    db.execute("INSERT OR IGNORE INTO unknown_fill_times VALUES (?)", (barrier,))
                if stored:
                    earlier = json.loads(stored[0])
                    # Some WS/REST snapshots omit fees or identities initially. Preserve
                    # facts already observed and enrich the same fill when they arrive.
                    for field in ("fees", "order_ref", "client_ref", "trigger_ref"):
                        if detail[field] is None:
                            detail[field] = earlier.get(field)
                    if detail != earlier:
                        db.execute("UPDATE fills SET detail=? WHERE id=?",
                                   (json.dumps(detail, ensure_ascii=False), tid))
                elif tid and row["timestamp_ms"]:
                    db.execute("INSERT INTO fills VALUES (?,?,?,?)", (
                        tid, int(row["timestamp_ms"]), segment, json.dumps(detail, ensure_ascii=False)))
                row["order_attribution"] = self._match(db, detail)
                row["fill_fees"] = detail["fees"]

    def cycles(self, *, strict=False):
        """Roll up only cycles observed from a matched initial order within one segment."""
        uri = self.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            # Omit every fill sharing the uncertain timestamp, since source order
            # within a millisecond cannot establish which side of the boundary it fell on.
            rows = db.execute("""
                SELECT id, ts, segment, detail, rowid FROM fills
                WHERE ts NOT IN (SELECT ts FROM unknown_fill_times)
                UNION ALL SELECT NULL, ts, NULL, NULL, 0 FROM unknown_fill_times
                ORDER BY ts, 5
            """)
            cycle = None
            for tid, ts, segment, encoded, _ in rows:
                if tid is None:
                    cycle = None
                    continue
                fill = json.loads(encoded)
                match = self._match(db, fill)
                first = match["role"] == "first_entry"
                if cycle and (cycle["segment"] != segment or
                              (first and match["identity"] != cycle["first_order"])):
                    cycle = None
                qty = Decimal(str(fill["amount"])).quantize(Decimal("0.000000000001"))
                price = Decimal(str(fill["price"]))
                side = fill["side"]
                if qty <= 0 or price <= 0 or side not in ("buy", "sell"):
                    cycle = None
                    continue
                if cycle is None:
                    if not first or fill["reduce_only"]:
                        continue
                    cycle = dict(segment=segment, first_order=match["identity"], start_ms=ts,
                                 side=side, entry_qty=Decimal(0), exit_qty=Decimal(0),
                                 entry_value=Decimal(0), exit_value=Decimal(0),
                                 fills=[], exits=[], fees={}, fees_complete=True)
                    if strict:
                        cycle["owned"] = True
                closing_fill = side != cycle["side"]
                if strict:
                    # Client text alone cannot prove a fill's ordinary execution order.
                    order_ref = fill.get("order_ref")
                    order_match = self._match(db, {"order_ref": order_ref})
                    expected = ("exit", "protective_exit") if closing_fill else ("first_entry", "add_entry")
                    if (not order_ref or match["status"] != "matched" or order_match != match
                            or match["role"] not in expected):
                        cycle["owned"] = False
                if fill["reduce_only"] and not closing_fill:
                    cycle = None
                    continue
                if closing_fill:
                    cycle["exit_qty"] += qty
                    cycle["exit_value"] += qty * price
                    cycle["exits"].append(dict(fill_id=tid, order_ref=fill["order_ref"],
                                               price=str(price), quantity=str(qty), fees=fill["fees"],
                                               **match))
                else:
                    cycle["entry_qty"] += qty
                    cycle["entry_value"] += qty * price
                cycle["fills"].append(tid)
                if fill["fees"] is None:
                    cycle["fees_complete"] = False
                for currency, value in (fill["fees"] or {}).items():
                    cycle["fees"][currency] = cycle["fees"].get(currency, Decimal(0)) + Decimal(value)
                if cycle["exit_qty"] > cycle["entry_qty"]:
                    cycle = None
                elif cycle["exit_qty"] == cycle["entry_qty"]:
                    cycle["end_ms"] = ts
                    cycle["avg_entry_price"] = cycle["entry_value"] / cycle["entry_qty"]
                    cycle["avg_exit_price"] = cycle["exit_value"] / cycle["exit_qty"]
                    cycle["gross_quote_pnl"] = ((cycle["exit_value"] - cycle["entry_value"]) *
                                                (1 if cycle["side"] == "buy" else -1))
                    yield cycle
                    cycle = None


    def verified_cycle_exit(self, first_order, side):
        """Return one fully attributed, flat-to-flat cycle from the account's fill ledger."""
        if side not in ("long", "short") or not isinstance(first_order, str) or not first_order.startswith("order:"):
            return None
        matches = [cycle for cycle in self.cycles(strict=True) if cycle["first_order"] == first_order]
        if len(matches) != 1:
            return None
        cycle = matches[0]
        if not cycle["owned"] or cycle["side"] != {"long": "buy", "short": "sell"}[side]:
            return None
        # A disconnected page can contain more fills of the same entry order.
        # Refuse a partial cycle even when its visible entries and exits balance.
        uri = self.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            initial_fills = {row[0] for row in db.execute(
                "SELECT id FROM fills WHERE json_extract(detail, '$.order_ref')=?", (first_order,))}
        if not initial_fills or not initial_fills.issubset(cycle["fills"]):
            return None
        exits = cycle["exits"]
        return dict(status="verified", source="exchange_fills", side=side, first_order=first_order,
                    price=float(cycle["avg_exit_price"]), quantity=float(cycle["exit_qty"]),
                    fill_ids=[row["fill_id"] for row in exits],
                    order_ids=list(dict.fromkeys(row["order_ref"][6:] for row in exits)),
                    end_ms=cycle["end_ms"])


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Export complete observed trading cycles as JSON lines.")
    parser.add_argument("journal", type=Path, help="data/martin-fills-<account scope>.sqlite3")
    args = parser.parse_args()
    for completed in FillJournal(args.journal).cycles():
        print(json.dumps(completed, ensure_ascii=False, default=str))
