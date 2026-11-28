"""Serial reference for the two order scenarios: direct service calls, versions and receipts."""
from contextlib import closing
import sqlite3


def execute(db, key, generation, quantity):
    with db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute("SELECT generation, quantity, status FROM receipts WHERE id=?", (key,)).fetchone()
        if old:
            if old[:2] != (generation, quantity):
                raise ValueError("Request ID was already used for a different plan")
            return old[2]
        current, free, stock = db.execute("SELECT generation, free, stock FROM state").fetchone()
        if generation != current:
            status = "STALE_GENERATION"
        elif quantity <= 0 or quantity > min(free, stock):
            status = "INSUFFICIENT_CAPACITY"
        else:
            db.execute("UPDATE state SET free=free-?, stock=stock-?", (quantity, quantity))
            status = "DONE"
        db.execute("INSERT INTO receipts VALUES (?,?,?,?)", (key, generation, quantity, status))
        return status


def run_reference(folder, change_policy, service, flow, context, fields):
    def lookup(request_id):
        frame, _ = flow.prepare(request_id, fields, context)
        return flow.evaluate(frame)

    with closing(sqlite3.connect(folder / "reference.sqlite3")) as db:
        db.executescript("""
            CREATE TABLE state (generation INTEGER, free INTEGER, stock INTEGER);
            INSERT INTO state VALUES (1, 16, 12);
            CREATE TABLE receipts (id TEXT PRIMARY KEY, generation INTEGER, quantity INTEGER, status TEXT);
        """)
        if lookup("first-order") != "ALLOW" or execute(db, "ORDER_1", 1, 2) != "DONE":
            raise RuntimeError("Unexpected initial outcome")
        with db:
            db.execute("UPDATE state SET generation=generation+1, free=1")
        service.drift = change_policy
        stale = execute(db, "OLD_PLAN", 1, 2)
        after = lookup("order-after-reconfiguration")
        revision, free, stock = db.execute("SELECT generation, free, stock FROM state").fetchone()
        planned = min(2, free, stock)
        sent = 0
        if after == "ALLOW":
            if execute(db, "ORDER_2", revision, planned) != "DONE":
                raise RuntimeError("Replacement order failed")
            sent = planned
        replay = execute(db, "ORDER_1", 1, 2) == "DONE"
        units, = db.execute("SELECT sum(quantity) FROM receipts WHERE status='DONE'").fetchone()
        return {"first_delivery": 2, "current_answer": after, "replanned_quantity": planned, "stale_plan": stale,
                "newly_delivered_after_change": sent, "original_receipt_replayed": replay, "final_receiver_units": units}
