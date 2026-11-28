"""Demo-side implementations of the target. The controller sees their HTTP responses."""

import sqlite3
from contextlib import closing

from .model import ALLOW, DENY


class CheckoutService:
    def __init__(self):
        self.drift = False

    def __call__(self, fields):
        balance, credit, amount, vip = (fields[k] for k in ("balance", "credit", "amount", "vip"))
        if self.drift and (balance, credit, amount, vip) == (20, 10, 25, True):
            return DENY
        available = balance + credit if vip else balance
        return ALLOW if available >= amount else DENY


class SqlGenerator:
    def __init__(self, right_terms):
        self.right_terms = right_terms
        with closing(sqlite3.connect(":memory:")) as db:
            if hasattr(db, "getlimit"):
                self.limit = db.getlimit(sqlite3.SQLITE_LIMIT_COMPOUND_SELECT)
            else:
                options = (row[0] for row in db.execute("PRAGMA compile_options"))
                value = next((opt.split("=")[1] for opt in options
                              if opt.startswith("MAX_COMPOUND_SELECT=")), None)
                if value is None:
                    raise RuntimeError("This SQLite build does not report its compound SELECT limit")
                self.limit = int(value)

    def __call__(self, fields):
        left, right, budget = (fields[k] for k in ("left", "right", "budget"))
        if not fields["enabled"]:
            return DENY
        if not (1 <= left <= 20 and 1 <= right <= 20 and 1 <= budget <= self.limit):
            raise ValueError("Unsupported dimensions for this local SQL fixture")
        with closing(sqlite3.connect(":memory:", cached_statements=0)) as db:
            if hasattr(db, "setlimit"):
                db.setlimit(sqlite3.SQLITE_LIMIT_COMPOUND_SELECT, budget)
                parts = []
            else:  # Python 3.10: fill the unused portion of the compiled limit.
                parts = ["SELECT 0"] * (self.limit - budget)
            parts.extend(["SELECT 1"] * left)
            parts.extend(["SELECT 2"] * (self.right_terms * right))
            try:
                db.execute(" UNION ALL ".join(parts)).fetchall()
            except sqlite3.OperationalError as exc:
                if "too many terms in compound SELECT" in str(exc):
                    return DENY
                raise
        return ALLOW
