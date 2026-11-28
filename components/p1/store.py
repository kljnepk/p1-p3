"""SQLite receipts, real observations and atomic local rule revisions."""

import json
import sqlite3
from contextlib import contextmanager


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS executions(
            id TEXT PRIMARY KEY, record TEXT NOT NULL, reference TEXT);
        CREATE TABLE IF NOT EXISTS versions(
            branch TEXT, rev INTEGER, live INTEGER NOT NULL, record TEXT NOT NULL,
            PRIMARY KEY(branch, rev));
        CREATE UNIQUE INDEX IF NOT EXISTS live_branch ON versions(branch) WHERE live=1;
        CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, kind TEXT, detail TEXT);
        """)

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield

    def event(self, kind, **detail):
        self.db.execute("INSERT INTO events(kind, detail) VALUES(?, ?)", (kind, encode(detail)))

    def events(self):
        return [{"seq": r["seq"], "kind": r["kind"], **json.loads(r["detail"])}
                for r in self.db.execute("SELECT * FROM events ORDER BY seq")]

    def get(self, execution):
        row = self.db.execute("SELECT * FROM executions WHERE id=?", (execution,)).fetchone()
        if row:
            return {**json.loads(row["record"]), "reference": row["reference"]}
        return None

    def save_delivery(self, run, reference=None):
        with self.transaction():
            self.db.execute("INSERT INTO executions VALUES(?, ?, ?)",
                            (run["id"], encode(run), reference))
            self.event("delivery", id=run["id"], branch=run["branch"], route=run["route"],
                       value=run["value"], source=run["source"], revision=run["revision"])

    def _observe(self, execution, label):
        row = self.db.execute("UPDATE executions SET reference=? WHERE id=? AND reference IS NULL",
                              (label, execution))
        if row.rowcount != 1:
            raise ValueError("Execution has no open reference observation")
        self.event("reference", id=execution, value=label)

    def observe(self, execution, label):
        with self.transaction():
            self._observe(execution, label)

    def current(self, branch):
        row = self.db.execute("SELECT rev, record FROM versions WHERE branch=? AND live=1",
                              (branch,)).fetchone()
        return {**json.loads(row["record"]), "rev": row["rev"]} if row else None

    def revise(self, branch, expected, status, rules, answers, context, ranges, reason,
               observation=None):
        with self.transaction():
            old = self.current(branch)
            if (old["rev"] if old else 0) != expected:
                raise RuntimeError("Rule changed during repair; repeat the observation")
            if observation:
                self._observe(*observation)
            for label, source in answers.items():
                row = self.get(source)
                if not row or row["reference"] != label or row["context"] != context:
                    raise ValueError("Archived answer has no matching observation")
            self.db.execute("UPDATE versions SET live=0 WHERE branch=? AND live=1", (branch,))
            new = expected + 1
            record = {"status": status, "rules": [r.record() for r in rules],
                      "answers": answers, "context": context, "ranges": ranges}
            self.db.execute("INSERT INTO versions VALUES(?, ?, 1, ?)", (branch, new, encode(record)))
            self.event("revision", branch=branch, rev=new, retired=expected, status=status,
                       models=len(rules), reason=reason)
        return new

    def log(self, kind, **detail):
        with self.transaction():
            self.event(kind, **detail)
