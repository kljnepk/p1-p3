"""Real P3 workers, an original transaction and the cooperative recovery gate."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3
import threading

import components
from demo import model
from p3_cluster import Cluster
from p3_types import Refusal
from .domain import ALLOW, FIELDS, OWNERS, OLD


def digest(value):
    content = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(content).hexdigest()


def with_bank(config, bits, alternate):
    """Give all eligible members the same capability contract; deactivate the opposite bank."""
    graph = deepcopy(config["topology"])
    ports = list(graph["channels"])
    bank = ports[3:] if alternate else ports[:3]
    labels = ["line"] + [name for name, on in zip(FIELDS[:3], bits) if on]
    graph["channels"] = {p: (list(labels) if p in bank else []) for p in ports}
    return graph


def open_cluster(root, stack):
    target = model("target", 6)
    target["topology"] = with_bank(target, OLD, False)
    source = model("source", 4, channels=[["line"]] * 4)
    return stack.enter_context(Cluster(root/"p3", source, target)), target


def group_from(plan, *, required=True):
    group = plan["target"]
    masks = group["masks"]
    if len(masks) != 1 or "line" not in masks[0] or plan["q"] != 2 or group["members"] != 3:
        if not required:
            return None
        raise AssertionError("The live P3 plan did not expose the fixed batch/group contract")
    return {"relation": plan["relation_id"], "group_id": group["group_id"],
            "generation": group["generation"], "members": group["members"], "q": plan["q"],
            "features": [int(label in masks[0]) for label in FIELDS[:3]]}


def change_group(c, cfg, bits, alternate):
    c.call("target", "lab.replace_topology", {"topology": with_bank(cfg, bits, alternate)}, admin=True)
    out = group_from(c.plan(2))
    if tuple(out["features"]) != bits:
        raise AssertionError("Public group description does not match the requested fixture")
    return out


def register_in_flight(c, txid, old_plan, owners, folder, *, delivered):
    paused = c.transfer(txid, old_plan, "OUTBOX")
    if paused.get("stage") != "OUTBOX":
        raise AssertionError("Missing in-flight transfer")
    bundle = c.call("source", "export", {"txn_id": txid})
    receipt = None
    if delivered:
        # The peer writes the real receipt, but the coordinator never sees the reply.
        receipt = c.call("target", "deliver", {"txn_id": txid, "bundle": bundle})
    ticket = {"txn_id": txid, "old_relation": old_plan["relation_id"],
              "old_group": group_from(old_plan), "bundle": bundle["digest"],
              "approvals": {o: digest(learner.cp) for o, learner in owners.items()}}
    (folder/"ticket.json").write_text(json.dumps(ticket, sort_keys=True))
    return receipt


def restart_in_flight(c, txids):
    before = {r: c.active[r]["pid"] for r in ("source","target","coordinator")}
    c.restart_all()
    states = {row["txn_id"]:row["stage"] for row in c.state("coordinator")["transactions"]}
    if any(c.active[r]["pid"] == n for r, n in before.items()) or any(states.get(t) != "OUTBOX" for t in txids):
        raise AssertionError("The three workers did not reopen every original transaction")


def arm(c, old_plan, owners, folder, *, delivered=True):
    receipt = register_in_flight(c, "ORIGINAL", old_plan, owners, folder, delivered=delivered)
    restart_in_flight(c, ("ORIGINAL",))
    return receipt


class Gate:
    def __init__(self, folder, cluster, learners):
        self.ticket = json.loads((folder/"ticket.json").read_text())
        self.c = cluster
        self.owners = learners
        self.lock = threading.RLock()
        self.diagnosis = {}
        self.recover_calls = 0

    def _current_group(self):
        try:
            plan = self.c.plan(2)
        except Refusal as exc:
            if exc.code in {"NO_CAPACITY", "NO_SAFE_NONUNIQUE_GROUPS"}:
                return None
            raise
        return group_from(plan, required=False)

    def audit_group_change(self):
        """Audit on the first observed change that meets the original group contract."""
        if self.diagnosis:
            return None
        current = self._current_group()
        if current is None:
            return None
        old = self.ticket["old_group"]
        # The delivery itself reduces capacity and can change the relation digest.
        # A membership incident is signalled by the receiver group or generation.
        if (current["group_id"], current["generation"]) == (old["group_id"], old["generation"]):
            return None
        bits = tuple(current["features"])
        token = f'{self.ticket["txn_id"]}-group-{current["generation"]}'
        observed = {o:owner.diagnose(bits, token+"-"+o) for o,owner in self.owners.items()}
        self.bind_diagnosis(current)
        return current, observed

    def bind_diagnosis(self, snapshot):
        if self.ticket["approvals"] != {o:digest(a.cp) for o,a in self.owners.items()}:
            raise AssertionError("Prior approvals do not match the persisted original transaction")
        self.diagnosis = {"transaction": self.ticket["txn_id"], "old_relation": self.ticket["old_relation"],
                          "group_at_incident": snapshot,
                          "evidence": {o:{"checkpoint": self.ticket["approvals"][o], "affected": a.affected,
                                          "table": None if a.table is None else list(a.table)}
                                       for o,a in self.owners.items()}}

    def propose(self, snapshot, sequence, observed=None):
        answers = {}
        bits = tuple(snapshot["features"])
        for o, owner in self.owners.items():
            if observed is not None:
                result, kind = observed[o], "audit"
            else:
                token = self.ticket["txn_id"] + "-" + str(sequence) + "-" + o
                result, kind = owner.decision(bits, token)
            answers[o] = [result, kind]
        return {"txn_id":self.ticket["txn_id"], "original_relation":self.ticket["old_relation"],
                "bundle":self.ticket["bundle"], "diagnosis_digest":digest(self.diagnosis),
                "group":snapshot, "answers":answers}

    def resolve(self, proposal, fresh=False):
        with self.lock:
            t = self.ticket
            if (not self.diagnosis or proposal["diagnosis_digest"] != digest(self.diagnosis)
                    or (proposal["txn_id"], proposal["original_relation"], proposal["bundle"])
                    != (t["txn_id"], t["old_relation"], t["bundle"]) or set(proposal["answers"]) != set(OWNERS)):
                return {"decision":"STALE_EVIDENCE"}
            current = self._current_group()
            if current is None:
                return {"decision": "HOLD", "reason": "NO_QUALIFYING_PLAN"}
            if proposal["group"] != current:
                return {"decision":"STALE_GROUP"}
            predicted = all(v[0] == ALLOW for v in proposal["answers"].values())
            fresh_answers = None
            if fresh:
                fresh_answers = [self.owners[o].query(tuple(current["features"])) for o in OWNERS]
            if not predicted or (fresh_answers is not None and any(a != ALLOW for a in fresh_answers)):
                return {"decision":"HOLD", "fresh_answers":fresh_answers}
            txid = t["txn_id"]
            src = self.c.call("source","r005.observe_tx",{"txn_id":txid})
            if (not src["exists"] or src["params"]["relation_id"] != t["old_relation"]
                    or src["bundle"]["digest"] != t["bundle"]):
                return {"decision":"WRONG_TRANSACTION"}
            self.recover_calls += 1
            result = self.c.call("coordinator","recover",{"txn_id":txid})
            if result["txn_id"] != txid or result["status"] not in {"DONE","ABORTED_RECOVERED"}:
                raise AssertionError("Unexpected native P3 reconciliation")
            if result["status"] == "DONE" and result["digest"] != t["bundle"]:
                raise AssertionError("The original cargo digest changed")
            return {"decision":result["status"], "native":result, "fresh_answers":fresh_answers}


def ledger(folder, txid="ORIGINAL"):
    def read(role, name, sql, params=()):
        path = (folder/"p3"/role/name).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(path, uri=True)) as db:
            return db.execute(sql, params).fetchall()
    receipt = read("target", "model.sqlite3", "SELECT result FROM tx WHERE txn_id=?", (txid,))
    receipt = json.loads(receipt[0][0]) if receipt and receipt[0][0] else None
    return {"receiver_ids":[r[0] for r in read("target","model.sqlite3","SELECT cargo_id FROM items WHERE state='AVAILABLE' ORDER BY cargo_id")],
            "receiver_deliveries":read("target","model.sqlite3","SELECT count(*) FROM events WHERE event='DELIVERED'")[0][0],
            "receiver_receipt":receipt,
            "source_state":read("source","model.sqlite3","SELECT state FROM tx WHERE txn_id=?", (txid,))[0][0],
            "source_available":read("source","model.sqlite3","SELECT count(*) FROM items WHERE state='AVAILABLE'")[0][0],
            "coordinator":read("coordinator","coordinator.sqlite3","SELECT txn_id,stage FROM tx ORDER BY txn_id")}
