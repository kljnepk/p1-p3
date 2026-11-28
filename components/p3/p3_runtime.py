"""P3 R009 reference runtime for transfers between local topology classes."""
from __future__ import annotations

import contextlib
import hmac
import itertools
import json
import os
from pathlib import Path
import re
import signal
import socket
import socketserver
import sqlite3
import sys
import threading
import time
from typing import Any

from p3_types import Refusal, canonical, digest, fields, ident, integer, require, strict_loads
import p3_topology

PROTOCOL = "P3-R002-JSON-TCP-1"
MAX_MESSAGE = 262144
PROFILE_KINDS = {"pallet-json-v1": "pallet", "bin-json-v1": "bin",
                 "process-event-v1": "event", "technical-state-v1": "state"}
GROUP_FIELDS = {"model", "role", "class_id", "group_id", "profile", "members", "available", "generation"}
PLAN_FIELDS = {"schema", "source", "target", "profile", "demand", "q", "pair_count", "proof", "relation_id"}


def profile(value: Any) -> str:
    require(type(value) is str and value in PROFILE_KINDS, "UNSUPPORTED_PROFILE")
    return value


def class_key(role: str) -> str:
    require(role in {"source", "target"}, "INVALID_ROLE")
    return "buffer-port-" + role


def group_key(role: str, prof: str, cls=None, channel=None) -> str:
    key = {"class_id": class_key(role), "profile": profile(prof)}
    if channel is not None:
        key.update(role=role, class_id=cls)
        key["channel" if isinstance(channel, str) else "masks"] = channel
    return "grp_" + digest(key)[:24]


def check_group(g: Any, role: str) -> dict:
    fields(g, GROUP_FIELDS, {"channel", "masks"})
    require(not ("channel" in g and "masks" in g), "INVALID_CONTRACT")
    contract = g.get("masks", g.get("channel"))
    ident(g["model"])
    require(g["role"] == role, "INVALID_GROUP_ROLE")
    p = profile(g["profile"])
    if "masks" in g or "channel" in g:
        if "masks" in g:
            require(type(contract) is list and 1 <= len(contract) <= 64, "INVALID_CONTRACT")
            for mask in contract:
                require(type(mask) is list and 1 <= len(mask) <= 8, "INVALID_CONTRACT")
                for label in mask:
                    ident(label)
                require(mask == sorted(set(mask)), "INVALID_CONTRACT")
            require(contract == [list(m) for m in sorted(set(map(tuple, contract)))], "INVALID_CONTRACT")
        else:
            ident(contract)
        require(type(g["class_id"]) is str and re.fullmatch(r"cls_[0-9a-f]{32}", g["class_id"]),
                "INVALID_CLASS_KEY")
    else:
        require(g["class_id"] == class_key(role), "INVALID_GROUP_ROLE")
    require(g["group_id"] == group_key(role, p, g["class_id"], contract), "INVALID_GROUP_KEY")
    integer(g["members"], 1, 64)
    integer(g["available"], 0, 64 * 256)
    integer(g["generation"], 1, 2**63 - 1)
    return g


def _group_extensions(fan, pivots, prof):
    """A rectangle with two pairs contains a one-to-many or many-to-one subrelation."""
    classes = {}
    for offer in fan:
        if offer["profile"] == prof and len(offer.get("masks", [])) == 1:
            key = (offer["model"], offer["class_id"], offer["generation"])
            classes.setdefault(key, {})[tuple(offer["masks"][0])] = offer

    wide_classes = [atoms for atoms in classes.values() if len(atoms) > p3_topology.EXHAUSTIVE_MASK_LIMIT]
    if not wide_classes:
        return
    for pivot in pivots:
        if pivot["profile"] != prof or len(pivot.get("masks", [])) != 1:
            continue
        labels = set(pivot["masks"][0])
        for atoms in wide_classes:
            masks = [m for m in sorted(atoms) if not labels.isdisjoint(m)]
            if len(masks) < 2:
                continue
            block = [list(m) for m in masks]
            base = atoms[masks[0]]
            group = dict(base, masks=block, members=sum(atoms[m]["members"] for m in masks),
                         available=sum(atoms[m]["available"] for m in masks),
                         group_id=group_key(base["role"], prof, base["class_id"], block))
            yield group, pivot


def _best_relation(candidates, prof, demand):
    best = best_key = None
    saw_safe_pair = False
    for a, b in candidates:
        if a["profile"] != prof or b["profile"] != prof or not p3_topology.contracts_compatible(a, b):
            continue
        pairs = a["members"] * b["members"]
        if pairs < 2:
            continue
        saw_safe_pair = True
        q = min(a["available"], b["available"], demand)
        rank = (-q, a["group_id"], b["group_id"])
        if q > 0 and (best_key is None or rank < best_key):
            best_key, best = rank, (a, b, q, pairs)
    return best, saw_safe_pair


def plan_relation(left: list, right: list, prof: str, demand: int) -> dict:
    """No member identities are accepted. Group contracts are uniform locally.

    Every pair in the two topology groups must share a channel and a profile.
    The legacy functional mode uses the representation profile alone.
    """
    profile(prof)
    integer(demand, 1, 256)
    require(type(left) is list and type(right) is list, "INVALID_OFFERS")
    require(len(left) <= 512 and len(right) <= 512, "TOO_MANY_OFFERS")
    for a in left:
        check_group(a, "source")
    for b in right:
        check_group(b, "target")
    best, saw_safe_pair = _best_relation(itertools.product(left, right), prof, demand)
    if best is None or best[2] < demand:
        extensions = itertools.chain(_group_extensions(left, right, prof),
                                     ((a, b) for b, a in _group_extensions(right, left, prof)))
        alternative, saw_extension = _best_relation(extensions, prof, demand)
        if alternative is not None and (best is None or alternative[2] > best[2]):
            best = alternative
        if best is None:
            raise Refusal("NO_CAPACITY" if saw_safe_pair or saw_extension else "NO_SAFE_NONUNIQUE_GROUPS")
    a, b, q, pairs = best
    plan = {"schema": "P3_RELATION_1", "source": dict(a), "target": dict(b),
            "profile": prof, "demand": demand, "q": q, "pair_count": pairs,
            "proof": ("all-mask-pairs-share-channel-v1" if "masks" in a or "masks" in b
                      else "shared-channel-and-profile-v1" if "channel" in a else "uniform-enforced-cargo-contract-v1")}
    plan["relation_id"] = "rel_" + digest(plan)[:32]
    return plan


def check_plan(p: Any) -> dict:
    fields(p, PLAN_FIELDS)
    require(p["schema"] == "P3_RELATION_1", "INVALID_PLAN")
    a, b = check_group(p["source"], "source"), check_group(p["target"], "target")
    expected = plan_relation([a], [b], p["profile"], p["demand"])
    require(p == expected, "PLAN_MISMATCH")
    return p


def check_bundle(bundle: Any, prof: str, quantity: int) -> list:
    require(type(bundle) is list and len(bundle) == quantity, "BUNDLE_QUANTITY")
    seen = set()
    for item in bundle:
        extra = {"process-event-v1": {"event", "tick"}, "technical-state-v1": {"signal", "value", "tick"}}
        fields(item, {"cargo_id", "kind", "units"} | extra.get(prof, set()))
        if prof in extra:
            integer(item["tick"], 0, 2**53 - 1)
            if prof == "process-event-v1":
                ident(item["event"])
            else:
                ident(item["signal"])
                integer(item["value"], -(2**31), 2**31 - 1)
        cid = ident(item["cargo_id"])
        require(cid not in seen, "DUPLICATE_CARGO")
        seen.add(cid)
        require(item["kind"] == PROFILE_KINDS[profile(prof)], "CARGO_PROFILE")
        require(type(item["units"]) is int and item["units"] == 1, "CARGO_UNITS")
    return bundle


def connect_db(path: Path) -> sqlite3.Connection:
    require(not path.is_symlink(), "DATABASE_SYMLINK")
    db = sqlite3.connect(str(path), isolation_level=None, timeout=3.0)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA journal_mode=DELETE")
    db.execute("PRAGMA synchronous=FULL")
    return db


@contextlib.contextmanager
def transaction(db: sqlite3.Connection):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise


class Model:
    """Owns only its local members. Public RPC never returns member identifiers."""
    def __init__(self, folder: Path, config: dict):
        fields(config, {"model", "role", "elements", "items"}, {"topology"})
        self.name = ident(config["model"])
        self.role = config["role"]
        class_key(self.role)
        require(type(config["elements"]) is list and 1 <= len(config["elements"]) <= 64, "ELEMENT_COUNT")
        require(type(config["items"]) is list and len(config["items"]) <= 256, "ITEM_COUNT")
        ids = set()
        for e in config["elements"]:
            fields(e, {"member_id", "profile", "capacity", "enabled"})
            mid = ident(e["member_id"])
            require(mid not in ids, "DUPLICATE_MEMBER")
            ids.add(mid)
            profile(e["profile"])
            integer(e["capacity"], 0, 256)
            require(type(e["enabled"]) is bool, "INVALID_ENABLED")
        self._graph_cache = (None, None)
        if "topology" in config:
            p3_topology.compile_graph(config["topology"], ids)
        self.db = connect_db(folder / "model.sqlite3")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS elements(
          member_id TEXT PRIMARY KEY, ordinal INTEGER NOT NULL UNIQUE,
          profile TEXT NOT NULL, capacity INTEGER NOT NULL CHECK(capacity>=0),
          enabled INTEGER NOT NULL CHECK(enabled IN (0,1)));
        CREATE TABLE IF NOT EXISTS items(
          cargo_id TEXT PRIMARY KEY, member_id TEXT NOT NULL
            REFERENCES elements(member_id) ON UPDATE CASCADE,
          profile TEXT NOT NULL, state TEXT NOT NULL
            CHECK(state IN ('AVAILABLE','RESERVED','OUTBOX','EXPORTED')),
          txn_id TEXT, payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS tx(
          txn_id TEXT PRIMARY KEY, params TEXT NOT NULL, state TEXT NOT NULL,
          allocation TEXT NOT NULL, bundle TEXT, result TEXT);
        CREATE TABLE IF NOT EXISTS events(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT NOT NULL, data TEXT NOT NULL);
        """)
        old = self.db.execute("SELECT value FROM meta WHERE key='config_digest'").fetchone()
        if old:
            require(old[0] == digest(config), "CONFIG_CHANGED_ON_RESTART")
            require(self.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "DATABASE_INTEGRITY")
            self.event("PROCESS_RESTART", {"generation": self.generation})
        else:
            with transaction(self.db):
                for k, v in {"config_digest": digest(config), "model": self.name, "role": self.role,
                             "generation": "1", "schema": "P3_MODEL_R002_1"}.items():
                    self.db.execute("INSERT INTO meta VALUES(?,?)", (k, v))
                if "topology" in config:
                    self.db.execute("INSERT INTO meta VALUES('topology',?)", (canonical(p3_topology.normalized_graph(config["topology"])),))
                for i, e in enumerate(config["elements"]):
                    self.db.execute("INSERT INTO elements VALUES(?,?,?,?,?)",
                                    (e["member_id"], i, e["profile"], e["capacity"], int(e["enabled"])))
                for raw in config["items"]:
                    fields(raw, {"member_id", "profile", "payload"})
                    require(self.role == "source", "TARGET_NOT_EMPTY")
                    require(raw["member_id"] in ids, "UNKNOWN_MEMBER")
                    p = profile(raw["profile"])
                    check_bundle([raw["payload"]], p, 1)
                    e = self.db.execute("SELECT * FROM elements WHERE member_id=?", (raw["member_id"],)).fetchone()
                    require(e["profile"] == p and e["enabled"] == 1, "INITIAL_CARGO_CONTRACT")
                    self.db.execute("INSERT INTO items VALUES(?,?,?,?,?,?)", (raw["payload"]["cargo_id"],
                         raw["member_id"], p, "AVAILABLE", None, canonical(raw["payload"])))
                for e in self.db.execute("SELECT * FROM elements").fetchall():
                    n = self.db.execute("SELECT COUNT(*) FROM items WHERE member_id=?", (e["member_id"],)).fetchone()[0]
                    require(n <= e["capacity"], "INITIAL_OVERFLOW")
                self.event("INITIALIZED", {"role": self.role, "model": self.name})

    @property
    def generation(self) -> int:
        return int(self.db.execute("SELECT value FROM meta WHERE key='generation'").fetchone()[0])

    def event(self, kind: str, data: dict) -> None:
        self.db.execute("INSERT INTO events(event,data) VALUES(?,?)", (kind, canonical(data)))

    def close(self):
        self.db.close()

    def _members(self, prof: str) -> list:
        # Selection order is local. Target deliberately uses the opposite order.
        order = "ASC" if self.role == "source" else "DESC"
        return self.db.execute("SELECT * FROM elements WHERE profile=? AND enabled=1 AND capacity>0 ORDER BY ordinal " + order,
                               (prof,)).fetchall()

    def _reserved_capacity(self) -> dict:
        result = {}
        if self.role == "target":
            for row in self.db.execute("SELECT allocation FROM tx WHERE state='PREPARED'").fetchall():
                for allocation in json.loads(row[0]):
                    m = allocation["member_id"]
                    result[m] = result.get(m, 0) + allocation["quantity"]
        return result

    def graph_groups(self):
        """Return role-local member sets. Only aggregate offer fields may leave the model."""
        data = self.db.execute("SELECT value FROM meta WHERE key='topology'").fetchone()
        elements = [e for prof in PROFILE_KINDS for e in self._members(prof)]
        groups = {}
        if data is None:
            for e in elements:
                groups.setdefault((class_key(self.role), e["profile"], None), []).append(e)
            return groups
        encoded = data[0]
        if self._graph_cache[0] != encoded:
            graph = json.loads(encoded)
            ids = [r[0] for r in self.db.execute("SELECT member_id FROM elements")]
            classes = p3_topology.compile_graph(graph, ids)
            self._graph_cache = (encoded, (graph["channels"], classes, graph.get("grouping", "blocks")))
        return p3_topology.local_groups(elements, *self._graph_cache[1])

    def _offer(self, cls, prof, channel, members, reserved):
        facts = []
        for e in members:
            mid = e["member_id"]
            occupied = self.db.execute(
                "SELECT COUNT(*) FROM items WHERE member_id=? AND state='AVAILABLE'", (mid,)
            ).fetchone()[0]
            free = occupied if self.role == "source" else e["capacity"] - occupied - reserved.get(mid, 0)
            require(free >= 0, "LOCAL_CAPACITY_INVARIANT")
            facts.append({"member_id": mid, "profile": prof, "capacity": e["capacity"], "available": free})
        offer = {"model": self.name, "role": self.role, "class_id": cls, "profile": prof,
                 "group_id": group_key(self.role, prof, cls, channel), "members": len(members),
                 "available": sum(f["available"] for f in facts), "generation": self.generation}
        if isinstance(channel, tuple):
            offer["masks"] = [list(m) for m in channel]
        elif channel is not None:
            offer["channel"] = channel
        return offer, facts

    def _resolve_mask_group(self, offer, groups):
        check_group(offer, self.role)
        require("masks" in offer and offer["model"] == self.name, "WRONG_GROUP")
        require(offer["generation"] == self.generation, "STALE_GENERATION")
        cls, prof = offer["class_id"], offer["profile"]
        block = tuple(tuple(mask) for mask in offer["masks"])
        parts = [groups.get((cls, prof, (mask,))) for mask in block]
        require(all(parts), "WRONG_GROUP")
        return sorted(itertools.chain.from_iterable(parts), key=lambda e: e["ordinal"],
                      reverse=self.role == "target")

    def describe_mask_group(self, offer):
        members = self._resolve_mask_group(offer, self.graph_groups())
        block = tuple(tuple(mask) for mask in offer["masks"])
        current, _ = self._offer(offer["class_id"], offer["profile"], block, members, self._reserved_capacity())
        return current

    def offers(self) -> list:
        reserved = self._reserved_capacity()
        offers, evidence = [], []
        for (cls, prof, channel), members in self.graph_groups().items():
            offer, facts = self._offer(cls, prof, channel, members, reserved)
            offers.append(offer)
            evidence.append({"offer": offer, "members": facts})
        self.event("LOCAL_GROUP_EVIDENCE", {"generation": self.generation, "groups": evidence,
                   "class_members": [dict(r) for r in self.db.execute("SELECT * FROM elements ORDER BY ordinal")]})
        return sorted(offers, key=lambda o: o["group_id"])

    def txrow(self, txid: str):
        return self.db.execute("SELECT * FROM tx WHERE txn_id=?", (ident(txid),)).fetchone()

    def prepare(self, p: dict) -> dict:
        fields(p, {"txn_id", "relation_id", "group_id", "profile", "q", "generation"}, {"target_generation", "group"})
        witness = p.get("group")
        if "group" in p:
            check_group(witness, self.role)
            require("masks" in witness and witness["model"] == self.name
                    and all(witness[key] == p[key] for key in ("group_id", "profile", "generation")), "WRONG_GROUP")
            # The handle already binds the masks. Keep transaction identity stable across retries and older stores.
            p = {k: v for k, v in p.items() if k != "group"}
        if "target_generation" in p:
            require(self.role == "source", "WRONG_ROLE")
            integer(p["target_generation"], 1, 2**63 - 1)
        txid = ident(p["txn_id"])
        ident(p["relation_id"])
        prof = profile(p["profile"])
        q = integer(p["q"], 1, 256)
        generation = integer(p["generation"], 1, 2**63 - 1)
        ident(p["group_id"])
        with transaction(self.db):
            old = self.txrow(txid)
            if old:
                require(old["params"] == canonical(p), "TX_ID_CONFLICT")
                require(old["state"] not in {"INVALIDATED", "ABORTED"}, "RESERVATION_INVALID")
                return {"txn_id": txid, "status": old["state"], "q": q, "generation": generation}
            require(generation == self.generation, "STALE_GENERATION")
            groups = self.graph_groups()
            members = next((ms for (cls, profile_id, channel), ms in groups.items()
                            if profile_id == prof and group_key(self.role, prof, cls, channel) == p["group_id"]), None)
            if members is None and witness is not None:
                members = self._resolve_mask_group(witness, groups)
            require(members is not None, "WRONG_GROUP")
            reserved = self._reserved_capacity()
            remaining = q
            allocation = []
            for e in members:
                if remaining == 0:
                    break
                mid = e["member_id"]
                if self.role == "source":
                    rows = self.db.execute("SELECT cargo_id FROM items WHERE member_id=? AND state='AVAILABLE' ORDER BY cargo_id LIMIT ?",
                                           (mid, remaining)).fetchall()
                    take = len(rows)
                    for row in rows:
                        self.db.execute("UPDATE items SET state='RESERVED', txn_id=? WHERE cargo_id=? AND state='AVAILABLE'", (txid, row[0]))
                else:
                    occupied = self.db.execute("SELECT COUNT(*) FROM items WHERE member_id=? AND state='AVAILABLE'", (mid,)).fetchone()[0]
                    take = min(remaining, max(0, e["capacity"] - occupied - reserved.get(mid, 0)))
                if take:
                    allocation.append({"member_id": mid, "quantity": take})
                    remaining -= take
            require(remaining == 0, "INSUFFICIENT_CAPACITY")
            self.db.execute("INSERT INTO tx VALUES(?,?,?,?,?,?)", (txid, canonical(p), "PREPARED", canonical(allocation), None, None))
            self.event("PREPARED", {"txn_id": txid, "generation": generation, "q": q})
            return {"txn_id": txid, "status": "PREPARED", "q": q, "generation": generation}

    def check_prepared(self, txid: str) -> dict:
        row = self.txrow(txid)
        require(row is not None and row["state"] == "PREPARED", "RESERVATION_INVALID")
        p = json.loads(row["params"])
        require(p["generation"] == self.generation, "STALE_GENERATION")
        return {"txn_id": txid, "status": "PREPARED", "generation": self.generation}

    def abort(self, txid: str) -> dict:
        ident(txid)
        with transaction(self.db):
            row = self.txrow(txid)
            if row is None:
                return {"txn_id": txid, "status": "NOT_FOUND"}
            require(row["state"] not in {"OUTBOX", "EXPORTED", "DELIVERED"}, "ALREADY_EXPORTED_OR_DELIVERED")
            self.db.execute("UPDATE items SET state='AVAILABLE',txn_id=NULL WHERE txn_id=? AND state='RESERVED'", (txid,))
            self.db.execute("UPDATE tx SET state='ABORTED' WHERE txn_id=?", (txid,))
            self.event("ABORTED", {"txn_id": txid})
            return {"txn_id": txid, "status": "ABORTED"}

    def export(self, txid: str) -> dict:
        require(self.role == "source", "WRONG_ROLE")
        with transaction(self.db):
            row = self.txrow(txid)
            require(row is not None, "UNKNOWN_TRANSACTION")
            if row["state"] in {"OUTBOX", "EXPORTED"}:
                return json.loads(row["bundle"])
            require(row["state"] == "PREPARED", "RESERVATION_INVALID")
            p = json.loads(row["params"])
            require(p["generation"] == self.generation, "STALE_GENERATION")
            items = [json.loads(r[0]) for r in self.db.execute("SELECT payload FROM items WHERE txn_id=? AND state='RESERVED' ORDER BY cargo_id", (txid,))]
            check_bundle(items, p["profile"], p["q"])
            bundle = {"txn_id": txid, "relation_id": p["relation_id"], "status": "OUTBOX", "q": p["q"],
                      "profile": p["profile"], "items": items, "digest": digest(items)}
            self.db.execute("UPDATE items SET state='OUTBOX' WHERE txn_id=? AND state='RESERVED'", (txid,))
            self.db.execute("UPDATE tx SET state='OUTBOX',bundle=? WHERE txn_id=?", (canonical(bundle), txid))
            self.event("OUTBOX_DURABLE", {"txn_id": txid, "q": p["q"], "digest": bundle["digest"]})
            return bundle

    def deliver(self, txid: str, bundle: dict) -> dict:
        require(self.role == "target", "WRONG_ROLE")
        fields(bundle, {"txn_id", "relation_id", "status", "q", "profile", "items", "digest"})
        with transaction(self.db):
            row = self.txrow(txid)
            require(row is not None, "UNKNOWN_TRANSACTION")
            p = json.loads(row["params"])
            require(bundle["txn_id"] == txid and bundle["relation_id"] == p["relation_id"] and bundle["status"] == "OUTBOX", "BUNDLE_IDENTITY")
            require(type(bundle["q"]) is int and bundle["q"] == p["q"] and bundle["profile"] == p["profile"], "BUNDLE_CONTRACT")
            check_bundle(bundle["items"], p["profile"], p["q"])
            require(bundle["digest"] == digest(bundle["items"]), "BUNDLE_DIGEST")
            if row["state"] == "DELIVERED":
                require(row["bundle"] == canonical(bundle), "TX_PAYLOAD_CONFLICT")
                return json.loads(row["result"])
            require(row["state"] == "PREPARED", "RESERVATION_INVALID")
            require(p["generation"] == self.generation, "STALE_GENERATION")
            allocation = json.loads(row["allocation"])
            offset = 0
            for alloc in allocation:
                e = self.db.execute("SELECT * FROM elements WHERE member_id=?", (alloc["member_id"],)).fetchone()
                require(e is not None and e["enabled"] == 1 and e["profile"] == p["profile"], "MEMBER_CONTRACT_CHANGED")
                occupied = self.db.execute("SELECT COUNT(*) FROM items WHERE member_id=?", (alloc["member_id"],)).fetchone()[0]
                require(occupied + alloc["quantity"] <= e["capacity"], "CAPACITY_CHANGED")
                for item in bundle["items"][offset:offset + alloc["quantity"]]:
                    require(self.db.execute("SELECT 1 FROM items WHERE cargo_id=?", (item["cargo_id"],)).fetchone() is None, "CARGO_ALREADY_PRESENT")
                    self.db.execute("INSERT INTO items VALUES(?,?,?,?,?,?)", (item["cargo_id"], alloc["member_id"], p["profile"], "AVAILABLE", txid, canonical(item)))
                offset += alloc["quantity"]
            require(offset == p["q"], "ALLOCATION_QUANTITY")
            receipt = {"txn_id": txid, "relation_id": p["relation_id"], "status": "DELIVERED", "q": p["q"], "digest": bundle["digest"]}
            self.db.execute("UPDATE tx SET state='DELIVERED',bundle=?,result=? WHERE txn_id=?", (canonical(bundle), canonical(receipt), txid))
            self.event("DELIVERED", receipt)
            return receipt

    def finalize(self, txid: str, receipt: dict) -> dict:
        require(self.role == "source", "WRONG_ROLE")
        fields(receipt, {"txn_id", "relation_id", "status", "q", "digest"})
        with transaction(self.db):
            row = self.txrow(txid)
            require(row is not None and row["state"] in {"OUTBOX", "EXPORTED"}, "NO_OUTBOX")
            b = json.loads(row["bundle"])
            require(receipt == {"txn_id": txid, "relation_id": b["relation_id"], "status": "DELIVERED", "q": b["q"], "digest": b["digest"]}, "RECEIPT_MISMATCH")
            if row["state"] == "EXPORTED":
                return json.loads(row["result"])
            answer = dict(receipt, status="EXPORTED")
            self.db.execute("UPDATE items SET state='EXPORTED' WHERE txn_id=? AND state='OUTBOX'", (txid,))
            self.db.execute("UPDATE tx SET state='EXPORTED',result=? WHERE txn_id=?", (canonical(answer), txid))
            self.event("FINALIZED", answer)
            return answer

    def technical_free_capacity(self, prof: str, free: int) -> dict:
        """Laboratory event: retain occupied target slots and set future free capacity.
        Invalidate uncommitted reservations; this is a physical-state abstraction,
        not a claim that real equipment may disregard outstanding commitments.
        """
        require(self.role == "target", "WRONG_ROLE")
        profile(prof)
        integer(free, 0, 256)
        with transaction(self.db):
            self.db.execute("UPDATE tx SET state='INVALIDATED' WHERE state='PREPARED'")
            elements = self.db.execute("SELECT * FROM elements WHERE profile=? AND enabled=1 ORDER BY ordinal", (prof,)).fetchall()
            require(bool(elements), "GROUP_UNAVAILABLE")
            for i, e in enumerate(elements):
                occupied = self.db.execute("SELECT COUNT(*) FROM items WHERE member_id=? AND state='AVAILABLE'", (e["member_id"],)).fetchone()[0]
                capacity = occupied + (free if i == 0 else 0)
                self.db.execute("UPDATE elements SET capacity=? WHERE member_id=?", (capacity, e["member_id"]))
            generation = self.generation + 1
            self.db.execute("UPDATE meta SET value=? WHERE key='generation'", (str(generation),))
            self.event("TECHNICAL_CHANGE", {"profile": prof, "free": free, "generation": generation})
            return {"generation": generation, "offers": self.offers()}

    def replace_topology(self, graph: dict) -> dict:
        """Apply an owner-local technical change atomically with its revision."""
        with transaction(self.db):
            prior = self.db.execute("SELECT value FROM meta WHERE key='topology'").fetchone()
            require(prior is not None, "NO_TOPOLOGY")
            ids = [r[0] for r in self.db.execute("SELECT member_id FROM elements")]
            p3_topology.compile_graph(graph, ids)
            encoded = canonical(p3_topology.normalized_graph(graph))
            if prior[0] != encoded:
                if self.role == "source":
                    self.db.execute("""UPDATE items SET state='AVAILABLE',txn_id=NULL WHERE state='RESERVED'
                                       AND txn_id IN (SELECT txn_id FROM tx WHERE state='PREPARED')""")
                self.db.execute("UPDATE tx SET state='INVALIDATED' WHERE state='PREPARED'")
                self.db.execute("UPDATE meta SET value=? WHERE key='topology'", (encoded,))
                self.db.execute("UPDATE meta SET value=? WHERE key='generation'", (str(self.generation + 1),))
                self.event("LOCAL_TOPOLOGY_CHANGED", {"generation": self.generation})
            return {"generation": self.generation, "offers": self.offers()}

    def rename(self) -> dict:
        with transaction(self.db):
            active = self.db.execute("SELECT COUNT(*) FROM tx WHERE state IN ('PREPARED','OUTBOX')").fetchone()[0]
            require(active == 0, "RENAME_DURING_RESERVATION")
            elements = self.db.execute("SELECT member_id,ordinal FROM elements ORDER BY ordinal").fetchall()
            mapping = {e["member_id"]: "RENAMED_PRIVATE_" + self.name + "_" + str(e["ordinal"]) for e in elements}
            topo = self.db.execute("SELECT value FROM meta WHERE key='topology'").fetchone()
            if topo:
                graph = json.loads(topo[0])
                require(not (set(mapping.values()) & (set(graph["nodes"]) - set(mapping))), "RENAME_COLLISION")
                graph = p3_topology.renamed_graph(graph, mapping)
                p3_topology.compile_graph(graph, list(mapping.values()))
                self.db.execute("UPDATE meta SET value=? WHERE key='topology'", (canonical(p3_topology.normalized_graph(graph)),))
            require(not any(new in mapping and new != old for old, new in mapping.items()), "RENAME_COLLISION")
            for old, new in mapping.items():
                self.db.execute("UPDATE elements SET member_id=? WHERE member_id=?", (new, old))
            self.event("LOCAL_IDENTIFIERS_RENAMED", {"count": len(elements), "generation": self.generation})
            return {"renamed": len(elements), "generation": self.generation, "offers": self.offers()}

    def public_state(self) -> dict:
        counts = {r[0]: r[1] for r in self.db.execute("SELECT state,COUNT(*) FROM items GROUP BY state")}
        return {"model": self.name, "role": self.role, "generation": self.generation,
                "counts": counts, "offers": self.offers()}

    def dispatch(self, op: str, p: dict, admin: bool) -> dict | list:
        if op in {"offers", "state"}:
            fields(p, set())
            return self.offers() if op == "offers" else self.public_state()
        if op == "describe_mask_group":
            fields(p, {"group"})
            return self.describe_mask_group(p["group"])
        if op == "prepare":
            return self.prepare(p)
        if op in {"check", "abort", "export"}:
            fields(p, {"txn_id"})
            return {"check": self.check_prepared, "abort": self.abort, "export": self.export}[op](ident(p["txn_id"]))
        if op == "deliver":
            fields(p, {"txn_id", "bundle"})
            return self.deliver(ident(p["txn_id"]), p["bundle"])
        if op == "finalize":
            fields(p, {"txn_id", "receipt"})
            return self.finalize(ident(p["txn_id"]), p["receipt"])
        if op == "lab.set_free_capacity":
            require(admin, "ADMIN_REQUIRED")
            fields(p, {"profile", "free"})
            return self.technical_free_capacity(p["profile"], p["free"])
        if op == "lab.replace_topology":
            require(admin, "ADMIN_REQUIRED")
            fields(p, {"topology"})
            return self.replace_topology(p["topology"])
        if op == "lab.rename_members":
            require(admin, "ADMIN_REQUIRED")
            fields(p, set())
            return self.rename()
        raise Refusal("UNKNOWN_OPERATION")


def append_log(path: Path | None, value: dict) -> None:
    if path is not None:
        with path.open("a", encoding="utf-8") as f:
            f.write(canonical(value) + "\n")
            f.flush()


def rpc(endpoint: dict, op: str, params: dict, log: Path | None = None, admin: bool = False,
        timeout: float = 8.0) -> Any:
    require(endpoint["host"] == "127.0.0.1", "NON_LOOPBACK_FORBIDDEN")
    integer(endpoint["port"], 1, 65535)
    secret = endpoint["admin_token" if admin else "token"]
    message = {"protocol": PROTOCOL, "token": secret, "op": op, "params": params}
    encoded = (canonical(message) + "\n").encode("ascii")
    require(len(encoded) <= MAX_MESSAGE, "MESSAGE_TOO_LARGE")
    sent = {"peer": endpoint["role"], "op": op, "params": params}
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout)
            sock.connect(("127.0.0.1", endpoint["port"]))
            sock.sendall(encoded)
            with sock.makefile("rb") as f:
                raw = f.readline(MAX_MESSAGE + 1)
        if not raw.endswith(b"\n") or len(raw) > MAX_MESSAGE:
            raise OSError("TRUNCATED_OR_OVERSIZED_REPLY")
        reply = strict_loads(raw)
        fields(reply, {"ok"}, {"data", "error"})
        require(type(reply["ok"]) is bool, "INVALID_REPLY")
        append_log(log, dict(sent, reply=reply))
        if reply["ok"]:
            fields(reply, {"ok", "data"})
            return reply["data"]
        fields(reply, {"ok", "error"})
        require(type(reply["error"]) is str, "INVALID_REPLY")
        raise Refusal(reply["error"])
    except OSError:
        append_log(log, dict(sent, transport="NO_CONFIRMED_REPLY"))
        raise


class Coordinator:
    def __init__(self, folder: Path, peers: dict):
        require(set(peers) == {"source", "target"}, "INVALID_PEERS")
        self.peers = peers
        self.wire_log = folder / "wire.jsonl"
        self.db = connect_db(folder / "coordinator.sqlite3")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS tx(
          txn_id TEXT PRIMARY KEY, plan TEXT NOT NULL, stage TEXT NOT NULL,
          bundle TEXT, receipt TEXT, result TEXT, reason TEXT);
        CREATE TABLE IF NOT EXISTS events(
          seq INTEGER PRIMARY KEY AUTOINCREMENT,event TEXT NOT NULL,data TEXT NOT NULL);
        """)
        require(self.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "DATABASE_INTEGRITY")
        self.event("COORDINATOR_STARTED", {"protocol": PROTOCOL})

    def close(self):
        self.db.close()

    def event(self, kind: str, data: dict):
        self.db.execute("INSERT INTO events(event,data) VALUES(?,?)", (kind, canonical(data)))

    def remote(self, role: str, op: str, p: dict):
        return rpc(self.peers[role], op, p, log=self.wire_log)

    def plan(self, prof: str, demand: int) -> dict:
        offers = {role: self.remote(role, "offers", {}) for role in ("source", "target")}
        p = plan_relation(offers["source"], offers["target"], prof, demand)
        confirmed = {}
        for role, catalogue in offers.items():
            group = p[role]
            if any(entry["group_id"] == group["group_id"] for entry in catalogue):
                confirmed[role] = group
            else:
                current = self.remote(role, "describe_mask_group", {"group": group})
                require(all(current[key] == group[key] for key in ("model", "group_id", "generation")),
                        "GROUP_CONFIRMATION_MISMATCH")
                confirmed[role] = current
        p = plan_relation([confirmed["source"]], [confirmed["target"]], prof, demand)
        self.event("PLAN_CREATED", p)
        return p

    def row(self, txid: str):
        r = self.db.execute("SELECT * FROM tx WHERE txn_id=?", (ident(txid),)).fetchone()
        require(r is not None, "UNKNOWN_TRANSACTION")
        return r

    def change(self, txid: str, stage: str, **values):
        require(set(values) <= {"bundle", "receipt", "result", "reason"}, "INVALID_INTERNAL_UPDATE")
        with transaction(self.db):
            columns = ["stage=?"] + [key + "=?" for key in values]
            self.db.execute("UPDATE tx SET " + ",".join(columns) + " WHERE txn_id=?", [stage, *values.values(), txid])
            self.event("STAGE", {"txn_id": txid, "stage": stage})

    def begin(self, txid: str, plan: dict, stop_after: str | None) -> dict:
        ident(txid)
        check_plan(plan)
        for role in ("source", "target"):
            require(plan[role]["model"] == self.peers[role]["model_id"], "MODEL_IDENTITY_MISMATCH")
        with transaction(self.db):
            row = self.db.execute("SELECT * FROM tx WHERE txn_id=?", (txid,)).fetchone()
            if row:
                require(row["plan"] == canonical(plan), "TX_ID_CONFLICT")
            else:
                self.db.execute("INSERT INTO tx VALUES(?,?,?,?,?,?,?)", (txid, canonical(plan), "PREPARING", None, None, None, None))
        return self.advance(txid, stop_after)

    def abort_before_export(self, txid: str, reason: str) -> dict:
        self.change(txid, "ABORTING", reason=reason)
        try:
            for role in ("source", "target"):
                self.remote(role, "abort", {"txn_id": txid})
        except (OSError, Refusal) as exc:
            return {"txn_id": txid, "status": "PENDING", "stage": "ABORTING", "reason": str(exc)}
        result = {"txn_id": txid, "status": "ABORTED", "reason": reason}
        self.change(txid, "ABORTED", result=canonical(result))
        return result

    def advance(self, txid: str, stop_after: str | None = None) -> dict:
        require(stop_after in {None, "READY", "OUTBOX", "DELIVERED"}, "INVALID_CHECKPOINT")
        row = self.row(txid)
        if row["stage"] in {"DONE", "ABORTED"}:
            return json.loads(row["result"])
        if row["stage"] == "ABORTING":
            return self.abort_before_export(txid, row["reason"])
        if row["stage"] == "BLOCKED":
            return {"txn_id": txid, "status": "PENDING", "stage": "BLOCKED", "reason": row["reason"]}
        p = json.loads(row["plan"])
        try:
            if row["stage"] == "PREPARING":
                for role in ("source", "target"):
                    g = p[role]
                    args = {"txn_id": txid, "relation_id": p["relation_id"], "group_id": g["group_id"],
                            "profile": p["profile"], "q": p["q"], "generation": g["generation"]}
                    if role == "source" and ("channel" in g or "masks" in g or g["generation"] != p["target"]["generation"]):
                        args["target_generation"] = p["target"]["generation"]
                    try:
                        self.remote(role, "prepare", args)
                    except Refusal as error:
                        if error.code != "WRONG_GROUP" or "masks" not in g:
                            raise
                        self.remote(role, "prepare", dict(args, group=g))
                self.change(txid, "READY")
                if stop_after == "READY":
                    return {"txn_id": txid, "status": "PAUSED_FOR_TEST", "stage": "READY"}
            row = self.row(txid)
            if row["stage"] == "READY":
                # A later technical change can still occur after these checks.
                # If it happens after export, we block instead of losing cargo.
                for role in ("source", "target"):
                    self.remote(role, "check", {"txn_id": txid})
                self.change(txid, "EXPORTING")
            row = self.row(txid)
            if row["stage"] == "EXPORTING":
                bundle = self.remote("source", "export", {"txn_id": txid})
                require(bundle["txn_id"] == txid and bundle["relation_id"] == p["relation_id"] and bundle["q"] == p["q"], "SOURCE_BUNDLE_MISMATCH")
                check_bundle(bundle["items"], p["profile"], p["q"])
                require(digest(bundle["items"]) == bundle["digest"], "SOURCE_BUNDLE_DIGEST")
                self.change(txid, "OUTBOX", bundle=canonical(bundle))
                if stop_after == "OUTBOX":
                    return {"txn_id": txid, "status": "PAUSED_FOR_TEST", "stage": "OUTBOX"}
            row = self.row(txid)
            if row["stage"] == "OUTBOX":
                receipt = self.remote("target", "deliver", {"txn_id": txid, "bundle": json.loads(row["bundle"])})
                self.change(txid, "DELIVERED", receipt=canonical(receipt))
                if stop_after == "DELIVERED":
                    return {"txn_id": txid, "status": "PAUSED_FOR_TEST", "stage": "DELIVERED"}
            row = self.row(txid)
            if row["stage"] == "DELIVERED":
                answer = self.remote("source", "finalize", {"txn_id": txid, "receipt": json.loads(row["receipt"])})
                require(answer["status"] == "EXPORTED", "FINALIZATION_MISMATCH")
                bundle = json.loads(row["bundle"])
                result = {"txn_id": txid, "relation_id": p["relation_id"], "status": "DONE", "q": p["q"],
                          "cargo_ids": [item["cargo_id"] for item in bundle["items"]], "digest": bundle["digest"]}
                self.change(txid, "DONE", result=canonical(result))
                return result
            raise Refusal("UNSUPPORTED_TRANSACTION_STATE")
        except OSError:
            # A missing response is not proof that the remote operation failed.
            return {"txn_id": txid, "status": "PENDING", "stage": self.row(txid)["stage"], "reason": "NO_CONFIRMED_REPLY"}
        except Refusal as exc:
            stage = self.row(txid)["stage"]
            if stage in {"PREPARING", "READY"}:
                return self.abort_before_export(txid, exc.code)
            # EXPORTING may have completed on source even if confirmation failed.
            self.change(txid, "BLOCKED", reason=exc.code)
            return {"txn_id": txid, "status": "PENDING", "stage": "BLOCKED", "reason": exc.code}

    def dispatch(self, op: str, p: dict, admin: bool) -> dict:
        if op == "plan":
            fields(p, {"profile", "demand"})
            return self.plan(profile(p["profile"]), integer(p["demand"], 1, 256))
        if op == "transfer":
            fields(p, {"txn_id", "plan"}, {"stop_after"})
            stop = p.get("stop_after")
            require(stop is None or admin, "ADMIN_REQUIRED")
            require(stop in {None, "READY", "OUTBOX", "DELIVERED"}, "INVALID_CHECKPOINT")
            return self.begin(ident(p["txn_id"]), p["plan"], stop)
        if op == "resume":
            fields(p, {"txn_id"})
            return self.advance(ident(p["txn_id"]))
        if op == "state":
            fields(p, set())
            return {"transactions": [dict(r) for r in self.db.execute("SELECT txn_id,stage,reason FROM tx ORDER BY txn_id")]}
        raise Refusal("UNKNOWN_OPERATION")


def install_loopback_guard() -> None:
    def audit(event, args):
        if event in {"socket.bind", "socket.connect"}:
            addr = args[1]
            if not (type(addr) is tuple and len(addr) == 2 and addr[0] == "127.0.0.1"):
                raise PermissionError("P3_R002_NON_LOOPBACK_FORBIDDEN")
        elif event == "socket.getaddrinfo":
            if args[0] not in {"127.0.0.1", None}:
                raise PermissionError("P3_R002_DNS_FORBIDDEN")
    sys.addaudithook(audit)


def serve(folder: Path, config: dict, factory) -> None:
    fields(config, {"role", "token", "admin_token"}, {"model", "peers"})
    require(config["role"] in {"source", "target", "coordinator"}, "INVALID_ROLE")
    for field in ("token", "admin_token"):
        require(type(config[field]) is str and len(config[field]) == 64 and all(c in "0123456789abcdef" for c in config[field]), "INVALID_TOKEN")
    require(config["token"] != config["admin_token"], "TOKEN_ROLES_MUST_DIFFER")
    require(folder.is_dir() and not folder.is_symlink(), "INVALID_SERVICE_FOLDER")
    if config["role"] != "coordinator":
        require(config["model"]["role"] == config["role"], "MODEL_ROLE_MISMATCH")
    stop = threading.Event()
    store = factory(folder, config)
    log = folder / "public_rpc.jsonl"
    birth = time.monotonic()
    requests = [0]

    def parent_watch():
        try:
            # Parent keeps this pipe open. EOF also cleans up after parent death.
            sys.stdin.buffer.read(1)
        finally:
            stop.set()
    threading.Thread(target=parent_watch, daemon=True).start()
    def stop_signal(_sig, _frame):
        stop.set()
    signal.signal(signal.SIGTERM, stop_signal)
    signal.signal(signal.SIGINT, stop_signal)

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            self.request.settimeout(4.0)
            op = "UNPARSED"
            params = None
            accepted = False
            try:
                raw = self.rfile.readline(MAX_MESSAGE + 1)
                require(raw.endswith(b"\n") and len(raw) <= MAX_MESSAGE, "MESSAGE_TOO_LARGE_OR_TRUNCATED")
                obj = strict_loads(raw)
                fields(obj, {"protocol", "token", "op", "params"})
                require(obj["protocol"] == PROTOCOL, "INVALID_PROTOCOL")
                require(type(obj["token"]) is str, "AUTHENTICATION_FAILED")
                admin = hmac.compare_digest(obj["token"], config["admin_token"])
                require(admin or hmac.compare_digest(obj["token"], config["token"]), "AUTHENTICATION_FAILED")
                require(type(obj["op"]) is str and len(obj["op"]) <= 80, "INVALID_OPERATION")
                op, params = obj["op"], obj["params"]
                accepted = True
                if op == "shutdown":
                    require(admin, "ADMIN_REQUIRED")
                    fields(params, set())
                    stop.set()
                    answer = {"stopping": True}
                elif op == "health":
                    fields(params, set())
                    answer = {"role": config["role"], "pid": os.getpid(), "bind": "127.0.0.1", "protocol": PROTOCOL}
                else:
                    answer = store.dispatch(op, params, admin)
                reply = {"ok": True, "data": answer}
            except Refusal as exc:
                reply = {"ok": False, "error": exc.code}
            except (OSError, UnicodeError, ValueError) as exc:
                reply = {"ok": False, "error": "IO_OR_DECODE_ERROR"}
                append_log(folder / "errors.jsonl", {"type": type(exc).__name__, "op": op})
            except Exception as exc:
                reply = {"ok": False, "error": "INTERNAL_ERROR"}
                append_log(folder / "errors.jsonl", {"type": type(exc).__name__, "op": op})
            requests[0] += 1
            append_log(log, {"seq": requests[0], "op": op, "params": params if accepted else None, "reply": reply})
            try:
                self.wfile.write((canonical(reply) + "\n").encode("ascii"))
            except OSError:
                # Commit may already exist; repeated operation must be idempotent.
                append_log(log, {"seq": requests[0], "reply_delivery": "UNKNOWN"})

    class Server(socketserver.TCPServer):
        allow_reuse_address = False
        request_queue_size = 8
        timeout = 0.2
        def verify_request(self, request, address):
            return address[0] == "127.0.0.1"
        def handle_error(self, request, address):
            append_log(folder / "errors.jsonl", {"type": "HANDLER_ERROR"})

    try:
        with Server(("127.0.0.1", 0), Handler) as server:
            print(canonical({"ready": True, "role": config["role"], "pid": os.getpid(), "python": list(sys.version_info[:3]),
                             "host": "127.0.0.1", "port": server.server_address[1], "protocol": PROTOCOL,
                             "model_id": store.name if config["role"] != "coordinator" else "coordinator"}), flush=True)
            while not stop.is_set() and time.monotonic() - birth < 240:
                server.handle_request()
    finally:
        store.close()
        append_log(folder / "process_exit.jsonl", {"pid": os.getpid(), "closed": True, "requests": requests[0]})
