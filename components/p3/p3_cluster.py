"""Local three-process emulation harness, adapted from P3 R002B."""
from __future__ import annotations

from copy import deepcopy
import json
import os
from pathlib import Path
import secrets
import select
import subprocess
import sys
import time

import p3_runtime as rt

HERE = Path(__file__).resolve().parent


def write_json(path: Path, value):
    with path.open("x", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
        f.write("\n")


def ensure(condition, label):
    if not condition:
        raise AssertionError(label)


def expect_refusal(code, function, *args, **kwargs):
    try:
        function(*args, **kwargs)
    except rt.Refusal as exc:
        ensure(exc.code == code, "REFUSAL_CODE: expected " + code + ", got " + exc.code)
    else:
        raise AssertionError("MISSING_REFUSAL: " + code)


def make_config(role, profiles=None, number=4):
    profiles = profiles if profiles is not None else ["pallet-json-v1"] * number
    cfg = {"role": role, "model": "MODEL_A" if role == "source" else "MODEL_B", "elements": [], "items": []}
    for index, prof in enumerate(profiles):
        mid = "PRIVATE_MEMBER_" + role.upper() + "_" + str(index)
        cap = 3 if role == "source" else 4
        cfg["elements"].append({"member_id": mid, "profile": prof, "capacity": cap, "enabled": True})
        if role == "source":
            for j in range(cap):
                seq = index * cap + j + 1
                payload = {"cargo_id": "CARGO_" + str(seq).zfill(4), "kind": rt.PROFILE_KINDS[prof], "units": 1}
                if prof == "process-event-v1":
                    payload.update(event="arrived", tick=100 + seq)
                elif prof == "technical-state-v1":
                    payload.update(signal="belt_speed_mm_s", value=50 + seq, tick=100 + seq)
                cfg["items"].append({"member_id": mid, "profile": prof, "payload": payload})
    return cfg


class Cluster:
    """Three component processes plus this experimental supervisor; loopback only."""
    def __init__(self, folder: Path, source=None, target=None, *, interpreters=None):
        self.folder = folder
        self.interpreters = dict(interpreters or {})
        if not self.interpreters.keys() <= {"source", "target", "coordinator"}:
            raise ValueError("Unknown interpreter role")
        folder.mkdir(mode=0o700)
        self.configs = {"source": deepcopy(source) if source is not None else make_config("source"),
                        "target": deepcopy(target) if target is not None else make_config("target")}
        self.active = {}
        self.history = []
        self.initial_pids = {}
        self.closed = False
        for role in ("source", "target", "coordinator"):
            (folder / role).mkdir(mode=0o700)
        for role in ("source", "target"):
            write_json(folder / role / "config.json", self.configs[role])

    def start(self, role):
        token, admin_token = secrets.token_hex(32), secrets.token_hex(32)
        cfg = {"role": role, "token": token, "admin_token": admin_token}
        if role != "coordinator":
            cfg["model"] = self.configs[role]
        else:
            cfg["peers"] = {name: {k: self.active[name]["endpoint"][k] for k in ("host", "port", "role", "model_id", "token")}
                            for name in ("source", "target")}
        instance = sum(row["role"] == role for row in self.history) + 1
        error_file = (self.folder / role / ("stderr_" + str(instance) + ".log")).open("xb")
        p = subprocess.Popen([self.interpreters.get(role, sys.executable), "-E", "-s", "-S", "-B", str(HERE / "p3_service.py"), "--service", str(self.folder / role)],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=error_file,
                             cwd=str(self.folder / role), env={"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LANG": "C", "LC_ALL": "C"})
        item = {"process": p, "role": role, "endpoint": None, "error_file": error_file,
                "instance": instance, "pid": p.pid, "reaped": False, "intentional_kill": False, "exit_code": None}
        self.history.append(item)
        self.active[role] = item
        p.stdin.write((rt.canonical(cfg) + "\n").encode("ascii"))
        p.stdin.flush()
        deadline = time.monotonic() + 15.0
        raw = b""
        while time.monotonic() < deadline:
            if p.poll() is not None:
                raise RuntimeError("SERVICE_START_FAILED_" + role + "_EXIT_" + str(p.returncode))
            ready, _, _ = select.select([p.stdout.fileno()], [], [], 0.15)
            if ready:
                raw += os.read(p.stdout.fileno(), 4096)
                if b"\n" in raw:
                    break
                ensure(len(raw) <= 16384, "READY_MESSAGE_TOO_LARGE")
        ensure(raw.endswith(b"\n"), "SERVICE_START_TIMEOUT_" + role)
        data = rt.strict_loads(raw)
        ensure(data["ready"] is True and data["pid"] == p.pid and data["role"] == role and data["host"] == "127.0.0.1", "INVALID_READY")
        item["endpoint"] = dict(data, token=token, admin_token=admin_token)
        self.initial_pids.setdefault(role, p.pid)
        answer = rt.rpc(item["endpoint"], "health", {})
        ensure(answer["pid"] == p.pid and answer["bind"] == "127.0.0.1", "TCP_HEALTH")
        return item

    def __enter__(self):
        try:
            for role in ("source", "target", "coordinator"):
                self.start(role)
            return self
        except BaseException:
            self.close()
            raise

    def call(self, role, op, params=None, admin=False):
        return rt.rpc(self.active[role]["endpoint"], op, params or {}, admin=admin,
                      log=self.folder / "supervisor_wire.jsonl", timeout=40.0 if role == "coordinator" else 8.0)

    def plan(self, demand=7, prof="pallet-json-v1"):
        return self.call("coordinator", "plan", {"profile": prof, "demand": demand})

    def transfer(self, txid, plan, stop=None):
        p = {"txn_id": txid, "plan": plan}
        if stop:
            p["stop_after"] = stop
        return self.call("coordinator", "transfer", p, admin=bool(stop))

    def state(self, role):
        return self.call(role, "state")

    def _reap(self, item, intentional=False):
        p = item["process"]
        if intentional and p.poll() is None:
            item["intentional_kill"] = True
            p.kill()
        try:
            p.wait(timeout=4)
        except subprocess.TimeoutExpired:
            p.terminate()
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=3)
        item["reaped"] = p.poll() is not None
        item["exit_code"] = p.returncode
        for f in (p.stdin, p.stdout, item["error_file"]):
            try:
                if f:
                    f.close()
            except OSError:
                pass

    def kill(self, role):
        item = self.active.pop(role)
        self._reap(item, intentional=True)

    def restart_coordinator(self):
        previous = self.active["coordinator"]["pid"]
        self.kill("coordinator")
        current = self.start("coordinator")["pid"]
        ensure(previous != current, "COORDINATOR_NOT_RESTARTED")

    def restart_all(self):
        previous = {r: self.active[r]["pid"] for r in self.active}
        for role in ("coordinator", "source", "target"):
            self.kill(role)
        for role in ("source", "target", "coordinator"):
            ensure(self.start(role)["pid"] != previous[role], "MODEL_NOT_RESTARTED")

    def expected(self, received, source_active, in_transit=0, pending=0, completed=None):
        e = {"received": received, "source_active": source_active, "in_transit": in_transit, "pending_transactions": pending}
        if completed is not None:
            e["completed_transactions"] = completed
        write_json(self.folder / "EXPECTED.json", e)

    def close(self):
        if self.closed:
            return
        self.closed = True
        for role in ("coordinator", "source", "target"):
            item = self.active.pop(role, None)
            if item is None:
                continue
            if item["process"].poll() is None:
                try:
                    if item["endpoint"]:
                        rt.rpc(item["endpoint"], "shutdown", {}, admin=True, timeout=2.0)
                except (OSError, rt.Refusal):
                    pass
                # Closing the control pipe is a second, bounded shutdown channel.
                try:
                    item["process"].stdin.close()
                except OSError:
                    pass
            self._reap(item)
        history = [{key: value for key, value in item.items() if key in {"role", "instance", "pid", "reaped", "intentional_kill", "exit_code"}}
                   for item in self.history]
        write_json(self.folder / "LIFECYCLE.json", {"roles": sorted(self.initial_pids), "initial_pids": self.initial_pids,
                    "all_children_reaped": all(item["reaped"] for item in self.history), "history": history,
                    "transport": "JSON-lines TCP 127.0.0.1 only", "controller_is_additional_supervisor": True})

    def __exit__(self, _type, _value, _tb):
        self.close()


