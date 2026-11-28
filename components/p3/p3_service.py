"""Entry point for an owner-local model or its coordinator."""
import os
from pathlib import Path
import sys

import p3_recovery
import p3_runtime as rt


class Coordinator(p3_recovery.RecoveryCoordinator):
    def dispatch(self, op, params, admin):
        if op == "recover":
            rt.fields(params, {"txn_id"})
            return self.recover(rt.ident(params["txn_id"]))
        return super().dispatch(op, params, admin)


def create_store(folder, config):
    if config["role"] != "coordinator":
        return p3_recovery.RecoveryModel(folder, config["model"])
    peers = config["peers"]

    def remote(role, op, params):
        return rt.rpc(peers[role], op, params, log=folder / "wire.jsonl")

    return Coordinator(folder, peers, remote)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--service":
        raise SystemExit("Use demo.py to launch the three-process example.")
    os.umask(0o077)
    rt.install_loopback_guard()
    raw = sys.stdin.buffer.readline(rt.MAX_MESSAGE + 1)
    rt.require(raw.endswith(b"\n") and len(raw) <= rt.MAX_MESSAGE, "BOOTSTRAP_SIZE")
    rt.serve(Path(sys.argv[2]), rt.strict_loads(raw), create_store)
