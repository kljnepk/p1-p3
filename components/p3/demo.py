"""Run the filing example (description [0061]–[0068]) over loopback TCP."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from p3_cluster import Cluster, make_config


def model(role, number=4, *, channels=None, profiles=None):
    cfg = make_config(role, profiles=profiles, number=number)
    ids = [p["member_id"] for p in cfg["elements"]]
    anchors = ["PRIVATE_" + role + "_in", "PRIVATE_" + role + "_out"]
    graph = {"anchors": anchors, "nodes": {a: "junction" for a in anchors},
             "edges": [[a, m] for a in anchors for m in ids],
             "channels": {m: ["standard"] for m in ids}}
    graph["nodes"].update({m: "transfer_port" for m in ids})
    if channels is not None:
        if len(channels) != len(ids):
            raise ValueError("Expected one list of channel labels per port")
        graph["channels"] = dict(zip(ids, channels))
    cfg["topology"] = graph
    return cfg


def available(folder, role):
    with closing(sqlite3.connect((folder / role / "model.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        return [r[0] for r in db.execute("SELECT cargo_id FROM items WHERE state='AVAILABLE' ORDER BY cargo_id")]


def example(folder, *, interpreters=None):
    folder = Path(folder).resolve()
    source, target = model("source"), model("target")
    with Cluster(folder, source, target, interpreters=interpreters) as c:
        pids = list(c.initial_pids.values())
        versions = {r: ".".join(map(str, n["endpoint"]["python"])) for r, n in c.active.items()}
        plan = c.plan(7)
        first = c.transfer("T1", plan)
        replay = c.transfer("T1", plan)
        stale = c.plan(4)
        change = c.call("target", "lab.set_free_capacity", {"profile": "pallet-json-v1", "free": 2}, admin=True)
        rejected = c.transfer("OLD_PLAN", stale)
        new = c.plan(4)
        second = c.transfer("T2", new)
        replay_after_change = c.transfer("T1", plan)
    left, right = available(folder, "source"), available(folder, "target")
    original = {i["payload"]["cargo_id"] for i in source["items"]}
    wire = (folder / "coordinator" / "wire.jsonl").read_text()
    ids = [node for side in (source, target) for node in side["topology"]["nodes"]]
    private_in_wire = [m for m in ids if json.dumps(m) in wire]
    if not (len(set(pids)) == 3 and plan["pair_count"] == 16 and first["status"] == "DONE"
            and first["q"] == 7 and replay == replay_after_change == first and change["generation"] == 2
            and rejected == {"txn_id": "OLD_PLAN", "status": "ABORTED", "reason": "STALE_GENERATION"}
            and second["status"] == "DONE" and second["q"] == 2 and not private_in_wire
            and len(right) == 9 and len(left) == 3 and not set(left).intersection(right)
            and set(left + right) == original and set(first["cargo_ids"] + second["cargo_ids"]) == set(right)):
        raise RuntimeError("The example did not reproduce the expected state")
    report = {"transport": "TCP loopback", "distinct_processes": len(set(pids)),
            "initial_groups": [plan[r]["members"] for r in ("source", "target")],
            "initial_available": [plan[r]["available"] for r in ("source", "target")],
            "admissible_pairs": plan["pair_count"], "first_delivery": first["q"],
            "new_target_generation": change["generation"], "stale_request": rejected["reason"],
            "second_demand": new["demand"], "second_delivery": second["q"],
            "terminal_replay_equal": replay_after_change == first, "source_remaining": len(left),
            "target_unique": len(set(right)), "private_node_ids_in_coordinator_wire": private_in_wire}
    if interpreters:
        report["python_by_role"] = versions
    return report


def cycle(folder):
    """Read the two private configurations in the test harness to check the public decision."""
    src = [["X"], ["Y"], ["Z"]]
    dst = [["X","Z"], ["X","Y"], ["Y","Z"]]
    with Cluster(Path(folder).resolve(), model("source", 3, channels=src), model("target", 3, channels=dst)) as cluster:
        plan = cluster.plan(7)
        result = cluster.transfer("CYCLE", plan)
    a, b = (plan[role]["masks"] for role in ("source", "target"))
    rows = [i for i, m in enumerate(src, 1) if sorted(m) in a]
    cols = [j for j, m in enumerate(dst, 1) if sorted(m) in b]
    matrix = [[bool(set(s).intersection(t)) for t in dst] for s in src]
    if not (result["status"] == "DONE" and result["q"] == 4 and all(
            matrix[i - 1][j - 1] for i in rows for j in cols)):
        raise RuntimeError("Invalid group or delivery in the cycle example")
    return {"compatible": matrix, "source_ports": rows, "target_ports": cols,
            "selected_pairs": plan["pair_count"], "delivered": result["q"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="New directory in an existing parent for retaining local databases and logs")
    parser.add_argument("--scenario", choices=("filing", "cycle"), default="filing")
    parser.add_argument("--target-python", help="Interpreter executable for the receiver in the filing example")
    args = parser.parse_args()
    run = example if args.scenario == "filing" else cycle
    kwargs = {}
    if args.target_python:
        path = shutil.which(args.target_python)
        if not path or args.scenario != "filing":
            parser.error("--target-python needs an available interpreter and the filing scenario")
        kwargs["interpreters"] = {"target": str(Path(path).absolute())}
    if args.output:
        result = run(args.output, **kwargs)
    else:
        with tempfile.TemporaryDirectory() as directory:
            result = run(Path(directory) / "run", **kwargs)
    print(json.dumps(result, indent=2, sort_keys=True))
