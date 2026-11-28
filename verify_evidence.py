"""Check the published R025 graph and independently score the archived R039 runs."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import struct


EVIDENCE = Path(__file__).resolve().parent / "evidence"


def read(name):
    return json.loads((EVIDENCE / name).read_text(encoding="utf-8"))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def native_digest(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"
    return hashlib.sha256(raw.encode()).hexdigest()


def verify_graph(case):
    graph, events, result = case["graph"], case["events"], case["execution"]
    payload = {k: v for k, v in graph.items() if k != "graph_sha256"}
    require(native_digest(payload) == graph["graph_sha256"] == result["multi_dependency_dag_sha256"],
            "Graph and execution fingerprints differ")
    nodes = {n["id"]: n for n in graph["nodes"]}
    checkpoints = ["P1_INITIAL", "P1_EPOCH_1", "P1_EPOCH_2"]
    parents = checkpoints + ["P3_EVENT_2"]
    required_edges = {(p, "JOIN") for p in parents} | {
        ("P3_EVENT_1", "P1_EPOCH_1"), ("P1_INITIAL", "P1_EPOCH_1"),
        ("P1_EPOCH_1", "P1_EPOCH_2"), ("P3_EVENT_2", "P1_EPOCH_2"), ("JOIN", "P3_EFFECT")}
    require(len(events) == 2 and len(nodes) == len(graph["nodes"]) == 7
            and len(graph["edges"]) == len(required_edges) and set(map(tuple, graph["edges"])) == required_edges
            and nodes["JOIN"]["required"] == parents, "Unexpected dependency graph")
    for field in ("checkpoint_id", "checkpoint_sha", "r021_native_recovery_sha"):
        require(len({nodes[p]["witness"][field] for p in checkpoints}) == 3, "Checkpoint records must be distinct")
    for n, event in enumerate(events, 1):
        require(event["event_phase"] == n and event["kind"] == "P3_NATIVE_RECONFIGURATION"
                and native_digest(event) == nodes[f"P3_EVENT_{n}"]["event_sha256"], "Event mismatch")
    effect = nodes["P3_EFFECT"]
    require(events[1]["previous_event_epoch_sha256"] == nodes["P3_EVENT_1"]["epoch_sha256"]
            and graph["commit_epoch_sha256"] == nodes["P3_EVENT_2"]["epoch_sha256"]
            and effect["plan_sha256"] == events[1]["live_plan_sha256"]
            and effect["generations"] == events[1]["generations_after"]
            and effect["q"] == events[1]["expected_q"] == 2, "Plan, generations or event chain differ")
    return {"selected_checkpoints": len(checkpoints), "reconfigurations": len(events), "final_batch": effect["q"],
            "recorded_transfers": result["native_transfer_count"], "recorded_ledger": result["ledger"]}


def samples(seed_index, count):
    state = 91573 * seed_index
    values = []
    for _ in range(count):
        state = (1664525 * state + 1013904223) & 0xffffffff
        values.append(14000 + (state >> 12) % 18000)
    return values


def leaves(node, edges):
    if node not in edges:
        return [node]
    return [leaf for child in edges[node] for leaf in leaves(child, edges)]


def mean(values, names, offsets):
    adjustment = sum(offsets[name] for name in names)
    return sum(max(17000, min(26000, value + adjustment)) for value in values) // len(values)


def verify_workload(case):
    count, initial = case["sample_count_per_job"], case["initial_offsets"]
    updated = dict(initial, **case["changed_offsets"])
    jobs = case["jobs"]
    require(set(jobs) == {f"T{i:02d}" for i in range(1, 11)} and count == 4096, "Unexpected experiment inputs")
    summary = {arm: Counter() for arm in ("paired", "classical")}
    for job, row in jobs.items():
        values = samples(row["seed_index"], count)
        data = struct.pack(f"<{count}i", *values)
        require(hashlib.sha256(data).hexdigest() == row["input_sha256"], "Input digest differs for " + job)
        deps = leaves(job, case["edges"])
        expected = mean(values, deps, updated)
        require(mean(values, deps, initial) == row["stored_value"], "Initial mean differs for " + job)
        reuse = not set(deps).intersection(case["changed_offsets"])
        version = 1 if reuse else 2
        for arm, total in summary.items():
            observed = row[arm]
            deliveries = observed["deliveries"]
            require(observed["reused"] is reuse and observed["repeat_receipt_equal"] is True
                    and observed["samples_read"] == (0 if reuse else count) and len(deliveries) == 1,
                    f"Decision, read count or delivery count differs for {arm}/{job}")
            message = deliveries[0]
            require(message["tx"] == f"r039_{job}_v{version}" and message["body"]["id"] == f"{job}_v{version}"
                    and message["body"]["payload"] == {"tick": int(job[1:]), "unit": "milliCelsius", "value": expected},
                    f"Wrong delivered version or value for {arm}/{job}")
            total["reused"] += int(reuse)
            total["recomputed"] += int(not reuse)
            total["samples_read_after_pause"] += observed["samples_read"]
            total["delivered"] += len(deliveries)
    for arm, total in summary.items():
        require(all(case["reported_totals"][arm][key] == val for key, val in total.items()), "Totals disagree")
    return {arm: dict(totals) for arm, totals in summary.items()}


if __name__ == "__main__":
    print(json.dumps({"R025": verify_graph(read("r025.json")), "R039": verify_workload(read("r039.json"))},
                     indent=2, sort_keys=True))
