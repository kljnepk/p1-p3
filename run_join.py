"""Recheck three P1 checkpoints against a live P3 transfer plan after two capacity changes."""
from contextlib import ExitStack, closing
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from components.p1.controller import Controller
from components.p1.fixtures import CheckoutService
from components.p1.model import ALLOW, checkout
from components.p1.store import Store
from components.p1.transport import checkpoint_for, local_workflow
from demo import available, model
from p3_cluster import Cluster


OWNERS = ("initial", "after_first_change", "after_second_change")
ORDER = (20, 10, 25, True)


@dataclass(frozen=True)
class Step:
    owner: str
    previous_relation: str | None
    relation: str
    receiver_generation: int
    revision: int
    checkpoint: str


def checkpoint(controller, execution):
    run = controller.store.get(execution)
    if not run or run["reference"] != ALLOW or run["value"] != ALLOW:
        return None
    live = controller.store.current(run["branch"])
    if not live or live["status"] != "repaired" or live["rev"] != run["revision"]:
        return None
    point = checkpoint_for(run["checkpoints"], execution, controller.context, set(controller.profile.fields))
    if point is None:
        return None
    encoded = json.dumps(point, sort_keys=True, separators=(",", ":")).encode()
    return live["rev"], hashlib.sha256(encoded).hexdigest()


def join_valid(steps, controllers, current_plan):
    if tuple(step.owner for step in steps) != OWNERS or steps[-1].relation != current_plan["relation_id"]:
        return False
    previous, generation = None, 0
    for step in steps:
        if step.previous_relation != previous or step.receiver_generation <= generation:
            return False
        execution = step.owner + "-" + step.relation
        if checkpoint(controllers[step.owner], execution) != (step.revision, step.checkpoint):
            return False
        previous, generation = step.relation, step.receiver_generation
    return generation == current_plan["target"]["generation"]


def run_case(revoke=None):
    if revoke is not None and revoke not in OWNERS:
        raise ValueError("Unknown checkpoint owner")
    with TemporaryDirectory() as location:
        root = Path(location).resolve()
        folder = root / "transfer"
        steps, controllers, services = [], {}, {}
        with ExitStack() as stack:
            cluster = stack.enter_context(Cluster(folder, model("source"), model("target")))
            for index, owner in enumerate(OWNERS):
                if index:
                    cluster.call("target", "lab.set_free_capacity",
                                 {"profile": "pallet-json-v1", "free": 4 - index}, admin=True)
                plan = cluster.plan(4)
                services[owner] = CheckoutService()
                flow = stack.enter_context(local_workflow(services[owner]))
                store = stack.enter_context(closing(Store(root / (owner + ".sqlite3"))))
                ctrl = controllers[owner] = Controller(checkout(), flow, store)
                ctrl.initialize()
                ctrl.deliver("incident", ctrl.profile.incident)
                ctrl.audit("incident")
                execution = owner + "-" + plan["relation_id"]
                ctrl.deliver(execution, ORDER)
                if not ctrl.audit(execution):
                    raise RuntimeError("Could not establish the initial order approval")
                revision, fingerprint = checkpoint(ctrl, execution)
                steps.append(Step(owner, steps[-1].relation if steps else None, plan["relation_id"],
                                  plan["target"]["generation"], revision, fingerprint))

            if revoke is not None:
                services[revoke].drift = True
                ctrl = controllers[revoke]
                ctrl.deliver("fresh-policy-check", ORDER)
                if ctrl.audit("fresh-policy-check"):
                    raise RuntimeError("The changed policy was not detected")

            current = cluster.plan(4)
            valid = join_valid(steps, controllers, current)
            # Independent comparison, for these declared prerequisites and observed revocations.
            observed = {owner: ctrl.store.current("candidate") for owner, ctrl in controllers.items()}
            versions_match = all(observed[s.owner]["rev"] == s.revision
                                 and observed[s.owner]["status"] == "repaired" for s in steps)
            latest_matches = observed[steps[-1].owner]["rev"] == steps[-1].revision
            if valid != versions_match or current["q"] != 2:
                raise RuntimeError("Different decisions or unexpected target capacity")
            if valid:
                first = cluster.transfer("JOIN_DELIVERY", current)
                if first["status"] != "DONE" or cluster.transfer("JOIN_DELIVERY", current) != first:
                    raise RuntimeError("Receipt mismatch")
        source, target = available(folder, "source"), available(folder, "target")
        stock = {item["payload"]["cargo_id"] for item in model("source")["items"]}
        if (len(target) != (2 if valid else 0) or set(source + target) != stock
                or len(source) + len(target) != len(stock)):
            raise RuntimeError("Inventory mismatch")
        return {"receiver_generations": [s.receiver_generation for s in steps], "checkpoints": len(steps),
                "all_checkpoints_current": valid, "declared_version_check": versions_match,
                "latest_checkpoint_current": latest_matches, "delivered_units": len(target)}


def run():
    return {"all_current": run_case(), "first_withdrawn": run_case(OWNERS[0]),
            "second_withdrawn": run_case(OWNERS[1])}


if __name__ == "__main__":
    print(json.dumps(run(), indent=2, sort_keys=True))
