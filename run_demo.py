"""Allow a new P3 delivery only after checking its order decision with P1."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from components.p1.controller import Controller
from components.p1.fixtures import CheckoutService
from components.p1.model import ALLOW, checkout
from components.p1.store import Store
from components.p1.transport import local_workflow
from demo import available, model
from p3_cluster import Cluster
from reference_delivery import run_reference


def check_order(controller, request_id, order):
    decision = controller.deliver(request_id, order)
    verified = controller.audit(request_id) if decision["route"] == "reuse" else True
    return {"cached_or_computed": decision["value"], "verified": verified,
            "current_answer": controller.store.get(request_id)["reference"],
            "allow_new_delivery": verified and decision["value"] == ALLOW}


def run_case(change_policy):
    profile, service = checkout(), CheckoutService()
    order = (20, 10, 25, True)
    with TemporaryDirectory() as location:
        root = Path(location).resolve()
        folder = root / "transfer"
        with local_workflow(service) as flow, closing(Store(root / "decisions.sqlite3")) as store, \
                Cluster(folder, model("source"), model("target")) as cluster:
            controller = Controller(profile, flow, store)
            controller.initialize()
            controller.deliver("repair-example", profile.incident)
            if controller.audit("repair-example"):
                raise RuntimeError("Expected the original P1 checkout incident")

            first_plan = cluster.plan(2)
            first_check = check_order(controller, "first-order", order)
            if not first_check["allow_new_delivery"]:
                raise RuntimeError("Expected the first order to pass")
            first = cluster.transfer("ORDER_1", first_plan)
            if first["status"] != "DONE" or first["q"] != 2:
                raise RuntimeError("First delivery did not complete")
            old_plan = cluster.plan(2)
            change = cluster.call("target", "lab.set_free_capacity",
                                  {"profile": "pallet-json-v1", "free": 1}, admin=True)
            service.drift = change_policy
            stale = cluster.transfer("OLD_PLAN", old_plan)
            if stale.get("status") != "ABORTED" or stale.get("reason") != "STALE_GENERATION":
                raise RuntimeError("A change of receiver capacity must retire the old plan")

            new_plan = cluster.plan(2)
            if new_plan["q"] != 1 or new_plan["target"]["generation"] != change["generation"]:
                raise RuntimeError("New plan does not match the receiver")
            decision = check_order(controller, "order-after-reconfiguration", order)
            next_ids = []
            if decision["allow_new_delivery"]:
                next_delivery = cluster.transfer("ORDER_2", new_plan)
                if next_delivery["status"] != "DONE" or next_delivery["q"] != new_plan["q"]:
                    raise RuntimeError("Replacement delivery did not complete")
                next_ids = next_delivery["cargo_ids"]
            replay = cluster.transfer("ORDER_1", first_plan)
        source, target = available(folder, "source"), available(folder, "target")
        initial_ids = {i["payload"]["cargo_id"] for i in model("source")["items"]}
        if (replay != first or set(first["cargo_ids"] + next_ids) != set(target)
                or len(source) + len(target) != len(initial_ids) or set(source + target) != initial_ids):
            raise RuntimeError("Unexpected receipt or final inventory")
        return {"first_delivery": first["q"], "stale_plan": stale["reason"],
                "replanned_quantity": new_plan["q"], "order_after_change": decision,
                "newly_delivered_after_change": len(next_ids), "original_receipt_replayed": replay == first,
                "final_receiver_units": len(target)}


def run():
    results = {}
    for name, drift in [("capacity_change_only", False), ("capacity_and_policy_change", True)]:
        paired = run_case(drift)
        service, profile = CheckoutService(), checkout()
        context = {"tenant": "demo", "workflow": profile.name, "version": "v1", "effect_profile": "pure-decision-v1"}
        with TemporaryDirectory() as location, local_workflow(service) as flow:
            reference = run_reference(Path(location), drift, service, flow, context,
                                      profile.mapping((20, 10, 25, True)))
        comparable = {key: paired[key] for key in paired if key != "order_after_change"}
        comparable["current_answer"] = paired["order_after_change"]["current_answer"]
        if comparable != reference:
            raise RuntimeError("The two policies produced different delivery outcomes")
        results[name] = {"p1_p3": paired, "version_and_receipt": reference}
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="print the complete result")
    args = parser.parse_args()
    result = run()
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print("Case                          Current answer   P1 + P3 total   Reference total")
        for name, arms in result.items():
            row = arms["p1_p3"]
            print(f"{name:28}  {row['order_after_change']['current_answer']:14}   "
                  f"{row['final_receiver_units']:>13}   {arms['version_and_receipt']['final_receiver_units']:>15}")
