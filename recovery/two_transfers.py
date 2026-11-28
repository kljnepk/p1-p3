"""Two distinct pending deliveries in one P3 cluster share a group change."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from components.p1.transport import local_workflow
from .domain import INCIDENT, OWNERS, Service, hidden_mask
from .learners import Approval
from .run_experiment import need
from .system import Gate, change_group, digest, ledger, open_cluster, register_in_flight, restart_in_flight


def run(strategy):
    transactions = {"LEFT":(("all",(0,)), "pass", "pass"),
                    "RIGHT":("pass", ("all",(2,)), "pass")}
    with TemporaryDirectory(prefix="two-in-flight-") as td, ExitStack() as stack:
        root = Path(td)
        cluster, cfg = open_cluster(root, stack)
        gates, receipts = {}, {}
        for txid, rules in transactions.items():
            work = root / txid
            work.mkdir()
            owners = {}
            for name, rule in zip(OWNERS, rules):
                flow = stack.enter_context(local_workflow(Service(hidden_mask(rule))))
                owner = owners[name] = Approval(strategy, txid+"-"+name, flow, work, stack)
                owner.initialize()
            receipts[txid] = register_in_flight(cluster,txid,cluster.plan(2),owners,work,delivered=True)
            gates[txid] = Gate(work, cluster, owners)
        restart_in_flight(cluster, transactions)
        old_receipts = {t:digest(v) for t,v in receipts.items()}
        need(old_receipts["LEFT"] != old_receipts["RIGHT"], "Two distinct original deliveries required")
        initial = {t:ledger(root,t) for t in transactions}
        need(all(g.audit_group_change() is None for g in gates.values()), "Unexpected pre-incident audit")
        change_group(cluster,cfg,INCIDENT,True)
        affected = {}
        for t,g in gates.items():
            incident, observed = g.audit_group_change()
            affected[t] = [o for o,a in g.owners.items() if a.affected]
            need(g.resolve(g.propose(incident,"incident",observed))["decision"] == "HOLD", "Incident")
        need(affected == {"LEFT":["A"],"RIGHT":["B"]}, "Wrong link between change and prior approval")
        chilled = change_group(cluster,cfg,(1,0,0),False)
        left,right = gates["LEFT"],gates["RIGHT"]
        l,r = left.propose(chilled,1),right.propose(chilled,1)
        crossed = [right.resolve(l)["decision"],left.resolve(r)["decision"]]
        need(crossed == ["STALE_EVIDENCE"]*2 and all(ledger(root,t) == initial[t] for t in transactions),
             "Evidence from another transfer affected the ledger")
        held = right.resolve(r,fresh=True)["decision"]
        completed = left.resolve(l,fresh=True)["decision"]
        partial = ledger(root,"RIGHT")
        need((completed,held) == ("DONE","HOLD") and dict(partial["coordinator"]) == {"LEFT":"DONE","RIGHT":"OUTBOX"}
             and partial["receiver_deliveries"] == 2, "Expected only LEFT to close")
        scanned = change_group(cluster,cfg,(0,0,1),True)
        need(right.resolve(right.propose(scanned,2),fresh=True)["decision"] == "DONE", "RIGHT did not close")
        for t in transactions:
            need(cluster.call("coordinator","recover",{"txn_id":t})["status"] == "DONE", "Retry")
        final = {t:ledger(root,t) for t in transactions}
        new_receipts = {t:digest(v["receiver_receipt"]) for t,v in final.items()}
        need(old_receipts == new_receipts and all(len(set(v["receiver_ids"])) == 4 and v["receiver_deliveries"] == 2
             and v["source_available"] == 8 and dict(v["coordinator"]) == {"LEFT":"DONE","RIGHT":"DONE"}
             for v in final.values()), "Expected both unchanged receipts and exactly two deliveries")
        return {"arm":strategy, "affected":affected, "crossed_proposals":crossed,
                "stages_with_chilling_only":dict(partial["coordinator"]),
                "final_stages":dict(final["RIGHT"]["coordinator"]), "final_cargo":final["RIGHT"]["receiver_ids"],
                "total_delivery_events":final["RIGHT"]["receiver_deliveries"], "original_receipts":old_receipts,
                "final_receipts":new_receipts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a new output path")
    rows = [run(s) for s in ("p1", "binary")]
    args.output.write_text(json.dumps({"rows":rows},indent=2,sort_keys=True)+"\n")
    print("2 pairs of simultaneously pending transfers completed")


if __name__ == "__main__":
    main()
