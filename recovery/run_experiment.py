"""Run the frozen panel. Only the scorer and service know the assignment of hidden rules."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import threading

from components.p1.transport import local_workflow
from .domain import ALLOW, DENY, DOMAIN, FIELDS, INCIDENT, OLD, OWNERS, Case, Service, cases, expected_table, hidden_mask, minimal_losses
from .learners import Approval
from .system import Gate, arm, change_group, digest, group_from, ledger, open_cluster

ARMS = ("p1", "binary", "enumerate", "live")


def need(value, reason):
    if not value:
        raise AssertionError(reason)


def expected_causes(mask):
    # Independent of minimal_losses: check all strict subsets of each loss as bitmasks.
    nulls = [m for m in range(1, 8) if not mask & (1 << (7 ^ m))]
    minimal = [m for m in nulls if not any(k != m and k & m == k for k in nulls)]
    return sorted(tuple(i for i in range(3) if m & (4 >> i)) for m in minimal)


def costs(owners):
    row = {}
    for o, learner in owners.items():
        total = learner.counts()
        earlier = Counter()
        for numbers in learner.stage_calls.values():
            earlier.update(numbers)
        row[o] = {**learner.stage_calls, "followup":dict(total-earlier), "total":dict(total)}
    return row


def in_order(lock, first_function, second_function):
    entered, contender = threading.Event(), threading.Event()
    def first_task():
        with lock:
            entered.set()
            need(contender.wait(10), "Second contender did not arrive")
            return first_function()
    def second_task():
        need(entered.wait(10), "First contender did not arrive")
        contender.set()
        with lock:
            return second_function()
    with ThreadPoolExecutor(max_workers=2) as pool:
        f = pool.submit(first_task)
        s = pool.submit(second_task)
        return f.result(), s.result()


def trial(item, strategy, control="regular"):
    with TemporaryDirectory(prefix="group-recovery-") as temp, ExitStack() as stack:
        folder = Path(temp)
        c, cfg = open_cluster(folder, stack)
        initial_plan = c.plan(2)
        need(tuple(group_from(initial_plan)["features"]) == OLD, "Initial group")
        masks = dict(zip(OWNERS, map(hidden_mask, item.specs)))
        services, owners = {}, {}
        for o, m in masks.items():
            svc = services[o] = Service(m)
            flow = stack.enter_context(local_workflow(svc))
            owners[o] = Approval(strategy, o, flow, folder, stack)
            owners[o].initialize()
        received = control != "missing_receipt"
        initial_receipt = arm(c, initial_plan, owners, folder, delivered=received)
        start = ledger(folder)
        need(start["coordinator"] == [("ORIGINAL", "OUTBOX")] and start["source_state"] == "OUTBOX"
             and start["receiver_deliveries"] == int(received) and start["receiver_receipt"] == initial_receipt,
             "Expected the original in-flight transaction and receiver state")
        g = Gate(folder,c,owners)
        need(g.audit_group_change() is None, "Unexpected audit for an unchanged public group")
        change_group(c,cfg,INCIDENT,True)
        incident, answers = g.audit_group_change()
        diag = {}
        for o,a in owners.items():
            expected = expected_table(masks[o])
            need(a.affected == (expected[DOMAIN.index(INCIDENT)] == DENY), "Wrong affected approval")
            found = minimal_losses(a.table) if a.table else None
            if a.table:
                need(a.table == expected, "Wrong identified policy table")
                actual = sorted(tuple(FIELDS.index(k) for k in loss) for loss in found)
                need(actual == expected_causes(masks[o]), "Incorrect minimal explanations")
            diag[o] = {"affected":a.affected, "table":list(a.table) if a.table else None,
                       "minimal_losses":found, "oracle_minimal_losses":[[FIELDS[i] for i in x]
                                                                       for x in expected_causes(masks[o])],
                       "source_checkpoint":g.ticket["approvals"][o]}
        proposals = []
        flags = {"terminal_replay_identical":False}
        def resolve(snap, seq, observed=None):
            proposal = g.propose(snap, seq, observed)
            result = g.resolve(proposal)
            proposals.append({"group":snap, "policy_answers":proposal["answers"], "decision":result["decision"]})
            return result

        first = resolve(incident, "incident", answers)
        expected_first = any(v == DENY for v in answers.values())
        need((first["decision"] == "HOLD") == expected_first, "Unexpected incident decision")
        result = first
        if expected_first:
            need(ledger(folder) == start, "Hold altered the original transaction")
            if control in ("regular","missing_receipt"):
                for seq,(bits, alternate) in enumerate(((item.partial,False),(OLD,True)),1):
                    current = change_group(c,cfg,bits,alternate)
                    truth = all(expected_table(m)[DOMAIN.index(tuple(current["features"]))] == ALLOW for m in masks.values())
                    result = resolve(current, seq)
                    need((result["decision"] != "HOLD") == truth, "Incorrect actual recovery decision")
                    if truth:
                        break
                    need(ledger(folder) == start, "A rejected recovery changed the receipt")
            elif control == "stale_evidence":
                prior = change_group(c,cfg,OLD,False)
                proposal = g.propose(prior, "bound")
                after = change_group(c,cfg,OLD,True)
                need(prior["features"] == after["features"] and prior["q"] == after["q"]
                     and prior["generation"] != after["generation"], "Expected equal-valued new group")
                blocked = g.resolve(proposal)
                need(blocked["decision"] == "STALE_GROUP" and ledger(folder) == start, "Stale evidence affected transfer")
                flags["stale_decision"] = blocked["decision"]
                result = resolve(after,"requalified")
            else:
                before_revoke = "update_first" in control
                final_live = control.endswith("_fresh")
                current = change_group(c,cfg,OLD,False)
                proposal = g.propose(current,"queued")
                victim = next(o for o,a in owners.items() if a.affected)
                def dispatch_recovery():
                    return g.resolve(proposal, fresh=final_live)
                def revoke():
                    services[victim].withdrawn = True
                pair = in_order(g.lock,revoke,dispatch_recovery) if before_revoke else in_order(g.lock,dispatch_recovery,revoke)
                result = pair[1] if before_revoke else pair[0]
                flags.update(policy_change_first=before_revoke, final_live=final_live, withdrawn_owner=victim,
                             predicted_before_order=all(v[0] == ALLOW for v in proposal["answers"].values()),
                             truth_at_recovery=not before_revoke, decision=result["decision"])
                need(result["decision"] == ("HOLD" if before_revoke and final_live else "DONE"), "Ordering outcome")
        end = ledger(folder)
        need(end["receiver_deliveries"] == int(received) and len(end["receiver_ids"]) == len(set(end["receiver_ids"])) == 2*int(received)
             and (not received or end["receiver_receipt"] == initial_receipt), "Duplicate, missing or overwritten delivery")
        if result["decision"] == "HOLD":
            need(end == start and g.recover_calls == 0, "Unexpected work after denial")
        else:
            need(end["coordinator"] == [("ORIGINAL","DONE" if received else "ABORTED")] and g.recover_calls == 1,
                 "Expected a single resolution of the original transaction")
            need(end["source_available"] == (10 if received else 12), "Incorrect final source inventory")
            again = c.call("coordinator","recover",{"txn_id":g.ticket["txn_id"]})
            need(result["native"] == again and ledger(folder) == end, "Terminal retry changed state")
            flags["terminal_replay_identical"] = True
        return {"case":item.name,"arm":strategy,"control":control,"group_before":g.ticket["old_group"],
                "transaction":g.ticket["txn_id"],"bundle_sha256":g.ticket["bundle"],
                "original_receipt_sha256":digest(initial_receipt) if initial_receipt else None,
                "final_receipt_sha256":digest(end["receiver_receipt"]) if end["receiver_receipt"] else None,
                "diagnoses":diag,"observations":proposals,"decision":result["decision"],"recover_calls":g.recover_calls,
                "receiver_deliveries":end["receiver_deliveries"],"receiver_cargo":end["receiver_ids"],
                "source_stage":end["source_state"],"costs":costs(owners),"controls":flags}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jobs",type=int,default=2)
    parser.add_argument("--smoke",action="store_true")
    args=parser.parse_args()
    if not 1 <= args.jobs <= 8:
        parser.error("--jobs must be between 1 and 8")
    if args.output.exists():
        parser.error("choose a new output path")
    panel = cases()[:1] if args.smoke else cases()
    tasks=[(item,s,"regular") for item in panel for s in ARMS]
    ctrls=("missing_receipt","stale_evidence","update_first_cached","update_first_fresh","recover_first_fresh")
    special=Case("CONTROL", (("all",(0,1)), ("any",(1,2)), "pass"), (1,1,0))
    for control in ctrls:
        for s in ("p1","binary"):
            tasks.append((special,s,control))
    def execute(args):
        return trial(*args)
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        rows=list(pool.map(execute,tasks))
    args.output.write_text(json.dumps({"rows":rows},indent=2,sort_keys=True)+"\n")
    print(f"{len(rows)} real transaction runs completed")


if __name__ == "__main__":
    main()

