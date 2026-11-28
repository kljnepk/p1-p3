"""Exploratory workload: compare repeated checks of one unsettled transfer."""
import argparse
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from components.p1.transport import Workflow, local_workflow
from .domain import ALLOW, DOMAIN, INCIDENT, OLD, OWNERS, Service, cases, hidden_mask, point
from .learners import Approval
from .run_experiment import ARMS, need
from .system import Gate, arm, change_group, digest, ledger, open_cluster


class MemoApproval(Approval):
    """Cache a previously observed exact feature vector within a stationary policy."""
    def initialize(self):
        super().initialize()
        self.observed = {OLD: ALLOW}

    def diagnose(self, bits, token):
        answer = super().diagnose(bits, token)
        self.observed[bits] = answer
        return answer

    def decision(self, bits, token):
        if bits in self.observed:
            return self.observed[bits], "seen"
        answer = self.query(bits)
        self.observed[bits] = answer
        return answer, "live"


def counts_of(owners):
    total = Counter()
    for learner in owners.values():
        total.update(learner.counts())
    return total


def run(strategy):
    case = cases()[0]
    with TemporaryDirectory(prefix="repeated-approvals-") as td, ExitStack() as stack:
        folder = Path(td)
        cluster, config = open_cluster(folder, stack)
        original = cluster.plan(2)
        owners, reference_flows = {}, {}
        for name, spec in zip(OWNERS, case.specs):
            flow = stack.enter_context(local_workflow(Service(hidden_mask(spec))))
            # Separate client and meter for full-path reference observations of the SAME HTTP server.
            reference_flows[name] = Workflow(flow.ports)
            cls = MemoApproval if strategy == "memo" else Approval
            learner = cls(strategy, name, flow, folder, stack)
            learner.initialize()
            owners[name] = learner
        receipt = arm(cluster, original, owners, folder)
        before = ledger(folder)
        gate = Gate(folder, cluster, owners)
        need(gate.audit_group_change() is None, "Unexpected pre-incident audit")
        change_group(cluster, config, INCIDENT, True)
        incident, incident_answers = gate.audit_group_change()
        need(gate.resolve(gate.propose(incident, "incident", incident_answers))["decision"] == "HOLD",
             "The original transfer should have been held")
        startup = counts_of(owners)
        observations = []
        for idx, bits in enumerate(DOMAIN * 3):
            current = change_group(cluster, config, bits, bool(idx % 2))
            proposal = gate.propose(current, idx)
            offered = tuple(current["features"])
            reference = {}
            for name, workflow in reference_flows.items():
                owner = owners[name]
                full, _ = workflow.prepare(f"fresh-{idx}-{name}", owner.profile.mapping(point(offered)), owner.context)
                reference[name] = workflow.evaluate(full)
            answers = {name:value[0] for name,value in proposal["answers"].items()}
            need(answers == reference and ledger(folder) == before, "Wrong eligibility or changed pending transfer")
            observations.append({"group": current, "answers": answers, "full_path_reference": reference,
                                 "origin_calls_so_far": counts_of(owners)["origin"]})
        before_commit = counts_of(owners)
        need(gate.resolve(proposal, fresh=True)["decision"] == "DONE", "Final current approval required")
        end = ledger(folder)
        retry = cluster.call("coordinator", "recover", {"txn_id":gate.ticket["txn_id"]})
        need(retry["status"] == "DONE" and ledger(folder) == end and end["receiver_receipt"] == receipt
             and end["receiver_deliveries"] == 1 and end["coordinator"] == [("ORIGINAL","DONE")],
             "Recovery or its retry changed the delivery")
        ref = Counter()
        for workflow in reference_flows.values():
            ref.update(workflow.calls)
        total = counts_of(owners)
        return {"arm":strategy, "case":case.name, "transaction":gate.ticket["txn_id"],
                "initial_and_diagnosis":dict(startup), "group_checks":dict(before_commit-startup),
                "final_read":dict(total-before_commit), "total":dict(total),
                "independent_reference_calls_excluded":dict(ref), "receiver_deliveries":end["receiver_deliveries"],
                "original_receipt_sha256":digest(receipt), "final_receipt_sha256":digest(end["receiver_receipt"]),
                "observations":observations}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a new output path")
    rows = [run(strategy) for strategy in (*ARMS, "memo")]
    args.output.write_text(json.dumps({"rows":rows}, indent=2, sort_keys=True)+"\n")
    print(f"{len(rows)} independent transfers, 24 group checks per transfer")


if __name__ == "__main__":
    main()
