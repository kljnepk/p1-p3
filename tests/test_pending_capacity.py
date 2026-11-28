from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from components.p1.transport import local_workflow
from demo import model
from p3_cluster import Cluster
from recovery.domain import INCIDENT, OLD, OWNERS, Service, hidden_mask
from recovery.learners import Approval
from recovery.system import Gate, arm, change_group, ledger, with_bank


class PendingCapacityTests(unittest.TestCase):
    def test_held_transfer_keeps_its_receipt_until_a_full_plan_returns(self):
        with TemporaryDirectory() as temp, ExitStack() as stack:
            folder = Path(temp)
            source = model("source", 4, channels=[["line"]] * 4)
            config = model("target", 6)
            config["topology"] = with_bank(config, OLD, False)
            for port in config["elements"][:3]:
                port["capacity"] = 1
            cluster = stack.enter_context(Cluster(folder / "p3", source, config))
            # Occupy all three ports through an ordinary delivery.
            self.assertEqual(cluster.transfer("STOCK", cluster.plan(3))["status"], "DONE")
            change_group(cluster, config, OLD, True)
            original = cluster.plan(2)
            owners = {}
            for owner in OWNERS:
                service = Service(hidden_mask("pass"))
                workflow = stack.enter_context(local_workflow(service))
                owners[owner] = Approval("p1", owner, workflow, folder, stack)
                owners[owner].initialize()
            receipt = arm(cluster, original, owners, folder, delivered=True)
            gate = Gate(folder, cluster, owners)
            change_group(cluster, config, INCIDENT, True)
            group, evidence = gate.audit_group_change()
            proposal = gate.propose(group, "incident", evidence)
            pending = ledger(folder)

            # Keep the offered slots in the active bank when the capacity changes.
            cluster.call("target", "lab.replace_topology",
                         {"topology": with_bank(config, INCIDENT, False)}, admin=True)
            for free in (0, 1):
                with self.subTest(free=free):
                    cluster.call("target", "lab.set_free_capacity",
                                 {"profile": "pallet-json-v1", "free": free}, admin=True)
                    observer = Gate(folder, cluster, owners)
                    self.assertIsNone(observer.audit_group_change())
                    self.assertFalse(observer.diagnosis)
                    self.assertEqual(gate.resolve(proposal, fresh=True),
                                     {"decision": "HOLD", "reason": "NO_QUALIFYING_PLAN"})
                    self.assertEqual(gate.recover_calls, 0)
                    self.assertEqual(ledger(folder), pending)

            cluster.call("target", "lab.set_free_capacity",
                         {"profile": "pallet-json-v1", "free": 2}, admin=True)
            group = change_group(cluster, config, OLD, False)
            self.assertIsNotNone(observer.audit_group_change())
            self.assertEqual(gate.resolve(proposal)["decision"], "STALE_GROUP")
            fresh = gate.propose(group, "restored")
            self.assertEqual(gate.resolve(fresh, fresh=True)["decision"], "DONE")
            final = ledger(folder)
            self.assertEqual(final["receiver_receipt"], receipt)
            self.assertEqual(final["receiver_deliveries"], pending["receiver_deliveries"])
            self.assertEqual(final["receiver_ids"], pending["receiver_ids"])
            self.assertEqual(dict(final["coordinator"])["ORIGINAL"], "DONE")
