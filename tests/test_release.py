import unittest

import run_demo
import run_join
from verify_evidence import read, verify_graph, verify_workload


class ReleaseTests(unittest.TestCase):
    def test_live_multi_parent_join(self):
        self.assertEqual(run_join.run(), read("join.json"))

    def test_missing_parents(self):
        self.assertFalse(run_join.join_valid([], {}, {}))

    def test_policy_and_capacity_change(self):
        self.assertEqual(run_demo.run(), read("live.json"))

    def test_original_graph(self):
        self.assertEqual(verify_graph(read("r025.json"))["selected_checkpoints"], 3)

    def test_changed_event(self):
        case = read("r025.json")
        case["events"][1]["expected_q"] += 1
        with self.assertRaises(ValueError):
            verify_graph(case)

    def test_original_workload(self):
        scores = verify_workload(read("r039.json"))
        self.assertEqual(scores["paired"], scores["classical"])
        self.assertEqual(scores["paired"]["samples_read_after_pause"], 8192)

    def test_wrong_value_or_duplicate(self):
        for duplicate in [False, True]:
            with self.subTest(duplicate=duplicate):
                case = read("r039.json")
                deliveries = case["jobs"]["T03"]["paired"]["deliveries"]
                if duplicate:
                    deliveries.append(deliveries[0])
                else:
                    deliveries[0]["body"]["payload"]["value"] += 1
                with self.assertRaises(ValueError):
                    verify_workload(case)
