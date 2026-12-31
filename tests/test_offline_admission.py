import unittest
from collections import Counter

from recovery.offline_admission import codebooks, decide, observations, replay, tables


class OfflineAdmissionTests(unittest.TestCase):
    def test_one_new_column_distinguishes_the_rows(self):
        rows = ("111", "110", "111", "111")
        codes = codebooks(rows, 2)
        for method, labels in codes.items():
            decisions = [decide(rows, labels, message, 2) for message in labels]
            if method in {"current", "fit", "fit_byte"}:
                self.assertEqual(decisions, ["hold"] * 4)
            else:
                self.assertEqual(decisions, ["allow", "deny", "allow", "allow"])
        for message, column in ((0, 3), (0, -1), (2, 0)):
            with self.assertRaises(ValueError):
                decide(rows, codes["future"], message, column)

    def test_table_coverage_and_cost(self):
        panel = list(tables())
        self.assertEqual(len(set((rows, k) for rows, k, _ in panel)), 36)
        self.assertEqual(sum(n for _, _, n in panel), 254)
        self.assertEqual(sum(n * len(r) * len(r[0]) for r, _, n in panel), 2015)
        self.assertEqual(sum(n * len(r) * (len(r[0]) - k) for r, k, n in panel), 456)
        expected = {
            "current": (1934, 47, 34, 280, 280),
            "fit": (1934, 47, 34, 280, 280),
            "fit_byte": (1936, 48, 31, 296, 280),
            "future": (1953, 62, 0, 398, 382),
            "omit_index": (1953, 62, 0, 682, 382),
            "index": (1953, 62, 0, 3518, 2015),
        }
        fields = ("allow", "deny", "hold", "bits", "separate")
        actual = {name: tuple(s[k] for k in fields) for name, s in replay().items()}
        self.assertEqual(actual, expected)

    def test_distinct_variable_columns_also_suffice(self):
        budget = 0
        for rows, _, n in tables():
            columns = list(zip(*rows))
            variable = list(dict.fromkeys(c for c in columns if len(set(c)) > 1))
            for x, row in enumerate(rows):
                message = [c[x] for c in variable]
                recovered = "".join(message[variable.index(c)] if c in variable else c[0]
                                    for c in columns)
                self.assertEqual(recovered, row)
                budget += n * len(columns) * len(message)
        self.assertEqual(budget, 398)

    def test_recorded_transfer_counts(self):
        totals = Counter()
        for row in observations():
            n = int(row["count"])
            self.assertGreater(n, 0)
            first, offline, final = (int(row[k]) for k in
                                     ("first_loads", "offline_loads", "final_loads"))
            self.assertTrue(all(v in (0, 2) for v in (first, offline, final)))
            self.assertTrue(first <= offline <= final)
            self.assertEqual(final, 2 * int(row["delivery_events"]))
            self.assertEqual(row["final_stage"], "DONE" if final else "BLOCKED")
            if not final:
                totals[row["final_basis"]] += n
            totals[row["final_stage"]] += n
            totals["offline"] += n * (offline == 2)
            totals["visible_first"] += n * (first == 2)
            totals["receipts"] += n * (row["first_reply"] == "receipt")
        self.assertEqual(totals, dict(DONE=32, BLOCKED=24, DENIED=18, UNKNOWN=6,
                                      offline=24, visible_first=23, receipts=22))
