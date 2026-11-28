"""Public input contracts and finite candidate rules. No target answers live here."""

from dataclasses import dataclass
from itertools import product
from typing import Callable, Optional, Tuple

Point = Tuple[int, int, int, bool]
ALLOW, DENY = "ALLOW", "DENY"


@dataclass(frozen=True)
class Rule:
    gate: Optional[bool]
    weights: tuple
    offset: int

    def predict(self, point: Point):
        if self.gate is not None and point[3] != self.gate:
            return DENY
        score = sum(w * x for w, x in zip(self.weights, point[:3]))
        return ALLOW if score + self.offset >= 0 else DENY

    def record(self):
        return [self.gate, list(self.weights), self.offset]

    @classmethod
    def load(cls, row):
        return cls(row[0], tuple(row[1]), row[2])


def agreed(rules, point):
    labels = {rule.predict(point) for rule in rules}
    return labels.pop() if len(labels) == 1 else None


def survivors(rules, point, label):
    return [rule for rule in rules if rule.predict(point) == label]


@dataclass(frozen=True)
class Profile:
    name: str
    fields: tuple
    ranges: tuple
    needs_repair: Callable[[Point], bool]
    seed: Point
    neighbor: Point
    incident: Point
    rules: tuple
    pool: tuple
    validation: tuple

    def mapping(self, point):
        if len(point) != 4 or not all(type(x) is int for x in point[:3]) or type(point[3]) is not bool:
            raise ValueError("Expected three integers and one boolean")
        return dict(zip(self.fields, point))

    def point(self, mapping):
        return tuple(mapping[field] for field in self.fields)

    def covers(self, point):
        return all(lo <= value <= hi for value, (lo, hi) in zip(point[:3], self.ranges))


def checkout():
    rules = tuple(Rule(gate, (a, b, -1), delta)
                  for gate, a, b, delta in product((None, True, False), range(3), range(3), range(-3, 4))
                  if a or b)
    pool = product((0, 10, 20, 25, 30, 35, 40, 45, 50, 55, 59, 60, 65, 70),
                   (0, 5, 10, 15, 20, 25, 30, 35, 40, 50),
                   (40, 50, 55, 60, 65, 70, 75, 80), (False, True))
    validation = ((35,25,59,True), (35,25,61,True), (20,40,59,True), (20,40,60,True),
                  (20,40,61,True), (10,50,59,False), (10,50,60,False), (10,50,61,False),
                  (45,5,49,True), (45,5,50,True), (45,5,51,True), (30,0,70,False))
    return Profile("checkout", ("balance", "credit", "amount", "vip"),
                   ((0, 200), (0, 100), (0, 200)), lambda p: p[0] < p[2],
                   (25,0,70,False), (70,0,60,False), (40,25,60,True),
                   rules, tuple(p for p in pool if p[0] < p[2]), validation)


def sql():
    # Candidate coefficients are supplied equally to the controller and the baseline.
    rules = tuple(Rule(True, (-1, -k, 1), 0) for k in range(4))
    return Profile("sql", ("left", "right", "budget", "enabled"),
                   ((1, 3), (1, 3), (3, 7)), lambda p: p[3],
                   (1,1,7,True), (1,1,7,False), (3,3,3,True), rules,
                   tuple(product((1,2,3), (1,2,3), (3,5,7), (True,))),
                   ((1,2,3,True), (2,1,3,True), (2,2,5,True), (3,1,5,True)))


def split_point(rules, candidates, seen, incident):
    """Prefer a balanced split, then proximity to the incident and lexical order."""
    best_rank = None
    best = None
    for point in candidates:
        if point in seen:
            continue
        yes = sum(rule.predict(point) == ALLOW for rule in rules)
        split = min(yes, len(rules) - yes)
        if not split:
            continue
        rank = (-split, sum(x != y for x, y in zip(point, incident)),
                sum(abs(x - y) for x, y in zip(point[:3], incident[:3])), point)
        if best_rank is None or rank < best_rank:
            best_rank, best = rank, point
    return best
