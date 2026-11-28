"""Declared policy family and independent laboratory cases."""
from itertools import combinations, product
from dataclasses import dataclass

from components.p1.model import ALLOW, DENY, Profile, Rule

FIELDS = ("chilled", "weighed", "scanned", "enabled")
DOMAIN = tuple(product((0, 1), repeat=3))
OLD, INCIDENT = (1, 1, 1), (0, 0, 0)
MIXED = DOMAIN[1:-1]
OWNERS = ("A", "B", "C")


def point(bits):
    return (*bits, True)


def label(value):
    return ALLOW if value else DENY


def public_patterns():
    result = []
    for size in (1, 2, 3):
        for selected in combinations(range(3), size):
            for op in (("all",) if size == 1 else ("all", "any")):
                result.append((op, selected))
    return result


PATTERNS = public_patterns()


def native_profile(owner):
    rules = [Rule(True, (0, 0, 0), 0)]
    for op, selected in PATTERNS:
        weights = tuple(int(i in selected) for i in range(3))
        threshold = len(selected) if op == "all" else 1
        rules.append(Rule(True, weights, -threshold))
    domain = tuple(point(b) for b in DOMAIN)
    return Profile("receiver-" + owner, FIELDS, ((0, 1),) * 3, lambda p: p[3],
                   point(OLD), (*OLD, False), point(INCIDENT), tuple(rules), domain, domain)


def classical_family():
    tables = [tuple(ALLOW for _ in DOMAIN)]
    for op, indices in PATTERNS:
        predicate = all if op == "all" else any
        tables.append(tuple(label(predicate(bits[i] for i in indices)) for bits in DOMAIN))
    return tuple(tables)


def minimal_losses(table):
    """Relative to the all-available group, enumerate every inclusion-minimal loss set."""
    result = []
    for size in (1, 2, 3):
        for lost in combinations(range(3), size):
            p = tuple(int(i not in lost) for i in range(3))
            if table[DOMAIN.index(p)] == DENY and not any(set(k) <= set(lost) for k in result):
                result.append(lost)
    return [[FIELDS[i] for i in loss] for loss in result]


# Independent scorer/origin representation: integers encode the eight permitted input states.
# Neither learner receives these masks or the case identifier.
def hidden_mask(spec):
    codes = []
    for bits in DOMAIN:
        if spec == "pass":
            yes = True
        elif spec == "majority":
            yes = sum(bits) >= 2
        elif spec == "mixed":
            yes = bool((bits[0] and bits[1]) or bits[2])
        else:
            op, chosen = spec
            size = sum(bits[k] for k in chosen)
            yes = size == len(chosen) if op == "all" else size != 0
        codes.append(int(yes))
    return sum(x << i for i, x in enumerate(codes))


class Service:
    def __init__(self, mask):
        self._mask = mask
        self.withdrawn = False

    def __call__(self, fields):
        idx = (fields["chilled"] << 2) | (fields["weighed"] << 1) | fields["scanned"]
        return label(fields["enabled"] and not self.withdrawn and self._mask & (1 << idx))


@dataclass(frozen=True)
class Case:
    name: str
    specs: tuple
    partial: tuple


def cases():
    selections = PATTERNS + ["majority", "mixed"]
    out = []
    for i, spec in enumerate(selections):
        # The assignment and the partial restoration are fixed before outcome scoring.
        rules = [spec, PATTERNS[(i+4) % len(PATTERNS)], "pass"]
        shift = i % 3
        prefix = "F" if i < len(PATTERNS) else "X"
        out.append(Case(f"{prefix}{i+1:02d}", tuple(rules[shift:] + rules[:shift]), MIXED[i % len(MIXED)]))
    out.append(Case("N00", ("pass",) * 3, MIXED[0]))
    return out


def expected_table(mask):
    return tuple(label(mask & (1 << i)) for i in range(8))
