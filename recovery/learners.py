"""Native P1 and three comparisons. Each learner receives only a query interface."""
from collections import Counter
from contextlib import closing

from components.p1.controller import Controller
from components.p1.model import ALLOW, DENY, Rule
from components.p1.store import Store
from components.p1.transport import checkpoint_for
from .domain import DOMAIN, OLD, FIELDS, classical_family, native_profile, point


class Approval:
    def __init__(self, strategy, owner, workflow, folder, stack):
        self.strategy = strategy
        self.owner = owner
        self.flow = workflow
        self.profile = native_profile(owner)
        self.context = {"tenant": "demo", "workflow": self.profile.name, "version": "v1",
                        "effect_profile": "pure-decision-v1"}
        self.controller = None
        if strategy == "p1":
            store = stack.enter_context(closing(Store(folder / (owner + ".sqlite"))))
            self.controller = Controller(self.profile, workflow, store)
        self.table = None
        self.affected = None
        self.cp = None
        self.stage_calls = {}

    def counts(self):
        return Counter(self.flow.calls)

    def record_cost(self, phase, start):
        self.stage_calls[phase] = dict(self.counts() - start)

    def initialize(self):
        before = self.counts()
        if self.controller:
            self.controller.initialize()
            initial = self.controller.store.get("E1")
            first, checkpoints = initial["reference"], initial["checkpoints"]
        else:
            frame, checkpoints = self.flow.prepare("E1", self.profile.mapping(point(OLD)), self.context)
            first = self.flow.evaluate(frame)
        self.cp = checkpoint_for(checkpoints, "E1", self.context, set(FIELDS))
        if self.cp is None or first != ALLOW:
            raise AssertionError("Expected an authorized initial checkpoint")
        self.record_cost("initial", before)

    def query(self, bits):
        return self.flow.resume(self.cp, self.profile.mapping(point(bits)))[1]

    def diagnose(self, bits, token):
        before = self.counts()
        if self.controller:
            run = self.controller.deliver(token, point(bits))
            if run["route"] != "reuse" or run["value"] != ALLOW:
                raise AssertionError("Expected original E1 to be reused")
            self.affected = not self.controller.audit(token, mode="identify")
            current = self.controller.store.current("candidate")
            if self.affected and current["status"] == "repaired":
                rules = [Rule.load(r) for r in current["rules"]]
                if len(rules) != 1:
                    raise AssertionError("The native identification was ambiguous")
                self.table = tuple(rules[0].predict(point(b)) for b in DOMAIN)
        else:
            actual = self.query(bits)
            self.affected = actual != ALLOW
            if self.affected and self.strategy == "binary":
                self.table = self.binary_search(bits, actual)
            elif self.affected and self.strategy == "enumerate":
                known = {OLD: ALLOW, bits: actual}
                self.table = tuple(known[b] if b in known else self.query(b) for b in DOMAIN)
        self.record_cost("incident_and_diagnosis", before)
        return DENY if self.affected else ALLOW

    def binary_search(self, bits, observed):
        known = {DOMAIN.index(OLD): ALLOW, DOMAIN.index(bits): observed}
        possible = [t for t in classical_family() if all(t[i] == x for i, x in known.items())]
        while len(possible) > 1:
            unseen = [i for i in range(len(DOMAIN)) if i not in known]
            def score(i):
                yes = sum(t[i] == ALLOW for t in possible)
                return -min(yes, len(possible) - yes), i
            split = min(unseen, key=score)
            answer = self.query(DOMAIN[split])
            known[split] = answer
            possible = [t for t in possible if t[split] == answer]
        if not possible:
            return None
        candidate = possible[0]
        # Same independent fresh eight-state validation and order as native identify.
        for i, bits in enumerate(DOMAIN):
            if self.query(bits) != candidate[i]:
                return None
        return candidate

    def decision(self, bits, token):
        if self.table is None:
            return self.query(bits), "live"
        if not self.controller:
            return self.table[DOMAIN.index(bits)], "learned"
        execution = self.controller.deliver(token, point(bits))
        if execution["route"] != "reuse" or execution["value"] != self.table[DOMAIN.index(bits)]:
            raise AssertionError("Native learned routing failed")
        return execution["value"], "learned"
