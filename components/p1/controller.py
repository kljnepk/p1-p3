"""A serial reference controller. Target truth is available only via the workflow."""

import hashlib

from .model import Rule, agreed, split_point, survivors
from .transport import checkpoint_for


class Controller:
    def __init__(self, profile, workflow, store, version="v1"):
        self.profile = profile
        self.flow = workflow
        self.store = store
        self.context = {"tenant": "demo", "workflow": profile.name, "version": version,
                        "effect_profile": "pure-decision-v1"}

    def branch(self, point):
        return "candidate" if self.profile.needs_repair(point) else "neighbor"

    def initialize(self):
        for name, point in (("E1", self.profile.seed), ("N1", self.profile.neighbor)):
            branch = self.branch(point)
            current = self.store.current(branch)
            if current:
                if current["context"]["workflow"] != self.profile.name:
                    raise ValueError("Use a separate evidence database for each workflow")
                continue
            run = self.deliver(name, point)
            self.store.revise(branch, 0, "seed", [], {run["value"]: name}, self.context,
                              self.profile.ranges, "initial observed result")

    def deliver(self, ident, point, context=None):
        request = self.profile.mapping(point)
        context = self.context if context is None else context
        old = self.store.get(ident)
        if old:
            if old["context"] != context or old["frame"]["request"] != request:
                raise ValueError("Execution ID is already bound to another request")
            return old
        frame, checkpoints = self.flow.prepare(ident, request, context)
        branch = self.branch(point)
        current = self.store.current(branch)
        source = None
        if current and current["context"] == context and all(
                lo <= x <= hi for x, (lo, hi) in zip(point[:3], current["ranges"])):
            if current["status"] == "seed":
                source = next(iter(current["answers"].values()))
            elif current["status"] == "repaired":
                label = agreed([Rule.load(r) for r in current["rules"]], point)
                source = current["answers"].get(label)
        if source:
            value = self.store.get(source)["reference"]
        else:
            value = self.flow.evaluate(frame)
        run = {"id": ident, "context": context, "frame": frame, "checkpoints": checkpoints,
               "branch": branch, "revision": current["rev"] if current else 0,
               "route": "reuse" if source else "origin", "source": source, "value": value}
        self.store.save_delivery(run, None if source else value)
        return self.store.get(ident)

    def audit(self, ident, mode="consensus"):
        if mode not in ("consensus", "identify"):
            raise ValueError("Unknown repair policy")
        run = self.store.get(ident)
        if not run or run["route"] != "reuse" or run["context"] != self.context:
            raise ValueError("An auditable delivery in the current context is required")
        # Each delivery has one reference. Retrying an audit must not rewrite its provenance.
        if run["reference"] is not None:
            return run["reference"] == run["value"]
        actual = self.flow.evaluate(run["frame"])
        current = self.store.current(run["branch"])
        mismatch = actual != run["value"]
        relevant = mismatch and current["rev"] == run["revision"]
        if relevant:
            # One commit records the mismatch and blocks reuse before trials begin.
            self.store.revise(run["branch"], current["rev"], "quarantined", [], {},
                              self.context, self.profile.ranges, "audit mismatch",
                              observation=(ident, actual))
        else:
            self.store.observe(ident, actual)
        if relevant and current["status"] == "seed" and run["branch"] == "candidate":
            self.repair(run, actual, mode)
        return not mismatch

    def repair(self, run, actual, mode):
        source = self.store.get(run["source"])
        if (not source or source["context"] != run["context"]
                or source["reference"] != run["value"]):
            return
        first = source["frame"]["request"]
        second = run["frame"]["request"]
        delta = [k for k in self.profile.fields if first[k] != second[k]]
        # Later adaptive and validation probes may change any of the four configured fields.
        eligible = set(self.profile.fields) if mode == "identify" else set(delta)
        cp = checkpoint_for(source["checkpoints"], source["id"], self.context, eligible)
        self.store.log("pair", source=source["id"], incident=run["id"], delta=delta,
                       checkpoint_stage=cp["stage"] if cp else None)
        if cp is None or len(delta) < 2:
            return
        family = list(self.profile.rules)
        seen = set()
        for frame, label in ((first, source["reference"]), (second, actual)):
            point = self.profile.point(frame)
            seen.add(point)
            family = survivors(family, point, label)

        def trial(patch, kind):
            frame, label = self.flow.resume(cp, patch)
            point = self.profile.point(frame["request"])
            seen.add(point)
            self.store.log("probe", phase=kind, source=source["id"], incident=run["id"],
                           stage=cp["stage"], patch=patch, request=frame["request"],
                           payload=frame["payload"], result=label)
            return point, label

        for idx in (3, 1, 0, 2):
            omit = self.profile.fields[idx]
            if omit not in delta:
                continue
            patch = {k: second[k] for k in delta if k != omit}
            family = survivors(family, *trial(patch, "subset"))
        if mode == "identify":
            for _ in range(20):
                if len(family) <= 1:
                    break
                point = split_point(family, self.profile.pool, seen, self.profile.point(second))
                if point is None:
                    break
                family = survivors(family, *trial(self.profile.mapping(point), "adaptive"))
            if len(family) != 1:
                return
            for point in self.profile.validation:
                tested, label = trial(self.profile.mapping(point), "validation")
                if agreed(family, tested) != label:
                    self.store.log("validation_failed", request=self.profile.mapping(tested))
                    return
        if not family:
            return
        answers = {source["reference"]: source["id"], actual: run["id"]}
        self.store.revise(run["branch"], run["revision"] + 1, "repaired", family, answers,
                          self.context, self.profile.ranges, "evidence accepted")

    def refine_from_fallback(self, ident):
        """Use an actual answer in the disagreement band to revise the active children."""
        run = self.store.get(ident)
        if not run:
            return False
        current = self.store.current(run["branch"])
        point = self.profile.point(run["frame"]["request"])
        if (run["route"] != "origin" or run["context"] != self.context or not current
                or current["status"] != "repaired" or run["revision"] != current["rev"]
                or current["context"] != self.context or not self.profile.covers(point)):
            return False
        before = [Rule.load(r) for r in current["rules"]]
        after = survivors(before, point, run["reference"])
        if after == before:
            return False
        self.store.revise(run["branch"], current["rev"], "repaired" if after else "quarantined",
                          after, current["answers"] if after else {}, self.context,
                          self.profile.ranges, "new reference in disagreement band")
        return True

    def handle(self, ident, point, audit_percent=2, mode="consensus"):
        if not 0 <= audit_percent <= 100:
            raise ValueError("audit_percent must lie between 0 and 100")
        run = self.deliver(ident, point)
        sample = int.from_bytes(hashlib.sha256(ident.encode()).digest()[:4], "big") % 100
        if run["route"] == "reuse" and sample < audit_percent:
            return run, self.audit(ident, mode)
        return run, None
