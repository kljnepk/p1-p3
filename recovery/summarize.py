"""Validate the published evidence files and recompute the result tables."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


def require(value, reason):
    if not value:
        raise ValueError(reason)


def collect(directory):
    def records(name):
        return json.loads((directory/(name+".json")).read_text())["rows"]
    rows = records("panel")
    arms = ("p1", "binary", "enumerate", "live")
    regular = [r for r in rows if r["control"] == "regular"]
    require(len(rows) == 66 and len(regular) == 56, "Frozen panel size")
    case_names = {f"F{i:02}" for i in range(1,12)} | {"X12","X13","N00"}
    metrics = {}
    for arm in arms:
        sample = [r for r in regular if r["arm"] == arm]
        require(len(sample) == len(case_names) and {r["case"] for r in sample} == case_names, "Cases")
        n = Counter()
        phases = {s:Counter() for s in ("initial","incident_and_diagnosis","followup","total")}
        for r in sample:
            require(r["transaction"] == "ORIGINAL" and r["decision"] == "DONE"
                    and r["controls"]["terminal_replay_identical"] and r["receiver_deliveries"] == 1
                    and len(set(r["receiver_cargo"])) == 2 and r["final_receipt_sha256"] == r["original_receipt_sha256"],
                    "Regular transfer / receipt")
            for obs in r["observations"]:
                n["decisions"] += 1
                n["holds"] += obs["decision"] == "HOLD"
            n["delivered_once"] += 1
            for d in r["diagnoses"].values():
                n["affected_approvals"] += d["affected"]
                if d["table"] is not None:
                    require(d["affected"] and sorted(d["minimal_losses"]) == sorted(d["oracle_minimal_losses"]),
                            "Reported diagnosis")
                    n["identified"] += 1
            for costs in r["costs"].values():
                for phase in phases:
                    phases[phase].update(costs[phase])
        require(n["decisions"] == 35 and n["holds"] == 21 and n["affected_approvals"] == 26, "Panel decision counts")
        require(sum((phases[k] for k in ("initial","incident_and_diagnosis","followup")),Counter()) == phases["total"],
                "Cost attribution")
        metrics[arm] = {"decisions":n["decisions"],"holds":n["holds"],"delivered_once":n["delivered_once"],
                        "affected_approvals":n["affected_approvals"],"identified":n["identified"],
                        "origin_by_phase":{k:v["origin"] for k,v in phases.items()},
                        "upstream_http_total":sum(v for k,v in phases["total"].items() if k != "origin")}
    by_case = {}
    for r in regular:
        actual = [(d["group"],d["decision"]) for d in r["observations"]]
        require(actual == by_case.setdefault(r["case"],actual), "Arms observed different groups or decisions")
    controls = {}
    for r in rows:
        control = r["control"]
        if control == "regular":
            continue
        observations = controls.setdefault(control,{})
        observations[r["arm"]] = {"decision":r["decision"],"deliveries":r["receiver_deliveries"],**r["controls"]}
    expected_controls = {"missing_receipt":("ABORTED_RECOVERED",0),"stale_evidence":("DONE",1),
                         "update_first_cached":("DONE",1),"update_first_fresh":("HOLD",1),"recover_first_fresh":("DONE",1)}
    require(set(controls) == set(expected_controls), "Control coverage")
    for name, answers in controls.items():
        require(set(answers) == {"p1","binary"} and answers["p1"] == answers["binary"], "Paired controls")
        a = answers["p1"]
        require((a["decision"],a["deliveries"]) == expected_controls[name], "Control outcome")
    require(controls["stale_evidence"]["p1"]["stale_decision"] == "STALE_GROUP", "Stale group")
    require(controls["update_first_cached"]["p1"]["truth_at_recovery"] is False, "Unannounced change")

    repeated = {}
    for r in records("repeated"):
        obs = r["observations"]
        require(len(obs) == 24 and len({o["group"]["generation"] for o in obs}) == 24
                and len({tuple(o["group"]["features"]) for o in obs}) == 8
                and all(o["answers"] == o["full_path_reference"] for o in obs)
                and r["independent_reference_calls_excluded"]["origin"] == 72 and r["final_read"]["origin"] == 3
                and r["receiver_deliveries"] == 1 and r["original_receipt_sha256"] == r["final_receipt_sha256"],
                "Repeated eligibility workload")
        repeated[r["arm"]] = {k:r[k].get("origin",0) for k in ("initial_and_diagnosis","group_checks","final_read","total")}
    require(set(repeated) == set(arms) | {"memo"}, "Repeated workload methods")

    two = records("two")
    require({r["arm"] for r in two} == {"p1","binary"}, "Two-transfer methods")
    for r in two:
        require(r["affected"] == {"LEFT":["A"],"RIGHT":["B"]}
                and r["stages_with_chilling_only"] == {"LEFT":"DONE","RIGHT":"OUTBOX"}
                and r["crossed_proposals"] == ["STALE_EVIDENCE"]*2 and all(v=="DONE" for v in r["final_stages"].values())
                and len(set(r["final_cargo"])) == 4 and r["original_receipts"] == r["final_receipts"]
                and r["total_delivery_events"] == 2, "Cross-transfer isolation")
    sums = {name:hashlib.sha256((directory/(name+".json")).read_bytes()).hexdigest()
            for name in ("panel","repeated","two")}
    return {"main":metrics,"controls":controls,"repeated":repeated,"two_transfers":two,"raw_sha256":sums}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data",type=Path,default=Path(__file__).resolve().parents[1]/"evidence"/"recovery")
    args = parser.parse_args()
    print(json.dumps(collect(args.data),sort_keys=True,indent=2))
