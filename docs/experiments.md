# Experiments and provenance

## Live three-checkpoint example

Run `python3 -B run_join.py` from the repository root.

The initial receiver generation and two subsequent capacity changes each trigger an evaluation in an independent P1 decision store. The execution ID of each evaluated order is bound to the P3 relation for that generation. The proposed transfer records the three checkpoint fingerprints, the branch revisions and the sequence of relations. Immediately before delivery the program reselects each checkpoint from its store and reads the current P3 plan.

| Condition | Most recent checkpoint | All dependencies current | Units delivered |
| --- | --- | --- | ---: |
| All three approvals current | Valid | Yes | 2 |
| First approval withdrawn | Valid | No | 0 |
| Second approval withdrawn | Valid | No | 0 |

For each withdrawal, a fresh P1 audit observes the changed decision and retires the affected rule. A reference given the three declared dependencies compares their saved and current revisions and statuses. It makes the same admission decisions. The P3 runtime executes accepted transfers. The reference in this example compares admission only. The run is serial and assumes that a policy change has been observed. The [recovery experiment](recovery.md) tests silent policy changes using a final live check with cooperating local writers.

This is a runnable example of the multi-parent condition with the public component versions. Below, R025 refers to the original experiment and its recorded checkpoint and event identities. [Live program](../run_join.py) · [Result](../evidence/join.json)

## Live order example

Run `python3 -B run_demo.py` from the repository root.

`run_demo.py` uses the checkout service and controller from the public P1 implementation with the P3 R009 group-transfer runtime. The included P1 files are byte-identical to the public revision below. The P3 files are byte-identical to the corresponding R009 sources. The order-to-transfer decision and the reference in `reference_delivery.py` are specific to this example. [P1 source revision](https://github.com/kljnepk/p1-reuse-controller/tree/b9a36c8202a0dcbe15980ff1625d87bc127944e7/p1)

After a receiver changes capacity, P3 rejects a saved plan that refers to the old generation. The integration requests a fresh P1 audit under a new execution ID before submitting the replacement. Repeating a completed transaction retrieves the stored receipt. An existing delivery can stand even when the order policy subsequently changes.

The comparison is serial. Its SQLite receipt table binds a request ID to its generation and batch size. Both methods query the same checkout rule, see the same policy and capacity changes, and start with the same stock. The comparison scores observable outcomes. It does not measure speed, operating cost or atomicity across concurrent policy writers.

## R025

Three original P1 checkpoint selections were made in separate research runs. Two P3 generation changes triggered further P1 evaluations. Before the fourth transfer, the historical implementation checked the dependency graph against the current plan. The final group plan allowed two units. The original experiment recorded four completed operations and one unresolved operation.

```mermaid
flowchart TD
    C0["Initial P1 checkpoint"] --> C1["Second P1 checkpoint"]
    E1["First P3 reconfiguration"] --> C1
    C1 --> C2["Third P1 checkpoint"]
    E2["Second P3 reconfiguration"] --> C2
    C0 --> G["Check transfer prerequisites"]
    C1 --> G
    C2 --> G
    E2 --> G
    G --> T["Commit two-unit plan"]
```

The historical run used P1 R068C and P3 R006. `verify_evidence.py` rebuilds the recorded graph fingerprint, checks both event hashes, the three distinct checkpoint references, the event chain and the final plan. Re-executing the historical checkpoint creation and transactions requires the original research environment. [Event and execution records](../evidence/r025.json)

## R039

Ten jobs each consumed 4,096 generated temperature samples. Both methods received the same dependency graph. A planned pause followed preparation and preceded delivery. Replacing calibration D affected T03 and T08. A separate execution of each method produced the following results on the iMac.

| Outcome | P1 + P3 | Version graph + SQLite |
| --- | ---: | ---: |
| Reused jobs | 8 | 8 |
| Recomputed jobs | 2 | 2 |
| Application samples reread | 8,192 | 8,192 |
| Correct deliveries | 10 | 10 |
| Missing or duplicate deliveries | 0 | 0 |

The verifier regenerates each input series, checks its SHA-256, recalculates the temperatures under both calibrations, and compares job versions, payloads, delivery counts and recorded read counts. Each repeated request has a recorded receipt comparison. The files contain selected observations from the historical run. Full transaction re-execution uses the original native runner. Runtime, memory and verification overhead were outside the comparison. [Job-level records](../evidence/r039.json)

The experiments here run under one account. A two-account macOS run is outside the reported results.
