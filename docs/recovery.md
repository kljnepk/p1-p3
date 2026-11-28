# Diagnosis and recovery experiment

The receiving model has committed a two-unit delivery when the coordinator loses the acknowledgment. The reference restarts all three P3 processes and replaces three receiver ports with three others. Group size and batch size stay the same. On observing a changed group or generation, the gate audits the three earlier approvals. The services return only allow or deny. They expose no rule or internal explanation.

The controls and success criteria were specified before running the main comparison. [Protocol](../evidence/recovery/protocol.json) · [Raw observations](../evidence/recovery/panel.json) · [Summary](../evidence/recovery/summary.json)

## Which change invalidated an approval?

In case F01, service A requires cooling. Service B accepts either cooling or weighing, so both must disappear before it denies. Service C continues to allow. P1 found both different explanations by varying groups of inputs from the original read-only checkpoint. The held transfer closed against its original receipt once the required capabilities returned.

The three binary features give eight possible states. The 14 scenarios cover all 11 distinct nonconstant positive conjunctions and disjunctions, two rules outside that family and a stable-approvals control. Each method saw 42 earlier approvals and 26 changed decisions. A complete explanation had to reproduce the hidden decisions on all eight states and identify every inclusion-minimal set of lost capabilities sufficient to cause refusal. A scorer with the underlying table checked the answers separately.

## Cost of diagnosis

![Decision-service calls across 14 scenarios, with counts for initial setup, incident and diagnosis, and follow-up. The total is 454 for P1, 405 for binary search, 261 for enumeration and 147 for direct reads.](../figures/policy-calls.png)

| Method | Initial | Incident and diagnosis | Follow-up | Earlier HTTP stages combined |
| --- | ---: | ---: | ---: | ---: |
| P1 | 84 | 346 | 24 | 495 |
| Generalized binary search | 42 | 339 | 24 | 126 |
| Enumerate eight states | 42 | 198 | 21 | 126 |
| Live reads | 42 | 42 | 63 | 126 |

The first three numeric columns count calls to the decision services. The last counts separate requests to three earlier HTTP stages. The experiment measures request counts. It assigns no latency or price to a request.

Both hypothesis-based methods received the same family and the same checkpoint access. Each checked an accepted rule with fresh calls on all eight states. The independent binary search selected queries that split the remaining hypotheses as evenly as possible. Exhaustive enumeration reused the known old and incident answers. Both hypothesis-based methods reverted to live queries when they could not identify a rule. Direct reads established which service denied, without inferring a cause. [Binary search method](https://doi.org/10.1109/TIT.2011.2169298)

## What happens on failure?

| Control | Observed outcome |
| --- | --- |
| Lost acknowledgment after a durable delivery | The original transaction closed with its original receipt. The receiver recorded one delivery. |
| No durable receipt before reconfiguration | P3 aborted the original transaction. All 12 loads remained at the source. |
| Receiver has room for fewer than two units | The transfer stays open with its original receipt. After capacity returns, the gate requires a current group and checks its approvals before settlement. |
| Obsolete group generation with identical capabilities and quantity | The gate rejected the stale evidence. |
| Silent revocation before settlement | P1 and binary search both settled incorrectly from cached approval. A synchronized live check held the transaction. |
| Revocation after settlement | Each method retained the completed transaction and its receipt. |

The gate checks the transaction identifier, original relation, bundle digest, approvals and current group. When a delivery already exists, a hold concerns source-side settlement. The processes run on one machine, and a local lock orders the competing policy update and final check. Independent writers on separate machines and production workloads remain untested.

## Two additional workloads

- **Two in-flight transfers.** Under cooling alone, LEFT settles and RIGHT remains pending. RIGHT settles when scanning returns. Swapping the two proposed decisions is rejected in both directions. Native P1 and binary search each finish with two recorded deliveries, four distinct loads and the two original receipts. [Observations](../evidence/recovery/two.json)
- **Repeated evaluations.** With stable rules, the same open transfer is assessed for 24 successive group generations. Total decision calls, including the last three live checks, were 58 for P1, 57 for binary search, 45 for enumeration, 81 for direct queries and 27 for an exact-input cache. The cache stores prior answers without inferring a rule. These are 24 checks of one transfer. [Observations](../evidence/recovery/repeated.json)

## Reproduction

```sh
python3 -B -m recovery verify
```

This runs the regression tests and re-executes the main panel (56 regular transfers and 10 control runs), the repeated evaluations (five methods) and the two-transfer experiment (two methods). It compares each of the three resulting JSON files byte for byte and recomputes the summary. To save an individual run, use a new output path, for example `python3 -B -m recovery.two_transfers --output two-transfers.json`.

The P1 controller is bundled from the public revision used in the experiment. P3 uses the R009 reference implementation. [P1 source revision](https://github.com/kljnepk/p1-reuse-controller/tree/b9a36c8202a0dcbe15980ff1625d87bc127944e7/p1) · [Bundled P3 source](../components/p3/p3_cluster.py)

The optional plotting script reads the recorded data. With Matplotlib installed, run `python3 figures/render.py` to regenerate both figures.
