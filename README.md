# P1 + P3

A receiving model has recorded a delivery, but the coordinator missed its acknowledgment. While the transaction is still open, the receiving group changes. P1 tests which group capabilities each earlier approval requires. P3 uses the original receipt to settle the corresponding transfer without delivering the load twice.

This experiment uses the [bundled P1 demonstrator and P3 R009](docs/recovery.md). The measurements refer to those component revisions.

## Run the two-transfer example

From the repository root, use Python 3.12 or 3.13. The local services use the standard library.

```sh
python3 -B -m recovery
```

Two transfers are waiting. Restoring cooling releases the first. The second waits for scanning. Applying either decision to the other transfer is rejected. The receiver ends with its two original receipts and four distinct loads. [Recorded run](evidence/recovery/two.json)

![Two pending transfers after a restart. Cooling lets LEFT settle while RIGHT waits. Scanning then lets RIGHT settle. The receiver keeps two original delivery receipts.](figures/two-transfers.png)

## What did the comparison show?

All four methods used P3 for recovery. Each made 35 correct hold-or-settle decisions in 14 scenarios. The diagnostic methods also tried to identify which changes caused an approval to lapse.

| Method | Changed approvals fully explained | Decision-service calls |
| --- | ---: | ---: |
| P1 checkpoint diagnosis | 24 / 26 | 454 |
| Generalized binary search | 24 / 26 | 405 |
| Enumerate all eight states | 26 / 26 | 261 |
| Query each service directly | Not attempted | 147 |

Counts include initialization, diagnosis and follow-up. A separate test exposed a limit. If a service silently revokes approval after the last check, a cached result can still allow settlement. A final live check synchronized with the policy update caught that change in the local test. [Measurements, comparison and limits](docs/recovery.md)

Run `python3 -B -m recovery verify` to reproduce the data. [Earlier transfer experiments](docs/experiments.md) · [Related work](docs/related-work.md)

## Provenance

Piotr Wyszyński developed the component methods described in Polish patent applications P.457011 (P1) and P.457188 (P3). [P1 Reuse Controller](https://github.com/kljnepk/p1-reuse-controller) · [P3 Group Transfer](https://github.com/kljnepk/p3-group-transfer) · [Citation](CITATION.cff)

## License

**This checkout.** The covered software is free for noncommercial use under the [software license](LICENSE). Commercial use requires a separate paid agreement negotiated and signed with Piotr Wyszyński in advance. The software license grants no patent rights.

**Archived experiments.** [v0.1.1](https://github.com/kljnepk/p1-p3/blob/v0.1.1/LICENSE) and [v0.1.0](https://github.com/kljnepk/p1-p3/blob/v0.1.0/LICENSE) retain PolyForm Noncommercial 1.0.0, including its patent license provision.

## Contact

For licensing or collaboration, email [kolejnaepoka@proton.me](mailto:kolejnaepoka@proton.me) with a non-confidential example. Use [issues](https://github.com/kljnepk/p1-p3/issues/new) for public technical questions.
