# What must the receiver know before the source goes offline?

The [recovery example](recovery.md) starts after a delivery. Here the receiver is deciding whether it can make the first delivery. Both sides know a table of possible choices. The source sends one message about its row X. The receiver learns its column Y later, while the source is offline.

## One bit changes the answer

Imagine two orders that share equipment. The source may withdraw one of three resources from the first order. The receiver may withdraw one of two ports from the second. Zero means no withdrawal. Each cell says whether both orders can still be guaranteed in this simulation.

| Source X | Y = 0 | Y = 1 | Y = 2, available later |
| --- | --- | --- | --- |
| 0 | yes | yes | yes |
| 1 | yes | yes | no |
| 2 | yes | yes | yes |
| 3 | yes | yes | yes |

All four rows agree on the first two columns. If the source groups rows using only those columns, the receiver must hold the operation when Y = 2. A single bit telling the receiver whether X = 1 suffices for all three columns. This example assumes that the choices remain valid and that the full set of possible columns was known in advance.

## Replay the decision tables

From the repository root, run

```sh
python3 -B -m recovery.offline_admission
```

[The input file](../evidence/offline-admission/tables.csv) groups 254 synthetic layouts by their decision tables. Each of the 36 different tables appears once, weighted by its occurrence count. Slashes separate rows. A 1 means yes and a 0 means no. The first `initial_columns` entries of each row were available initially. The replay scores every row and column once per occurrence, including 456 choices in later columns. These are related cases from one simulation family.

In the row-class methods, the source assigns the same message to rows with identical answers on the chosen columns. The full index instead sends the row number. The receiver knows the table and the message. It allows or denies when all rows consistent with the message agree on the selected column. Otherwise it holds. A hold prevents a delivery while leaving the decision unresolved.

| Message | Allow | Deny | Hold | Bits | Packed bytes | Separate bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Initial row class (`current`) | 1,934 | 47 | 34 | 280 | 35 | 280 |
| Full row class (`future`) | 1,953 | 62 | 0 | 398 | 50 | 382 |
| Skip the index for identical rows (`omit_index`) | 1,953 | 62 | 0 | 682 | 86 | 382 |
| Expand within the same bit width (`fit`) | 1,934 | 47 | 34 | 280 | 35 | 280 |
| Expand within the same byte width (`fit_byte`) | 1,936 | 48 | 31 | 296 | 37 | 280 |
| Full row index (`index`) | 1,953 | 62 | 0 | 3,518 | 440 | 2,015 |

In 210 of the 254 layouts all rows were identical even with the later columns. In 13 layouts, a later column separated rows that had initially agreed. The full row class resolved all 34 holds, allowing 19 cases and identifying 15 conflicts. All six methods prevented all 62 conflicts. The full index and the index with omissions reached the same decisions as the full row class. A further control in [the tests](../tests/test_offline_admission.py) also matched its 398 bits by sending one answer for each distinct nonconstant column.

The bit count uses a fixed width per choice for each table. Packing rounds once for the whole stream. Separate fields round each choice to a byte. Both counts exclude the shared catalog, validation, headers and transport. The column control is a follow-up calculation. All comparisons use project implementations. The table measures the information retained about X. It gives no estimate of the speed of P1 or of an entire transfer.

The fixed-width argument is standard. Distinct rows require different messages because they disagree on at least one column. See [Klauck, Fact 2.7](https://arxiv.org/pdf/cs/0111062#page=5). For related grouping of inputs by the remaining decision rule, see [EP2631841A2](https://patents.google.com/patent/EP2631841A2/en).

## What happened on three hosts?

[The second file](../evidence/offline-admission/transfers.csv) summarizes the transfer phase of the same three-host experiment. A coordinator, a source and a receiver ran on three computers. The coordinator closed its session to the source before providing the receiver's choices. The receiver's local record determined whether permission was still valid. Each operation concerned two simulated loads.

The run used the P1 controller to recover the source choice and a separate encoder to produce messages. P1 and a simple control each made 3,800 reads with the same requirement to identify X and reuse an observed approval. The run used the bundled P3 components with an experimental transport and an additional check at the receiver. The eight P1 and P3 component files used in that run match the [reference revision](https://github.com/kljnepk/p1-p3/tree/9b76485b3100707350546e09cc9e87177da81e1d/components).

The 56 operations were selected deliberately. They cover the 34 ambiguous cases with the full row class, ten checks on a pair of rows with the other methods, and twelve controls for changes, invalid requests and interruptions. Each CSV row reports counts per operation. The last field gives its multiplicity. In the first-reply field, `held` means the first attempt was refused for any reason. In the decision table above, `Hold` means the message left the decision unresolved.

| Observation | Operations |
| --- | ---: |
| First attempt returned a receipt | 22 |
| Both loads visible after the first attempt | 23 |
| Both loads visible after retries while disconnected | 24 |
| Completed in total after reconnection | 32 |
| Still blocked at the end | 24 |

The two interruptions occurred immediately before and after the receiver committed. Before commit, neither load was visible until retry. After commit, both were visible despite the missing reply. Retrying left one delivery event in each case. In the later revocation control, a completed delivery kept its receipt even though its basis had since become stale.

The 24 blocked operations included 18 denials and six unresolved cases. Their 48 loads remained in the source outbox at the final observation. This run did not test how to release those reservations. The run tested revocations recorded at the receiver. A receiver cannot detect a source-side revocation that leaves all its local observations unchanged.

The command recomputes the table results and summarizes the recorded transfer counts. The [tests](../tests/test_offline_admission.py) check the example, costs and consistency of those counts. The original layout generator, network runner and per-load records are outside this replay. The recorded outcomes describe selected cases and cannot establish a production failure rate.

## Reusing this experiment

Piotr Wyszyński offers the original text of this note and the two CSV files in [the evidence directory](../evidence/offline-admission/) under the same [noncommercial terms](../LICENSE) as the software, to the extent he controls the rights. For these materials, references to the covered software include this text and both files. You may copy and adapt them for noncommercial replication. Keep the [license](../LICENSE) and [notice](../NOTICE) with distributed copies and identify any changes and who made them. No patent rights are granted. For commercial use requiring permission, [contact the author](../README.md#contact) to arrange a separate paid agreement in advance.

When citing the experiment, include the [software citation](../CITATION.cff) and the version or commit you used.
