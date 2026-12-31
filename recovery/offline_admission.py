"""Replay decisions from fixed tables and summarize recorded transfers.

Run with python3 -B -m recovery.offline_admission from the repository root.
This analysis uses no network services.
"""
import csv
from collections import Counter
from pathlib import Path

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence" / "offline-admission"
METHODS = ("current", "future", "omit_index", "fit", "fit_byte", "index")


def tables():
    with (EVIDENCE / "tables.csv").open(newline="", encoding="utf-8") as f:
        for record in csv.DictReader(f):
            rows = tuple(record["rows"].split("/"))
            width = len(rows[0])
            initial = int(record["initial_columns"])
            copies = int(record["occurrences"])
            if (not 0 < initial <= width or copies < 1
                    or any(len(row) != width or set(row) - {"0", "1"} for row in rows)):
                raise ValueError(f"Invalid table {record}")
            yield rows, initial, copies


def classes(rows):
    """Rows sharing a label send the same message."""
    distinct = sorted(set(rows))
    return tuple(distinct.index(row) for row in rows)


def codebooks(rows, initial):
    current = classes([row[:initial] for row in rows])
    future = classes(rows)
    index = tuple(range(len(rows)))
    a, b = max(current).bit_length(), max(future).bit_length()
    return {
        "current": current,
        "future": future,
        "omit_index": index if b else (0,) * len(rows),
        "fit": future if b <= a else current,
        "fit_byte": future if (b + 7) // 8 <= (a + 7) // 8 else current,
        "index": index,
    }


def decide(rows, labels, message, column):
    """The receiver knows Y and the message. It does not get the source row."""
    if not 0 <= column < len(rows[0]):
        raise ValueError("Column outside the agreed table")
    values = {row[column] for row, label in zip(rows, labels, strict=True)
              if label == message}
    if not values:
        raise ValueError("Unknown message")
    return {"1": "allow", "0": "deny"}[values.pop()] if len(values) == 1 else "hold"


def replay():
    scores = {name: Counter() for name in METHODS}
    for rows, initial, copies in tables():
        for name, labels in codebooks(rows, initial).items():
            score = scores[name]
            bits = max(labels).bit_length()
            for row, message in zip(rows, labels, strict=True):
                for column, truth in enumerate(row):
                    decision = decide(rows, labels, message, column)
                    if decision != "hold" and (decision == "allow") != (truth == "1"):
                        raise ValueError(f"Incorrect decision by {name}")
                    score[decision] += copies
                    score["bits"] += copies * bits
                    score["separate"] += copies * ((bits + 7) // 8)
    return scores


def observations():
    with (EVIDENCE / "transfers.csv").open(newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)


def main():
    print("Fixed tables       Allow  Deny  Hold   Bits  Packed B  Separate B")
    for name, s in replay().items():
        print(f"{name:<18} {s['allow']:5} {s['deny']:5} {s['hold']:5}"
              f" {s['bits']:6} {(s['bits']+7)//8:9} {s['separate']:11}")
    records = list(observations())
    offline = sum(int(q["count"]) for q in records if int(q["offline_loads"]) == 2)
    done = sum(int(q["count"]) for q in records if q["final_stage"] == "DONE")
    blocked = sum(int(q["count"]) for q in records if q["final_stage"] == "BLOCKED")
    print(f"Recorded transfers only  |  {offline} visible offline  |  "
          f"{done} done in total  |  {blocked} blocked")


if __name__ == "__main__":
    main()
