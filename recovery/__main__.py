"""Run the two-transfer demonstration or reproduce the published results."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from . import two_transfers
from .summarize import collect

ROOT = Path(__file__).resolve().parents[1]


def demo():
    record = two_transfers.run("p1")
    print("After the restart, both transfers are waiting for approval.")
    statuses = {"DONE": "settled", "OUTBOX": "waiting"}
    for event, key in (("Cooling returns", "stages_with_chilling_only"),
                       ("Scanning returns", "final_stages")):
        stages = record[key]
        print(f"{event:<18} LEFT {statuses[stages['LEFT']]:<8} RIGHT {statuses[stages['RIGHT']]}")
    deliveries = record["total_delivery_events"]
    cargo = len(record["final_cargo"])
    receipts = len(record["original_receipts"])
    print(f"Receiver: {deliveries} deliveries, {cargo} distinct loads, {receipts} original receipts.")


def verify():
    reference = ROOT / "evidence" / "recovery"
    command = [sys.executable, "-B", "-m"]
    subprocess.run([*command, "unittest", "discover", "-s", "tests", "-v"], cwd=ROOT, check=True)
    workloads = (("run_experiment", "panel"), ("repeated_checks", "repeated"), ("two_transfers", "two"))
    with TemporaryDirectory(prefix="p1-p3-verify-") as tmp:
        replay = Path(tmp)
        for module, name in workloads:
            filename = name + ".json"
            output = replay / filename
            subprocess.run([*command, "recovery."+module, "--output", str(output)], cwd=ROOT, check=True)
            if output.read_bytes() != (reference / filename).read_bytes():
                raise ValueError(f"Recorded and reproduced observations differ in {filename}")
        if collect(replay) != json.loads((reference / "summary.json").read_text()):
            raise ValueError("Reproduced summary differs from the recorded result")
    print("All three recovery records and their summary match the published data.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("demo", "verify"), nargs="?", default="demo")
    choice = parser.parse_args().command
    if choice == "verify":
        verify()
    else:
        demo()


if __name__ == "__main__":
    main()
