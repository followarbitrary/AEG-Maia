"""Alternate two Linux HTTP library test binaries with request.rs appended."""
import argparse
import csv
from pathlib import Path
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("output", type=Path)
parser.add_argument("before", type=Path)
parser.add_argument("after", type=Path)
parser.add_argument("--rounds", type=int, default=12)
args = parser.parse_args()
if args.rounds < 1:
    parser.error("positive rounds required")
builds = [("before", args.before), ("after", args.after)]
with args.output.open("x") as output:
    rows = csv.writer(output, lineterminator="\n")
    rows.writerow(["round", "version", "case", "operations", "elapsed_ns", "ns_op"])
    for i in range(args.rounds):
        for version, binary in builds[::1 if i % 2 == 0 else -1]:
            result = subprocess.check_output(
                [binary.resolve(), "--ignored", "proxy_request_head_benchmark", "--nocapture"],
                timeout=60, text=True)
            remaining = {"hot", "uniform", "direct", "mixed", "interleaved"}
            for line in result.splitlines():
                if line.startswith("head,"):
                    _, case, count, elapsed = line.split(",")
                    remaining.remove(case)
                    if int(count) != 500_000 or int(elapsed) <= 0:
                        raise ValueError(line)
                    rows.writerow([i + 1, version, case, count, elapsed,
                                   round(int(elapsed) / int(count), 3)])
            if remaining:
                raise ValueError(result)
        output.flush()
