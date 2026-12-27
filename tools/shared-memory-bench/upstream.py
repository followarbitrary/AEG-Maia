"""Run the Linux upstream_contention_benchmark in balanced build order."""
import argparse
import csv
from pathlib import Path
import subprocess

arg = argparse.ArgumentParser(description=__doc__)
arg.add_argument("output", type=Path)
arg.add_argument("before", type=Path, help="original release HTTP library test binary")
arg.add_argument("after", type=Path, help="optimized release HTTP library test binary")
arg.add_argument("--reference", type=Path, help="pre-optimization release HTTP library test binary")
arg.add_argument("--rounds", type=int, default=12)
args = arg.parse_args()
if args.rounds < 1:
    arg.error("positive rounds required")
builds = [("before", args.before), ("after", args.after)]
if args.reference:
    builds.insert(1, ("reference", args.reference))

with args.output.open("x") as f:
    rows = csv.writer(f, lineterminator="\n")
    fields = "workers nodes requests select_busy deferred p50_ns p99_ns exchanges_per_sec".split()
    rows.writerow(["round", "version", *fields])
    for i in range(args.rounds):
        start = i // 2 % 3 if len(builds) == 3 else 0
        order = builds[start:] + builds[:start]
        for label, binary in order[::-1 if i % 2 else 1]:
            output = subprocess.check_output(
                [binary.resolve(), "--ignored", "upstream_contention_benchmark", "--nocapture"],
                text=True, timeout=90)
            seen = set()
            for line in output.splitlines():
                if line.startswith("workers="):
                    data = dict(pair.split("=") for pair in line.split())
                    case = int(data["workers"]), int(data["nodes"])
                    if case in seen or int(data["requests"]) != 50_000 * case[0]:
                        raise ValueError(line)
                    seen.add(case)
                    rows.writerow([i + 1, label, *(data[k].rstrip("%") for k in fields)])
            if seen != {(1, 2), (1, 16), (4, 2), (4, 16)}:
                raise ValueError(output)
            f.flush()
