"""Matched HTTP tail and upload comparisons on isolated Linux loopback."""

import argparse
import contextlib
import csv
import itertools
import os
from pathlib import Path
import subprocess
import sys

import phases
import run as load


def order(index, suite):
    if suite in ("coverage", "h3-tail", "h3-cpu"):
        return ["optimized", "before"] if index % 2 else ["before", "optimized"]
    # A balanced Latin square. Repeat uses the same executable as before,
    # with its own fresh server, connections, warmup and timing barriers.
    variants = ("before", "phase", "optimized", "repeat")
    return [variants[(index + j) % 4] for j in (0, 1, 3, 2)]


def cases(suite):
    if suite == "h3-cpu":
        return [("h3", 4096, 0)]
    if suite == "h3-tail":
        return [("h3", 0, 0), ("h3", 4096, 0), ("h3", 4096, 10000)]
    focus = [("h1", 4096, 0), ("h2", 0, 10000), ("h3", 0, 10000)]
    if suite == "focus":
        return focus
    all_cases = itertools.product(("h1", "h2", "h3"), (0, 4096), (0, 10000))
    return [case for case in all_cases if case not in focus]


@contextlib.contextmanager
def competitors(cpu, count):
    """Hold normal-priority runnable tasks on the Worker CPU for both variants."""
    script = """
import os, sys
os.sched_setaffinity(0, {int(sys.argv[1])})
parent = os.getppid()
print("ready", flush=True)
while os.getppid() == parent:
    for _ in range(100000):
        pass
"""
    jobs = []
    try:
        for _ in range(count):
            job = subprocess.Popen([sys.executable, "-c", script, str(cpu)], stdout=subprocess.PIPE)
            jobs.append(job)
            if job.stdout.readline() != b"ready\n":
                raise RuntimeError("failed to pin CPU competitor")
        yield
        if any(job.poll() is not None for job in jobs):
            raise RuntimeError("CPU competitor exited during measurement")
    finally:
        for job in jobs:
            job.terminate()
            job.wait()
            job.stdout.close()


def compare(args):
    plan = load.cpu_plan(1, os.sched_getaffinity(0), 0, 2)
    print(f"CPU affinity {plan}", file=sys.stderr)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    fields = ("rate", "ok", "errors", "rps", "p50_us", "p99_us", "p999_us", "max_us",
              "ge_1ms", "ge_5ms", "ge_20ms", "worker_cpu_ns", "main_runqueue_ns",
              "main_slices", "client_cpu_ms", "rss_kib", "TcpRetransSegs", "UdpRcvbufErrors",
              "UdpSndbufErrors", "drain_ms")
    fixed = ("planned_p99_us", "lag_p99_us", "in_flight_mean", "backlog_mean",
             "backlog_at_deadline", "planned_tail_count", "planned_tail_blocked_mean_us",
             "planned_tail_ready_mean_us", "planned_tail_request_mean_us")
    waits = () if args.suite == "h3-cpu" else phases.WAIT_FIELDS
    if args.suite == "h3-cpu":
        fields += ("competitors", "UdpOutDatagrams")
    writer.writerow(("run", "position", "variant", "protocol", "connections", "streams",
                     "upload_bytes", "ms", *fields, *fixed, *waits))
    for i in range(args.first_round - 1, args.first_round - 1 + args.rounds):
        variants = order(i, args.suite)
        for proto, upload, rate in cases(args.suite):
            mode = {"h1": "inline", "h2": "h2", "h3": "off"}[proto]
            streams = 1 if proto == "h1" else 4
            for pos, variant in enumerate(variants, 1):
                binary = "before" if variant == "repeat" else variant
                with load.server(mode, False, 2, 1, 128, upload_bytes=upload,
                                 prepare=lambda _, text: (binary, text)) as pids:
                    row = load.measure(pids, proto, 16, streams, args.ms, 2, rate,
                                       shaping=False, plan=plan, upload_bytes=upload)
                row["competitors"] = args.competitors
                if ("failure" in row or row["errors"] or not row["ok"]
                        or (rate and row["ok"] != row["scheduled"])):
                    raise RuntimeError((variant, proto, row))
                writer.writerow((i + 1, pos, variant, proto, 16 // streams, streams, upload,
                                 args.ms, *(row[k] for k in fields),
                                 *(row[k] if rate else "" for k in fixed),
                                 *(row.get(k) if rate else "" for k in waits)))
                sys.stdout.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path.cwd())
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--first-round", type=int, default=1)
    parser.add_argument("--ms", type=int, default=2000)
    parser.add_argument("--suite", choices=("focus", "coverage", "h3-tail", "h3-cpu"), default="focus")
    parser.add_argument("--competitors", type=int, default=0,
                        help="runnable processes pinned to the h3-cpu Worker CPU")
    args = parser.parse_args()
    if args.competitors < 0 or (args.competitors and args.suite != "h3-cpu"):
        parser.error("--competitors requires h3-cpu and a nonnegative count")
    if (set(os.listdir("/sys/class/net")) != {"lo"}
            or min(args.first_round, args.rounds, args.ms) < 1):
        parser.error("use an isolated loopback namespace and positive rounds and duration")
    files = ["before", "optimized", "client"]
    if args.suite == "focus":
        files.append("phase")
    with phases.lab(args.bin.resolve(), files), competitors(min(os.sched_getaffinity(0)), args.competitors):
        compare(args)


if __name__ == "__main__":
    main()
