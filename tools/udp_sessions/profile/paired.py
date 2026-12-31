#!/usr/bin/env python3
"""Bracket guest monotonic timestamps with host reads during one VM experiment."""

import argparse
from contextlib import contextmanager
from pathlib import Path
import select
import shlex
import subprocess
import time


def now():
    # On Darwin Python's monotonic_ns() can have a different epoch.
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


@contextmanager
def sampling(executable, pid, period, output):
    with subprocess.Popen([executable, pid, period, "0"], stdout=output) as host:
        try:
            yield
        finally:
            host.terminate()
            if host.wait(timeout=5):
                raise RuntimeError("host sampling failed")


def probe(clock, output, count):
    for _ in range(count):
        begin = now()
        clock.stdin.write(b"t\n")
        clock.stdin.flush()
        if not select.select([clock.stdout], [], [], 5)[0]:
            raise TimeoutError("guest clock probe stalled")
        answer = clock.stdout.readline()
        end = now()
        print(begin, int(answer), end, file=output, flush=True)


def run():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--host", required=True, help="compiled host_sample")
    cli.add_argument("--pid", required=True, help="Virtualization VM process")
    cli.add_argument("--period", default="500", help="host period in microseconds")
    cli.add_argument("prefix", help="output prefix for .csv and .sync")
    cli.add_argument("command", nargs="+", help="benchmark command, after --")
    args = cli.parse_args()
    script = "import sys,time\nfor _ in sys.stdin: print(time.monotonic_ns())"
    cmd = ["podman", "machine", "ssh", "python3 -Iuc " + shlex.quote(script)]
    with (Path(args.prefix + ".sync").open("x") as sync,
          Path(args.prefix + ".csv").open("x") as csv,
          subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as clock,
          sampling(args.host, args.pid, args.period, csv)):
        probe(clock, sync, 20)
        with subprocess.Popen(args.command) as workload:
            while workload.poll() is None:
                try:
                    workload.wait(timeout=0.25)
                except subprocess.TimeoutExpired:
                    probe(clock, sync, 1)
            if workload.returncode:
                raise subprocess.CalledProcessError(workload.returncode, args.command)
        probe(clock, sync, 20)


if __name__ == "__main__":
    run()
