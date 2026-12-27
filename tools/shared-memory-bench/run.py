"""Run Linux microbenchmarks and real TCP requests in balanced order."""
import argparse
from contextlib import contextmanager, nullcontext, suppress
import csv
import os
from pathlib import Path
import re
import select
import signal
import socket
import subprocess as sp
import tempfile
import time

import sampling


TAIL_COLUMNS = "p999_ns over_1ms over_2ms runqueue_ns timeslices h1_deferred upstream_wait batch_exhausted".split()


def schedstat(pids):
    # Linux per-task totals: CPU ns, time runnable but not scheduled (ns), slices.
    totals = [0, 0, 0]
    for pid in pids:
        for task in Path(f"/proc/{pid}/task").glob("*/schedstat"):
            cpu, delay, slices = map(int, task.read_text().split()[:3])
            totals[0] += cpu
            totals[1] += delay
            totals[2] += slices
    return totals


def pin_workers(pids):
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < len(pids):
        raise RuntimeError(f"need {len(pids)} CPUs to pin workers, allowed {cpus}")
    for pid, cpu in zip(pids, cpus):
        # Affinity is per task. Threads created later inherit the parent's mask.
        for task in Path(f"/proc/{pid}/task").iterdir():
            os.sched_setaffinity(int(task.name), {cpu})


def pss(pids):
    return sum(int(re.search(r"^Pss:\s+(\d+)", Path(f"/proc/{pid}/smaps_rollup").read_text(),
                             re.M).group(1)) for pid in pids)


def warmup(client, pids, log):
    # Only the test server's own workers. Let one at a time accept 64/N
    # connections. A successful response on each precedes the next group.
    for active in [*pids, None]:
        if not select.select([client.stdout], [], [], 10)[0] or client.stdout.readline() != b"ready\n":
            raise RuntimeError(log.read_text())
        if active is None:
            for pid in pids:
                os.kill(int(pid), signal.SIGCONT)
            return
        time.sleep(.005)  # let the preceding response release its admission lease
        for pid in pids:
            if pid == active:
                continue
            os.kill(int(pid), signal.SIGSTOP)
            deadline = time.monotonic() + 2
            while "State:\tT" not in Path(f"/proc/{pid}/status").read_text():
                if time.monotonic() > deadline:
                    raise TimeoutError("waiting on idle worker")
                time.sleep(.001)
        os.kill(int(active), signal.SIGCONT)
        client.stdin.write(b"W")
        client.stdin.flush()


def loopback():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{s.getsockname()[1]}"


@contextmanager
def origins(binary):
    servers = {}
    try:
        if binary:
            for _ in range(2):
                addr = loopback()
                server = sp.Popen([binary.resolve(), "-proto", "origin", "-origin-listen", addr],
                                  stdout=sp.PIPE, env={**os.environ, "GOMAXPROCS": "1"})
                servers[addr] = server
                if (not select.select([server.stdout], [], [], 5)[0]
                        or server.stdout.readline() != b"ready\n"):
                    raise RuntimeError("origin failed to start")
        yield servers
        if any(s.poll() is not None for s in servers.values()):
            raise RuntimeError("origin stopped during measurement")
    finally:
        for server in servers.values():
            server.terminate()
            server.wait()


def http(folder, work, workers, keys, client_bin, servers, label):
    addr = loopback()
    route = 'path = "/health"\nbody = "ok"'
    if servers:
        backends = ", ".join(f'{{address="{a}"}}' for a in servers)
        route = f'path = "/bench"\nproxy_backends = [{backends}]'
    (work / "maia.toml").write_text(f"""
[process]
workers = {workers}
listen = []
drain_timeout_ms = 2000
[modules.http]
listen = ["{addr}"]
max_connections = 256
max_connections_per_ip = 128
trusted_proxies = ["127.0.0.1"]
access_log = false
[[modules.http.routes]]
{route}
""")
    log = work / "server.log"
    with log.open("w") as output:
        server = sp.Popen([folder / "server", "run"], cwd=work, stdout=output,
                          stderr=sp.STDOUT, start_new_session=True)
    try:
        deadline = time.monotonic() + 10
        while b"active generation=" not in log.read_bytes():
            if server.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(log.read_text())
            time.sleep(.01)
        pids = Path(f"/proc/{server.pid}/task/{server.pid}/children").read_text().split()
        assert len(pids) == workers, pids
        if args.pin_workers:
            pin_workers(pids)
        mode = "proxy" if servers else "http"
        env = os.environ.copy()
        if args.tails:
            env["MAIA_BENCH_TAILS"] = "1"
        else:
            env.pop("MAIA_BENCH_TAILS", None)
        with sp.Popen([client_bin, mode, addr, keys, str(workers)], cwd=work,
                      env=env, stdin=sp.PIPE, stdout=sp.PIPE) as client:
            try:
                warmup(client, pids, log)
                profiler = sampling.perf(args.perf_dir / label, pids) if args.perf_dir else nullcontext()
                with profiler:
                    before = schedstat(pids)
                    client.stdin.write(b"G")
                    client.stdin.flush()
                    time.sleep(.10)
                    memory = pss(pids)
                    result, _ = client.communicate(timeout=25)
                    used, delay, slices = (a - b for a, b in zip(schedstat(pids), before))
            except BaseException:
                # Popen.__exit__ waits for the client. It can still be waiting
                # for a worker stopped by an interrupted warmup.
                client.kill()
                raise
            if client.returncode:
                raise RuntimeError(log.read_text())
            if min(used, delay, slices) < 0:
                raise RuntimeError("worker schedstat counters decreased")
        server.send_signal(signal.SIGQUIT)
        if server.wait(timeout=10):
            raise RuntimeError(log.read_text())
    finally:
        if server.poll() is None:
            os.killpg(server.pid, signal.SIGKILL)
            server.wait()
    sampling.collect(work, pids, args.heap_dir / label if args.heap_dir else None)
    stats = []
    wait = busy = calls = ""
    if args.plain:
        if any(work.glob("stats-*")):
            raise RuntimeError("--plain requires a server built without benchmark counters")
    else:
        stats = [[pid, *(work / f"stats-{pid}").read_text().split()] for pid in pids]
        wait, busy, calls = (sum(int(row[i]) for row in stats) for i in range(1, 4))
    values = list(map(int, result.split()))
    if len(values) != (6 if args.tails else 3):
        raise RuntimeError(f"unexpected HTTP client output {result!r}, rebuild --client")
    tail = []
    if args.tails:
        # Leave unavailable counters blank for servers using older instrumentation.
        optional = [sum(int(row[i]) for row in stats) if stats and all(len(row) > i for row in stats)
                    else "" for i in range(4, 7)]
        tail = [*values[3:], delay, slices, *optional]
    return [*values[:3], used, wait, busy, memory, calls,
            ":".join(row[3] for row in stats)], tail


def run(folder, case, workers, locks, keys, client_bin, servers, label):
    with tempfile.TemporaryDirectory() as work:
        if case in ("http", "proxy"):
            return http(folder, Path(work), workers, keys, client_bin or folder / "bench", servers, label)
        with sp.Popen([folder / "bench", case, str(workers), str(locks), keys],
                      cwd=work, start_new_session=True, stdout=sp.PIPE) as process:
            try:
                result, _ = process.communicate(timeout=60)
            except BaseException:
                # The benchmark forks its own workers in a separate session.
                # An interrupt in the runner does not reach that session.
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                raise
            if process.returncode:
                raise RuntimeError(f"{case} exited with {process.returncode}")
        data = list(map(int, result.split()))
        return [*data, data[0], ""], [""] * len(TAIL_COLUMNS) if args.tails else []


arg = argparse.ArgumentParser(description=__doc__)
arg.add_argument("output", type=Path)
arg.add_argument("before", type=Path)
arg.add_argument("after", type=Path, nargs="?")
arg.add_argument("--reference", type=Path, help="additional pre-optimization build with Slab")
arg.add_argument("--variant", type=Path, help="another build or launch configuration to compare")
arg.add_argument("--client", type=Path, help="use the same HTTP load binary for all builds")
arg.add_argument("--tails", action="store_true",
                 help="append HTTP latency, Worker scheduling and optional server counters")
arg.add_argument("--pin-workers", action="store_true",
                 help="pin each HTTP worker to a separate allowed CPU, leave clients unpinned")
arg.add_argument("--only", choices=["micro", "slab", "http"])
arg.add_argument("--workers", type=int, choices=[1, 4])
arg.add_argument("--proxy-origin", type=Path,
                 help="use two local tools/http-load origins (default: four workers)")
arg.add_argument("--plain", action="store_true",
                 help="use HTTP servers without admission probes, leaving those counters blank")
profiles = arg.add_mutually_exclusive_group()
profiles.add_argument("--perf-dir", type=Path, help="record Linux Worker user stacks per run")
profiles.add_argument("--heap-dir", type=Path, help="collect timing.py heap counters per run")
arg.add_argument("--rounds", type=int, default=3)
args = arg.parse_args()
if (args.perf_dir or args.heap_dir) and not (args.only == "http" and args.plain):
    arg.error("profiling requires --only http --plain")
if args.rounds < 1 or ((args.reference or args.variant) and not args.after):
    arg.error("positive rounds and an after build for --reference or --variant are required")
if args.only == "slab" and not args.after:
    arg.error("--only slab requires an after build with Slab support")
if args.proxy_origin and (args.only not in (None, "http") or not args.client):
    arg.error("--proxy-origin requires a common --client and HTTP cases")
if args.plain and (not args.client or not (args.only == "http" or args.proxy_origin)):
    arg.error("--plain requires a common --client and --only http or --proxy-origin")
binaries = [("before", args.before.resolve())]
if args.reference:
    binaries.append(("reference", args.reference.resolve()))
if args.after:
    binaries.append(("after", args.after.resolve()))
if args.variant:
    binaries.append(("variant", args.variant.resolve()))
client = args.client.resolve() if args.client else None
cases = [("micro", 1), ("micro", 16), ("http", 1), ("slab", 1), ("slab", 16)]
counts = (args.workers,) if args.workers else (1, 4)
if args.proxy_origin:
    cases = [("proxy", 1)]
    counts = (args.workers or 4,)
with args.output.open("x") as f, origins(args.proxy_origin) as servers:
    rows = csv.writer(f, lineterminator="\n")
    header = ("round version case workers locks keys operations elapsed_ns p99_ns cpu_ns wait_ns "
              "misses pss_kib calls worker_calls ops_s cpu_percent wait_ns_op").split()
    rows.writerow(header + (TAIL_COLUMNS if args.tails else []))
    for iteration in range(1, args.rounds + 1):
        for workers in counts:
            for case, locks in cases:
                if args.only and args.only != case and case != "proxy":
                    continue
                available = [b for b in binaries if case != "slab" or b[0] != "before"]
                if len(available) == 4:
                    # A four-round Williams design balances each position
                    # and each ordered pair of immediately adjacent builds.
                    available = [available[(iteration - 1 + i) % 4] for i in (0, 1, 3, 2)]
                elif len(available) == 3:
                    # Rotate the middle build too. Six rounds cover all permutations.
                    first = (iteration - 1) // 2 % 3
                    available = available[first:] + available[:first]
                if len(available) < 4 and iteration % 2 == 0:
                    available.reverse()
                for keys in ("uniform", "hot"):
                    for version, folder in available:
                        label = f"{iteration:03}-{version}-{case}-{workers}-{keys}"
                        stats, tail = run(folder, case, workers, locks, keys, client, servers, label)
                        n, t, _, cpu_ns, wait_ns, *_ = stats
                        row = [iteration, version, case, workers, locks, keys, *stats,
                               round(n * 1e9 / t), round(cpu_ns * 100 / t, 2),
                               round(wait_ns / n, 2) if wait_ns != "" else "",
                               *tail]
                        rows.writerow(row)
                        f.flush()
                        print(*row, flush=True)
