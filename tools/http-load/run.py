"""Run only inside a disposable Linux network namespace with just lo."""

import argparse
import contextlib
import hashlib
import json
import math
import os
import signal
import subprocess as sp
import sys
import tempfile
import time
from pathlib import Path


def shape(rtt, loss):
    def tc(args):
        sp.run(["tc", *args.split()], check=True)

    sp.run(["tc", "qdisc", "del", "dev", "lo", "root"], check=False, stderr=sp.DEVNULL)
    tc("qdisc add dev lo root handle 1: prio bands 3 priomap " + "0 " * 16)
    for band, field in [(2, "dport"), (3, "sport")]:
        tc(
            f"qdisc add dev lo parent 1:{band} handle {band}0: netem limit 65536 "
            f"delay {rtt * 500}us loss random {loss}%"
        )
        tc(
            f"filter add dev lo parent 1: protocol ip prio {band} u32 "
            f"match ip {field} 9843 0xffff flowid 1:{band}"
        )


def config(mode, default_rate, body_bytes, workers=1, pool=1024, *, streams=32, static_root=None, upload_bytes=0):
    base = f"""[process]
workers = {workers}
listen = []
pid_file = "maia.pid"
drain_timeout_ms = 500
[modules.http]
listen = ["127.0.0.1:9843"]
access_log = false
max_connections = 2048
max_connections_per_ip = 2048
idle_timeout_ms = 30000
"""
    if mode == "h1":
        return (
            "load-default",
            base
            + f"""version = "v1"
proxy_max_in_flight = 2048
proxy_pool_max_idle = {pool}
[[modules.http.routes]]
path = "/bench"
proxy_pass = "127.0.0.1:9844"
proxy_max_in_flight = 2048
""",
        )
    route = '[[modules.http.routes]]\npath = "/bench"\n'
    if static_root:
        route += f'static_root = "{static_root}"\n'
    else:
        if upload_bytes:
            route += 'method = "POST"\n'
        body = "ok" if body_bytes == 2 else "x" * body_bytes
        route += f'body = "{body}"\n'
    if mode == "inline":
        return "load-default", base + 'version = "v1"\n' + route
    version = {"tls": "v1", "h2": "v2", "off": "v3", "on": "v3"}[mode]
    if version in ("v2", "v3"):
        if streams > 128:
            base += f"max_concurrent_streams = {streams}\n"
        if not default_rate:
            base += "max_streams_per_sec = 1000000\n"
    return (
        "load-https",
        base
        + f"""version = "{version}"
http3_coalesce_small_responses = {str(mode == "on").lower()}
[modules.http.tls]
certificate = "cert.pem"
private_key = "key.pem"
handshake_timeout_ms = 5000
""" + route,
    )


def children(pid):
    text = Path(f"/proc/{pid}/task/{pid}/children").read_text()
    return sorted(map(int, text.split()))


@contextlib.contextmanager
def static_fixture(size):
    if not size:
        yield None
        return
    with tempfile.TemporaryDirectory(dir="/tmp") as root:
        # The Go client independently generates the same binary stream before warmup.
        Path(root, "bench").write_bytes(hashlib.shake_256(b"maia-http-load").digest(size))
        yield root


@contextlib.contextmanager
def server(mode, default_rate, body_bytes, workers, pool, *, streams=32, static_root=None, upload_bytes=0,
           prepare=None):
    binary, text = config(mode, default_rate, body_bytes, workers, pool,
                          streams=streams, static_root=static_root, upload_bytes=upload_bytes)
    if prepare is not None:
        binary, text = prepare(binary, text)
    Path("load.toml").write_text(text)
    with open("events", "w+") as log:
        proc = sp.Popen(["./" + binary, "run", "-c", "load.toml"], stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 8
            while "active generation=1" not in Path("events").read_text():
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(Path("events").read_text()[-1000:])
                time.sleep(0.01)
            pids = children(proc.pid)
            if len(pids) != workers:
                raise RuntimeError(f"expected {workers} workers, got {pids}")
            yield pids
            if proc.poll() is not None or children(proc.pid) != pids:
                raise RuntimeError("worker exited or restarted")
        finally:
            proc.send_signal(signal.SIGQUIT)
            if proc.wait(timeout=8) != 0:
                raise RuntimeError(Path("events").read_text()[-1000:])


def worker_cpu(pids):
    # Maia keeps its worker and static file threads alive across both barriers.
    main = files = total = waiting = slices = 0
    for pid in pids:
        for task in Path(f"/proc/{pid}/task").iterdir():
            ns, wait, runs = map(int, (task / "schedstat").read_text().split()[:3])
            total += ns
            if task.name == str(pid):
                main += ns
                waiting += wait
                slices += runs
            elif (task / "comm").read_text().strip() == "maia-static":
                files += ns
    return {"cpu_ns": main, "file_cpu_ns": files, "worker_cpu_ns": total,
            "main_runqueue_ns": waiting, "main_slices": slices}


def worker_memory(pids):
    rss = hwm = 0
    for pid in pids:
        status = Path(f"/proc/{pid}/status").read_text()
        rss += int(status.split("VmRSS:")[1].split()[0])
        hwm += int(status.split("VmHWM:")[1].split()[0])
    return {"rss_kib": rss, "rss_hwm_kib": hwm}


def counters(pids, client, shaping=True):
    result = {}
    if shaping:
        for item in json.loads(sp.check_output(["tc", "-j", "-s", "qdisc", "show", "dev", "lo"])):
            if item["kind"] == "netem":
                prefix = {"20:": "up", "30:": "down"}[item["handle"]]
                for k in ("packets", "bytes", "drops"):
                    result[prefix + "_" + k] = item[k]
    lines = Path("/proc/net/snmp").read_text().splitlines()
    for headers, values in zip(lines[::2], lines[1::2]):
        for key, value in zip(headers.split(), values.split()):
            if key in (
                "RcvbufErrors",
                "SndbufErrors",
                "ActiveOpens",
                "OutSegs",
                "OutDatagrams",
                "RetransSegs",
                "InErrors",
            ) and headers.startswith(("Udp:", "Tcp:")):
                result[headers.split(":")[0] + key] = int(value)
    result.update(worker_cpu(pids))
    ticks = Path(f"/proc/{client}/stat").read_text().split()
    result["client_cpu_ms"] = round(
        1000 * (int(ticks[13]) + int(ticks[14])) / os.sysconf("SC_CLK_TCK")
    )
    return result


def cpu_plan(workers, allowed, origin_cpus=2, client_cpus=2):
    # Allocate disjoint masks even with noncontiguous container cpusets.
    cpus = sorted(allowed)
    required = workers + client_cpus + origin_cpus
    if len(cpus) < required:
        raise ValueError(f"--isolate-cpus requires at least {required} allowed CPUs")
    if not origin_cpus:
        return {"workers": cpus[:workers], "client": cpus[workers:required], "origin": []}
    return {
        "workers": cpus[:workers],
        "client": cpus[-origin_cpus - client_cpus:-origin_cpus],
        "origin": cpus[-origin_cpus:],
    }


def pin_process(pid, cpus):
    # Linux affinity belongs to a thread. New threads inherit the parent's
    # mask, but the Go runtime can also create a thread during the first pass.
    mask = set(cpus)
    for attempt in range(3):
        matched = True
        for tid in map(int, os.listdir(f"/proc/{pid}/task")):
            try:
                if attempt == 0 or os.sched_getaffinity(tid) != mask:
                    os.sched_setaffinity(tid, mask)
                    matched = False
            except ProcessLookupError:
                if tid == pid:
                    raise
        if matched:
            return
    raise RuntimeError(f"could not verify CPU affinity for process {pid}")


def measure(pids, proto, c, streams, duration, body_bytes, rate, shaping=True,
            plan=None, origin_pid=None, client_procs=2, h1_parser="auto", h1_head_bytes=0,
            stall_probe=False, static_bytes=0, upload_bytes=0, pipeline=1):
    command = [
        "./client",
        "-proto",
        proto,
        "-c",
        str(c),
        "-streams",
        str(streams),
        "-duration",
        f"{duration}ms",
        "-rate",
        str(rate),
    ]
    if body_bytes != 2:
        command.extend(["-body-bytes", str(body_bytes)])
    if static_bytes:
        command.extend(["-static-bytes", str(static_bytes)])
    if upload_bytes:
        command.extend(["-upload-bytes", str(upload_bytes)])
    if pipeline > 1:
        command.extend(["-pipeline", str(pipeline)])
    if stall_probe:
        import stallprobe

        command.append("-stall-probe")
    if proto == "h1":
        # Keep the default invocation compatible with the original Go client.
        if h1_parser != "auto":
            command.extend(["-h1-parser", h1_parser])
        if h1_head_bytes:
            command.extend(["-h1-head-bytes", str(h1_head_bytes)])
    env = dict(os.environ, GOMAXPROCS=str(client_procs))
    with sp.Popen(command, text=True, stdout=sp.PIPE, stdin=sp.PIPE, env=env) as client:
        if client.stdout.readline().strip() != "ready":
            return {"failure": "setup"}
        if plan:
            # Switch only at the barrier. Pinning before the connection
            # burst can change which worker accepts each connection.
            for pid, cpu in zip(pids, plan["workers"], strict=True):
                pin_process(pid, [cpu])
            pin_process(client.pid, plan["client"])
            if origin_pid is not None:
                warmup_mask = os.sched_getaffinity(origin_pid)
        try:
            if plan and origin_pid is not None:
                pin_process(origin_pid, plan["origin"])
            with (stallprobe.monitor() if stall_probe else contextlib.nullcontext()) as raw:
                before = counters(pids, client.pid, shaping)
                client.stdin.write("go\n")
                client.stdin.flush()
                if client.stdout.readline().strip() != "done":
                    return {"failure": "measurement"}
                after = counters(pids, client.pid, shaping)
        finally:
            if plan and origin_pid is not None:
                # The origin survives across rounds, even on an early client EOF.
                pin_process(origin_pid, warmup_mask)
        memory = worker_memory(pids)
        data, _ = client.communicate("quit\n", timeout=10)
        if client.returncode:
            return {"failure": "client exit"}
        sample = json.loads(data)
        if stall_probe:
            sample["stall_probe"] = stallprobe.report(raw, sample)
        if proto == "h1":
            # Older binaries used http.ReadResponse with a fixed 40-byte GET.
            sample.setdefault("h1_parser", "stdlib")
            sample.setdefault("h1_head_bytes", 40)
        sample.update({k: after[k] - v for k, v in before.items()})
        sample.update(memory)
        if sample["errors"]:
            sample["failure"] = "request"
        elif rate and sample["ok"] != (rate * duration + 999) // 1000:
            sample["failure"] = "request count"
        elif shaping and not all(sample.get(key) for key in ("up_packets", "down_packets")):
            sample["failure"] = "missing shaped packets"
        return sample


def run(args):
    with static_fixture(args.static_bytes) as root:
        run_matrix(args, root)


def run_matrix(args, static_root):
    # Only the pure inline matrix runs without a separate origin process.
    inline_only = set(args.modes) == {"inline"}
    plan = None
    if args.isolate_cpus:
        plan = cpu_plan(
            args.workers, os.sched_getaffinity(0),
            0 if inline_only else args.origin_cpus or 2, args.client_cpus,
        )
    origin = None
    try:
        if not inline_only:
            origin = sp.Popen(
                ["./client", "-proto", "origin", "-body-bytes", str(args.body_bytes)],
                stdout=sp.PIPE,
                env=dict(os.environ, GOMAXPROCS=str(args.origin_procs)),
            )
            if origin.stdout.readline() != b"ready\n":
                raise RuntimeError("origin failed")
        for round_no in range(args.rounds):
            for rtt in args.rtt:
                for loss in args.loss:
                    for c in args.concurrency:
                        modes = args.modes if round_no % 2 == 0 else args.modes[::-1]
                        for mode in modes:
                            proto = {"inline": "h1", "off": "h3", "on": "h3"}.get(mode, mode)
                            if not args.no_shaping:
                                shape(rtt, loss)
                            row = {
                                "run": round_no + 1,
                                "mode": mode,
                                "shaping": not args.no_shaping,
                                "rtt_ms": rtt,
                                "loss_pct": loss,
                                "c": c,
                                "streams": 1 if proto in ("h1", "tls") else args.streams,
                                "workers": args.workers,
                                "pool": args.pool if mode == "h1" else None,
                                "rate": args.rate,
                                "max_streams_per_sec": (
                                    None if proto in ("h1", "tls")
                                    else 16_384 if args.default_rate else 1_000_000
                                ),
                                "ms": args.duration,
                            }
                            row["body_bytes"] = args.static_bytes or args.body_bytes
                            if args.static_bytes:
                                row["static_bytes"] = args.static_bytes
                            if args.upload_bytes:
                                row["upload_bytes"] = args.upload_bytes
                            if args.pipeline > 1:
                                row["pipeline"] = args.pipeline
                            if plan:
                                row["cpu_affinity"] = plan
                            with server(
                                mode, args.default_rate, args.body_bytes, args.workers, args.pool,
                                streams=args.streams, static_root=static_root, upload_bytes=args.upload_bytes,
                            ) as pids:
                                if args.curl_requests:
                                    probe = sp.run(
                                        [
                                            sys.executable,
                                            "curl_probe.py",
                                            "--concurrency",
                                            str(c),
                                            "--requests",
                                            str(args.curl_requests),
                                            "--warmup",
                                            str(args.curl_warmup),
                                        ],
                                        check=False,
                                        stdout=sp.PIPE,
                                        text=True,
                                    )
                                    row.pop("ms")
                                    row["streams"] = 1
                                    row.update(json.loads(probe.stdout))
                                    if probe.returncode:
                                        row["failure"] = "curl"
                                else:
                                    row["client_procs"] = args.client_procs
                                    row["origin_procs"] = args.origin_procs if origin is not None else None
                                    row.update(
                                        measure(
                                            pids,
                                            proto,
                                            c,
                                            args.streams,
                                            args.duration,
                                            args.body_bytes,
                                            args.rate,
                                            shaping=not args.no_shaping,
                                            plan=plan,
                                            origin_pid=origin.pid if origin is not None else None,
                                            client_procs=args.client_procs,
                                            h1_parser=args.h1_parser,
                                            h1_head_bytes=args.h1_head_bytes,
                                            stall_probe=args.stall_probe,
                                            static_bytes=args.static_bytes,
                                            upload_bytes=args.upload_bytes,
                                            pipeline=args.pipeline,
                                        )
                                    )
                            print(json.dumps(row), flush=True)
    finally:
        if origin is not None:
            origin.terminate()
            origin.wait()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--concurrency", nargs="+", type=int, default=[32, 128, 512])
    parser.add_argument(
        "--no-shaping",
        action="store_true",
        help="Go client on plain loopback without tc, zero added RTT and loss only",
    )
    parser.add_argument("--rtt", nargs="+", type=int)
    parser.add_argument("--loss", nargs="+", type=float)
    parser.add_argument(
        "--modes", nargs="+", choices=["inline", "h1", "tls", "h2", "off", "on"],
        default=["h1", "off", "on"], help="inline is plain HTTP/1, h1 uses the reverse proxy",
    )
    parser.add_argument(
        "--h1-parser", choices=("auto", "stdlib"), default="auto",
        help="response parser for inline and h1 modes (default auto)",
    )
    parser.add_argument(
        "--h1-head-bytes", type=int, choices=(0, 1024), default=0,
        help="request head for inline and h1 modes (0 for the original 40-byte GET)",
    )
    parser.add_argument("--client-procs", type=int, help="Go client GOMAXPROCS (default 2)")
    parser.add_argument("--origin-procs", type=int, default=2, help="Go origin GOMAXPROCS (default 2)")
    parser.add_argument("--streams", type=int, default=32)
    parser.add_argument("--body-bytes", type=int, default=2, help="Go response size")
    workload = parser.add_mutually_exclusive_group()
    workload.add_argument("--static-bytes", type=int, default=0,
                          help="serve a binary file at /bench, up to 8 MiB")
    workload.add_argument("--upload-bytes", type=int, default=0,
                          help="POST a fixed request body, up to 64 KiB")
    workload.add_argument("--pipeline", type=int, default=1,
                          help="GETs per closed-loop batch (inline only)")
    parser.add_argument("--rate", type=int, default=0, help="scheduled requests/s, 0 for closed loop")
    parser.add_argument(
        "--stall-probe", action="store_true",
        help="record per-CPU late wakeups and request timelines for fixed-rate Go runs",
    )
    parser.add_argument("--pool", type=int, default=1024, help="idle upstreams per worker (h1)")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument(
        "--isolate-cpus", action="store_true",
        help="after warm-up, isolate each worker, the Go client and the origin on disjoint CPUs",
    )
    parser.add_argument(
        "--client-cpus", choices=(1, 2), type=int,
        help="Go client CPU count with --isolate-cpus (default 1 for a single Go P, otherwise 2)",
    )
    parser.add_argument(
        "--origin-cpus", choices=(1, 2), type=int,
        help="number of CPUs for the Go upstream with --isolate-cpus (default 2)",
    )
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--duration", type=int, default=2000, help="timed milliseconds")
    parser.add_argument(
        "--default-rate", action="store_true", help="keep the HTTP/2 and HTTP/3 stream creation limit"
    )
    parser.add_argument(
        "--curl-requests", type=int, default=0, help="use curl, N measured GETs per client"
    )
    parser.add_argument("--curl-warmup", type=int, default=100)
    args = parser.parse_args(argv)
    if not 0 <= args.static_bytes <= 8 * 1024 * 1024 or not 0 <= args.upload_bytes <= 65536:
        parser.error("static size must be 0..8388608 and upload size 0..65536 bytes")
    if not 1 <= args.pipeline <= 256:
        parser.error("pipeline depth must be 1..256")
    if (args.static_bytes or args.upload_bytes or args.pipeline > 1) and (
        "h1" in args.modes or args.curl_requests
    ):
        parser.error("static, POST and pipeline require direct Go modes, e.g. --modes inline")
    if args.static_bytes and args.body_bytes != 2:
        parser.error("--static-bytes determines the response size, omit --body-bytes")
    if args.upload_bytes and args.h1_head_bytes:
        parser.error("--h1-head-bytes only supports GET")
    if args.pipeline > 1 and (set(args.modes) != {"inline"} or args.rate):
        parser.error("--pipeline requires --modes inline and closed loop")
    if args.stall_probe and (args.rate <= 0 or args.curl_requests):
        parser.error("--stall-probe requires a positive --rate with the Go client")
    if (args.h1_parser != "auto" or args.h1_head_bytes) and not {"inline", "h1"}.intersection(args.modes):
        parser.error("HTTP/1 options require a plain inline or h1 mode")
    if args.client_procs is None:
        args.client_procs = 2
    elif args.curl_requests:
        parser.error("--client-procs requires the Go client")
    if min(args.client_procs, args.origin_procs) < 1:
        parser.error("client and origin GOMAXPROCS must be positive")
    if args.client_cpus is not None and not args.isolate_cpus:
        parser.error("--client-cpus requires --isolate-cpus")
    if args.isolate_cpus and args.client_cpus is None:
        args.client_cpus = min(2, args.client_procs)
    if args.origin_cpus is not None and not args.isolate_cpus:
        parser.error("--origin-cpus requires --isolate-cpus")
    if args.isolate_cpus and args.curl_requests:
        parser.error("--isolate-cpus requires the Go client")
    if args.no_shaping:
        if any(args.rtt or []) or any(args.loss or []):
            parser.error("--no-shaping requires zero RTT and loss")
        if args.curl_requests:
            parser.error("--no-shaping supports only the Go client")
        args.rtt, args.loss = [0], [0]
    else:
        args.rtt = args.rtt or [0, 10, 50]
        args.loss = args.loss or [0, 0.1, 1]
    if not 1 <= args.body_bytes <= 65536:
        parser.error("body length must be 1..65536 bytes")
    if not 1 <= args.workers <= 256 or not 0 <= args.pool <= 1024:
        parser.error("workers 1..256 and pool 0..1024 required")
    if args.rate < 0 or max(1, args.rate) * args.duration * 1_000_000 >= 2**63:
        parser.error("rate must be nonnegative and schedule must fit 64-bit nanoseconds")
    if min(args.rounds, args.duration) <= 0 or min(args.curl_warmup, args.curl_requests) < 0:
        parser.error("positive rounds and duration, nonnegative curl counts required")
    if args.curl_requests and (
        set(args.modes) - {"on", "off"}
        or max(args.concurrency) > 64
        or args.body_bytes != 2
        or args.rate
    ):
        parser.error("curl requires on/off modes, at most 64 processes, 2-byte body and rate 0")
    if (
        not 1 <= min(args.concurrency) <= max(args.concurrency) <= 2048
        or not 1 <= args.streams <= 1024
    ):
        parser.error("concurrency 1..2048 and streams 1..1024 required")
    if min(args.rtt) < 0 or any(not math.isfinite(x) or not 0 <= x < 100 for x in args.loss):
        parser.error("invalid network conditions")
    return args


if __name__ == "__main__":
    args = parse_args()
    if os.listdir("/sys/class/net") != ["lo"] or not Path("/run/.containerenv").exists():
        sys.exit("requires a disposable Podman --network=none container")
    sp.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-keyout",
            "key.pem",
            "-out",
            "cert.pem",
        ],
        check=True,
        stderr=sp.DEVNULL,
    )
    os.environ["QUIC_GO_DISABLE_GSO"] = "true"
    run(args)
