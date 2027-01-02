"""Run in a disposable Linux container with loopback only. Emit one JSON row per trial."""

import argparse
import contextlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess as sp
import tempfile
import time

CASES = [("tcp", 64), ("tcp", 16384), ("udp", 64), ("udp", 1200)]
LANES = 128
PROXY = "127.0.0.1:9000"
ORIGIN = "127.0.0.1:9001"
CLIENT = Path("stream-load").resolve()
MAIA = Path("maia-stream").resolve()


def config(network):
    common = f"""[process]
workers = 1
pid_file = "maia.pid"
drain_timeout_ms = 0
[memory]
region_bytes = 33554432
[[modules.stream.{network}]]
name = "bench"
listen = "{PROXY}"
backends = ["{ORIGIN}"]
balance = "round_robin"
"""
    if network == "tcp":
        return common + "buffer_bytes = 16384\n"
    return common + """[modules.stream.udp.session]
source_ips = ["127.0.0.1"]
source_port_first = 10000
source_port_last = 19999
max_sessions = 4096
"""


def worker_pid(master):
    children = Path(f"/proc/{master.pid}/task/{master.pid}/children").read_text().split()
    if master.poll() is not None or len(children) != 1:
        raise RuntimeError("expected one live Stream worker")
    return int(children[0])


@contextlib.contextmanager
def stream(network):
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "maia.toml").write_text(config(network))
        events = Path(tmp, "events")
        with events.open("w") as log, sp.Popen(
            [MAIA, "run", "-c", "maia.toml"], cwd=tmp, stdout=log, stderr=log
        ) as master:
            try:
                end = time.monotonic() + 10
                while "active generation=1" not in events.read_text():
                    if master.poll() is not None or time.monotonic() > end:
                        raise RuntimeError(events.read_text()[-2000:])
                    time.sleep(0.01)
                worker = worker_pid(master)
                yield worker
                if worker_pid(master) != worker:
                    raise RuntimeError("Stream worker restarted")
            finally:
                master.send_signal(signal.SIGQUIT)
                try:
                    status = master.wait(timeout=10)
                except sp.TimeoutExpired:
                    master.kill()
                    raise
                if status:
                    raise RuntimeError(events.read_text()[-2000:])


@contextlib.contextmanager
def endpoint(role, address, network, size, duration):
    args = [CLIENT, "-role", role, "-address", address, "-network", network, "-size", str(size),
            "-lanes", str(LANES), "-warmup", "400ms", "-duration", duration]
    with sp.Popen(args, text=True, stdin=sp.PIPE, stdout=sp.PIPE,
                  env=dict(os.environ, GOMAXPROCS="2")) as proc:
        try:
            if not select.select([proc.stdout], [], [], 15)[0] or proc.stdout.readline() != "ready\n":
                raise RuntimeError(f"{role} did not become ready")
            yield proc
            if role == "echo" and proc.poll() is not None:
                raise RuntimeError("echo server exited during the trial")
        finally:
            if proc.poll() is None:
                proc.kill()


def counters(worker):
    result = {}
    lines = Path("/proc/net/snmp").read_text().splitlines()
    for headers, values in zip(lines[::2], lines[1::2]):
        prefix, *keys = headers.split()
        for key, value in zip(keys, values.split()[1:]):
            field = prefix[:-1] + key
            if field in ("TcpRetransSegs", "UdpInDatagrams", "UdpOutDatagrams", "UdpInErrors",
                         "UdpRcvbufErrors", "UdpSndbufErrors", "UdpNoPorts"):
                result[field] = int(value)
    if worker:
        tasks = Path(f"/proc/{worker}/task").iterdir()
        result["worker_cpu_ns"] = sum(int((t / "schedstat").read_text().split()[0]) for t in tasks)
    return result


def check_connections(network, proxy):
    # Count the connected sockets pointing at each hop while all lanes are idle.
    peers = [line.split()[2] for line in Path(f"/proc/net/{network}").read_text().splitlines()[1:]
             if line.split()[3] == "01"]
    for address, expected in ((PROXY, LANES if proxy else 0), (ORIGIN, LANES)):
        port = int(address.split(":")[1])
        if peers.count(f"0100007F:{port:04X}") != expected:
            raise RuntimeError(f"expected {expected} established {network} sockets to {address}")


def measure(run, network, size, proxy, duration):
    address = PROXY if proxy else ORIGIN
    with endpoint("echo", ORIGIN, network, size, duration), (
        stream(network) if proxy else contextlib.nullcontext()
    ) as worker, endpoint("client", address, network, size, duration) as client:
        check_connections(network, proxy)
        before = counters(worker)
        output, _ = client.communicate("go\n", timeout=15)
        after = counters(worker)
        if client.returncode:
            raise RuntimeError(f"{network} client exited with {client.returncode}")
        row = json.loads(output)
        row.update(run=run, path="stream" if proxy else "direct", workers=int(proxy),
                   client_procs=2, origin_procs=2)
        row.update({k: after[k] - v for k, v in before.items()})
        if worker:
            status = Path(f"/proc/{worker}/status").read_text()
            row["worker_rss_kib"] = int(status.split("VmRSS:")[1].split()[0])
        if row["errors"] or row["ok"] != row["within"] + row["drain_ok"] or not row["within"]:
            raise RuntimeError(f"incomplete trial: {row}")
        if network == "udp":
            # One datagram each way on every hop, after warmup and including drain.
            packets = row["ok"] * (4 if proxy else 2)
            if (row["UdpInDatagrams"] != packets or row["UdpOutDatagrams"] != packets
                    or any(row[k] for k in ("UdpInErrors", "UdpRcvbufErrors", "UdpSndbufErrors", "UdpNoPorts"))):
                raise RuntimeError(f"unexpected UDP counters: {row}")
        return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="one short rehearsal, never publish")
    args = parser.parse_args()
    if os.listdir("/sys/class/net") != ["lo"]:
        parser.error("use an isolated network namespace with only lo")
    order = [(net, size, proxy) for net, size in CASES for proxy in (False, True)]
    for run in range(1, 2 if args.smoke else 8):
        for network, size, proxy in order:
            row = measure(run, network, size, proxy, "200ms" if args.smoke else "2s")
            print(json.dumps(row, sort_keys=True), flush=True)
        order.reverse()


if __name__ == "__main__":
    main()
