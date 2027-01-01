"""Paired Linux loopback measurements of two HTTP/3 workers. See docs/quic-workers.md."""

import argparse
import json
import os
import socket
from pathlib import Path

import phases
import run

# UDP queues per listener, listeners, upload bytes, requests per second (0 = closed).
CASES = ((8, 1, 0, 0), (2, 1, 0, 0), (2, 32, 4096, 8000), (2, 1, 4096, 0))


def topology(text, queues, listeners):
    text = text.replace("[modules.http]", f"[modules.http]\nhttp3_receive_queues = {queues}", 1)
    for i in range(1, listeners):
        text += (f'\n[[modules.http.listeners]]\naddress = "127.0.0.1:{9843 + i}"\n'
                 'versions = ["v3"]\n')
    return text


def windows(ports):
    for i, port in enumerate(ports):
        order = ("before", "after") if i % 2 == 0 else ("after", "before")
        for case in CASES:
            for variant in order + order[::-1]:
                yield port, case, variant


def validate(row, port):
    if row.get("failure") or not row.get("ok"):
        raise RuntimeError(f"failed measurement at port {port}")
    if row.get("h3_port_base") != port:
        raise RuntimeError(f"client did not confirm H3_PORT_BASE={port}")
    for key in ("errors", "drain_errors", "unsent", "UdpInErrors",
                "UdpRcvbufErrors", "UdpSndbufErrors"):
        if row.get(key):
            raise RuntimeError(f"{key}={row[key]} at port {port}")


def compare(ports, probe, duration_ms=None):
    plan = run.cpu_plan(2, os.sched_getaffinity(0), 0, 2)
    for port, (queues, listeners, upload, rate), variant in windows(ports):
        os.environ["H3_PORT_BASE"] = str(port)
        duration = duration_ms if duration_ms is not None else (2750 if rate else 1950)
        lanes = 64 if upload else 128

        def prepare(_, text):
            return variant, topology(text, queues, listeners)

        with run.server("off", False, 2, 2, 128, streams=4, upload_bytes=upload,
                        prepare=prepare) as pids:
            sockets = [line.split()[1] for line in Path("/proc/net/udp").read_text().splitlines()[1:]]
            for i in range(listeners):
                if sockets.count(f"0100007F:{9843 + i:04X}") != queues:
                    raise RuntimeError(f"unexpected UDP queue count on port {9843 + i}")
            row = run.measure(pids, "h3", lanes, 4, duration, 2, rate, shaping=False, plan=plan,
                              upload_bytes=upload, stall_probe=probe)
        row.update(variant=variant, port=port, q=queues, listeners=listeners, post=upload,
                   c=lanes, s=4, ms=duration, cpu_affinity=plan)
        print(json.dumps(row), flush=True)
        validate(row, port)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path.cwd())
    parser.add_argument("--ports", type=int, nargs="+", default=[20000, 23000, 26000])
    parser.add_argument("--stall-probe", action="store_true")
    parser.add_argument("--duration-ms", type=int,
                        help="override each window in milliseconds (default: 1950 closed, 2750 fixed rate)")
    args = parser.parse_args()
    if args.duration_ms is not None and args.duration_ms <= 0:
        parser.error("--duration-ms must be positive")
    # unshare -n can inherit a sysfs mount from the parent namespace.
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        parser.error("use an isolated loopback network namespace")
    if any(port < 1 or port + 31 > 65535 or (port <= 9874 and port + 31 >= 9843)
           for port in args.ports):
        parser.error("each base must leave 32 UDP ports free outside 9843..9874")
    with phases.lab(args.bin.resolve(), ("before", "after", "client")):
        compare(args.ports, args.stall_probe, args.duration_ms)


if __name__ == "__main__":
    main()
