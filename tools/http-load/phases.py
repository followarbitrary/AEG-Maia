"""Compare two Maia assemblies on isolated Linux loopback. See docs/http-phase-engine.md."""

import argparse
import contextlib
import csv
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import run as load

# Older Go clients report the total wait without its decomposition. Preserve
# missing fields as empty CSV cells so a measured zero remains distinguishable.
WAIT_FIELDS = ("serial_blocked_mean", "pool_blocked_mean", "ready_mean", "unstarted_mean")


def server_config(variant):
    def prepare(_, text):
        if variant == "hooks":
            # Keep the client and the response unchanged. A missed rewrite
            # produces a 404, which the independent client treats as a failure.
            text = text.replace('path = "/bench"', 'path = "/resolved"')
            text = text.replace("[modules.http]", """[modules.http]
phase_modules = [
    {name='rewrite', options={from='/bench', to='/resolved'}},
    {name='deny', options={path='/not-public'}}
]""")
        if variant == "delay":
            text = text.replace("[modules.http]", """[modules.http]
phase_modules = [{name='delay', options={ms=1}}]""")
        return ("before" if variant == "before" else "after"), text
    return prepare


def compare(rounds, ms, first_round, rate):
    variants = ["before", "after"] if rate else ["before", "after", "hooks", "delay"]
    plan = load.cpu_plan(1, os.sched_getaffinity(0), 0, 2)
    print(f"CPU affinity {plan}", file=sys.stderr)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    fields = ("ok", "errors", "rps", "p50_us", "p99_us", "p999_us", "max_us",
              "worker_cpu_ns", "client_cpu_ms", "rss_kib")
    if rate:
        fields += ("rate", "planned_p99_us", "lag_p99_us", "backlog_at_deadline", "drain_ms")
    backlog = ("in_flight_mean", "backlog_mean", *WAIT_FIELDS) if rate else ()
    writer.writerow(("run", "variant", "protocol", "connections", "streams",
                     "ms", "upload_bytes", *fields, *backlog))
    for i in range(first_round - 1, first_round - 1 + rounds):
        for upload in (0, 4096):
            for proto, mode, connections, streams in [
                ("h1", "inline", 16, 1), ("h2", "h2", 4, 4), ("h3", "off", 4, 4)
            ]:
                # Reverse adjacent pairs. Report the optional extension cost separately.
                for variant in (variants[::-1] if i % 2 else variants):
                    if upload and variant in ("hooks", "delay"):
                        continue
                    with load.server(mode, False, 2, 1, 128, upload_bytes=upload,
                                     prepare=server_config(variant)) as pids:
                        row = load.measure(pids, proto, connections * streams, streams, ms, 2, rate,
                                           shaping=False, plan=plan, upload_bytes=upload)
                        if "failure" in row or not row["ok"]:
                            raise RuntimeError((variant, proto, row))
                        writer.writerow((i + 1, variant, proto, connections, streams,
                                         ms, upload, *(row[k] for k in fields),
                                         *(row.get(k) for k in backlog)))
                        sys.stdout.flush()


@contextlib.contextmanager
def lab(binaries, files):
    os.environ["QUIC_GO_DISABLE_GSO"] = "true"
    with tempfile.TemporaryDirectory() as directory, contextlib.chdir(directory):
        for file in files:
            Path(file).symlink_to(binaries / file)
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
            "-nodes", "-keyout", "key.pem", "-out", "cert.pem", "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost", "-days", "1",
        ], check=True, stderr=subprocess.DEVNULL)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--first-round", type=int, default=1)
    parser.add_argument("--ms", type=int, default=1500)
    parser.add_argument("--rate", type=int, default=0,
                        help="positive requests/s tests only before/after at a fixed rate")
    parser.add_argument("--bin", type=Path, default=Path.cwd())
    args = parser.parse_args()
    if args.rate < 0:
        parser.error("rate must be nonnegative")
    if (set(os.listdir("/sys/class/net")) != {"lo"}
            or min(args.first_round, args.rounds, args.ms) < 1):
        parser.error("use an isolated loopback namespace and positive rounds and duration")
    binaries = args.bin.resolve()
    with lab(binaries, ("before", "after", "client")):
        compare(args.rounds, args.ms, args.first_round, args.rate)


if __name__ == "__main__":
    main()
