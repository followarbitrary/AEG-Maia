"""Paired Windows loopback tests. Use the same baseline origin for both servers."""
import argparse
import csv
import hashlib
import re
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import run

# Two workers, closed loop. Leave space in the proxy pool for every client.
CASES = {"http": 128, "download": 64, "upload": 64, "static": 64, "file8m": 8, "tls": 128}
# Optional concurrency sweep. Keep the original paired suite unchanged by default.
LOAD_CASES = {**CASES, "http_c1": 1, "http_c16": 16, "http_c256": 256,
              "http_c512": 512, "http_c1024": 1024, "tls_c512": 512,
              "reload": 512, "soak": 1024}


def save(path, **row):
    with path.open("a", encoding="utf8", newline="") as f:
        writer = csv.DictWriter(f, list(row))
        if f.tell() == 0:
            writer.writeheader()
        writer.writerow(row)


def occupancy(binary, folder, tls, count):
    """Sample one worker before, during, and after a verified connection burst."""
    with run.server(folder, 1, "http", binary=binary, tls=tls) as (master, addr, log), ExitStack() as stack:
        worker, = re.findall(r"master: spawned generation=1 slot=\d+ pid=(\d+)", log.read_text(errors="replace"))
        meters = [run.Meter(master.pid), run.Meter(int(worker))]
        for meter in meters:
            stack.callback(meter.close)
        result = {"connections": count}

        def snapshot(name):
            ws, private, handles = map(sum, zip(*(meter.memory() for meter in meters)))
            result.update({name + "_ws_mib": round(ws / 2**20, 3),
                           name + "_private_mib": round(private / 2**20, 3),
                           name + "_handles": handles})

        context = ssl.create_default_context(cafile=str(tls / "cert.pem")) if tls else None
        snapshot("initial")
        host, port = addr.split(":")
        with ExitStack() as clients:
            for _ in range(count):
                s = clients.enter_context(socket.create_connection((host, int(port)), timeout=5))
                if context:
                    s = clients.enter_context(context.wrap_socket(s, server_hostname="localhost"))
                s.sendall(b"GET /ok HTTP/1.1\r\nHost: localhost\r\n\r\n")
                with s.makefile("rb") as f:
                    if not f.readline().startswith(b"HTTP/1.1 200 "):
                        raise RuntimeError("burst request failed")
                    while True:
                        line = f.readline()
                        if line == b"\r\n":
                            break
                        if not line:
                            raise RuntimeError("incomplete headers")
                    if f.read(2) != b"ok":
                        raise RuntimeError("wrong body")
            if run.established(addr) != count:
                raise RuntimeError("connections did not stay open")
            snapshot("active")
        time.sleep(3)
        if run.established(addr) or master.poll() is not None:
            raise RuntimeError("server did not drain")
        snapshot("idle")
        if result["idle_handles"] < result["initial_handles"] - 4:
            raise RuntimeError("unexpected process exit")
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--cases", nargs="+", choices=[*LOAD_CASES, "burst", "burst_tls"],
                        default=[*CASES, "burst", "burst_tls"])
    args = parser.parse_args()
    if min(args.rounds, args.seconds, args.warmup) <= 0:
        parser.error("rounds, seconds and warmup must be positive")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    versions = [("before", args.before.resolve(strict=True)), ("after", args.after.resolve(strict=True))]
    client = out / "client.exe"
    subprocess.run(["go", "build", "-o", client, Path(__file__).with_name("client.go")],
                   check=True, creationflags=run.HIDDEN)
    for name, path in [*versions, ("client", client)]:
        save(out / "binaries.csv", version=name, sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    with tempfile.TemporaryDirectory() as tmp:
        tls = Path(tmp)
        if any("tls" in name for name in args.cases):
            openssl = shutil.which("openssl") or r"C:\Program Files\Git\usr\bin\openssl.exe"
            subprocess.run([openssl, "req", "-new", "-x509", "-nodes", "-newkey", "ec",
                            "-pkeyopt", "ec_paramgen_curve:P-256", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=DNS:localhost", "-days", "1",
                            "-keyout", "key.pem", "-out", "cert.pem"], check=True, cwd=tls,
                           creationflags=run.HIDDEN)
        for i in range(args.rounds):
            for j, name in enumerate(args.cases):
                # Keep the same origin executable and pool settings for both sides.
                for label, binary in versions[::1 if (i + j) % 2 == 0 else -1]:
                    case = f"{i+1}-{name}-{label}"
                    cert = tls if "tls" in name else None
                    row = dict(scenario=name, round=i+1, version=label)
                    if name.startswith("burst"):
                        result = occupancy(binary, out / case, cert, 512 if cert else 1024)
                        save(out / "occupancy.csv", **row, **result)
                        print(case, result, flush=True)
                        continue
                    with ExitStack() as stack:
                        addr = None
                        if name in ("download", "upload"):
                            _, addr, _ = stack.enter_context(run.server(
                                out / (case + "-origin"), 2, "origin_" + name,
                                binary=versions[0][1], size=6144))
                        result = run.measure(out / case, name, 2, LOAD_CASES[name], 0, args.warmup,
                                             args.seconds, addr, binary=binary, tls=cert,
                                             client_path=client, sample_interval=.05)
                    cpu_us = result["server_cores"] * result["cpu_window_s"] * 1e6 / max(1, result["ok"])
                    payload = 65536 if name == "upload" else result["size"]
                    save(out / "measurements.csv", **row, **result, cpu_us=round(cpu_us, 4),
                         payload_mib_s=round(result["rps"] * payload / 2**20, 3))
                    print(f"{case} {result['rps']:.0f} req/s {cpu_us:.2f} us "
                          f"{result['peak_private_mib']} MiB errors={result['errors']}", flush=True)
                    if result["errors"] or not result["ok"]:
                        raise RuntimeError(f"failed load test {case}")


if __name__ == "__main__":
    main()
