"""Local HTTP/1.1 benchmarks for the assembled Windows Release runtime (Python 3.10+, Go)."""
import argparse
import csv
import ctypes as ct
import json
import re
import socket
import subprocess as sp
import time
from contextlib import contextmanager
from pathlib import Path

from maia_config import write_http_config

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "target/assembled/default/target/release/aeg-maia.exe"
BENCH = ROOT / "target/windows-bench"
CLIENT = BENCH / "client.exe"
HIDDEN = sp.CREATE_NO_WINDOW
U32, U64, SIZE = ct.c_uint32, ct.c_uint64, ct.c_size_t
HANDLE = ct.c_void_p
kernel = ct.WinDLL("kernel32", use_last_error=True)


class Memory(ct.Structure):
    _fields_ = [("cb", U32), ("faults", U32)] + [
        (field, SIZE) for field in ("peak", "ws", "pq", "q", "pnp", "np", "pf", "ppf", "private")
    ]


def checked(result):
    if not result:
        raise ct.WinError(ct.get_last_error())


def system_times():
    idle, k, u = U64(), U64(), U64()
    checked(kernel.GetSystemTimes(ct.byref(idle), ct.byref(k), ct.byref(u)))
    return idle.value, k.value + u.value


class Meter:
    """Keep process handles: exit does not erase the final process CPU time."""
    def __init__(self, pid):
        kernel.OpenProcess.restype = HANDLE
        self.h = HANDLE(kernel.OpenProcess(0x100410, False, pid))
        checked(self.h)

    def cpu(self):
        start, end, k, u = U64(), U64(), U64(), U64()
        checked(kernel.GetProcessTimes(self.h, ct.byref(start), ct.byref(end), ct.byref(k), ct.byref(u)))
        return (k.value + u.value) / 1e7

    def memory(self):
        mem, count = Memory(), U32()
        if not kernel.K32GetProcessMemoryInfo(self.h, ct.byref(mem), ct.sizeof(mem)):
            if kernel.WaitForSingleObject(self.h, 0) == 0:
                return 0, 0, 0
            raise ct.WinError(ct.get_last_error())
        kernel.GetProcessHandleCount(self.h, ct.byref(count))
        return mem.ws, mem.private, count.value

    def close(self):
        kernel.CloseHandle(self.h)


def established(addr):
    # Native IPv4 TCP table. Count only the server end of our own connections.
    size = U32(128 * 1024)
    port = socket.htons(int(addr.split(":")[1]))
    address = int.from_bytes(socket.inet_aton("127.0.0.1"), "little")
    for _ in range(4):
        table = (U32 * ((size.value + 3) // 4))()
        status = ct.windll.iphlpapi.GetTcpTable(table, ct.byref(size), False)
        if status == 122:  # ERROR_INSUFFICIENT_BUFFER
            continue
        if status:
            raise ct.WinError(status)
        # MIB_TCPTABLE starts with a count, followed by five DWORDs per row.
        return sum(table[i] == 5 and table[i+1] == address and table[i+2] == port
                   for i in range(1, 1 + 5 * table[0], 5))
    raise RuntimeError("TCP table changed too rapidly to sample")


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


@contextmanager
def server(folder, workers, scenario, upstream=None, *, binary=BINARY, size=2, tls=None):
    folder.mkdir(parents=True, exist_ok=False)
    addr = address()
    config = f"""[process]
workers = {workers}
startup_timeout_ms = 10000
drain_timeout_ms = 5000

[modules.http]
listen = ["{addr}"]
access_log = false
max_connections = 2048
max_connections_per_ip = {64 if scenario == "limit" else 0}
keep_alive = true
keep_alive_max_requests = 0

[[modules.http.routes]]
path = "/ok"
body = "ok"
"""
    if tls:
        config += f"""
[modules.http.tls]
certificate = '{tls.as_posix()}/cert.pem'
private_key = '{tls.as_posix()}/key.pem'
"""
    if scenario in ("static", "static_check", "file8m"):
        (folder / "public").mkdir()
        (folder / "public/data.bin").write_bytes(b"x" * (8 * 1024**2 if scenario == "file8m" else 65536))
        config += """
[[modules.http.routes]]
path = "/data.bin"
static_root = "public"
"""
    if scenario in ("proxy", "pool", "proxy_control", "download", "upload"):
        # Preserve the original experiment across changes to the server default.
        idle = {"pool": 256, "download": 128, "upload": 128}.get(scenario, 32)
        config = config.replace("[modules.http]", f"[modules.http]\nproxy_pool_max_idle = {idle}")
        config += f"""
[[modules.http.routes]]
path = "/proxy"
proxy_pass = "{upstream}"
"""
    if scenario == "upload":
        config += 'method = "POST"\n'
    if scenario == "origin":
        config += """
[[modules.http.routes]]
path = "/proxy"
body = "ok"
"""
    if scenario == "origin_download":
        config += f'\n[[modules.http.routes]]\npath="/proxy"\nbody="{"x" * size}"\n'
    if scenario == "origin_upload":
        config += '\n[[modules.http.routes]]\npath="/proxy"\nmethod="POST"\nbody="ok"\n'
    write_http_config(folder, binary, config)
    log = folder / "server.log"
    with log.open("wb") as out:
        proc = sp.Popen([binary, "run"], cwd=folder, stderr=out, creationflags=HIDDEN)
        try:
            deadline = time.monotonic() + 15
            while "master: active generation=1" not in log.read_text(errors="replace"):
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(log.read_text(errors="replace"))
                time.sleep(.02)
            yield proc, addr, log
        finally:
            if proc.poll() is None:
                try:
                    sp.run([binary, "-s", "stop"], cwd=folder, check=True, timeout=5, creationflags=HIDDEN)
                    proc.wait(timeout=12)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
            if proc.returncode != 0:
                raise RuntimeError(log.read_text(errors="replace"))


def measure(folder, scenario, workers, conc, rate, warmup, duration, upstream=None, *,
            binary=BINARY, tls=None, client_path=CLIENT, sample_interval=.2):
    path, size = "/ok", 2
    if scenario in ("static", "static_check"):
        path, size = "/data.bin", 65536
    if scenario in ("proxy", "pool", "proxy_control", "download", "upload"):
        path = "/proxy"
    if scenario == "file8m":
        path, size = "/data.bin", 8 * 1024**2
    if scenario == "download":
        size = 6144
    with server(folder, workers, scenario, upstream, binary=binary, tls=tls) as (master, addr, log):
        args = [client_path, "-addr", addr, "-path", path, "-size", str(size),
                "-c", str(conc), "-warmup", f"{warmup}s", "-duration", f"{duration}s",
                "-rate", str(rate)]
        if scenario == "upload":
            args += ["-upload", "65536"]
        if tls:
            args += ["-ca", str(tls / "cert.pem")]
        if scenario == "ramp":
            args += ["-ramp", "3s"]
        if scenario == "delay":
            args += ["-retry-delay", "25ms"]
        if scenario == "short":
            args += ["-close"]
        if scenario in ("reload", "soak", "burst", "ramp", "delay", "longwarm"):
            args += ["-series", str(folder / "traffic.csv")]
        client = sp.Popen(args, stdout=sp.PIPE, stderr=sp.PIPE, text=True, creationflags=HIDDEN)
        meters = {}
        try:
            line = client.stderr.readline().strip()
            if line != "READY":
                raise RuntimeError(f"client: {line} {client.stderr.read()}\n{log.read_text(errors='replace')}")
            start = time.perf_counter()
            sys_start = system_times()
            load = Meter(client.pid)
            meters[master.pid] = Meter(master.pid)
            def discover():
                text = log.read_text(errors="replace")
                for pid in map(int, re.findall(r"master: spawned generation=\d+ slot=\d+ pid=(\d+)", text)):
                    if pid not in meters:
                        meters[pid] = Meter(pid)
                return text
            discover()
            assert len(meters) == workers + 1, "worker count mismatch"
            initial = {pid: m.cpu() for pid, m in meters.items()}
            initial_load = load.cpu()
            samples, reloads, connections = [], [], []
            with (folder / "resources.csv").open("w", newline="") as data:
                writer = csv.writer(data)
                writer.writerow(["t", "ws_mib", "private_mib", "handles", "server_cpu_s", "client_cpu_s"])
                while True:
                    now = time.perf_counter() - start
                    if scenario in ("burst", "ramp", "delay", "longwarm") and now >= len(connections) and now < duration:
                        connections.append((round(now, 3), established(addr)))
                    if scenario == "reload":
                        discover()
                        if len(reloads) < 2 and now >= (len(reloads) + 1) * duration / 3:
                            sp.run([binary, "-s", "reload"], cwd=folder, timeout=4, check=True, creationflags=HIDDEN)
                            reloads.append(now)
                    ws, private, handles = map(sum, zip(*(m.memory() for m in meters.values())))
                    samples.append((ws / 2**20, private / 2**20, handles))
                    used = [m.cpu() - initial.get(pid, 0) for pid, m in meters.items()]
                    writer.writerow([round(now, 4), *samples[-1], sum(used), load.cpu() - initial_load])
                    if now >= duration or client.poll() is not None:
                        break
                    time.sleep(min(sample_interval, duration - now))
            end = time.perf_counter()
            sys_end = system_times()
            load_cpu = load.cpu() - initial_load
            stdout, stderr = client.communicate(timeout=12)
            if client.returncode or "DONE" not in stderr:
                raise RuntimeError(f"{stdout}\n{stderr}")
            stats = json.loads(stdout)
            (folder / "client.json").write_text(stdout, encoding="utf8")
            if connections:
                with (folder / "connections.csv").open("w", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(["t", "established"])
                    writer.writerows(connections)
            log_text = log.read_text(errors="replace")
            if scenario == "reload" and "master: active generation=3" not in log_text:
                raise RuntimeError(log_text)
            if master.poll() is not None or re.search("restart scheduled|channel failure|panicked", log_text):
                raise RuntimeError(log_text)
        finally:
            if client.poll() is None:
                client.kill()
                client.wait()
            if "load" in locals():
                load.close()
            for meter in meters.values():
                meter.close()
    elapsed = end - start
    ok, secs = stats["ok"], stats["seconds"]
    result = dict(workers=workers, concurrency=conc, rate=rate, size=size, warmup_s=warmup)
    for key in "seconds ok errors status503 io_errors bad bytes p50_us p95_us p99_us max_us connects".split():
        result[key] = stats[key]
    result.update(rps=round(ok / secs, 2), mib_s=round(stats["bytes"] / secs / 2**20, 3),
                  server_cores=round(sum(used) / elapsed, 3), client_cores=round(load_cpu / elapsed, 3),
                  system_cpu_pct=round(100 * (1 - (sys_end[0] - sys_start[0]) / (sys_end[1] - sys_start[1])), 2),
                  peak_ws_mib=round(max(s[0] for s in samples), 2), peak_private_mib=round(max(s[1] for s in samples), 2),
                  handles_peak=max(s[2] for s in samples), cpu_window_s=round(elapsed, 4),
                  worker_cores=" ".join(f"{u / elapsed:.3f}" for u in used[1:]),
                  skipped=stats.get("skipped", 0), incomplete=stats.get("incomplete", 0),
                  reload_at_s=" ".join(f"{t:.2f}" for t in reloads))
    return result


def plan(group):
    # Rotate launch order to reduce the effect of gradual temperature changes.
    if group == "main":
        points = [(w, c) for c in (16, 64, 256, 512) for w in (1, 2, 4, 8)]
        points.extend([(2, 1), (2, 1024)])
        for i, order in enumerate((points, points[::-1], points[::2] + points[1::2]), 1):
            for w, c in order:
                yield "http", i, w, c, 0, 1, 5
    elif group == "mixed":
        for i in range(1, 4):
            for name in ("static", "proxy"):
                for c in (16, 128):
                    yield name, i, 2, c, 0, 1, 5
    elif group == "control":
        for i in range(1, 4):
            yield "proxy_control", i, 2, 128, 0, 1, 5
        yield "longwarm", 1, 2, 1024, 0, 5, 5
        yield "delay", 1, 2, 1024, 0, 1, 5
    elif group == "followup":
        for i in range(1, 4):
            yield "pool", i, 2, 128, 0, 1, 5
        yield "static_check", 1, 2, 128, 0, 1, 10
        yield "reload", 2, 2, 128, 0, 2, 30
    elif group == "diagnose":
        for w, c in [(2, 1024), (8, 512)]:
            yield "burst", 1, w, c, 0, 1, 5
        for w, c in [(2, 512), (2, 1024), (8, 512)]:
            yield "ramp", 1, w, c, 0, 5, 5
    elif group == "paced":
        for rate in (10000, 30000, 60000, 90000, 120000, 150000):
            yield "paced", 1, 2, 128, rate, 1, 5
    elif group == "steady":
        yield "soak", 1, 2, 128, 0, 2, 60
        yield "reload", 1, 2, 128, 0, 2, 30
    elif group == "limits":
        # Bound churn on a machine sharing ephemeral TCP ports with the user.
        yield "limit", 1, 2, 128, 512, 1, 5
        yield "short", 1, 2, 32, 750, 1, 5
    elif group == "smoke":
        for name in ("http", "proxy", "static", "reload"):
            yield name, 1, 2, 8, 0, 1, 3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=("main", "mixed", "steady", "limits", "paced", "diagnose", "followup", "control", "smoke"))
    parser.add_argument("--out", type=Path, default=BENCH / "measurements")
    opt = parser.parse_args()
    opt.out = opt.out.resolve()
    opt.out.mkdir(parents=True, exist_ok=True)
    destination = opt.out / "results.csv"
    for name, repeat, w, c, rate, warmup, seconds in plan(opt.group):
        case = f"{name}-w{w}-c{c}-r{rate}-{repeat}"
        folder = opt.out / case
        args = (folder, name, w, c, rate, warmup, seconds)
        if name in ("proxy", "pool", "proxy_control"):
            with server(opt.out / (case + "-origin"), 2, "origin") as (_, addr, _):
                result = measure(*args, upstream=addr)
        else:
            result = measure(*args)
        row = dict(scenario=name, round=repeat, **result)
        with destination.open("a", encoding="utf8", newline="") as f:
            writer = csv.DictWriter(f, list(row))
            if f.tell() == 0:
                writer.writeheader()
            writer.writerow(row)
        print(f"{case} {row['rps']:.0f} rps p99={row['p99_us']} us "
              f"CPU={row['server_cores']:.2f} cores, errors={row['errors']}", flush=True)


if __name__ == "__main__":
    main()
