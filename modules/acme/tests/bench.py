"""Run the same loopback requests and full handshakes for four Linux builds."""
import hashlib
import os
from pathlib import Path
import shutil
import socket
import subprocess as sp
import sys
import tempfile
import time

CONFIG = """
[process]
workers = 1
[memory]
region_bytes = 8388608
[modules.http]
listen = [
    { address = "127.0.0.1:18080", versions = ["v1"], tls = false },
    { address = "127.0.0.1:18443", versions = ["v1", "v2", "v3"], tls = true },
]
allowed_hosts = ["bench.test"]
access_log = false
max_connections = 1024
max_connections_per_ip = 1024
max_streams_per_sec = 524288
max_control_frames_per_sec = 524288
max_frames_per_sec = 524288
[modules.http.tls]
certificate = "cert.pem"
private_key = "key.pem"
server_names = ["bench.test"]
[[modules.http.routes]]
path = "/"
match_type = "prefix"
body = "ok"
"""
DIRECTORY = "https://127.0.0.1:19443/directory"
ACME = f"""
[modules.acme]
directory = "{DIRECTORY}"
ca_file = "cert.pem"
state_dir = "state"
accept_terms = true
[[modules.acme.certificates]]
name = "site"
domains = ["bench.test"]
"""
ORDER = [
    ("base", "https", "acme", "old"),
    ("https", "old", "base", "acme"),
    ("old", "acme", "https", "base"),
    ("acme", "base", "old", "https"),
]


def configure():
    sp.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
            "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", "key.pem",
            "-out", "cert.pem", "-days", "90", "-subj", "/CN=bench.test",
            "-addext", "basicConstraints=critical,CA:FALSE",
            "-addext", "subjectAltName=DNS:bench.test",
            "-addext", "keyUsage=digitalSignature",
            "-addext", "extendedKeyUsage=serverAuth"], check=True)
    Path("state").mkdir(mode=0o700)
    key = hashlib.sha256(f"{DIRECTORY}\nsite\nbench.test".encode()).hexdigest()
    serial = hashlib.sha256(Path("cert.pem").read_bytes()).hexdigest()
    Path(f"state/order-{key}.current").write_text(serial)
    shutil.copy("cert.pem", f"state/chain-{serial}.pem")
    shutil.copy("key.pem", f"state/key-{serial}.pem")


def measure(index, name, duration):
    config = CONFIG
    if name in ("acme", "old"):
        config = config.replace("cert.pem", "provider://acme/site").replace(
            "key.pem", "provider://acme/site") + ACME
    Path("maia.toml").write_text(config)
    with open("server.log", "w") as output:
        server = sp.Popen(["taskset", "-c", "0", f"./{name}", "run", "-c", "maia.toml"],
                          stdout=output, stderr=sp.STDOUT)
    try:
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError("startup failed")
            try:
                socket.create_connection(("127.0.0.1", 18080), timeout=1).close()
                break
            except OSError:
                time.sleep(0.05)
        raw = sp.check_output(["taskset", "-c", "2,3", "./probe", duration],
                              env=dict(os.environ, GOMAXPROCS="2"), text=True)
        # Skip the warmup preceding each timed measurement.
        for row in raw.splitlines()[1::2]:
            print(f"{index},{name},{row}", flush=True)
    except Exception:
        print(Path("server.log").read_text()[-1800:], file=sys.stderr)
        raise
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=20)


def main():
    source = Path(sys.argv[1]).resolve()
    duration = sys.argv[2] if len(sys.argv) > 2 else "2s"
    with tempfile.TemporaryDirectory() as work:
        os.chdir(work)
        os.umask(0o077)
        for name in (*ORDER[0], "probe"):
            shutil.copy(source / name, name)
        configure()
        print("round,build,mode,count,ops_sec,p50_us,p99_us", flush=True)
        for index, names in enumerate(ORDER, 1):
            for name in names:
                measure(index, name, duration)
            if duration == "100ms":
                break


if __name__ == "__main__":
    main()
