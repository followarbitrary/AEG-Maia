"""Optional Linux HTTP diagnostics. Never compare profiled timings with plain runs."""
from contextlib import contextmanager
import shutil
import signal
import subprocess as sp
import time


def collect(work, pids, output):
    files = {path.name for path in work.glob("allocs-*")}
    if output is None:
        if files:
            raise RuntimeError("server has an allocation probe, use --heap-dir")
        return
    if files != {f"allocs-{pid}" for pid in pids} or any(not (work / f).stat().st_size for f in files):
        raise RuntimeError("missing or unexpected worker heap profile")
    output.mkdir(parents=True)
    for name in files:
        shutil.copyfile(work / name, output / name)


@contextmanager
def perf(output, pids):
    output.mkdir(parents=True)
    path = output / "perf.data"
    proc = sp.Popen(["perf", "record", "-F", "997", "-e", "task-clock:u", "-g",
                     "--no-buildid", "--no-buildid-cache", "-p", ",".join(pids),
                     "-o", str(path)], stdin=sp.DEVNULL)
    try:
        # Allow attachment before the load barrier. No measurements from
        # this diagnostic path are used for throughput or latency comparisons.
        time.sleep(.12)
        if proc.poll() is not None:
            raise RuntimeError("perf exited before load started")
        yield
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
        try:
            code = proc.wait(timeout=10)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
    if code not in (0, -signal.SIGINT, 128 + signal.SIGINT) or not path.stat().st_size:
        raise RuntimeError(f"perf record failed ({code})")
    samples = sp.check_output(["perf", "script", "-i", str(path), "-F", "pid"])
    if not set(pids).issubset(samples.decode().split()):
        raise RuntimeError("missing perf samples for one or more workers")
