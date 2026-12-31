#!/usr/bin/env python3
"""Collect Linux perf CPU-clock callchains and scheduling for one UDP load run.

For an otherwise idle Linux test VM. Run via sudo with the release example
copied to ./maia-udp-prof. The child drops privileges to the invoking user.
Only decoded benchmark events go to stdout. Save stderr as the workload log.
Optional --system adds one guest-wide software clock per CPU. These C rows
go to stderr *after* workload exit. The original S/W/P stream stays intact.
For example, from the directory containing the benchmark binary:

    sudo python3 -I /path/to/sample.py --system 100000 --timeline --reloads=12 \
        >run.data 2>run.log
    python3 -B /path/to/system_report.py run

Do not use --system on a shared host. It includes unrelated guest task IDs
and kernel function names. No task names, user stacks or raw IPs are saved.
No perf tools, kernel settings changes or global tracing instances required.
"""

import bisect
import ctypes
import fcntl
import mmap
import os
from pathlib import Path
import platform
import resource
import struct
import sys

# Linux perf_event_open ABI. Use per-CPU rings so inherited events are sampled.
SYS_PERF = {"aarch64": 241, "x86_64": 298}
CLOCK = 1 << 25
EXCLUDE_CALLCHAIN_USER = 1 << 22
CLOCK_PERIOD_NS = 1_003_009
TIME = 1 << 2
CALLCHAIN = 1 << 5
TID = 1 << 1
RAW = 1 << 10
PERF_RECORD_SAMPLE = 9
TASK = "maia-udp-prof"
PAGE = mmap.PAGESIZE
TRACE = Path("/sys/kernel/tracing/events/sched")


def event(cpu, pid, kind, config, period, fields, flags):
    attr = ctypes.create_string_buffer(112)
    struct.pack_into("=IIQQQQQ", attr, 0, kind, 112, config, period, fields, 0, flags | CLOCK | 1)
    struct.pack_into("=i", attr, 92, 1)  # CLOCK_MONOTONIC
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.syscall(SYS_PERF[platform.machine()], attr, pid, cpu, -1, 8)
    if fd < 0:
        code = ctypes.get_errno()
        raise OSError(code, f"perf_event_open {kind}/{config}: {os.strerror(code)}")
    return fd


def sched(cpu, name, predicate):
    source = TRACE / name
    number = int((source / "id").read_text())
    fmt = (source / "format").read_text()
    # Validate offsets before using the little-endian Linux 64-bit layout.
    offsets = ({"prev_pid": 24, "prev_state": 32, "next_pid": 56}
               if name == "sched_switch" else {"pid": 24})
    for field, offset in offsets.items():
        if f" {field};\toffset:{offset};" not in fmt:
            raise RuntimeError(f"unexpected {name} field layout for {field}")
    fd = event(cpu, -1, 2, number, 1, TIME | RAW, 0)
    fcntl.ioctl(fd, 0x40082406, predicate.encode() + b"\0")  # SET_FILTER
    return fd


def setup(cpu, pid, system=False):
    sw = sched(cpu, "sched_switch", f'prev_comm == "{TASK}" || next_comm == "{TASK}"')
    wake = sched(cpu, "sched_wakeup", f'comm == "{TASK}"')
    # 997 Hz software clock, inherited by workload threads and descendants.
    fields = TID | TIME | CALLCHAIN
    profiler = event(cpu, pid, 1, 0, CLOCK_PERIOD_NS, fields, 2)
    sources = [("S", sw, 64), ("W", wake, 32), ("P", profiler, 8)]
    if system:
        # Keep user-mode *ticks* and idle contexts. Never walk an unrelated
        # process's user stack. This event is independent of inherited P.
        clock = event(cpu, -1, 1, 0, CLOCK_PERIOD_NS, fields, EXCLUDE_CALLCHAIN_USER)
        sources.append(("C", clock, 8))
    return [(cpu, kind, fd, mmap.mmap(fd, PAGE + (mb << 20)))
            for kind, fd, mb in sources]


def symbols():
    names = {}
    with open("/proc/kallsyms") as f:
        for line in f:
            addr, kind, name, *_ = line.split()
            if kind in "Tt" and not name.startswith("__pfx_"):
                names[int(addr, 16)] = name
    keys = sorted(names)
    if len(keys) < 100:
        raise RuntimeError("need readable kernel symbols")
    return lambda ip: names[keys[bisect.bisect_right(keys, ip) - 1]] if ip >= keys[0] else "unknown"


def collect(cpu, kind, fd, ring, lookup):
    # No wrap or concurrent writer: disabled before reading. Refuse to use
    # truncated runs instead of silently dropping a tail of the measurement.
    head, tail = struct.unpack_from("=QQ", ring, 1024)
    if tail or head >= len(ring) - PAGE - 4096:
        raise RuntimeError(f"ring full on CPU {cpu}, {kind}. Reduce reload count")
    offset = PAGE
    rows = 0
    while offset < PAGE + head:
        rec, misc, size = struct.unpack_from("=IHH", ring, offset)
        if size < 8 or offset + size > PAGE + head or rec in (2, 5, 13):
            raise RuntimeError(f"lost or throttled samples: {rec}, cpu={cpu}, ring={kind}")
        start = offset + 8
        offset += size
        if rec != PERF_RECORD_SAMPLE:
            continue
        rows += 1
        if kind in ("P", "C"):
            if size < 32:
                raise RuntimeError(f"short clock sample on CPU {cpu}")
            pid, tid, ts, n = struct.unpack_from("=IIQQ", ring, start)
            if size != 32 + 8 * n:
                raise RuntimeError(f"invalid callchain length on CPU {cpu}")
            ips = struct.unpack_from(f"={n}Q", ring, start + 24)
            stack = [lookup(ip) for ip in ips if 1 << 63 <= ip < (1 << 64) - 4096]
            if kind == "P":
                print("P", ts // 1000, cpu, pid, tid, ",".join(stack) or "user")
            else:
                # PERF_RECORD_MISC_CPUMODE_MASK. PID 0 is the interrupted
                # idle context, which can itself be processing interrupts.
                mode = "idle" if pid == 0 else {1: "kernel", 2: "user"}.get(misc & 7, "other")
                print("C", ts // 1000, cpu, pid, tid, mode, ",".join(stack) or "-", file=sys.stderr)
        else:
            ts = struct.unpack_from("=Q", ring, start)[0] // 1000
            raw = start + 12
            pid = struct.unpack_from("=i", ring, raw + 24)[0]
            if kind == "S":
                state, following = struct.unpack_from("=q16xi", ring, raw + 32)
                print("S", ts, cpu, pid, state, following)
            else:
                print("W", ts, cpu, pid)
    if rows == 0:
        raise RuntimeError(f"no samples for {kind} on CPU {cpu}")
    print("events", kind, cpu, rows, head, file=sys.stderr if kind == "C" else sys.stdout)
    ring.close()
    os.close(fd)


def run(args):
    system = "--system" in args
    if system:
        args = [arg for arg in args if arg != "--system"]
    if sys.byteorder != "little" or platform.machine() not in SYS_PERF:
        raise RuntimeError("requires Linux arm64 or x86_64")
    user = int(os.environ["SUDO_UID"])
    group = int(os.environ["SUDO_GID"])
    if not user or not Path(TASK).is_file():
        raise RuntimeError("run via sudo from a non-root account with ./maia-udp-prof")
    cpus = sorted(os.sched_getaffinity(0))
    if system and len(cpus) != os.cpu_count():
        raise RuntimeError("--system requires affinity to all online guest CPUs")
    if len(cpus) > 8:
        raise RuntimeError("use a dedicated VM with at most eight CPUs (104 or 112 MiB per CPU)")
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(write)
        os.dup2(2, 1)
        os.setgroups([])
        os.setgid(group)
        os.setuid(user)
        _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 131072), hard))
        if os.read(read, 1) == b"x":
            os.close(read)
            os.execv("./" + TASK, [TASK, *args])
        os._exit(1)
    os.close(read)
    try:
        lookup = symbols()
        rings = [r for cpu in cpus for r in setup(cpu, pid, system)]
        for _, _, fd, _ in rings:
            fcntl.ioctl(fd, 0x2400, 0)
        os.write(write, b"x")
    finally:
        os.close(write)
    _, status = os.waitpid(pid, 0)
    for _, _, fd, _ in rings:
        fcntl.ioctl(fd, 0x2401, 0)
    if status:
        raise RuntimeError(f"workload failed: {status}")
    print("client", pid)
    if system:
        print(f"\nsystem client={pid} period_ns={CLOCK_PERIOD_NS} cpus={len(cpus)}", file=sys.stderr)
    for r in rings:
        collect(*r, lookup)


if __name__ == "__main__":
    run(sys.argv[1:])
