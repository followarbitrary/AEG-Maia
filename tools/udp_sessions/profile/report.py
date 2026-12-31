#!/usr/bin/env python3
"""Join sample.py output to udp_sessions --timeline on CLOCK_MONOTONIC."""

from collections import Counter, defaultdict
from bisect import bisect_right
from pathlib import Path
import re
import statistics
import sys


def read_log(log):
    def rows(prefix):
        for line in log.splitlines():
            if line.startswith(prefix):
                yield {k: int(v) if v.lstrip("-").isdigit() else v
                       for k, v in re.findall(r"(\w+)=([^ ]+)", line)}

    owners = {int(p): int(g) for g, p in re.findall(
        r"spawned generation=(\d+) slot=\d+ pid=(\d+)", log)}
    stages = {r["timeline"]: r for r in rows("timeline=")}
    origins = list(rows("origin="))
    if len(stages) != len(origins) or not stages or "new_backend=ok errors=0" not in log:
        raise ValueError("incomplete benchmark log or missing --timeline")
    for origin in origins:
        g = origin["origin"]
        t = stages[g]
        if t["omitted"] or sum(v == g for v in owners.values()) != (2 if g % 2 == 0 else 3):
            raise ValueError(f"missing measurements or unexpected workers for {g}")
        t.update(origin)
    return stages, owners, list(rows("tail="))


def load(prefix, stages, worst=None):
    # Logs can contain millions of events. Keep only the reload intervals.
    events = []
    count = Counter()
    expected = Counter()
    cpus = set()
    detail = []
    if worst:
        low = stages[worst["tail"]]["start_us"] + worst["start_us"]
        high = low + worst["total_us"]
    starts = [t["command_us"] for t in stages.values()]
    ends = [t["start_us"] + t["observed_us"] + 10_000 for t in stages.values()]
    with open(prefix + ".data") as f:
        kind, pid = f.readline().split()
        client = int(pid)
        if kind != "client" or any(t["client"] != client for t in stages.values()):
            raise ValueError("log and trace have different client PIDs")
        for line in f:
            fields = line.split()
            if fields[0] == "events":
                if fields[1] == "S":
                    cpus.add(int(fields[2]))
                expected[fields[1]] += int(fields[3])
                continue
            kind = fields[0]
            count[kind] += 1
            ts = int(fields[1])
            if worst and low <= ts < high:
                detail.append((ts, kind, int(fields[3])))
            index = bisect_right(starts, ts) - 1
            if index < 0 or ts > ends[index]:
                continue
            cpu, pid = int(fields[2]), int(fields[3])
            if kind == "P":
                tid = int(fields[4])
                if tid == pid:
                    events.append((ts, kind, cpu, pid, fields[5]))
            elif kind == "S":
                events.append((ts, kind, cpu, pid, int(fields[4]), int(fields[5])))
            elif kind == "W":
                events.append((ts, kind, cpu, pid))
    if count != expected or len(count) != 3:
        raise ValueError("capture missing event totals")
    print("events", dict(count))
    if worst:
        detail.sort()
        gaps = [(right[0]-left[0], left, right) for left, right in zip(detail, detail[1:])]
        # The trace covers only this workload. A gap in it cannot establish
        # what other tasks or the host were doing, or why the task stopped.
        print(f"worst={worst['tail']}/{worst['batch']} {worst['stage']} "
              f"events={len(detail)} interior_gap={max(gaps, default=None)}")
    return sorted(events, key=lambda e: e[0]), client, cpus


def runnable(events, tracked):
    # A running task switched out runnable, or a sleeping task successfully
    # woken, waits until it next gets a CPU. Ignore sleep and unknown starts.
    # 0 = runnable, 256 = preempted in the Linux 7.1 sched_switch format.
    ready = {}
    periods = defaultdict(list)
    for ts, kind, cpu, pid, *args in events:
        if kind == "W" and pid in tracked:
            ready[pid] = ts
        elif kind == "S":
            state, following = args
            if pid in tracked:
                if state in (0, 256):
                    ready[pid] = ts
                else:
                    ready.pop(pid, None)
            if following in ready:
                when = ready.pop(following)
                if ts > when:
                    periods[following].append((when, ts, cpu))
    return periods


def category(stack):
    if "ep_clear_and_put" in stack:
        return "ep_clear"
    if "epoll_ctl" in stack:
        if any(fn in stack for fn in ("mutex_spin_on_owner", "__mutex_lock_slowpath",
                                     "mutex_optimistic_spin")):
            return "ctl_slow_lock"
        if "mutex" in stack:
            return "ctl_mutex"
        return "epoll_ctl"
    if "proc_readfd" in stack or "getdents" in stack:
        return "fd_scan"
    if "close_range" in stack:
        return "close_range"
    if "sys_close" in stack:
        return "close"
    if "do_wp_page" in stack or "wp_page_copy" in stack:
        return "cow"
    if "fault" in stack:
        return "fault"
    if "sys_clone" in stack:
        return "fork"
    return "no_kernel_frame" if stack == "user" else "other"


def overlap(intervals, start, end):
    return sum(max(0, min(end, b) - max(start, a)) for a, b, _ in intervals
               if a < end and b > start)


def saturation(events, active, client, cpus):
    """Intervals where every measured CPU scheduled a client or worker.

    Both sides of any switch involving the load process are captured. Don't
    infer that a kernel thread or another process was idle between events.
    Unknown CPUs and the status monitor count as outside the workload.
    """
    scheduled = {}
    intervals = []
    last = None
    for ts, kind, cpu, pid, *args in events:
        if kind != "S":
            continue
        if len(scheduled) == len(cpus) and ts > last:
            intervals.append((last, ts, frozenset(scheduled.values())))
        last = ts
        following = args[1]
        if following in active or following == client:
            scheduled[cpu] = following
        else:
            scheduled.pop(cpu, None)
    return intervals


def old_parallel(events, old, start, end):
    """Wall microseconds with k retiring main threads scheduled in the guest.

    Include only observed switch pairs. A vCPU scheduled by the guest can
    itself be descheduled on the host. This is not CPU consumption.
    """
    scheduled = set()
    times = Counter({n: 0 for n in range(1, len(old)+1)})
    last = start
    for ts, kind, cpu, _, *args in events:
        if kind != "S":
            continue
        if scheduled and last < ts:
            times[len(scheduled)] += min(ts, end) - last
        if ts >= end:
            break
        last = max(ts, start)
        if args[1] in old:
            scheduled.add(cpu)
        else:
            scheduled.discard(cpu)
    return times


def report(prefix):
    stages, owners, tails = read_log(Path(prefix + ".log").read_text())
    events, client, cpus = load(prefix, stages, max(tails, key=lambda r: r["total_us"]))
    groups = defaultdict(Counter)
    waits = Counter()
    parallel = Counter()
    for g, t in stages.items():
        start = t["start_us"]
        cover = start + t["covered_us"]
        pause = cover - t["cover_us"] - t["gate_us"]
        end = start + t["observed_us"]
        subset = [e for e in events if t["command_us"] <= e[0] < end + 10_000]
        active = {pid for pid, gen in owners.items() if gen in (g, g-1)}
        old = {pid for pid in active if owners[pid] == g - 1}
        parallel.update(old_parallel(subset, old, cover, end))
        delays = runnable(subset, active | {client})
        saturated = saturation(subset, active, client, cpus)
        samples = [e for e in subset if e[1] == "P"]
        for ts, _, cpu, pid, stack in samples:
            gen = owners.get(pid)
            if ts < start and pid != client and gen is None:
                role = "preflight_other"
            elif start <= ts < pause and gen == g:
                role = "candidate"
            elif cover <= ts < end and gen == g - 1:
                role = "retiring"
            else:
                continue
            groups[role][category(stack)] += 1
        for tail in tails:
            if tail["tail"] != g or tail["total_us"] <= 2000:
                continue
            phase = tail["stage"]
            if phase not in ("install", "retire"):
                continue
            a = start + tail["start_us"]
            b = a + tail["total_us"]
            server = max((overlap(delays[p], a, b) for p in active
                          if owners[p] == (g if phase == "retire" else g - 1)), default=0)
            driver = overlap(delays[client], a, b)
            rival = g - 1 if phase == "retire" else g
            stacks = Counter(category(stack) for ts, _, _, pid, stack in samples
                             if a <= ts < b and owners.get(pid) == rival)
            # Intersect runnable waits with intervals where *all* measured
            # CPUs scheduled a worker or the load driver and at least one
            # was occupied by the non-serving cohort.
            busy = [(max(lo, a), min(hi, b), pids) for lo, hi, pids in saturated
                    if lo < b and hi > a and any(owners.get(p) == rival for p in pids)]
            waiting = {client} | {p for p in active if owners[p] != rival}
            simultaneous = max(sum(overlap(busy, lo, hi) for lo, hi, _ in delays[p]
                                   if lo < b and hi > a) for p in waiting)
            if simultaneous >= 1000:
                waits[phase, "concurrent"] += 1
            waits[phase, "slow"] += 1
            if max(server, driver) >= 1000:
                waits[phase, "delay"] += 1
            print(f"window={g}/{tail['batch']} {phase} us={b-a} driver_wait={driver} "
                  f"max_reader_wait={server} overlap_us={simultaneous} competing_samples={dict(stacks)}")
    print("timing_us", {k: statistics.median(t[k] for t in stages.values())
                       for k in ("install_us", "gate_us", "observed_us")})
    print("preflight_us", statistics.median(t["start_us"]-t["command_us"] for t in stages.values()))
    print("retire_us", statistics.median(t["observed_us"]-t["covered_us"] for t in stages.values()))
    for role, counter in groups.items():
        print(role, sum(counter.values()), dict(counter))
    print("retiring_parallel_us", dict(sorted(parallel.items())))
    print("wait_ge_1ms", dict(waits))


if __name__ == "__main__":
    report(sys.argv[1])
