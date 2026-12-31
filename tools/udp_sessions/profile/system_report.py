#!/usr/bin/env python3
"""Inspect slow windows from sample.py --system, including post-retirement live traffic.

Run unprivileged: python3 -B system_report.py RUN [--stage live] [--top 5]
Or select an absolute guest CLOCK_MONOTONIC interval with --window START_US END_US.
C is an independent sampling clock, not a histogram of time spent in a state.
An interval with no C events is unobserved, not evidence for idle or host
descheduling. Compare it to separately aligned host observations.
"""

from argparse import ArgumentParser
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path

from report import read_log


def widest(points, start, end):
    """Longest silence between sorted timestamps, clipped to both window edges."""
    previous = start
    best = start, start
    for t in points:
        if t - previous > best[1] - best[0]:
            best = previous, t
        previous = t
    return (previous, end) if end - previous > best[1] - best[0] else best


def classify(mode, stack):
    # IRQ work can interrupt idle threads, too. Keep interrupted context
    # separate from what the top of its stack is actually executing.
    # Raising an IRQ is not evidence that its handler ran on this CPU.
    if any(fn in stack for fn in ("__do_softirq", "handle_softirqs", "net_rx_action",
                                  "__napi_poll", "run_ksoftirqd", "run_timer_softirq")):
        return "softirq"
    if any(fn in stack for fn in ("do_wp_page", "wp_page_copy", "do_cow_fault", "cow_user_page")):
        return "cow"
    if any(fn in stack for fn in ("page_fault", "handle_mm_fault", "do_translation_fault",
                                  "filemap_fault", "do_anonymous_page", "do_swap_page")):
        return "fault"
    if any(fn in stack for fn in ("kswapd", "shrink_node", "try_to_free_pages", "compact_zone")):
        return "reclaim"
    if any(fn in stack for fn in ("handle_irq_event", "gic_handle_irq", "handle_percpu_devid_irq")):
        return "irq"
    return mode


def summary(fields, expected):
    _, kind, cpu, n, size = fields
    key = kind, int(cpu)
    if key in expected or int(n) <= 0 or int(size) <= 0:
        raise ValueError("duplicate or empty event totals")
    expected[key] = int(n)


def load_log(prefix, expected, counts):
    log = []
    samples = []
    header = None
    with open(prefix + ".log") as stream:
        for line in stream:
            if line.startswith("C "):
                _, ts, cpu, pid, tid, mode, stack = line.split()
                if mode not in {"user", "kernel", "idle", "other"}:
                    raise ValueError("unexpected clock mode")
                samples.append((int(ts), int(cpu), int(pid), int(tid), mode, stack))
                counts["C", int(cpu)] += 1
            elif line.startswith("events C "):
                summary(line.split(), expected)
            elif line.startswith("system client="):
                if header is not None:
                    raise ValueError("duplicate system capture")
                header = dict(pair.split("=") for pair in line.split()[1:])
            else:
                log.append(line)
    if not samples:
        raise ValueError("missing C events, collect with sample.py --system")
    stages, owners, tails = read_log("".join(log))
    return stages, owners, tails, sorted(samples), header


def workload(prefix, windows, stages, owners, clocks, expected, counts, header):
    # Retain S/W/P only inside requested windows. Live batches may run
    # hundreds of milliseconds beyond the reload's observed_us endpoint.
    spans = sorted((start, end) for start, end, _ in windows)
    starts, ends = [], []
    for start, end in spans:
        starts.append(start)
        ends.append(max(end, ends[-1] if ends else end))
    events = []
    with open(prefix + ".data") as stream:
        kind, pid = stream.readline().split()
        client = int(pid)
        if kind != "client" or any(s["client"] != client for s in stages.values()):
            raise ValueError("log and workload have different clients")
        pids = set(owners) | {client}
        tids = set(pids)
        for line in stream:
            fields = line.split()
            if fields[0] == "events":
                summary(fields, expected)
                continue
            kind = fields[0]
            ts, cpu, pid = map(int, fields[1:4])
            counts[kind, cpu] += 1
            if kind == "P":
                pids.add(pid)
                tids.add(int(fields[4]))
            i = bisect_right(starts, ts) - 1
            if i >= 0 and ts < ends[i]:
                state, following = map(int, fields[4:]) if kind == "S" else (None, None)
                events.append((ts, kind, cpu, pid, state, following))
    cpus = {cpu for kind, cpu in expected if kind == "C"}
    if not cpus or counts != expected or set(counts) != {(k, c) for k in "SWPC" for c in cpus}:
        raise ValueError("incomplete or mismatched event totals")
    if header is not None and (int(header["client"]) != client or int(header["cpus"]) != len(cpus)):
        raise ValueError("system clock header does not match workload")
    tids.update(tid for _, _, pid, tid, _, _ in clocks if pid in pids)
    outside = {tid for _, _, pid, tid, _, _ in clocks if pid and pid not in pids} - tids
    return sorted(events), pids, tids, outside, cpus


def display(samples, cpus, pids, start, end, label):
    ticks = [r for r in samples if start <= r[0] < end]
    contexts = Counter()
    kernel = Counter()
    other = Counter()
    per_cpu = defaultdict(list)
    per_context, per_stack = defaultdict(Counter), defaultdict(Counter)
    for ts, cpu, pid, _, mode, stack in ticks:
        per_cpu[cpu].append(ts)
        context = "workload" if pid in pids else "outside" if pid else "idle_context"
        category = classify(mode, stack)
        per_context[cpu][context] += 1
        per_stack[cpu][category] += 1
        contexts[context] += 1
        kernel[category] += 1
        if pid and pid not in pids:
            other[pid] += 1
    left, right = widest((r[0] for r in ticks), start, end)
    print(f"  {label} start_us={start} end_us={end} ticks={len(ticks)} "
          f"system_gap_us={right-left} gap_from_us={left} gap_to_us={right} "
          f"contexts={dict(contexts)} stacks={dict(kernel)} outside_pids={other.most_common(5)}")
    for cpu in sorted(cpus):
        left, right = widest(per_cpu[cpu], start, end)
        print(f"    cpu={cpu} ticks={len(per_cpu[cpu])} gap_us={right-left} "
              f"gap_from_us={left} gap_to_us={right} "
              f"contexts={dict(per_context[cpu])} stacks={dict(per_stack[cpu])}")


def report(prefix, top=5, stage=None, window=None):
    expected, counts = {}, Counter()
    stages, owners, tails, samples, header = load_log(prefix, expected, counts)
    if window:
        windows = [(*window, {"stage": "manual"})]
    else:
        rows = sorted((r for r in tails if not stage or r["stage"] == stage),
                      key=lambda r: r["total_us"], reverse=True)
        windows = []
        for row in rows[:top]:
            start = stages[row["tail"]]["start_us"] + row["start_us"]
            windows.append((start, start + row["total_us"], row))
    if not windows or any(start >= end for start, end, _ in windows):
        raise ValueError("no matching valid windows")
    events, pids, tids, outside, cpus = workload(
        prefix, windows, stages, owners, samples, expected, counts, header)
    print("C samples per CPU", {c: counts["C", c] for c in sorted(cpus)})
    for start, end, row in windows:
        subset = [r for r in events if start <= r[0] < end]
        stamps = [r[0] for r in subset]
        left, right = widest(stamps, start, end)
        interior = max((b - a for a, b in zip(stamps, stamps[1:])), default=0)
        # Only count switches to a TID also seen in the independent clock.
        # 'outside' means absent from known workload PIDs and inherited P
        # samples. An unobserved short-lived benchmark helper is ambiguous.
        switched = Counter(state for _, kind, _, prev, state, following in subset
                           if kind == "S" and prev in tids and following in outside)
        print(f"window generation={row.get('tail')} batch={row.get('batch')} stage={row['stage']} "
              f"start_us={start} end_us={end} total_us={end-start} cpu_us={row.get('cpu_us')} "
              f"workload_events={len(stamps)} workload_gap_us={right-left} "
              f"interior_gap_us={interior} preempt_outside={switched[256]} "
              f"runnable_outside={switched[0]}")
        display(samples, cpus, pids, start, end, "whole")
        if right > left and (left, right) != (start, end):
            display(samples, cpus, pids, left, right, "workload_gap")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("prefix", help="read PREFIX.log and PREFIX.data")
    parser.add_argument("--top", type=int, default=5, help="report the N slowest retained windows")
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--stage", help="limit to one phase, for example live")
    choice.add_argument("--window", type=int, nargs=2, metavar=("START_US", "END_US"))
    args = parser.parse_args()
    if args.top < 1:
        parser.error("--top must be positive")
    report(args.prefix, args.top, args.stage, args.window)
