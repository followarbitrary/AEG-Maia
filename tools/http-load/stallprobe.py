"""Linux wake-up probe. Each allowed CPU gets one ordinary, pinned process."""

import argparse
import contextlib
import json
import math
import multiprocessing
import os
import time

PERIOD_NS = 1_000_000


def _watch(cpu, stop, pipe):
    os.sched_setaffinity(0, {cpu})
    if os.sched_getaffinity(0) != {cpu}:
        raise RuntimeError(f"cannot bind to CPU {cpu}")
    intervals = []
    samples = 0
    start = time.process_time_ns()
    first = previous = time.monotonic_ns()
    pipe.send("ready")
    while not stop.value:
        time.sleep(PERIOD_NS / 1e9)
        now = time.monotonic_ns()
        due = previous + PERIOD_NS
        if now - due >= PERIOD_NS:
            intervals.append((due, now))
        previous = now
        samples += 1
    pipe.send(dict(samples=samples, cpu_us=(time.process_time_ns() - start) / 1000,
                   first_ns=first, last_ns=previous,
                   intervals=intervals))


def _offset():
    # Use the tightest bracket in case the runner was preempted between reads.
    samples = []
    for _ in range(8):
        before = time.monotonic_ns()
        wall = time.time_ns()
        after = time.monotonic_ns()
        samples.append((after - before, wall - (before + after) // 2))
    return min(samples)[1]


@contextlib.contextmanager
def monitor():
    ctx = multiprocessing.get_context("fork")
    stop = ctx.RawValue("b", 0)
    workers = {}
    try:
        for cpu in sorted(os.sched_getaffinity(0)):
            reader, writer = ctx.Pipe(duplex=False)
            proc = ctx.Process(target=_watch, args=(cpu, stop, writer), daemon=True)
            proc.start()
            writer.close()
            workers[cpu] = proc, reader
        for cpu, (_, reader) in workers.items():
            if not reader.poll(5) or reader.recv() != "ready":
                raise RuntimeError(f"CPU {cpu} probe not ready")
        raw = dict(offset_ns=_offset(), cpus={})
        yield raw
        stop.value = 1
        raw["offset_shift_us"] = (_offset() - raw["offset_ns"]) / 1000
        for cpu, (_, reader) in workers.items():
            if not reader.poll(5):
                raise RuntimeError(f"CPU {cpu} probe did not finish")
            raw["cpus"][cpu] = reader.recv()
    finally:
        stop.value = 1
        for proc, reader in workers.values():
            reader.close()
            proc.join(1)
            if proc.is_alive():
                proc.kill()
                proc.join()


def peak(spans):
    """Longest interval at peak overlap of half-open, per-ID serial intervals."""
    edges = []
    for start, end, key in spans:
        edges.extend(((start, 1, key), (end, -1, key)))
    active = set()
    best = {"count": 0}
    longest = 0
    previous = None
    for at, change, key in sorted(edges):
        if active and at > previous:
            length = at - previous
            if (len(active), length) > (best["count"], longest):
                best = dict(count=len(active), start_us=previous, end_us=at, ids=sorted(active))
                longest = length
        if change < 0:
            active.remove(key)
        else:
            active.add(key)
        previous = at
    return best


def _late_duration(changes, threshold):
    """Wall time at or above a CPU count, even when CPU identities change."""
    active = total = longest = 0
    for at, delta in changes:
        if active < threshold <= active + delta:
            start = at
        elif active >= threshold > active + delta:
            total += at - start
            longest = max(longest, at - start)
        active += delta
    return dict(total_us=total / 1000, longest_us=longest / 1000)


def _max_request_late(cpus, start, end):
    """Intersect the actual request with late probe intervals."""
    if not cpus:
        return dict(unavailable="no CPU probes")
    incomplete = [cpu for cpu, stats in cpus.items()
                  if not stats["samples"] or "first_ns" not in stats or "last_ns" not in stats
                  or stats["first_ns"] > start or stats["last_ns"] < end]
    if incomplete:
        return dict(unavailable="incomplete probe coverage", incomplete_cpus=incomplete)

    # Each pinned probe emits disjoint intervals. Group simultaneous starts
    # and ends before testing thresholds so a handoff does not split a run.
    deltas = {}
    for stats in cpus.values():
        for due, wake in stats["intervals"]:
            left, right = max(due, start), min(wake, end)
            if left < right:
                deltas[left] = deltas.get(left, 0) + 1
                deltas[right] = deltas.get(right, 0) - 1
    changes = sorted(deltas.items())
    result = dict(all_cpus=_late_duration(changes, len(cpus)))
    if len(cpus) >= 2:
        result["at_least_two"] = _late_duration(changes, 2)
    return result


def report(raw, sample, origin_ns=None):
    begin = sample["start_unix_ns"] - raw["offset_ns"]
    end = begin + round(sample["elapsed_s"] * 1e9)
    origin = begin if origin_ns is None else origin_ns - raw["offset_ns"]
    spans = []
    cpus = {}
    for cpu, stats in raw["cpus"].items():
        cpus[cpu] = {k: stats[k] for k in ("samples", "cpu_us")}
        for due, wake in stats["intervals"]:
            left, right = max(due, begin), min(wake, end)
            if left < right:
                spans.append(((left - origin) / 1000, (right - origin) / 1000, cpu))
    result = dict(period_us=PERIOD_NS // 1000, offset_shift_us=raw["offset_shift_us"],
                  cpus=cpus, peak_late=peak(spans),
                  events=[[cpu, a, b] for a, b, cpu in sorted(spans)])
    if "slow_requests" in sample and not sample.get("slow_requests_omitted"):
        result["peak_slow"] = peak((r["start_us"], r["end_us"], r["lane"])
                                   for r in sample["slow_requests"])
    if "max_start_us" in sample and "max_end_us" in sample:
        start = begin + round(sample["max_start_us"] * 1000)
        finish = begin + round(sample["max_end_us"] * 1000)
        if begin <= start <= finish <= end:
            result["max_request_late"] = _max_request_late(raw["cpus"], start, finish)
        else:
            result["max_request_late"] = dict(unavailable="request outside measurement")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin-ms", type=float, help="time zero in guest Unix milliseconds")
    parser.add_argument("--duration-ms", type=int, default=6500)
    args = parser.parse_args()
    if args.duration_ms < 1:
        parser.error("--duration-ms must be positive")
    if args.origin_ms is not None and not math.isfinite(args.origin_ms):
        parser.error("--origin-ms must be finite")
    with monitor() as data:
        begin = time.time_ns()
        start = time.monotonic_ns()
        time.sleep(args.duration_ms / 1000)
        elapsed = (time.monotonic_ns() - start) / 1e9
    origin = begin if args.origin_ms is None else round(args.origin_ms * 1e6)
    result = report(data, dict(start_unix_ns=begin, elapsed_s=elapsed), origin)
    print(json.dumps(dict(origin_ms=origin / 1e6, **result)))
