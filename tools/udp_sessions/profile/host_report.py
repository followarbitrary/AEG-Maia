#!/usr/bin/env python3
"""Join paired.py host observations to retained windows, without extrapolation."""
from argparse import ArgumentParser
from bisect import bisect_left
from collections import Counter
import csv
from math import ceil, floor
from pathlib import Path

from system_report import load_log


class Alignment:
    """Conservative host bounds if the clocks are affine over this run.

    For each round trip h0 <= slope * g + offset <= h1. Every pair
    constrains slope without assuming symmetric transport delays.
    """

    def __init__(self, probes):
        if len(probes) < 2 or any(a > b for a, _, b in probes):
            raise ValueError("missing or inverted probes")
        self.probes = probes
        self.low = 0
        self.high = float("inf")
        for i, (a, g, b) in enumerate(probes):
            for x, j, y in probes[:i]:
                if g <= j or y > a:
                    raise ValueError("unordered probes")
                self.low = max(self.low, (a - y) / (g - j))
                self.high = min(self.high, (b - x) / (g - j))
        if self.high < self.low or self.high <= 0:
            raise ValueError("no affine clock fits all probes")

    def bounds(self, guest):
        if not self.probes[0][1] <= guest <= self.probes[-1][1]:
            raise ValueError("outside clock probes")
        left, right = self.probes[0][0], self.probes[-1][2]
        for a, stamp, b in self.probes:
            delta = guest - stamp
            s, t = (self.low, self.high) if delta >= 0 else (self.high, self.low)
            left = max(left, a + floor(s * delta))
            right = min(right, b + ceil(t * delta))
        return left, right


def host_window(clock, rows, start_us, end_us):
    first, start = clock.bounds(start_us * 1000)
    end, last = clock.bounds(end_us * 1000)
    index = bisect_left(rows, start, key=lambda r: r["mono_ns"])
    stop = bisect_left(rows, end, key=lambda r: r["mono_ns"])
    # span brackets task and all vCPU reads. Omit ambiguous edge samples.
    inside = [r for r in rows[index:stop] if start <= r["mono_ns"] - r["span_ns"]
              and r["mono_ns"] + r["span_ns"] < end]
    stamps = [start, *(r["mono_ns"] for r in inside), end]
    states = [dict(Counter(r[key] for r in inside))
              for key in rows[0] if key.endswith("_state")]
    result = dict(scans=len(inside), states=states,
                  edge_width_us=max(start-first, last-end)/1000,
                  gap_us=max(0, max(b-a for a, b in zip(stamps, stamps[1:])))/1000)
    if len(inside) > 1:
        for key in ("task_csw", "pti_faults", "pti_pageins", "ri_pageins", "ri_diskio_bytesread"):
            if key in inside[0]:
                result[key] = inside[-1][key] - inside[0][key]
    return result


def shared_gap(clock, rows, ticks, start_us, end_us):
    """Largest interval provably free of both samples under the clock model.

    Erode each guest gap by its clock uncertainty and timestamp truncation.
    Remove host scans, including ones straddling a guest gap boundary.
    Absence of either observation alone cannot imply a joint pause.
    """
    if (rows[0]["mono_ns"] > clock.bounds(start_us * 1000)[0]
            or rows[-1]["mono_ns"] < clock.bounds(end_us * 1000)[1]):
        raise ValueError("host stream does not cover guest window")
    points = [start_us, *ticks[bisect_left(ticks, start_us):bisect_left(ticks, end_us)], end_us]
    best = 0
    for a, b in zip(points, points[1:]):
        if b <= a + 1:
            continue
        left = clock.bounds((a + 1) * 1000)[1]
        right = clock.bounds(b * 1000)[0]
        index = bisect_left(rows, left, key=lambda r: r["mono_ns"])
        stop = bisect_left(rows, right, key=lambda r: r["mono_ns"])
        for r in rows[max(0, index-1):stop+1]:
            best = max(best, min(right, r["mono_ns"] - r["span_ns"]) - left)
            left = max(left, r["mono_ns"] + r["span_ns"])
        best = max(best, right-left)
    return best/1000


def context_windows(clock, rows, start_us):
    """Surround one batch with 100 ms VM process accounting intervals.

    Use the first host scan at/after the midpoint of each clock bracket.
    Never infer per-vCPU switch times from the process-wide counters.
    """
    for offset in range(-250, 151, 100):
        begin = (start_us + offset * 1000) * 1000
        end = begin + 100_000_000
        if begin < clock.probes[0][1] or end > clock.probes[-1][1]:
            continue
        a, b = [sum(clock.bounds(t)) // 2 for t in (begin, end)]
        if a < rows[0]["mono_ns"] or b > rows[-1]["mono_ns"]:
            continue
        i, j = [bisect_left(rows, t, key=lambda r: r["mono_ns"]) for t in (a, b)]
        if j <= i:
            continue
        left, right = rows[i], rows[j]
        result = dict(offset_ms=offset, span_us=(right["mono_ns"] - left["mono_ns"])/1000,
                      cpu_us=(right["task_cpu_ns"] - left["task_cpu_ns"])/1000,
                      runnable_us=(right["task_runnable_ns"] - left["task_runnable_ns"])/1000,
                      skipped=sum(r["skipped"] for r in rows[i+1:j+1]))
        for key in ("pti_faults", "ri_pageins", "ri_diskio_bytesread"):
            if key in right:
                result[key] = right[key] - left[key]
        yield result


def report(prefix, top, stage, window, context=False):
    with open(prefix + ".sync") as f:
        clock = Alignment([tuple(map(int, line.split())) for line in f])
    with open(prefix + ".csv") as f:
        rows = [{key: int(value) for key, value in r.items() if key != "load1"}
                for r in csv.DictReader(f)]
    if not rows or any(a["mono_ns"] >= b["mono_ns"] for a, b in zip(rows, rows[1:])):
        raise ValueError("missing or unordered host samples")
    print(f"probes={len(clock.probes)} slope={clock.low:.9f}..{clock.high:.9f} "
          f"host_rows={len(rows)} skipped={sum(r['skipped'] for r in rows)}")
    expected, counts = {}, Counter()
    stages, _, tails, clocks, header = load_log(prefix, expected, counts)
    cpus = sum(key.endswith("_state") for key in rows[0])
    if (not header or counts != expected or len(counts) != cpus
            or int(header["cpus"]) != cpus or int(header["client"]) != next(iter(stages.values()))["client"]):
        raise ValueError("incomplete or mismatched CPU capture")
    ticks = [r[0] for r in clocks]

    def measure(start, end):
        summary = host_window(clock, rows, start, end)
        summary["joint_gap_us"] = shared_gap(clock, rows, ticks, start, end)
        if context:
            summary["process_100ms"] = list(context_windows(clock, rows, start))
        return summary

    if window:
        print(*window, measure(*window))
        return
    selected = sorted((r for r in tails if not stage or r["stage"] == stage),
                      key=lambda r: -r["total_us"])
    for r in selected[:top]:
        start = stages[r["tail"]]["start_us"] + r["start_us"]
        print(f"{r['tail']}/{r['batch']} {r['stage']} us={r['total_us']}",
              measure(start, start + r["total_us"]))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("prefix")
    parser.add_argument("--top", type=int, default=5)
    parser.add_argument("--context", action="store_true", help="include surrounding 100 ms process deltas")
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--stage")
    choice.add_argument("--window", type=int, nargs=2)
    args = parser.parse_args()
    report(args.prefix, args.top, args.stage, args.window, args.context)
