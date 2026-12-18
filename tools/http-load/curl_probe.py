"""Compare sequential HTTP/3 GETs on one connection per curl process.

Run from the directory containing cert.pem. Latencies exclude warmup, while
wall time and connection counts cover the entire run, including warmup.
"""

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor


def run_curl(count):
    command = [
        "curl",
        "--disable",
        "--noproxy",
        "*",
        "--http3-only",
        "--cacert",
        "cert.pem",
        "--resolve",
        "localhost:9843:127.0.0.1",
        "--silent",
        "--show-error",
        "--fail-early",
        "--max-time",
        "10",
        "--write-out",
        " %{http_version} %{response_code} %{num_connects} %{time_total} %{exitcode}\n",
        f"https://localhost:9843/bench?i=[1-{count}]",
    ]
    try:
        return subprocess.run(command, check=False, capture_output=True)
    except OSError as error:
        return subprocess.CompletedProcess(command, 1, b"", str(error).encode())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--concurrency", type=int, default=1, help="parallel curl processes")
    parser.add_argument("--requests", type=int, default=1000, help="measured GETs per process")
    parser.add_argument("--warmup", type=int, default=100, help="initial GETs per process")
    args = parser.parse_args()
    if args.concurrency < 1 or args.requests < 1 or args.warmup < 0:
        parser.error("concurrency and requests must be positive, warmup must be nonnegative")

    count = args.requests + args.warmup
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        results = list(pool.map(run_curl, [count] * args.concurrency))
    wall_s = time.perf_counter() - start

    samples = []
    connects = warm_ok = failures = 0
    missing = warmup_missing = 0
    first_error = None
    for result in results:
        lines = result.stdout.splitlines()
        # --fail-early can end a process during warmup. Missing write-out
        # records tell us nothing about a particular request's outcome.
        missing += max(0, count - max(args.warmup, len(lines)))
        warmup_missing += max(0, args.warmup - len(lines))
        if result.returncode or len(lines) != count:
            failures += 1
            first_error = (
                first_error
                or result.stderr.decode(errors="replace")[:200]
                or "wrong response count"
            )
        for i, line in enumerate(lines[:count]):
            try:
                body, version, code, opened, seconds, status = line.rsplit(b" ", 5)
                opened = int(opened)
                elapsed_us = round(float(seconds) * 1_000_000)
            except (ValueError, OverflowError):
                first_error = first_error or f"invalid response {i + 1}"
                continue
            connects += opened
            if (body, version, code, opened, status) != (b"ok", b"3", b"200", int(i == 0), b"0"):
                first_error = first_error or f"unexpected response or new connection at GET {i + 1}"
                continue
            if i < args.warmup:
                warm_ok += 1
            else:
                samples.append(elapsed_us)

    samples.sort()
    n = len(samples)

    def percentile(per_mille):
        return samples[(n * per_mille - 1) // 1000] if n else None

    print(
        json.dumps(
            dict(
                **vars(args),
                samples=n,
                errors=args.concurrency * args.requests - missing - n,
                missing=missing,
                warmup_errors=args.concurrency * args.warmup - warmup_missing - warm_ok,
                warmup_missing=warmup_missing,
                curl_failures=failures,
                first_error=first_error,
                num_connects=connects,
                wall_s=round(wall_s, 6),
                mean_us=round(sum(samples) / n, 3) if n else None,
                p50_us=percentile(500),
                p99_us=percentile(990),
                p999_us=percentile(999),
                max_us=percentile(1000),
                **{f"ge_{ms}ms": sum(t >= ms * 1000 for t in samples) for ms in (1, 5, 20)},
            )
        )
    )
    return int(first_error is not None)


if __name__ == "__main__":
    raise SystemExit(main())
