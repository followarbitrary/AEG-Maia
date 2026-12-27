#!/usr/bin/env python3
"""Prepare a separate fixed-table diagnostic build from an unmodified tree.

python3 contention.py SOURCE SCRATCH [--baseline]
cargo build --manifest-path SCRATCH/Cargo.toml --release --locked --example bench

Run the resulting Linux binary as "bench micro 4 1 uniform" in an empty
directory per trial. Stdout contains one JSON object per worker plus a pooled
row. samplesN stores native-endian u32 latencies, retriesN stores consecutive
little-endian (u64 busy probes, u64 wait ns) pairs in the same operation order.
No new clock reads. Both counter differences are logged after guard drop and
latency sampling. The extra stores can affect throughput and lock handoffs.
Use the regular bench.rs build for the independent uninstrumented comparison.
"""

import argparse
from pathlib import Path
import shutil


def replace(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"expected one bench.rs marker {old!r}")
    return text.replace(old, new)


def instrument(text):
    text = replace(text, "let mut latencies = Vec::with_capacity(OPS);", """
        let mut latencies = Vec::with_capacity(OPS);
        let mut retries = Vec::with_capacity(OPS);
        let mut previous = (0, 0);""")
    end_sample = "latencies.push(now.elapsed().as_nanos().try_into().unwrap_or(u32::MAX));"
    text = replace(text, end_sample, end_sample + """
            let current = (tally.busy, tally.waits);
            let wait = u64::try_from(current.1 - previous.1).unwrap();
            retries.push((current.0 - previous.0, wait));
            previous = current;""")
    text = replace(text, "std::process::exit(0);", """
        let mut out = std::io::BufWriter::new(fs::File::create_new(format!("retries{worker}")).unwrap());
        for (busy, wait) in retries {
            out.write_all(&busy.to_le_bytes()).unwrap();
            out.write_all(&wait.to_le_bytes()).unwrap();
        }
        out.flush().unwrap();
        std::process::exit(0);""")
    # Replace the microbenchmark summary only. Keep the validation of the
    # shared increments in raw(), the fork protocol and the timed loop intact.
    prefix, rest = text.split("    let mut latencies = Vec::new();\n    for (worker, pid)")
    wait, _ = rest.split("        let samples = fs::read", 1)
    return (prefix + "    let mut all = Vec::new();\n    for (worker, pid)" + wait
            + REPORT + "\nfn exchange(" + text.split("\nfn exchange(")[1])


REPORT = r"""
        let samples = fs::read(format!("samples{worker}")).unwrap();
        let retries = fs::read(format!("retries{worker}")).unwrap();
        assert_eq!(samples.len(), OPS * 4);
        assert_eq!(retries.len(), OPS * 16);
        let first = all.len();
        for (ns, pair) in samples.chunks_exact(4).zip(retries.chunks_exact(16)) {
            all.push((
                u32::from_ne_bytes(ns.try_into().unwrap()) as u64,
                u64::from_le_bytes(pair[..8].try_into().unwrap()),
                u64::from_le_bytes(pair[8..].try_into().unwrap()),
            ));
        }
        report(&worker.to_string(), &all[first..], &metrics);
    }
    assert_eq!(all.len(), OPS * workers);
    report("all", &all, &[start, end, cpu, waits, busy, pss]);
}

fn quantile(mut xs: Vec<u64>, permille: usize) -> Option<u64> {
    if xs.is_empty() { return None; }
    let index = (xs.len() * permille).div_ceil(1000) - 1;
    Some(*xs.select_nth_unstable(index).1)
}

fn report(worker: &str, rows: &[(u64, u64, u64)], metrics: &[u64]) {
    let n = rows.len();
    let elapsed = metrics[1] - metrics[0];
    assert_eq!(rows.iter().map(|row| row.1).sum::<u64>(), metrics[4]);
    assert_eq!(rows.iter().map(|row| row.2).sum::<u64>(), metrics[3]);
    let latency = || rows.iter().map(|row| row.0).collect();
    let misses = || rows.iter().map(|row| row.1).collect();
    let group = |lo, hi| {
        let values: Vec<_> = rows.iter().filter(|row| (lo..=hi).contains(&row.1))
            .map(|row| row.0).collect();
        serde_json::json!({
            "operations": values.len(),
            "share": values.len() as f64 / n as f64,
            "p99_ns": quantile(values, 990)
        })
    };
    println!("{}", serde_json::json!({
        "args": std::env::args().skip(1).collect::<Vec<_>>(),
        "worker": worker, "operations": n, "elapsed_ns": elapsed,
        "ops_s": n as f64 * 1e9 / elapsed as f64,
        "cpu_ns": metrics[2], "wait_ns": metrics[3], "misses": metrics[4],
        "busy_per_op": metrics[4] as f64 / n as f64,
        "busy_p99": quantile(misses(), 990), "busy_p999": quantile(misses(), 999),
        "p99_ns": quantile(latency(), 990), "p999_ns": quantile(latency(), 999),
        "wait_p99_ns": quantile(rows.iter().map(|row| row.2).collect(), 990),
        "busy_0": group(0, 0), "busy_1_8": group(1, 8), "busy_9_plus": group(9, u64::MAX)
    }));
}
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    tools = Path(__file__).resolve().parent
    main_rs = instrument((tools / "bench.rs").read_text())
    if (args.source / "src").resolve() in args.scratch.resolve().parents:
        parser.error("scratch must be outside the source src directory")
    args.scratch.mkdir(parents=True, exist_ok=False)
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
        shutil.copy2(args.source / name, args.scratch / name)
    shutil.copytree(args.source / "src", args.scratch / "src")
    example = args.scratch / "examples" / "bench"
    example.mkdir(parents=True)
    (example / "main.rs").write_text(main_rs)
    backend = "legacy.rs" if args.baseline else "backend.rs"
    shutil.copy2(tools / backend, example / "backend.rs")


if __name__ == "__main__":
    main()
