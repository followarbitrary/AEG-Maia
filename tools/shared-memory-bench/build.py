"""Build an instrumented COPY of a Maia checkout for the Linux benchmark."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess

arg = argparse.ArgumentParser(description=__doc__)
arg.add_argument("source", type=Path)
arg.add_argument("output", type=Path)
arg.add_argument("--target", help="Rust target triple (defaults to host)")
arg.add_argument("--baseline", action="store_true", help="use the original RegionSpec API")
arg.add_argument("--tails", action="store_true", help="count deferred requests and exhausted probes")
args = arg.parse_args()
out = args.output.resolve()
# The final server and bench binaries must also be fresh destinations.
out.mkdir(parents=True, exist_ok=False)
src = out / "source"
# Refuse to overlay or instrument a pre-existing tree. Use a new destination.
src.mkdir()
for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
    shutil.copy2(args.source / name, src / name)
for subtree in ("src", "builds", "tools/maia-build", "modules/http"):
    source = (args.source / subtree).resolve()
    if source in src.parents:
        raise ValueError(f"choose a destination outside {source}")
    shutil.copytree(source, src / subtree, ignore=shutil.ignore_patterns("target", "*.log"))
admission = src / "modules/http/src/admission/shared.rs"
text = admission.read_text()


def edit(old, new):
    global text
    if text.count(old) != 1:
        raise RuntimeError(f"Expected one instance of {old!r} in {admission}")
    text = text.replace(old, new)


# Measure contended admission probes (first miss to acquisition or exhaustion).
# Both builds update private counters, and write only once at worker exit.
edit("pub(super) struct Shared {", """pub(super) struct Shared {
    bench_ns: u128,
    bench_busy: u64,
    bench_calls: u64,""")
edit("retry_left: RETRY_BUDGET,", """retry_left: RETRY_BUDGET,
            bench_ns: 0, bench_busy: 0, bench_calls: 0,""")
edit("for attempt in 1..=attempts {", """
        self.bench_calls += 1;
        let mut bench: Option<Instant> = None;
        for attempt in 1..=attempts {""")
edit("                Ok(None) => {", """                Ok(None) => {
                    bench.get_or_insert_with(Instant::now);
                    self.bench_busy += 1;""")
edit("Ok(Some(guard)) => guard,", """Ok(Some(guard)) => {
                    if let Some(start) = bench { self.bench_ns += start.elapsed().as_nanos(); }
                    guard
                },""")
edit("        Err(AccessError::Busy)\n    }", """
        if let Some(start) = bench { self.bench_ns += start.elapsed().as_nanos(); }
        Err(AccessError::Busy)
    }""")
text += """
impl Drop for Shared {
    fn drop(&mut self) {
        use std::io::Write;
        std::fs::File::create_new(format!("stats-{}", std::process::id())).unwrap()
            .write_all(format!("{} {} {}", self.bench_ns, self.bench_busy, self.bench_calls).as_bytes()).unwrap();
    }
}
"""
if args.tails:
    # Worker lifetime events, sampled once at exit, outside the locks.
    # Count Deferred and pending selection Wait returns separately from
    # exhausted batches. A request can produce multiple events of any kind.
    edit("    bench_calls: u64,", """    bench_calls: u64,
    h1_deferred: u64,
    batch_exhausted: u64,""")
    edit("bench_calls: 0,", "bench_calls: 0, h1_deferred: 0, batch_exhausted: 0,")
    edit("self.refusals.h1_deferred =", "self.h1_deferred += 1; self.refusals.h1_deferred =")
    edit("        Err(AccessError::Busy)\n    }", """        if attempts > 1 { self.batch_exhausted += 1; }
        Err(AccessError::Busy)
    }""")
    edit('format!("{} {} {}", self.bench_ns, self.bench_busy, self.bench_calls)',
         '''format!("{} {} {} {} {} {}", self.bench_ns, self.bench_busy, self.bench_calls,
                self.h1_deferred, crate::reverse_proxy::BENCH_WAIT.load(
                    std::sync::atomic::Ordering::Relaxed), self.batch_exhausted)''')
    proxy = src / "modules/http/src/reverse_proxy.rs"
    proxy_text = proxy.read_text()
    mark = "                self.pending = Some((group, status));"
    if proxy_text.count(mark) != 1:
        raise RuntimeError(f"Expected one upstream wait site in {proxy}")
    proxy.write_text(proxy_text.replace(mark, mark + """
                BENCH_WAIT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);""") + """
pub(crate) static BENCH_WAIT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
""")
admission.write_text(text)
target = ["--target", args.target] if args.target else []
app = out / "http"
env = os.environ.copy()
env.pop("CARGO_TARGET_DIR", None)
subprocess.run(["cargo", "run", "--offline", "--locked", "--manifest-path",
                "tools/maia-build/Cargo.toml", "--", "build", "--plan", "builds/http-only.toml",
                "--output-dir", app, "--release", "--offline", *target], cwd=src, env=env, check=True)
release = Path(args.target or "") / "release"
shutil.copy2(app / "target" / release / "aeg-maia", out / "server")
(src / "examples" / "bench").mkdir(parents=True)
backend = "legacy.rs" if args.baseline else "backend.rs"
for name, target_name in (("bench.rs", "main.rs"), (backend, "backend.rs")):
    shutil.copy2(Path(__file__).with_name(name), src / "examples" / "bench" / target_name)
subprocess.run(["cargo", "build", "--release", "--offline", "--locked", "--example", "bench", *target],
               cwd=src, env=env, check=True)
shutil.copy2(src / "target" / release / "examples" / "bench", out / "bench")
