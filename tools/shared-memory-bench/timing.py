"""Opt-in Linux HTTP/1 timing for fresh copies only. See timing.rs for wire format.

Instrument each server copy before assembly. Supply the client main.rs copy
only once. Use the resulting binaries with the normal run.py --plain --tails
--client runner and MAIA_TIMING_DIR set to a fresh absolute directory.
The report joins each client's monotonic completion order to the serial runner CSV.
Use spares instead of instrument to count capacity misses only.
"""
import argparse
import csv
from pathlib import Path
import shutil
import struct
import sys


def patch(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"expected a single occurrence of {old!r}")
    return text.replace(old, new)


def check_copies(files, originals):
    if any(path.samefile(orig) for path, orig in zip(files, originals, strict=True)):
        raise ValueError("pass independent source copies, never the original files or hardlinks")


def spares(source):
    """Count ID, method and request head buffer misses on the GET workload."""
    paths = ["modules/http/src/" + name for name in
             ("request_id.rs", "v1/parser.rs", "wire.rs", "reverse_proxy/request.rs", "lib.rs")]
    files = [source / p for p in paths]
    check_copies(files, [Path(__file__).resolve().parents[2] / p for p in paths])
    ids, parser, wire, request, lib = (p.read_text() for p in files)
    ids = patch(ids, "    id.reserve_exact(ID_BYTES);", """
    COUNTS.with_borrow_mut(|c| {
        c[0] += 1;
        c[1] += usize::from(id.capacity() < ID_BYTES);
    });
    id.reserve_exact(ID_BYTES);""")
    ids += """
thread_local! {
    pub(crate) static COUNTS: std::cell::RefCell<[usize; 7]> = Default::default();
    pub(crate) static MISSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
"""
    take = ("SPARE_METHOD.take()" if "SPARE_METHOD.take()" in parser
            else "SPARE_METHOD.with(SpareStrings::take)")
    parser = patch(parser, f"method: fill_text({take}, method),", """method: {
        let slot = """ + take + """;
        crate::request_id::COUNTS.with_borrow_mut(|c| {
            c[2] += 1;
            c[3] += usize::from(slot.capacity() != method.len());
        });
        fill_text(slot, method)
    },""")
    # Only measure allocations inside the upstream request's take call.
    # The same helper also serves response and prefetch buffers.
    wire = patch(wire, "    Vec::with_capacity(capacity)", """
    crate::request_id::MISSES.set(crate::request_id::MISSES.get() + 1);
    Vec::with_capacity(capacity)""")
    call = """        let mut output = crate::wire::take(
            &crate::wire::REQUEST,
            bytes + 256 + request.headers.len() * 4,
        );"""
    request = patch(request, call, "        let misses = crate::request_id::MISSES.get();\n" + call + """
        crate::request_id::COUNTS.with_borrow_mut(|c| {
            c[4] += 1;
            c[5] += crate::request_id::MISSES.get() - misses;
            // Identify the distribution independently of PID assignment order.
            c[6] += usize::from(request.client_ip != Some(std::net::IpAddr::from([192, 0, 2, 1])));
        });""")
    stop = "    fn stop(&self, ctx: &WorkerContext) {"
    lib = patch(lib, stop, stop + """
        use std::io::Write;
        let out = std::path::PathBuf::from(std::env::var_os("MAIA_TIMING_DIR").unwrap());
        assert!(out.is_absolute());
        let [ids, im, methods, mm, requests, rm, other] = request_id::COUNTS.take();
        let pid = std::process::id();
        let mut log = std::fs::File::create_new(out.join(format!("spares-{pid}"))).unwrap();
        writeln!(log, "{pid},{ids},{im},{methods},{mm},{requests},{rm},{other}").unwrap();""")
    for path, text in zip(files, (ids, parser, wire, request, lib)):
        path.write_text(text)


def client_code(text):
    text = patch(text, 'mod backend;', 'mod backend;\n#[allow(dead_code)]\nmod bench_timing;')
    text = patch(text, '        exchange(&mut socket, request(1).as_bytes());',
                 '''        let port = socket.local_addr().unwrap().port();
        exchange(&mut socket, request(1).as_bytes());''')
    text = patch(text, 'let mut samples = Vec::with_capacity(per_connection);',
                 'let mut samples = bench_timing::storage::<2>(per_connection);')
    text = patch(text, '''                let now = Instant::now();
                exchange(&mut socket, requests[i].as_bytes());
                samples.push(now.elapsed().as_nanos().try_into().unwrap_or(u32::MAX));''',
                 '''                let begin = bench_timing::now();
                exchange(&mut socket, requests[i].as_bytes());
                samples.push([begin, bench_timing::now()]);''')
    text = patch(text, '(Instant::now(), samples)', '(Instant::now(), port, samples)')
    text = patch(text, '''    let mut all = Vec::new();
    for thread in threads {
        let (end, samples) = thread.join().unwrap();
        all.extend(samples);''',
                 '''    let mut all = Vec::new();
    let mut streams = Vec::new();
    for thread in threads {
        let (end, port, samples) = thread.join().unwrap();
        all.extend(samples.iter().map(|[a,b]| (b-a).try_into().unwrap_or(u32::MAX)));
        streams.push((port, samples));''')
    return patch(text, '    let elapsed = (last - now).as_nanos();',
                 '''    let elapsed = (last - now).as_nanos();
    let key = if hot { "hot" } else { "uniform" };
    let case = if path == "/bench" { "proxy" } else { "http" };
    let name = format!("client-{:020}-{workers}-{key}-{case}", bench_timing::now());
    bench_timing::dump(&name, &streams);''')


def instrument(source, client):
    http = source / "modules/http/src"
    module, conn, proxy = http / "lib.rs", http / "v1/connection.rs", http / "reverse_proxy.rs"
    helpers = [http / "bench_timing.rs"]
    files = [module, conn, proxy]
    if client:
        helpers.append(client.parent / "bench_timing.rs")
        files.append(client)
    repo = Path(__file__).resolve().parents[2]
    originals = [repo / "modules/http/src" / n for n in ("lib.rs", "v1/connection.rs", "reverse_proxy.rs")]
    if client:
        originals.append(Path(__file__).with_name("bench.rs"))
    check_copies(files, originals)
    if any(path.exists() or path.is_symlink() for path in helpers):
        raise ValueError("choose a fresh copy without bench_timing.rs")
    lib = patch(module.read_text(), "mod admission;", "mod admission;\nmod bench_timing;")
    lib = patch(lib, "    fn stop(&self, ctx: &WorkerContext) {",
                "    fn stop(&self, ctx: &WorkerContext) {\n        bench_timing::stop();")
    h1 = patch(conn.read_text(), "        let was_waiting = std::mem::take(&mut self.waiting);",
               """        crate::bench_timing::select(self.lease.as_ref().unwrap().peer_addr.port());
        let was_waiting = std::mem::take(&mut self.waiting);""")
    h1 = patch(h1, "                            ctx.request_id = id;",
               "                            ctx.request_id = id;\n                            crate::bench_timing::mark(0);")
    h1 = patch(h1, "                    crate::wire::release(&crate::wire::RESPONSE, std::mem::take(&mut self.output));",
               """                    if !self.interim { crate::bench_timing::mark(3); }
                    crate::wire::release(&crate::wire::RESPONSE, std::mem::take(&mut self.output));""")
    relay = patch(proxy.read_text(), "            self.upload.output.clear();",
                  "            crate::bench_timing::mark(1);\n            self.upload.output.clear();")
    relay = patch(relay, "        if let Some(mut head) = head {",
                  "        if let Some(mut head) = head {\n            crate::bench_timing::mark(2);")
    texts = [lib, h1, relay]
    if client:
        texts.append(client_code(client.read_text()))
    for path in helpers:
        shutil.copyfile(Path(__file__).with_name("timing.rs"), path)
    for path, text in zip(files, texts):
        path.write_text(text)


def read_streams(path, words):
    data = memoryview(path.read_bytes())
    header, row = struct.Struct("<HI"), struct.Struct("<" + "Q" * words)
    while data:
        port, n = header.unpack_from(data)
        end = header.size + n * row.size
        if not port or not n or end > len(data):
            raise ValueError(f"{path} invalid record")
        yield port, n, row.iter_unpack(data[header.size:end])
        data = data[end:]


def summarize(writer, client, row):
    proxy = row["case"] == "proxy"
    total = int(row["operations"])
    groups = {"all": -1, "over_1ms": 1_000_000, "over_2ms": 2_000_000,
              "at_or_above_p99": int(row["p99_ns"]), "at_or_above_p999": int(row["p999_ns"])}
    # Counts, sums in ns, downstream overlap count and counts by worker.
    totals = {key: [0] * 10 for key in groups}
    ties = {"at_or_above_p99": 0, "at_or_above_p999": 0}
    counts = {key: [0] * int(row["workers"]) for key in groups}
    servers = {}
    workers = sorted(client.parent.glob("worker-*"))
    if len(workers) != int(row["workers"]):
        raise ValueError(f"worker count mismatch in {client.parent}")
    for i, worker in enumerate(workers):
        ports = 0
        for port, n, records in read_streams(worker, 4):
            ports += 1
            if port in servers or (n - 1) * 64 != total:
                raise ValueError(f"unexpected connection or request count: {worker} port {port}")
            admit, write, head, flush = next(records)  # warm-up, server only
            if not (0 < admit <= flush and
                    (admit <= write <= head <= flush if proxy else write == head == 0)):
                raise ValueError(f"invalid warm-up for {worker} port {port}")
            servers[port] = i, records, flush
        if ports * len(workers) != 64:
            raise ValueError(f"uneven warm-up connection distribution for {worker}")
    if len(servers) != 64:
        raise ValueError(f"expected 64 distinct keep-alive connections for {client}")
    for port, n, samples in read_streams(client, 2):
        if port not in servers or n * 64 != total:
            raise ValueError(f"unmatched client port or sample count for {client} port {port}")
        worker, records, last_flush = servers.pop(port)
        last_end = 0
        for seq, ((begin, end), (admit, write, head, flush)) in enumerate(
                zip(samples, records, strict=True), 1):
            ok = last_end <= begin <= admit <= end and last_flush <= admit <= flush
            if proxy:
                ok &= admit <= write <= head <= min(end, flush)
            else:
                ok &= write == head == 0
            if not ok:
                raise ValueError(f"timestamp mismatch for {client} port {port}, request {seq}")
            last_end, last_flush = end, flush
            elapsed = end - begin
            sample = min(elapsed, 2**32 - 1)  # bench.rs saturates to u32
            for key, cutoff in groups.items():
                if sample < cutoff or (sample == cutoff and key.startswith("over_")):
                    continue
                if sample == cutoff and key in ties:
                    ties[key] += 1
                counts[key][worker] += 1
                sums = totals[key]
                sums[0] += 1
                sums[1] += elapsed
                sums[2] += admit - begin
                sums[3] += flush - admit
                if proxy:
                    sums[4] += write - admit
                    sums[5] += head - write
                    sums[6] += flush - head
                sums[7] += end - flush
                sums[8] += end < flush
                sums[9] += max(0, flush - end)
    if servers or totals["all"][0] != total or any(
            totals[k][0] != int(row[k]) for k in ("over_1ms", "over_2ms")):
        raise ValueError(f"incomplete data or wrong CSV row for {client}")
    for key, permille in (("at_or_above_p99", 990), ("at_or_above_p999", 999)):
        below = total - totals[key][0]
        rank = (total * permille + 999) // 1000
        if not below < rank <= below + ties[key]:
            raise ValueError(f"wrong {key} threshold in CSV for {client}")
    for key, sums in totals.items():
        n = sums[0]
        means = [round(x / n, 1) if n else "" for x in sums[1:8]]
        if not proxy:
            means[3:6] = [""] * 3
        writer.writerow([row[k] for k in ("round", "version", "case", "workers", "keys")]
                        + [key, n, *means, sums[8], round(sums[9] / n, 1) if n else "",
                           ":".join(map(str, counts[key]))])


def progress_gaps(client):
    """Gaps across both endpoints while every connection is still in the run."""
    streams = [list(records) for _, _, records in read_streams(client, 2)]
    start = max(stream[0][0] for stream in streams)
    end = min(stream[-1][1] for stream in streams)
    if start >= end:
        raise ValueError("no common measurement interval")
    marks = [start, end]
    for worker in client.parent.glob("worker-*"):
        for _, _, records in read_streams(worker, 4):
            marks.extend(t for stamps in records for t in stamps if start < t < end)
    marks.extend(t for stream in streams for pair in stream for t in pair if start < t < end)
    marks.sort()
    previous = first = last = start
    over = 0
    for stamp in marks:
        if stamp - previous > 1_000_000:
            over += 1
        if stamp - previous > last - first:
            first, last = previous, stamp
        previous = stamp
    pending = sum(any(a <= first and b >= last for a, b in stream) for stream in streams)
    return end - start, over, last - first, pending


def report(root, manifest, gaps=None):
    # Client and worker span a single system monotonic clock. The client can
    # finish before the server returns from write/flush, so keep signed times.
    with manifest.open() as f:
        rows = list(csv.DictReader(f))
    clients = sorted(root.glob("*/client-*"), key=lambda path: path.name)
    if not clients or len(clients) != len(rows):
        raise ValueError(f"{len(clients)} runs for {len(rows)} rows")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow("round version case workers keys subset n total_ns to_admit_ns service_ns "
                    "admit_to_write_ns write_to_head_ns head_to_flush_ns flush_to_end_ns "
                    "overlap post_end_ns worker_counts".split())
    if gaps:
        gaps.writerow("round version case workers keys common_ns gaps_over_1ms max_gap_ns "
                      "pending_at_max_gap".split())
    for row, client in zip(rows, clients):
        if client.name.split("-")[2:] != [row[k] for k in ("workers", "keys", "case")]:
            raise ValueError(f"run order differs from manifest for {client}")
        summarize(writer, client, row)
        if gaps:
            gaps.writerow([row[k] for k in ("round", "version", "case", "workers", "keys")]
                          + list(progress_gaps(client)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    command = parser.add_subparsers(dest="cmd", required=True)
    command.add_parser("spares").add_argument("source", type=Path)
    patcher = command.add_parser("instrument")
    patcher.add_argument("source", type=Path)
    patcher.add_argument("client", type=Path, nargs="?")
    analyzer = command.add_parser("report")
    analyzer.add_argument("root", type=Path)
    analyzer.add_argument("manifest", type=Path)
    analyzer.add_argument("--gaps", type=Path,
                          help="write progress gaps to a new CSV (sorts one run in memory)")
    args = parser.parse_args()
    if args.cmd == "spares":
        spares(args.source)
    elif args.cmd == "instrument":
        instrument(args.source, args.client)
    elif args.gaps:
        with args.gaps.open("x") as output:
            report(args.root, args.manifest, csv.writer(output, lineterminator="\n"))
    else:
        report(args.root, args.manifest)


if __name__ == "__main__":
    main()
