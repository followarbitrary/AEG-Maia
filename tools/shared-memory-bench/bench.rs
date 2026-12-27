//! Linux-only standalone measurement binary, built in an isolated source copy.
use aeg_maia::memory::{RegionGuard, SharedMemory};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

mod backend;
const KEYS: usize = 4096;
const BYTES: usize = 128 * 1024;
const OPS: usize = 500_000;
const CLIENTS: usize = 64;
const REQUESTS: usize = 2048;

fn cpu_ns() -> u64 {
    fs::read_to_string("/proc/self/schedstat")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn pss_kib() -> u64 {
    let rollup = fs::read_to_string("/proc/self/smaps_rollup").unwrap();
    rollup
        .lines()
        .find_map(|line| line.strip_prefix("Pss:"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn percentile(values: &mut [u32], permille: usize) -> u32 {
    let i = (values.len() * permille).div_ceil(1000) - 1;
    *values.select_nth_unstable(i).1
}

fn rendezvous(mem: &SharedMemory, slot: usize, workers: usize) {
    mem.fetch_add(slot, 1).unwrap();
    let start = Instant::now();
    while mem.load(slot).unwrap() != workers as u64 {
        assert!(start.elapsed() < Duration::from_secs(30));
        std::thread::yield_now();
    }
}

#[derive(Default)]
struct Tally {
    first_miss: Option<Instant>,
    busy: u64,
    waits: u128,
}
impl Tally {
    fn miss(&mut self) {
        self.first_miss.get_or_insert_with(Instant::now);
        self.busy += 1;
        std::thread::yield_now();
    }
    fn acquired(&mut self) {
        if let Some(missed) = self.first_miss.take() {
            self.waits += missed.elapsed().as_nanos();
        }
    }
}

fn increment(word: &mut [u8]) {
    let v = u64::from_ne_bytes(word[..].try_into().unwrap());
    word.copy_from_slice(&(v + 1).to_ne_bytes());
}

fn raw<'a>(
    mem: &SharedMemory,
    workers: usize,
    shards: usize,
    hot: bool,
    probe: impl Fn(usize) -> Option<RegionGuard<'a>>,
) {
    measure(mem, workers, hot, |key, tally| {
        let shard = key % shards;
        let offset = key / shards * 8;
        let mut guard = loop {
            if let Some(g) = probe(shard) {
                break g;
            }
            tally.miss();
        };
        tally.acquired();
        guard.with_bytes(|data| increment(&mut data[offset..offset + 8]));
    });
    let actual: u64 = (0..shards)
        .map(|i| {
            probe(i).unwrap().with_bytes(|data| {
                data.chunks_exact(8)
                    .map(|v| u64::from_ne_bytes(v.try_into().unwrap()))
                    .sum::<u64>()
            })
        })
        .sum();
    assert_eq!(actual as usize, OPS * workers);
}

fn measure(mem: &SharedMemory, workers: usize, hot: bool, operation: impl Fn(usize, &mut Tally)) {
    let mut children = Vec::new();
    let origin = Instant::now();
    for worker in 0..workers {
        // SAFETY: standalone, single-threaded binary, all locks released.
        // Each child terminates without unwinding into the parent's code.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid != 0 {
            children.push(pid);
            continue;
        }
        let mut seed = worker as u64 + 1;
        let mut tally = Tally::default();
        let mut latencies = Vec::with_capacity(OPS);
        rendezvous(mem, 1, workers);
        let cpu = cpu_ns();
        let start = origin.elapsed().as_nanos();
        for _ in 0..OPS {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let key = if hot { 0 } else { (seed as usize) % KEYS };
            let now = Instant::now();
            operation(key, &mut tally);
            latencies.push(now.elapsed().as_nanos().try_into().unwrap_or(u32::MAX));
        }
        let end = origin.elapsed().as_nanos();
        let cpu = cpu_ns() - cpu;
        rendezvous(mem, 2, workers);
        let pss = pss_kib();
        rendezvous(mem, 3, workers);
        let metrics = format!("{start} {end} {cpu} {} {} {pss}", tally.waits, tally.busy);
        fs::File::create_new(format!("metrics{worker}"))
            .unwrap()
            .write_all(metrics.as_bytes())
            .unwrap();
        let samples = latencies
            .into_iter()
            .flat_map(u32::to_ne_bytes)
            .collect::<Vec<_>>();
        fs::File::create_new(format!("samples{worker}"))
            .unwrap()
            .write_all(&samples)
            .unwrap();
        std::process::exit(0);
    }
    let (mut start, mut end, mut cpu, mut waits, mut busy, mut pss) = (u64::MAX, 0, 0, 0, 0, 0);
    let mut latencies = Vec::new();
    for (worker, pid) in children.into_iter().enumerate() {
        let mut status = 0;
        // SAFETY: pid is a child created above, status is a writable local.
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert_eq!(status, 0);
        let metrics = fs::read_to_string(format!("metrics{worker}"))
            .unwrap()
            .split_whitespace()
            .map(|s| s.parse::<u64>().unwrap())
            .collect::<Vec<_>>();
        start = start.min(metrics[0]);
        end = end.max(metrics[1]);
        cpu += metrics[2];
        waits += metrics[3];
        busy += metrics[4];
        pss += metrics[5];
        let samples = fs::read(format!("samples{worker}")).unwrap();
        latencies.extend(
            samples
                .chunks_exact(4)
                .map(|v| u32::from_ne_bytes(v.try_into().unwrap())),
        );
    }
    let actual = OPS * workers;
    assert_eq!(latencies.len(), actual);
    println!(
        "{} {} {} {} {} {} {}",
        actual,
        end - start,
        percentile(&mut latencies, 990),
        cpu,
        waits,
        busy,
        pss
    );
}

fn exchange(socket: &mut TcpStream, request: &[u8]) {
    socket.write_all(request).unwrap();
    let mut response = [0u8; 4096];
    let mut len = 0;
    loop {
        let size = socket.read(&mut response[len..]).unwrap();
        assert_ne!(size, 0, "early EOF");
        len += size;
        if len >= 12 {
            assert!(response.starts_with(b"HTTP/1.1 200"), "non-200 response");
        }
        if response[..len].ends_with(b"\r\n\r\nok") {
            return;
        }
    }
}

fn http(address: &str, hot: bool, workers: usize, path: &'static str) {
    let per_connection = std::env::var("MAIA_BENCH_REQUESTS")
        .map(|n| n.parse::<usize>().expect("requests per connection"))
        .unwrap_or(REQUESTS);
    assert!(per_connection > 0);
    let start = Arc::new(Barrier::new(CLIENTS + 1));
    let mut threads = Vec::new();
    for client in 0..CLIENTS {
        if client % (CLIENTS / workers) == 0 {
            println!("ready");
            std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
        }
        let gate = start.clone();
        let mut socket = TcpStream::connect(address).unwrap();
        socket.set_nodelay(true).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let request = move |i| {
            format!(
                "GET {path} HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 192.0.2.{i}\r\n\r\n"
            )
        };
        exchange(&mut socket, request(1).as_bytes());
        threads.push(std::thread::spawn(move || {
            let requests = (0..256).map(request).collect::<Vec<_>>();
            let mut samples = Vec::with_capacity(per_connection);
            gate.wait();
            for n in 0..per_connection {
                let i = if hot { 1 } else { (n + client * 3) % 256 };
                let now = Instant::now();
                exchange(&mut socket, requests[i].as_bytes());
                samples.push(now.elapsed().as_nanos().try_into().unwrap_or(u32::MAX));
            }
            (Instant::now(), samples)
        }));
    }
    println!("ready");
    std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
    let now = Instant::now();
    start.wait();
    let mut last = now;
    let mut all = Vec::new();
    for thread in threads {
        let (end, samples) = thread.join().unwrap();
        all.extend(samples);
        last = last.max(end);
    }
    let elapsed = (last - now).as_nanos();
    let p99 = percentile(&mut all, 990);
    if std::env::var_os("MAIA_BENCH_TAILS").is_some() {
        let p999 = percentile(&mut all, 999);
        let over_1ms = all.iter().filter(|&&ns| ns > 1_000_000).count();
        let over_2ms = all.iter().filter(|&&ns| ns > 2_000_000).count();
        println!("{} {elapsed} {p99} {p999} {over_1ms} {over_2ms}", all.len());
    } else {
        println!("{} {elapsed} {p99}", all.len());
    }
}

fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    if matches!(args[1].as_str(), "http" | "proxy") {
        let path = if args[1] == "proxy" {
            "/bench"
        } else {
            "/health"
        };
        http(&args[2], args[3] == "hot", args[4].parse().unwrap(), path);
    } else {
        backend::run(
            &args[1],
            args[2].parse().unwrap(),
            args[3].parse().unwrap(),
            args[4] == "hot",
        );
    }
}
