//! Optional Linux observer. CLOCK_MONOTONIC is shared with the supervisor.
//! Overlap identifies when a window stalled, not what caused the stall.
use aeg_maia::process::ManagedUdpStatus;

fn clock(which: libc::clockid_t) -> u64 {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: writable timespec. Both Linux clock ids have process lifetime.
    assert_eq!(unsafe { libc::clock_gettime(which, &mut value) }, 0);
    value.tv_sec as u64 * 1_000_000 + value.tv_nsec as u64 / 1000
}
pub(super) fn now() -> u64 {
    clock(libc::CLOCK_MONOTONIC)
}

const MAX_WINDOWS: usize = 500_000;
const MAX_PACKETS: usize = 500_000;

#[derive(Default)]
pub struct Trace {
    windows: Vec<Window>,
    // Per-packet latency is measured before send to user-space recv.
    // Receives are in request order, so this includes head-of-line delay.
    packets: Vec<u64>,
    omitted: usize,
}

pub struct Window {
    start: u64,
    issued: u64,
    echoed: u64,
    end: u64,
    cpu: u64,
    batch: usize,
    round: u32,
}

impl Window {
    fn us(&self) -> u64 {
        self.end - self.start
    }
    fn overlap(&self, from: u64, until: u64) -> u64 {
        self.end.min(until).saturating_sub(self.start.max(from))
    }
    fn stage(&self, edges: &[u64]) -> usize {
        let midpoint = self.start + self.us() / 2;
        edges.partition_point(|&when| when <= midpoint)
    }
}

pub struct Observer {
    window: Window,
    requests: [u64; 64],
}

impl Observer {
    pub fn begin(batch: usize, round: u32) -> Self {
        Self {
            window: Window {
                batch,
                round,
                cpu: clock(libc::CLOCK_THREAD_CPUTIME_ID),
                start: now(),
                issued: 0,
                echoed: 0,
                end: 0,
            },
            requests: [0; 64],
        }
    }
    pub fn send(&mut self, i: usize) {
        self.requests[i] = now();
    }
    pub fn issued(&mut self) {
        self.window.issued = now();
    }
    pub fn echoed(&mut self) {
        self.window.echoed = now();
    }
    pub fn recv(&mut self, i: usize) {
        self.requests[i] = now() - self.requests[i];
    }
    pub fn finish(mut self, n: usize, trace: &mut Trace) {
        self.window.end = now();
        self.window.cpu = clock(libc::CLOCK_THREAD_CPUTIME_ID) - self.window.cpu;
        if trace.windows.len() == MAX_WINDOWS || trace.packets.len() + n > MAX_PACKETS {
            trace.omitted += n;
            return;
        }
        trace.windows.push(self.window);
        trace.packets.extend_from_slice(&self.requests[..n]);
    }
}
fn percentile(values: &[u64], permille: usize) -> u64 {
    values
        .get(
            values
                .len()
                .saturating_mul(permille)
                .div_ceil(1000)
                .saturating_sub(1),
        )
        .copied()
        .unwrap_or(0)
}
impl Trace {
    pub fn new(count: usize, window: usize) -> Self {
        Self {
            windows: Vec::with_capacity(count.div_ceil(window)),
            packets: Vec::with_capacity(count),
            omitted: 0,
        }
    }

    pub fn report(mut self, generation: u64, command: u64, s: &ManagedUdpStatus) {
        assert_eq!(s.timing_generation, generation);
        let start = s.generation_start_us;
        println!(
            "origin={generation} command_us={command} start_us={start} client={}",
            std::process::id()
        );
        let done = s.retired_us.max(s.covered_us);
        let edges = [
            start,
            s.fork_done_us,
            s.pause_us,
            s.commit_us,
            s.first_read_us,
            s.covered_us,
            done,
        ];
        assert!(
            start > 0 && edges.is_sorted() && s.retired_us >= s.commit_us,
            "bad UDP timeline {s:?}"
        );
        let names = [
            "early", "spawn", "install", "freeze", "open", "cover", "retire", "live",
        ];
        let gate = s.first_read_us - s.pause_us;
        self.packets.sort_unstable();
        println!(
            "timeline={generation} spawn_us={} install_us={} freeze_us={} open_us={} gate_us={gate} cover_us={} covered_us={} last_reap_us={} observed_us={} window_count={} packet_count={} omitted={} rtt_p50_us={} rtt_p99_us={} rtt_p999_us={} rtt_max_us={}",
            s.fork_done_us - start,
            s.pause_us - s.fork_done_us,
            s.commit_us - s.pause_us,
            s.first_read_us - s.commit_us,
            s.covered_us - s.first_read_us,
            s.covered_us - start,
            s.retired_us - start,
            done - start,
            self.windows.len(),
            self.packets.len(),
            self.omitted,
            percentile(&self.packets, 500),
            percentile(&self.packets, 990),
            percentile(&self.packets, 999),
            percentile(&self.packets, 1000)
        );
        for (stage, name) in names.iter().enumerate() {
            let mut lengths: Vec<_> = self
                .windows
                .iter()
                .filter(|w| w.stage(&edges) == stage)
                .map(Window::us)
                .collect();
            if lengths.is_empty() {
                continue;
            }
            lengths.sort_unstable();
            println!(
                "stage={name} generation={generation} windows={} gt_2ms={} gt_5ms={} p99_us={} max_us={}",
                lengths.len(),
                lengths.len() - lengths.partition_point(|n| *n <= 2000),
                lengths.len() - lengths.partition_point(|n| *n <= 5000),
                percentile(&lengths, 990),
                percentile(&lengths, 1000)
            );
        }
        self.windows
            .sort_unstable_by_key(|w| std::cmp::Reverse(w.us()));
        // Report every >2ms observation and every overlapping the entire
        // pause-to-first-reading interval, even when its midpoint is outside.
        for (rank, w) in self.windows.iter().enumerate() {
            let overlap = w.overlap(s.pause_us, s.first_read_us);
            if rank >= 16 && w.us() <= 2000 && overlap == 0 {
                continue;
            }
            println!(
                "tail={generation} rank={} round={} batch={} stage={} start_us={} total_us={} issue_us={} echo_us={} reply_us={} cpu_us={} gate_overlap_us={overlap}",
                rank + 1,
                w.round,
                w.batch,
                names[w.stage(&edges)],
                w.start as i128 - start as i128,
                w.us(),
                w.issued - w.start,
                w.echoed - w.issued,
                w.end - w.echoed,
                w.cpu
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overlaps_are_clipped_and_stages_are_half_open() {
        let w = Window {
            start: 15,
            issued: 17,
            echoed: 22,
            end: 25,
            cpu: 2,
            batch: 0,
            round: 1,
        };
        assert_eq!(w.overlap(10, 13), 0);
        assert_eq!(w.overlap(12, 18), 3);
        assert_eq!(w.overlap(12, 30), 10);
        assert_eq!(w.overlap(16, 20), 4);
        assert_eq!(w.stage(&[10, 20, 20, 23]), 3);
    }
    #[test]
    fn nearest_rank_keeps_the_slowest_small_sample() {
        assert_eq!(percentile(&[], 990), 0);
        assert_eq!(percentile(&[1, 2, 3], 500), 2);
        assert_eq!(percentile(&[1, 2, 9], 999), 9);
    }
}
