//! Linux bulk release of private upstream references. Never close a span
//! inferred from a high-water mark: control, log, or retained session FDs
//! may occur anywhere between the first and last descriptor.

use super::*;
use std::os::fd::{AsRawFd, IntoRawFd};

// At most 512 KiB of temporary descriptors per process, only for bulk work.
const MAX_BATCH: usize = 1 << 17;
const MIN_BATCH: usize = 4096;

pub(super) struct CloseBatch {
    sockets: Vec<UdpSocket>,
    enabled: bool,
}

impl CloseBatch {
    pub(super) fn new(count: usize) -> Self {
        let mut sockets = Vec::new();
        let enabled = count >= MIN_BATCH && sockets.try_reserve_exact(count.min(MAX_BATCH)).is_ok();
        Self { sockets, enabled }
    }

    pub(super) fn push(&mut self, socket: Arc<UdpSocket>) {
        if !self.enabled {
            return;
        }
        // A pending transfer can own another Arc. Leave such descriptors
        // to normal last-owner destruction, even if surrounded by a run.
        if let Ok(socket) = Arc::try_unwrap(socket) {
            self.sockets.push(socket);
            if self.sockets.len() == MAX_BATCH {
                self.flush_with(close_run);
            }
        }
    }

    pub(super) fn finish(mut self) {
        self.flush_with(close_run);
    }

    fn flush_with(&mut self, mut close: impl FnMut(u32, u32) -> bool) {
        self.sockets.sort_unstable_by_key(AsRawFd::as_raw_fd);
        let mut sockets = self.sockets.drain(..).peekable();
        while let Some(socket) = sockets.next() {
            let first = socket.as_raw_fd() as u32;
            if sockets
                .peek()
                .is_none_or(|s| s.as_raw_fd() as u32 != first + 1)
            {
                continue;
            }
            // Transfer ownership only for a proven contiguous run. No
            // allocation or concurrent reuse is possible inside this run.
            let mut last = socket.into_raw_fd() as u32;
            while let Some(next) = sockets.next_if(|s| s.as_raw_fd() as u32 == last + 1) {
                last = next.into_raw_fd() as u32;
            }
            if !close(first, last) {
                // Old kernel, disabled syscall, or incompatible sandbox.
                // With flags=0, Linux reports range errors before closing
                // anything. Individual close errors are never retried.
                for fd in first..=last {
                    // SAFETY: each descriptor was consumed above exactly once.
                    unsafe {
                        libc::close(fd as libc::c_int);
                    }
                }
                self.enabled = false;
                break; // Drain drops all remaining sockets the usual way.
            }
        }
    }
}

fn close_run(first: u32, last: u32) -> bool {
    // SAFETY: private to the verified runs in flush_with. No pointers,
    // no UNSHARE/CLOEXEC flags, and no holes in the inclusive range.
    unsafe { libc::syscall(libc::SYS_close_range, first, last, 0u32) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Use a dedicated process so other harness threads cannot reuse a
    // released descriptor in the middle of the assertions.
    #[test]
    fn close_batches_respect_holes_shared_references_and_denied_syscalls() {
        const CHILD: &str = "MAIA_CLOSE_BATCH_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let name = std::thread::current().name().unwrap().to_owned();
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                result.status.success()
                    && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                "{result:?}"
            );
            return;
        }
        for fallback in [false, true] {
            let mut sockets = (0..9)
                .map(|_| Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap()))
                .collect::<Vec<_>>();
            let fds = sockets
                .iter()
                .map(|socket| socket.as_raw_fd())
                .collect::<Vec<_>>();
            let shared = sockets[5].clone();
            let gap = sockets.remove(2);
            let mut batch = CloseBatch::new(100_000);
            for socket in sockets.into_iter().rev() {
                batch.push(socket);
            }
            let mut calls = Vec::new();
            batch.flush_with(|start, end| {
                calls.push((start, end));
                !fallback && close_run(start, end)
            });
            assert!(!calls.is_empty());
            if fallback {
                assert_eq!(calls.len(), 1);
            }
            for (i, &fd) in fds.iter().enumerate() {
                // SAFETY: F_GETFD has no pointer arguments or side effects.
                let live = unsafe { libc::fcntl(fd, libc::F_GETFD) } >= 0;
                assert_eq!(live, matches!(i, 2 | 5), "{i}");
            }
            assert!(shared.local_addr().is_ok());
            assert!(gap.local_addr().is_ok());
        }
    }
}
