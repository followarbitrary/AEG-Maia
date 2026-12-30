//! Worker-local limits. Permits follow the actual lifetime of exchanges and
//! sockets, including pending connects, response readers and idle pool entries.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Debug)]
pub(super) struct Limit {
    max: usize,
    used: AtomicUsize,
}

#[derive(Debug)]
pub(super) struct Permit(Arc<Limit>);

impl Limit {
    pub(super) fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            max,
            used: AtomicUsize::new(0),
        })
    }

    pub(super) fn used(&self) -> usize {
        self.used.load(Relaxed)
    }

    pub(super) fn full(&self) -> bool {
        self.used() >= self.max
    }

    pub(super) fn acquire(self: &Arc<Self>) -> Option<Permit> {
        crate::admission::try_update_count(&self.used, |used| (used < self.max).then(|| used + 1))?;
        Some(Permit(self.clone()))
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.used.fetch_sub(1, Relaxed);
    }
}

#[derive(Debug)]
pub(crate) struct WorkerLimit {
    active: Arc<Limit>,
    rejected: AtomicUsize,
}

impl WorkerLimit {
    pub(crate) fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            active: Limit::new(max),
            rejected: AtomicUsize::new(0),
        })
    }

    pub(super) fn acquire(&self) -> Result<Permit, u16> {
        self.active.acquire().ok_or_else(|| self.reject())
    }

    pub(super) fn reject(&self) -> u16 {
        self.rejected.fetch_add(1, Relaxed);
        503
    }

    pub(crate) fn rejected(&self) -> usize {
        self.rejected.load(Relaxed)
    }
}

// Leave half the remaining descriptors for accepted sockets and a margin for
// control channels, logging and files. This is a startup estimate, not a claim
// on resources used independently by other modules.
#[cfg(any(unix, test))]
fn socket_budget(soft: usize, open: usize) -> usize {
    soft.saturating_sub(open).saturating_sub(32) / 2
}

pub(super) fn socket_limit() -> Arc<Limit> {
    #[cfg(unix)]
    {
        let mut rlim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes only to the supplied initialized rlimit.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) } == 0 {
            let soft = usize::try_from(rlim.rlim_cur).unwrap_or(usize::MAX);
            #[cfg(target_os = "linux")]
            let open = std::fs::read_dir("/proc/self/fd").map_or(0, Iterator::count);
            #[cfg(not(target_os = "linux"))]
            let open = 0;
            return Limit::new(socket_budget(soft, open));
        }
    }
    // Configured worker, idle and health limits still apply.
    Limit::new(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_socket_limit_rejects_without_wrapping() {
        let limit = Limit::new(usize::MAX);
        limit.used.store(usize::MAX - 1, Relaxed);
        let last = limit.acquire().unwrap();
        assert!(limit.acquire().is_none());
        assert_eq!(limit.used(), usize::MAX);
        drop(last);
        assert_eq!(limit.used(), usize::MAX - 1);
    }

    #[test]
    fn proxy_concurrency_fd_headroom_covers_idle_and_active_sockets() {
        assert_eq!(socket_budget(1024, 32), 480);
        assert_eq!(socket_budget(16, 32), 0);
        let bound = Limit::new(1);
        let slot = bound.acquire().unwrap();
        assert!(bound.full());
        assert!(bound.acquire().is_none());
        drop(slot);
        assert!(bound.acquire().is_some());
    }
}
