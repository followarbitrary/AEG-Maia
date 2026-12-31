//! One snapshot per attempt. The clock is read only on lifecycle events.
#[derive(Default)]
pub(super) struct Timing {
    pub generation: u64,
    pub start: u64,
    pub fork_done: u64,
    pub pause: u64,
    pub commit: u64,
    pub first_read: u64,
    pub covered: u64,
    pub retired: u64,
}

impl Timing {
    pub fn begin() -> Self {
        Self {
            start: now_us(),
            ..Self::default()
        }
    }
    pub fn spawned(&mut self, generation: u64) {
        self.generation = generation;
        self.fork_done = now_us();
    }
    pub fn awaiting_coverage(&self, generation: u64) -> bool {
        self.generation == generation && self.commit != 0 && self.covered == 0
    }
    pub fn reading(&mut self, attempt: u64) {
        if self.awaiting_coverage(attempt) && self.first_read == 0 {
            self.first_read = now_us();
        }
    }
    pub fn retire(&mut self, generation: u64) {
        if self.generation > generation && self.commit != 0 {
            self.retired = now_us();
        }
    }
}

pub(super) use super::super::store::now_us;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handoff_and_expiration_clocks_share_the_same_origin() {
        let before = crate::process::udp::store::now_ms();
        let observed = now_us() / 1000;
        let after = crate::process::udp::store::now_ms();
        assert!((before..=after).contains(&observed));
    }
    #[test]
    fn attempts_ignore_stale_replies_exits_and_restarts() {
        let mut t = Timing::begin();
        t.spawned(3);
        t.reading(3);
        t.retire(2);
        assert_eq!((t.first_read, t.retired), (0, 0));
        t.commit = now_us();
        t.reading(1);
        t.retire(3);
        assert_eq!((t.first_read, t.retired), (0, 0));
        t.reading(3);
        t.retire(2);
        assert!(t.first_read >= t.commit && t.retired >= t.first_read);
        let first = t.first_read;
        t.covered = now_us();
        t.reading(3);
        assert_eq!(t.first_read, first);
        assert!(!t.awaiting_coverage(3));
    }
}
