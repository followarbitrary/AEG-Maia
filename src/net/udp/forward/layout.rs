//! Geometry uses immutable, process-local values only. One shard per bank.
use super::*;

const REVISION: usize = 0;
const GENERATION: usize = 1;
const ROSTER: usize = 2;
const CHANGES: usize = 3;
const MEMBERS: usize = 8;
const WAKE_WORDS: usize = 8;
// Access IDs, like the endpoint claim IDs, occupy the low 63 bits.
pub(super) const INSTALLING: u64 = 1 << 63;

pub(super) struct Layout {
    pub(super) plan: Plan,
    pool: usize,
    ring: usize,
    pub(super) words: usize,
}

#[derive(Clone, Copy)]
pub(super) struct Roster {
    pub(super) workers: usize,
    base: usize,
}

impl Roster {
    pub(super) fn owner(self, q: usize) -> usize {
        (self.base + q) % self.workers
    }

    #[cfg(test)]
    pub(super) fn owned(self, reader: usize, count: usize) -> impl Iterator<Item = usize> {
        let first = (reader + self.workers - self.base) % self.workers;
        (first..count).step_by(self.workers)
    }

    /// Inbound order is increasing q, then increasing producer, skipping
    /// the owner itself. Each group uses its first ring's last cache line.
    pub(super) fn notice(self, source: usize, q: usize) -> ((usize, usize), u64) {
        let owner = self.owner(q);
        let width = self.workers - 1;
        let index = q / self.workers * width + source - usize::from(source > owner);
        let first = index & !63;
        let partition = first / width * self.workers + q % self.workers;
        let producer = first % width;
        (
            (producer + usize::from(producer >= owner), partition),
            1 << (index % 64),
        )
    }

    pub(super) fn new(plan: Plan, workers: usize, base: usize) -> io::Result<Self> {
        if workers == 0 || workers > plan.max_receivers || base >= workers {
            return Err(invalid("invalid UDP forwarding roster"));
        }
        Ok(Self { workers, base })
    }
}

#[derive(Clone)]
pub(super) enum Bank {
    Mapped(Region, usize),
    // The OS mapping is unsupported on macOS. Run the identical ring logic
    // there with a shared atomic allocation instead of skipping the tests.
    #[cfg(all(test, not(any(target_os = "linux", windows))))]
    Local(std::sync::Arc<[AtomicU64]>),
}

impl Bank {
    pub(super) fn words(&self) -> io::Result<&[AtomicU64]> {
        match self {
            Self::Mapped(region, bank) => region.atomic_words(*bank),
            #[cfg(all(test, not(any(target_os = "linux", windows))))]
            Self::Local(words) => Ok(words),
        }
    }
}

impl Plan {
    pub(crate) fn zone(self, name: &str) -> io::Result<ZoneSpec> {
        let layout = Layout::new(self)?;
        let capacity = ((self.partitions as u64) << 48)
            | ((self.max_receivers as u64) << 32)
            | self.descriptors as u64;
        let blocks = self
            .blocks
            .into_iter()
            .fold(0u64, |key, n| (key << 16) | n as u64);
        Ok(ZoneSpec::atomic(name, layout.words * 8)
            .sharded(2)
            .schema(3, capacity)
            .parameter(blocks))
    }

    fn check(self, region: &Region) -> io::Result<()> {
        let actual = region.spec();
        if !actual.matches_layout(self.zone(&actual.name)?) {
            return Err(invalid("incompatible UDP forwarding layout"));
        }
        Ok(())
    }

    /// Called by the supervisor only after the previous bank's detach or
    /// process-exit proofs. A new mapping is already zero-initialized.
    pub(crate) fn reset(self, region: &Region, bank: usize) -> io::Result<()> {
        self.check(region)?;
        Layout::new(self)?.reset(region.atomic_words(bank)?)
    }

    /// Revoke just one slot after all users of the affected directions
    /// stopped. Any uncompleted packets must already be accounted as lost or
    /// unknown. This is never a substitute for a successful drain.
    pub(crate) fn reset_member(
        self,
        region: &Region,
        bank: usize,
        reader: usize,
        old_access: u64,
    ) -> io::Result<()> {
        self.check(region)?;
        Layout::new(self)?.reset_member(region.atomic_words(bank)?, reader, old_access)
    }

    /// The master grants an installed member after checking its Ready
    /// message, before sending Serve. This is serialized with revocation.
    pub(crate) fn activate_member(
        self,
        region: &Region,
        bank: usize,
        reader: usize,
        access: u64,
    ) -> io::Result<()> {
        self.check(region)?;
        Layout::new(self)?.activate_member(region.atomic_words(bank)?, reader, access)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn attach(
        self,
        region: Region,
        generation: u64,
        workers: usize,
        base: usize,
        reader: usize,
        access: u64,
        bank: usize,
    ) -> io::Result<Forward> {
        self.check(&region)?;
        Layout::new(self)?.install(
            Bank::Mapped(region, bank),
            generation,
            Roster::new(self, workers, base)?,
            reader,
            access,
        )
    }
}

impl Layout {
    pub(super) fn new(plan: Plan) -> io::Result<Self> {
        let w = plan.max_receivers;
        let q = plan.partitions;
        if w == 0
            || q == 0
            || w > u16::MAX as usize
            || q > u16::MAX as usize
            || plan.descriptors == 0
            || plan.descriptors > u32::MAX as usize
            || plan
                .blocks
                .iter()
                .any(|&n| n < q - q / w || n > u16::MAX as usize)
        {
            return Err(invalid(
                "invalid UDP forwarding capacity or missing partition reserve",
            ));
        }
        // Compute in u128, including the mapping's two shards. All inputs
        // were checked above to fit in 16 or 32 bits.
        let pool: u128 = plan
            .blocks
            .into_iter()
            .zip(SIZES)
            .map(|(n, size)| (n as u128) * (size as u128 / 8 + 2))
            .sum();
        let ring = HEADER as u128 + DESCRIPTOR as u128 * plan.descriptors as u128;
        let words = MEMBERS as u128
            + w as u128 * (2 + WAKE_WORDS as u128 + pool)
            + q as u128 * ((w - 1) as u128 * ring + 1);
        if words > isize::MAX as u128 / 16 {
            return Err(invalid("UDP forwarding zone overflow"));
        }
        Ok(Self {
            plan,
            pool: pool as usize,
            ring: ring as usize,
            words: words as usize,
        })
    }

    pub(super) fn generation(words: &[AtomicU64]) -> u64 {
        words[GENERATION].load(Acquire)
    }

    pub(super) fn revision(words: &[AtomicU64]) -> u64 {
        words[REVISION].load(Acquire)
    }

    pub(super) fn changes(words: &[AtomicU64]) -> u64 {
        words[CHANGES].load(Acquire)
    }

    pub(super) fn installed(words: &[AtomicU64], r: usize) -> u64 {
        words[MEMBERS + r * 2].load(Acquire) & !INSTALLING
    }

    pub(super) fn access(words: &[AtomicU64], r: usize) -> u64 {
        let current = words[MEMBERS + r * 2].load(Acquire);
        let revoked = words[MEMBERS + 2 * r + 1].load(SeqCst);
        if current & INSTALLING != 0 || current <= revoked {
            0
        } else {
            current
        }
    }

    // Process sleep state, loopback target and per-listener credit demand.
    // Separate hot writers by a cache line, preserving the old identity table.
    pub(super) fn wake(words: &[AtomicU64], max: usize, reader: usize) -> &[AtomicU64] {
        let offset = MEMBERS + 2 * max + reader * WAKE_WORDS;
        &words[offset..offset + WAKE_WORDS]
    }

    // The original partition epoch inherits the member grant (zero
    // override). Only the assigned owner may close/reopen it. The high
    // bit suppresses all local and remote admissions during retirement.
    pub(super) fn epoch<'a>(&self, words: &'a [AtomicU64], q: usize) -> &'a AtomicU64 {
        &words[self.words - self.plan.partitions + q]
    }
    pub(super) fn target(&self, words: &[AtomicU64], roster: Roster, q: usize) -> u64 {
        let owner = Self::access(words, roster.owner(q));
        let epoch = self.epoch(words, q).load(SeqCst);
        if owner == 0 || epoch & INSTALLING != 0 {
            0
        } else if epoch == 0 {
            owner
        } else {
            epoch
        }
    }
    pub(super) fn changed(words: &[AtomicU64]) {
        words[CHANGES].fetch_add(1, Release);
    }

    pub(super) fn pool<'a>(&self, words: &'a [AtomicU64], source: usize) -> packet::Payload<'a> {
        let start = MEMBERS + self.plan.max_receivers * (2 + WAKE_WORDS) + source * self.pool;
        packet::Payload {
            words: &words[start..start + self.pool],
            blocks: self.plan.blocks,
        }
    }

    fn ring_by_index<'a>(&self, words: &'a [AtomicU64], index: usize) -> &'a [AtomicU64] {
        let start =
            MEMBERS + self.plan.max_receivers * (2 + WAKE_WORDS + self.pool) + index * self.ring;
        &words[start..start + self.ring]
    }

    pub(super) fn ring<'a>(
        &self,
        words: &'a [AtomicU64],
        roster: Roster,
        r: usize,
        q: usize,
    ) -> &'a [AtomicU64] {
        let owner = roster.owner(q);
        debug_assert_ne!(owner, r);
        let index = q * (self.plan.max_receivers - 1) + r - usize::from(r > owner);
        self.ring_by_index(words, index)
    }

    pub(super) fn reset_ring(ring: &[AtomicU64]) {
        // Old payload and descriptors are unreachable until republished.
        for i in [PUBLISHED, RETURNED, SETTLED, DETACHED] {
            ring[i].store(0, Release);
        }
    }

    pub(super) fn reset(&self, words: &[AtomicU64]) -> io::Result<()> {
        let revision = Self::revision(words)
            .checked_add(1)
            .ok_or_else(|| invalid("UDP bank version exhausted"))?;
        words[REVISION].store(revision, Release);
        for word in &words[GENERATION..MEMBERS + self.plan.max_receivers * (2 + WAKE_WORDS)] {
            word.store(0, Relaxed);
        }
        for q in 0..self.plan.partitions {
            self.epoch(words, q).store(0, Relaxed);
        }
        for i in 0..self.plan.partitions * (self.plan.max_receivers - 1) {
            let ring = self.ring_by_index(words, i);
            ring[WRITING].store(0, Relaxed);
            ring[READING].store(0, Relaxed);
            // Only a full bank reset can clear this word. Other members
            // may still be publishing to the same group during a repair.
            ring[NOTICES].store(0, Relaxed);
            ring[CREDITS].store(0, Relaxed);
            Self::reset_ring(ring);
        }
        Ok(())
    }

    pub(super) fn reset_member(&self, words: &[AtomicU64], r: usize, old: u64) -> io::Result<()> {
        let key = words[ROSTER].load(Acquire);
        if r >= self.plan.max_receivers || old == 0 || old >= INSTALLING {
            return Err(invalid("expired UDP member reset"));
        }
        let index = MEMBERS + 2 * r;
        if key == 0 {
            // The first process can exit before publishing this listener's
            // roster. No directions exist yet, but its grant is still spent.
            words[index + 1].fetch_max(old, SeqCst);
            return Ok(());
        }
        let roster = Roster::new(self.plan, (key >> 32) as usize, key as u32 as usize)?;
        if r >= roster.workers {
            return Err(invalid("expired UDP member reset"));
        }
        let current = Self::installed(words, r);
        if current == 0 {
            // Death before install, or a retry after this listener finished.
            words[index + 1].fetch_max(old, SeqCst);
            return Ok(());
        }
        if current != old {
            return Err(invalid("expired UDP member reset"));
        }
        if words[index + 1].fetch_max(old, SeqCst) < old {
            words[CHANGES].fetch_add(1, Release);
        }
        for q in 0..self.plan.partitions {
            if roster.owner(q) == r {
                for other in 0..roster.workers {
                    if other != r {
                        let ring = self.ring(words, roster, other, q);
                        if Self::access(words, other) != 0 && ring[WRITING].load(SeqCst) != 0 {
                            return Err(io::ErrorKind::WouldBlock.into());
                        }
                        ring[READING].store(0, SeqCst);
                        Self::reset_ring(ring);
                    }
                }
            } else {
                let ring = self.ring(words, roster, r, q);
                if Self::access(words, roster.owner(q)) != 0
                    && (ring[READING].load(SeqCst) != 0
                        || ring[SETTLED].load(Acquire) != ring[RETURNED].load(Acquire))
                {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                ring[WRITING].store(0, SeqCst);
                Self::reset_ring(ring);
            }
        }
        // An entirely new member starts from its own access. A sibling
        // owner (including its private partition epochs) stays untouched.
        for q in 0..self.plan.partitions {
            if roster.owner(q) == r {
                // A producer may still hold a pre-receive sample for a
                // child grant newer than the retired process grant.
                let epoch = self.epoch(words, q).swap(0, SeqCst) & !INSTALLING;
                if epoch > old {
                    words[index + 1].fetch_max(epoch, SeqCst);
                }
            }
        }
        for word in Self::wake(words, self.plan.max_receivers, r) {
            word.store(0, SeqCst);
        }
        words[index].store(0, Release);
        Ok(())
    }

    pub(super) fn activate_member(
        &self,
        words: &[AtomicU64],
        r: usize,
        access: u64,
    ) -> io::Result<()> {
        let workers = (words[ROSTER].load(Acquire) >> 32) as usize;
        if r >= workers || workers > self.plan.max_receivers || access == 0 || access >= INSTALLING
        {
            return Err(invalid("invalid UDP activation"));
        }
        let member = MEMBERS + 2 * r;
        if words[member + 1].load(SeqCst) >= access {
            return Err(invalid("expired UDP activation"));
        }
        match words[member].compare_exchange(access | INSTALLING, access, AcqRel, Acquire) {
            Ok(_) => {
                words[CHANGES].fetch_add(1, Release);
                Ok(())
            }
            Err(current) if current == access => Ok(()),
            Err(_) => Err(invalid("replaced UDP activation")),
        }
    }

    pub(super) fn install(
        self,
        bank: Bank,
        generation: u64,
        roster: Roster,
        reader: usize,
        access: u64,
    ) -> io::Result<Forward> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        if generation == 0 || reader >= roster.workers || access == 0 || access >= INSTALLING {
            return Err(invalid("invalid UDP forwarding identity"));
        }
        let words = bank.words()?;
        let revision = Self::revision(words);
        let member = MEMBERS + reader * 2;
        if words[member + 1].load(Acquire) >= access {
            return Err(invalid("stale UDP forwarding access"));
        }
        // Co-installation in different processes is safe only for identical
        // plans. The supervisor serializes resets against all installations.
        let key = (roster.workers as u64) << 32 | roster.base as u64;
        for (i, value) in [(GENERATION, generation), (ROSTER, key)] {
            if let Err(v) = words[i].compare_exchange(0, value, AcqRel, Acquire) {
                if v != value {
                    return Err(invalid("inconsistent UDP forwarding generation or roster"));
                }
            }
        }
        let receiver = crate::net::udp::fetch_increment_below(&NEXT, u64::MAX, SeqCst, SeqCst)
            .ok_or_else(|| invalid("UDP attachment counter exhausted"))?;
        let mut remote = 0;
        let mut outputs = Vec::with_capacity(self.plan.partitions);
        for q in 0..self.plan.partitions {
            let reserved = remote;
            let size = if roster.owner(q) != reader {
                remote += 1;
                self.plan.descriptors
            } else {
                0
            };
            outputs.push(Output {
                peer: 0,
                reserved,
                reclaimed: 0,
                loans: std::collections::VecDeque::with_capacity(size),
            });
        }
        let pool = Pool::new(self.plan.blocks, remote);
        words[member]
            .compare_exchange(0, access | INSTALLING, AcqRel, Acquire)
            .map_err(|_| invalid("duplicate UDP forwarding attachment"))?;
        Ok(Forward {
            bank,
            layout: self,
            roster,
            generation,
            revision,
            reader,
            access,
            receiver,
            pool,
            outputs,
            reclaim_cursor: 0,
            wake: None,
        })
    }
}

#[cfg(test)]
impl Forward {
    /// An imported mapping is not a routing grant. In particular a replacement
    /// must finish restoring its upstream sockets before peers can publish.
    pub(crate) fn activate(&self) -> io::Result<()> {
        let words = self.bank.words()?;
        if Layout::revision(words) != self.revision || Layout::generation(words) != self.generation
        {
            return Err(invalid("expired UDP activation"));
        }
        self.layout.activate_member(words, self.reader, self.access)
    }
}
