//! One writer under the issuer guards, many background readers. Never pass private
//! keys via peer datagrams, the control channel, or configuration snapshots.
use crate::{config::Settings, now, store};
use aeg_maia::{
    logging::Logger,
    memory::Region,
    module::{PeerDirectory, WorkerContext},
    net::tls::CertificatePublisher,
    peer::PeerTransport,
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::SeqCst},
};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub(crate) const HINT: &[u8] = b"published";
pub(crate) const LIMIT: usize = 32 * 1024;
// Per shard: monotonic selector, then two slots. Each slot contains generation,
// provider identity, two packed u32 lengths, and the concatenated PEM bytes.
const HEADER: usize = 8 + 32 + 8;
const SLOT: usize = HEADER + LIMIT;
pub(crate) const BYTES: usize = 8 + 2 * SLOT;

struct Mailbox {
    region: Region,
    generation: u64,
}

impl Mailbox {
    fn word(&self, index: usize, offset: usize) -> &AtomicU64 {
        self.region
            .atomic(index, offset)
            .expect("validated certificate layout")
    }

    fn version(&self, index: usize) -> u64 {
        self.word(index, 0).load(SeqCst)
    }

    fn base(version: u64) -> usize {
        8 + (version & 1) as usize * SLOT
    }

    fn write(
        &self,
        index: usize,
        identity: &[u8; 32],
        chain: &[u8],
        key: &[u8],
    ) -> Result<(), String> {
        if chain.is_empty() || key.is_empty() || chain.len() + key.len() > LIMIT {
            return Err("invalid ACME PEM size".into());
        }
        let previous = self.version(index);
        let next = previous
            .checked_add(1)
            .filter(|v| *v < u64::MAX)
            .ok_or("certificate version exhausted")?;
        let base = Self::base(next);
        let mut data = Vec::with_capacity(SLOT);
        data.extend_from_slice(&self.generation.to_le_bytes());
        data.extend_from_slice(identity);
        data.extend_from_slice(&(chain.len() as u32).to_le_bytes());
        data.extend_from_slice(&(key.len() as u32).to_le_bytes());
        data.extend_from_slice(chain);
        data.extend_from_slice(key);
        // Clear the tail, including remnants of interrupted writes.
        data.resize(SLOT, 0);
        for (i, &chunk) in data.as_chunks::<8>().0.iter().enumerate() {
            self.word(index, base + i * 8)
                .store(u64::from_le_bytes(chunk), SeqCst);
        }
        self.word(index, 0).store(next, SeqCst);
        self.erase(index, Self::base(previous));
        Ok(())
    }

    fn retire(&self, index: usize) {
        // First expose a blank slot so a concurrent snapshot will fail its
        // serial check. Scrub both slots even after an interrupted first write.
        let old = self.version(index);
        let next = old.saturating_add(1);
        self.erase(index, Self::base(next));
        self.word(index, 0).store(next, SeqCst);
        self.erase(index, Self::base(old));
    }

    fn erase(&self, index: usize, base: usize) {
        for i in (0..SLOT).step_by(8) {
            self.word(index, base + i).store(0, SeqCst);
        }
    }

    fn read(&self, index: usize, identity: &[u8; 32], version: u64) -> Option<(Vec<u8>, usize)> {
        let base = Self::base(version);
        if self.word(index, base).load(SeqCst) != self.generation
            || identity
                .as_chunks::<8>()
                .0
                .iter()
                .enumerate()
                .any(|(i, &chunk)| {
                    self.word(index, base + 8 + i * 8)
                        .load(SeqCst)
                        .to_le_bytes()
                        != chunk
                })
        {
            return None;
        }
        let lengths = self.word(index, base + 40).load(SeqCst);
        let chain = lengths as u32 as usize;
        let key = (lengths >> 32) as usize;
        let len = chain.checked_add(key)?;
        if chain == 0 || key == 0 || len > LIMIT {
            return None;
        }
        let mut pem = Vec::with_capacity(len.next_multiple_of(8));
        for i in (0..len).step_by(8) {
            pem.extend_from_slice(
                &self
                    .word(index, base + HEADER + i)
                    .load(SeqCst)
                    .to_le_bytes(),
            );
        }
        pem.truncate(len);
        // A newer publication may already have recycled this slot.
        (self.version(index) == version).then_some((pem, chain))
    }
}

pub(crate) struct Distribution {
    peer_generation: u64,
    mailbox: Mailbox,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    slot: usize,
    wake: Arc<Notify>,
}

struct Local {
    publisher: CertificatePublisher,
    identity: [u8; 32],
    activation: Activation,
    loaded: Option<String>,
}

// A transient local rejection (e.g. a backward clock step) must not
// acknowledge a version. Bound repeated parsing and logging, but always
// let a newer publication supersede the failed one immediately.
struct Activation {
    seen: u64,
    retry: Option<(u64, Instant)>,
}

impl Activation {
    fn pending(&self, version: u64) -> bool {
        version > self.seen
            && self
                .retry
                .is_none_or(|(failed, at)| version != failed || Instant::now() >= at)
    }

    fn failed(&mut self, version: u64) {
        self.retry = Some((version, Instant::now() + Duration::from_secs(60)));
    }
}

pub(crate) struct Receiver {
    bus: Arc<Distribution>,
    local: Vec<Local>,
    logger: Logger,
}

impl Distribution {
    pub fn attach(
        ctx: &WorkerContext,
        settings: &Settings,
        wake: Arc<Notify>,
    ) -> Result<(Arc<Self>, Receiver), String> {
        let bus = Arc::new(Self {
            mailbox: Mailbox {
                region: ctx
                    .shared
                    .region("acme::certificates")
                    .map_err(|e| e.to_string())?,
                generation: ctx.shared.generation_id(ctx.generation),
            },
            peer_generation: ctx.generation,
            peers: ctx.peers.clone(),
            transport: ctx.peer_transport.clone(),
            slot: ctx.slot,
            wake,
        });
        let mut local = Vec::new();
        for (i, cert) in settings.certificates.iter().enumerate() {
            let publisher = ctx.tls.publisher("acme", &cert.name)?;
            // Observe the selector BEFORE opening .current. A concurrent
            // publication either appears on disk or wakes us with a new serial.
            let seen = bus.mailbox.version(i);
            let mut loaded = None;
            if let Some(id) = store::current(settings, cert, &mut vec![])? {
                let pair = store::restore(settings, cert, &id)?;
                if pair.life.end > now() {
                    publisher.publish(1, &pair.chain, &pair.key)?;
                    loaded = Some(id);
                }
            }
            local.push(Local {
                publisher,
                identity: store::identity(settings, cert),
                activation: Activation { seen, retry: None },
                loaded,
            });
        }
        Ok((
            bus.clone(),
            Receiver {
                bus,
                local,
                logger: ctx.logger.clone(),
            },
        ))
    }

    pub fn publish(
        &self,
        index: usize,
        identity: &[u8; 32],
        chain: &[u8],
        key: &[u8],
    ) -> Result<(), String> {
        self.mailbox.write(index, identity, chain, key)?;
        self.wake.notify_one();
        for peer in self.peers.peers() {
            if peer.slot != self.slot && peer.generation == self.peer_generation {
                // Lost hints are harmless. Every worker also polls the selector.
                let _ = self.transport.try_send(&peer, "acme", HINT);
            }
        }
        Ok(())
    }

    pub fn retire(&self, index: usize) {
        self.mailbox.retire(index);
    }

    pub fn clear_unused(&self, count: usize) {
        for index in count..self.mailbox.region.spec().shards {
            self.mailbox.retire(index);
        }
    }
}

impl Receiver {
    pub async fn run(mut self) {
        loop {
            self.bus.wake.notified().await;
            for (index, entry) in self.local.iter_mut().enumerate() {
                let mailbox = &self.bus.mailbox;
                let version = mailbox.version(index);
                if !entry.activation.pending(version) {
                    continue;
                }
                let Some((pem, boundary)) = mailbox.read(index, &entry.identity, version) else {
                    continue;
                };
                let (chain, key) = pem.split_at(boundary);
                let id = store::hash(chain);
                if entry.loaded.as_ref() != Some(&id) {
                    match entry.publisher.publish(version + 1, chain, key) {
                        Ok(()) => entry.loaded = Some(id),
                        Err(e) => {
                            let _ = self.logger.error(
                                "acme",
                                format_args!("cannot activate certificate {index}: {e}"),
                            );
                            entry.activation.failed(version);
                            continue;
                        }
                    }
                }
                entry.activation = Activation {
                    seen: version,
                    retry: None,
                };
            }
        }
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use aeg_maia::memory::{SharedMemory, ZoneSpec};

    #[test]
    fn a_rejected_activation_retries_without_blocking_a_newer_version() {
        let mut activation = Activation {
            seen: 4,
            retry: None,
        };
        assert!(!activation.pending(4));
        assert!(activation.pending(5));
        activation.failed(5);
        assert!(!activation.pending(5));
        assert!(activation.pending(6));
        activation.retry = Some((5, Instant::now()));
        assert!(activation.pending(5));
    }

    fn mailbox() -> Mailbox {
        let plan = [ZoneSpec::atomic("test", BYTES).sharded(2)];
        let memory = Arc::new(SharedMemory::create_with_zones(BYTES * 3, &plan).unwrap());
        Mailbox {
            region: memory.region("test").unwrap(),
            generation: 3,
        }
    }

    #[test]
    fn snapshots_are_bound_to_slot_identity_generation_and_version() {
        let mut bus = mailbox();
        let identity = [3; 32];
        bus.write(0, &identity, b"one", b"first").unwrap();
        let first = bus.version(0);
        assert_eq!(
            bus.read(0, &identity, first),
            Some((b"onefirst".to_vec(), 3))
        );
        assert!(bus.read(1, &identity, first).is_none());
        assert!(bus.read(0, &[2; 32], first).is_none());
        bus.generation += 1;
        assert!(bus.read(0, &identity, first).is_none());
        assert!(bus.write(0, &identity, &vec![4; LIMIT], b"x").is_err());
        assert_eq!(bus.version(0), first);
        bus.write(0, &identity, b"two", b"second").unwrap();
        let base = Mailbox::base(first);
        assert!(
            (0..SLOT)
                .step_by(8)
                .all(|i| bus.word(0, base + i).load(SeqCst) == 0)
        );
        bus.write(0, &identity, b"three", b"third").unwrap();
        assert!(bus.read(0, &identity, first).is_none());
        assert_eq!(
            bus.read(0, &identity, bus.version(0)),
            Some((b"threethird".to_vec(), 5))
        );
        bus.retire(0);
        assert!(
            (8..BYTES)
                .step_by(8)
                .all(|i| bus.word(0, i).load(SeqCst) == 0)
        );
    }

    #[test]
    fn rapid_updates_never_mix_chain_and_key() {
        let bus = mailbox();
        let identity = [17; 32];
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                for serial in 1..=50 {
                    bus.write(0, &identity, &[serial; 121], &[serial; 39])
                        .unwrap();
                }
            });
            loop {
                let version = bus.version(0);
                if let Some((pem, boundary)) = bus.read(0, &identity, version) {
                    assert_eq!(boundary, 121);
                    assert_eq!(pem.as_slice(), &[version as u8; 160]);
                    if version == 50 {
                        break;
                    }
                }
                if writer.is_finished() {
                    let last = bus.version(0);
                    assert_eq!(last, 50);
                    assert_eq!(bus.read(0, &identity, last), Some((vec![50; 160], 121)));
                    break;
                }
            }
        });
    }
}
