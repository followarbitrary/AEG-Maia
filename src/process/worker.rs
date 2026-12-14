use super::{
    Result,
    acceptor::Acceptor,
    protocol::{FailureFrame, InitFrame, PeerKey, RemovePeerFrame, Wire, WorkerIdentity},
};
use crate::{
    event::EventBus,
    logging::{Level, Logger},
    memory::{BufferPool, SharedMemory},
    module::{PeerDirectory, PeerInfo, Registry, WorkerContext},
    net::{Connector, ListenerBinding},
    peer::linux::PeerInbox,
    platform::{Channel, Poller, reset_worker_signals},
};
use std::{
    collections::{BTreeMap, VecDeque},
    net::TcpListener,
    os::fd::AsRawFd,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

struct PeerTable {
    entries: Mutex<BTreeMap<usize, PeerInfo>>,
}
impl PeerTable {
    fn new(snapshot: Vec<PeerInfo>) -> Self {
        Self {
            entries: Mutex::new(snapshot.into_iter().map(|info| (info.slot, info)).collect()),
        }
    }

    fn add(&self, own_slot: usize, info: PeerInfo) {
        if info.slot == own_slot {
            return;
        }
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries
            .get(&info.slot)
            .is_none_or(|old| old.incarnation < info.incarnation)
        {
            entries.insert(info.slot, info);
        }
    }

    fn remove(&self, peer: PeerKey) {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries
            .get(&peer.slot)
            .is_some_and(|info| info.incarnation == peer.incarnation)
        {
            entries.remove(&peer.slot);
        }
    }
}
impl PeerDirectory for PeerTable {
    fn peers(&self) -> Vec<PeerInfo> {
        self.entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }
}

pub(super) fn run(
    channel: Channel,
    inherited_peers: Vec<PeerInfo>,
    peer_inbox: PeerInbox,
    listeners: Vec<(ListenerBinding, TcpListener)>,
    shared: Arc<SharedMemory>,
    registry: &Registry,
    logger: Logger,
) -> Result<()> {
    reset_worker_signals()?;
    let mut poller = Poller::new()?;
    poller.add(channel.as_raw_fd(), 0)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let (config, slot, generation, incarnation) = loop {
        match channel.recv::<Wire>()? {
            Some(packet) => match packet.message {
                Wire::Init(InitFrame {
                    config,
                    worker:
                        WorkerIdentity {
                            slot,
                            generation,
                            incarnation,
                        },
                }) => break (config, slot, generation, incarnation),
                _ => return Err("expected initial binary configuration snapshot".into()),
            },
            None => {
                if Instant::now() >= deadline {
                    return Err("initial snapshot timeout".into());
                }
                poller.wait(20)?;
            }
        }
    };
    config.validate()?;
    let peers = Arc::new(PeerTable::new(inherited_peers));
    let peer_socket = Arc::new(
        peer_inbox.into_transport(
            PeerInfo {
                slot,
                pid: std::process::id() as i32,
                generation,
                incarnation,
            },
            peers.clone(),
            registry
                .modules()
                .iter()
                .map(|m| m.name().to_owned())
                .collect(),
        ),
    );
    const PEER_TOKEN: u64 = u64::MAX;
    poller.add(peer_socket.as_raw_fd(), PEER_TOKEN)?;
    let mut acceptor = Acceptor::new(listeners, registry)?;
    let pool = BufferPool::new(
        config.memory.pool_max_cached_bytes,
        Duration::from_millis(config.memory.pool_idle_ms),
    );
    let timer_backend = config.timer.backend;
    let ctx = WorkerContext {
        slot,
        generation,
        config: Arc::from(config),
        // Reuse the master-prepared snapshot; never register getters again after fork.
        variables: logger.variables().clone(),
        logger,
        events: Arc::new(EventBus::new()),
        // Construct a fresh queue after fork; no master timer state is inherited.
        timers: crate::timer::TimerService::with_backend(timer_backend),
        pool,
        shared,
        // Worker-local outbound connections are created only after fork.
        connector: Connector::new(),
        accepting: AtomicBool::new(false),
        peers: peers.clone(),
        peer_transport: peer_socket.clone(),
    };
    // Also break callback/service reference cycles on startup failure or unwinding.
    // Declared after ctx so it runs before the context is dropped, after stop hooks.
    struct TimerShutdown<'a>(&'a crate::timer::TimerService);
    impl Drop for TimerShutdown<'_> {
        fn drop(&mut self) {
            self.0.shutdown();
        }
    }
    let _timers = TimerShutdown(&ctx.timers);
    // Construct the nested readiness descriptor only in the worker, after fork.
    const NETWORK_TOKEN: u64 = u64::MAX - 1;
    poller.add(ctx.connector.reactor_fd()?, NETWORK_TOKEN)?;
    for (started, module) in registry.modules().iter().enumerate() {
        if let Err(error) = module.start(&ctx) {
            module.stop(&ctx);
            for other in registry.modules()[..started].iter().rev() {
                other.stop(&ctx);
            }
            // A Failed report allows the master to kill this child immediately.
            // Finish timer cleanup before publishing that report, not only on return.
            ctx.timers.shutdown();
            let _ = channel.send(
                &Wire::Failed(FailureFrame {
                    message: format!("module {}: {error}", module.name()),
                }),
                None,
            );
            return Err(error.into());
        }
    }
    let result = (|| -> Result<()> {
        let mut outgoing = VecDeque::from([Wire::Ready]);
        let mut draining = false;
        let mut ready_tokens = Vec::new();
        let mut last_reclaim = Instant::now();
        loop {
            while let Some(message) = outgoing.front() {
                match channel.send(message, None) {
                    Ok(()) => {
                        outgoing.pop_front();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e.into()),
                }
            }
            for _ in 0..64 {
                let Some(packet) = channel.recv::<Wire>()? else {
                    break;
                };
                match packet.message {
                    Wire::Activate if !draining => {
                        acceptor.activate(&poller)?;
                        ctx.accepting.store(true, Ordering::Release);
                        outgoing.push_back(Wire::Activated);
                    }
                    Wire::Quit => {
                        if !draining {
                            draining = true;
                            ctx.accepting.store(false, Ordering::Release);
                            acceptor.quiesce(&poller)?;
                            outgoing.push_back(Wire::Quiesced);
                            for module in registry.modules().iter().rev() {
                                module.quiesce(&ctx);
                            }
                            ctx.logger.report(
                                Level::Info,
                                "worker",
                                format_args!(
                                    "worker: draining generation={generation} slot={slot}"
                                ),
                            );
                        }
                    }
                    Wire::AddPeer(info) => {
                        peers.add(slot, info);
                    }
                    Wire::RemovePeer(RemovePeerFrame { peer }) => {
                        peers.remove(peer);
                    }
                    _ => {}
                }
            }
            // Control is processed first. Bound direct-message work so a busy
            // mailbox cannot starve lifecycle handling, accepts or module ticks.
            if ready_tokens.contains(&PEER_TOKEN) {
                for _ in 0..16 {
                    let (target, message) = match peer_socket.recv() {
                        Ok(Some(message)) => message,
                        Ok(None) => break,
                        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => continue,
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(error.into()),
                    };
                    if let Some(module) = registry.modules().iter().find(|m| m.name() == target) {
                        if let Err(error) = module.on_peer_message(message, &ctx) {
                            ctx.logger.report(
                                Level::Warn,
                                "worker",
                                format_args!("worker: peer callback module={target}: {error}"),
                            );
                        }
                    }
                }
            }
            if ready_tokens.contains(&NETWORK_TOKEN) {
                ctx.connector.dispatch_network_events()?;
            }
            ready_tokens.retain(|token| *token != PEER_TOKEN && *token != NETWORK_TOKEN);
            if !draining && ctx.accepting.load(Ordering::Acquire) {
                acceptor.dispatch(&ready_tokens, &ctx.shared, registry, &ctx, &poller)?;
            }
            ready_tokens.clear();
            // Bound both cascades (256 node moves) and callbacks (64), plus a soft
            // 1ms turn limit. Partial cascades resume after business I/O gets a turn.
            // Timer callbacks still remain available for in-flight work during drain.
            ctx.timers
                .dispatch_with_budget(crate::timer::DispatchBudget::default());
            for module in registry.modules() {
                module.tick(&ctx)?;
            }
            // No socket I/O: notice new registrations, writes and handshake timeouts.
            ctx.connector.service_connections()?;
            if draining && registry.modules().iter().all(|m| m.is_drained()) {
                return Ok(());
            }
            if last_reclaim.elapsed() >= Duration::from_millis(100) {
                ctx.pool.reclaim_idle();
                last_reclaim = Instant::now();
            }
            // epoll uses whole milliseconds. Round up, retaining the existing 10ms
            // module-tick cap; due maintenance/callback backlog must not sleep at all.
            let timeout = ctx.timers.next_timeout(Duration::from_millis(10));
            let timeout_ms = timeout.as_nanos().div_ceil(1_000_000).min(10) as i32;
            match poller.wait(timeout_ms) {
                Ok(tokens) => ready_tokens = tokens,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
    })();
    ctx.accepting.store(false, Ordering::Release);
    for module in registry.modules().iter().rev() {
        module.stop(&ctx);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(slot: usize, generation: u64, incarnation: u64) -> PeerInfo {
        PeerInfo {
            slot,
            pid: 100 + incarnation as i32,
            generation,
            incarnation,
        }
    }

    #[test]
    fn peer_snapshots_contain_only_sorted_identity_metadata() {
        let first = peer(1, 2, 3);
        let second = peer(4, 1, 2);
        let peers = PeerTable::new(vec![second.clone(), first.clone()]);
        assert_eq!(peers.peers(), vec![first, second]);
        assert!(PeerTable::new(Vec::new()).peers().is_empty());
    }

    #[test]
    fn queued_peer_add_remove_and_respawn_converge_in_control_channel_order() {
        let peers = PeerTable::new(Vec::new());
        // An observer can be paused while the master queues an entire lifetime.
        // No descriptor lookup is needed: FIFO delivery removes the dead identity
        // before the same slot is populated by a replacement incarnation.
        peers.add(0, peer(2, 1, 10));
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 10,
        });
        let replacement = peer(2, 1, 11);
        peers.add(0, replacement.clone());
        assert_eq!(peers.peers(), vec![replacement]);
    }

    #[test]
    fn peer_updates_ignore_self_duplicates_and_stale_incarnations() {
        let original = peer(2, 1, 10);
        let peers = PeerTable::new(vec![original.clone()]);
        peers.add(0, peer(0, 2, 40));
        peers.add(0, peer(2, 9, 9));
        peers.add(0, peer(2, 9, 10));
        assert_eq!(peers.peers(), vec![original]);

        // Respawn may reuse both slot and generation; incarnation is the authority.
        let replacement = peer(2, 1, 11);
        peers.add(0, replacement.clone());
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 10,
        });
        assert_eq!(peers.peers(), vec![replacement.clone()]);

        let next_generation = peer(5, 2, 12);
        peers.add(0, next_generation.clone());
        assert_eq!(peers.peers(), vec![replacement, next_generation.clone()]);
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 11,
        });
        peers.remove(PeerKey {
            slot: 99,
            incarnation: 12,
        });
        assert_eq!(peers.peers(), vec![next_generation]);
        peers.remove(PeerKey {
            slot: 5,
            incarnation: 12,
        });
        assert!(peers.peers().is_empty());
    }
}
