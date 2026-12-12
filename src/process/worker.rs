use super::{
    Result,
    acceptor::Acceptor,
    protocol::{FailureFrame, InitFrame, RemovePeerFrame, Wire, WorkerIdentity},
};
use crate::{
    event::EventBus,
    logging::{Level, Logger},
    memory::{BufferPool, SharedMemory},
    module::{PeerDirectory, PeerInfo, Registry, WorkerContext},
    net::{Connector, ListenerBinding},
    platform::{Channel, Poller, reset_worker_signals},
};
use std::{
    collections::{BTreeMap, VecDeque},
    net::TcpListener,
    os::fd::{AsRawFd, OwnedFd},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

struct PeerNetwork {
    channels: Mutex<BTreeMap<usize, (PeerInfo, Channel)>>,
}
impl PeerDirectory for PeerNetwork {
    fn peers(&self) -> Vec<PeerInfo> {
        self.channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|(i, _)| i.clone())
            .collect()
    }
}

pub(super) fn run(
    channel: Channel,
    inherited_peers: Vec<(PeerInfo, OwnedFd)>,
    listeners: Vec<(ListenerBinding, TcpListener)>,
    shared: Arc<SharedMemory>,
    registry: &Registry,
    logger: Logger,
) -> Result<()> {
    reset_worker_signals()?;
    let mut poller = Poller::new()?;
    poller.add(channel.as_raw_fd(), 0)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let (config, slot, generation, _incarnation) = loop {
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
    let network = Arc::new(PeerNetwork {
        channels: Mutex::new(
            inherited_peers
                .into_iter()
                .map(|(info, fd)| (info.slot, (info, Channel::from_owned(fd))))
                .collect(),
        ),
    });
    let mut acceptor = Acceptor::new(listeners, registry)?;
    let pool = BufferPool::new(
        config.memory.pool_max_cached_bytes,
        Duration::from_millis(config.memory.pool_idle_ms),
    );
    let ctx = WorkerContext {
        slot,
        generation,
        config: Arc::from(config),
        // Reuse the master-prepared snapshot; never register getters again after fork.
        variables: logger.variables().clone(),
        logger,
        events: Arc::new(EventBus::new()),
        pool,
        shared,
        // Worker-local outbound connections are created only after fork.
        connector: Connector::new(),
        accepting: AtomicBool::new(false),
        peers: network.clone(),
    };
    for (started, module) in registry.modules().iter().enumerate() {
        if let Err(error) = module.start(&ctx) {
            module.stop(&ctx);
            for other in registry.modules()[..started].iter().rev() {
                other.stop(&ctx);
            }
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
                        let fd = packet.fd.ok_or("AddPeer without SCM_RIGHTS descriptor")?;
                        let mut channels =
                            network.channels.lock().unwrap_or_else(|p| p.into_inner());
                        if info.slot != slot
                            && channels
                                .get(&info.slot)
                                .is_none_or(|(old, _)| old.incarnation < info.incarnation)
                        {
                            channels.insert(info.slot, (info, Channel::from_owned(fd)));
                        }
                    }
                    Wire::RemovePeer(RemovePeerFrame { peer }) => {
                        let mut channels =
                            network.channels.lock().unwrap_or_else(|p| p.into_inner());
                        if channels
                            .get(&peer.slot)
                            .is_some_and(|(info, _)| info.incarnation == peer.incarnation)
                        {
                            channels.remove(&peer.slot);
                        }
                    }
                    _ => {}
                }
            }
            if !draining && ctx.accepting.load(Ordering::Acquire) {
                acceptor.dispatch(&ready_tokens, &ctx.shared, registry, &ctx, &poller)?;
            }
            ready_tokens.clear();
            for module in registry.modules() {
                module.tick(&ctx)?;
            }
            if draining && registry.modules().iter().all(|m| m.is_drained()) {
                return Ok(());
            }
            if last_reclaim.elapsed() >= Duration::from_millis(100) {
                ctx.pool.reclaim_idle();
                last_reclaim = Instant::now();
            }
            match poller.wait(10) {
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
