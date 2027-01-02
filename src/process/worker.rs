use super::{
    Result,
    acceptor::Acceptor,
    protocol::{FailureFrame, InitFrame, PeerKey, RemovePeerFrame, Wire, WorkerIdentity},
};
#[cfg(windows)]
use crate::platform::windows::{Channel, Received};
use crate::{
    event::EventBus,
    logging::{Level, Logger},
    memory::{BufferPool, SharedMemory},
    module::{PeerDirectory, PeerInfo, Registry, WorkerContext},
    net::{Connector, ListenerBinding},
};
use std::{
    collections::{BTreeMap, VecDeque},
    net::{TcpListener, UdpSocket},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
use {
    crate::{
        peer::linux::PeerInbox,
        platform::{Channel, Poller, Received},
    },
    std::os::fd::AsRawFd,
};

#[derive(Default)]
struct PeerState {
    revision: Option<u64>,
    exits: Arc<BTreeMap<usize, u64>>,
    entries: BTreeMap<usize, PeerInfo>,
    reaped: Arc<BTreeMap<usize, u64>>,
}

impl PeerState {
    fn has_exited(&self, slot: usize, incarnation: u64) -> bool {
        self.reaped
            .get(&slot)
            .is_some_and(|&last| incarnation <= last)
    }
}

#[derive(Default)]
pub(super) struct PeerTable {
    owner: Option<super::ownership::Owner>,
    state: Mutex<PeerState>,
}
impl PeerTable {
    pub(super) fn new(
        snapshot: impl IntoIterator<Item = PeerInfo>,
        reaped: BTreeMap<usize, u64>,
    ) -> Self {
        Self {
            owner: None,
            state: Mutex::new(PeerState {
                entries: snapshot.into_iter().map(|info| (info.slot, info)).collect(),
                reaped: Arc::new(reaped),
                ..Default::default()
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PeerState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn add(&self, own_slot: usize, info: PeerInfo) {
        if info.slot == own_slot {
            return;
        }
        let mut state = self.state();
        if state.has_exited(info.slot, info.incarnation) {
            return;
        }
        if state
            .entries
            .get(&info.slot)
            .is_none_or(|old| old.incarnation < info.incarnation)
        {
            state.entries.insert(info.slot, info);
        }
    }

    fn remove(&self, peer: PeerKey) {
        let mut state = self.state();
        // A failed channel is omitted from a child's live snapshot even
        // though waitpid (and hence this removal) may still be pending.
        if state.has_exited(peer.slot, peer.incarnation) {
            return;
        }
        Arc::make_mut(&mut state.reaped).insert(peer.slot, peer.incarnation);
        if state
            .entries
            .get(&peer.slot)
            .is_some_and(|info| info.incarnation <= peer.incarnation)
        {
            state.entries.remove(&peer.slot);
        }
    }
}
impl PeerDirectory for PeerTable {
    fn shared_slot(&self, local: usize) -> usize {
        self.owner.as_ref().map_or(local, |owner| owner.slot)
    }

    fn shared_reaped(&self) -> Arc<BTreeMap<usize, u64>> {
        let Some(owner) = &self.owner else {
            return self.reaped();
        };
        let mut state = self.state();
        let PeerState {
            revision, exits, ..
        } = &mut *state;
        owner.refresh(revision, exits);
        exits.clone()
    }

    fn peers(&self) -> Vec<PeerInfo> {
        self.state().entries.values().cloned().collect()
    }

    fn peer(&self, slot: usize) -> Option<PeerInfo> {
        self.state().entries.get(&slot).cloned()
    }

    fn reaped(&self) -> Arc<BTreeMap<usize, u64>> {
        self.state().reaped.clone()
    }
}

const CONTROL_TOKEN: u64 = 0;
#[cfg(target_os = "linux")]
pub(super) const MANAGED_TOKEN: u64 =
    crate::platform::NETWORK_TAG - crate::ipc::MAX_COLLECTION_ITEMS as u64 - 1;

// WSAPoll cannot watch the eight mailbox pipes. During a burst of network
// events, avoid probing every pipe again immediately after an empty scan.
#[cfg(windows)]
#[derive(Default)]
struct PeerPoll {
    last_empty: Option<Instant>,
    wait_limit_ms: i32,
}

#[cfg(windows)]
impl PeerPoll {
    fn begin(&mut self, now: Instant, force: bool) -> bool {
        if !force
            && self
                .last_empty
                .is_some_and(|last| now.duration_since(last) < Duration::from_micros(100))
        {
            // If network activity stops, don't sleep a full tick after skipping.
            self.wait_limit_ms = 1;
            return false;
        }
        // Exhausting all 16 attempts leaves a possible backlog. Poll again
        // without sleeping, after control, network and module work get a turn.
        self.last_empty = None;
        self.wait_limit_ms = 0;
        true
    }

    fn empty(&mut self, now: Instant, first_attempt: bool) {
        // Even a short burst warrants another scan on the next turn.
        self.last_empty = first_attempt.then_some(now);
        self.wait_limit_ms = i32::MAX;
    }

    fn timeout_ms(&self, requested: i32) -> i32 {
        requested.min(self.wait_limit_ms)
    }
}

#[cfg(target_os = "linux")]
fn receive_init(channel: &Channel, poller: &mut Poller) -> Result<InitFrame> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("initial snapshot timeout".into());
        }
        let timeout_ms = remaining.as_nanos().div_ceil(1_000_000) as i32;
        if !poller.wait(timeout_ms)?.contains(&CONTROL_TOKEN) {
            continue;
        }
        if let Some(packet) = channel.recv::<Wire>()? {
            return match packet.message {
                Wire::Init(frame) => Ok(frame),
                _ => Err("expected initial binary configuration snapshot".into()),
            };
        }
    }
}

fn drain_control(
    channel: &Channel,
    ready_tokens: &[u64],
    mut handle: impl FnMut(Received<Wire>) -> Result<()>,
) -> Result<()> {
    if ready_tokens.contains(&CONTROL_TOKEN) {
        // Level-triggered epoll reports any backlog again on the next turn.
        for _ in 0..64 {
            #[cfg(target_os = "linux")]
            let packet = channel.recv_worker_control()?;
            #[cfg(windows)]
            let packet = channel.recv::<Wire>()?;
            let Some(packet) = packet else { break };
            handle(packet)?;
        }
    }
    Ok(())
}

pub(super) enum Exit {
    Drained,
    StartFailed(FailureFrame),
}

#[derive(Default)]
pub(super) struct Listeners {
    pub(super) tls: crate::net::tls::TlsContextManager,
    pub(super) tcp: Vec<(ListenerBinding, TcpListener)>,
    pub(super) udp: Vec<(ListenerBinding, UdpSocket)>,
    pub(super) managed: Option<super::udp::Start>,
    pub(super) handoff: Vec<crate::net::quic::Handoff>,
    pub(super) upgrade_inbox: Option<Channel>,
}

pub(super) fn run(
    channel: &Channel,
    inherited_peers: PeerTable,
    #[cfg(target_os = "linux")] peer_inbox: PeerInbox,
    #[cfg(windows)] bootstrap: super::WorkerStart,
    listeners: Listeners,
    shared: Arc<SharedMemory>,
    registry: &Registry,
    logger: Logger,
) -> Result<Exit> {
    #[cfg(target_os = "linux")]
    let (mut poller, init) = {
        let mut poller = Poller::new()?;
        poller.add(channel.as_raw_fd(), CONTROL_TOKEN)?;
        let init = receive_init(channel, &mut poller)?;
        (poller, init)
    };
    #[cfg(windows)]
    let init = bootstrap.init;
    let InitFrame {
        config,
        worker:
            WorkerIdentity {
                slot,
                generation,
                incarnation,
            },
    } = init;
    config.validate()?;
    let mut inherited_peers = inherited_peers;
    inherited_peers.owner = Some(super::ownership::Owner::enter(&shared, incarnation)?);
    let peers = Arc::new(inherited_peers);
    let identity = PeerInfo {
        slot,
        pid: std::process::id() as i32,
        generation,
        incarnation,
    };
    let modules = registry
        .modules()
        .iter()
        .map(|m| m.name().to_owned())
        .chain(std::iter::once(crate::net::quic::RELAY_MODULE.to_owned()))
        .collect();
    #[cfg(target_os = "linux")]
    let peer_socket = Arc::new(peer_inbox.into_transport(identity, peers.clone(), modules));
    #[cfg(windows)]
    let shared_quic = listeners.handoff.iter().any(|p| !p.shared.is_empty());
    #[cfg(windows)]
    let follower = listeners
        .handoff
        .iter()
        .any(|p| p.shared.first().is_some_and(|t| t.slot != slot));
    #[cfg(windows)]
    let peer_socket = {
        let mut socket = crate::peer::windows::PeerSocket::bind(
            &bootstrap.namespace,
            identity,
            peers.clone(),
            modules,
        )?;
        if shared_quic {
            socket.enable_shared_quic()?;
        }
        Arc::new(socket)
    };
    #[cfg(target_os = "linux")]
    const PEER_TOKEN: u64 = u64::MAX;
    #[cfg(target_os = "linux")]
    poller.add(peer_socket.as_raw_fd(), PEER_TOKEN)?;
    #[cfg(target_os = "linux")]
    const UPGRADE_TOKEN: u64 = u64::MAX - 1;
    let mut upgrade_inbox = listeners.upgrade_inbox;
    #[cfg(target_os = "linux")]
    if let Some(inbox) = &upgrade_inbox {
        // A successor can forward before Quit reaches this worker. Keep
        // those packets queued in the kernel until modules start draining.
        poller.add_inactive(inbox.as_raw_fd(), UPGRADE_TOKEN)?;
    }
    let mut acceptor = Acceptor::new(listeners.tcp, registry)?;
    let pool = BufferPool::new(
        config.memory.pool_max_cached_bytes,
        Duration::from_millis(config.memory.pool_idle_ms),
    );
    let timer_backend = config.timer.backend;
    let connector = Connector::new().with_udp_listeners(listeners.udp);
    #[cfg(windows)]
    let outbox = Arc::new(crate::platform::windows::relay::Outbox::default());
    connector.install_quic_handoff(
        listeners.handoff,
        peers.clone(),
        peer_socket.clone(),
        #[cfg(windows)]
        &outbox,
    );
    let ctx = WorkerContext {
        slot,
        generation,
        incarnation,
        config: Arc::from(config),
        // Reuse the master-prepared snapshot; never register getters again after fork.
        variables: logger.variables().clone(),
        tls: listeners.tls,
        logger,
        events: Arc::new(EventBus::new()),
        // Construct a fresh queue after fork; no master timer state is inherited.
        timers: crate::timer::TimerService::with_backend(timer_backend),
        pool,
        shared,
        // Worker-local outbound connections are created only after fork.
        connector,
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
    #[cfg(windows)]
    const NETWORK_TOKEN: u64 = u64::MAX - 1;
    // Reserve a token per assigned UDP queue above the low TCP listener
    // indices and immediately below the tagged connection reactor range.
    #[cfg(target_os = "linux")]
    const UDP_TOKEN: u64 = crate::platform::NETWORK_TAG - crate::ipc::MAX_COLLECTION_ITEMS as u64;
    #[cfg(windows)]
    const UDP_TOKEN: u64 = u64::MAX - 2;
    #[cfg(target_os = "linux")]
    {
        // Attach before module startup so even the first connector and
        // completion eventfd registrations go into the worker's epoll.
        poller.set_event_batch(ctx.config.process.network_event_batch);
        ctx.connector.attach_worker_poller(poller.shared_fd())?;
    }
    // Reserve UDP watches before Ready. Registration failures must leave the
    // active generation intact. Only a later ownership grant enables EPOLLIN.
    #[cfg(target_os = "linux")]
    ctx.connector.register_udp(&poller, UDP_TOKEN)?;
    let managed_layout = listeners.managed.as_ref().map(|s| s.layout.clone());
    let mut udp_access = incarnation;
    let mut prepared_upgrade = false;
    let mut dormant = None;
    let mut managed = listeners
        .managed
        .map(|start| super::udp::Runtime::new(start, registry, &ctx, udp_access))
        .transpose()?;
    #[cfg(target_os = "linux")]
    if let Some(runtime) = &managed {
        runtime.watch(&poller)?;
    }
    for (started, module) in registry.modules().iter().enumerate() {
        if let Err(error) = module.start(&ctx) {
            module.stop(&ctx);
            for other in registry.modules()[..started].iter().rev() {
                other.stop(&ctx);
            }
            // Return through the timer and log guards before notifying the
            // master, which may kill us as soon as it sees a Failed frame.
            return Ok(Exit::StartFailed(FailureFrame {
                message: format!("module {}: {error}", module.name()),
            }));
        }
    }
    let result = (|| -> Result<()> {
        let mut outgoing = VecDeque::from([Wire::Ready]);
        let mut pending_log = None;
        let mut draining = false;
        let mut awaiting_udp = false;
        // Master may already have queued peer updates behind Init.
        #[cfg(target_os = "linux")]
        let (mut ready_tokens, mut network_tokens) = {
            let mut ready = Vec::new();
            let mut network = Vec::with_capacity(ctx.config.process.network_event_batch);
            poller.wait_worker(0, &mut ready, &mut network)?;
            (ready, network)
        };
        #[cfg(windows)]
        let mut ready_tokens = vec![CONTROL_TOKEN, NETWORK_TOKEN];
        #[cfg(windows)]
        let mut peer_poll = PeerPoll::default();
        let mut receive_peer = peer_socket.receiver();
        #[cfg(windows)]
        let mut receive_shared = {
            let mut receive = peer_socket.quic_receiver();
            let connector = &ctx.connector;
            move || -> std::io::Result<bool> {
                let mut seen = false;
                // Two maximum batches fill one shared inbox. Leave the rest
                // on the pipe until tick has authenticated these datagrams.
                for _ in 0..crate::net::quic::SHARED_MESSAGES {
                    match receive() {
                        Ok(Some(payload)) => connector.deliver_quic(payload, true),
                        Ok(None) => break,
                        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => continue,
                        Err(e) => return Err(e),
                    }
                    seen = true;
                }
                Ok(seen)
            }
        };
        #[cfg(windows)]
        let mut last_shared = follower.then(Instant::now);
        // The loop owns its callback buffers. Recursive connector calls
        // during delivery still get independent notification storage.
        let mut notifications = crate::net::Notifications::default();
        let mut last_reclaim = Instant::now();
        let mut quic_cleanup = upgrade_inbox.is_some();
        #[cfg(windows)]
        let mut waiting_for_udp = false;
        let mut last_route_prune = quic_cleanup.then_some(last_reclaim);
        loop {
            #[cfg(windows)]
            let mut received_shared = false;
            // Publish hints before processing a release or grant from the
            // same wait. An ownership change invalidates those old hints.
            #[cfg(target_os = "linux")]
            ctx.connector.udp_readiness(UDP_TOKEN, &ready_tokens);
            drain_control(channel, &ready_tokens, |packet| {
                let message = packet.message;
                match message {
                    #[cfg(target_os = "linux")]
                    Wire::ReopenLog(index) => {
                        if let Some(fd) = packet.fd {
                            pending_log = Some((index, Arc::new(std::fs::File::from(fd))));
                        } else {
                            // The descriptor table is full. Keep serving on the
                            // previous file and ask for a fresh descriptor later.
                            outgoing.push_back(Wire::LogReopened {
                                index,
                                success: false,
                            });
                        }
                    }
                    #[cfg(windows)]
                    Wire::ReopenHandle {
                        index,
                        pid,
                        handle,
                        id,
                    } => match super::reopen_handle(pid, handle, id) {
                        Ok(file) => pending_log = Some((index, Arc::new(file))),
                        Err(error) => {
                            ctx.logger.report(
                                Level::Warn,
                                "worker",
                                format_args!("worker: reopen failed: {error}"),
                            );
                            outgoing.push_back(Wire::LogReopened {
                                index,
                                success: false,
                            });
                        }
                    },
                    Wire::Activate if !draining && prepared_upgrade => {
                        prepared_upgrade = false;
                        ctx.accepting.store(true, Ordering::Release);
                    }
                    Wire::Activate | Wire::PrepareUpgrade if !draining => {
                        acceptor.activate(
                            #[cfg(target_os = "linux")]
                            &poller,
                        )?;
                        #[cfg(windows)]
                        {
                            ctx.connector.prepare_windows_udp();
                            waiting_for_udp = upgrade_inbox.is_some();
                        }
                        // The old master still needs the shared accept mutex.
                        // Only the successor is gated, including its health checks.
                        prepared_upgrade = matches!(message, Wire::PrepareUpgrade);
                        ctx.accepting.store(!prepared_upgrade, Ordering::Release);
                        outgoing.push_back(Wire::Activated);
                    }
                    Wire::StopManagedUdp(access) if access == udp_access => {
                        if let (Some(runtime), Some(layout)) =
                            (managed.take(), managed_layout.as_ref())
                        {
                            dormant = runtime.suspend(
                                layout,
                                #[cfg(target_os = "linux")]
                                &poller,
                            );
                        }
                        outgoing.push_back(Wire::ManagedUdpStopped(access));
                    }
                    Wire::RegistryResume {
                        access,
                        epoch,
                        through,
                        pid,
                        token,
                    } if !draining && access == udp_access => {
                        let renew = (|| -> Result<()> {
                            #[cfg(target_os = "linux")]
                            let channel = {
                                if !token.is_empty() {
                                    return Err("unexpected UDP pipe name".into());
                                }
                                Channel::from_owned(packet.fd.ok_or("missing registry descriptor")?)
                            };
                            #[cfg(windows)]
                            let channel = Channel::connect(&token, pid)?;
                            let runtime = managed.as_mut().ok_or("missing UDP runtime")?;
                            runtime.relink(
                                super::udp_channel::UdpChannel::new(channel, pid),
                                epoch,
                                through,
                                #[cfg(target_os = "linux")]
                                &poller,
                            )?;
                            Ok(())
                        })();
                        if let Err(e) = renew {
                            ctx.logger.report(
                                Level::Warn,
                                "worker",
                                format_args!("registry renewal failed: {e}"),
                            );
                            if let (Some(runtime), Some(layout)) =
                                (managed.take(), managed_layout.as_ref())
                            {
                                dormant = runtime.suspend(
                                    layout,
                                    #[cfg(target_os = "linux")]
                                    &poller,
                                );
                            }
                            outgoing.push_back(Wire::ManagedUdpStopped(access));
                        }
                    }
                    Wire::RestoreManagedUdp {
                        previous,
                        access,
                        pid,
                        token,
                    } if !draining
                        && managed.is_none()
                        && previous == udp_access
                        && access > previous =>
                    {
                        udp_access = access;
                        let restart = (|| -> Result<super::udp::Runtime> {
                            let layout = managed_layout
                                .clone()
                                .ok_or("missing managed listener plan")?;
                            let sockets = dormant.take().ok_or("missing sealed listeners")?;
                            #[cfg(target_os = "linux")]
                            let registry_channel = {
                                if !token.is_empty() {
                                    return Err("unexpected Linux UDP pipe name".into());
                                }
                                Channel::from_owned(
                                    packet.fd.ok_or("missing UDP restore descriptor")?,
                                )
                            };
                            #[cfg(windows)]
                            let registry_channel = Channel::connect(&token, pid)?;
                            let start = super::udp::Start {
                                layout,
                                sockets,
                                channel: super::udp_channel::UdpChannel::new(registry_channel, pid),
                                #[cfg(target_os = "linux")]
                                inherited: Vec::new(),
                            };
                            let runtime = super::udp::Runtime::new(start, registry, &ctx, access)?;
                            #[cfg(target_os = "linux")]
                            runtime.watch(&poller)?;
                            Ok(runtime)
                        })();
                        match restart {
                            Ok(runtime) => managed = Some(runtime),
                            Err(error) => {
                                ctx.logger.report(
                                    Level::Warn,
                                    "worker",
                                    format_args!("managed UDP reinstallation failed: {error}"),
                                );
                                outgoing.push_back(Wire::ManagedUdpStopped(access));
                            }
                        }
                    }
                    Wire::UdpOwnership(true) if awaiting_udp => {
                        ctx.connector.grant_udp(
                            None,
                            true,
                            #[cfg(target_os = "linux")]
                            &poller,
                            #[cfg(target_os = "linux")]
                            UDP_TOKEN,
                        )?;
                        awaiting_udp = false;
                    }
                    Wire::UdpOwnership(enabled)
                        if !draining && ctx.accepting.load(Ordering::Acquire) =>
                    {
                        #[cfg(windows)]
                        {
                            waiting_for_udp = false;
                            ctx.connector.set_windows_udp_ownership(enabled)?;
                        }
                        #[cfg(target_os = "linux")]
                        ctx.connector
                            .set_udp_ownership(enabled, &poller, UDP_TOKEN)?;
                    }
                    Wire::UdpGrant(indices)
                        if awaiting_udp || (!draining && ctx.accepting.load(Ordering::Acquire)) =>
                    {
                        #[cfg(windows)]
                        {
                            // A partial grant is a local reload. Other sockets
                            // can stay with their old readers indefinitely.
                            waiting_for_udp = false;
                        }
                        ctx.connector.grant_udp(
                            Some(&indices),
                            awaiting_udp,
                            #[cfg(target_os = "linux")]
                            &poller,
                            #[cfg(target_os = "linux")]
                            UDP_TOKEN,
                        )?;
                    }
                    Wire::UdpRelease(indices) => {
                        // Collect in-flight Initials while this generation
                        // still owns the queue. After revocation only known
                        // CIDs may arrive through a successor.
                        #[cfg(windows)]
                        if shared_quic && !draining && !waiting_for_udp && !received_shared {
                            received_shared = receive_shared()?;
                        }
                        ctx.connector.release_udp(
                            &indices,
                            #[cfg(target_os = "linux")]
                            &poller,
                            #[cfg(target_os = "linux")]
                            UDP_TOKEN,
                        )?;
                        #[cfg(windows)]
                        {
                            // An active reader is about to receive Quit or a
                            // rollback grant. A retiring reader can also get
                            // later partial releases with no further command.
                            waiting_for_udp = !draining;
                        }
                        outgoing.push_back(Wire::UdpRelease(indices));
                    }
                    Wire::Quit | Wire::QuitAwaitUdp if !draining => {
                        #[cfg(windows)]
                        {
                            waiting_for_udp = false;
                        }
                        awaiting_udp = matches!(message, Wire::QuitAwaitUdp);
                        draining = true;
                        drop(dormant.take());
                        // Release UDP authority before module-specific drains.
                        if let Some(mut runtime) = managed.take() {
                            runtime.detach(
                                #[cfg(target_os = "linux")]
                                &poller,
                            );
                        }
                        #[cfg(target_os = "linux")]
                        if let Some(inbox) = &upgrade_inbox {
                            poller.set_readable(inbox.as_raw_fd(), UPGRADE_TOKEN, true)?;
                        }
                        ctx.accepting.store(false, Ordering::Release);
                        acceptor.quiesce(
                            #[cfg(target_os = "linux")]
                            &poller,
                        )?;
                        outgoing.push_back(Wire::Quiesced);
                        for module in registry.modules().iter().rev() {
                            module.quiesce(&ctx);
                        }
                        ctx.logger.report(
                            Level::Info,
                            "worker",
                            format_args!("worker: draining generation={generation} slot={slot}"),
                        );
                    }
                    Wire::AddPeer(info) => {
                        #[cfg(windows)]
                        let changed = (info.generation == generation).then_some(info.slot);
                        peers.add(slot, info);
                        #[cfg(windows)]
                        if let Some(changed) = changed {
                            peer_socket.quic_peer_changed(changed);
                        }
                    }
                    Wire::RemovePeer(RemovePeerFrame { peer }) => {
                        #[cfg(windows)]
                        if peers
                            .peer(peer.slot)
                            .is_some_and(|p| p.generation == generation)
                        {
                            peer_socket.quic_peer_changed(peer.slot);
                        }
                        peers.remove(peer);
                    }
                    _ => {}
                }
                Ok(())
            })?;
            let managed_busy = match &mut managed {
                Some(runtime) => match runtime.step(
                    #[cfg(target_os = "linux")]
                    &poller,
                ) {
                    Ok(busy) => busy,
                    Err(error) => {
                        if let Some(epoch) = runtime.lost(
                            #[cfg(target_os = "linux")]
                            &poller,
                        ) {
                            outgoing.push_back(Wire::RegistryLost {
                                access: udp_access,
                                epoch,
                            });
                            ctx.logger.report(
                                Level::Warn,
                                "worker",
                                format_args!(
                                    "UDP registry disconnected access={udp_access}: {error}"
                                ),
                            );
                        } else {
                            // Protocol failures require an independent stop
                            // proof. Never renew a malformed custody stream.
                            ctx.logger.report(
                                Level::Warn,
                                "worker",
                                format_args!("managed UDP detached access={udp_access}: {error}"),
                            );
                            if let (Some(runtime), Some(layout)) =
                                (managed.take(), managed_layout.as_ref())
                            {
                                dormant = runtime.suspend(
                                    layout,
                                    #[cfg(target_os = "linux")]
                                    &poller,
                                );
                            }
                        }
                        false
                    }
                },
                None => false,
            };
            if let Some((index, file)) = &pending_log {
                if ctx.logger.try_replace_file(*index, file)? {
                    outgoing.push_back(Wire::LogReopened {
                        index: *index,
                        success: true,
                    });
                    pending_log = None;
                }
            }
            // Flush acknowledgements in the same turn, even on immediate drain.
            while let Some(message) = outgoing.front() {
                match channel.send(message, None) {
                    Ok(()) => {
                        outgoing.pop_front();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e.into()),
                }
            }
            // Control is processed first. Bound direct-message work so a busy
            // mailbox cannot starve lifecycle handling, accepts or module ticks.
            #[cfg(target_os = "linux")]
            let poll_upgrade = ready_tokens.contains(&UPGRADE_TOKEN);
            #[cfg(windows)]
            if shared_quic && !waiting_for_udp && !received_shared {
                received_shared = receive_shared()?;
            }
            #[cfg(windows)]
            if received_shared {
                last_shared = Some(Instant::now());
            }
            // Finish the tail from the former local reader before admitting
            // a full successor batch into the very same revoked inbox.
            #[cfg(windows)]
            let poll_upgrade = draining && !received_shared;
            if poll_upgrade
                && upgrade_inbox
                    .as_ref()
                    .is_some_and(|inbox| !ctx.connector.drain_upgrade_inbox(inbox))
            {
                upgrade_inbox = None;
            }
            #[cfg(target_os = "linux")]
            let poll_peers = ready_tokens.contains(&PEER_TOKEN);
            #[cfg(windows)]
            let poll_peers = peer_poll.begin(
                Instant::now(),
                draining || !ctx.accepting.load(Ordering::Acquire),
            );
            if poll_peers {
                for _attempt in 0..16 {
                    let (target, message) = match receive_peer() {
                        Ok(Some(message)) => message,
                        Ok(None) => {
                            #[cfg(windows)]
                            peer_poll.empty(Instant::now(), _attempt == 0);
                            break;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => continue,
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(error.into()),
                    };
                    if target == crate::net::quic::RELAY_MODULE {
                        let same = message.sender.generation == generation;
                        if same || (draining && message.sender.generation > generation) {
                            ctx.connector.deliver_quic(message.payload, same);
                        }
                        continue;
                    }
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
            #[cfg(target_os = "linux")]
            if !network_tokens.is_empty() {
                // Every edge returned by this wait must reach the reactor.
                // Module callbacks can reenter the connector after it unlocks.
                ctx.connector
                    .dispatch_ready_into(&network_tokens, &mut notifications)?;
                notifications.dispatch_modules(registry, &ctx)?;
            }
            #[cfg(windows)]
            if ready_tokens.contains(&NETWORK_TOKEN) {
                ctx.connector.dispatch_into(&mut notifications)?;
            }
            #[cfg(target_os = "linux")]
            ready_tokens.retain(|token| *token != MANAGED_TOKEN);
            ready_tokens.retain(|token| *token < UDP_TOKEN);
            if !draining && ctx.accepting.load(Ordering::Acquire) {
                acceptor.dispatch(
                    &ready_tokens,
                    &ctx.shared,
                    registry,
                    &ctx,
                    #[cfg(target_os = "linux")]
                    &poller,
                )?;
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
            if draining && !awaiting_udp && quic_cleanup {
                quic_cleanup = !ctx.connector.finish_quic_handoff(
                    #[cfg(target_os = "linux")]
                    &poller,
                    &mut upgrade_inbox,
                )?;
            }
            // No socket I/O: notice new registrations, writes and handshake timeouts.
            ctx.connector.service_into(&mut notifications)?;
            #[cfg(windows)]
            let pending_relay = outbox.flush();
            #[cfg(target_os = "linux")]
            let pending_relay = false;
            if draining
                && !awaiting_udp
                && !pending_relay
                && registry.modules().iter().all(|m| m.is_drained())
            {
                return Ok(());
            }
            if last_reclaim.elapsed() >= Duration::from_millis(100) {
                ctx.pool.reclaim_idle();
                last_reclaim = Instant::now();
                if last_route_prune
                    .is_some_and(|at| last_reclaim.duration_since(at) >= Duration::from_secs(1))
                {
                    last_route_prune = ctx
                        .connector
                        .prune_upgrade_routes(draining && !awaiting_udp)
                        .then_some(last_reclaim);
                }
            }
            // epoll uses whole milliseconds. Round up, retaining the existing 10ms
            // module-tick cap; due maintenance/callback backlog must not sleep at all.
            let timeout = if managed_busy || registry.modules().iter().any(|m| m.has_pending_work())
            {
                Duration::ZERO
            } else {
                // Retry an in-flight log swap promptly after a busy writer
                // releases the file, without spinning on a slow write.
                let limit = if pending_log.is_some() || managed.as_ref().is_some_and(|m| m.prompt())
                {
                    1
                } else {
                    10
                };
                ctx.timers.next_timeout(Duration::from_millis(limit))
            };
            let timeout_ms = timeout.as_nanos().div_ceil(1_000_000).min(10) as i32;
            #[cfg(windows)]
            {
                let timeout_ms = if received_shared {
                    0
                } else {
                    peer_poll.timeout_ms(timeout_ms)
                };
                // During traffic the receiving pipe needs a short follow-up.
                // Idle workers return to the normal socket and timer wait.
                let shared_wait = !draining
                    && last_shared.is_some_and(|last| last.elapsed() < Duration::from_millis(25));
                // WSAPoll cannot watch a pipe. Don't let a coarse Winsock
                // timeout delay an ownership grant or a queued burst of ACKs.
                let timeout_ms = if timeout_ms > 0
                    && managed.is_none()
                    && (shared_wait
                        || waiting_for_udp
                        || pending_relay
                        || (draining && upgrade_inbox.is_some()))
                {
                    if shared_wait
                        || waiting_for_udp
                        || pending_relay
                        || upgrade_inbox.as_ref().is_some_and(Channel::is_idle)
                    {
                        std::thread::sleep(Duration::from_micros(if shared_wait {
                            75
                        } else {
                            250
                        }));
                    }
                    0
                } else {
                    timeout_ms
                };
                // A follower wakes on the first UDP packet even before the
                // pipe is active. If the reader stalls, level readiness must
                // not keep an otherwise idle follower spinning on that packet.
                // A managed listener shares the wait with the per-process
                // UDP hint socket. Publish sleep and recheck the ready sets
                // before yielding, with a bounded timeout for lost hints.
                let sleeping = timeout_ms > 0;
                let timeout_ms = if sleeping && managed.as_mut().is_some_and(|m| !m.prepare_wait())
                {
                    0
                } else {
                    timeout_ms
                };
                let result = acceptor.wait_windows(
                    &ctx.connector,
                    managed.iter().flat_map(|m| m.wait_sockets()),
                    timeout_ms,
                    &mut ready_tokens,
                );
                if let Some(runtime) = managed.as_mut().filter(|_| sleeping) {
                    runtime.finish_wait();
                }
                if result? {
                    last_shared = Some(Instant::now());
                }
                ready_tokens.extend([CONTROL_TOKEN, NETWORK_TOKEN]);
            }
            #[cfg(target_os = "linux")]
            poller.wait_worker(timeout_ms, &mut ready_tokens, &mut network_tokens)?;
        }
    })();
    ctx.accepting.store(false, Ordering::Release);
    for module in registry.modules().iter().rev() {
        module.stop(&ctx);
    }
    result.map(|()| Exit::Drained)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn empty_peer_scans_are_throttled_without_extending_the_deadline() {
        let now = Instant::now();
        let mut poll = PeerPoll::default();
        assert!(poll.begin(now, false));
        poll.empty(now, true);
        assert_eq!(poll.timeout_ms(10), 10);
        for us in [0, 25, 50, 99] {
            assert!(!poll.begin(now + Duration::from_micros(us), false));
            assert_eq!(poll.timeout_ms(10), 1);
            assert_eq!(poll.timeout_ms(0), 0);
        }
        let due = now + Duration::from_micros(100);
        assert!(poll.begin(due, false));
        poll.empty(due, true);
        assert!(poll.begin(due, true), "drain must still check the mailbox");
    }

    #[cfg(windows)]
    #[test]
    fn active_peer_scans_resume_immediately_and_only_full_batches_force_zero_wait() {
        let now = Instant::now();
        let mut poll = PeerPoll::default();
        assert!(poll.begin(now, false));
        // No empty read during the entire batch.
        assert_eq!(poll.timeout_ms(10), 0);
        assert!(poll.begin(now, false));
        poll.empty(now, false);
        assert_eq!(poll.timeout_ms(10), 10);
        assert!(poll.begin(now, false));
        poll.empty(now, true);
        assert!(!poll.begin(now, false));
    }

    fn peer(slot: usize, generation: u64, incarnation: u64) -> PeerInfo {
        PeerInfo {
            slot,
            pid: 100 + incarnation as i32,
            generation,
            incarnation,
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn worker_eventfd_and_control_use_the_same_wait_without_token_collisions() {
        let (master, worker) = Channel::pair().unwrap();
        let mut poller = Poller::new().unwrap();
        poller.add(worker.as_raw_fd(), CONTROL_TOKEN).unwrap();
        let connector = Connector::new();
        connector.attach_worker_poller(poller.shared_fd()).unwrap();
        let wake = connector.worker_waker().unwrap();
        let mut notifications = crate::net::Notifications::default();
        let (mut other, mut network) = (Vec::new(), Vec::new());
        for _ in 0..2 {
            master.send(&Wire::Quit, None).unwrap();
            wake.wake_by_ref();
            poller.wait_worker(100, &mut other, &mut network).unwrap();
            assert_eq!(other, [CONTROL_TOKEN]);
            assert_eq!(network, [0]);
            assert!(matches!(
                worker.recv::<Wire>().unwrap().unwrap().message,
                Wire::Quit
            ));
            connector
                .dispatch_ready_into(&network, &mut notifications)
                .unwrap();
            poller.wait_worker(0, &mut other, &mut network).unwrap();
            assert!(other.is_empty() && network.is_empty());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn startup_consumes_only_init_and_control_reports_eof() {
        let (master, worker) = Channel::pair().unwrap();
        let mut poller = Poller::new().unwrap();
        poller.add(worker.as_raw_fd(), CONTROL_TOKEN).unwrap();
        let identity = WorkerIdentity {
            slot: 1,
            generation: 2,
            incarnation: 3,
        };
        master
            .send(
                &Wire::Init(InitFrame {
                    config: Box::default(),
                    worker: identity.clone(),
                }),
                None,
            )
            .unwrap();
        master.send(&Wire::Quit, None).unwrap();
        assert_eq!(receive_init(&worker, &mut poller).unwrap().worker, identity);

        // Shut down even copies briefly inherited by concurrent fork tests.
        // SAFETY: master owns a live connected socket.
        assert_eq!(
            unsafe { libc::shutdown(master.as_raw_fd(), libc::SHUT_WR) },
            0
        );
        let mut quit = false;
        let error = drain_control(&worker, &poller.wait(100).unwrap(), |message| {
            quit = matches!(message.message, Wire::Quit);
            Ok(())
        })
        .unwrap_err();
        assert!(quit);
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn control_reads_only_on_readiness_and_resumes_backlog_next_turn() {
        let (master, worker) = Channel::pair().unwrap();
        let mut poller = Poller::new().unwrap();
        poller.add(worker.as_raw_fd(), CONTROL_TOKEN).unwrap();
        for _ in 0..64 {
            master.send(&Wire::Activate, None).unwrap();
        }
        master.send(&Wire::Quit, None).unwrap();

        for tokens in [&[][..], &[1, u64::MAX][..]] {
            drain_control(&worker, tokens, |_| panic!("read without readiness")).unwrap();
        }
        let mut count = 0;
        drain_control(&worker, &poller.wait(100).unwrap(), |message| {
            assert!(matches!(message.message, Wire::Activate));
            count += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 64);
        drain_control(&worker, &poller.wait(100).unwrap(), |message| {
            assert!(matches!(message.message, Wire::Quit));
            count += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 65);
        assert!(poller.wait(0).unwrap().is_empty());
    }

    #[test]
    fn peer_snapshots_contain_only_sorted_identity_metadata() {
        let first = peer(1, 2, 3);
        let second = peer(4, 1, 2);
        let peers = PeerTable::new([second.clone(), first.clone()], BTreeMap::new());
        assert_eq!(peers.peers(), vec![first, second]);
        assert!(PeerTable::default().peers().is_empty());
    }

    #[test]
    fn removal_without_a_prior_add_prevents_stale_peer_resurrection() {
        let peers = PeerTable::default();
        let before = peers.reaped();
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 10,
        });
        let after = peers.reaped();
        assert!(before.is_empty());
        assert_eq!(*after, BTreeMap::from([(2, 10)]));
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 9,
        });
        peers.add(0, peer(2, 1, 10));
        assert!(peers.peers().is_empty());
        let replacement = peer(2, 1, 11);
        peers.add(0, replacement.clone());
        assert_eq!(peers.peers(), vec![replacement]);
        assert!(Arc::ptr_eq(&after, &peers.reaped()));
        peers.remove(PeerKey {
            slot: 2,
            incarnation: 11,
        });
        assert_eq!(*peers.reaped(), BTreeMap::from([(2, 11)]));
        assert_eq!(after[&2], 10);
    }

    #[test]
    fn queued_peer_add_remove_and_respawn_converge_in_control_channel_order() {
        let peers = PeerTable::default();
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
    fn delayed_exit_never_unlocks_a_replacement_shard() {
        let peers = PeerTable::new([peer(2, 1, 10)], BTreeMap::new());
        let current = peer(2, 2, 11);
        peers.add(0, current.clone());
        let memory = Arc::new(
            SharedMemory::create_with_zones(
                4096,
                &[crate::memory::ZoneSpec::raw("probe::state", 8).sharded(2)],
            )
            .unwrap(),
        );
        let zone = memory.region("probe::state").unwrap();
        let mut held = zone.try_lock(1).unwrap().unwrap();
        held.write(0, &11u64.to_le_bytes(), 8).unwrap();
        for old in [10, 10, 9] {
            peers.remove(PeerKey {
                slot: 2,
                incarnation: old,
            });
            assert!(zone.try_lock(1).unwrap().is_none());
            assert_eq!(zone.owner_pid(1).unwrap(), Some(std::process::id()));
        }
        assert_eq!(peers.peers(), vec![current]);
        assert_eq!(peers.reaped().get(&2), Some(&10));
        drop(held);
        assert_eq!(
            zone.try_lock(1).unwrap().unwrap().read(0, 8, 8).unwrap(),
            11u64.to_le_bytes()
        );
    }

    #[test]
    fn peer_updates_ignore_self_duplicates_and_stale_incarnations() {
        let original = peer(2, 1, 10);
        let peers = PeerTable::new([original.clone()], BTreeMap::new());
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
