use super::*;
mod flows;
mod leases;
mod operations;
mod partition;
mod recovery;
use crate::{
    module::{Registry, UdpPolicy, WorkerContext},
    net::{
        packet_info,
        udp::{Flow, Handler, SendResult},
    },
};
use operations::{Operations, SendGuard};
use std::collections::{BTreeSet, HashMap, HashSet};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Standby,
    Owner,
    Live,
    Pausing(u64),
    Paused(u64),
    Freezing(u64),
    Frozen(u64),
    Aborting(u64),
}

impl Role {
    fn paused_for(self, generation: u64) -> bool {
        match self {
            Self::Pausing(g)
            | Self::Paused(g)
            | Self::Freezing(g)
            | Self::Frozen(g)
            | Self::Aborting(g) => g == generation,
            _ => false,
        }
    }

    fn draining(self) -> Option<u64> {
        match self {
            Self::Pausing(g) | Self::Paused(g) | Self::Freezing(g) => Some(g),
            _ => None,
        }
    }

    fn acknowledgement(self, own: u64, resumed: Option<u64>, g: u64) -> Option<Msg> {
        match self {
            Self::Owner if g == own => Some(Msg::Ready),
            Self::Live if g == own => Some(Msg::Serving),
            Self::Live if resumed == Some(g) => Some(Msg::Resumed(g)),
            _ => None,
        }
    }
}

pub(in crate::process) struct Runtime {
    services: Vec<Service>,
    #[cfg(windows)]
    wake: std::sync::Arc<crate::net::udp::forward::wake::Wake>,
    #[cfg(windows)]
    wake_errors: (u64, u64),
    #[cfg(windows)]
    wait_error: Option<io::Error>,
    first_service: usize,
    seat: (usize, usize),
    access: u64,
    grants: Vec<Partitions>,
    permitted: usize,
    link: Link,
    disconnected: bool,
    replay: Option<usize>,
    role: Role,
    generation: u64,
    resumed: Option<u64>,
    coverage: Option<Coverage>,
    #[cfg(target_os = "linux")]
    inherited: Vec<Record>,
    // During deferred installation, only this prefix has been successfully
    // attached. Even a failure on the last row must permit suspend/restore.
    #[cfg(target_os = "linux")]
    attached: usize,
    logger: crate::logging::Logger,
    last_report: u64,
}

struct Coverage {
    probed: bool,
}

#[derive(Default)]
struct PendingProbe {
    retry_ms: u64,
    cursor: u64,
    end: u64,
    next_ms: u64,
}

struct Service {
    lease: leases::Inventory,
    addr: SocketAddr,
    store: Store,
    handler: Box<dyn Handler>,
    operations: Operations,
    generation: u64,
    access: u64,
    sockets: Vec<(usize, UdpSocket)>,
    cursor: usize,
    queues_left: usize,
    probes_left: usize,
    #[cfg(windows)]
    router: crate::net::udp::route::Router,
    #[cfg(windows)]
    reader: packet_info::PacketReader,
    #[cfg(windows)]
    ingress: crate::net::udp::route::Ingress,
    held: Option<Held>,
    ready: ready::Ready,
    ids: Vec<u64>,
    flows: flows::Flows,
    records: HashMap<u64, Installed>,
    pending: BTreeSet<u64>,
    probe: PendingProbe,
    cut: Option<partition::Cut>,
    last_repair: u64,
    next_repair_check: u64,
    expiry: BTreeSet<(u64, u64)>,
    packet: Box<[u8]>,
    state: Box<[u8]>,
    refused: u64,
    dropped: u64,
    failures: u64,
    sends: VecDeque<Retry>,
    blocked: HashSet<(u64, bool)>,
    send_bytes: usize,
}

struct Installed {
    // Listener and id already belong to Service and the records map.
    // Keep only the per-flow data, including the immutable backend choice.
    endpoints: endpoints::Endpoints,
    slot: u32,
    partition: u16,
    socket: Arc<UdpSocket>,
    // The shared deadline may advance during standby. Remove the exact
    // local node even if this flow is deleted before the first sweep.
    due: u64,
    #[cfg(target_os = "linux")]
    socket_index: u16,
}

// The keyed IPv4 record fits one 64-byte hash-table bucket.
#[cfg(test)]
const _: () = assert!(size_of::<(u64, Installed)>() <= 64);

impl Installed {
    fn meta(&self, key: Key) -> Meta {
        let (client, local) = self.endpoints.client();
        let (source, backend) = self.endpoints.upstream();
        Meta {
            key,
            client,
            local,
            source,
            backend,
            slot: self.slot as usize,
            partition: usize::from(self.partition),
        }
    }
}

// Only needed when a freshly selected backend cannot acquire its socket.
// The original payload stays in Service::packet, without a second copy.
#[derive(Debug)]
struct Admission {
    partition: usize,
    client: SocketAddr,
    local: SocketAddr,
    backend: SocketAddr,
    len: usize,
    at: u64,
}

struct Held {
    forwarded: bool,
    admission: Admission,
    packet: Box<[u8]>,
    retry_at: u64,
    deadline: u64,
}

const SEND_BYTES: usize = 256 * 1024;
const SEND_TIMEOUT_MS: u64 = 10;

struct Retry {
    guard: Option<Box<SendGuard>>,
    id: u64,
    upstream: bool,
    bytes: Box<[u8]>,
    at: u64,
}

impl Runtime {
    pub fn new(
        start: Start,
        registry: &Registry,
        ctx: &WorkerContext,
        access: u64,
    ) -> super::super::Result<Self> {
        let Start {
            layout,
            sockets,
            channel,
            #[cfg(target_os = "linux")]
            inherited,
        } = start;
        if sockets.len() != layout.sockets.len()
            || layout.reader >= layout.workers
            || layout.workers != ctx.config.process.workers
        {
            return Err(invalid("bad managed UDP bootstrap").into());
        }
        let mut services = BTreeMap::new();
        for ((binding, q), socket) in layout.sockets.iter().zip(sockets) {
            let addr = binding.address;
            if socket.local_addr()? != addr {
                return Err(invalid("bad UDP listener address").into());
            }
            if let std::collections::btree_map::Entry::Vacant(entry) = services.entry(addr) {
                let module = registry
                    .modules()
                    .iter()
                    .find(|m| m.name() == binding.module)
                    .ok_or("unknown UDP module")?;
                let UdpPolicy::Managed(plan) = module.udp_policy(&ctx.config, &binding.name)?
                else {
                    return Err("unexpected UDP policy".into());
                };
                plan.validate(&ctx.config)?;
                let handler = plan.handler(module.as_ref(), &ctx.config, &binding.name)?;
                entry.insert(Service {
                    lease: Default::default(),
                    addr,
                    store: Store::new(&ctx.shared, addr, &plan)?,
                    handler,
                    operations: Operations::new((layout.bank, layout.reader)),
                    generation: ctx.generation,
                    access,
                    sockets: Vec::new(),
                    cursor: 0,
                    queues_left: 0,
                    probes_left: 0,
                    #[cfg(windows)]
                    router: crate::net::udp::route::Router::new(
                        &plan,
                        ctx.shared.region(&format!("{}/forward", name(addr)))?,
                        ctx.generation,
                        layout.workers,
                        layout.reader,
                        access,
                        layout.bank,
                        (
                            ctx.shared.region(&name(addr))?,
                            16 + plan.endpoints() + plan.max_sessions * plan.stride(),
                        ),
                    )?,
                    #[cfg(windows)]
                    reader: Default::default(),
                    #[cfg(windows)]
                    ingress: Default::default(),
                    held: None,
                    ready: ready::Ready::new()?,
                    ids: Vec::new(),
                    flows: flows::Flows::default(),
                    records: HashMap::new(),
                    pending: BTreeSet::new(),
                    cut: None,
                    last_repair: 0,
                    next_repair_check: 0,
                    probe: PendingProbe::default(),
                    expiry: BTreeSet::new(),
                    packet: vec![0; 65535].into_boxed_slice(),
                    state: vec![0; plan.extension_bytes].into_boxed_slice(),
                    refused: 0,
                    dropped: 0,
                    failures: 0,
                    sends: VecDeque::new(),
                    blocked: HashSet::new(),
                    send_bytes: 0,
                });
            }
            let service = services.get_mut(&addr).unwrap();
            if *q >= service.store.plan.receive_queues {
                return Err(invalid("bad UDP queue").into());
            }
            service.sockets.push((*q, socket));
        }
        for service in services.values_mut() {
            service.sockets.sort_unstable_by_key(|(q, _)| *q);
            if service
                .sockets
                .windows(2)
                .any(|pair| pair[0].0 == pair[1].0)
            {
                return Err(invalid("duplicate UDP queue").into());
            }
        }
        #[cfg(windows)]
        let wake = {
            use crate::net::udp::forward::wake::bind;
            let plans = services.values().map(|s| &s.store.plan);
            ctx.connector
                .reserve_managed_signal(|| bind(plans.clone()))?;
            let socket = bind(plans)?;
            // The sorted first address is the common wake directory for all
            // readers. Epochs come from this installation, including reattach.
            let mut iter = services.values_mut();
            let first = iter
                .next()
                .ok_or_else(|| invalid("missing UDP wake directory"))?;
            let wake = first.router.forward.attach_wake(socket)?;
            for service in iter {
                service.router.forward.share_wake(&wake)?;
            }
            wake
        };
        // The inherited registry is sorted by listener, then logical id.
        // Reserve only this reader's live rows, never max_sessions per PID.
        #[cfg(target_os = "linux")]
        for group in inherited.chunk_by(|a, b| a.meta.key.0 == b.meta.key.0) {
            let addr = group[0].meta.key.0;
            let s = services
                .get_mut(&addr)
                .ok_or_else(|| invalid("unexpected UDP snapshot"))?;
            s.records.try_reserve(group.len())?;
            s.flows.reserve(addr, group.len())?;
        }
        let mut link = Link::new(channel);
        let capacity = services
            .values()
            .map(|s| s.store.plan.max_pending)
            .fold(0usize, usize::saturating_add)
            .clamp(BATCH, 65536 - 2 * BATCH);
        link.book = journal::Book::sender(access, capacity + 2 * BATCH);
        let mut grants = Vec::with_capacity(services.len());
        for s in services.values() {
            let range = (layout.reader..s.store.plan.owner_partitions).step_by(layout.workers);
            #[cfg(target_os = "linux")]
            if !range.clone().eq(s.sockets.iter().map(|&(q, _)| q)) {
                return Err(invalid("incomplete UDP grant").into());
            }
            grants.push(Partitions {
                addr: s.addr,
                first: layout.reader,
                stride: layout.workers,
                count: range.count(),
            });
        }
        Ok(Self {
            access,
            grants,
            permitted: 0,
            #[cfg(target_os = "linux")]
            attached: if inherited.is_empty() {
                services.len()
            } else {
                0
            },
            services: services.into_values().collect(),
            #[cfg(windows)]
            wake,
            #[cfg(windows)]
            wake_errors: (0, 0),
            #[cfg(windows)]
            wait_error: None,
            first_service: 0,
            seat: (layout.bank, layout.reader),
            link,
            disconnected: false,
            replay: None,
            role: Role::Standby,
            generation: ctx.generation,
            resumed: None,
            coverage: None,
            #[cfg(target_os = "linux")]
            inherited,
            logger: ctx.logger.clone(),
            last_report: 0,
        })
    }
    #[cfg(target_os = "linux")]
    pub fn watch(&self, poller: &crate::platform::Poller) -> io::Result<()> {
        // Keep inherited tables flat while populating them. Nested epoll
        // inserts compete across candidates. The final batch attaches these
        // pollers before Snapshot can be acknowledged, still before Pause.
        for fd in self.watches() {
            poller.add_inactive(fd, super::super::worker::MANAGED_TOKEN)?;
        }
        poller.add(
            self.link.channel.as_raw_fd(),
            super::super::worker::MANAGED_TOKEN,
        )
    }
    pub fn prompt(&self) -> bool {
        if self.disconnected {
            return false;
        }
        cfg!(windows)
            || !self.link.out.is_empty()
            || self.link.channel.buffered()
            || self
                .services
                .iter()
                .any(|s| s.held.is_some() || !s.sends.is_empty() || !s.async_settled())
    }
    fn service(&mut self, addr: SocketAddr) -> io::Result<&mut Service> {
        let index = self
            .services
            .binary_search_by_key(&addr, |s| s.addr)
            .map_err(|_| invalid("unknown UDP listener"))?;
        Ok(&mut self.services[index])
    }
    // Keep only the core's unregistered, inaccessible listener copies.
    // Consuming self drops every upstream, imported FD, buffer and channel
    // before the worker can acknowledge the stop on its independent pipe.
    pub fn suspend(
        mut self,
        layout: &Layout,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> Option<Vec<UdpSocket>> {
        #[cfg(target_os = "linux")]
        {
            for fd in self.watches() {
                poller.delete(fd).ok()?;
            }
            if !self.disconnected {
                poller.delete(self.link.channel.as_raw_fd()).ok()?;
            }
        }
        let mut by_queue = BTreeMap::new();
        for service in &mut self.services {
            for (q, socket) in service.sockets.drain(..) {
                by_queue.insert((service.addr, q), socket);
            }
        }
        layout
            .sockets
            .iter()
            .map(|(b, q)| by_queue.remove(&(b.address, *q)))
            .collect()
    }
    pub fn detach(&mut self, #[cfg(target_os = "linux")] poller: &crate::platform::Poller) {
        #[cfg(target_os = "linux")]
        {
            for fd in self.watches() {
                let _ = poller.delete(fd);
            }
            let _ = poller.delete(self.link.channel.as_raw_fd());
            self.inherited.clear();
        }
        #[cfg(target_os = "linux")]
        if matches!(self.role, Role::Frozen(_)) {
            for mut service in self.services.drain(..) {
                let records = std::mem::take(&mut service.records);
                // Drop the private epoll before its watched descriptors.
                // No Detached/Quiesced acknowledgement until all runs finish.
                drop(service);
                let mut batch = close::CloseBatch::new(records.len());
                for entry in records.into_values() {
                    batch.push(entry.socket);
                }
                batch.finish();
            }
        }
        self.services.clear();
        if !self.link.out.is_empty() || self.link.channel.buffered() {
            // A partial frame may own both imported descriptors and a
            // Winsock send in progress. Drop the entire channel at scope
            // exit. The worker sends Quiesced only after Runtime is gone.
            self.link.out.clear();
            return;
        }
        self.link.control(Msg::Detached);
        let _ = self.link.flush();
    }
    #[cfg(target_os = "linux")]
    fn watches(&self) -> impl Iterator<Item = std::os::fd::RawFd> + '_ {
        self.services
            .iter()
            .enumerate()
            .flat_map(move |(index, s)| {
                s.sockets
                    .iter()
                    .map(|(_, socket)| socket.as_raw_fd())
                    .chain((index < self.attached).then(|| s.ready.as_raw_fd()))
            })
    }
    #[cfg(target_os = "linux")]
    fn interest(&self, poller: &crate::platform::Poller, enable: bool) -> io::Result<()> {
        for fd in self.watches() {
            poller.set_readable(fd, super::super::worker::MANAGED_TOKEN, enable)?;
        }
        Ok(())
    }
    fn begin_cover(&mut self, resumed: Option<u64>) {
        self.role = Role::Live;
        self.resumed = resumed;
        self.link.control(Msg::Reading {
            access: self.access,
            attempt: resumed.unwrap_or(self.generation),
        });
        for s in &mut self.services {
            s.queues_left = 0;
            s.probes_left = s.sockets.len();
            #[cfg(windows)]
            s.ready.begin_cover();
        }
        self.coverage = Some(Coverage { probed: false });
    }

    fn continue_cover(&mut self) -> bool {
        let Some(coverage) = &mut self.coverage else {
            return false;
        };
        // Count real listener probes only. A held tail or a temporary
        // Winsock backoff can suppress ingress for an entire turn.
        if self.services.iter().any(|s| s.probes_left != 0) {
            return self
                .services
                .iter()
                .any(|s| s.probes_left != 0 && s.held.is_none() && s.queues_left != 0);
        }
        #[cfg(windows)]
        if self.services.iter().any(|s| s.ready.covering()) {
            return true;
        }
        for &run in &self.grants {
            self.link.control(Msg::Covered {
                access: self.access,
                attempt: self.resumed.unwrap_or(self.generation),
                run,
            });
        }
        for _ in 0..=usize::from(coverage.probed) {
            self.link
                .control(self.resumed.map_or(Msg::Serving, Msg::Resumed));
        }
        self.coverage = None;
        self.release_leases();
        false
    }

    #[cfg(windows)]
    fn watch_router(&self) -> bool {
        !self.disconnected
            && (self.role == Role::Live || self.role.draining().is_some())
            && !self.services[0].store.fenced(self.seat.0, self.seat.1)
    }

    #[cfg(windows)]
    pub fn prepare_wait(&mut self) -> bool {
        match self.arm_wait() {
            Ok(wait) => wait,
            Err(error) => {
                // Go through step's managed-role detachment path, leaving
                // the other listeners and the worker control pipe intact.
                self.wait_error = Some(error);
                false
            }
        }
    }

    #[cfg(windows)]
    fn arm_wait(&mut self) -> io::Result<bool> {
        if !self.watch_router() {
            return Ok(true);
        }
        self.wake.arm()?;
        for s in &mut self.services {
            // A protected tail waits for the relevant capacity. An already
            // set data bit cannot make this capacity available.
            let can_drain = s.held.is_none()
                && (self.role == Role::Live
                    || (s.send_credit()
                        && s.async_credit()
                        && s.pending.len() < s.store.plan.max_pending
                        && self.link.out.len() < s.store.plan.max_pending));
            if can_drain && s.router.signalled()? {
                return Ok(false);
            }
        }
        self.wake.armed()
    }

    #[cfg(windows)]
    pub fn finish_wait(&mut self) {
        if self.wait_error.is_none() && self.watch_router() {
            self.wait_error = self.wake.disarm().err();
        }
    }

    #[cfg(windows)]
    pub fn wait_sockets(&self) -> impl Iterator<Item = &UdpSocket> {
        let now = now_ms();
        let live = self.role == Role::Live && self.wait_error.is_none() && self.watch_router();
        self.services
            .iter()
            .filter(move |s| live && s.held.is_none() && s.ingress.ready(now))
            .flat_map(|s| s.sockets.iter().map(|(_, socket)| socket))
            .chain(self.wake.watch(now))
    }

    pub fn step(
        &mut self,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<bool> {
        if self.disconnected {
            return Ok(false);
        }
        let now = now_ms();
        #[cfg(windows)]
        if let Some(error) = self.wait_error.take() {
            return Err(error);
        }
        #[cfg(windows)]
        self.wake.drain(now);
        #[cfg(target_os = "linux")]
        if !self.inherited.is_empty() {
            for _ in 0..BATCH * 2 {
                let Some(r) = self.inherited.pop() else { break };
                self.service(r.meta.key.0)?.install(r)?;
            }
            if !self.inherited.is_empty() {
                // The pending Snapshot keeps the registry channel readable,
                // so a zero-timeout poll need not give an active owner a
                // turn. Offer the CPU between large batches, never on the
                // live path or in the final four batches before Loaded.
                if self.inherited.len() > 8 * BATCH {
                    std::thread::yield_now();
                }
                return Ok(true);
            }
            self.inherited = Vec::new();
            // Close the preflight barrier only after all inactive parent
            // watches succeeded. Errors here abort the candidate, leaving
            // the old owners and queued upstream datagrams untouched.
            for service in &self.services {
                poller.add_inactive(
                    service.ready.as_raw_fd(),
                    super::super::worker::MANAGED_TOKEN,
                )?;
                self.attached += 1;
            }
        }
        let mut busy = false;
        for i in 0..BATCH {
            let Some((msg, fd)) = self.link.recv()? else {
                break;
            };
            busy = i + 1 == BATCH;
            match msg {
                Msg::Progress { epoch, through } => {
                    // Replayed records are indexed relative to the
                    // current prefix. Advancing it also advances the base.
                    let n = self.link.book.processed;
                    self.link.book.confirm(epoch, through)?;
                    if let Some(cursor) = &mut self.replay {
                        *cursor = cursor
                            .checked_sub((through - n) as usize)
                            .ok_or_else(|| invalid("unissued UDP replay ACK"))?;
                    }
                }
                Msg::Partition(p, step) if self.role == Role::Live && self.coverage.is_none() => {
                    let i = self
                        .services
                        .binary_search_by_key(&p.addr, |s| s.addr)
                        .map_err(|_| invalid("unknown partition listener"))?;
                    self.services[i].partition(
                        &mut self.link,
                        p,
                        step,
                        #[cfg(target_os = "linux")]
                        poller,
                    )?;
                }
                Msg::Install(meta) if self.role == Role::Live => {
                    self.service(meta.key.0)?
                        .install_partition(Record::checked(meta, fd)?)?;
                }
                Msg::Install(meta) if self.role == Role::Standby => {
                    let s = self.service(meta.key.0)?;
                    s.install(Record::checked(meta, fd)?)?;
                }
                Msg::Remove((addr, id)) if self.role == Role::Standby => {
                    self.service(addr)?.remove(id)?;
                }
                Msg::Accepted((addr, id)) => {
                    let s = self.service(addr)?;
                    if !(1..1 << 62).contains(&id) {
                        return Err(invalid("unexpected UDP acknowledgement"));
                    }
                    // A shared admission may already have been observed by
                    // the bounded probe. An old id can never be reused.
                    if s.pending.contains(&id) && !s.store.admitted(s.records[&id].meta((addr, id)))
                    {
                        return Err(invalid("unpublished UDP acknowledgement"));
                    }
                    s.pending.remove(&id);
                }
                Msg::Resolved((addr, id)) => {
                    let s = self.service(addr)?;
                    if s.pending.remove(&id) {
                        let meta = s.records[&id].meta((addr, id));
                        s.finish_refusal(meta)?;
                    }
                }
                Msg::Lease(msg) => self.handle_lease(msg)?,
                Msg::Snapshot if self.role == Role::Standby => self.link.control(Msg::Loaded),
                Msg::Seal if self.role == Role::Standby => {
                    self.standby_leases(false)?;
                    self.link.control(Msg::Prepared)
                }
                Msg::Permit { access, run }
                    if self.role == Role::Standby
                        && self.access == access
                        && self.grants.get(self.permitted) == Some(&run) =>
                {
                    self.permitted += 1;
                }
                Msg::Grant if self.role == Role::Standby && self.permitted == self.grants.len() => {
                    self.standby_leases(true)?;
                    self.role = Role::Owner;
                    self.link.control(Msg::Ready)
                }
                Msg::Serve if self.role == Role::Owner => {
                    #[cfg(target_os = "linux")]
                    self.interest(poller, true)?;
                    self.begin_cover(None);
                }
                Msg::Pause(g) if self.role == Role::Live => {
                    self.role = Role::Pausing(g);
                    if !self.arm_tail(g)? {
                        self.role = Role::Aborting(g);
                        self.link.control(Msg::Unsettled(g));
                    }
                    self.resumed = None;
                    #[cfg(target_os = "linux")]
                    self.interest(poller, false)?;
                }
                Msg::Freeze(g) if self.role == Role::Paused(g) => self.role = Role::Freezing(g),
                // The broker may already have sent this before Unsettled
                // reached it. Never acknowledge a failed handoff as Frozen.
                Msg::Freeze(g) if self.role == Role::Aborting(g) => {}
                Msg::ConfirmLive(g) if self.role == Role::Live => {
                    self.begin_cover(Some(g));
                }
                Msg::Resume(g) if self.role.paused_for(g) => {
                    self.release_leases();
                    #[cfg(windows)]
                    for service in &mut self.services {
                        service.router.resume();
                    }
                    #[cfg(target_os = "linux")]
                    self.interest(poller, true)?;
                    self.begin_cover(Some(g));
                }
                Msg::CheckRole(g) => {
                    if let Some(ack) = self.role.acknowledgement(self.generation, self.resumed, g) {
                        if let Some(coverage) = &mut self.coverage {
                            coverage.probed = true;
                        } else {
                            self.link.control(ack);
                        }
                    }
                }
                _ => return Err(invalid("unexpected UDP worker role")),
            }
        }
        if self.replay.is_some() {
            self.replay_batch(now)?;
            self.link.flush()?;
            return Ok(
                self.link.channel.buffered() || self.replay.is_some() && self.link.out.is_empty()
            );
        }
        // A delayed Resume/Serve can beat a stop frame on the separate
        // control channel. A revoked worker cannot resume business IO.
        if self
            .services
            .first()
            .is_some_and(|s| s.store.fenced(self.seat.0, self.seat.1))
        {
            return Ok(false);
        }
        // Grant only installs authority. Wait for Serve before touching
        // shared forwarding lanes or consuming a queued upstream reply.
        let draining = self.role.draining();
        if self.role == Role::Live || draining.is_some() {
            let mut settled = true;
            // The custody channel is shared. Rotate who may spend its first
            // credit, including when max_pending is only one.
            let first = self.first_service;
            self.first_service = (first + 1) % self.services.len().max(1);
            let (head, tail) = self.services.split_at_mut(first);
            for s in tail.iter_mut().chain(head) {
                let before = s.losses();
                if self.role == Role::Live && self.coverage.is_none() {
                    if s.cut.is_some() {
                        busy |= s.progress_partition(
                            &mut self.link,
                            now,
                            #[cfg(target_os = "linux")]
                            poller,
                        )?;
                    } else if s.next_repair_check <= now {
                        s.next_repair_check = now.saturating_add(10);
                        if let Some(q) = s.handler.poll_partition_repair() {
                            self.link.control(Msg::Partition(
                                Partition {
                                    addr: s.addr,
                                    q,
                                    access: self.access,
                                    attempt: 0,
                                },
                                RepairStep::Request,
                            ));
                        }
                    }
                }
                busy |= s.reconcile_pending(&mut self.link, now, draining.is_some());
                let retries_ok = s.retry(now_ms(), draining.is_some());
                if self.role == Role::Live {
                    if s.held.is_some() && s.lease.guard.is_none() {
                        s.resume_tail(&mut self.link, now_ms())?;
                    }
                    busy |= s.expire(&mut self.link, now_ms())?;
                }
                busy |= s.progress_operations(now_ms(), draining.is_some());
                #[cfg(windows)]
                {
                    if matches!(self.role, Role::Pausing(_)) {
                        settled &= s.router.flushed(now_ms())?
                    }
                    for i in 0..BATCH {
                        // Reserve an entire reply slot before taking a tail
                        // from shared storage. Keep the ticket at its source
                        // until local send and registration pressure clears.
                        if s.held.is_some()
                            || draining.is_some()
                                && (!retries_ok
                                    || !s.send_credit()
                                    || !s.async_credit()
                                    || s.pending.len() >= s.store.plan.max_pending
                                    || self.link.out.len() >= s.store.plan.max_pending)
                        {
                            break;
                        }
                        let Some((q, peer, local, n)) = s.router.recv(&mut s.packet, now_ms())?
                        else {
                            busy |= s.router.needs_continuation();
                            break;
                        };
                        if let Err(admission) =
                            s.client(&mut self.link, q, peer, local, n, now_ms())
                        {
                            if draining.is_some() || s.lease.guard.is_some() {
                                // Keep the ticket until the original tail
                                // is admitted, revoked or actually expires.
                                s.router.defer()?;
                                s.protect_admission(&mut self.link, admission, true);
                                break;
                            }
                            s.refused += 1;
                        }
                        s.router.settle()?;
                        busy |= i + 1 == BATCH;
                        if draining.is_some() && s.losses() != before {
                            break;
                        }
                    }
                    if matches!(self.role, Role::Freezing(_)) {
                        settled &= s.router.drained()?
                    }
                }
                let retries_ok = retries_ok && s.held.is_none();
                if self.role == Role::Live {
                    if s.held.is_none() {
                        busy |= s.receive(&mut self.link)?;
                    }
                    busy |= s.responses()?;
                    if s.cut.is_some() {
                        busy |= s.finish_partition(&mut self.link);
                    }
                }
                let delta = s.losses().saturating_sub(before);
                s.store.record_losses(delta);
                if let Some(g) = draining {
                    if !retries_ok || delta != 0 {
                        // A failure invalidates both barriers, even after a
                        // Paused acknowledgement. Only Resume clears it.
                        self.role = Role::Aborting(g);
                        self.link.control(Msg::Unsettled(g));
                        break;
                    }
                }
                settled &= s.pending.is_empty() && s.sends.is_empty() && s.async_settled();
            }
            settled &= self.link.book.entries.is_empty();
            match self.role {
                Role::Live => busy |= self.continue_cover(),
                Role::Pausing(g) if settled => {
                    self.role = Role::Paused(g);
                    self.link.control(Msg::Paused(g))
                }
                Role::Freezing(g) if settled => {
                    self.role = Role::Frozen(g);
                    self.link.control(Msg::Frozen(g))
                }
                _ => {}
            }
        }
        if now.saturating_sub(self.last_report) >= 1000 {
            #[cfg(windows)]
            {
                let errors = self.wake.errors();
                if errors != self.wake_errors {
                    self.wake_errors = errors;
                    self.logger.report(
                        crate::logging::Level::Warn,
                        "udp",
                        format_args!(
                            "managed wake pid={} access={} send_errors={} receive_errors={}",
                            std::process::id(),
                            self.services[0].access,
                            errors.0,
                            errors.1
                        ),
                    );
                }
            }
            for service in &mut self.services {
                #[cfg(windows)]
                if let Some((code, errors, empty, received)) = service.ingress.report() {
                    self.logger.report(crate::logging::Level::Warn,"udp",format_args!(
                        "managed listener={} pid={} access={} receive_error={} errors_total={} empty_total={} received_total={}",
                        service.addr,std::process::id(),service.access,code,errors,empty,received
                    ));
                }
                #[cfg(windows)]
                let forwarded_drops = service.router.drops();
                #[cfg(target_os = "linux")]
                let forwarded_drops = 0;
                let operations::Stats {
                    stale,
                    cancelled,
                    foreign,
                    duplicate,
                    expired,
                    merged,
                } = service.operations.stats;
                let losses = service
                    .losses()
                    .saturating_add(stale)
                    .saturating_add(foreign)
                    .saturating_add(duplicate)
                    .saturating_add(expired);
                if service.failures != losses {
                    service.failures = losses;
                    self.logger.report(
                        crate::logging::Level::Warn,
                        "udp",
                        format_args!(
                            "managed listener={} sessions={} pending={} refused_total={} dropped_total={} forward_drops_total={} stale_operations={stale} cancelled_operations={cancelled} foreign_operations={foreign} duplicate_operations={duplicate} expired_operations={expired} merged_operations={merged}",
                            service.addr, service.records.len(), service.pending.len(),
                            service.refused, service.dropped, forwarded_drops
                        ),
                    );
                }
            }
            self.last_report = now;
        }
        self.link.flush()?;
        Ok(busy || self.link.channel.buffered())
    }
}

impl Service {
    // Accepted is the normal fast path. A delayed or lost control frame
    // must not pin a registered socket or block Freeze forever. Bound the
    // fallback sweep and fix its upper id to avoid starvation under churn.
    fn reconcile_pending(&mut self, link: &mut Link, now: u64, draining: bool) -> bool {
        use std::ops::Bound::{Excluded, Included};
        let Some(&high) = self.pending.last() else {
            return false;
        };
        let urgent = draining || self.pending.len() == self.store.plan.max_pending;
        if self.probe.end == 0 {
            if !urgent && self.probe.next_ms > now {
                return false;
            }
            self.probe.end = high;
        }
        let retry = now >= self.probe.retry_ms && link.out.is_empty();
        let mut verified = [0u64; BATCH];
        let mut len = 0;
        let mut visited = 0;
        let range = (Excluded(self.probe.cursor), Included(self.probe.end));
        for &id in self.pending.range(range).take(BATCH) {
            self.probe.cursor = id;
            visited += 1;
            let r = &self.records[&id];
            let meta = r.meta((self.addr, id));
            if self.store.admitted(meta) {
                verified[len] = id;
                len += 1;
            } else if retry
                && self.deadline(r.slot as usize) > now
                && self.store.pending(meta, self.access)
            {
                // A healthy, ordered stream needs only a watermark query.
                // Never create another transfer before fencing that stream.
                if link.out.is_empty() {
                    link.control(Msg::Query(link.book.epoch));
                }
            }
        }
        for id in &verified[..len] {
            self.pending.remove(id);
        }
        if visited == BATCH && self.probe.cursor < self.probe.end {
            return true;
        }
        self.probe = PendingProbe {
            retry_ms: if retry {
                now.saturating_add(100)
            } else {
                self.probe.retry_ms
            },
            next_ms: now.saturating_add(50),
            ..Default::default()
        };
        false
    }

    fn losses(&self) -> u64 {
        let total = self.refused.saturating_add(self.dropped);
        #[cfg(windows)]
        let total = total.saturating_add(self.router.drops());
        total
    }

    fn deadline(&self, slot: usize) -> u64 {
        self.store
            .last_slot(slot)
            .saturating_add(self.store.plan.idle_timeout_ms)
    }

    fn install(&mut self, record: Record) -> io::Result<()> {
        let m = record.meta;
        let id = m.key.1;
        if m.slot >= self.store.plan.max_sessions
            || id == 0
            || m.key.0 != self.addr
            || m.partition >= self.store.plan.owner_partitions
        {
            return Err(invalid("duplicate or invalid UDP snapshot"));
        }
        #[cfg(target_os = "linux")]
        let socket_index = self
            .sockets
            .binary_search_by_key(&m.partition, |(q, _)| *q)
            .map_err(|_| invalid("wrong managed UDP partition"))?;
        #[cfg(windows)]
        if !self.router.owns(m.partition, m.client, m.local) {
            return Err(invalid("wrong managed UDP partition"));
        }
        let due = self.deadline(m.slot);
        let std::collections::hash_map::Entry::Vacant(entry) = self.records.entry(id) else {
            return Err(invalid("duplicate UDP id"));
        };
        let endpoints = endpoints::Endpoints::new(&m)?;
        self.flows.insert(m.client, m.local, id)?;
        if let Err(e) = self.ready.add(&record.socket, id) {
            self.flows.remove(m.client, m.local);
            return Err(e);
        }
        self.expiry.insert((due, id));
        entry.insert(Installed {
            // state_zone bounds slots to u32 and validate caps queues at 4096.
            slot: m.slot as u32,
            partition: m.partition as u16,
            endpoints,
            socket: record.socket,
            due,
            #[cfg(target_os = "linux")]
            socket_index: socket_index as u16,
        });
        Ok(())
    }
    fn remove(&mut self, id: u64) -> io::Result<()> {
        let r = self
            .records
            .remove(&id)
            .ok_or_else(|| invalid("missing UDP record"))?;
        self.ready.remove(&r.socket, id);
        self.expiry.remove(&(r.due, id));
        let (client, local) = r.endpoints.client();
        self.flows.remove(client, local);
        self.handler.on_remove(id);
        Ok(())
    }
    fn expire(&mut self, link: &mut Link, now: u64) -> io::Result<bool> {
        for _ in 0..BATCH {
            let Some(&(due, id)) = self.expiry.first() else {
                break;
            };
            if due > now || link.out.len() >= self.store.plan.max_pending || !link.book.space(2) {
                break;
            }
            let Some(r) = self.records.get(&id) else {
                self.expiry.pop_first();
                continue;
            };
            let next = self.deadline(r.slot as usize);
            let stopped = self.stopped(r.partition as usize);
            if stopped && self.detach_expired(id)? {
                continue;
            }
            if stopped
                || next > now
                || self.blocked.contains(&(id, true))
                || self.blocked.contains(&(id, false))
            {
                let due = next.max(now.saturating_add(1));
                self.expiry.pop_first();
                self.expiry.insert((due, id));
                self.records.get_mut(&id).unwrap().due = due;
                continue;
            }
            let r = &self.records[&id];
            #[cfg(windows)]
            {
                let (client, local) = r.endpoints.client();
                self.router.deleted(client, local)?;
            }
            let resolve = self.pending.remove(&id).then(|| r.meta((self.addr, id)));
            self.remove(id)?;
            if let Some(meta) = resolve {
                // Registration may have completed since our last probe.
                // Resolve an unpublished claim and explicitly release the
                // admitted case, in order, without changing its verdict.
                link.mutation(Msg::Resolve(meta), None, now);
            }
            link.mutation(Msg::Release((self.addr, id)), None, now)
        }
        Ok(link.out.len() < self.store.plan.max_pending
            && link.book.space(2)
            && self.expiry.first().is_some_and(|&(due, _)| due <= now))
    }
    fn resume_tail(&mut self, link: &mut Link, now: u64) -> io::Result<()> {
        let Some(mut tail) = self.held.take() else {
            return Ok(());
        };
        if tail.retry_at == 0 {
            // The retry window starts on Resume and can never extend
            // the original datagram's idle deadline.
            tail.deadline = tail
                .deadline
                .min(now.saturating_add(self.store.plan.handoff_timeout_ms));
        }
        #[cfg(windows)]
        let valid = !tail.forwarded || self.router.deferred_active()?;
        #[cfg(target_os = "linux")]
        let valid = !tail.forwarded;
        if now >= tail.deadline || !valid {
            self.dropped += 1;
        } else {
            if now < tail.retry_at
                || self.pending.len() >= self.store.plan.max_pending
                || link.out.len() >= self.store.plan.max_pending
                || !self.async_credit()
                || !self.send_credit()
            {
                self.held = Some(tail);
                return Ok(());
            }
            self.packet[..tail.packet.len()].copy_from_slice(&tail.packet);
            if !self.start(link, &tail.admission) {
                tail.retry_at = now.saturating_add(1);
                self.held = Some(tail);
                return Ok(());
            }
        }
        #[cfg(windows)]
        if tail.forwarded {
            self.router.finish_deferred()?;
        }
        Ok(())
    }

    fn receive(&mut self, link: &mut Link) -> io::Result<bool> {
        #[cfg(windows)]
        if !self.ingress.ready(now_ms()) {
            return Ok(false);
        }
        let mut busy = false;
        if self.queues_left == 0 {
            self.queues_left = self.sockets.len();
        }
        let turns = self.queues_left.min(BATCH);
        let quota = (BATCH / self.sockets.len()).max(1);
        for _ in 0..turns {
            self.queues_left -= 1;
            let index = self.cursor;
            self.cursor = (index + 1) % self.sockets.len();
            #[cfg(target_os = "linux")]
            if self.stopped(self.sockets[index].0) {
                continue;
            }
            for i in 0..quota {
                if self.revoked() {
                    return Ok(false);
                }
                let (_queue, socket) = &self.sockets[index];
                #[cfg(target_os = "linux")]
                let result = packet_info::receive_local(socket, &mut self.packet, self.addr);
                #[cfg(windows)]
                let result = {
                    self.router.sample()?;
                    self.reader
                        .receive_local(socket, &mut self.packet, self.addr)
                };
                if self.probes_left != 0 && i == 0 {
                    self.probes_left -= 1;
                }
                let received = match result {
                    Ok(p) => {
                        #[cfg(windows)]
                        self.ingress.received();
                        p
                    }
                    #[cfg(windows)]
                    Err(e) => {
                        if self.ingress.failed(e, now_ms())? {
                            self.dropped += 1;
                            busy |= i + 1 >= quota;
                            continue;
                        }
                        break;
                    }
                    #[cfg(target_os = "linux")]
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    #[cfg(target_os = "linux")]
                    Err(_) => {
                        self.dropped += 1;
                        break;
                    }
                };
                #[cfg(target_os = "linux")]
                let (n, peer, local) = received;
                #[cfg(windows)]
                let (n, peer, local, interface) = received;
                busy |= i + 1 >= quota;
                if local.ip().is_unspecified() || n > self.packet.len() {
                    self.dropped += 1;
                    continue;
                }
                let now = now_ms();
                #[cfg(windows)]
                let Some(q) =
                    self.router
                        .route_received(peer, local, interface, &self.packet[..n], now)?
                else {
                    continue;
                };
                #[cfg(target_os = "linux")]
                let q = *_queue;
                if let Err(admission) = self.client(link, q, peer, local, n, now) {
                    if self.lease.guard.is_some() {
                        self.protect_admission(link, admission, false);
                        return Ok(true);
                    }
                    self.refused += 1;
                }
            }
        }
        if self.queues_left == 0 {
            // Rotate only after visiting every member, even if the group
            // spans several ticks. No permanent first queue under pressure.
            self.cursor = (self.cursor + 1) % self.sockets.len();
        }
        Ok(busy)
    }
    fn client(
        &mut self,
        link: &mut Link,
        partition: usize,
        client: SocketAddr,
        local: SocketAddr,
        n: usize,
        now: u64,
    ) -> Result<(), Admission> {
        #[cfg(windows)]
        if self
            .held
            .as_ref()
            .is_some_and(|h| h.admission.client == client && h.admission.local == local)
        {
            // A later arrival cannot create the same flow with a different
            // backend or overtake the retained packet.
            self.refused += 1;
            return Ok(());
        }
        if let Some(id) = self.flows.get(client, local) {
            self.dispatch(id, true, n, now);
            return Ok(());
        }
        if self.lease.guard.is_none()
            && (self.pending.len() >= self.store.plan.max_pending
                || link.out.len() >= self.store.plan.max_pending)
        {
            self.refused += 1;
            return Ok(());
        }
        let Some(backend) = self.handler.upstream(client, local) else {
            self.refused += 1;
            return Ok(());
        };
        if backend.port() == 0 || backend.ip().is_unspecified() || backend.ip().is_multicast() {
            self.refused += 1;
            return Ok(());
        }
        let admission = Admission {
            partition,
            client,
            local,
            backend,
            len: n,
            at: now,
        };
        self.start(link, &admission).then_some(()).ok_or(admission)
    }

    fn start(&mut self, link: &mut Link, admission: &Admission) -> bool {
        let now = now_ms();
        if self.pending.len() >= self.store.plan.max_pending
            || !link.book.space(2 * BATCH + 1)
            || now.saturating_sub(admission.at) >= self.store.plan.idle_timeout_ms
            || link.out.len() >= self.store.plan.max_pending
        {
            return false;
        }
        let Some((id, slot, socket)) = self.create_with_lease(admission, now) else {
            return false;
        };
        let Ok(source) = socket.local_addr() else {
            drop(socket);
            self.store.abort_create(slot, self.access);
            return false;
        };
        let meta = Meta {
            key: (self.addr, id),
            slot,
            client: admission.client,
            local: admission.local,
            source,
            backend: admission.backend,
            partition: admission.partition,
        };
        if self
            .install(Record {
                meta,
                socket: Arc::new(socket),
            })
            .is_err()
        {
            // A live epoll watch quota failure is a local admission
            // failure. No Register has been published for this slot.
            self.store.abort_create(slot, self.access);
            return false;
        }
        if self.pending.is_empty() {
            self.probe = PendingProbe {
                retry_ms: now.saturating_add(100),
                next_ms: now.saturating_add(50),
                ..Default::default()
            };
        }
        self.pending.insert(id);
        link.mutation(
            Msg::Register(meta),
            Some(&self.records[&id].socket),
            now.saturating_add(self.store.plan.idle_timeout_ms.min(2000)),
        );
        self.dispatch(id, true, admission.len, now_ms());
        true
    }
    fn responses(&mut self) -> io::Result<bool> {
        self.ready.poll(&mut self.ids)?;
        let mut busy = false;
        let quota = (BATCH / self.ids.len().max(1)).clamp(1, 8);
        for i in 0..self.ids.len() {
            let id = self.ids[i];
            for turn in 0..quota {
                if self.revoked() {
                    return Ok(false);
                }
                let Some(r) = self.records.get(&id) else {
                    break;
                };
                if self.stopped(r.partition as usize) {
                    break;
                }
                let deadline = self.deadline(r.slot as usize);
                if deadline <= now_ms() {
                    // A level-triggered stale socket must not spin while
                    // Release is waiting on registration or channel credit.
                    self.ready.remove(&r.socket, id);
                    self.dropped += 1;
                    break;
                }
                match r.socket.recv(&mut self.packet) {
                    Ok(n) => self.dispatch(id, false, n, now_ms()),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => {
                        self.backend_error(id, &e);
                        self.dropped += 1;
                        break;
                    }
                }
                busy |= turn + 1 == quota;
            }
        }
        Ok(busy)
    }
    fn backend_error(&mut self, id: u64, error: &io::Error) {
        use io::ErrorKind::*;
        if matches!(
            error.kind(),
            ConnectionRefused | ConnectionReset | HostUnreachable | NetworkUnreachable | TimedOut
        ) {
            if let Some(record) = self.records.get(&id) {
                // As with a successful recv, authority or the session
                // deadline can change between the preflight check and I/O.
                if self.revoked() || self.deadline(record.slot as usize) <= now_ms() {
                    return;
                }
                let flow = self.flow(record.meta((self.addr, id)));
                self.handler.on_backend_error(&flow);
            }
        }
    }

    fn dispatch(&mut self, id: u64, upstream: bool, n: usize, now: u64) {
        let meta = self.records[&id].meta((self.addr, id));
        // Expiry work is bounded and can be stalled by a full custody
        // channel. Never revive an expired session, including a response
        // that crossed the deadline in recv().
        if self.deadline(meta.slot) <= now || self.revoked() {
            self.dropped += 1;
            return;
        }
        if !self.state.is_empty() {
            self.request(meta, upstream, n, now);
            return;
        }
        let flow = self.flow(meta);
        let output = if upstream {
            self.handler
                .on_client(&flow, &mut self.state, &mut self.packet, n)
        } else {
            self.handler
                .on_upstream(&flow, &mut self.state, &mut self.packet, n)
        };
        if output.is_some_and(|len| len > self.packet.len())
            || self.revoked()
            || now.saturating_add(self.store.plan.idle_timeout_ms) <= now_ms()
        {
            self.dropped += 1;
            return;
        }
        self.store.publish(meta, &self.state, now);
        if let Some(len) = output {
            self.forward(&flow, upstream, len, now, None);
        }
    }
    fn flow(&self, meta: Meta) -> Flow {
        Flow {
            id: meta.key.1,
            generation: self.generation,
            client: meta.client,
            local: meta.local,
            backend: meta.backend,
            source: meta.source,
            partition: meta.partition,
        }
    }
    fn forward(
        &mut self,
        flow: &Flow,
        upstream: bool,
        len: usize,
        now: u64,
        guard: Option<SendGuard>,
    ) {
        let id = flow.id;
        if guard
            .as_ref()
            .is_some_and(|g| g.expired(now_ms()) || self.revoked())
        {
            self.sent(guard.as_ref(), SendResult::Expired);
            self.dropped += 1;
            return;
        }
        let data = &self.packet[..len];
        if !self.blocked.contains(&(id, upstream)) {
            match self.send(id, upstream, data, Some(flow)) {
                Ok(size) if size == len => {
                    self.sent(guard.as_ref(), SendResult::Sent);
                    return;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                result => {
                    if let (true, Err(e)) = (upstream, result) {
                        self.backend_error(id, &e);
                    }
                    self.sent(guard.as_ref(), SendResult::Failed);
                    self.dropped += 1;
                    return;
                }
            }
        }
        if self.sends.len() == BATCH || self.send_bytes + len > SEND_BYTES {
            self.sent(guard.as_ref(), SendResult::QueueFull);
            self.dropped += 1;
            return;
        }
        self.blocked.insert((id, upstream));
        self.send_bytes += len;
        self.sends.push_back(Retry {
            guard: guard.map(Box::new),
            id,
            upstream,
            bytes: data.into(),
            at: now,
        });
    }
    fn send(&self, id: u64, upstream: bool, data: &[u8], flow: Option<&Flow>) -> io::Result<usize> {
        let record = self
            .records
            .get(&id)
            .ok_or_else(|| invalid("expired UDP flow"))?;
        if upstream {
            return record.socket.send(data);
        }
        // Immediate dispatch already decoded the pair. Only queued
        // retries have to reconstruct it from a fresh record lookup.
        let (client, local) =
            flow.map_or_else(|| record.endpoints.client(), |f| (f.client, f.local));
        #[cfg(target_os = "linux")]
        {
            let socket = &self.sockets[usize::from(record.socket_index)].1;
            packet_info::send_local(socket, data, local, client)
        }
        #[cfg(windows)]
        self.reader
            .send_local(&self.sockets[0].1, data, local, client)
    }
    fn retry(&mut self, now: u64, protected: bool) -> bool {
        if self.sends.is_empty() {
            return true;
        }
        // Rotate the original queue exactly once. If one direction blocks
        // again, later packets for it must stay behind its head. Independent
        // flows and the reverse direction still get a chance to make progress.
        self.blocked.clear();
        let mut valid = true;
        for _ in 0..self.sends.len() {
            let item = self.sends.pop_front().unwrap();
            let key = (item.id, item.upstream);
            let now = now.max(now_ms());
            let guard = item.guard.as_deref();
            let expired = self.revoked()
                || now.saturating_sub(item.at) >= SEND_TIMEOUT_MS
                || guard.is_some_and(|g| g.expired(now))
                || self
                    .records
                    .get(&item.id)
                    .is_none_or(|r| self.deadline(r.slot as usize) <= now);
            if expired && protected {
                valid = false;
            } else if expired {
                self.sent(guard, SendResult::Expired);
                self.dropped += 1;
                self.send_bytes -= item.bytes.len();
                continue;
            } else if !self.blocked.contains(&key) {
                if guard.is_some_and(|g| !self.current_send(g)) {
                    self.dropped += 1;
                    self.send_bytes -= item.bytes.len();
                    continue;
                }
                match self.send(item.id, item.upstream, &item.bytes, None) {
                    Ok(n) if n == item.bytes.len() => {
                        self.sent(guard, SendResult::Sent);
                        self.send_bytes -= n;
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    result => {
                        if let (true, Err(e)) = (item.upstream, result) {
                            self.backend_error(item.id, &e);
                        }
                        self.sent(guard, SendResult::Failed);
                        self.dropped += 1;
                        self.send_bytes -= item.bytes.len();
                        continue;
                    }
                }
            }
            self.blocked.insert(key);
            self.sends.push_back(item);
        }
        valid
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    mod lease_tests;
    mod recovery_tests;
    mod requests;
    struct Echo;

    impl Handler for Echo {
        fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
            None
        }
    }

    struct Fixture {
        service: Service,
        meta: Meta,
        backend: UdpSocket,
        client: UdpSocket,
    }

    fn fixture() -> Fixture {
        fixture_with(ManagedUdp {
            max_sessions: 2,
            idle_timeout_ms: 1000,
            ..Default::default()
        })
    }

    fn fixture_with(mut plan: ManagedUdp) -> Fixture {
        // These local role fixtures have no broker.
        plan.lease_min_per_pool = Some(0);
        let local = "127.0.0.1:0";
        let listener = packet_info::bind_udp_listener(local.parse().unwrap()).unwrap();
        let addr = listener.local_addr().unwrap();
        let backend = UdpSocket::bind(local).unwrap();
        backend.set_nonblocking(true).unwrap();
        let client = UdpSocket::bind(local).unwrap();
        client.set_nonblocking(true).unwrap();
        let zone = plan.state_zone(&name(addr)).unwrap();
        let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
        let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
        let store = Store::new(&shared, addr, &plan).unwrap();
        let (id, slot, socket) = store
            .create(backend.local_addr().unwrap(), 1, now_ms())
            .unwrap();
        let meta = Meta {
            key: (addr, id),
            slot,
            partition: 0,
            client: client.local_addr().unwrap(),
            local: addr,
            source: socket.local_addr().unwrap(),
            backend: backend.local_addr().unwrap(),
        };
        store.admit(meta, 1).unwrap();
        let mut service = Service {
            lease: Default::default(),
            addr,
            store,
            handler: Box::new(Echo),
            operations: Operations::default(),
            generation: 1,
            access: 1,
            sockets: vec![(0, listener)],
            cursor: 0,
            queues_left: 0,
            probes_left: 0,
            held: None,
            ready: ready::Ready::new().unwrap(),
            ids: Vec::new(),
            flows: flows::Flows::default(),
            records: HashMap::new(),
            pending: BTreeSet::new(),
            probe: PendingProbe::default(),
            cut: None,
            last_repair: 0,
            next_repair_check: 0,
            expiry: BTreeSet::new(),
            packet: vec![0; 65535].into_boxed_slice(),
            state: vec![0; plan.extension_bytes].into_boxed_slice(),
            refused: 0,
            dropped: 0,
            failures: 0,
            sends: VecDeque::new(),
            blocked: HashSet::new(),
            send_bytes: 0,
        };
        service
            .install(Record {
                meta,
                socket: Arc::new(socket),
            })
            .unwrap();
        Fixture {
            service,
            meta,
            backend,
            client,
        }
    }

    impl Fixture {
        fn pending_send(&mut self, at: u64) {
            self.service.blocked.insert((self.meta.key.1, true));
            self.service.sends.push_back(Retry {
                guard: None,
                id: self.meta.key.1,
                upstream: true,
                bytes: b"one".as_slice().into(),
                at,
            });
            self.service.send_bytes += 3;
        }
    }

    #[test]
    fn installed_flow_does_not_duplicate_the_listener_and_map_key() {
        let fixture = fixture();
        let record = &fixture.service.records[&fixture.meta.key.1];
        assert_eq!(record.socket.local_addr().unwrap(), fixture.meta.source);
        assert!(
            size_of::<Installed>() <= 56 && size_of::<Installed>() + 96 <= size_of::<Record>(),
            "installed={} custody={}",
            size_of::<Installed>(),
            size_of::<Record>()
        );
    }

    #[test]
    fn malformed_preload_does_not_block_a_corrected_record_or_rollback() {
        let mut f = fixture();
        let s = &mut f.service;
        let id = f.meta.key.1;
        let socket = s.records[&id].socket.clone();
        s.remove(id).unwrap();
        let mut wrong = f.meta;
        wrong.source = "[::1]:81".parse().unwrap();
        assert!(
            s.install(Record {
                meta: wrong,
                socket: socket.clone()
            })
            .is_err()
        );
        assert!(s.expiry.is_empty() && s.records.is_empty());
        assert_eq!(s.flows.get(f.meta.client, f.meta.local), None);
        s.install(Record {
            meta: f.meta,
            socket,
        })
        .unwrap();
        assert_eq!(s.records[&id].meta(f.meta.key), f.meta);
        assert_eq!(s.flows.get(f.meta.client, f.meta.local), Some(id));
        let last = s.store.last(f.meta);
        s.store.publish(f.meta, &[], last + 100);
        s.remove(id).unwrap();
        assert!(s.expiry.is_empty() && s.records.is_empty());
        assert_eq!(s.flows.get(f.meta.client, f.meta.local), None);
    }

    fn assert_idle(socket: &UdpSocket) {
        assert_eq!(
            socket.recv_from(&mut [0; 8]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn backend_error_hook_only_reports_current_peer_errors_and_removal_once() {
        #[derive(Default)]
        struct Events {
            failures: Vec<(u64, SocketAddr)>,
            removals: Vec<u64>,
        }
        struct Observer(Arc<std::sync::Mutex<Events>>);
        impl Handler for Observer {
            fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
                None
            }
            fn on_backend_error(&mut self, flow: &Flow) {
                self.0
                    .lock()
                    .unwrap()
                    .failures
                    .push((flow.id, flow.backend));
            }
            fn on_remove(&mut self, id: u64) {
                self.0.lock().unwrap().removals.push(id);
            }
        }
        let mut f = fixture();
        let events = Arc::default();
        f.service.handler = Box::new(Observer(Arc::clone(&events)));
        let id = f.meta.key.1;
        let refused = io::Error::from(io::ErrorKind::ConnectionRefused);
        f.service
            .backend_error(id, &io::ErrorKind::WouldBlock.into());
        f.service
            .backend_error(id, &io::ErrorKind::OutOfMemory.into());
        f.service.backend_error(id, &refused);
        f.service.store.fence(0, 0, true);
        f.service.backend_error(id, &refused);
        f.service.store.fence(0, 0, false);
        f.service.store.publish(f.meta, &[], now_ms() - 1000);
        f.service.backend_error(id, &refused);
        f.service.remove(id).unwrap();
        f.service.backend_error(id, &refused);
        assert!(f.service.remove(id).is_err());
        let seen = events.lock().unwrap();
        assert_eq!(seen.failures, [(id, f.meta.backend)]);
        assert_eq!(seen.removals, [id]);
    }

    #[test]
    fn revoked_datagram_owner_leaves_queued_responses_untouched() {
        let mut f = fixture();
        f.backend.send_to(b"old", f.meta.source).unwrap();
        f.service.store.fence(0, 0, true);
        f.service.responses().unwrap();
        assert_idle(&f.client);
        let mut packet = [0; 3];
        assert_eq!(
            f.service.records[&f.meta.key.1]
                .socket
                .peek(&mut packet)
                .unwrap(),
            3
        );
        assert_eq!(&packet, b"old");
        f.service.store.fence(0, 0, false);
        f.service.responses().unwrap();
        assert_eq!(f.client.recv_from(&mut packet).unwrap().0, 3);
    }

    #[test]
    fn later_datagrams_cannot_pass_a_pending_send() {
        let mut f = fixture();
        let now = now_ms();
        f.pending_send(now);
        f.service.packet[..3].copy_from_slice(b"two");
        f.service.dispatch(f.meta.key.1, true, 3, now);
        assert_idle(&f.backend);
        f.service.retry(now, false);
        for expected in [b"one", b"two"] {
            let mut packet = [0; 3];
            assert_eq!(
                f.backend.recv_from(&mut packet).unwrap(),
                (3, f.meta.source)
            );
            assert_eq!(&packet, expected);
        }
        assert_eq!(f.service.send_bytes, 0);
    }

    #[test]
    fn elapsed_retry_is_discarded_before_io() {
        let mut f = fixture();
        let now = now_ms();
        f.pending_send(now - 11);
        f.service.retry(now, false);
        assert_idle(&f.backend);
        assert_eq!(f.service.dropped, 1);
        assert_eq!(f.service.send_bytes, 0);
    }

    #[test]
    fn delayed_expiry_sweep_cannot_revive_client_flow() {
        let mut f = fixture();
        let m = f.meta;
        let now = now_ms();
        f.service.store.publish(m, &[], now - 1000);
        f.service.pending.insert(m.key.1);
        let mut link = Link::new(UdpChannel::new(
            crate::platform::Channel::pair().unwrap().0,
            0,
        ));
        f.service
            .client(&mut link, 0, m.client, m.local, 1, now)
            .unwrap();
        assert_idle(&f.backend);
        assert_eq!(f.service.store.last(m), now - 1000);
    }

    #[test]
    fn delayed_expiry_sweep_cannot_deliver_stale_response() {
        let mut f = fixture();
        let now = now_ms();
        f.service.store.publish(f.meta, &[], now - 1000);
        f.backend.send_to(b"late", f.meta.source).unwrap();
        f.service.responses().unwrap();
        assert_idle(&f.client);
        assert_eq!(f.service.store.last(f.meta), now - 1000);
    }

    #[test]
    fn hot_backend_requests_continuation_after_its_quota() {
        let mut f = fixture();
        for _ in 0..9 {
            f.backend.send_to(b"response", f.meta.source).unwrap();
        }
        assert!(f.service.responses().unwrap());
    }

    #[test]
    fn paused_elapsed_retry_is_held_until_rollback() {
        let mut f = fixture();
        let now = now_ms();
        f.pending_send(now - 11);
        assert!(!f.service.retry(now, true));
        assert_idle(&f.backend);
        assert_eq!(f.service.send_bytes, 3);
        assert_eq!(f.service.dropped, 0);
        assert!(f.service.retry(now, false));
        assert_idle(&f.backend);
        assert_eq!(f.service.send_bytes, 0);
        assert_eq!(f.service.dropped, 1);
    }

    #[test]
    fn snapshot_removal_forgets_the_original_expiry_after_a_refresh() {
        let mut f = fixture();
        let last = f.service.store.last(f.meta);
        f.service.store.publish(f.meta, &[], last + 1);
        f.service.remove(f.meta.key.1).unwrap();
        assert!(f.service.expiry.is_empty());
    }

    fn driver(service: Service) -> (Runtime, Link, crate::platform::Poller) {
        driver_with(service, Vec::new())
    }

    fn driver_with(
        service: Service,
        inherited: Vec<Record>,
    ) -> (Runtime, Link, crate::platform::Poller) {
        let (worker, master) = crate::platform::Channel::pair().unwrap();
        let poller = crate::platform::Poller::new().unwrap();
        let runtime = Runtime {
            seat: (0, 0),
            access: service.access,
            grants: vec![Partitions {
                addr: service.addr,
                first: 0,
                stride: 1,
                count: service.sockets.len(),
            }],
            permitted: 0,
            services: vec![service],
            first_service: 0,
            link: Link::new(UdpChannel::new(worker, 0)),
            disconnected: false,
            replay: None,
            role: Role::Standby,
            generation: 1,
            resumed: None,
            coverage: None,
            attached: usize::from(inherited.is_empty()),
            inherited,
            logger: Default::default(),
            last_report: now_ms(),
        };
        runtime.watch(&poller).unwrap();
        (runtime, Link::new(UdpChannel::new(master, 0)), poller)
    }

    fn inherited_driver() -> (
        Runtime,
        Link,
        crate::platform::Poller,
        UdpSocket,
        UdpSocket,
        Meta,
    ) {
        let mut f = fixture();
        let socket = f.service.records[&f.meta.key.1].socket.clone();
        f.service.remove(f.meta.key.1).unwrap();
        let (runtime, master, poller) = driver_with(
            f.service,
            vec![Record {
                meta: f.meta,
                socket,
            }],
        );
        (runtime, master, poller, f.backend, f.client, f.meta)
    }

    #[test]
    fn inherited_epoll_is_flat_until_installed_and_inactive_until_serve() {
        let (mut runtime, mut master, mut poller, backend, client, meta) = inherited_driver();
        let fd = runtime.services[0].ready.as_raw_fd();
        assert_eq!(
            poller
                .set_readable(fd, 1, false)
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ENOENT)
        );
        backend.send_to(b"late", meta.source).unwrap();
        master.control(Msg::Snapshot);
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(matches!(master.recv().unwrap(), Some((Msg::Loaded, _))));
        assert!(poller.wait(0).unwrap().is_empty());
        assert_idle(&client);
        master.control(Msg::Permit {
            access: 1,
            run: runtime.grants[0],
        });
        master.control(Msg::Grant);
        master.control(Msg::Serve);
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        let mut data = [0; 4];
        assert_eq!(client.recv_from(&mut data).unwrap(), (4, meta.local));
        assert_eq!(&data, b"late");
        assert_idle(&client);
    }

    #[test]
    fn inherited_epoll_failed_last_row_still_seals_listener_for_restore() {
        let (mut runtime, _master, poller, _, _, meta) = inherited_driver();
        let layout = Layout {
            reader: 0,
            workers: 1,
            bank: 0,
            sockets: vec![(
                ListenerBinding {
                    name: "udp".into(),
                    module: "test".into(),
                    address: meta.key.0,
                },
                0,
            )],
        };
        runtime.inherited[0].meta.key.1 = 0;
        assert!(runtime.step(&poller).is_err());
        assert!(runtime.inherited.is_empty());
        let sockets = runtime
            .suspend(&layout, &poller)
            .expect("listener must remain recoverable");
        assert_eq!(sockets[0].local_addr().unwrap(), meta.key.0);
    }

    #[test]
    fn inherited_epoll_attach_failure_cannot_acknowledge_loaded() {
        let (mut runtime, mut master, poller, _, _, _) = inherited_driver();
        let fd = runtime.services[0].ready.as_raw_fd();
        // Force the same failure boundary as a depleted watch quota.
        poller.add_inactive(fd, 1).unwrap();
        master.control(Msg::Snapshot);
        master.flush().unwrap();
        assert_eq!(
            runtime.step(&poller).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert!(master.recv().unwrap().is_none());
    }

    #[test]
    fn queued_reply_waits_for_serve_and_role_probes_do_not_repeat_io() {
        let f = fixture();
        let (mut runtime, mut master, poller) = driver(f.service);
        f.backend.send_to(b"pending", f.meta.source).unwrap();
        master.control(Msg::Permit {
            access: 1,
            run: runtime.grants[0],
        });
        master.control(Msg::Grant);
        master.control(Msg::CheckRole(1));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        for _ in 0..2 {
            assert!(matches!(master.recv().unwrap(), Some((Msg::Ready, _))));
        }
        assert_idle(&f.client);
        master.control(Msg::Serve);
        master.control(Msg::CheckRole(1));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Reading { attempt: 1, .. }, _))
        ));
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Covered { attempt: 1, .. }, _))
        ));
        for _ in 0..2 {
            assert!(matches!(master.recv().unwrap(), Some((Msg::Serving, _))));
        }
        let mut packet = [0; 7];
        assert_eq!(f.client.recv_from(&mut packet).unwrap(), (7, f.meta.local));
        assert_eq!(&packet, b"pending");
        assert_idle(&f.client);
    }

    #[test]
    fn late_tail_failure_after_paused_rejects_freeze_and_confirms_resume() {
        let mut f = fixture();
        f.pending_send(now_ms() - 11);
        let (mut runtime, mut master, poller) = driver(f.service);
        // Simulate forwarded work reaching the owner after its producers
        // paused. The master can already have sent Freeze in parallel.
        runtime.role = Role::Paused(2);
        runtime.step(&poller).unwrap();
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Unsettled(2), _))
        ));
        master.control(Msg::Freeze(2));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(master.recv().unwrap().is_none());
        assert_eq!(runtime.role, Role::Aborting(2));
        assert_idle(&f.backend);
        master.control(Msg::Resume(2));
        master.control(Msg::CheckRole(2));
        master.control(Msg::CheckRole(3));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert_eq!(runtime.role, Role::Live);
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Reading { attempt: 2, .. }, _))
        ));
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Covered { attempt: 2, .. }, _))
        ));
        for _ in 0..2 {
            assert!(matches!(master.recv().unwrap(), Some((Msg::Resumed(2), _))));
        }
        assert!(master.recv().unwrap().is_none());
        assert_idle(&f.backend);
    }

    #[test]
    fn expiry_of_an_unconfirmed_registration_resolves_and_releases_in_order() {
        let mut f = fixture();
        let id = f.meta.key.1;
        f.service.pending.insert(id);
        let (mut runtime, mut master, poller) = driver(f.service);
        runtime.role = Role::Live;
        let s = &mut runtime.services[0];
        let due = s.records[&id].due;
        s.expire(&mut runtime.link, due).unwrap();
        assert!(s.pending.is_empty() && s.records.is_empty());
        runtime.link.flush().unwrap();
        assert!(matches!(master.recv().unwrap(),Some((Msg::Resolve(m),_)) if m==f.meta));
        assert!(matches!(master.recv().unwrap(),Some((Msg::Release(k),_)) if k==f.meta.key));
        master.control(Msg::Accepted(f.meta.key));
        master.control(Msg::Resolved(f.meta.key));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(runtime.services[0].records.is_empty());
    }

    #[test]
    fn lost_registration_ack_is_reconciled_and_late_ack_is_harmless() {
        let mut f = fixture();
        f.service.pending.insert(f.meta.key.1);
        let (mut runtime, mut master, poller) = driver(f.service);
        runtime.role = Role::Live;
        master.control(Msg::Pause(2));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(matches!(master.recv().unwrap(), Some((Msg::Paused(2), _))));
        master.control(Msg::Accepted(f.meta.key));
        master.control(Msg::Accepted(f.meta.key));
        master.control(Msg::Freeze(2));
        master.flush().unwrap();
        runtime.step(&poller).unwrap();
        assert!(matches!(master.recv().unwrap(), Some((Msg::Frozen(2), _))));
    }

    #[test]
    fn serving_is_reported_after_all_listener_queues_have_been_visited() {
        let mut f = fixture();
        for q in 1..=BATCH {
            f.service
                .sockets
                .push((q, f.service.sockets[0].1.try_clone().unwrap()));
        }
        let (mut runtime, mut master, poller) = driver(f.service);
        runtime.role = Role::Owner;
        master.control(Msg::Serve);
        master.control(Msg::CheckRole(1));
        master.flush().unwrap();
        assert!(runtime.step(&poller).unwrap());
        assert!(matches!(
            master.recv().unwrap(),
            Some((Msg::Reading { .. }, _))
        ));
        assert!(master.recv().unwrap().is_none());
        runtime.step(&poller).unwrap();
        assert!(
            matches!(master.recv().unwrap(), Some((Msg::Covered{run,..},_)) if run.count==BATCH+1)
        );
        assert!(matches!(master.recv().unwrap(), Some((Msg::Serving, _))));
    }

    #[test]
    fn split_control_batch_without_another_kernel_event_still_prompts() {
        let (mut runtime, mut master, poller) = driver(fixture().service);
        master.control(Msg::CheckRole(9));
        master.flush().unwrap();
        for _ in 0..BATCH {
            master.control(Msg::CheckRole(9));
        }
        master.flush().unwrap();
        assert!(runtime.step(&poller).unwrap());
        assert!(runtime.link.channel.buffered());
        assert!(runtime.prompt());
        assert!(!runtime.step(&poller).unwrap());
        assert!(!runtime.prompt());
    }

    #[test]
    fn detach_does_not_publish_queued_descriptors() {
        let f = fixture();
        let weak = Arc::downgrade(&f.service.records[&f.meta.key.1].socket);
        let (mut runtime, mut master, poller) = driver(f.service);
        runtime
            .link
            .queue(Msg::Register(f.meta), Some(&weak.upgrade().unwrap()));
        runtime.detach(&poller);
        assert!(weak.upgrade().is_none());
        assert!(master.recv().unwrap().is_none());
    }

    #[test]
    fn deferred_admission_reuses_the_original_packet_and_backend_choice() {
        struct PickOnce(Option<SocketAddr>);
        impl Handler for PickOnce {
            fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
                Some(self.0.take().expect("route selection was repeated"))
            }
        }
        let mut f = fixture();
        let now = now_ms();
        let s = &mut f.service;
        s.handler = Box::new(PickOnce(Some(f.meta.backend)));
        let (_, slot, held) = s.store.create(f.meta.backend, 4, now).unwrap();
        let mut link = Link::new(UdpChannel::new(
            crate::platform::Channel::pair().unwrap().0,
            0,
        ));
        let client = "127.0.0.1:9191".parse().unwrap();
        s.packet[..4].copy_from_slice(b"tail");
        let admission = s
            .client(&mut link, 0, client, f.meta.local, 4, now)
            .unwrap_err();
        assert_idle(&f.backend);
        assert_eq!(s.refused, 0);
        drop(held);
        s.store.abort_create(slot, 4);
        assert!(s.start(&mut link, &admission));
        let mut bytes = [0; 4];
        assert_eq!(f.backend.recv_from(&mut bytes).unwrap().0, bytes.len());
        assert_eq!(&bytes, b"tail");
        assert_idle(&f.backend);
    }

    #[test]
    fn a_busy_listener_cannot_own_every_registration_credit() {
        struct Loopback;
        impl Handler for Loopback {
            fn upstream(&mut self, peer: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
                Some(peer)
            }
        }
        let mut first = fixture();
        let mut second = fixture();
        if first.meta.local > second.meta.local {
            std::mem::swap(&mut first, &mut second);
        }
        for s in [&mut first.service, &mut second.service] {
            s.store.plan.max_pending = 1;
            s.handler = Box::new(Loopback);
        }
        let (mut runtime, mut master, poller) = driver(first.service);
        runtime.services.push(second.service);
        runtime.role = Role::Live;
        for expected in [first.meta.local, second.meta.local] {
            first.backend.send_to(b"a", first.meta.local).unwrap();
            second.backend.send_to(b"b", second.meta.local).unwrap();
            runtime.step(&poller).unwrap();
            let Some((Msg::Register(m), fd)) = master.recv().unwrap() else {
                panic!("expected one registration");
            };
            assert_eq!(m.key.0, expected);
            assert!(master.recv().unwrap().is_none());
            drop(fd);
            let s = runtime.service(m.key.0).unwrap();
            s.pending.remove(&m.key.1);
            s.remove(m.key.1).unwrap();
            s.store.abort_create(m.slot, s.access);
        }
    }

    #[test]
    fn every_queue_gets_the_first_probe_once_per_round() {
        let mut f = fixture();
        let mut link = Link::new(UdpChannel::new(
            crate::platform::Channel::pair().unwrap().0,
            0,
        ));
        let s = &mut f.service;
        s.sockets.push((1, s.sockets[0].1.try_clone().unwrap()));
        s.receive(&mut link).unwrap();
        assert_eq!(s.cursor, 1);
        s.receive(&mut link).unwrap();
        assert_eq!(s.cursor, 0);
    }
}
