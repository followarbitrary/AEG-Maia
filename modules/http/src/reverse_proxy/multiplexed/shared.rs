//! A worker owns one registry. Active streams and the idle queue hold
//! strong references. The registry and the reactor never pin a descriptor.
use super::{Field, Multiplexer, RequestFields, WebSocketUpstream};
use crate::admission::{BufferHint, UpstreamBuffers};
use crate::reverse_proxy::{Permit, Pool, PoolKey};
use aeg_maia::net::RemoteEndpoint;
use aeg_maia::timer::{TimerId, TimerService};
use std::io;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};
use std::time::Instant;

const MAX_PROBES: usize = 4;

#[derive(Default)]
pub(in crate::reverse_proxy) struct Registry(Mutex<Index>);

#[derive(Default)]
struct Index {
    connections: Vec<Weak<Shared>>,
    dialing: Vec<Weak<Flight>>,
    buffers: Weak<UpstreamBuffers>,
    closed: bool,
}

#[derive(Clone)]
pub(super) struct Route {
    pub key: Arc<PoolKey>,
    pub version: WebSocketUpstream,
    pub endpoint: RemoteEndpoint,
}

impl Route {
    fn matches(&self, route: &Self, peers: &[RemoteEndpoint]) -> bool {
        self.version == route.version && self.key == route.key && peers.contains(&self.endpoint)
    }
}

// Single-flight covers DNS-resolved TCP/TLS/QUIC and protocol SETTINGS.
// Each waiter retains its own admission, handshake deadline and request.
// Weak waiters allow cancellation without retaining a downstream task.
pub(super) struct Flight {
    route: Route,
    waiters: Mutex<Vec<Weak<Waker>>>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        for waiter in self.waiters.get_mut().unwrap_or_else(|p| p.into_inner()) {
            if let Some(waker) = waiter.upgrade() {
                waker.wake_by_ref();
            }
        }
    }
}

pub(super) struct Waiter {
    flight: Weak<Flight>,
    _waker: Arc<Waker>,
}

impl Waiter {
    pub fn pending(&self) -> bool {
        self.flight.strong_count() != 0
    }
}

pub(super) enum Checkout {
    Open(Stream),
    Dial(Arc<Flight>),
    Wait(Waiter),
}

impl Registry {
    pub(in crate::reverse_proxy) fn close(&self) {
        let mut index = self.0.lock().unwrap_or_else(|p| p.into_inner());
        index.closed = true;
        index.connections.clear();
        index.dialing.clear();
    }

    pub(super) fn checkout(
        &self,
        route: Route,
        peers: &[RemoteEndpoint],
        fields: RequestFields<'_>,
        waker: &Waker,
    ) -> io::Result<Checkout> {
        let mut index = self.0.lock().unwrap_or_else(|p| p.into_inner());
        index.connections.retain(|owner| owner.strong_count() > 0);
        index.dialing.retain(|flight| flight.strong_count() > 0);
        let mut probes = MAX_PROBES;
        for owner in index.connections.iter().rev().filter_map(Weak::upgrade) {
            if probes == 0 {
                break;
            }
            if owner.route.matches(&route, peers) {
                if let Some(stream) = owner.try_open(fields, waker, &mut probes)? {
                    return Ok(Checkout::Open(stream));
                }
            }
        }
        for flight in index.dialing.iter().filter_map(Weak::upgrade) {
            if flight.route.matches(&route, peers) {
                let waker = Arc::new(waker.clone());
                let mut waiters = flight.waiters.lock().unwrap_or_else(|p| p.into_inner());
                if waiters.len() == waiters.capacity() {
                    waiters.retain(|waiter| waiter.strong_count() > 0);
                }
                waiters.push(Arc::downgrade(&waker));
                return Ok(Checkout::Wait(Waiter {
                    flight: Arc::downgrade(&flight),
                    _waker: waker,
                }));
            }
        }
        let flight = Arc::new(Flight {
            route,
            waiters: Mutex::default(),
        });
        if !index.closed {
            index.dialing.push(Arc::downgrade(&flight));
        }
        Ok(Checkout::Dial(flight))
    }

    fn account(&self, hint: &BufferHint) -> Option<Arc<UpstreamBuffers>> {
        let mut index = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(buffers) = index.buffers.upgrade() {
            return Some(buffers);
        }
        let buffers = hint.upstream_buffers()?;
        index.buffers = Arc::downgrade(&buffers);
        Some(buffers)
    }
}

// Socket callbacks can run synchronously inside the protocol driver.
// Keep this lock separate and never drive I/O from inside a wake.
#[derive(Default)]
pub(super) struct Signal(Mutex<Listeners>);

#[derive(Default)]
struct Listeners {
    active: Vec<(u64, Waker)>,
    driver: Option<Arc<Driver>>,
}

impl Listeners {
    fn wake_all(&self) {
        for (_, waker) in &self.active {
            waker.wake_by_ref();
        }
    }

    fn arm(&self, when: Instant) -> bool {
        self.driver.as_ref().is_some_and(|driver| driver.arm(when))
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let listeners = self.0.lock().unwrap_or_else(|p| p.into_inner());
        // A single tunnel drives its own connection. Shared sockets use
        // one worker callback, independent of downstream backpressure.
        if !listeners.arm(Instant::now()) {
            listeners.wake_all();
        }
    }
}

// Coalesce readiness and transport deadlines onto a single worker timer.
// Idle connections still owe control frames, ACKs and QUIC retransmissions.
// A weak callback can never pin a checked-out or evicted connection.
struct Driver {
    owner: Weak<Shared>,
    timers: TimerService,
    next: Mutex<Option<(Instant, TimerId)>>,
}

impl Driver {
    fn arm(self: &Arc<Self>, when: Instant) -> bool {
        let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
        if next.is_some_and(|(at, _)| at <= when) {
            return true;
        }
        let weak = Arc::downgrade(self);
        let Ok(id) = self.timers.schedule_at(when, move |timer| {
            if let Some(driver) = weak.upgrade() {
                driver.run(timer);
            }
        }) else {
            return false;
        };
        if let Some((_, old)) = next.replace((when, id)) {
            self.timers.cancel(old);
        }
        true
    }

    fn run(self: &Arc<Self>, timer: TimerId) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let mut state = owner.lock();
        let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
        if next.map(|(_, id)| id) != Some(timer) {
            return;
        }
        *next = None;
        drop(next);
        if !owner
            .listeners()
            .driver
            .as_ref()
            .is_some_and(|driver| Arc::ptr_eq(driver, self))
        {
            return;
        }
        // GOAWAY prevents reuse but in-flight streams keep their driver.
        let idle = state.users == 0;
        if state.drive().is_err()
            || (idle && !state.io.reusable())
            || state.io.deadline().is_some_and(|d| !self.arm(d))
        {
            let mut listeners = owner.listeners();
            listeners.driver = None;
            listeners.wake_all();
            drop(listeners);
            if idle {
                if let Some(pool) = owner.pool.upgrade() {
                    pool.take_extended(&owner);
                }
            }
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        if let Some((_, id)) = self
            .next
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            self.timers.cancel(id);
        }
    }
}

pub(in crate::reverse_proxy) struct Shared {
    route: Route,
    pool: Weak<Pool>,
    signal: Arc<Signal>,
    state: Mutex<State>,
    _descriptor: Permit,
}

struct State {
    io: Box<dyn Multiplexer>,
    users: usize,
    failed: bool,
    published: bool,
    account: Option<Arc<UpstreamBuffers>>,
    charged: usize,
}

impl State {
    fn charge(&mut self) -> io::Result<()> {
        if let Some(account) = &self.account {
            let bytes = self.io.buffered_bytes();
            if !account.resize(self.charged, bytes) {
                return Err(io::ErrorKind::OutOfMemory.into());
            }
            self.charged = bytes;
        }
        Ok(())
    }

    fn drive(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let result = self.io.drive().and_then(|()| self.charge());
        self.failed = result.is_err();
        result
    }

    fn open(&mut self, fields: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>> {
        let Some(id) = self.io.open(fields, waker)? else {
            return Ok(None);
        };
        if let Err(error) = self.charge() {
            // No I/O intervenes between open and release. The parser stays
            // synchronized, and unsent headers cannot affect other streams.
            self.io.release(id);
            self.charge()?;
            return Err(error);
        }
        self.users += 1;
        Ok(Some(id))
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if let Some(account) = &self.account {
            account.resize(self.charged, 0);
        }
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn listeners(&self) -> std::sync::MutexGuard<'_, Listeners> {
        self.signal.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn driver(self: &Arc<Self>, pool: &Pool) -> Arc<Driver> {
        Arc::new(Driver {
            owner: Arc::downgrade(self),
            timers: pool.timers.clone(),
            next: Mutex::default(),
        })
    }

    fn attach(self: &Arc<Self>, id: u64, waker: &Waker) -> Stream {
        self.listeners().active.push((id, waker.clone()));
        Stream {
            owner: self.clone(),
            id,
        }
    }

    fn try_open(
        self: &Arc<Self>,
        fields: RequestFields<'_>,
        waker: &Waker,
        probes: &mut usize,
    ) -> io::Result<Option<Stream>> {
        let Some(pool) = self.pool.upgrade() else {
            return Ok(None);
        };
        let mut state = self.lock();
        // The worker limits both protocols. The peer can grant fewer
        // streams, which the transport checks again when reserving a slot.
        if state.failed || state.users >= pool.stream_limit || !state.io.reusable() {
            return Ok(None);
        }
        let idle = state.users == 0;
        *probes -= 1;
        // Consume queued FIN, GOAWAY and new peer limits before committing
        // a request. A stale idle connection is simply a pool miss.
        if state.drive().is_err() || !state.io.reusable() {
            if idle {
                pool.take_extended(self);
                self.listeners().driver = None;
            } else if state.failed {
                // GOAWAY already notified the excluded streams.
                self.listeners().wake_all();
            }
            return Ok(None);
        }
        // An idle origin may need a later MAX_STREAMS or SETTINGS before
        // taking new work. Keep its original expiry and control driver until
        // a slot has actually been reserved. open() never writes to the wire.
        let opened = state.open(fields, waker);
        if idle {
            if let Ok(Some(id)) = opened {
                self.listeners().driver = None;
                if !pool.take_extended(self) {
                    state.io.release(id);
                    state.users -= 1;
                    return Ok(None);
                }
            } else if let Some(driver) = &self.listeners().driver {
                driver.arm(Instant::now());
            }
        }
        if state.users == 2 && matches!(opened, Ok(Some(_))) {
            let mut listeners = self.listeners();
            listeners.driver = Some(self.driver(&pool));
            // Cover in-flight readiness previously routed to the sole
            // listener, even if that downstream is now backpressured.
            listeners.arm(Instant::now());
        }
        Ok(opened?.map(|id| self.attach(id, waker)))
    }

    fn park(self: &Arc<Self>, state: &mut State) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        if !state.published || pool.limit == 0 || !state.io.reusable() {
            return;
        }
        let driver = self.driver(&pool);
        self.listeners().driver = Some(driver.clone());
        if driver.arm(Instant::now()) {
            pool.put_extended(self.route.key.clone(), self.clone());
        }
    }
}

pub(in crate::reverse_proxy) struct Stream {
    owner: Arc<Shared>,
    id: u64,
}

impl Stream {
    pub(super) fn first(
        worker: &crate::ExchangeContext,
        route: Route,
        signal: Arc<Signal>,
        io: Box<dyn Multiplexer>,
        permit: Permit,
        fields: RequestFields<'_>,
        waker: &Waker,
    ) -> io::Result<Self> {
        let account = worker
            .upstream_buffers
            .as_ref()
            .and_then(|hint| worker.upstreams.extended.account(hint));
        let mut state = State {
            io,
            users: 0,
            failed: false,
            published: false,
            account,
            charged: 0,
        };
        let id = state
            .open(fields, waker)?
            .ok_or(io::ErrorKind::NotConnected)?;
        let owner = Arc::new(Shared {
            route,
            pool: Arc::downgrade(&worker.upstreams),
            signal,
            state: Mutex::new(state),
            _descriptor: permit,
        });
        Ok(owner.attach(id, waker))
    }

    // Publish after SETTINGS and the first CONNECT bytes. A slow application
    // response must not hold up unrelated handshakes to the same origin.
    pub(super) fn publish(&self, worker: &crate::ExchangeContext) {
        let mut index = worker
            .upstreams
            .extended
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut state = self.owner.lock();
        // If admission had no spare record, keep this one connection private
        // and charge it to its only downstream lease as before.
        if !index.closed
            && !state.failed
            && !state.published
            && state.io.reusable()
            && (state.account.is_some() || worker.upstream_buffers.is_none())
        {
            state.published = true;
            index.connections.push(Arc::downgrade(&self.owner));
        }
    }

    fn with_io<T>(
        &self,
        op: impl FnOnce(&mut dyn Multiplexer, u64) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut state = self.owner.lock();
        if state.failed {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let result = op(state.io.as_mut(), self.id);
        if let Err(error) = state.charge() {
            state.failed = true;
            self.owner.listeners().wake_all();
            return Err(error);
        }
        result
    }

    pub(super) fn drive(&self) -> io::Result<()> {
        let mut state = self.owner.lock();
        let failed = state.failed;
        let result = state.drive();
        if !failed && state.failed {
            self.owner.listeners().wake_all();
        }
        result
    }

    pub(super) fn interest(&self, read: bool, write: bool) {
        self.owner.lock().io.interest(self.id, read, write);
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        let state = self.owner.lock();
        // Move shared deadlines to the driver. When only one user remains
        // it is explicitly woken to resume handling its own deadlines.
        state
            .io
            .deadline()
            .filter(|&at| state.users < 2 || !self.owner.listeners().arm(at))
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        let state = self.owner.lock();
        if state.account.is_some() {
            0
        } else {
            state.io.buffered_bytes()
        }
    }

    pub(super) fn started(&self) -> bool {
        self.owner.lock().io.started(self.id)
    }

    pub(super) fn poll_head(&self) -> io::Result<Option<Vec<Field>>> {
        self.with_io(|io, id| io.poll_head(id))
    }

    pub(super) fn shutdown(&self) -> io::Result<()> {
        self.with_io(|io, id| io.shutdown(id))
    }

    pub(super) fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.with_io(|io, id| io.read(id, buf))
    }

    pub(super) fn write(&self, buf: &[u8]) -> io::Result<usize> {
        self.with_io(|io, id| io.write(id, buf))
    }

    pub(super) fn flush(&self) -> io::Result<()> {
        self.with_io(|io, id| io.flush(id))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        state.users -= 1;
        {
            let mut listeners = self.owner.listeners();
            listeners.active.retain(|(id, _)| *id != self.id);
            if state.users == 1 {
                listeners.driver = None;
                listeners.wake_all();
            }
        }
        state.io.release(self.id);
        if state.failed {
            return;
        }
        if state.drive().is_err() {
            self.owner.listeners().wake_all();
        } else if state.users == 0 {
            self.owner.park(&mut state);
        } else if state.users > 1 {
            // A reset can advance the next QUIC retransmission deadline.
            if let Some(at) = state.io.deadline() {
                self.owner.listeners().arm(at);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::Admission;
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(super) fn route(port: u16) -> Route {
        Route {
            key: Arc::new(PoolKey {
                site: None,
                authority: "example.test".into(),
                tls: None,
            }),
            version: WebSocketUpstream::V2,
            endpoint: RemoteEndpoint::new(([127, 0, 0, 1], port).into()).unwrap(),
        }
    }

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn only_matching_dials_wait_and_cancellation_notifies_live_waiters_once() {
        let registry = Registry::default();
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let checkout = |route: Route| {
            let peers = [route.endpoint];
            registry.checkout(route, &peers, &[], &waker).unwrap()
        };
        let primary = route(80);
        let Checkout::Dial(leader) = checkout(primary.clone()) else {
            panic!()
        };
        let Checkout::Wait(waiter) = checkout(primary.clone()) else {
            panic!()
        };
        assert!(waiter.pending());
        for _ in 0..100 {
            assert!(matches!(checkout(primary.clone()), Checkout::Wait(_)));
        }
        assert!(matches!(checkout(route(81)), Checkout::Dial(_)));
        let mut other = primary.clone();
        other.version = WebSocketUpstream::V3;
        assert!(matches!(checkout(other), Checkout::Dial(_)));
        let mut other = primary.clone();
        other.key = Arc::new(PoolKey {
            site: None,
            authority: "other.test".into(),
            tls: None,
        });
        assert!(matches!(checkout(other), Checkout::Dial(_)));
        // An identical origin in another site cannot join this dial.
        let mut local = route(80);
        Arc::get_mut(&mut local.key).unwrap().site = Some("api.test".into());
        assert!(matches!(checkout(local), Checkout::Dial(_)));
        drop(leader);
        assert!(!waiter.pending());
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(matches!(checkout(primary), Checkout::Dial(_)));
    }

    #[test]
    fn shared_worker_charge_survives_partial_release_and_is_refunded_on_last_drop() {
        let registry = Registry::default();
        let admission = Admission::new(1024);
        let hint = admission.buffer_hint();
        let first = registry.account(&hint).unwrap();
        let second = registry.account(&hint).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.resize(0, 640));
        assert!(!second.resize(0, 400));
        assert_eq!(hint.free_bytes(), 384);
        assert!(second.resize(0, 300));
        assert!(first.resize(640, 0));
        drop(first);
        assert_eq!(hint.free_bytes(), 724);
        drop(second);
        assert_eq!(hint.free_bytes(), 1024);
    }
}

#[cfg(test)]
mod driver_tests {
    use super::*;
    use crate::{ExchangeContext, HttpConfig};
    use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn read_frame(peer: &mut TcpStream) -> u8 {
        let mut header = [0; 9];
        peer.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        peer.read_exact(&mut vec![0; len as usize]).unwrap();
        header[3]
    }

    #[test]
    fn shared_readiness_drives_once_and_wakes_only_the_ready_tunnel() {
        let timers = TimerService::new();
        let connector = Connector::new();
        let worker =
            ExchangeContext::new(connector.clone(), timers.clone(), &HttpConfig::default());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let route = super::tests::route(listener.local_addr().unwrap().port());
        let mut attempt = connector
            .connect(ConnectRequest::new(
                route.endpoint,
                ConnectOptions::default().with_tcp_nodelay(true),
            ))
            .unwrap();
        let mut peer = listener.accept().unwrap().0;
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        peer.set_nodelay(true).unwrap();
        let end = Instant::now() + Duration::from_secs(3);
        let socket = loop {
            if let Some(socket) = attempt.poll().unwrap() {
                break socket;
            }
            assert!(Instant::now() < end);
        };
        let signal = Arc::new(Signal::default());
        let client = crate::v2::client::Client::new(socket, &signal.clone().into()).unwrap();
        let fields: &[(&[u8], &[u8])] =
            &[(b":method", b"CONNECT"), (b":authority", b"example.test")];
        let counters: Vec<_> = (0..128).map(|_| Arc::new(Count::default())).collect();
        let first = Stream::first(
            &worker,
            route.clone(),
            signal.clone(),
            Box::new(client),
            worker.upstreams.reserve_socket().unwrap(),
            fields,
            &counters[0].clone().into(),
        )
        .unwrap();
        assert!(first.poll_head().unwrap().is_none());
        let mut preface = [0; 24];
        peer.read_exact(&mut preface).unwrap();
        assert_eq!(read_frame(&mut peer), 4);
        peer.write_all(&[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 1])
            .unwrap();
        while !first.started() {
            assert!(first.poll_head().unwrap().is_none());
            assert!(Instant::now() < end);
        }
        assert_eq!(read_frame(&mut peer), 4);
        assert_eq!(read_frame(&mut peer), 1);
        first.publish(&worker);
        let mut streams = vec![first];
        for count in &counters[1..] {
            let Checkout::Open(stream) = worker
                .upstreams
                .extended
                .checkout(
                    route.clone(),
                    &[route.endpoint],
                    fields,
                    &count.clone().into(),
                )
                .unwrap()
            else {
                panic!("pool miss")
            };
            stream.drive().unwrap();
            assert_eq!(read_frame(&mut peer), 1);
            assert_eq!(read_frame(&mut peer), 8);
            streams.push(stream);
        }
        let mut heads = Vec::new();
        for s in &streams {
            heads.extend([0, 0, 1, 1, 4, 0, 0, 0, s.id as u8, 0x88]);
        }
        peer.write_all(&heads).unwrap();
        for stream in &streams {
            while stream.poll_head().unwrap().is_none() {
                assert!(Instant::now() < end);
            }
            stream.interest(true, false);
        }
        timers.dispatch(10);
        for count in &counters {
            count.0.store(0, Ordering::Relaxed);
        }
        peer.write_all(&[0, 0, 1, 0, 0, 0, 0, 0, 123, b'A'])
            .unwrap();
        signal.wake_by_ref();
        signal.wake_by_ref();
        assert!(counters.iter().all(|c| c.0.load(Ordering::Relaxed) == 0));
        while counters[61].0.load(Ordering::Relaxed) == 0 {
            timers.dispatch(1);
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < end);
        }
        for (i, count) in counters.iter().enumerate() {
            assert_eq!(count.0.load(Ordering::Relaxed), usize::from(i == 61));
        }
        let mut out = [0];
        assert_eq!(streams[61].read(&mut out).unwrap(), 1);
        assert_eq!(out, [b'A']);
        streams.truncate(2);
        timers.dispatch(10);
        // A shared close deadline belongs to the driver, then returns to
        // the sole survivor when the other streams are cancelled.
        assert_eq!(
            streams[0].shutdown().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(streams[0].deadline().is_none());
        assert_eq!(timers.len(), 1);
        signal.wake_by_ref();
        streams.truncate(1);
        assert!(streams[0].deadline().is_some());
        let prior = counters[0].0.load(Ordering::Relaxed);
        signal.wake_by_ref();
        assert_eq!(counters[0].0.load(Ordering::Relaxed), prior + 1);
        assert_eq!(timers.dispatch(10), 0);
    }
}
