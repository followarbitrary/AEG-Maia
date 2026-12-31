//! One bounded Winsock wait per worker turn. A connected loopback datagram
//! coalesces cross-thread wakeups without exposing a control or network API.

use super::{ConnectionReactor, DISPATCH_BUDGET};
use crate::net::Connector;
use std::collections::VecDeque;
use std::io;
#[cfg(test)]
use std::net::TcpStream;
use std::net::{TcpListener, UdpSocket};
use std::os::windows::io::AsRawSocket;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use windows_sys::Win32::Networking::WinSock::{
    POLLRDNORM, POLLWRNORM, WSAGetLastError, WSAPOLLFD, WSAPoll,
};

// Amortize a full scan over at most four turns. A hint is only a token:
// each short poll still verifies the current socket and readiness in Winsock.
const MAX_HINTS: usize = 3 * DISPATCH_BUDGET;

struct Signal {
    socket: UdpSocket,
    pending: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.pending.swap(true, Ordering::AcqRel) && self.socket.send(&[1]).is_err() {
            self.pending.store(false, Ordering::Release);
        }
    }
}

#[derive(Default)]
pub(super) struct Backend {
    signal: Option<Arc<Signal>>,
    ready: Option<Vec<u64>>,
    spare: PollSet,
}

impl Backend {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self::default())
    }
    pub(super) fn interest(
        &self,
        _: &impl AsRawSocket,
        _: u64,
        _: (bool, bool),
        _: (bool, bool),
    ) -> io::Result<()> {
        // Each wait uses a fresh snapshot of the registered interests.
        Ok(())
    }
    pub(super) fn worker_waker(&mut self) -> io::Result<Waker> {
        if let Some(signal) = &self.signal {
            return Ok(signal.clone().into());
        }
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.connect(socket.local_addr()?)?;
        socket.set_nonblocking(true)?;
        let signal = Arc::new(Signal {
            socket,
            pending: AtomicBool::new(false),
        });
        self.signal = Some(signal.clone());
        Ok(signal.into())
    }
}

fn watch(socket: &impl AsRawSocket, read: bool, write: bool) -> WSAPOLLFD {
    WSAPOLLFD {
        fd: socket.as_raw_socket() as _,
        events: (if read { POLLRDNORM } else { 0 }) | (if write { POLLWRNORM } else { 0 }),
        revents: 0,
    }
}

enum Pin {
    Stream(Arc<socket2::Socket>),
    #[cfg(feature = "quic-client")]
    Udp(Arc<UdpSocket>),
}

impl super::Source {
    fn pin(&self) -> Option<Pin> {
        match self {
            Self::Stream { socket, .. } => socket.upgrade().map(Pin::Stream),
            #[cfg(feature = "quic-client")]
            Self::Udp(state) => Some(Pin::Udp(state.upgrade()?.socket.clone())),
        }
    }
}

impl AsRawSocket for Pin {
    fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
        match self {
            Self::Stream(socket) => socket.as_raw_socket(),
            #[cfg(feature = "quic-client")]
            Self::Udp(socket) => socket.as_raw_socket(),
        }
    }
}

// Reuse scratch storage across worker turns. Each active wait pins only the
// sockets it actually watches. No connection or reactor lock spans the wait.
#[derive(Default)]
struct PollSet {
    fds: Vec<WSAPOLLFD>,
    // Followers watch the shared socket for the first packet after idle.
    udp: Vec<(Arc<UdpSocket>, bool)>,
    connections: Vec<(u64, Pin, (bool, bool))>,
    signal: Option<Arc<Signal>>,
    reclaim: crate::memory::ConnectionTableReclaim,
    hints: VecDeque<u64>,
    short_poll: bool,
    // Moved out on a successful wait and returned after dispatch.
    ready: Vec<u64>,
}

impl PollSet {
    fn wait<'a>(
        &mut self,
        listeners: impl Iterator<Item = (u64, &'a TcpListener)>,
        udp: impl Iterator<Item = (Arc<UdpSocket>, bool)>,
        managed: impl Iterator<Item = &'a UdpSocket>,
        timeout_ms: i32,
        accepts: &mut Vec<u64>,
    ) -> io::Result<(Vec<u64>, bool)> {
        accepts.clear();
        // Never sleep on a subset. Listeners, UDP and wakeups are included
        // even if all the hinted connections have since been cancelled.
        let timeout_ms = if self.short_poll { 0 } else { timeout_ms };
        let fds = &mut self.fds;
        fds.reserve(listeners.size_hint().0 + self.connections.len() + 1);
        // Listener tokens may be sparse during admission backoff. Keep the
        // original tokens aligned with the listener prefix of the poll set.
        for (token, socket) in listeners {
            fds.push(watch(socket, true, false));
            accepts.push(token);
        }
        let first_udp = fds.len();
        self.udp.extend(udp);
        fds.extend(
            self.udp
                .iter()
                .map(|(socket, _)| watch(&**socket, true, false)),
        );
        // These are borrowed only while the worker waits. Never put a
        // managed listener or wake hint in the follower/token namespace.
        fds.extend(managed.map(|socket| watch(socket, true, false)));
        let signal = self.signal.as_ref();
        let wake_index = fds.len();
        if let Some(signal) = signal {
            fds.push(watch(&signal.socket, true, false));
        }
        let first = fds.len();
        for (_, socket, (read, write)) in &self.connections {
            fds.push(watch(socket, *read, *write));
        }
        if fds.is_empty() {
            // WSAPoll with no valid sockets is an error.
            if timeout_ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(timeout_ms as u64));
            }
            return Ok((Vec::new(), false));
        }
        let count = fds
            .len()
            .try_into()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        // SAFETY: initialized descriptors with live owners throughout WSAPoll.
        let result = unsafe { WSAPoll(fds.as_mut_ptr(), count, timeout_ms.max(0)) };
        if result <= 0 {
            accepts.clear();
            if result == 0 {
                return Ok((Vec::new(), false));
            }
            // SAFETY: read the calling thread's Winsock error before any other call.
            let error = io::Error::from_raw_os_error(unsafe { WSAGetLastError() });
            if crate::net::socket_interrupted(&error) {
                return Ok((Vec::new(), false));
            }
            return Err(error);
        }
        let mut ready = fds[first..]
            .iter()
            .zip(&self.connections)
            .filter_map(|(fd, (token, ..))| (fd.revents != 0).then_some(*token));
        self.ready.extend(ready.by_ref().take(DISPATCH_BUDGET));
        if !self.short_poll && result as usize >= 2 * DISPATCH_BUDGET {
            // Avoid a nearly empty turn when just over budget. The rotating
            // cursor starts the next full scan before any leftover tail.
            self.hints.extend(ready.take(MAX_HINTS));
            self.hints
                .truncate(self.hints.len() / DISPATCH_BUDGET * DISPATCH_BUDGET);
        }
        if let Some(signal) = signal {
            if fds[wake_index].revents != 0 {
                let _ = signal.socket.recv(&mut [0]);
                signal.pending.store(false, Ordering::Release);
            }
        }
        let mut listener_fds = fds.iter();
        accepts.retain(|_| listener_fds.next().is_some_and(|fd| fd.revents != 0));
        let follower_ready = self
            .udp
            .iter()
            .zip(&fds[first_udp..wake_index])
            .any(|((_, follower), fd)| *follower && fd.revents != 0);
        Ok((std::mem::take(&mut self.ready), follower_ready))
    }

    fn clear(&mut self) {
        // Sample before clearing. A single turn with disarmed interests
        // must not shrink the working set between two busy polls.
        let target = if self.short_poll {
            None
        } else {
            self.reclaim.target(self.fds.len(), self.fds.capacity())
        };
        self.connections.clear();
        self.udp.clear();
        self.signal = None;
        self.fds.clear();
        if let Some(slots) = target {
            self.fds.shrink_to(slots);
            self.connections.shrink_to(slots);
        }
    }
}

impl ConnectionReactor {
    fn snapshot(&mut self, worker: bool) -> PollSet {
        let mut poll = self
            .backend
            .as_mut()
            .map_or_else(PollSet::default, |backend| {
                let mut poll = std::mem::take(&mut backend.spare);
                poll.signal = backend.signal.clone();
                poll
            });
        if !worker {
            // A standalone caller expects a fresh probe of the whole set.
            poll.hints.clear();
        }
        poll.short_poll = !poll.hints.is_empty();
        if poll.short_poll {
            poll.connections
                .extend(poll.hints.drain(..DISPATCH_BUDGET).filter_map(|token| {
                    let entry = self.entries.get(&token)?;
                    if entry.interest == (false, false) {
                        return None;
                    }
                    Some((token, entry.source.pin()?, entry.interest))
                }));
            return poll;
        }
        // Rotate first consideration of ready connections for fairness.
        poll.connections.extend(
            self.entries
                .range((
                    std::ops::Bound::Excluded(self.cursor),
                    std::ops::Bound::Unbounded,
                ))
                .chain(self.entries.range(..=self.cursor))
                .filter(|(_, entry)| entry.interest != (false, false))
                .filter_map(|(&token, entry)| Some((token, entry.source.pin()?, entry.interest))),
        );
        poll
    }

    fn finish_poll(&mut self, poll: PollSet, ready: &[u64]) -> io::Result<&mut Backend> {
        if let Some(&last) = ready.last() {
            self.cursor = last;
        }
        let backend = self.backend()?;
        backend.spare = poll;
        Ok(backend)
    }

    pub(super) fn windows_ready(&mut self) -> io::Result<Vec<u64>> {
        if let Some(ready) = self.backend.as_mut().and_then(|b| b.ready.take()) {
            return Ok(ready);
        }
        // Standalone connectors without a worker loop perform a zero-time probe.
        let mut poll = self.snapshot(false);
        let (ready, _) = poll.wait(
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
            0,
            &mut Vec::new(),
        )?;
        poll.clear();
        self.finish_poll(poll, &ready)?;
        Ok(ready)
    }

    pub(super) fn recycle_windows_ready(&mut self, mut ready: Vec<u64>) {
        if let Some(backend) = &mut self.backend {
            if ready.capacity() > backend.spare.ready.capacity() {
                ready.clear();
                backend.spare.ready = ready;
            }
        }
    }
}

impl Connector {
    // Reserve the ordinary in-process signal outside the configured source
    // pools before a module can cause an implicit ephemeral allocation.
    pub(crate) fn reserve_managed_signal(
        &self,
        bind: impl FnOnce() -> io::Result<UdpSocket>,
    ) -> io::Result<()> {
        let mut reactor = self.reactor.lock().unwrap_or_else(|p| p.into_inner());
        let backend = reactor.backend()?;
        if backend.signal.is_none() {
            let socket = bind()?;
            socket.connect(socket.local_addr()?)?;
            backend.signal = Some(Arc::new(Signal {
                socket,
                pending: AtomicBool::new(false),
            }));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn wait_windows_into<'a>(
        &self,
        listeners: impl Iterator<Item = (u64, &'a TcpListener)>,
        timeout_ms: i32,
        accepts: &mut Vec<u64>,
    ) -> io::Result<bool> {
        self.wait_windows_managed(listeners, std::iter::empty(), timeout_ms, accepts)
    }

    /// Called after interest maintenance. Return TCP listener tokens in the
    /// worker's vector. Dispatch consumes the connection tokens after
    /// control handling. Return whether a shared UDP queue woke a follower.
    pub(crate) fn wait_windows_managed<'a>(
        &self,
        listeners: impl Iterator<Item = (u64, &'a TcpListener)>,
        managed: impl Iterator<Item = &'a UdpSocket>,
        timeout_ms: i32,
        accepts: &mut Vec<u64>,
    ) -> io::Result<bool> {
        let mut poll = self
            .reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshot(true);
        let (ready, follower_ready) = poll.wait(
            listeners,
            self.windows_udp_receivers(),
            managed,
            timeout_ms,
            accepts,
        )?;
        // A concurrent cancellation may have closed the last application
        // owner. Drop pins before locking. Dispatch rechecks each token.
        poll.clear();
        let mut reactor = self.reactor.lock().unwrap_or_else(|p| p.into_inner());
        let backend = reactor.finish_poll(poll, &ready)?;
        backend.ready = Some(ready);
        Ok(follower_ready)
    }

    #[cfg(test)]
    pub(crate) fn wait_windows(
        &self,
        listeners: &[&TcpListener],
        timeout_ms: i32,
    ) -> io::Result<Vec<u64>> {
        let mut accepts = Vec::new();
        self.wait_windows_into(
            listeners.iter().enumerate().map(|(i, &s)| (i as u64, s)),
            timeout_ms,
            &mut accepts,
        )?;
        Ok(accepts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // An empty send queue stays writable without any timing assumptions
    // about when the peer's first payload arrives.
    fn writable_connections(
        connector: &Connector,
        count: usize,
    ) -> Vec<(crate::net::Connection, TcpStream)> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let pairs = (0..count)
            .map(|_| {
                let peer = TcpStream::connect(addr).unwrap();
                let socket = listener.accept().unwrap().0;
                socket.set_nonblocking(true).unwrap();
                let mut connection = crate::net::Connection::new(socket);
                connector.register_connection(&connection).unwrap();
                connection.watch_io(Waker::noop().clone());
                connection.set_interest(false, true);
                (connection, peer)
            })
            .collect();
        connector.service_connections().unwrap();
        pairs
    }

    #[test]
    fn saturated_polls_rotate_past_four_batches_and_still_accept_on_short_turns() {
        let connector = Connector::new();
        let count = 4 * DISPATCH_BUDGET + 7;
        let _pairs = writable_connections(&connector, count);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        // Do not race completion of the incoming handshake against a poll
        // that also has hundreds of immediately writable connections.
        assert_eq!(
            Connector::new().wait_windows(&[&listener], 1000).unwrap(),
            [0]
        );
        let mut accepts = Vec::new();
        for turn in 0..9 {
            connector
                .wait_windows_into([(97, &listener)].into_iter(), 1000, &mut accepts)
                .unwrap();
            if turn <= 1 {
                assert_eq!(accepts, [97]);
                if turn == 1 {
                    listener.accept().unwrap();
                }
            } else {
                assert!(accepts.is_empty());
            }
            {
                let reactor = connector.reactor.lock().unwrap();
                let backend = reactor.backend.as_ref().unwrap();
                assert_eq!(backend.spare.short_poll, turn % 4 != 0);
                assert_eq!(backend.spare.hints.len(), (3 - turn % 4) * DISPATCH_BUDGET);
                let ready = backend.ready.as_ref().unwrap();
                assert_eq!(ready.len(), DISPATCH_BUDGET);
                // Tokens start at one. The seven past the hint cap must
                // precede every previously served token on the next scan.
                for (index, &token) in ready.iter().enumerate() {
                    assert_eq!(token as usize, (turn * DISPATCH_BUDGET + index) % count + 1);
                }
            }
            assert_eq!(
                connector.dispatch_network_events().unwrap(),
                DISPATCH_BUDGET
            );
        }
    }

    #[test]
    fn short_poll_rechecks_cancelled_disarmed_and_changed_interests() {
        use std::io::Write;

        let connector = Connector::new();
        let mut pairs = writable_connections(&connector, 2 * DISPATCH_BUDGET);
        connector.wait_windows(&[], 1000).unwrap();
        assert_eq!(
            connector.dispatch_network_events().unwrap(),
            DISPATCH_BUDGET
        );

        let (cancelled, _peer) = pairs.pop().unwrap();
        let socket = Arc::downgrade(&cancelled.lock().socket().unwrap().inner);
        drop(cancelled);
        assert_eq!(socket.strong_count(), 0);
        pairs[DISPATCH_BUDGET].0.set_interest(false, false);
        let changed = DISPATCH_BUDGET + 1;
        pairs[changed].0.set_interest_once(true, false);
        connector.service_connections().unwrap();
        connector.wait_windows(&[], 1000).unwrap();
        {
            let reactor = connector.reactor.lock().unwrap();
            let backend = reactor.backend.as_ref().unwrap();
            assert!(backend.spare.short_poll && backend.spare.hints.is_empty());
            let ready = backend.ready.as_ref().unwrap();
            assert_eq!(ready.len(), DISPATCH_BUDGET - 3);
            assert_eq!(ready[0] as usize, changed + 2);
        }
        assert_eq!(
            connector.dispatch_network_events().unwrap(),
            DISPATCH_BUDGET - 3
        );

        // A stale write hint must not consume the new one-shot read watch.
        for (index, (connection, _)) in pairs.iter_mut().enumerate() {
            if index != changed {
                connection.set_interest(false, false);
            }
        }
        connector.service_connections().unwrap();
        pairs[changed].1.write_all(b"ready").unwrap();
        connector.wait_windows(&[], 1000).unwrap();
        assert_eq!(connector.dispatch_network_events().unwrap(), 1);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    }

    #[test]
    fn sparse_listener_tokens_reuse_worker_storage_and_clear_on_timeout() {
        let connector = Connector::new();
        let idle = TcpListener::bind("127.0.0.1:0").unwrap();
        let active = TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = TcpStream::connect(active.local_addr().unwrap()).unwrap();
        let listeners = [(3, &idle), (99, &active)];
        let mut tokens = Vec::with_capacity(5);
        let allocation = tokens.as_ptr();
        for _ in 0..3 {
            tokens.extend([0, u64::MAX, u64::MAX - 1]);
            connector
                .wait_windows_into(listeners.into_iter(), 1000, &mut tokens)
                .unwrap();
            assert_eq!(tokens.as_ptr(), allocation);
            assert_eq!(tokens, [99]);
            assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        }
        let _socket = active.accept().unwrap();
        connector
            .wait_windows_into(listeners.into_iter(), 0, &mut tokens)
            .unwrap();
        assert!(tokens.is_empty());
        assert_eq!(tokens.as_ptr(), allocation);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    }

    #[test]
    fn repeated_readiness_recycles_poller_and_notification_storage() {
        use crate::net::{Connection, Notifications};
        use std::io::Write;

        let connector = Connector::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = listener.accept().unwrap().0;
        socket.set_nonblocking(true).unwrap();
        let mut connection = Connection::new(socket);
        connector.register_connection(&connection).unwrap();
        connection.watch_io(Waker::noop().clone());
        let mut notifications = Notifications::default();
        connector.service_into(&mut notifications).unwrap();
        peer.write_all(b"keep readable").unwrap();
        let mut first = None;
        for _ in 0..3 {
            connector.wait_windows(&[], 1000).unwrap();
            let ready = {
                let reactor = connector.reactor.lock().unwrap();
                let pending = reactor.backend.as_ref().unwrap().ready.as_ref().unwrap();
                assert_eq!(pending.len(), 1);
                pending.as_ptr()
            };
            assert_eq!(connector.dispatch_into(&mut notifications).unwrap(), 1);
            assert!(notifications.ready.is_empty() && notifications.ready.capacity() > 0);
            let reactor = connector.reactor.lock().unwrap();
            let spare = &reactor.backend.as_ref().unwrap().spare;
            assert!(spare.connections.is_empty() && spare.fds.is_empty() && spare.ready.is_empty());
            assert_eq!(spare.ready.as_ptr(), ready);
            let current = (
                spare.connections.as_ptr(),
                spare.fds.as_ptr(),
                spare.ready.as_ptr(),
                notifications.ready.as_ptr(),
            );
            assert_eq!(*first.get_or_insert(current), current);
        }
        connection.set_interest(false, false);
        connector.service_into(&mut notifications).unwrap();
        connector.wait_windows(&[], 0).unwrap();
        assert_eq!(connector.dispatch_into(&mut notifications).unwrap(), 0);
    }

    #[test]
    fn cross_thread_wakeups_coalesce_and_rearm_without_connection_events() {
        let connector = Connector::new();
        let wake = connector.worker_waker().unwrap();
        assert!(wake.will_wake(&connector.worker_waker().unwrap()));
        let signal = connector
            .reactor
            .lock()
            .unwrap()
            .backend
            .as_ref()
            .unwrap()
            .signal
            .clone()
            .unwrap();
        for _ in 0..2 {
            let worker = wake.clone();
            std::thread::spawn(move || {
                worker.wake_by_ref();
                worker.wake();
            })
            .join()
            .unwrap();
            assert!(signal.pending.load(Ordering::Acquire));
            assert!(connector.wait_windows(&[], 1000).unwrap().is_empty());
            assert!(!signal.pending.load(Ordering::Acquire));
            assert_eq!(
                signal.socket.recv(&mut [0]).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        }
    }
}
