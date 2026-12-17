//! One bounded Winsock wait per worker turn. A connected loopback datagram
//! coalesces cross-thread wakeups without exposing a control or network API.

use super::{ConnectionReactor, DISPATCH_BUDGET};
use crate::net::Connector;
use std::io;
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::os::windows::io::AsRawSocket;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use windows_sys::Win32::Networking::WinSock::{
    POLLRDNORM, POLLWRNORM, WSAGetLastError, WSAPOLLFD, WSAPoll,
};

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
        _: &TcpStream,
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

// Reuse scratch storage across worker turns. Each active wait pins only the
// sockets it actually watches. No connection or reactor lock spans the wait.
#[derive(Default)]
struct PollSet {
    fds: Vec<WSAPOLLFD>,
    connections: Vec<(u64, Arc<TcpStream>, (bool, bool))>,
    signal: Option<Arc<Signal>>,
}

impl PollSet {
    fn wait<'a>(
        &mut self,
        listeners: &[&TcpListener],
        udp: impl Iterator<Item = &'a UdpSocket>,
        timeout_ms: i32,
    ) -> io::Result<(Vec<usize>, Vec<u64>)> {
        let fds = &mut self.fds;
        fds.reserve(listeners.len() + self.connections.len() + 1);
        fds.extend(listeners.iter().map(|socket| watch(*socket, true, false)));
        fds.extend(udp.map(|socket| watch(socket, true, false)));
        let signal = self.signal.as_ref();
        let wake_index = fds.len();
        if let Some(signal) = signal {
            fds.push(watch(&signal.socket, true, false));
        }
        let first = fds.len();
        for (_, socket, (read, write)) in &self.connections {
            fds.push(watch(socket.as_ref(), *read, *write));
        }
        if fds.is_empty() {
            // WSAPoll with no valid sockets is an error.
            if timeout_ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(timeout_ms as u64));
            }
            return Ok((Vec::new(), Vec::new()));
        }
        let count = fds
            .len()
            .try_into()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        // SAFETY: initialized descriptors with live owners throughout WSAPoll.
        if unsafe { WSAPoll(fds.as_mut_ptr(), count, timeout_ms.max(0)) } < 0 {
            // SAFETY: read the calling thread's Winsock error before any other call.
            let error = io::Error::from_raw_os_error(unsafe { WSAGetLastError() });
            if crate::net::socket_interrupted(&error) {
                return Ok((Vec::new(), Vec::new()));
            }
            return Err(error);
        }
        let ready: Vec<_> = fds[first..]
            .iter()
            .zip(&self.connections)
            .filter_map(|(fd, (token, ..))| (fd.revents != 0).then_some(*token))
            .take(DISPATCH_BUDGET)
            .collect();
        if let Some(signal) = signal {
            if fds[wake_index].revents != 0 {
                let _ = signal.socket.recv(&mut [0]);
                signal.pending.store(false, Ordering::Release);
            }
        }
        let accepts = fds[..listeners.len()]
            .iter()
            .enumerate()
            .filter_map(|(index, fd)| (fd.revents != 0).then_some(index))
            .collect();
        Ok((accepts, ready))
    }

    fn clear(&mut self) {
        self.connections.clear();
        self.signal = None;
        self.fds.clear();
    }
}

impl ConnectionReactor {
    fn snapshot(&mut self) -> PollSet {
        let mut poll = self
            .backend
            .as_mut()
            .map_or_else(PollSet::default, |backend| {
                let mut poll = std::mem::take(&mut backend.spare);
                poll.signal = backend.signal.clone();
                poll
            });
        // Rotate first consideration of ready connections for fairness.
        poll.connections.extend(
            self.entries
                .range((
                    std::ops::Bound::Excluded(self.cursor),
                    std::ops::Bound::Unbounded,
                ))
                .chain(self.entries.range(..=self.cursor))
                .filter(|(_, entry)| entry.interest != (false, false))
                .filter_map(|(&token, entry)| {
                    Some((token, entry.socket.upgrade()?, entry.interest))
                }),
        );
        poll
    }

    fn finish_poll(&mut self, poll: PollSet, ready: &[u64]) {
        if let Some(&last) = ready.last() {
            self.cursor = last;
        }
        if let Some(backend) = &mut self.backend {
            backend.spare = poll;
        }
    }

    pub(super) fn windows_ready(&mut self) -> io::Result<Vec<u64>> {
        if let Some(ready) = self.backend.as_mut().and_then(|b| b.ready.take()) {
            return Ok(ready);
        }
        // Standalone connectors without a worker loop perform a zero-time probe.
        let mut poll = self.snapshot();
        let (_, ready) = poll.wait(&[], std::iter::empty(), 0)?;
        poll.clear();
        self.finish_poll(poll, &ready);
        Ok(ready)
    }
}

impl Connector {
    /// Called after interest maintenance. TCP listener indices are returned
    /// directly. dispatch_network_events consumes the connection tokens after
    /// control handling. UDP readiness and background wakeups unblock tick.
    pub(crate) fn wait_windows(
        &self,
        listeners: &[&TcpListener],
        timeout_ms: i32,
    ) -> io::Result<Vec<usize>> {
        let mut poll = self
            .reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshot();
        let (accepts, ready) = poll.wait(listeners, self.windows_udp_receivers(), timeout_ms)?;
        // A concurrent cancellation may have closed the last application
        // owner. Drop pins before locking. Dispatch rechecks each token.
        poll.clear();
        let mut reactor = self.reactor.lock().unwrap_or_else(|p| p.into_inner());
        reactor.finish_poll(poll, &ready);
        reactor.backend()?.ready = Some(ready);
        Ok(accepts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
