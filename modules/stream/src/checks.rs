//! Nonblocking worker maintenance. Shared claims serialize probes across
//! workers, while a local heap keeps idle tick cost independent of pool size.
use crate::{balance::Pool, config::UdpHealth, shared::Probe};
use aeg_maia::net::{
    ConnectOptions, ConnectRequest, Connecting, Connector, RemoteEndpoint, udp::ConnectedDatagram,
};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io,
    sync::Arc,
    time::{Duration, Instant},
};

const BATCH: usize = 32;

struct Check {
    pool: Arc<Pool>,
    index: usize,
    udp: Option<Arc<UdpHealth>>,
}

enum Exchange {
    Tcp(Connecting),
    Udp(ConnectedDatagram),
}

#[derive(Debug, Eq, PartialEq)]
enum Step {
    Pending,
    Finished(bool),
    Cancel,
}

impl Step {
    fn lookup_error(error: io::Error) -> Self {
        use io::ErrorKind::*;
        // A full worker queue has not even attempted the lookup. Relinquish
        // ownership so a different worker can check the same name.
        match error.kind() {
            WouldBlock | Interrupted | OutOfMemory => Self::Cancel,
            _ => Self::Finished(false),
        }
    }

    fn socket_error(error: io::Error, remaining: usize) -> Self {
        use io::ErrorKind::*;
        if remaining > 0 && crate::tcp::unsupported_family(&error) {
            return Self::Pending;
        }
        // Do not eject a shared endpoint for worker-local resource failures
        // such as descriptor, ephemeral port or socket buffer exhaustion.
        match error.kind() {
            ConnectionRefused | ConnectionReset | ConnectionAborted | TimedOut
            | HostUnreachable | NetworkUnreachable | NotConnected | BrokenPipe => {
                if remaining > 0 {
                    Self::Pending
                } else {
                    Self::Finished(false)
                }
            }
            _ => Self::Cancel,
        }
    }
}

struct Active {
    check: usize,
    claim: Probe,
    deadline: Instant,
    peers: Option<std::vec::IntoIter<RemoteEndpoint>>,
    exchange: Option<Exchange>,
}

#[derive(Default)]
pub(crate) struct Checks {
    checks: Vec<Check>,
    due: BinaryHeap<Reverse<(Instant, usize)>>,
    active: Vec<Active>,
    next_poll: Option<Instant>,
}

impl Checks {
    pub fn add(&mut self, pool: &Arc<Pool>, udp: Option<UdpHealth>) {
        if pool.health.interval_ms == 0 {
            return;
        }
        let udp = udp.map(Arc::new);
        for index in 0..pool.nodes.len() {
            self.due.push(Reverse((Instant::now(), self.checks.len())));
            self.checks.push(Check {
                pool: pool.clone(),
                index,
                udp: udp.clone(),
            });
        }
    }

    // Draining TCP sessions may live indefinitely. Relinquish pending
    // exchange sockets and claims without marking the origin unhealthy.
    pub fn quiesce(&mut self) {
        for active in self.active.drain(..) {
            active.claim.cancel();
        }
        self.due.clear();
        self.checks.clear();
    }

    pub fn tick(&mut self, connector: &Connector) {
        if self.checks.is_empty() {
            return;
        }
        let now = Instant::now();
        if !self.active.is_empty() && self.next_poll.is_none_or(|next| now >= next) {
            self.next_poll = Some(now + Duration::from_millis(1));
            // swap_remove can only move a check already serviced this turn.
            for index in (0..self.active.len()).rev() {
                self.poll(index, connector, now);
            }
        }
        for _ in 0..BATCH {
            let Some(&Reverse((at, id))) = self.due.peek() else {
                break;
            };
            if at > now || self.active.len() == BATCH {
                break;
            }
            self.due.pop();
            let check = &self.checks[id];
            let health = check.pool.health;
            // Probe start time is coordinated by the shared lease. Keep
            // checking periodically in case another owner exited.
            let retry = Duration::from_millis((health.interval_ms / 4).clamp(10, 1000));
            self.due.push(Reverse((now + retry, id)));
            let Some(claim) =
                check
                    .pool
                    .group
                    .claim_probe(check.index, health.interval_ms, health.timeout_ms)
            else {
                continue;
            };
            let timeout = Duration::from_millis(health.timeout_ms);
            let index = self.active.len();
            self.active.push(Active {
                check: id,
                claim,
                deadline: now + timeout,
                peers: None,
                exchange: None,
            });
            self.poll(index, connector, now);
        }
    }

    fn poll(&mut self, index: usize, connector: &Connector, now: Instant) {
        let active = &mut self.active[index];
        match active.advance(&self.checks[active.check], connector, now) {
            Step::Pending => {}
            Step::Finished(success) => self.active.swap_remove(index).claim.report(success),
            Step::Cancel => self.active.swap_remove(index).claim.cancel(),
        }
    }
}

impl Active {
    fn advance(&mut self, check: &Check, connector: &Connector, now: Instant) -> Step {
        if now >= self.deadline {
            return Step::Finished(false);
        }
        if self.peers.is_none() {
            // An in-flight cache refresh has not failed. Include resolution
            // and all addresses in the same bounded probe deadline.
            self.peers = match check.pool.probe_peers(check.index) {
                Ok(Some(peers)) => Some(peers.into_iter()),
                Ok(None) => return Step::Pending,
                Err(error) => return Step::lookup_error(error),
            };
        }
        let peers = self.peers.as_mut().unwrap();
        if self.exchange.is_none() {
            let Some(peer) = peers.next() else {
                return Step::Finished(false);
            };
            let timeout = self.deadline.duration_since(now) / (peers.len() as u32 + 1);
            self.exchange = match check.start(connector, peer, timeout) {
                Ok(exchange) => Some(exchange),
                Err(error) => return Step::socket_error(error, peers.len()),
            };
        }
        match check.poll(self.exchange.as_mut().unwrap()) {
            Ok(Some(success)) => Step::Finished(success),
            Ok(None) => Step::Pending,
            Err(error) => {
                // Start a fallback socket on the next turn, at most one per
                // active check per turn.
                self.exchange = None;
                Step::socket_error(error, peers.len())
            }
        }
    }
}

impl Check {
    fn start(
        &self,
        connector: &Connector,
        peer: RemoteEndpoint,
        timeout: Duration,
    ) -> io::Result<Exchange> {
        if let Some(udp) = &self.udp {
            let socket = connector.connect_datagram(peer)?;
            if socket.send(udp.send.as_bytes())? != udp.send.len() {
                return Err(io::ErrorKind::WriteZero.into());
            }
            Ok(Exchange::Udp(socket))
        } else {
            let request = ConnectRequest::new(peer, ConnectOptions::new(timeout)?);
            connector.connect(request).map(Exchange::Tcp)
        }
    }

    fn poll(&self, exchange: &mut Exchange) -> io::Result<Option<bool>> {
        match exchange {
            Exchange::Tcp(tcp) => Ok(tcp.poll()?.map(|_| true)),
            Exchange::Udp(socket) => {
                // One byte beyond the configured bound distinguishes a
                // truncated packet from an exact 1024-byte success.
                let mut buf = [0; 1025];
                match socket.recv(&mut buf) {
                    Ok(n) => Ok(Some(
                        &buf[..n] == self.udp.as_ref().unwrap().expect.as_bytes(),
                    )),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) =>
                    {
                        Ok(None)
                    }
                    // Winsock consumes an oversized datagram and reports
                    // WSAEMSGSIZE rather than returning a truncated payload.
                    #[cfg(windows)]
                    Err(e) if e.raw_os_error() == Some(10040) => Ok(Some(false)),
                    Err(e) => Err(e),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{balance::Builder, config::Settings, shared::Shared};
    use std::net::UdpSocket;

    #[test]
    fn worker_pressure_does_not_eject_or_trigger_more_socket_attempts() {
        use io::ErrorKind::*;
        assert_eq!(Step::lookup_error(WouldBlock.into()), Step::Cancel);
        assert_eq!(Step::lookup_error(NotFound.into()), Step::Finished(false));
        for kind in [
            WouldBlock,
            Interrupted,
            OutOfMemory,
            AddrInUse,
            AddrNotAvailable,
            Other,
        ] {
            assert_eq!(Step::socket_error(kind.into(), 0), Step::Cancel);
            assert_eq!(Step::socket_error(kind.into(), 1), Step::Cancel);
        }
        for kind in [ConnectionRefused, HostUnreachable, TimedOut] {
            assert_eq!(Step::socket_error(kind.into(), 1), Step::Pending);
            assert_eq!(Step::socket_error(kind.into(), 0), Step::Finished(false));
        }
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn unavailable_socket_family_allows_fallback_without_ejecting() {
        #[cfg(target_os = "linux")]
        let code = libc::EAFNOSUPPORT;
        #[cfg(windows)]
        let code = 10047;
        let unsupported = || io::Error::from_raw_os_error(code);
        assert_eq!(Step::socket_error(unsupported(), 1), Step::Pending);
        assert_eq!(Step::socket_error(unsupported(), 0), Step::Cancel);
    }

    #[test]
    fn quiesce_releases_a_pending_datagram_probe_without_ejecting_the_peer() {
        let origin = UdpSocket::bind("127.0.0.1:0").unwrap();
        origin
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let value = format!(
            r#"
            [[udp]]
            name = "test"
            listen = "127.0.0.1:53"
            backends = ["{}"]
            health = {{ send = "ping", expect = "pong", interval_ms = 60000, timeout_ms = 30000, fall = 1 }}
            "#,
            origin.local_addr().unwrap()
        ).parse().unwrap();
        let mut settings = Settings::parse(Some(&value)).unwrap();
        let pool = Builder::new(Shared::fixture(), &settings)
            .udp(&settings.udp[0])
            .unwrap();
        let mut checks = Checks::default();
        checks.add(&pool, Some(settings.udp.pop().unwrap().health));
        checks.tick(&Connector::new());
        let mut buf = [0; 5];
        assert_eq!(origin.recv_from(&mut buf).unwrap().0, 4);
        assert_eq!(&buf[..4], b"ping");
        assert_eq!(checks.active.len(), 1);
        assert!(pool.group.claim_probe(0, 60000, 30000).is_none());
        checks.quiesce();
        assert!(checks.active.is_empty());
        assert!(pool.group.reserve(1, &[]).is_some());
        assert!(pool.group.claim_probe(0, 60000, 30000).is_some());
    }
}
