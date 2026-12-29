//! Resolve a selected origin and acquire a pooled or newly connected socket.
use super::capacity::Permit;
use super::{ExchangeContext, Origin, Socket, Target, gateway_error, local_pressure};
use aeg_maia::net::{
    ConnectOptions, ConnectRequest, Connecting, RemoteEndpoint, ResolveWatch, UnixEndpoint,
};
use std::io;
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, Instant};

// PoolKey already identifies the configured Unix path. For Internet
// origins we must additionally match a member of the current DNS answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Endpoint {
    Ip(RemoteEndpoint),
    Unix,
}

#[cfg(test)]
impl Endpoint {
    pub(super) fn ip(self) -> RemoteEndpoint {
        match self {
            Self::Ip(address) => address,
            Self::Unix => panic!("expected an IP endpoint"),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Candidates<'a> {
    Ip(&'a [RemoteEndpoint]),
    Unix(&'a UnixEndpoint),
}

impl Candidates<'_> {
    pub(super) fn contains(self, endpoint: Endpoint) -> bool {
        match (self, endpoint) {
            (Self::Ip(peers), Endpoint::Ip(addr)) => peers.contains(&addr),
            (Self::Unix(_), Endpoint::Unix) => true,
            _ => false,
        }
    }

    pub(super) fn iter(self) -> impl ExactSizeIterator<Item = Endpoint> {
        let count = match self {
            Self::Ip(peers) => peers.len(),
            Self::Unix(_) => 1,
        };
        (0..count).map(move |i| match self {
            Self::Ip(peers) => Endpoint::Ip(peers[i]),
            Self::Unix(_) => Endpoint::Unix,
        })
    }
}

// Resolution and all connection attempts share a single deadline. Try other
// addresses only before any request byte has been handed to a TCP socket.
pub(super) struct Dial {
    pub(super) deadline: Instant,
    pub(super) wake_at: Instant,
    pub(super) setup_deadline: Instant,
    peers: Option<Arc<[RemoteEndpoint]>>,
    resolving: Option<ResolveWatch>,
    index: usize,
    attempt: Option<Connecting>,
    descriptor: Option<Permit>,
    pub(super) reused: bool,
    pool_checked: bool,
    pub(super) pool_yields: u8,
    #[cfg(target_os = "linux")]
    last_pool_return: u64,
}

impl Dial {
    pub(super) fn new(now: Instant, end: Instant, eligible: u32) -> Self {
        Self::for_route(now, end, eligible, None)
    }

    pub(super) fn for_route(
        now: Instant,
        end: Instant,
        eligible: u32,
        connect_timeout: Option<Duration>,
    ) -> Self {
        // Reserve time for the other currently healthy origins. A stalled
        // DNS lookup, TCP connection or handshake cannot consume their share.
        let setup_deadline = now + end.saturating_duration_since(now) / eligible;
        // Only the legacy setup budget has an extra allowance for TLS.
        let limit = connect_timeout.unwrap_or_else(|| ConnectOptions::default().timeout());
        let deadline = setup_deadline.min(now + limit);
        Self {
            deadline,
            wake_at: deadline,
            setup_deadline,
            peers: None,
            resolving: None,
            index: 0,
            attempt: None,
            descriptor: None,
            reused: false,
            pool_checked: false,
            pool_yields: 0,
            #[cfg(target_os = "linux")]
            last_pool_return: 0,
        }
    }

    /// A retry can wait for a shared selector. Release this attempt's
    /// resources before yielding, even on a DNS or TCP timeout.
    pub(super) fn cancel(&mut self) {
        self.resolving = None;
        self.attempt = None;
        self.descriptor = None;
    }

    pub(super) fn resolve(
        &mut self,
        origin: &Origin,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<bool, u16> {
        if crate::clock::deadline_reached(self.deadline) {
            return Err(504);
        }
        if self.peers.is_none() {
            let candidates = match &origin.target {
                Target::Unix(_) => return Ok(true),
                Target::Fixed(peers) => peers.clone(),
                Target::Name { host, port } => match worker.resolver.lookup_watched(
                    host,
                    *port,
                    &worker.connector,
                    waker,
                    &mut self.resolving,
                ) {
                    Ok(None) => return Ok(false),
                    Ok(Some(peers)) => peers,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(503),
                    Err(e) => return Err(gateway_error(e)),
                },
            };
            self.peers = Some(candidates);
        }
        Ok(true)
    }

    pub(super) fn candidates<'a>(&'a self, origin: &'a Origin) -> Candidates<'a> {
        match &origin.target {
            Target::Unix(path) => Candidates::Unix(path),
            _ => Candidates::Ip(&self.peers.as_deref().expect("resolved candidates")[self.index..]),
        }
    }

    pub(super) fn has_next_address(&self) -> bool {
        self.peers
            .as_ref()
            .is_some_and(|peers| self.index < peers.len())
    }

    pub(super) fn quic(
        &mut self,
        origin: &Origin,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<Option<(aeg_maia::net::quic::Client, Permit, RemoteEndpoint)>, u16> {
        if !self.resolve(origin, worker, waker)? {
            return Ok(None);
        }
        let tls = origin.tls.as_ref().ok_or(502u16)?;
        let peers = self.peers.as_ref().ok_or(502u16)?;
        let endpoint = *peers.get(self.index).ok_or(502u16)?;
        let budget = self
            .setup_deadline
            .saturating_duration_since(Instant::now());
        let timeout = tls.timeout.min(budget) / (peers.len() - self.index) as u32;
        if timeout.is_zero() {
            return Err(504);
        }
        self.index += 1;
        let permit = worker
            .upstreams
            .reserve_socket()
            .ok_or_else(|| worker.proxy_limit.reject())?;
        let client = aeg_maia::net::quic::Client::connect_with_context(
            &worker.connector,
            endpoint,
            &tls.http3,
            timeout,
            waker,
            worker.upstreams.stream_limit,
        )
        .map_err(gateway_error)?;
        Ok(Some((client, permit, endpoint)))
    }

    pub(super) fn poll(
        &mut self,
        origin: &Origin,
        pooled: Option<&super::Selection>,
        _complete_http1: bool,
        h2: bool,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<Option<Socket>, u16> {
        if !self.resolve(origin, worker, waker)? {
            return Ok(None);
        }
        let peers = match &origin.target {
            Target::Unix(path) => Candidates::Unix(path),
            _ => Candidates::Ip(self.peers.as_deref().expect("resolved candidates")),
        };
        // Only an explicit pool yield can repeat the lookup. A stale checkout
        // must reconnect even for Unix origins, which never populate peers.
        if let Some(selected) = pooled.filter(|_| !self.pool_checked || self.pool_yields != 0) {
            self.pool_checked = true;
            // Check the current DNS answer even on a pool hit. Different names
            // may share an IP without sharing an HTTP virtual host.
            if let Some(socket) = worker.upstreams.checkout(&origin.key, peers, waker) {
                self.pool_yields = 0;
                self.reused = true;
                return Ok(Some(socket));
            }
            // A busy peer may return a socket later in this readiness batch.
            // Recheck on the ready queue before opening a connection that
            // would soon displace another idle one. Keep the original deadline.
            // On Linux, avoid delaying uploads, multiplexed streams or health
            // decisions on managed backends. Preserve Winsock's existing policy.
            let limit = worker.upstreams.limit;
            let saturated = limit > 0 && selected.in_flight() > limit;
            #[cfg(target_os = "linux")]
            let recheck = saturated
                && _complete_http1
                && !selected.managed()
                && worker
                    .upstreams
                    .can_recheck(self.pool_yields, &mut self.last_pool_return);
            #[cfg(not(target_os = "linux"))]
            let recheck = cfg!(windows) && saturated && self.pool_yields < 3;
            if recheck {
                self.pool_yields += 1;
                return Ok(None);
            }
            self.pool_yields = 0;
        }
        if self.descriptor.is_none() {
            self.descriptor = Some(
                worker
                    .upstreams
                    .reserve_socket()
                    .ok_or_else(|| worker.proxy_limit.reject())?,
            );
        }
        // The resolver bounds the candidate list. Each pending connection attempt
        // is polled just once per callback; immediate refusals can fall through.
        let count = peers.iter().len();
        for endpoint in peers.iter().skip(self.index) {
            let result = if let Some(attempt) = &mut self.attempt {
                attempt.poll()
            } else {
                let remaining = self.deadline.saturating_duration_since(Instant::now());
                let timeout = remaining / (count - self.index) as u32;
                let options = ConnectOptions::new(timeout).map_err(|_| 504u16)?;
                let connect = match peers {
                    Candidates::Ip(ips) => worker.connector.connect(ConnectRequest::new(
                        ips[self.index],
                        options.with_tcp_nodelay(true),
                    )),
                    Candidates::Unix(path) => worker.connector.connect_unix(path, options),
                };
                match connect {
                    Ok(mut attempt) => {
                        let result = attempt.poll();
                        self.attempt = Some(attempt);
                        result
                    }
                    // A full Unix listener queue is specific to this backend.
                    // Other EAGAIN errors still count as local worker pressure.
                    Err(error)
                        if endpoint == Endpoint::Unix
                            && error.kind() == io::ErrorKind::WouldBlock =>
                    {
                        return Err(502);
                    }
                    Err(error) => Err(error),
                }
            };
            match result {
                Ok(None) => {
                    let attempt = self.attempt.as_mut().expect("pending connection attempt");
                    self.wake_at = attempt
                        .watch_io(waker.clone())
                        .map_err(gateway_error)?
                        .min(self.deadline);
                    return Ok(None);
                }
                Ok(Some(mut connection)) => {
                    self.attempt = None;
                    if let Some(tls) = &origin.tls {
                        let timeout = tls.timeout.min(
                            self.setup_deadline
                                .saturating_duration_since(Instant::now()),
                        );
                        if timeout.is_zero() {
                            return Err(504);
                        }
                        connection
                            .start_tls_client_context(
                                if h2 { &tls.http2 } else { &tls.http1 },
                                timeout,
                            )
                            .map_err(gateway_error)?;
                    }
                    connection.watch_io(waker.clone());
                    return Ok(Some(Socket::new(
                        connection,
                        endpoint,
                        self.descriptor
                            .take()
                            .expect("connect reserved a descriptor"),
                    )));
                }
                Err(error) => {
                    self.attempt = None;
                    if local_pressure(&error) {
                        return Err(503);
                    }
                    self.index += 1;
                    if self.index == count {
                        return Err(gateway_error(error));
                    }
                }
            }
        }
        Err(502)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Limit, ProxyBackend, ReverseProxyHandler, tests::test_request};

    #[test]
    fn proxy_concurrency_retry_does_not_pin_a_failed_connect_permit() {
        let handler = ReverseProxyHandler::from_backends(
            &[
                ProxyBackend::new("127.0.0.1:80"),
                ProxyBackend::new("127.0.0.1:81"),
            ],
            None,
            None,
        )
        .unwrap();
        let mut relay = handler.start(&test_request(), false).unwrap();
        let descriptors = Limit::new(1);
        relay.dial.descriptor = descriptors.acquire();
        assert!(descriptors.full());
        assert!(relay.on_failure(504).is_ok());
        assert!(relay.pending.is_some());
        assert!(!descriptors.full());
    }
}
