//! Resolve a selected origin and acquire a pooled or newly connected socket.
use super::{ExchangeContext, Origin, Socket, Target, gateway_error};
use aeg_maia::net::{ConnectOptions, ConnectRequest, Connecting, RemoteEndpoint};
use std::io;
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

// Resolution and all connection attempts share a single deadline. Try other
// addresses only before any request byte has been handed to a TCP socket.
pub(super) struct Dial {
    pub(super) deadline: Instant,
    setup_deadline: Instant,
    peers: Option<Arc<[RemoteEndpoint]>>,
    index: usize,
    attempt: Option<Connecting>,
    pub(super) reused: bool,
}

impl Dial {
    pub(super) fn new(now: Instant, end: Instant, eligible: u32) -> Self {
        // Reserve time for the other currently healthy origins. A stalled
        // DNS lookup, TCP connection or handshake cannot consume their share.
        let setup_deadline = now + end.saturating_duration_since(now) / eligible;
        Self {
            deadline: setup_deadline.min(now + ConnectOptions::default().timeout()),
            setup_deadline,
            peers: None,
            index: 0,
            attempt: None,
            reused: false,
        }
    }

    pub(super) fn poll(
        &mut self,
        origin: &Origin,
        poolable: bool,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<Option<Socket>, u16> {
        if Instant::now() >= self.deadline {
            return Err(504);
        }
        if self.peers.is_none() {
            let candidates = match &origin.target {
                Target::Fixed(peers) => peers.clone(),
                Target::Name { host, port } => match worker.resolver.lookup(host, *port) {
                    Ok(None) => return Ok(None),
                    Ok(Some(peers)) => peers,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(503),
                    Err(e) => return Err(gateway_error(e)),
                },
            };
            // Check the latest DNS answer even on a pool hit. Different names
            // may share an IP without sharing an HTTP virtual host.
            let idle = if poolable {
                worker.upstreams.checkout(&origin.key, &candidates, waker)
            } else {
                None
            };
            self.peers = Some(candidates);
            if let Some(socket) = idle {
                self.reused = true;
                return Ok(Some(socket));
            }
        }
        let peers = self.peers.as_ref().expect("resolved candidates");
        // The resolver bounds the candidate list. Each pending TCP attempt
        // is polled just once per callback; immediate refusals can fall through.
        while let Some(&endpoint) = peers.get(self.index) {
            let result = if let Some(attempt) = &mut self.attempt {
                attempt.poll()
            } else {
                let remaining = self.deadline.saturating_duration_since(Instant::now());
                let timeout = remaining / (peers.len() - self.index) as u32;
                let options = ConnectOptions::new(timeout)
                    .map_err(|_| 504u16)?
                    .with_tcp_nodelay(true);
                match worker
                    .connector
                    .connect(ConnectRequest::new(endpoint, options))
                {
                    Ok(mut attempt) => {
                        let result = attempt.poll();
                        self.attempt = Some(attempt);
                        result
                    }
                    Err(error) => Err(error),
                }
            };
            match result {
                Ok(None) => return Ok(None),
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
                            .start_tls_client(tls.config.clone(), tls.server_name.clone(), timeout)
                            .map_err(gateway_error)?;
                    }
                    connection.watch_io(waker.clone());
                    return Ok(Some(Socket {
                        connection,
                        endpoint,
                    }));
                }
                Err(error) => {
                    self.attempt = None;
                    self.index += 1;
                    if self.index == peers.len() {
                        return Err(gateway_error(error));
                    }
                }
            }
        }
        Err(502)
    }
}
