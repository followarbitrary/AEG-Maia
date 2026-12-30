//! Per-TCP-connection identity. The same Arc is shared by streams and requests.
//! X-Forwarded-For is request metadata and never changes this snapshot.
use crate::admission::Lease;
use crate::config::TcpMode;
use crate::scheduler::Connection;
use crate::types::AccessFields;
use crate::{ExchangeContext, HttpConfig, TcpListenerPolicy};
use aeg_maia::net::AcceptedConnection;
use aeg_maia::net::proxy_protocol::{Progress, ProxyEndpoints, Receiver, Version};
use aeg_maia::net::tls::TcpTlsContext;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Waker;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct ProxyTransport {
    /// None for a direct connection to a PROXY-enabled upstream route.
    pub version: Option<Version>,
    /// Original endpoints to forward. UNKNOWN, LOCAL and UNSPEC carry none.
    pub endpoints: Option<ProxyEndpoints>,
    /// Socket addresses before applying a PROXY header.
    pub socket_endpoints: Option<ProxyEndpoints>,
    pub(crate) origins: crate::reverse_proxy::OriginBindings,
    closed: AtomicBool,
}

impl PartialEq for ProxyTransport {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.endpoints == other.endpoints
            && self.socket_endpoints == other.socket_endpoints
    }
}

impl Eq for ProxyTransport {}

impl ProxyTransport {
    pub(crate) fn new(version: Option<Version>, endpoints: Option<ProxyEndpoints>) -> Self {
        Self {
            version,
            endpoints,
            socket_endpoints: None,
            origins: Default::default(),
            closed: AtomicBool::new(false),
        }
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

pub(super) struct Handshake {
    pub socket: AcceptedConnection,
    pub deadline: Instant,
    receiver: Receiver,
    lease: Lease,
    exchanges: Arc<ExchangeContext>,
    fields: AccessFields,
    mode: TcpMode,
    tls: Option<TcpTlsContext>,
    send_proxy: bool,
}

impl Handshake {
    pub fn new(
        socket: AcceptedConnection,
        policy: &TcpListenerPolicy,
        now: Instant,
        lease: Lease,
        exchanges: Arc<ExchangeContext>,
        fields: AccessFields,
    ) -> Self {
        Self {
            socket,
            deadline: now + Duration::from_secs(3),
            receiver: Receiver::new(),
            lease,
            exchanges,
            fields,
            mode: policy.mode,
            tls: policy.tls.clone(),
            send_proxy: policy.send_proxy,
        }
    }

    pub fn poll(mut self, config: &HttpConfig, now: Instant, waker: Waker) -> Option<Connection> {
        if now >= self.deadline {
            return None;
        }
        let info = match self.receiver.poll(&mut self.socket).ok()? {
            Progress::Ready(info) => info,
            Progress::Pending => return Some(Connection::Proxy(Some(self))),
            Progress::Yield => {
                waker.wake_by_ref();
                return Some(Connection::Proxy(Some(self)));
            }
        };
        self.lease.set_transport(
            Some(info.version),
            info.endpoints,
            self.send_proxy.then_some(&self.exchanges),
        );
        // Release the bounded header allocation before refunding its budget.
        drop(info);
        drop(self.receiver);
        if !self.lease.admit_proxy_peer(config) {
            return None;
        }
        if let Some(tls) = self.tls {
            self.socket.start_tls_context(&tls).ok()?;
        }
        let mut next = Connection::start_tcp(
            self.socket,
            self.mode,
            now,
            self.lease,
            self.exchanges,
            self.fields,
        );
        // H1 and H2 keep their own copy of the waker for continuations.
        // Negotiation already owns the watched socket.
        match &mut next {
            Connection::Http1(c) => c.watch_io(waker),
            Connection::Http2(c) => c.watch_io(waker),
            _ => {}
        }
        Some(next)
    }
}
