//! An outbound header belongs to a TCP connection, never to an individual
//! HTTP request. Bind it before consulting either upstream connection pool.

use super::{Origin, PoolKey, Request};
use crate::{ProxyTransport, SendProxyProtocol};
use aeg_maia::net::ConnectedConnection;
use aeg_maia::net::proxy_protocol::{ProxyEndpoints, Sender, Version};
use std::hash::{Hash, Hasher};
use std::io;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

// A Weak keeps this allocation's address unique without pinning the
// downstream. Even a new connection with the same four-tuple is a new owner.
#[derive(Clone, Debug)]
pub(super) struct Owner(Weak<ProxyTransport>);

impl Owner {
    pub(super) fn new(transport: &Arc<ProxyTransport>) -> Self {
        Self(Arc::downgrade(transport))
    }

    // This one-shot scheduling hint never participates in key equality.
    #[cfg(target_os = "linux")]
    pub(super) fn note_eviction(&self) {
        if let Some(transport) = self.0.upgrade() {
            transport.origins.evicted.store(true, Ordering::Relaxed);
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn take_eviction(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|transport| transport.origins.evicted.swap(false, Ordering::Relaxed))
    }

    fn is_open(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|transport| !transport.is_closed())
    }
}

impl PartialEq for Owner {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for Owner {}

impl Hash for Owner {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.as_ptr().hash(state);
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) enum ProtocolHeader {
    Forward {
        version: Version,
        endpoints: Option<ProxyEndpoints>,
        owner: Option<Owner>,
    },
    Probe(Version),
}

impl ProtocolHeader {
    fn version(policy: SendProxyProtocol, inbound: Option<Version>) -> Option<Version> {
        match policy {
            SendProxyProtocol::Off => None,
            SendProxyProtocol::Auto => Some(inbound.unwrap_or(Version::V2)),
            SendProxyProtocol::V1 => Some(Version::V1),
            SendProxyProtocol::V2 => Some(Version::V2),
        }
    }

    pub(super) fn unbound(policy: SendProxyProtocol) -> Option<Arc<Self>> {
        Self::version(policy, None).map(|version| {
            Arc::new(Self::Forward {
                version,
                endpoints: None,
                owner: None,
            })
        })
    }

    pub(super) fn forward(version: Version, transport: &Arc<ProxyTransport>) -> Arc<Self> {
        // Never splice a request's XFF address together with a TCP port.
        Arc::new(Self::Forward {
            version,
            endpoints: transport.endpoints,
            owner: Some(Owner::new(transport)),
        })
    }

    pub(super) fn probe(policy: SendProxyProtocol) -> Option<Arc<Self>> {
        Self::version(policy, None).map(|version| Arc::new(Self::Probe(version)))
    }

    pub(super) fn sender(&self, socket: &ConnectedConnection) -> io::Result<Sender> {
        match self {
            Self::Forward {
                version, endpoints, ..
            } => Sender::new(*version, *endpoints),
            Self::Probe(Version::V1) => Sender::new(
                Version::V1,
                Some(ProxyEndpoints {
                    source: socket.local_addr()?,
                    destination: socket.peer_addr()?,
                }),
            ),
            Self::Probe(Version::V2) => Ok(Sender::local()),
        }
    }
}

// A connection commonly uses one or two origins. Bound retention even
// when a keep-alive client rotates through many virtual hosts. The weak
// owner in the pool key cannot keep the downstream alive.
#[derive(Default, Debug)]
pub(crate) struct OriginBindings {
    #[cfg(target_os = "linux")]
    evicted: AtomicBool,
    primary: OnceLock<Binding>,
    recent: Mutex<Option<Binding>>,
}

#[derive(Debug)]
struct Binding {
    configured: Arc<Origin>,
    bound: Arc<Origin>,
}

impl Origin {
    pub(super) fn for_request(
        self: Arc<Self>,
        policy: SendProxyProtocol,
        request: &Request,
    ) -> Arc<Self> {
        if policy == SendProxyProtocol::Off {
            return self;
        }
        let Some(transport) = request.proxy_transport() else {
            return self;
        };
        // Each configured origin belongs to one group with a fixed send
        // policy. A Host override also owns a distinct Arc<Origin>.
        let bind = || {
            let version =
                ProtocolHeader::version(policy, transport.version).expect("sending route");
            let header = ProtocolHeader::forward(version, transport);
            Binding {
                configured: self.clone(),
                bound: self.clone().with_proxy(Some(header)),
            }
        };
        let first = transport.origins.primary.get_or_init(bind);
        if Arc::ptr_eq(&first.configured, &self) {
            return first.bound.clone();
        }
        let mut recent = transport
            .origins
            .recent
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(hit) = recent
            .as_ref()
            .filter(|b| Arc::ptr_eq(&b.configured, &self))
        {
            return hit.bound.clone();
        }
        recent.insert(bind()).bound.clone()
    }

    pub(super) fn with_proxy(
        mut self: Arc<Self>,
        header: Option<Arc<ProtocolHeader>>,
    ) -> Arc<Self> {
        // The immutable configured node is shared by all downstreams. Only
        // sending routes need a private copy with a connection-bound key.
        if header.is_some() {
            let origin = Arc::make_mut(&mut self);
            Arc::make_mut(&mut origin.key).proxy = header;
        }
        self
    }
}

impl PoolKey {
    pub(super) fn downstream(&self) -> Option<&Owner> {
        match self.proxy.as_deref()? {
            ProtocolHeader::Forward { owner, .. } => owner.as_ref(),
            ProtocolHeader::Probe(_) => None,
        }
    }

    pub(super) fn can_pool(&self) -> bool {
        self.proxy.is_none() || self.downstream().is_some_and(Owner::is_open)
    }
}
