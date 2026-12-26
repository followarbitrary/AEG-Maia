//! HTTP protocol selection for upstream TLS. Core owns the client credentials,
//! session stores and the transport-specific rustls configurations.

pub use aeg_maia::net::tls::ClientTlsPolicy as ProxyTlsConfig;
use aeg_maia::net::tls::{QuicClientTlsContext, TcpClientTlsContext, TlsContextManager};
use std::time::Duration;

#[derive(Debug)]
pub(super) struct ClientTls {
    pub(super) http1: TcpClientTlsContext,
    pub(super) http2: TcpClientTlsContext,
    pub(super) http3: QuicClientTlsContext,
    pub(super) timeout: Duration,
}

impl ClientTls {
    // A named group may serve regular HTTP, probes and WebSockets of any
    // version. Resolve handles once so dialing never needs a file or cache lookup.
    pub(super) fn prepare(
        tls: &TlsContextManager,
        policy: &ProxyTlsConfig,
        host: &str,
    ) -> Result<Self, String> {
        Ok(Self {
            http1: tls.client_tcp(policy, host, b"http/1.1")?,
            http2: tls.client_tcp(policy, host, b"h2")?,
            http3: tls.client_quic(policy, host, b"h3")?,
            timeout: Duration::from_millis(policy.handshake_timeout_ms),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn upstream_contexts_offer_only_the_selected_http_protocol() {
        let manager = TlsContextManager::default();
        let policy = ProxyTlsConfig {
            verify: false,
            handshake_timeout_ms: 3456,
            ..Default::default()
        };
        let first = ClientTls::prepare(&manager, &policy, "origin.test").unwrap();
        let second = ClientTls::prepare(&manager, &policy, "origin.test").unwrap();
        assert_eq!(first.timeout, Duration::from_millis(3456));
        assert_eq!(
            first.http1.client_config().alpn_protocols,
            [b"http/1.1".to_vec()]
        );
        assert_eq!(first.http2.client_config().alpn_protocols, [b"h2".to_vec()]);
        assert_eq!(first.http3.client_config().alpn_protocols, [b"h3".to_vec()]);
        assert!(Arc::ptr_eq(
            first.http1.client_config(),
            second.http1.client_config()
        ));
        assert!(Arc::ptr_eq(
            first.http2.client_config(),
            second.http2.client_config()
        ));
        assert!(Arc::ptr_eq(
            first.http3.client_config(),
            second.http3.client_config()
        ));
    }
}
