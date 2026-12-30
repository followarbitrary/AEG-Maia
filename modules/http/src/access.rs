//! Apply the same logging policy to successful responses and failures.
use crate::admission::Lease;
use crate::types::AccessFields;
use crate::{AccessLog, HttpConfig, HttpContext};
use aeg_maia::net::TlsHandshakeInfo;
use std::sync::Arc;
use std::time::Instant;

impl AccessFields {
    /// A parsed head remains useful even if admission or the upload failed.
    /// Before a valid head (or when it could not be retained), only the ID
    /// and connection metadata are available alongside the request start.
    pub(crate) fn record(
        self,
        logs: &mut Vec<AccessLog>,
        config: &HttpConfig,
        status: u16,
        request: impl FnOnce() -> Result<HttpContext, (String, Instant)>,
        lease: Option<&Lease>,
        tls: Option<&Arc<TlsHandshakeInfo>>,
    ) {
        logs.push(match request() {
            Ok(mut ctx) => {
                // The Log observers run after response commitment. Keep
                // their own work outside both elapsed times.
                let elapsed = self.elapsed(&ctx);
                ctx.finish_phases(status);
                if !config.access_log {
                    return;
                }
                let mut log = self.capture(ctx, status, config.access_log_include_query);
                (log.request_time, log.upstream_response_time) = elapsed;
                log
            }
            Err(_) if !config.access_log => return,
            Err((request_id, started)) => AccessLog {
                peer_addr: lease.map(|lease| lease.peer_addr),
                local_addr: lease.and_then(|lease| lease.tcp.as_ref()?.local_addr),
                client_ip: lease.map(Lease::client_ip),
                tls: tls.cloned(),
                http_host: None,
                request_id,
                request_time: self.request_time.then(|| started.elapsed()),
                upstream_response_time: None,
                uri: None,
                request_url: None,
                method: None,
                status,
            },
        });
    }
}

#[cfg(test)]
pub(crate) fn assert_upstream_time(access: &AccessLog) {
    let request = access.request_time.expect("missing request time");
    let upstream = access
        .upstream_response_time
        .expect("missing upstream time");
    assert!(request >= upstream);
}

#[test]
fn timed_proxy_dispatch_includes_websocket_handshakes_and_fastcgi_failures() {
    use crate::{
        Handler, Reply, ReverseProxyHandler, RouteConfig, websocket::handshake::tests::handshake,
    };
    let proxy = ReverseProxyHandler::from_authority("127.0.0.1:8080")
        .unwrap()
        .with_websocket();
    let fastcgi = RouteConfig {
        fastcgi_pass: Some("127.0.0.1:9000".into()),
        ..Default::default()
    }
    .build_handler()
    .unwrap();
    let fields = AccessFields::ALL;
    let config = HttpConfig::default();
    for (handler, websocket) in [
        (&proxy as &dyn Handler, true),
        (&proxy, false),
        (&*fastcgi, false),
    ] {
        let mut ctx = handshake();
        fields.start(&mut ctx, &config, Instant::now());
        if websocket {
            assert!(handler.websocket(&ctx).is_ok());
        } else {
            ctx.request.headers.truncate(1);
            assert!(matches!(handler.respond(&ctx), Reply::Pending(_)));
        }
        let mut logs = Vec::new();
        fields.record(&mut logs, &config, 504, || Ok(ctx), None, None);
        assert_upstream_time(&logs[0]);
    }
}
