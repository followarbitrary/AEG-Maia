//! Apply the same logging policy to successful responses and failures.
use crate::admission::Lease;
use crate::types::AccessFields;
use crate::{AccessLog, HttpConfig, HttpContext};
use aeg_maia::net::TlsHandshakeInfo;
use std::sync::Arc;

impl AccessFields {
    /// A parsed head remains useful even if admission or the upload failed.
    /// Before a valid head (or when it could not be retained), only the ID
    /// and connection metadata are available.
    pub(crate) fn record(
        self,
        logs: &mut Vec<AccessLog>,
        config: &HttpConfig,
        status: u16,
        request: impl FnOnce() -> Result<HttpContext, String>,
        lease: Option<&Lease>,
        tls: Option<&Arc<TlsHandshakeInfo>>,
    ) {
        let mut request = request();
        if let Ok(ctx) = &mut request {
            ctx.finish_phases(status);
        }
        if !config.access_log {
            return;
        }
        logs.push(match request {
            Ok(ctx) => self.capture(ctx, status, config.access_log_include_query),
            Err(request_id) => AccessLog {
                peer_addr: lease.map(|lease| lease.peer_addr),
                client_ip: lease.map(Lease::client_ip),
                tls: tls.cloned(),
                http_host: None,
                request_id,
                uri: None,
                request_url: None,
                method: None,
                status,
            },
        });
    }
}
