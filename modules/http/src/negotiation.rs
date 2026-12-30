//! Select a TCP codec once, before it can read a request or write SETTINGS.
//! Keep the same reactor registration, scheduler ID and admission lease.
use crate::admission::Lease;
use crate::config::TcpMode;
use crate::scheduler::Connection;
use crate::types::AccessFields;
use crate::{ExchangeContext, HttpConfig, v1, v2};
use aeg_maia::net::{AcceptedConnection, TlsHandshakeInfo};
use std::io::{ErrorKind, Read};
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, Instant};

pub(crate) struct Negotiation {
    pub(crate) socket: AcceptedConnection,
    lease: Lease,
    exchanges: Arc<ExchangeContext>,
    fields: AccessFields,
    last: Instant,
    started: Option<Instant>,
    matched: usize,
}

/// Delivered to the codec in this same turn. Cleartext input is bounded by
/// one normal read, and debited from the codec's first I/O budget.
pub(crate) struct Initial {
    pub(crate) waker: Waker,
    pub(crate) tls: Option<Arc<TlsHandshakeInfo>>,
    pub(crate) started: Option<Instant>,
    // A reconstructed prefix was already read on previous turns.
    pub(crate) read_this_turn: usize,
    pub(crate) input: Vec<u8>,
}

impl Connection {
    /// Enter the same codec path whether or not the TCP listener requires a header.
    pub(crate) fn start_tcp(
        socket: AcceptedConnection,
        mode: TcpMode,
        now: Instant,
        lease: Lease,
        exchanges: Arc<ExchangeContext>,
        fields: AccessFields,
    ) -> Connection {
        match mode {
            TcpMode::Negotiate => Connection::negotiate(socket, now, lease, exchanges, fields),
            TcpMode::Http2 => v2::Connection::new(socket, now, lease, exchanges, fields).into(),
            TcpMode::Http1 => v1::Connection::new(socket, now)
                .with_exchanges(exchanges)
                .with_limits(lease)
                .with_access_fields(fields)
                .into(),
        }
    }

    pub(crate) fn negotiate(
        socket: AcceptedConnection,
        now: Instant,
        lease: Lease,
        exchanges: Arc<ExchangeContext>,
        fields: AccessFields,
    ) -> Self {
        Self::Negotiating(Some(Negotiation {
            socket,
            lease,
            exchanges,
            fields,
            last: now,
            started: None,
            matched: 0,
        }))
    }
}

impl Negotiation {
    pub(crate) fn deadline(&self, config: &HttpConfig) -> Option<Instant> {
        // Only the core owns the TLS handshake timer.
        if self.socket.is_tls() {
            return None;
        }
        let idle = self.last + Duration::from_millis(config.idle_timeout_ms);
        let Some(start) = self.started else {
            return Some(idle);
        };
        let header = start + Duration::from_millis(config.header_timeout_ms);
        let rate = config.read_rate_deadline(start, self.matched as u64);
        Some(idle.min(header).min(rate.unwrap_or(header)))
    }

    pub(crate) fn poll(
        mut self,
        config: &HttpConfig,
        waker: Waker,
        now: Instant,
    ) -> Option<Connection> {
        let mut initial = Initial {
            waker,
            tls: None,
            started: None,
            read_this_turn: 0,
            input: Vec::new(),
        };
        let h2 = if self.socket.is_tls() {
            if !self.socket.tls_ready().ok()? {
                return Some(Connection::Negotiating(Some(self)));
            }
            // A failed handshake closes the connection. A successful handshake
            // without ALPN can only use the HTTP/1 codec.
            let tls = self.socket.tls_info()?;
            let h2 = match tls.negotiated_alpn.as_deref() {
                Some(b"h2") => true,
                Some(b"http/1.1") | None => false,
                _ => return None,
            };
            initial.tls = Some(Arc::new(tls));
            h2
        } else {
            if self.deadline(config).is_some_and(|end| now >= end) {
                return None;
            }
            // Between turns only a count is needed. Every previously consumed
            // byte was an exact match, so it can be reconstructed losslessly.
            let mut buf = [0; 8192];
            let limit = self.lease.buffer_limit().min(buf.len());
            if limit <= self.matched {
                return None;
            }
            buf[..self.matched].copy_from_slice(&v2::PREFACE[..self.matched]);
            let n = match self.socket.read(&mut buf[self.matched..limit]) {
                Ok(0) => return None,
                Ok(n) => self.matched + n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    return Some(Connection::Negotiating(Some(self)));
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {
                    initial.waker.wake_by_ref();
                    return Some(Connection::Negotiating(Some(self)));
                }
                Err(_) => return None,
            };
            self.started.get_or_insert(now);
            if n < v2::PREFACE.len() && v2::PREFACE.starts_with(&buf[..n]) {
                self.last = now;
                self.matched = n;
                // A short prefix and FIN may share a Linux read edge. Unless
                // the transport confirms it drained the edge, probe again on
                // the next turn without waiting for a new event or a timeout.
                #[cfg(target_os = "linux")]
                if !self.socket.can_park_read() {
                    initial.waker.wake_by_ref();
                }
                return Some(Connection::Negotiating(Some(self)));
            }
            initial.started = self.started;
            initial.read_this_turn = n - self.matched;
            initial.input = buf[..n].to_vec();
            initial.input.starts_with(v2::PREFACE)
        };

        Some(if h2 {
            v2::Connection::new(self.socket, now, self.lease, self.exchanges, self.fields)
                .negotiated(initial)
                .into()
        } else {
            self.lease.selected_http1(config);
            v1::Connection::new(self.socket, now)
                .with_exchanges(self.exchanges)
                .with_limits(self.lease)
                .with_access_fields(self.fields)
                .negotiated(initial)
                .into()
        })
    }
}
