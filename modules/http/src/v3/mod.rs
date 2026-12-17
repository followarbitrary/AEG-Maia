//! HTTP/3 application over the core QUIC server. This module owns HTTP
//! semantics and policy. It never reads a datagram or handles packet keys.
mod frame;
mod headers;
mod qpack;
mod stream;
#[cfg(test)]
mod tests;

use crate::admission::Lease;
use crate::types::AccessFields;
use crate::{AccessLog, ExchangeContext, Handler, HttpConfig, WorkerState};
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{TlsHandshakeInfo, quic, tls::rustls};
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

pub(super) type Server = quic::Server<Http3>;

pub(super) struct Http3 {
    config: HttpConfig,
    handler: Arc<dyn Handler>,
    exchanges: Arc<ExchangeContext>,
    fields: AccessFields,
}

pub(super) fn start(
    ctx: &WorkerContext,
    state: &WorkerState,
    tls: Arc<rustls::ServerConfig>,
) -> Server {
    let c = &state.config;
    let limits = quic::Config {
        max_connections: c.max_connections,
        handshake_timeout_ms: c
            .tls
            .as_ref()
            .expect("validated HTTP/3 TLS")
            .handshake_timeout_ms,
        idle_timeout_ms: c.idle_timeout_ms,
        keep_alive_timeout_ms: c.effective_keep_alive_timeout_ms(),
        drain_timeout_ms: c.write_timeout_ms.max(c.body_timeout_ms),
        max_bidi_total: if c.keep_alive {
            c.keep_alive_max_requests
        } else {
            1
        },
    };
    let app = Http3 {
        config: c.clone(),
        handler: state.handler.clone(),
        exchanges: state.exchanges.clone(),
        fields: state.access_fields,
    };
    ctx.connector
        .quic_server("http", limits, tls, app, ctx.timers.clone())
}

impl quic::Budget for Lease {
    fn validated(&mut self) {
        self.address_validated();
    }
    fn buffer_limit(&self) -> usize {
        self.buffer_limit()
    }
    fn retain(&mut self, bytes: usize) -> bool {
        self.retain(bytes)
    }
}

struct Context<'a> {
    config: &'a HttpConfig,
    handler: &'a dyn Handler,
    exchanges: &'a ExchangeContext,
    fields: AccessFields,
    tls: &'a Arc<TlsHandshakeInfo>,
    max_section: u64,
    reply_credit: usize,
    limits: &'a mut frame::Limits,
    logs: &'a mut Vec<AccessLog>,
    now: Instant,
    next: Option<Instant>,
    waker: &'a Waker,
}

impl Context<'_> {
    fn wake_at(&mut self, at: Instant) {
        self.next = Some(self.next.map_or(at, |next| next.min(at)));
    }
}

// One type byte and at most two length bytes for a full DATA frame.
const DATA_PREFIX: usize = 3;
const BODY_CHUNK: usize = quic::WRITE_QUANTUM - DATA_PREFIX;

fn body_allowance(credit: usize) -> usize {
    // A very small flow-control grant can split even the prefix. The core
    // retains the rest and never puts more than the peer's credit on wire.
    if credit == 0 {
        0
    } else {
        credit.saturating_sub(DATA_PREFIX).max(1)
    }
}

impl quic::Application for Http3 {
    type Budget = Lease;
    type Event = AccessLog;
    type Session = frame::Control;
    type Uni = frame::UniStream;
    type Bidi = stream::Stream;

    const NO_ERROR: u64 = 0x100;
    const CANCELLED: u64 = 0x10c;
    const REJECTED: u64 = 0x10b;
    const OVERLOADED: u64 = 0x107;
    const MIN_WRITE: usize = DATA_PREFIX + 1;

    fn start(&self, _: &mut Self::Session) -> Option<Vec<u8>> {
        Some(frame::settings(self.config.max_header_bytes))
    }

    fn drain(_: &mut Self::Session, next_bidi: u64) -> Vec<u8> {
        frame::goaway(next_bidi)
    }

    fn draining(control: &Self::Session) -> bool {
        control.goaway.is_some()
    }

    fn on_stream(&self, control: &mut Self::Session, now: Instant) -> Result<(), u64> {
        control
            .limits
            .streams
            .charge(now, self.config.max_streams_per_sec, 1, Self::OVERLOADED)
    }

    fn on_reset(&self, control: &mut Self::Session, now: Instant) -> Result<(), u64> {
        control
            .limits
            .resets
            .charge(now, self.config.max_resets_per_sec, 1, Self::OVERLOADED)
    }

    fn receive_uni_at(
        &self,
        control: &mut Self::Session,
        parser: &mut Self::Uni,
        bytes: &[u8],
        fin: bool,
        now: Instant,
    ) -> Result<(), u64> {
        parser.feed_at(bytes, fin, control, &self.config, now)
    }

    fn uni_buffered(parser: &Self::Uni) -> usize {
        parser.buffered_bytes()
    }

    fn reset_uni(stream: Option<&Self::Uni>) -> Result<(), u64> {
        if stream.is_none_or(frame::UniStream::critical) {
            return Err(frame::CLOSED_CRITICAL_STREAM);
        }
        Ok(())
    }

    fn open(&self, lease: &Lease, _: u64, now: Instant) -> Option<Self::Bidi> {
        Some(stream::Stream::new(lease.for_stream()?, now))
    }

    fn wants_initial_write(&self) -> bool {
        self.config.http3_coalesce_small_responses
    }

    fn wants_write(stream: &Self::Bidi) -> bool {
        stream.sending()
    }

    fn poll(
        control: &mut Self::Session,
        stream: &mut Self::Bidi,
        input: &mut quic::Input<'_>,
        output: &mut quic::Output,
        turn: &mut quic::Context<'_, Self>,
    ) -> Result<quic::Action, u64> {
        let mut ctx = Context {
            config: &turn.app.config,
            handler: turn.app.handler.as_ref(),
            exchanges: &turn.app.exchanges,
            fields: turn.app.fields,
            tls: turn.tls,
            max_section: control.max_field_section_size,
            reply_credit: if turn.app.wants_initial_write() {
                turn.allowance
            } else {
                0
            },
            limits: &mut control.limits,
            logs: turn.events,
            now: turn.now,
            next: None,
            waker: turn.waker,
        };
        stream.tick_limited(input, output, &mut ctx, body_allowance(turn.allowance))?;
        if let Some(at) = ctx.next {
            turn.wake_at(at);
        }
        Ok(if stream.reset {
            quic::Action::Reset
        } else if output.finish || stream.sending() {
            quic::Action::StopReceiving
        } else {
            quic::Action::Continue
        })
    }
}
