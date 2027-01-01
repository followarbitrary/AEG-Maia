//! HTTP/3 application over the core QUIC server. This module owns HTTP
//! semantics and policy. It never reads a datagram or handles packet keys.
pub(crate) mod client;
mod frame;
mod headers;
mod qpack;
mod stream;
#[cfg(test)]
mod tests;

use crate::admission::{Lease, StreamAdmission};
use crate::types::AccessFields;
use crate::{AccessLog, ExchangeContext, Handler, HttpConfig, WorkerState};
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{DatagramSocket, TlsHandshakeInfo, quic, tls::QuicTlsContext};
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Instant;

pub(super) type Server = quic::Server<Http3>;

pub(super) struct Http3 {
    config: Arc<HttpConfig>,
    handler: Arc<dyn Handler>,
    exchanges: Arc<ExchangeContext>,
    fields: AccessFields,
}

pub(super) fn limits(c: &HttpConfig, handshake_timeout_ms: u64) -> quic::Config {
    quic::Config {
        max_connections: c.max_connections,
        handshake_timeout_ms,
        idle_timeout_ms: c.idle_timeout_ms,
        keep_alive_timeout_ms: c.effective_keep_alive_timeout_ms(),
        // A stream admitted before GOAWAY may still need to finish its upload,
        // run access checks, wait for an upstream, then deliver its response.
        // The stage deadlines still apply. Only acknowledged response data
        // refreshes this additional guard against a non-reading peer.
        drain_timeout_ms: c.header_timeout_ms.max(c.body_timeout_ms)
            + c.idle_timeout_ms
            + c.max_proxy_response_timeout_ms()
            + c.write_timeout_ms,
        max_bidi_total: if c.keep_alive {
            c.keep_alive_max_requests
        } else {
            1
        },
    }
}

pub(super) fn start(
    ctx: &WorkerContext,
    state: &WorkerState,
    handler: Arc<dyn Handler>,
    tls: &QuicTlsContext,
    limits: quic::Config,
    sockets: Vec<DatagramSocket>,
) -> Server {
    let app = Http3 {
        config: Arc::clone(&state.config),
        handler,
        exchanges: state.exchanges.clone(),
        fields: state.access_fields,
    };
    Server::new(
        limits,
        tls.server_config().clone(),
        app,
        sockets,
        ctx.timers.clone(),
    )
}

impl quic::Budget for Lease {
    fn validated(&mut self) {
        self.address_validated();
    }
    fn buffer_limit(&self) -> usize {
        self.buffer_limit()
    }
    fn retain(&mut self, bytes: usize) -> bool {
        self.retain_quic(bytes)
    }
}

/// Borrowed QUIC and worker resources for one poll of a stream.
struct Turn<'a> {
    config: &'a HttpConfig,
    handler: &'a dyn Handler,
    exchanges: &'a ExchangeContext,
    fields: AccessFields,
    tls: &'a Arc<TlsHandshakeInfo>,
    control: &'a mut frame::Control,
    small_reply_credit: usize,
    buffered_reply_credit: usize,
    initial_control_bytes: usize,
    logs: &'a mut Vec<AccessLog>,
    now: Instant,
    next: Option<Instant>,
    waker: &'a Waker,
}

impl Turn<'_> {
    fn control_growth(&self) -> usize {
        self.control
            .queued_bytes()
            .saturating_sub(self.initial_control_bytes)
    }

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

// Server unidirectional stream IDs following the control stream (3).
const QPACK_ENCODER_STREAM: u64 = 7;
const QPACK_DECODER_STREAM: u64 = 11;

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
    const INCREMENTAL_BIDI_INPUT: bool = true;

    const EXTRA_UNI_STREAMS: u64 = 2;

    fn max_concurrent_bidi_streams(&self) -> usize {
        self.config.max_concurrent_streams as usize
    }

    fn migrate(&self, lease: &mut Lease, peer: std::net::SocketAddr) -> bool {
        lease.migrate_quic(peer, &self.config)
    }

    fn batch_uni(id: u64) -> bool {
        id == QPACK_DECODER_STREAM
    }

    fn take_uni(control: &mut Self::Session, id: u64) -> Vec<u8> {
        match id {
            QPACK_ENCODER_STREAM => std::mem::take(&mut control.instructions),
            QPACK_DECODER_STREAM => std::mem::take(&mut control.feedback),
            _ => unreachable!(),
        }
    }

    fn uni_credit(control: &mut Self::Session, id: u64, bytes: usize) {
        if id == QPACK_ENCODER_STREAM {
            control.encoder.set_credit(bytes);
        }
    }

    fn session_buffered(control: &Self::Session) -> usize {
        control.queued_bytes()
    }

    fn abandon_bidi(control: &mut Self::Session, id: u64) {
        control.cancel(id);
    }

    fn start(&self, control: &mut Self::Session) -> Option<Vec<u8>> {
        control.instructions.push(2);
        control.feedback.push(3);
        control.advertised_connect = self.handler.websocket_enabled(&self.config);
        Some(frame::settings(
            self.config.max_header_bytes,
            self.config.http3_qpack_blocked_streams,
            control.advertised_connect,
        ))
    }

    fn drain(_: &mut Self::Session, next_bidi: u64) -> Vec<u8> {
        frame::goaway(next_bidi)
    }

    fn shutdown(control: &mut Self::Session) {
        // A GOAWAY at the configured request limit still allows the final
        // accepted stream to open. Only worker shutdown asks it to close.
        control.shutdown = true;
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

    fn reset_uni_pending(
        control: &mut Self::Session,
        stream: &mut Self::Uni,
        mut bytes: &[u8],
    ) -> Result<(), u64> {
        stream.read_type(&mut bytes, control)?;
        Self::reset_uni(Some(stream))
    }

    fn open(&self, lease: &Lease, id: u64, now: Instant) -> Option<Self::Bidi> {
        Some(stream::Stream::new(lease.for_stream()?, id, now))
    }

    fn try_open(&self, lease: &Lease, id: u64, now: Instant) -> Poll<Option<Self::Bidi>> {
        match lease.try_for_stream(StreamAdmission::Http3) {
            Ok(stream) => Poll::Ready(stream.map(|lease| stream::Stream::new(lease, id, now))),
            Err(_) => Poll::Pending,
        }
    }

    fn wants_initial_write(&self) -> bool {
        self.config.http3_coalesce_small_responses
    }

    fn receive_blocked(stream: &Self::Bidi) -> bool {
        stream.blocked()
    }

    fn wants_write(stream: &Self::Bidi) -> bool {
        stream.wants_write()
    }

    fn take_buffered_fin(
        stream: &mut Self::Bidi,
        limit: usize,
    ) -> Option<std::collections::VecDeque<u8>> {
        let mut data = std::collections::VecDeque::new();
        stream.append_buffered_fin(&mut data, limit).then_some(data)
    }

    fn append_buffered_fin(
        stream: &mut Self::Bidi,
        data: &mut std::collections::VecDeque<u8>,
        limit: usize,
    ) -> Result<bool, u64> {
        Ok(stream.append_buffered_fin(data, limit))
    }

    fn poll(
        control: &mut Self::Session,
        stream: &mut Self::Bidi,
        input: &mut quic::Input<'_>,
        output: &mut quic::Output,
        turn: &mut quic::Context<'_, Self>,
    ) -> Result<quic::Action, u64> {
        let mut ctx = Turn {
            config: &turn.app.config,
            handler: turn.app.handler.as_ref(),
            exchanges: &turn.app.exchanges,
            fields: turn.app.fields,
            tls: turn.tls,
            initial_control_bytes: control.queued_bytes(),
            control,
            small_reply_credit: if turn.app.wants_initial_write() {
                turn.allowance
            } else {
                0
            },
            buffered_reply_credit: turn.reply_credit,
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
        } else if output.finish || (stream.sending() && !stream.duplex()) {
            quic::Action::StopReceiving
        } else {
            quic::Action::Continue
        })
    }
}
