//! Protocol boundary for the server's stream-based application API.
use crate::net::TlsHandshakeInfo;
use std::collections::VecDeque;
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

/// Per-connection reservation. A worker may share one pool with other
/// connections and with the application data held on each stream.
pub trait Budget {
    /// Return any pending-address reservation once a Handshake packet
    /// verifies this path. Dropping an unvalidated lease must also refund it.
    fn validated(&mut self) {}
    /// Total available to this reservation, including its current charge.
    fn buffer_limit(&self) -> usize;
    /// Replace the charge atomically. On failure leave it unchanged.
    fn retain(&mut self, bytes: usize) -> bool;
}

/// Authenticated, contiguous bytes from one stream. The server advances
/// flow control only by the number of bytes consumed by the application.
pub struct Input<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) fin: bool,
    pub(super) known_size: bool,
}

impl<'a> Input<'a> {
    /// Wrap a contiguous fragment, optionally ending a stream.
    pub fn new(bytes: &'a [u8], fin: bool) -> Self {
        Self {
            bytes,
            fin,
            known_size: fin,
        }
    }
    pub fn available(&self) -> &[u8] {
        self.bytes
    }
    pub fn consume(&mut self, size: usize) {
        self.bytes = &self.bytes[size..];
    }
    pub fn finished(&self) -> bool {
        self.fin && self.bytes.is_empty()
    }
    /// FIN may already be known beyond an unresolved gap.
    pub fn has_final_size(&self) -> bool {
        self.known_size
    }
}

/// Ordered application bytes. The server owns offsets, peer credit, FIN
/// delivery, retransmissions and the lifetime of unacknowledged data.
#[derive(Default)]
pub struct Output {
    pub data: VecDeque<u8>,
    pub finish: bool,
}

/// Application work to perform after a stream callback.
#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Continue,
    /// Stop the receive direction but deliver pending output.
    StopReceiving,
    /// Terminate both directions and release the application state.
    Reset,
}

/// One bounded turn. Use the waker when more work is ready and wake_at
/// for an absolute application deadline. Events are returned to the caller.
pub struct Context<'a, A: Application> {
    pub app: &'a A,
    pub tls: &'a Arc<TlsHandshakeInfo>,
    pub events: &'a mut Vec<A::Event>,
    pub now: Instant,
    pub waker: &'a Waker,
    /// Suggested upper bound for the next batch of stream data. A zero
    /// allowance still permits parsing, deadlines and bounded reply headers.
    pub allowance: usize,
    pub(super) next: Option<Instant>,
}

impl<'a, A: Application> Context<'a, A> {
    /// Prepare an application turn with no write credit yet. Stream
    /// scheduling supplies the actual allowance before calling poll.
    pub fn new(
        app: &'a A,
        tls: &'a Arc<TlsHandshakeInfo>,
        events: &'a mut Vec<A::Event>,
        now: Instant,
        waker: &'a Waker,
        deadline: Instant,
    ) -> Self {
        Self {
            app,
            tls,
            events,
            now,
            waker,
            allowance: 0,
            next: Some(deadline),
        }
    }

    pub fn wake_at(&mut self, at: Instant) {
        self.next = Some(self.next.map_or(at, |old| old.min(at)));
    }
}

/// A worker-local application over QUIC v1. The server supports client-opened
/// bidirectional and unidirectional streams and an optional, prioritized
/// server unidirectional stream. Callback errors are application close codes.
/// Transport errors and TLS alerts are handled separately by the server.
pub trait Application: Sized {
    type Budget: Budget;
    type Event;
    /// Per-connection state, shared by all streams after TLS authentication.
    type Session: Default;
    type Uni: Default;
    type Bidi;

    const NO_ERROR: u64 = 0;
    const CANCELLED: u64 = 0;
    const REJECTED: u64 = 0;
    const OVERLOADED: u64 = 0;
    /// Minimum space needed to construct one application fragment.
    const MIN_WRITE: usize = 1;

    /// Initial bytes of the optional server unidirectional stream.
    fn start(&self, _session: &mut Self::Session) -> Option<Vec<u8>> {
        None
    }
    /// Final notification on that stream when draining begins.
    fn drain(_session: &mut Self::Session, _next_bidi: u64) -> Vec<u8> {
        Vec::new()
    }
    fn draining(_session: &Self::Session) -> bool {
        false
    }
    /// One event per newly observed peer stream, including one first seen
    /// in a reset or rejected before allocating application state.
    fn on_stream(&self, _session: &mut Self::Session, _now: Instant) -> Result<(), u64> {
        Ok(())
    }
    /// Received RESET_STREAM or STOP_SENDING. Local cancellations are exempt.
    fn on_reset(&self, _session: &mut Self::Session, _now: Instant) -> Result<(), u64> {
        Ok(())
    }
    /// Called before polling bidirectional streams in the same turn.
    fn receive_uni(
        _session: &mut Self::Session,
        _stream: &mut Self::Uni,
        _bytes: &[u8],
        _fin: bool,
    ) -> Result<(), u64> {
        Ok(())
    }
    /// As above, with the worker timestamp and application configuration
    /// for protocols which meter unidirectional control traffic.
    fn receive_uni_at(
        &self,
        session: &mut Self::Session,
        stream: &mut Self::Uni,
        bytes: &[u8],
        fin: bool,
        _now: Instant,
    ) -> Result<(), u64> {
        Self::receive_uni(session, stream, bytes, fin)
    }
    fn uni_buffered(_stream: &Self::Uni) -> usize {
        0
    }
    /// None denotes STOP_SENDING on the server's own unidirectional stream.
    fn reset_uni(_stream: Option<&Self::Uni>) -> Result<(), u64> {
        Ok(())
    }

    /// Allocate application state for one incoming bidirectional stream.
    /// Returning None rejects only this stream, without invoking poll.
    fn open(&self, budget: &Self::Budget, id: u64, now: Instant) -> Option<Self::Bidi>;
    /// Request a bounded first write allowance when FIN is available, before
    /// the application has indicated that a response is ready. Opting in
    /// batches earned bidi stream credit and allows this early write only
    /// while a separate MAX_STREAMS update is pending.
    fn wants_initial_write(&self) -> bool {
        false
    }
    fn wants_write(stream: &Self::Bidi) -> bool;
    fn poll(
        session: &mut Self::Session,
        stream: &mut Self::Bidi,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64>;
}
