//! Protocol boundary for the server's stream-based application API.
use crate::net::TlsHandshakeInfo;
use std::collections::VecDeque;
use std::sync::Arc;
use std::task::{Poll, Waker};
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
    /// True if the end of the current contiguous slice is the stream FIN.
    pub fn ends_stream(&self) -> bool {
        self.fin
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
    /// Stream and connection credit within the current scheduling quantum
    /// for an already buffered reply. This does not reserve any memory.
    pub reply_credit: usize,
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
            reply_credit: 0,
            next: Some(deadline),
        }
    }

    pub fn wake_at(&mut self, at: Instant) {
        self.next = Some(self.next.map_or(at, |old| old.min(at)));
    }
}

/// A worker-local application over QUIC v1. The server supports client-opened
/// bidirectional and unidirectional streams and prioritized
/// server unidirectional streams. Callback errors are application close codes.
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
    /// Allow the server to start peer bidirectional streams with a small
    /// receive window on a shared Winsock queue. Opt in only if the protocol
    /// consumes partial input without waiting for a complete message.
    const INCREMENTAL_BIDI_INPUT: bool = false;

    /// Maximum simultaneous peer-initiated bidirectional streams, 1..=1024.
    /// Read once per connection, independently of the lifetime request limit.
    fn max_concurrent_bidi_streams(&self) -> usize {
        super::DEFAULT_CONCURRENT_BIDI_STREAMS
    }

    /// Reassign the connection's admission lease after path validation.
    /// On refusal the original path and lease must remain usable.
    fn migrate(&self, _budget: &mut Self::Budget, _peer: std::net::SocketAddr) -> bool {
        true
    }

    /// Initial bytes of the optional server unidirectional stream.
    fn start(&self, _session: &mut Self::Session) -> Option<Vec<u8>> {
        None
    }
    /// Additional server streams following the initial stream (IDs 7, 11, ...).
    /// These are reliable, long-lived streams subject to peer flow control.
    const EXTRA_UNI_STREAMS: u64 = 0;
    /// Take ordered bytes for an additional stream, including any initial
    /// preface. Called on startup and after application input or output.
    fn take_uni(_session: &mut Self::Session, _id: u64) -> Vec<u8> {
        Vec::new()
    }
    /// Batch independent feedback until the end of a turn. These streams
    /// must not carry dependencies of responses and need no credit callback.
    fn batch_uni(_id: u64) -> bool {
        false
    }
    /// Remaining flow-control credit before a bidirectional callback.
    /// Applications can avoid producing data that depends on a stalled stream.
    fn uni_credit(_session: &mut Self::Session, _id: u64, _bytes: usize) {}
    /// Connection-wide application storage, including pending framing costs.
    fn session_buffered(_session: &Self::Session) -> usize {
        0
    }
    /// An incoming stream was rejected or reset before normal completion.
    fn abandon_bidi(_session: &mut Self::Session, _id: u64) {}
    /// The worker is shutting down. Unlike reaching a request count limit,
    /// this also asks long-lived streams to complete their closing handshake.
    fn shutdown(_session: &mut Self::Session) {}
    /// Final notification on the initial stream when draining begins.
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
    /// None denotes STOP_SENDING on a server unidirectional stream.
    fn reset_uni(_stream: Option<&Self::Uni>) -> Result<(), u64> {
        Ok(())
    }
    /// A peer reset can precede delivery of the buffered, contiguous prefix.
    /// Applications may inspect that prefix to identify the stream before
    /// discarding it. By default, preserve the existing reset notification.
    fn reset_uni_pending(
        _session: &mut Self::Session,
        stream: &mut Self::Uni,
        _bytes: &[u8],
    ) -> Result<(), u64> {
        Self::reset_uni(Some(stream))
    }

    /// Allocate application state for one incoming bidirectional stream.
    /// Returning None rejects only this stream, without invoking poll.
    fn open(&self, budget: &Self::Budget, id: u64, now: Instant) -> Option<Self::Bidi>;
    /// Return Pending only if no reservation ran. The transport retains
    /// the original input and retries on bounded later turns, with the
    /// original start time. The last attempt uses open directly.
    fn try_open(&self, budget: &Self::Budget, id: u64, now: Instant) -> Poll<Option<Self::Bidi>> {
        Poll::Ready(self.open(budget, id, now))
    }
    /// Request a bounded first write allowance when FIN is available, before
    /// the application has indicated that a response is ready. This early
    /// write is offered only while a separate MAX_STREAMS update is pending.
    /// Enabled applications keep the timer for isolated upload credit.
    fn wants_initial_write(&self) -> bool {
        false
    }
    /// Defer granting more receive credit while this stream waits for input
    /// from a different stream. Connection credit remains independent.
    fn receive_blocked(_stream: &Self::Bidi) -> bool {
        false
    }
    fn wants_write(stream: &Self::Bidi) -> bool;
    /// Optionally finish a short reply in the same turn as the first write.
    /// The transport may join both writes. Return the entire buffered suffix
    /// only if it fits in `limit` bytes. Never read a source or wait for I/O.
    /// On None, keep the stream ready for its normal write callback.
    fn take_buffered_fin(_stream: &mut Self::Bidi, _limit: usize) -> Option<VecDeque<u8>> {
        None
    }

    /// Append a complete suffix to an existing first write. `limit` covers
    /// only the additional bytes. On false leave the prefix and source intact.
    /// Override to write directly into the prefix's allocation.
    fn append_buffered_fin(
        stream: &mut Self::Bidi,
        data: &mut VecDeque<u8>,
        limit: usize,
    ) -> Result<bool, u64> {
        let Some(mut suffix) = Self::take_buffered_fin(stream, limit) else {
            return Ok(false);
        };
        if suffix.len() > limit {
            return Err(Self::OVERLOADED);
        }
        data.reserve_exact(Output::queued_capacity(data.len() + suffix.len()) - data.len());
        data.append(&mut suffix);
        Ok(true)
    }

    fn poll(
        session: &mut Self::Session,
        stream: &mut Self::Bidi,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64>;
}
