//! Optional Request operations. Only the fixed-size session extension crosses
//! processes. The application owns any result storage and its execution model.
use super::Flow;
use std::net::SocketAddr;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum Direction {
    ToUpstream,
    ToClient,
}

/// One application callback. Timestamps use Maia's monotonic millisecond clock,
/// shared between workers of the same master. Do not use wall-clock timestamps.
pub struct Request<'a> {
    pub flow: &'a Flow,
    pub direction: Direction,
    pub state: &'a mut [u8],
    pub packet: &'a mut [u8],
    pub len: usize,
    pub now_ms: u64,
    /// Upper bound for a new operation. Carry the original, possibly earlier
    /// deadline in the extension when continuing an existing request.
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RequestAction {
    /// Publish the extension, e.g. a partial request, without sending.
    Handled,
    /// Forward immediately, with the original synchronous callback semantics.
    Forward(usize),
    /// Stage a versioned association and get the actual local send outcome.
    Send {
        slot: u32,
        len: usize,
        deadline_ms: u64,
    },
    /// Start a bounded, worker-local operation. Keep the original deadline.
    Defer { slot: u32, deadline_ms: u64 },
}

/// Reconstructed from the latest extension before accepting an operation.
/// Only changes affecting this request should change these fields.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub struct RequestVersion {
    /// Application request key (or a non-reused mapping of a longer key).
    pub key: u64,
    /// Advance on every reuse of the application request slot.
    pub incarnation: u64,
    /// Advance on changes to the request itself, including changes of phase.
    pub revision: u64,
    /// Advance on changes to any additional fields the operation depends on.
    pub dependency: u64,
}

/// Return exactly the token passed to `start_operation`. Store any result under
/// this full token. A request slot or protocol key alone can be reused.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub struct Operation {
    pub listener: SocketAddr,
    pub generation: u64,
    pub session: u64,
    pub slot: u32,
    pub version: RequestVersion,
    pub direction: Direction,
    pub deadline_ms: u64,
    pub(crate) access: u64,
    pub(crate) sequence: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SendResult {
    /// The local kernel accepted the entire datagram, including length zero.
    Sent,
    Failed,
    Expired,
    QueueFull,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CancelReason {
    Expired,
    Conflict,
    Detached,
}
