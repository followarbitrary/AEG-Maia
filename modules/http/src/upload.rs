//! Decoded upload handling. Protocol drivers own framing, flow control and
//! the reservations for any bytes they keep outside the request.

use crate::types::{BodyMode, HttpContext, MAX_BUFFERED_BODY_BYTES};

/// Use the driver's cached head size so a fragmented upload never walks
/// every header again. A pending exchange may outlive its upload mode.
pub(crate) fn retained_bytes(
    head_bytes: usize,
    request: Option<&HttpContext>,
    exchange_bytes: usize,
) -> usize {
    head_bytes
        .saturating_add(request.map_or(0, |ctx| ctx.body.capacity()))
        .saturating_add(exchange_bytes)
}

impl BodyMode {
    pub(crate) fn exchange_bytes(&self) -> usize {
        match self {
            Self::Exchange(exchange) => exchange.buffered_bytes(),
            _ => 0,
        }
    }

    /// Additional limit on top of the driver's framing and configured limits.
    pub(crate) fn body_limit(&self) -> usize {
        match self {
            Self::Buffer => MAX_BUFFERED_BODY_BYTES,
            _ => usize::MAX,
        }
    }

    /// The caller passes the effective limit after decoding the framing.
    /// Ask for shared capacity only on growth, as it may require a lock.
    pub(crate) fn deliver(
        &mut self,
        body: &mut Vec<u8>,
        bytes: &[u8],
        limit: usize,
        available: impl FnOnce() -> usize,
    ) -> Result<(), u16> {
        match self {
            Self::Discard => Ok(()),
            Self::Stream(sink) => sink.chunk(bytes),
            Self::Exchange(exchange) => exchange.chunk(bytes),
            Self::Buffer => {
                let len = body.len().saturating_add(bytes.len());
                if len > limit {
                    return Err(413);
                }
                if len > body.capacity() {
                    let budget = available().min(limit);
                    if len > budget {
                        return Err(503);
                    }
                    // Grow geometrically up to the limit, never reserving
                    // the entire advertised Content-Length in advance.
                    let target = body.capacity().saturating_mul(2).max(len).min(budget);
                    body.try_reserve_exact(target - body.len())
                        .map_err(|_| 503u16)?;
                }
                body.extend_from_slice(bytes);
                Ok(())
            }
        }
    }
}
