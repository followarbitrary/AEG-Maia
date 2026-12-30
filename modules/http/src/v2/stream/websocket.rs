//! RFC 8441 maps a WebSocket to one HTTP/2 stream. Keep the same stream
//! waker, receive-credit accounting and lease across the 200 response.

use super::{CHUNK, Incoming, Lease, Opened, Turn, WebSocket, extended, frame};
use crate::Header;

impl Incoming {
    pub(super) fn open(
        &mut self,
        turn: &Turn<'_>,
        lease: &mut Lease,
        draining: bool,
    ) -> Result<Opened, u16> {
        let result = self.opening.as_mut().expect("opening CONNECT").poll(
            self.context.as_ref().expect("admitted CONNECT"),
            turn.worker,
            turn.waker,
            turn.config,
            turn.now,
            draining,
        )?;
        if matches!(result, Opened::Pending) {
            self.charge(lease)?;
        }
        Ok(result)
    }

    pub(super) fn switch(
        &mut self,
        headers: Vec<Header>,
        socket: Box<extended::Socket>,
        turn: &mut Turn<'_>,
        lease: &mut Lease,
        encode: impl FnOnce(crate::fields::ResponseFields<'_>),
    ) -> Result<WebSocket, u16> {
        let ctx = self.context.as_ref().expect("admitted CONNECT");
        let (fields, _) = crate::fields::response(
            200,
            headers,
            crate::fields::ResponseMode::WebSocket,
            ctx.into(),
        )
        .map_err(|_| crate::response::invalid_response(socket.is_proxy()))?;
        let ws = WebSocket {
            socket,
            data: std::mem::take(&mut self.data),
            waiting_window: false,
        };
        if !ws.charge(lease) {
            return Err(503);
        }
        encode(fields);
        self.log(turn, lease, 200);
        Ok(ws)
    }
}

impl WebSocket {
    pub(super) fn charge(&self, lease: &mut Lease) -> bool {
        lease.retain(
            self.data
                .capacity()
                .saturating_add(self.socket.buffered_bytes()),
        )
    }

    pub(super) fn enqueue(&mut self, bytes: &[u8], lease: &mut Lease) -> Result<(), u32> {
        let old = self.data.len();
        let capacity = self.data.capacity();
        self.data.extend(bytes);
        if self.data.capacity() != capacity && !self.charge(lease) {
            self.data.shrink_to_fit();
            if !self.charge(lease) {
                // Session::discard will return the previous DATA credit.
                self.data.truncate(old);
                return Err(frame::ENHANCE_YOUR_CALM);
            }
        }
        Ok(())
    }

    pub(super) fn drive(
        &mut self,
        turn: &Turn<'_>,
        ended: bool,
        draining: bool,
        capacity: usize,
    ) -> extended::Step {
        let (front, _) = self.data.as_slices();
        let input = &front[..CHUNK.min(front.len())];
        let step = self.socket.drive(
            input,
            ended && input.len() == self.data.len(),
            capacity,
            extended::Turn {
                cfg: turn.config,
                now: turn.now,
                waker: turn.waker,
                draining,
            },
        );
        debug_assert!(step.consumed <= input.len() && step.output.len() <= capacity);
        self.data.drain(..step.consumed);
        if self.data.capacity() > self.data.len().saturating_mul(2) {
            self.data.shrink_to_fit();
        }
        // Poll until stalled, even with no send credit. A later DATA frame
        // or socket wake can promote this sender back to the regular queue.
        self.waiting_window = capacity == 0 && step.consumed == 0 && self.socket.wants_write();
        step
    }
}
