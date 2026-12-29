//! After a successful early response, the original request parser still owns
//! the framing boundary. Never admit another request or emit a second status.
use super::*;

pub(super) struct Upload {
    // The last validated batch starts a fixed flush deadline. Response
    // progress must not refresh it while the upstream writer is blocked.
    pub(super) complete: Option<(Box<dyn Exchange>, Instant)>,
    pub(super) receiving: bool,
}

impl State {
    pub(super) fn cancel_upload(&mut self) {
        let Some(upload) = self.duplex.take() else {
            return;
        };
        self.paused = None;
        self.wake_at = None;
        if upload.complete.is_none() {
            // The parser still owns the writer until the framing boundary.
            // A partial upload always closes after this response.
            self.parser.reset();
            self.input = Vec::new();
            self.input_start = 0;
            self.request_started = None;
            self.body_started = None;
        }
    }

    pub(super) fn drive_upload<S: ClientIo>(
        &mut self,
        stream: &mut S,
        limits: ParseLimits,
        buffer_limit: usize,
        now: Instant,
        io_left: &mut usize,
        attempts_left: &mut usize,
    ) -> bool {
        let mut budget = (*io_left).min(IO_BUDGET / 2);
        let mut attempts = (*attempts_left).min(IO_ATTEMPT_BUDGET / 2);
        loop {
            let upload = self.duplex.as_mut().expect("active upload");
            upload.receiving = false;
            let complete = upload.complete.is_some();
            let writer = match &mut upload.complete {
                Some((writer, _)) => writer.as_mut(),
                None => self.parser.exchange().expect("open upload"),
            };
            let (Some(worker), Some(waker)) = (&self.exchanges, &self.waker) else {
                return false;
            };
            let progress = match writer.poll(worker, waker, complete) {
                Ok(ExchangePoll::Receive) if complete => {
                    self.duplex = None;
                    self.paused = None;
                    return true;
                }
                Ok(poll) => poll.advance(writer, complete, &mut self.paused, now),
                Err(_) => return false,
            };
            if self.retained_bytes() > buffer_limit {
                return false;
            }
            match progress {
                Ok(Progress::Wait(at)) => {
                    self.wake_at = at;
                    return true;
                }
                Ok(Progress::Yield) => {
                    self.yielded = true;
                    return true;
                }
                Ok(Progress::Receive(pause)) => {
                    if let (Some(start), Some(elapsed)) = (&mut self.body_started, pause) {
                        *start += elapsed;
                    }
                }
                _ => return false,
            }
            if budget == 0 || attempts == 0 {
                self.yielded = true;
                return true;
            }
            let available = buffer_limit
                .saturating_sub(self.retained_bytes())
                .saturating_add(self.input.capacity());
            // The parser holds the wire while the writer absorbs a decoded
            // batch. Split the space between them and allow new chunk framing.
            let room = available.saturating_sub(self.input.len());
            let batch = (room.saturating_sub(CHUNK_OVERHEAD) / 2).max(1);
            let limit = budget.min(READ_CHUNK).min(room).min(batch);
            if limit == 0 {
                return false;
            }
            attempts -= 1;
            *attempts_left -= 1;
            let mut buf = [0; READ_CHUNK];
            let n = match stream.read(&mut buf[..limit]) {
                Ok(0) => return false,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.duplex.as_mut().unwrap().receiving = true;
                    return true;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            };
            budget -= n;
            *io_left -= n;
            self.last_read = now;
            if !self.append(&buf[..n], available, self.input.len() + n) {
                return false;
            }
            match self
                .parser
                .parse_at(&mut self.input, &mut self.input_start, limits, |_, _| {
                    unreachable!("already admitted")
                }) {
                Err(_) => return false,
                Ok(None) => {}
                Ok(Some(_)) => {
                    let BodyMode::Exchange(writer) = self.parser.take_body_mode() else {
                        return false;
                    };
                    self.duplex.as_mut().unwrap().complete = Some((writer, now));
                    self.parser.reset();
                    self.input = Vec::new();
                    self.input_start = 0;
                    self.body_started = None;
                    self.request_started = None;
                }
            }
            if self.retained_bytes() > buffer_limit {
                // A split chunk can change framing overhead or leave spare
                // wire capacity after parsing. Reclaim it before aborting.
                self.input.shrink_to_fit();
                if self.retained_bytes() > buffer_limit {
                    return false;
                }
            }
        }
    }
}
