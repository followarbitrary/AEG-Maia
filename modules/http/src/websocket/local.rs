//! Protocol-independent RFC 6455 callbacks, decoder and limits.
use super::{
    Action, Message, Session,
    frame::{self, Decoder, Event},
};
use crate::HttpConfig;
use crate::rate::Bucket;
use std::time::{Duration, Instant};

pub(crate) struct Socket {
    pub(crate) session: Box<dyn Session>,
    pub(crate) decoder: Decoder,
    frames: Bucket,
    controls: Bucket,
    // Interleaved control frames cannot reset a fragmented message's deadline.
    partial: Option<Instant>,
    pub(crate) close_deadline: Option<Instant>,
    pub(crate) turn: Turn,
}

pub(crate) enum Turn {
    Poll,
    Read,
    // A successful push may have more queued work. Give the peer a chance
    // to send before polling it again, even if the write spanned many ticks.
    ReadAfterPush,
}

impl Socket {
    pub(crate) fn new(session: Box<dyn Session>) -> Box<Self> {
        Box::new(Self {
            session,
            decoder: Decoder::default(),
            frames: Bucket::default(),
            controls: Bucket::default(),
            partial: None,
            close_deadline: None,
            turn: Turn::Poll,
        })
    }

    pub(crate) fn on_yield(&mut self) {
        // The scheduler merges concurrent wakes. An empty poll is stale
        // after a yield, but a prior push must still give the peer a turn.
        if matches!(self.turn, Turn::Read) {
            self.turn = Turn::Poll;
        }
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.decoder
            .buffered_bytes()
            .saturating_add(self.session.buffered_bytes())
    }

    pub(crate) fn deadline(&self, config: &HttpConfig, idle: Instant) -> Instant {
        if let Some(end) = self.close_deadline {
            return end.min(idle);
        }
        let Some(start) = self.partial else {
            return idle;
        };
        idle.min(config.body_deadline(start)).min(
            config
                .read_rate_deadline(start, self.decoder.message_bytes() as u64)
                .unwrap_or(idle),
        )
    }

    pub(crate) fn receive(
        &mut self,
        input: &mut &[u8],
        config: &HttpConfig,
        now: Instant,
    ) -> Result<Option<Event>, u16> {
        let event = self.decoder.read(input, config.max_body_bytes)?;
        if self.decoder.in_progress() {
            self.partial.get_or_insert(now);
        } else {
            self.partial = None;
        }
        if let Some(event) = &event {
            self.frames
                .charge(now, config.max_frames_per_sec, 1, 1008u16)?;
            if matches!(event, Event::Ping(_) | Event::Pong(_) | Event::Close(_)) {
                self.controls
                    .charge(now, config.max_control_frames_per_sec, 1, 1008u16)?;
            }
        }
        Ok(event)
    }

    pub(crate) fn on_close(&mut self, data: &[u8]) {
        let (code, reason) = match data {
            [a, b, rest @ ..] => (
                Some(u16::from_be_bytes([*a, *b])),
                std::str::from_utf8(rest).expect("validated reason"),
            ),
            _ => (None, ""),
        };
        self.session.on_close(code, reason);
    }

    pub(crate) fn send(
        &mut self,
        action: Action,
        config: &HttpConfig,
        now: Instant,
        payload: &mut Option<Vec<u8>>,
    ) -> Result<Vec<u8>, u16> {
        let (op, data) = match action {
            Action::None => return Ok(Vec::new()),
            Action::Send(Message::Text(s)) => (frame::TEXT, s.into_bytes()),
            Action::Send(Message::Binary(bytes)) => (frame::BINARY, bytes),
            Action::Ping(bytes) if bytes.len() <= 125 => (frame::PING, bytes),
            Action::Close { code, reason }
                if frame::valid_close_code(code) && code != 1010 && reason.len() <= 123 =>
            {
                let mut payload = code.to_be_bytes().to_vec();
                payload.extend_from_slice(reason.as_bytes());
                self.close_deadline =
                    Some(now + Duration::from_millis(config.idle_timeout_ms.min(5000)));
                (frame::CLOSE, payload)
            }
            _ => return Err(1011),
        };
        if op < frame::CLOSE && data.len() > config.max_body_bytes {
            return Err(1011);
        }
        if data.len() > 2048 {
            let head = frame::header(op, data.len(), 0);
            *payload = Some(data);
            return Ok(head);
        }
        Ok(frame::encode(op, &data))
    }
}
