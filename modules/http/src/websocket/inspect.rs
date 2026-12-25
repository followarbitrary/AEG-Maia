//! Transparent frame validation for one direction of an upgraded proxy.
//! Forward the original bytes, including the client's exact masks. Binary
//! payloads can pass through without being copied or unmasked.

use super::frame::{self, CLOSE, Chunk, FrameReader, TEXT};
use crate::HttpConfig;
use crate::rate::Bucket;
use std::time::{Duration, Instant};

pub(crate) struct Inspector {
    masked: bool,
    reader: FrameReader,
    frames: Bucket,
    controls: Bucket,
    started: Option<Instant>,
    paused: Duration,
    text: Text,
    close: [u8; 125],
    closed: bool,
    boundary: bool,
}

impl Inspector {
    pub(crate) fn new(masked: bool) -> Self {
        Self {
            masked,
            reader: FrameReader::default(),
            frames: Bucket::default(),
            controls: Bucket::default(),
            started: None,
            paused: Duration::ZERO,
            text: Text::default(),
            close: [0; 125],
            closed: false,
            boundary: true,
        }
    }

    pub(crate) fn closed(&self) -> bool {
        self.closed
    }

    /// The end of the last accepted slice, even after a terminal error.
    /// A generated control frame must never interrupt a forwarded frame.
    pub(crate) fn at_boundary(&self) -> bool {
        self.boundary
    }

    // A slow destination must not count against the source's minimum
    // read rate. The absolute frame/message deadline still applies.
    pub(crate) fn resume(&mut self, blocked: Duration) {
        if self.started.is_some() {
            self.paused += blocked;
        }
    }

    pub(crate) fn deadline(&self, cfg: &HttpConfig, blocked: bool) -> Option<Instant> {
        let start = self.started?;
        let end = cfg.body_deadline(start);
        if blocked {
            return Some(end);
        }
        Some(
            end.min(
                cfg.read_rate_deadline(start + self.paused, self.reader.message_bytes as u64)
                    .unwrap_or(end),
            ),
        )
    }

    /// Return the prefix to forward. Discard any suffix following a Close.
    /// On error the entire current slice must be discarded and the stream ended.
    pub(crate) fn inspect(
        &mut self,
        bytes: &[u8],
        cfg: &HttpConfig,
        now: Instant,
    ) -> Result<usize, u16> {
        let mut input = bytes;
        while !input.is_empty() && !self.closed {
            self.started.get_or_insert(now);
            let Some(chunk) = self
                .reader
                .read(&mut input, self.masked, cfg.max_body_bytes)?
            else {
                break;
            };
            // Charge once when the header is complete, before relaying payload.
            if chunk.first {
                self.frames
                    .charge(now, cfg.max_frames_per_sec, 1, 1008u16)?;
                if chunk.op >= CLOSE {
                    self.controls
                        .charge(now, cfg.max_control_frames_per_sec, 1, 1008u16)?;
                }
            }
            match chunk.op {
                TEXT => self.text.feed(&chunk, self.masked)?,
                CLOSE => {
                    for (dst, byte) in self.close[chunk.offset..].iter_mut().zip(chunk.decoded()) {
                        *dst = byte;
                    }
                    if chunk.last {
                        frame::validate_close(&self.close[..chunk.offset + chunk.payload.len()])?;
                        self.closed = true;
                    }
                }
                _ => {}
            }
            // An interleaved Ping/Pong neither earns message byte credit nor
            // starts another deadline while the message is incomplete.
            if self.closed || !self.reader.in_progress() {
                self.started = None;
                self.paused = Duration::ZERO;
            }
        }
        self.boundary = self.reader.at_boundary();
        Ok(bytes.len() - input.len())
    }
}

#[derive(Default)]
struct Text {
    // Only a split Unicode scalar can survive a call.
    tail: [u8; 3],
    len: usize,
}

impl Text {
    fn feed(&mut self, chunk: &Chunk<'_>, masked: bool) -> Result<(), u16> {
        if !masked && self.len == 0 {
            self.check(chunk.payload)?;
        } else {
            let mut decoded = chunk.decoded();
            let mut buf = [0; 512];
            while decoded.len() != 0 {
                buf[..self.len].copy_from_slice(&self.tail[..self.len]);
                let end = self.len + decoded.len().min(buf.len() - self.len);
                for (dst, byte) in buf[self.len..end].iter_mut().zip(&mut decoded) {
                    *dst = byte;
                }
                self.check(&buf[..end])?;
            }
        }
        if chunk.fin && chunk.last && self.len != 0 {
            return Err(frame::INVALID_UTF8);
        }
        Ok(())
    }

    fn check(&mut self, data: &[u8]) -> Result<(), u16> {
        let tail = &data[frame::utf8_prefix(data)?..];
        self.len = tail.len();
        self.tail[..self.len].copy_from_slice(tail);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(masked: bool, first: u8, data: &[u8]) -> Vec<u8> {
        let mut out = frame::header(frame::BINARY, data.len(), data.len() + 4);
        out[0] = first;
        if masked {
            let key = [13, 27, 91, 4];
            out[1] |= 128;
            out.extend_from_slice(&key);
            out.extend(data.iter().zip(key.iter().cycle()).map(|(b, k)| b ^ k));
        } else {
            out.extend_from_slice(data);
        }
        out
    }

    #[test]
    fn both_directions_stream_split_text_and_stop_exactly_after_close() {
        let cfg = HttpConfig::default();
        let now = Instant::now();
        for masked in [true, false] {
            let mut text = "abc😀".repeat(213).into_bytes();
            text.extend_from_slice(b"\xf0\x9f");
            let mut bytes = [
                wire(masked, TEXT, &text),
                wire(masked, 0x89, b"\xff"),
                wire(masked, 0x80, b"\x98\x80"),
                wire(masked, 0x82, &[0xff; 65536]),
                wire(masked, 0x88, b"\x03\xe8bye"),
            ]
            .concat();
            let expected = bytes.len();
            bytes.extend_from_slice(b"discard");
            for size in [1, 7, 512, 4093, bytes.len()] {
                let mut inspector = Inspector::new(masked);
                let mut forwarded = 0;
                for chunk in bytes.chunks(size) {
                    forwarded += inspector.inspect(chunk, &cfg, now).unwrap();
                    assert_eq!(inspector.closed(), forwarded == expected);
                }
                assert_eq!(forwarded, expected);
                assert!(inspector.at_boundary());
                assert_eq!(inspector.deadline(&cfg, false), None);
            }
        }
    }

    #[test]
    fn enforces_mask_direction_lengths_opcodes_and_message_limits() {
        let cfg = HttpConfig {
            max_body_bytes: 2,
            ..HttpConfig::default()
        };
        let now = Instant::now();
        for masked in [true, false] {
            let mut d = Inspector::new(masked);
            assert_eq!(d.inspect(&wire(!masked, 0x81, b"x"), &cfg, now), Err(1002));
            assert!(d.at_boundary());
            let mut d = Inspector::new(masked);
            let first = wire(masked, TEXT, b"ok");
            assert_eq!(d.inspect(&first, &cfg, now), Ok(first.len()));
            assert!(d.at_boundary());
            assert_eq!(d.inspect(&wire(masked, 0x80, b"x"), &cfg, now), Err(1009));
        }
        for bytes in [
            &b"\xc1\0"[..],
            b"\x83\0",
            b"\x09\0",
            b"\x80\0",
            b"\x02\0\x81\0",
            b"\x82\x7e\0\x01",
            b"\x82\x7f\x80\0\0\0\0\0\0\0",
        ] {
            assert_eq!(Inspector::new(false).inspect(bytes, &cfg, now), Err(1002));
        }
    }

    #[test]
    fn checks_utf8_and_close_reasons_across_slices() {
        let cfg = HttpConfig::default();
        let now = Instant::now();
        for masked in [true, false] {
            for (opcode, payload, code) in [
                (0x81, &b"\xf0\x9f"[..], 1007),
                (0x81, b"\xed\xa0", 1007),
                (0x88, b"\x03\xe8\xff", 1007),
                (0x88, b"\x03\xee", 1002),
            ] {
                let bytes = wire(masked, opcode, payload);
                let mut d = Inspector::new(masked);
                let (last, prefix) = bytes.split_last().unwrap();
                assert_eq!(d.inspect(prefix, &cfg, now), Ok(prefix.len()));
                assert!(!d.at_boundary());
                assert_eq!(d.inspect(&[*last], &cfg, now), Err(code));
                assert!(!d.at_boundary());
                assert!(!d.closed());
            }
        }
    }

    #[test]
    fn interleaved_controls_never_extend_message_deadlines() {
        let mut cfg = HttpConfig {
            min_read_bytes_per_sec: 10,
            min_read_grace_ms: 20,
            body_timeout_ms: 500,
            ..HttpConfig::default()
        };
        let now = Instant::now();
        let later = now + Duration::from_millis(10);
        let mut d = Inspector::new(false);
        assert_eq!(d.inspect(b"\x01", &cfg, now), Ok(1));
        assert!(!d.at_boundary());
        assert_eq!(d.deadline(&cfg, false), cfg.read_rate_deadline(now, 0));
        assert_eq!(d.inspect(b"\x03abc", &cfg, later), Ok(4));
        assert!(d.at_boundary());
        assert_eq!(d.inspect(b"\x89\x04ping", &cfg, later), Ok(6));
        assert_eq!(d.deadline(&cfg, false), cfg.read_rate_deadline(now, 3));
        cfg.min_read_bytes_per_sec = 0;
        assert_eq!(d.deadline(&cfg, false), Some(cfg.body_deadline(now)));
        assert_eq!(d.inspect(b"\x80\0", &cfg, later), Ok(2));
        assert_eq!(d.deadline(&cfg, false), None);
    }

    #[test]
    fn destination_backpressure_pauses_only_the_minimum_read_rate() {
        let cfg = HttpConfig {
            min_read_bytes_per_sec: 100,
            min_read_grace_ms: 20,
            body_timeout_ms: 500,
            ..HttpConfig::default()
        };
        let now = Instant::now();
        let mut d = Inspector::new(false);
        assert_eq!(d.inspect(b"\x81", &cfg, now), Ok(1));
        assert_eq!(d.deadline(&cfg, true), Some(cfg.body_deadline(now)));
        let blocked = Duration::from_millis(120);
        d.resume(blocked);
        assert_eq!(
            d.deadline(&cfg, false),
            cfg.read_rate_deadline(now + blocked, 0)
        );
        assert_eq!(d.inspect(b"\x00\x81", &cfg, now + blocked), Ok(2));
        assert_eq!(
            d.deadline(&cfg, false),
            cfg.read_rate_deadline(now + blocked, 0)
        );
        d.resume(Duration::from_millis(490));
        assert_eq!(
            d.deadline(&cfg, false),
            Some(cfg.body_deadline(now + blocked))
        );
    }

    #[test]
    fn rate_limits_count_frames_once_across_splits() {
        let cfg = HttpConfig {
            max_frames_per_sec: 2,
            max_control_frames_per_sec: 1,
            ..HttpConfig::default()
        };
        let now = Instant::now();
        let mut d = Inspector::new(false);
        for byte in b"\x89\x03abc\x82\x01x" {
            assert_eq!(d.inspect(&[*byte], &cfg, now), Ok(1));
        }
        assert_eq!(d.inspect(b"\x82\0", &cfg, now), Err(1008));
        let mut d = Inspector::new(false);
        let later = now + Duration::from_secs(1);
        assert_eq!(d.inspect(b"\x89\0", &cfg, now), Ok(2));
        assert_eq!(d.inspect(b"\x89\0", &cfg, later), Ok(2));
        assert_eq!(d.inspect(b"\x8a\0", &cfg, later), Err(1008));
    }
}
