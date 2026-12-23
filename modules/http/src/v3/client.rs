//! One outbound extended CONNECT on a dedicated QUIC connection. The
//! transport supplies stream credit, UDP readiness, loss timers and ALPN.
//! Keep control streams live even when downstream DATA is backpressured.

use super::frame::{
    self, Control, UniStream,
    upstream::{self, LIMITS, Reply, Response},
};
use crate::fields::Field;
use crate::reverse_proxy::multiplexed::Transport;
use aeg_maia::net::quic;
use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Write};
use std::task::Waker;
use std::time::Instant;

const REQUEST: u64 = 0;
const CONTROL: u64 = 2;
const BLOCKED: ErrorKind = ErrorKind::WouldBlock;
const INVALID: ErrorKind = ErrorKind::InvalidData;

pub(crate) struct Client {
    connection: quic::Client,
    waker: Waker,
    control: Control,
    peer: Vec<(u64, UniStream)>,
    control_open: bool,
    request_open: bool,
    preface: VecDeque<u8>,
    request_size: u64,
    started: bool,
    output: VecDeque<u8>,
    response: Response,
    local_end: bool,
}

impl Client {
    pub(crate) fn new(
        mut connection: quic::Client,
        request: Vec<Field>,
        waker: &Waker,
    ) -> io::Result<Self> {
        let fields: Vec<_> = request
            .iter()
            .map(|(name, value)| (name.as_ref(), value.as_slice()))
            .collect();
        let size = fields
            .iter()
            .map(|(n, v)| 32 + n.len() + v.len())
            .sum::<usize>();
        if fields.is_empty() || size > 64 * 1024 {
            return Err(INVALID.into());
        }
        connection.drive()?;
        Ok(Self {
            connection,
            waker: waker.clone(),
            control: Control::upstream(),
            peer: Vec::new(),
            control_open: false,
            request_open: false,
            preface: upstream::preface().into(),
            request_size: size as u64,
            started: false,
            output: frame::headers(&fields).into(),
            response: Response::default(),
            local_end: false,
        })
    }

    /// The QUIC client bounds the total number of peer streams. Each gets
    /// a bounded share even if an unknown extension stream never goes idle.
    fn controls(&mut self) -> io::Result<()> {
        if self.connection.stopped(CONTROL) {
            return Err(INVALID.into());
        }
        let now = Instant::now();
        loop {
            match self.connection.accept_uni() {
                Ok(id) => self.peer.push((id, UniStream::default())),
                Err(e) if e.kind() == BLOCKED => break,
                Err(e) => return Err(e),
            }
        }
        let mut scratch = [0; 4096];
        for (id, stream) in &mut self.peer {
            for i in 0..4 {
                let n = match self.connection.read(*id, &mut scratch) {
                    Err(e) if e.kind() == BLOCKED => break,
                    result => result?,
                };
                stream
                    .feed_at(&scratch[..n], n == 0, &mut self.control, &LIMITS, now)
                    .map_err(|_| INVALID)?;
                if n == 0 {
                    break;
                }
                if i == 3 {
                    self.waker.wake_by_ref();
                }
            }
        }
        Ok(())
    }

    fn handshake(&mut self) -> io::Result<Vec<Field>> {
        if !self.response.awaiting_head() {
            return Err(INVALID.into());
        }
        if !self.control_open {
            if self.connection.open(false)? != CONTROL {
                return Err(INVALID.into());
            }
            self.control_open = true;
        }
        if !self.preface.is_empty() {
            send(
                &mut self.preface,
                |bytes| self.connection.write(CONTROL, bytes),
                &self.waker,
            )?;
        }
        self.controls()?;
        if !self.control.ready(self.started, self.request_size)? || !self.preface.is_empty() {
            return Err(BLOCKED.into());
        }
        if !self.request_open {
            if self.connection.open(true)? != REQUEST {
                return Err(INVALID.into());
            }
            self.request_open = true;
        }
        if !self.output.is_empty() {
            self.started |= send(
                &mut self.output,
                |bytes| self.connection.write(REQUEST, bytes),
                &self.waker,
            )?;
            if !self.output.is_empty() {
                return Err(BLOCKED.into());
            }
            self.output = VecDeque::new();
        }
        let Reply::Head(head) = self.receive(&mut [])? else {
            return Err(INVALID.into());
        };
        if !self.response.established() {
            // A refusal returns the stream to normal HTTP semantics. The
            // peer may have already cancelled the request via STOP_SENDING.
            self.finish_request()?;
        }
        Ok(head)
    }

    fn receive(&mut self, output: &mut [u8]) -> io::Result<Reply> {
        self.response.receive(
            &mut self.control,
            |bytes| self.connection.read(REQUEST, bytes),
            output,
            &self.waker,
        )
    }

    fn finish_request(&mut self) -> io::Result<()> {
        if !self.local_end && !self.connection.stopped(REQUEST) {
            match self.connection.finish(REQUEST) {
                Err(e) if e.kind() == BLOCKED => return Ok(()),
                result => result?,
            }
            self.local_end = true;
        }
        Ok(())
    }

    fn send_data(&mut self) -> io::Result<()> {
        if self.response.established() && !self.output.is_empty() {
            send(
                &mut self.output,
                |bytes| self.connection.write(REQUEST, bytes),
                &self.waker,
            )?;
        }
        Ok(())
    }
}

/// One bounded write. Preserve even a partially emitted frame prefix, and
/// only self-wake on progress: transport credit events resume blocked writes.
fn send(
    pending: &mut VecDeque<u8>,
    mut write: impl FnMut(&[u8]) -> io::Result<usize>,
    waker: &Waker,
) -> io::Result<bool> {
    match write(pending.as_slices().0) {
        Ok(0) => Err(ErrorKind::WriteZero.into()),
        Ok(n) => {
            if n == pending.len() {
                // Reset the ring's start so the next DATA frame is contiguous.
                pending.clear();
            } else {
                pending.drain(..n);
                waker.wake_by_ref();
            }
            Ok(true)
        }
        Err(e) if e.kind() == BLOCKED => Ok(false),
        Err(e) => Err(e),
    }
}

impl Transport for Client {
    fn poll_head(&mut self) -> io::Result<Option<Vec<Field>>> {
        if !self.connection.drive()? {
            return Ok(None);
        }
        let result = self.handshake();
        self.connection.drive()?;
        match result {
            Err(e) if e.kind() == BLOCKED => Ok(None),
            result => result.map(Some),
        }
    }

    fn drive(&mut self) -> io::Result<()> {
        if !self.connection.drive()? {
            return Ok(());
        }
        self.controls()?;
        self.control.ready(self.started, self.request_size)?;
        if !self.response.awaiting_head() && !self.response.established() {
            self.finish_request()?;
        }
        self.send_data()?;
        self.connection.drive()?;
        Ok(())
    }

    fn interest(&mut self, _: bool, _: bool) {
        // UDP stays readable for ACKs and control traffic. DATA credit is
        // released only on application reads, with one bounded read-ahead.
    }

    fn shutdown(&mut self) -> io::Result<()> {
        self.drive()?;
        if !self.output.is_empty() {
            return Err(BLOCKED.into());
        }
        self.finish_request()?;
        self.connection.drive()?;
        if self.connection.stopped(REQUEST) {
            return Err(ErrorKind::BrokenPipe.into());
        }
        if !self.connection.flushed(REQUEST) {
            return Err(BLOCKED.into());
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        size_of::<Self>()
            + self.connection.buffered_bytes()
            + self.control.buffered_bytes()
            + self.peer.capacity() * size_of::<(u64, UniStream)>()
            + self
                .peer
                .iter()
                .map(|(_, stream)| stream.buffered_bytes())
                .sum::<usize>()
            + self.preface.capacity()
            + self.output.capacity()
            + self.response.buffered_bytes()
    }

    fn deadline(&self) -> Option<Instant> {
        self.connection.deadline()
    }

    fn started(&self) -> bool {
        self.started
    }
}

impl Read for Client {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let reply = self.receive(bytes);
        self.connection.drive()?;
        match reply? {
            Reply::Data(n) => Ok(n),
            Reply::Head(_) => Err(INVALID.into()),
        }
    }
}

impl Write for Client {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if !self.response.established() || self.local_end {
            return Err(ErrorKind::BrokenPipe.into());
        }
        self.flush()?;
        let n = bytes.len().min(frame::DATA_BATCH);
        frame::append_data(&mut self.output, &bytes[..n]);
        self.send_data()?;
        self.connection.drive()?;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.output.is_empty() {
            self.send_data()?;
            self.connection.drive()?;
        }
        if !self.output.is_empty() {
            return Err(BLOCKED.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn short_writes_resume_even_inside_a_data_prefix_without_spinning_on_block() {
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let payload = [0xaa; 130];
        let mut pending = VecDeque::new();
        let mut wire = Vec::new();
        for limit in [1, 2, 3, 16] {
            frame::append_data(&mut pending, &payload);
            let before = count.0.load(Ordering::Relaxed);
            assert!(!send(&mut pending, |_| Err(BLOCKED.into()), &waker).unwrap());
            assert_eq!(count.0.load(Ordering::Relaxed), before);
            assert!(send(&mut pending, |b| wire.write(&b[..limit]), &waker).unwrap());
            assert_eq!(count.0.load(Ordering::Relaxed), before + 1);
            assert!(send(&mut pending, |b| wire.write(b), &waker).unwrap());
            assert!(pending.is_empty());
            assert_eq!(count.0.load(Ordering::Relaxed), before + 1);
            assert_eq!(wire, frame::data(&payload));
            wire.clear();
        }
    }

    #[test]
    fn bounded_skips_reschedule_buffered_frames_before_parking_for_peer_data() {
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let mut response = Response::default();
        let mut control = Control::upstream();
        let wire = [
            [0x21, 0].repeat(32),
            frame::headers(&[(b":status", b"200")]),
        ]
        .concat();
        let mut input = wire.as_slice();
        let mut read = |b: &mut [u8]| {
            if input.is_empty() {
                Err(BLOCKED.into())
            } else {
                input.read(b)
            }
        };
        assert_eq!(
            response
                .receive(&mut control, &mut read, &mut [], &waker)
                .unwrap_err()
                .kind(),
            BLOCKED
        );
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(matches!(
            response.receive(&mut control, &mut read, &mut [], &waker),
            Ok(Reply::Head(_))
        ));
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
    }
}
