//! Outbound HTTP and extended CONNECT on one worker-owned HTTP/3 connection.
//! UDP readiness, control streams and timers outlive any individual stream.
//! Each stream owns its framing, bounded read-ahead and pending write.

use super::frame::{
    self, Control, UniStream,
    upstream::{self, LIMITS, Reply, Response},
};
use crate::fields::Field;
use crate::reverse_proxy::multiplexed::{Multiplexer, RequestFields, request_section_size};
use aeg_maia::net::quic;
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::task::Waker;
use std::time::Instant;

#[cfg(test)]
mod tests;

const CONTROL: u64 = 2;
const H3_REQUEST_CANCELLED: u64 = 0x10c;
const BLOCKED: ErrorKind = ErrorKind::WouldBlock;
const INVALID: ErrorKind = ErrorKind::InvalidData;

pub(crate) struct Client {
    connection: quic::Client,
    waker: Waker,
    control: Control,
    peer: Vec<(u64, UniStream)>,
    control_open: bool,
    preface: VecDeque<u8>,
    first_opened: bool,
    // Local bidirectional IDs always increase. Preserve this order so
    // event routing can use binary search without a second allocation.
    streams: Vec<Stream>,
    stream_bytes: usize,
    failure: Option<ErrorKind>,
}

struct Stream {
    id: u64,
    waker: Waker,
    request_size: u64,
    started: bool,
    output: VecDeque<u8>,
    response: Response,
    ending: bool,
    local_end: bool,
    failure: Option<ErrorKind>,
}

impl Stream {
    fn new(fields: RequestFields<'_>, waker: &Waker) -> io::Result<Self> {
        let size = request_section_size(fields)?;
        Ok(Self {
            id: 0,
            waker: waker.clone(),
            request_size: size as u64,
            started: false,
            output: frame::headers(fields).into(),
            response: Response::new(fields.iter().any(|(name, _)| *name == b":protocol")),
            ending: false,
            local_end: false,
            failure: None,
        })
    }

    fn buffered_bytes(&self) -> usize {
        self.output.capacity() + self.response.buffered_bytes()
    }

    /// A server GOAWAY names the first request it will not process. Older
    /// in-flight requests continue, but no new request may start.
    fn goaway(&mut self, cutoff: u64) -> bool {
        if self.failure.is_some() || (self.started && self.id < cutoff) {
            return false;
        }
        self.failure = Some(ErrorKind::ConnectionAborted);
        self.waker.wake_by_ref();
        true
    }

    fn receive(
        &mut self,
        connection: &mut quic::Client,
        control: &mut Control,
        output: &mut [u8],
    ) -> io::Result<Reply> {
        self.response.receive(
            control,
            |bytes| connection.read(self.id, bytes),
            output,
            &self.waker,
        )
    }

    fn finish_request(&mut self, connection: &mut quic::Client) -> io::Result<()> {
        if !self.local_end && !connection.stopped(self.id) && connection.peer_close_code().is_none()
        {
            connection.finish(self.id)?;
            self.local_end = true;
        }
        Ok(())
    }

    // A server can stop an upload before the final response reaches us.
    // The transport wakes the stream on STOP_SENDING and on response data.
    // Keep polling the receive half instead of cancelling both directions.
    fn upload_stopped(&self, connection: &quic::Client) -> bool {
        !self.response.extended
            && self.started
            && (connection.stopped(self.id) || connection.peer_close_code().is_some())
    }

    fn head(
        &mut self,
        connection: &mut quic::Client,
        control: &mut Control,
        end_request: bool,
    ) -> io::Result<Vec<Field>> {
        if !self.response.awaiting_head() {
            return Err(INVALID.into());
        }
        self.ending |= end_request;
        if !self.output.is_empty() && !self.upload_stopped(connection) {
            self.started |= send(
                &mut self.output,
                |bytes| connection.write(self.id, bytes),
                &self.waker,
            )?;
            // Blocked DATA must not hide an early final response. For
            // CONNECT, only HEADERS can be pending at this point.
            if !self.started || (self.response.extended && !self.output.is_empty()) {
                return Err(BLOCKED.into());
            }
            if self.output.is_empty()
                && self.output.capacity() > frame::data_size(frame::DATA_BATCH)
            {
                self.output = VecDeque::new();
            }
        }
        if self.ending && self.output.is_empty() {
            self.finish_request(connection)?;
        }
        let Reply::Head(head) = self.receive(connection, control, &mut [])? else {
            return Err(INVALID.into());
        };
        // The origin may reply in the middle of any request frame. Retain
        // its remainder until the writer resumes or the stream is cancelled.
        if self.output.is_empty() {
            self.output = VecDeque::new();
        }
        if self.response.extended && !self.response.established() {
            // A refusal ends the request side. STOP_SENDING need not prevent
            // us from reading its response body through FIN.
            self.finish_request(connection)?;
        }
        Ok(head)
    }

    fn flush(&mut self, connection: &mut quic::Client) -> io::Result<()> {
        if !self.started || self.upload_stopped(connection) {
            return Err(BLOCKED.into());
        }
        if !self.output.is_empty() {
            if !self.response.can_send_data() {
                return Err(INVALID.into());
            }
            send(
                &mut self.output,
                |b| connection.write(self.id, b),
                &self.waker,
            )?;
        }
        if !self.output.is_empty() {
            return Err(BLOCKED.into());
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

impl Client {
    pub(crate) fn new(mut connection: quic::Client, waker: &Waker) -> io::Result<Self> {
        connection.drive()?;
        let stream_limit = connection.stream_limit();
        Ok(Self {
            connection,
            waker: waker.clone(),
            control: Control::upstream(),
            peer: Vec::new(),
            control_open: false,
            preface: upstream::preface().into(),
            first_opened: false,
            // Reserving the bounded slot array up front keeps its accounting
            // stable if admission rolls back a later stream allocation.
            streams: Vec::with_capacity(stream_limit),
            stream_bytes: 0,
            failure: None,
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

    // The origin can send H3_NO_ERROR immediately after the transport
    // ACKs its final DATA, before the tunnel has read the WebSocket Close.
    // Drain that buffered data. A missing FIN still fails the stream.
    fn drive_transport(&mut self) -> io::Result<bool> {
        const NO_ERROR: u64 = <super::Http3 as quic::Application>::NO_ERROR;
        if self.connection.peer_close_code() == Some(NO_ERROR) {
            return Ok(false);
        }
        let streams = &self.streams;
        let result = self.connection.drive_with_streams(|id| {
            if let Ok(index) = streams.binary_search_by_key(&id, |s| s.id) {
                streams[index].waker.wake_by_ref();
            }
        });
        if self.first_opened && self.connection.peer_close_code() == Some(NO_ERROR) {
            // Every remaining receive half can now drain through FIN.
            for stream in streams {
                stream.waker.wake_by_ref();
            }
            return Ok(false);
        }
        result
    }

    fn service(&mut self) -> io::Result<()> {
        if !self.drive_transport()? {
            return Ok(());
        }
        if !self.control_open {
            match self.connection.open(false) {
                Ok(CONTROL) => self.control_open = true,
                Ok(_) => return Err(INVALID.into()),
                Err(e) if e.kind() == BLOCKED => {}
                Err(e) => return Err(e),
            }
        }
        if self.control_open && !self.preface.is_empty() {
            send(
                &mut self.preface,
                |bytes| self.connection.write(CONTROL, bytes),
                &self.waker,
            )?;
        }
        let previous = self.control.goaway;
        self.controls()?;
        if let Some(cutoff) = self.control.goaway.filter(|&id| Some(id) != previous) {
            for stream in &mut self.streams {
                if stream.goaway(cutoff) {
                    self.connection.cancel(stream.id, H3_REQUEST_CANCELLED);
                }
            }
        }
        self.drive_transport()?;
        Ok(())
    }

    fn fail(&mut self, error: &io::Error) {
        if self.failure.is_none() {
            self.failure = Some(error.kind());
            self.waker.wake_by_ref();
        }
    }

    /// Failures from the UDP/QUIC driver are shared. A malformed response,
    /// reset or stopped request only terminates its own stream.
    fn stream_io<T>(
        &mut self,
        id: u64,
        op: impl FnOnce(&mut Stream, &mut quic::Client, &mut Control) -> io::Result<T>,
    ) -> io::Result<T> {
        let index = self
            .streams
            .binary_search_by_key(&id, |s| s.id)
            .map_err(|_| INVALID)?;
        let stream = &mut self.streams[index];
        if let Some(kind) = self.failure.or(stream.failure) {
            return Err(kind.into());
        }
        let before = stream.buffered_bytes();
        let result = op(stream, &mut self.connection, &mut self.control);
        self.stream_bytes = self.stream_bytes - before + stream.buffered_bytes();
        if let Err(error) = &result {
            if !matches!(error.kind(), BLOCKED | ErrorKind::Interrupted) {
                stream.failure = Some(error.kind());
                self.connection.cancel(id, H3_REQUEST_CANCELLED);
            }
        }
        self.drive_transport().inspect_err(|e| self.fail(e))?;
        result
    }
}

impl Multiplexer for Client {
    fn open(&mut self, request: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>> {
        if !self.reusable() || self.streams.len() >= self.connection.stream_limit() {
            return Ok(None);
        }
        let mut stream = Stream::new(request, waker)?;
        if self.first_opened {
            // A peer without extended CONNECT can still serve ordinary
            // requests. Skip it for tunnels without retiring the connection.
            if !matches!(
                self.control
                    .ready(stream.request_size, stream.response.extended),
                Ok(true)
            ) {
                return Ok(None);
            }
            // Pool checkout has driven pending GOAWAY and MAX_STREAMS.
            // A temporary shortage of peer credit is not retirement.
            stream.id = match self.connection.open(true) {
                Err(e) if e.kind() == BLOCKED => return Ok(None),
                result => result?,
            };
        } else if !self.streams.is_empty() {
            return Ok(None);
        }
        // The very first request reserves ID 0 during TLS and SETTINGS.
        let id = stream.id;
        self.stream_bytes += stream.buffered_bytes();
        self.streams.push(stream);
        Ok(Some(id))
    }

    fn reusable(&self) -> bool {
        self.failure.is_none() && self.control.accepting() && self.connection.reusable()
    }

    fn release(&mut self, id: u64) {
        let Ok(index) = self.streams.binary_search_by_key(&id, |s| s.id) else {
            return;
        };
        let stream = self.streams.remove(index);
        self.stream_bytes -= stream.buffered_bytes();
        if stream.local_end && stream.output.is_empty() && stream.failure.is_none() {
            self.connection.release(id);
        } else {
            self.connection.cancel(id, H3_REQUEST_CANCELLED);
        }
    }

    fn poll_head(&mut self, id: u64, end_request: bool) -> io::Result<Option<Vec<Field>>> {
        self.drive()?;
        let index = self
            .streams
            .binary_search_by_key(&id, |s| s.id)
            .map_err(|_| INVALID)?;
        let stream = &self.streams[index];
        if let Some(kind) = stream.failure {
            return Err(kind.into());
        }
        if !self
            .control
            .ready(stream.request_size, stream.response.extended)?
            || !self.preface.is_empty()
        {
            return Ok(None);
        }
        if !self.first_opened {
            match self.connection.open(true) {
                Ok(0) => self.first_opened = true,
                Ok(_) => return Err(INVALID.into()),
                Err(e) if e.kind() == BLOCKED => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        match self.stream_io(id, |stream, conn, control| {
            stream.head(conn, control, end_request)
        }) {
            Err(e) if e.kind() == BLOCKED => Ok(None),
            result => result.map(Some),
        }
    }

    fn drive(&mut self) -> io::Result<()> {
        if let Some(kind) = self.failure {
            return Err(kind.into());
        }
        self.service().inspect_err(|e| self.fail(e))
    }

    fn interest(&mut self, _id: u64, _read: bool, _write: bool) {
        // Keep UDP readable for ACKs and control traffic. Only read() can
        // release a given stream's receive credit, including its read-ahead.
    }

    fn shutdown(&mut self, id: u64) -> io::Result<()> {
        self.drive()?;
        self.stream_io(id, |stream, connection, _| {
            stream.flush(connection)?;
            stream.finish_request(connection)?;
            // Ordinary requests read the response while QUIC takes care of
            // retransmissions and ACKs. release() preserves a pending FIN.
            if !stream.response.extended {
                return Ok(());
            }
            if connection.stopped(id) {
                return Err(ErrorKind::BrokenPipe.into());
            }
            if connection.peer_close_code().is_some() {
                return Err(ErrorKind::NotConnected.into());
            }
            if !connection.flushed(id) {
                return Err(BLOCKED.into());
            }
            Ok(())
        })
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
            + self.streams.capacity() * size_of::<Stream>()
            + self.stream_bytes
    }

    fn deadline(&self) -> Option<Instant> {
        self.connection.deadline()
    }

    fn started(&self, id: u64) -> bool {
        self.streams
            .binary_search_by_key(&id, |s| s.id)
            .is_ok_and(|index| self.streams[index].started)
    }

    fn has_trailers(&self, id: u64) -> bool {
        self.streams
            .binary_search_by_key(&id, |s| s.id)
            .is_ok_and(|index| self.streams[index].response.has_trailers())
    }

    fn take_trailers(&mut self, id: u64) -> Vec<crate::Header> {
        let Ok(index) = self.streams.binary_search_by_key(&id, |s| s.id) else {
            return Vec::new();
        };
        let fields = self.streams[index].response.take_trailers();
        self.stream_bytes -= crate::exchange::trailer_bytes(&fields);
        fields
    }

    fn send_trailers(&mut self, id: u64, fields: RequestFields<'_>) -> io::Result<()> {
        self.drive()?;
        self.stream_io(id, |stream, connection, control| {
            if stream.response.extended {
                return Err(INVALID.into());
            }
            if stream.local_end {
                return Ok(());
            }
            if !stream.ending {
                stream.flush(connection)?;
                if !control.ready(request_section_size(fields)? as u64, false)? {
                    return Err(BLOCKED.into());
                }
                stream.output = frame::headers(fields).into();
                stream.ending = true;
            }
            stream.flush(connection)?;
            stream.finish_request(connection)
        })
    }

    fn read(&mut self, id: u64, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        self.stream_io(id, |stream, connection, control| {
            // The origin may have flushed a status before reading through
            // FIN. Send the last queued frame as credit permits while still
            // allowing an early response to make progress.
            if stream.ending && !stream.output.is_empty() && !stream.upload_stopped(connection) {
                send(
                    &mut stream.output,
                    |bytes| connection.write(id, bytes),
                    &stream.waker,
                )?;
                if stream.output.is_empty() {
                    stream.finish_request(connection)?;
                }
            }
            match stream.receive(connection, control, bytes)? {
                Reply::Data(n) => Ok(n),
                Reply::Head(_) => Err(INVALID.into()),
            }
        })
    }

    fn write(&mut self, id: u64, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        self.stream_io(id, |stream, connection, _| {
            if stream.ending || stream.local_end || !stream.response.can_send_data() {
                return Err(ErrorKind::BrokenPipe.into());
            }
            stream.flush(connection)?;
            let n = bytes.len().min(frame::DATA_BATCH);
            frame::append_data(&mut stream.output, &bytes[..n]);
            send(
                &mut stream.output,
                |b| connection.write(id, b),
                &stream.waker,
            )?;
            Ok(n)
        })
    }

    fn flush(&mut self, id: u64) -> io::Result<()> {
        self.stream_io(id, |stream, connection, _| stream.flush(connection))
    }
}
