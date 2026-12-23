//! A dedicated upstream HTTP/2 connection carrying exactly one extended
//! CONNECT stream. Normal connections and the HTTP/1 pool never see these
//! bytes. The worker reactor still owns TCP/TLS readiness and ciphertext.

use super::frame::*;
use super::{CHUNK, FRAME_BUDGET, Fields, IO_BUDGET, Input, hpack};
use crate::reverse_proxy::multiplexed::{Transport, validate_fields};
use crate::types::MAX_RESPONSE_HEADER_BYTES;
use aeg_maia::net::ConnectedConnection;
use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Write};
use std::task::Waker;

const ID: u32 = 1;
const INVALID: ErrorKind = ErrorKind::InvalidData;
const BLOCKED: ErrorKind = ErrorKind::WouldBlock;

pub(crate) struct Client {
    connection: ConnectedConnection,
    waker: Waker,
    input: Input,
    stream: Stream,
    read: bool,
    write: bool,
    write_wait: WriteWait,
    notifying: bool,
}

// Only HTTP/2 stalls can be resolved by a read on this same turn.
// A TLS flush waits for reactor-driven ciphertext progress instead.
enum WriteWait {
    None,
    Data,
    Flush,
}

struct Stream {
    request: Vec<u8>,
    request_size: usize,
    started: bool,
    // Absolute offsets in the current write batch distinguish the preface
    // and SETTINGS ACK from the first actual request byte for retry policy.
    request_range: Option<std::ops::Range<usize>>,
    settings: bool,
    acknowledged: bool,
    initial_window: i64,
    stream_window: i64,
    connection_window: i64,
    output: Vec<u8>,
    written: usize,
    decoder: hpack::Decoder,
    block: Option<Block>,
    informational: usize,
    status: Option<u16>,
    local_end: bool,
    remote_end: bool,
    // The two receive windows begin equal. Always return the same credit
    // to both, after application reads, or immediately for DATA padding.
    receive: usize,
    released: usize,
    grant: Option<(usize, usize)>,
    data: VecDeque<u8>,
}

struct Block {
    bytes: Vec<u8>,
    end: bool,
    frames: usize,
}

impl Stream {
    fn new(request: Fields) -> io::Result<Self> {
        let request_size = request.iter().try_fold(0usize, |total, (name, value)| {
            total
                .checked_add(32 + name.len() + value.len())
                .filter(|n| *n <= 65536)
                .ok_or(INVALID)
        })?;
        if request.is_empty() {
            return Err(INVALID.into());
        }
        let mut output = PREFACE.to_vec();
        let mut settings = [0; 12];
        settings[1] = 2; // SETTINGS_ENABLE_PUSH = 0
        settings[7] = 6;
        settings[8..].copy_from_slice(&(MAX_RESPONSE_HEADER_BYTES as u32).to_be_bytes());
        push(&mut output, SETTINGS, 0, 0, &settings);
        Ok(Self {
            request: hpack::Encoder::request(&request),
            request_size,
            started: false,
            request_range: None,
            settings: false,
            acknowledged: false,
            initial_window: INITIAL_WINDOW.into(),
            stream_window: INITIAL_WINDOW.into(),
            connection_window: INITIAL_WINDOW.into(),
            output,
            written: 0,
            decoder: hpack::Decoder::default(),
            block: None,
            informational: 0,
            status: None,
            local_end: false,
            remote_end: false,
            receive: INITIAL_WINDOW as usize,
            released: 0,
            grant: None,
            data: VecDeque::new(),
        })
    }

    fn settings(&mut self, f: &Frame<'_>) -> io::Result<()> {
        if f.flags & ACK != 0 {
            if !self.settings || self.acknowledged {
                return Err(INVALID.into());
            }
            self.acknowledged = true;
            return Ok(());
        }
        let mut enabled = self.settings;
        let mut permitted = true;
        let mut maximum = u32::MAX;
        for field in f.payload.chunks_exact(6) {
            let value = number(&field[2..]);
            match u16::from_be_bytes([field[0], field[1]]) {
                2 if value != 0 => return Err(INVALID.into()),
                3 => permitted = value != 0,
                4 => {
                    self.stream_window += i64::from(value) - self.initial_window;
                    if value > MAX_WINDOW || self.stream_window > i64::from(MAX_WINDOW) {
                        return Err(INVALID.into());
                    }
                    self.initial_window = value.into();
                }
                5 if !(16_384..=16_777_215).contains(&value) => return Err(INVALID.into()),
                6 => maximum = value,
                8 if value == 1 => enabled = true,
                8 if enabled || value != 0 => return Err(INVALID.into()),
                9 if value > 1 => return Err(INVALID.into()),
                _ => {}
            }
        }
        if !enabled || (!self.settings && (!permitted || self.request_size > maximum as usize)) {
            return Err(INVALID.into());
        }
        push(&mut self.output, SETTINGS, ACK, 0, &[]);
        if !self.settings {
            let start = self.output.len();
            headers(&mut self.output, ID, false, &self.request);
            self.request_range = Some(start..self.output.len());
            self.request = Vec::new();
            self.settings = true;
        }
        Ok(())
    }

    fn capacity(&self) -> usize {
        self.connection_window.min(self.stream_window).max(0) as usize
    }

    fn credit(&mut self) {
        if self.remote_end
            || self.grant.is_some()
            || self.released == 0
            || (self.released < MAX_FRAME && self.receive > 0)
        {
            return;
        }
        let n = std::mem::take(&mut self.released);
        credit(&mut self.output, 0, n);
        credit(&mut self.output, ID, n);
        self.grant = Some((self.output.len(), n));
    }

    fn sent(&mut self, n: usize) {
        self.written += n;
        if let Some(range) = &self.request_range {
            self.started |= self.written > range.start;
            if self.written >= range.end {
                self.request_range = None;
            }
        }
        if let Some((end, n)) = self.grant {
            if self.written >= end {
                self.receive += n;
                self.grant = None;
            }
        }
        if self.written == self.output.len() {
            self.written = 0;
            self.output.clear();
            if self.output.capacity() > CHUNK + 9 {
                self.output = Vec::new();
            }
        }
    }

    fn end(&mut self) {
        if !self.local_end {
            push(&mut self.output, DATA, END_STREAM, ID, &[]);
            self.local_end = true;
        }
    }
}

impl Stream {
    fn frame(&mut self, f: &Frame<'_>) -> io::Result<Option<Fields>> {
        if self.block.is_some() != (f.kind == CONTINUATION)
            || (!self.settings && f.kind != SETTINGS)
            || (matches!(
                f.kind,
                HEADERS | DATA | CONTINUATION | WINDOW_UPDATE | RST_STREAM
            ) && f.id != 0
                && (f.id != ID || !self.started || self.request_range.is_some()))
        {
            return Err(INVALID.into());
        }
        match f.kind {
            SETTINGS => self.settings(f)?,
            HEADERS | CONTINUATION => return self.headers(f),
            DATA => {
                if self.status.is_none() || self.remote_end {
                    return Err(INVALID.into());
                }
                let (bytes, _) = f.fragment().map_err(|_| INVALID)?;
                self.receive = self.receive.checked_sub(f.payload.len()).ok_or(INVALID)?;
                self.released += f.payload.len() - bytes.len();
                self.data.extend(bytes);
                self.remote_end = f.flags & END_STREAM != 0;
            }
            WINDOW_UPDATE => {
                let add = i64::from(number(f.payload) & MAX_WINDOW);
                let window = if f.id == 0 {
                    &mut self.connection_window
                } else {
                    &mut self.stream_window
                };
                if add == 0 || *window + add > i64::from(MAX_WINDOW) {
                    return Err(INVALID.into());
                }
                *window += add;
            }
            PING if f.flags & ACK == 0 => push(&mut self.output, PING, ACK, 0, f.payload),
            PRIORITY if f.payload.len() != 5 || number(f.payload) & MAX_WINDOW == f.id => {
                return Err(INVALID.into());
            }
            RST_STREAM => return Err(ErrorKind::ConnectionReset.into()),
            GOAWAY
                if !self.started
                    || number(f.payload) & MAX_WINDOW < ID
                    || number(&f.payload[4..]) != NO_ERROR =>
            {
                return Err(ErrorKind::ConnectionAborted.into());
            }
            _ => {}
        }
        Ok(None)
    }

    fn headers(&mut self, f: &Frame<'_>) -> io::Result<Option<Fields>> {
        if self.remote_end || self.status.is_some_and(|s| s < 300) {
            return Err(INVALID.into());
        }
        let block = self.block.get_or_insert_with(|| Block {
            bytes: Vec::new(),
            end: f.flags & END_STREAM != 0,
            frames: 0,
        });
        let fragment = if f.kind == HEADERS {
            let (bytes, dependent) = f.fragment().map_err(|_| INVALID)?;
            if dependent {
                return Err(INVALID.into());
            }
            bytes
        } else {
            f.payload
        };
        block.frames += 1;
        if block.frames > FRAME_BUDGET
            || block.bytes.len() + fragment.len() > MAX_RESPONSE_HEADER_BYTES
        {
            return Err(INVALID.into());
        }
        block.bytes.extend_from_slice(fragment);
        if f.flags & END_HEADERS == 0 {
            return Ok(None);
        }
        let block = self.block.take().expect("completed field block");
        let fields = self
            .decoder
            .decode(&block.bytes, MAX_RESPONSE_HEADER_BYTES)
            .map_err(|_| INVALID)?
            .ok_or(INVALID)?;
        if self.status.is_some() {
            // A rejected CONNECT is still an HTTP response. Validate and
            // discard any trailing field section before reporting EOF.
            if !block.end {
                return Err(INVALID.into());
            }
            validate_fields(&fields, true)?;
            self.remote_end = true;
            return Ok(None);
        }
        let Some((name, value)) = fields.first() else {
            return Err(INVALID.into());
        };
        if name.as_ref() != b":status" || value.len() != 3 || !value.iter().all(u8::is_ascii_digit)
        {
            return Err(INVALID.into());
        }
        let status = std::str::from_utf8(value)
            .map_err(|_| INVALID)?
            .parse::<u16>()
            .map_err(|_| INVALID)?;
        if !(100..=599).contains(&status) || status == 101 || (status < 300 && block.end) {
            return Err(INVALID.into());
        }
        if status < 200 {
            self.informational += 1;
            if self.informational > 8 {
                return Err(INVALID.into());
            }
            validate_fields(&fields[1..], false)?;
            return Ok(None);
        }
        // Final fields are validated by the common H2/H3 proxy handshake.
        self.status = Some(status);
        self.remote_end = block.end;
        if status < 300 {
            self.decoder = hpack::Decoder::default();
        } else {
            self.end();
        }
        Ok(Some(fields))
    }

    fn buffered_bytes(&self) -> usize {
        self.request.capacity()
            + self.output.capacity()
            + self.decoder.buffered_bytes()
            + self.data.capacity()
            + self.block.as_ref().map_or(0, |b| b.bytes.capacity())
    }
}

impl Client {
    pub(crate) fn new(
        mut connection: ConnectedConnection,
        request: Fields,
        waker: &Waker,
    ) -> io::Result<Self> {
        let stream = Stream::new(request)?;
        connection.watch_io(waker.clone());
        Ok(Self {
            connection,
            stream,
            waker: waker.clone(),
            input: Input::default(),
            read: true,
            write: false,
            write_wait: WriteWait::None,
            notifying: false,
        })
    }

    fn needs_input(&self, read: bool, write: bool) -> bool {
        self.stream.output.len() < IO_BUDGET
            && ((read && !self.stream.remote_end && self.stream.data.is_empty())
                || (write && !self.stream.local_end && self.stream.capacity() == 0))
    }

    fn arm(&mut self) {
        // Socket writability cannot restore HTTP/2 flow credit. Keep reading
        // WINDOW_UPDATE even if the application has paused response reads.
        self.connection.set_interest_once(
            self.needs_input(self.read, self.write),
            !self.stream.output.is_empty(),
        );
    }

    /// Service one bounded batch. Keep consuming protocol frames while a
    /// short write is pending, up to the control-output high water mark.
    fn pump(&mut self, read: bool, write: bool) -> io::Result<Option<Fields>> {
        let mut budget = IO_BUDGET;
        let mut calls = FRAME_BUDGET;
        let mut blocked = false;
        let mut head = None;
        while calls != 0 && budget != 0 {
            calls -= 1;
            self.stream.credit();
            if !blocked && !self.stream.output.is_empty() {
                let bytes = &self.stream.output[self.stream.written..];
                match self.connection.write(&bytes[..budget.min(bytes.len())]) {
                    Ok(0) => return Err(ErrorKind::WriteZero.into()),
                    Ok(n) => {
                        self.stream.sent(n);
                        budget -= n;
                        continue;
                    }
                    Err(e) if e.kind() == BLOCKED => blocked = true,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            if !self.needs_input(read, write) {
                break;
            }
            if let Some(frame) = parse(&self.input).map_err(|_| INVALID)? {
                let len = 9 + frame.payload.len();
                head = self.stream.frame(&frame)?;
                self.input.consume(len);
                if head.is_some() {
                    // Preserve any coalesced DATA until the caller has
                    // validated the response and attached its reader.
                    self.read = false;
                    break;
                }
                continue;
            }
            match self.input.read(&mut self.connection, budget.min(CHUNK)) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => budget -= n,
                Err(e) if e.kind() == BLOCKED => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if calls == 0 || budget == 0 {
            self.waker.wake_by_ref();
        }
        self.arm();
        Ok(head)
    }
}

impl Read for Client {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        self.read = true;
        self.pump(true, false)?;
        if self.stream.data.is_empty() {
            return if self.stream.remote_end {
                Ok(0)
            } else {
                Err(BLOCKED.into())
            };
        }
        let n = self.stream.data.read(out)?;
        self.stream.released += n;
        if self.stream.data.capacity() > MAX_FRAME && self.stream.data.is_empty() {
            self.stream.data = VecDeque::new();
        }
        self.stream.credit();
        if !self.stream.output.is_empty() {
            self.pump(false, false)?;
        }
        Ok(n)
    }
}

impl Write for Client {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.stream.local_end || self.stream.status.is_none() {
            return Err(ErrorKind::BrokenPipe.into());
        }
        self.write = true;
        if !self.stream.output.is_empty() || self.stream.capacity() == 0 {
            self.pump(false, true)?;
        }
        let n = bytes.len().min(MAX_FRAME).min(self.stream.capacity());
        if n == 0 || !self.stream.output.is_empty() {
            self.write_wait = WriteWait::Data;
            return Err(BLOCKED.into());
        }
        self.write_wait = WriteWait::None;
        self.stream.connection_window -= n as i64;
        self.stream.stream_window -= n as i64;
        self.stream.output.reserve_exact(n + 9);
        push(&mut self.stream.output, DATA, 0, ID, &bytes[..n]);
        self.pump(false, false)?;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.pump(false, false)?;
        if !self.stream.output.is_empty() {
            self.write_wait = WriteWait::Flush;
            return Err(BLOCKED.into());
        }
        self.write_wait = WriteWait::None;
        self.connection.flush()
    }
}

impl Transport for Client {
    fn poll_head(&mut self) -> io::Result<Option<Fields>> {
        if self.stream.status.is_some() {
            return Err(INVALID.into());
        }
        self.pump(true, false)
    }

    fn drive(&mut self) -> io::Result<()> {
        self.pump(self.read, self.write).map(|_| ())
    }

    fn interest(&mut self, read: bool, write: bool) {
        self.read = read;
        self.write = write;
        self.arm();
        // The reverse read may have flushed the pending frame or consumed
        // WINDOW_UPDATE without delivering any DATA. Neither direction made
        // application progress, and the socket may have no more events.
        let ready = self.stream.output.is_empty()
            && match self.write_wait {
                WriteWait::None => false,
                WriteWait::Data => self.stream.capacity() > 0,
                WriteWait::Flush => true,
            };
        if !write || ready {
            self.write_wait = WriteWait::None;
        }
        if write && ready {
            self.waker.wake_by_ref();
        }
    }

    fn shutdown(&mut self) -> io::Result<()> {
        self.read = false;
        self.write = false;
        if !self.notifying {
            self.stream.end();
            self.flush()?;
            self.connection.send_close_notify();
            self.notifying = true;
        }
        self.connection.flush()
    }

    fn buffered_bytes(&self) -> usize {
        size_of::<Self>() + self.input.capacity() + self.stream.buffered_bytes()
    }

    fn started(&self) -> bool {
        self.stream.started
    }
}

#[cfg(test)]
mod tests;
