//! Shared HTTP/2 protocol state. A framing or compression failure invalidates
//! the connection. Individual bad responses and stream resets do not.

use super::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

const WINDOW: usize = INITIAL_WINDOW as usize;

pub(super) struct Session {
    streams: BTreeMap<u32, Stream>,
    stream_bytes: usize,
    // Only writers with stream credit can be waiting for shared capacity.
    blocked: BTreeSet<u32>,
    deadlines: BTreeSet<(Instant, u32)>,
    next: u32,
    last_sent: u32,
    goaway: Option<u32>,
    eof: bool,
    received_settings: bool,
    connect_enabled: bool,
    acknowledged: bool,
    concurrent: u32,
    header_limit: usize,
    initial_window: i64,
    send: i64,
    reserved: i64,
    receive: Receive,
    peak: usize,
    decoder: hpack::Decoder,
    block: Option<Block>,
    pub(super) output: Output,
    unflushed: Vec<u32>,
}

pub(super) struct Stream {
    pub(super) waker: Waker,
    pub(super) read_wait: bool,
    pub(super) write_wait: WriteWait,
    pub(super) pending: bool,
    request: Option<Vec<u8>>,
    request_size: usize,
    extended: bool,
    started: bool,
    error: Option<ErrorKind>,
    send: i64,
    receive: Receive,
    informational: usize,
    pub(super) head: Option<Fields>,
    pub(super) status: Option<u16>,
    pub(super) local_end: bool,
    pub(super) remote_end: bool,
    upload_reset: bool,
    trailers: Option<Vec<crate::Header>>,
    closing: Option<Instant>,
    pub(super) data: VecDeque<u8>,
}

pub(super) enum WriteWait {
    None,
    Data,
    Flush,
}

struct Block {
    id: u32,
    bytes: Vec<u8>,
    end: bool,
    dependent: bool,
    frames: usize,
}

// Keep one update in flight per window. Count the grant only after the
// complete frame has been accepted by the socket.
struct Receive {
    remaining: usize,
    released: usize,
    updating: bool,
}

impl Receive {
    fn new() -> Self {
        Self {
            remaining: WINDOW,
            released: 0,
            updating: false,
        }
    }

    fn release(&mut self, id: u32, n: usize, output: &mut Output) -> bool {
        self.released += n;
        if self.updating || self.released == 0 || (self.released < MAX_FRAME && self.remaining != 0)
        {
            return false;
        }
        self.updating = true;
        let n = std::mem::take(&mut self.released);
        let mut frame = Vec::with_capacity(13);
        credit(&mut frame, id, n);
        output.push(id, Kind::Grant(n), frame);
        true
    }

    fn granted(&mut self, id: u32, n: usize, output: &mut Output) {
        self.remaining += n;
        self.updating = false;
        self.release(id, 0, output);
    }
}

// One batch per header block ensures cancellation cannot split a
// HEADERS/CONTINUATION sequence. No stream may queue a second DATA frame
// before its first has been handed to the transport.
enum Kind {
    Control,
    Headers,
    Data(usize),
    Trailers,
    Grant(usize),
}

struct Batch {
    id: u32,
    kind: Kind,
    bytes: Vec<u8>,
    offset: usize,
}

impl Batch {
    fn control_bytes(&self) -> usize {
        match self.kind {
            Kind::Control | Kind::Grant(_) => self.bytes.capacity(),
            Kind::Headers | Kind::Data(_) | Kind::Trailers => 0,
        }
    }
}

#[derive(Default)]
pub(super) struct Output {
    queue: VecDeque<Batch>,
    retained: usize,
    control_bytes: usize,
}

impl Output {
    pub(super) fn front(&self) -> Option<&[u8]> {
        self.queue.front().map(|b| &b.bytes[b.offset..])
    }

    pub(super) fn starting(&self) -> bool {
        self.queue
            .front()
            .is_some_and(|b| b.offset == 0 && matches!(b.kind, Kind::Headers))
    }

    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    fn push(&mut self, id: u32, kind: Kind, bytes: Vec<u8>) {
        let batch = Batch {
            id,
            kind,
            bytes,
            offset: 0,
        };
        self.retained += batch.bytes.capacity();
        self.control_bytes += batch.control_bytes();
        self.queue.push_back(batch);
    }

    fn control(&mut self, kind: u8, flags: u8, id: u32, payload: &[u8]) {
        let mut bytes = Vec::with_capacity(9 + payload.len());
        push(&mut bytes, kind, flags, id, payload);
        self.push(0, Kind::Control, bytes);
    }

    fn cancel(&mut self, id: u32) -> usize {
        let mut refund = 0;
        self.queue.retain(|b| {
            if b.id != id || b.offset != 0 {
                return true;
            }
            self.retained -= b.bytes.capacity();
            self.control_bytes -= b.control_bytes();
            if let Kind::Data(n) = b.kind {
                refund += n;
            }
            false
        });
        refund
    }
}

impl Session {
    pub(super) fn new() -> Self {
        let mut output = Output::default();
        let mut preface = PREFACE.to_vec();
        let mut settings = [0; 12];
        settings[1] = 2; // SETTINGS_ENABLE_PUSH = 0
        settings[7] = 6;
        settings[8..].copy_from_slice(&(MAX_RESPONSE_HEADER_BYTES as u32).to_be_bytes());
        push(&mut preface, SETTINGS, 0, 0, &settings);
        output.push(0, Kind::Control, preface);
        Self {
            streams: BTreeMap::new(),
            stream_bytes: 0,
            blocked: BTreeSet::new(),
            deadlines: BTreeSet::new(),
            next: 1,
            last_sent: 0,
            goaway: None,
            eof: false,
            received_settings: false,
            connect_enabled: false,
            acknowledged: false,
            concurrent: u32::MAX,
            header_limit: usize::MAX,
            initial_window: INITIAL_WINDOW.into(),
            send: INITIAL_WINDOW.into(),
            reserved: 0,
            receive: Receive::new(),
            peak: 1,
            decoder: hpack::Decoder::default(),
            block: None,
            output,
            unflushed: Vec::new(),
        }
    }

    pub(super) fn reusable(&self) -> bool {
        !self.eof && self.goaway.is_none() && self.next <= MAX_WINDOW
    }

    pub(super) fn can_read(&self) -> bool {
        // Blocked uploads still need early responses, resets and credit.
        // Only queued control frames should throttle the shared reader.
        !self.eof && self.output.control_bytes < IO_BUDGET
    }

    pub(super) fn started(&self, id: u32) -> bool {
        self.streams.get(&id).is_some_and(|s| s.started)
    }

    pub(super) fn trailers_possible(&self, id: u32) -> bool {
        self.streams
            .get(&id)
            .is_none_or(|s| !s.remote_end || s.trailers.is_some())
    }

    pub(super) fn has_trailers(&self, id: u32) -> bool {
        self.streams.get(&id).is_some_and(|s| s.trailers.is_some())
    }

    pub(super) fn take_trailers(&mut self, id: u32) -> Vec<crate::Header> {
        let Some(fields) = self.streams.get_mut(&id).and_then(|s| s.trailers.as_mut()) else {
            return Vec::new();
        };
        self.stream_bytes -= trailer_bytes(fields);
        std::mem::take(fields)
    }

    pub(super) fn get(&mut self, id: u32) -> io::Result<&mut Stream> {
        let stream = self.streams.get_mut(&id).ok_or(ErrorKind::NotConnected)?;
        if let Some(error) = stream.error {
            return Err(error.into());
        }
        Ok(stream)
    }

    pub(super) fn open(
        &mut self,
        request: RequestFields<'_>,
        waker: &Waker,
    ) -> io::Result<Option<u32>> {
        let extended = request.iter().any(|&(name, _)| name == b":protocol");
        if !self.reusable()
            || (!self.received_settings && !self.streams.is_empty())
            || (self.received_settings && extended && !self.connect_enabled)
            || self.streams.len() >= self.concurrent as usize
        {
            return Ok(None);
        }
        let size = request_section_size(request)?;
        if size > self.header_limit {
            return Err(INVALID.into());
        }
        let id = self.next;
        self.next += 2;
        let encoded = hpack::Encoder::request(request);
        self.stream_bytes += encoded.capacity();
        self.streams.insert(
            id,
            Stream {
                waker: waker.clone(),
                read_wait: false,
                write_wait: WriteWait::None,
                pending: true,
                request: Some(encoded),
                request_size: size,
                extended,
                started: false,
                error: None,
                send: self.initial_window,
                receive: Receive::new(),
                informational: 0,
                head: None,
                status: None,
                local_end: false,
                remote_end: false,
                upload_reset: false,
                trailers: None,
                closing: None,
                data: VecDeque::new(),
            },
        );
        if self.received_settings {
            self.start(id);
        }
        Ok(Some(id))
    }

    fn start(&mut self, id: u32) {
        let stream = self.streams.get_mut(&id).unwrap();
        let request = stream.request.take().unwrap();
        self.stream_bytes -= request.capacity();
        if stream.request_size > self.header_limit || self.concurrent == 0 {
            self.fail(id, INVALID, None);
            return;
        }
        let mut bytes = Vec::with_capacity(request.len() + 9 * request.len().div_ceil(MAX_FRAME));
        headers(&mut bytes, id, stream.local_end, &request);
        self.output.push(id, Kind::Headers, bytes);
    }

    pub(super) fn sent(&mut self, n: usize) {
        let batch = self.output.queue.front_mut().unwrap();
        let id = batch.id;
        if batch.offset == 0 {
            match batch.kind {
                Kind::Headers => {
                    if let Some(stream) = self.streams.get_mut(&id) {
                        stream.started = true;
                    }
                }
                Kind::Data(n) => {
                    // A reservation cannot create room for WINDOW_UPDATE
                    // until this DATA frame actually starts transmission.
                    self.reserved -= n as i64;
                    self.send -= n as i64;
                    if let Some(stream) = self.streams.get_mut(&id) {
                        stream.send -= n as i64;
                    }
                }
                _ => {}
            }
        }
        batch.offset += n;
        if batch.offset < batch.bytes.len() {
            return;
        }
        let batch = self.output.queue.pop_front().unwrap();
        self.output.retained -= batch.bytes.capacity();
        self.output.control_bytes -= batch.control_bytes();
        match batch.kind {
            Kind::Control => {}
            Kind::Headers => {
                // Expand connection credit only after committing HEADERS.
                // Dropping an unadmitted stream must leave no queued grant.
                if self.streams.len() > self.peak {
                    let extra = self.streams.len() - self.peak;
                    self.peak = self.streams.len();
                    self.receive.release(0, extra * WINDOW, &mut self.output);
                }
                self.last_sent = id;
                if let Some(stream) = self.streams.get_mut(&id) {
                    stream.pending = false;
                    // Another stream may have driven this write. An ordinary
                    // request must upload or half-close before a reply is due.
                    if !stream.extended
                        && stream.read_wait
                        && matches!(stream.write_wait, WriteWait::None)
                    {
                        stream.read_wait = false;
                        stream.waker.wake_by_ref();
                    }
                    self.notify_writer(id);
                }
            }
            Kind::Data(_) | Kind::Trailers => self.unflushed.push(id),
            Kind::Grant(n) if id == 0 => self.receive.granted(0, n, &mut self.output),
            Kind::Grant(n) => {
                if let Some(stream) = self.streams.get_mut(&id) {
                    stream.receive.granted(id, n, &mut self.output);
                }
            }
        }
    }

    pub(super) fn needs_flush(&self) -> bool {
        !self.unflushed.is_empty()
    }

    pub(super) fn flushed(&mut self) {
        while let Some(id) = self.unflushed.pop() {
            if let Some(stream) = self.streams.get_mut(&id) {
                stream.pending = false;
                self.notify_writer(id);
            }
        }
    }

    pub(super) fn writable(&mut self, id: u32) -> io::Result<bool> {
        let eof = self.eof;
        let room = self.send > self.reserved && self.output.retained < IO_BUDGET;
        let stream = self.get(id)?;
        if stream.early_response()
            || stream.upload_reset
            || (!stream.extended && stream.remote_end && !stream.local_end)
        {
            // The reader has been woken. Let it deliver the response even
            // when a write raced a final HEADERS followed by a clean FIN.
            return Err(BLOCKED.into());
        }
        // A response head does not end an ordinary upload. Extended CONNECT
        // DATA belongs to the tunnel and can only follow a successful head.
        let sending = !stream.extended || stream.status.is_some_and(|status| status < 300);
        if eof || stream.local_end || !sending {
            return Err(ErrorKind::BrokenPipe.into());
        }
        Ok(room && !stream.pending && stream.send > 0)
    }

    fn data_limit(&self, id: u32, len: usize) -> usize {
        len.min(MAX_FRAME)
            .min((self.send - self.reserved).min(self.streams[&id].send) as usize)
    }

    // Called only for a writable stream with no earlier output. A short
    // write commits the whole DATA frame's flow-control cost, including
    // when only part of its header fit. Keep its tail ahead of any reset.
    pub(super) fn write_plain(
        &mut self,
        id: u32,
        bytes: &[u8],
        writer: &mut impl Write,
    ) -> io::Result<usize> {
        debug_assert!(self.output.is_empty() && !self.needs_flush());
        let n = self.data_limit(id, bytes.len());
        let mut header = [0; 9];
        header[..3].copy_from_slice(&(n as u32).to_be_bytes()[1..]);
        header[3] = DATA;
        header[5..].copy_from_slice(&id.to_be_bytes());
        let written =
            writer.write_vectored(&[io::IoSlice::new(&header), io::IoSlice::new(&bytes[..n])])?;
        if written == 0 {
            return Err(ErrorKind::WriteZero.into());
        }
        let stream = self.streams.get_mut(&id).unwrap();
        stream.write_wait = WriteWait::None;
        if written == n + 9 {
            self.send -= n as i64;
            stream.send -= n as i64;
        } else {
            self.reserved += n as i64;
            stream.pending = true;
            let mut frame = Vec::with_capacity(n + 9);
            frame.extend_from_slice(&header);
            frame.extend_from_slice(&bytes[..n]);
            self.output.push(id, Kind::Data(n), frame);
            self.sent(written);
        }
        Ok(n)
    }

    pub(super) fn write(&mut self, id: u32, bytes: &[u8]) -> io::Result<usize> {
        if !self.writable(id)? {
            self.get(id)?.write_wait = WriteWait::Data;
            self.notify_writer(id);
            return Err(BLOCKED.into());
        }
        let n = self.data_limit(id, bytes.len());
        let stream = self.streams.get_mut(&id).unwrap();
        stream.write_wait = WriteWait::None;
        self.reserved += n as i64;
        stream.pending = true;
        let mut frame = Vec::with_capacity(n + 9);
        push(&mut frame, DATA, 0, id, &bytes[..n]);
        self.output.push(id, Kind::Data(n), frame);
        Ok(n)
    }

    pub(super) fn send_trailers(&mut self, id: u32, fields: RequestFields<'_>) -> io::Result<()> {
        if request_section_size(fields)? > self.header_limit {
            return Err(INVALID.into());
        }
        let stream = self.get(id)?;
        if stream.extended || stream.local_end {
            return Err(INVALID.into());
        }
        if !stream.started || stream.pending {
            stream.write_wait = WriteWait::Flush;
            return Err(BLOCKED.into());
        }
        // This is a single cancellable HEADERS/CONTINUATION batch. Unlike
        // the initial HEADERS it cannot advance the highest opened stream ID.
        let block = hpack::Encoder::request(fields);
        let mut bytes = Vec::with_capacity(block.len() + 9 * block.len().div_ceil(MAX_FRAME));
        headers(&mut bytes, id, true, &block);
        stream.local_end = true;
        stream.pending = true;
        self.output.push(id, Kind::Trailers, bytes);
        Ok(())
    }

    pub(super) fn end(&mut self, id: u32) {
        let stream = self.streams.get_mut(&id).unwrap();
        if !stream.local_end {
            stream.local_end = true;
            if stream.request.is_some() {
                // Initial SETTINGS still pending. start() can set END_STREAM
                // on the HEADERS instead of writing DATA before the request.
                return;
            }
            // A pooled connection queues the initial HEADERS immediately.
            // If no byte has been sent yet, end on that frame just as start()
            // does for a fresh connection. Never rewrite a partial batch.
            if let Some(batch) = self.output.queue.back_mut().filter(|batch| {
                batch.id == id && batch.offset == 0 && matches!(batch.kind, Kind::Headers)
            }) {
                batch.bytes[4] |= END_STREAM;
                return;
            }
            let mut frame = Vec::with_capacity(9);
            push(&mut frame, DATA, END_STREAM, id, &[]);
            self.output.push(id, Kind::Data(0), frame);
            stream.pending = true;
        }
    }

    // A Close frame may be followed by a separate empty END_STREAM only
    // after the peer sees ours. Give that final frame a short grace period
    // without holding an upgraded downstream open for the full idle timeout.
    pub(super) fn finish(&mut self, id: u32, now: Instant) -> io::Result<()> {
        let stream = self.get(id)?;
        if !stream.extended || stream.remote_end || !stream.data.is_empty() {
            return Ok(());
        }
        stream.read_wait = true;
        if stream.closing.is_none() {
            let at = now + Duration::from_millis(250);
            stream.closing = Some(at);
            self.deadlines.insert((at, id));
        }
        Err(BLOCKED.into())
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|&(at, _)| at)
    }

    pub(super) fn expire(&mut self, now: Instant) {
        while let Some(&(at, id)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.deadlines.pop_first();
            self.fail(id, ErrorKind::TimedOut, Some(CANCEL));
        }
    }

    pub(super) fn consumed(&mut self, id: u32, n: usize) -> bool {
        if self.eof {
            return false;
        }
        let stream = self.streams.get_mut(&id).unwrap();
        let update = !stream.remote_end && stream.receive.release(id, n, &mut self.output);
        self.receive.release(0, n, &mut self.output) || update
    }

    pub(super) fn interest(&mut self, id: u32, read: bool, write: bool) {
        if let Ok(stream) = self.get(id) {
            stream.read_wait = read;
            stream.notify_reader();
            if !write {
                stream.write_wait = WriteWait::None;
                self.blocked.remove(&id);
            }
        }
    }

    fn notify_writer(&mut self, id: u32) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.pending || stream.error.is_some() {
            return;
        }
        match stream.write_wait {
            WriteWait::None => return,
            WriteWait::Data if stream.send <= 0 => return,
            WriteWait::Data if self.send <= self.reserved || self.output.retained >= IO_BUDGET => {
                self.blocked.insert(id);
                return;
            }
            WriteWait::Data | WriteWait::Flush => {}
        }
        stream.write_wait = WriteWait::None;
        stream.waker.wake_by_ref();
    }

    pub(super) fn notify(&mut self) {
        if self.send > self.reserved && self.output.retained < IO_BUDGET {
            while let Some(id) = self.blocked.pop_first() {
                self.notify_writer(id);
            }
        }
    }

    pub(super) fn take_head(&mut self, id: u32) -> io::Result<Option<Fields>> {
        let stream = self.get(id)?;
        if stream.status.is_some() && stream.head.is_none() {
            return Err(INVALID.into());
        }
        stream.read_wait = stream.head.is_none();
        let head = stream.head.take();
        self.stream_bytes -= head.as_ref().map_or(0, fields_bytes);
        Ok(head)
    }

    pub(super) fn read(&mut self, id: u32, out: &mut [u8]) -> io::Result<usize> {
        let stream = self.get(id)?;
        if stream.data.is_empty() {
            if stream.remote_end {
                return Ok(0);
            }
            stream.read_wait = true;
            return Err(BLOCKED.into());
        }
        let n = stream.data.read(out)?;
        if stream.data.capacity() > MAX_FRAME && stream.data.is_empty() {
            let freed = std::mem::take(&mut stream.data).capacity();
            self.stream_bytes -= freed;
        }
        Ok(n)
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.output.retained
            + self.output.queue.capacity() * size_of::<Batch>()
            + self.unflushed.capacity() * size_of::<u32>()
            + self.decoder.buffered_bytes()
            + self.block.as_ref().map_or(0, |b| b.bytes.capacity())
            + self.streams.len() * (size_of::<Stream>() + size_of::<u32>())
            + self.stream_bytes
            + self.blocked.len() * size_of::<u32>()
            + self.deadlines.len() * size_of::<(Instant, u32)>()
    }

    #[cfg(test)]
    pub(super) fn assert_accounted(&self) {
        assert_eq!(
            self.output.control_bytes,
            self.output
                .queue
                .iter()
                .map(Batch::control_bytes)
                .sum::<usize>()
        );
        assert_eq!(
            self.stream_bytes,
            self.streams
                .values()
                .map(Stream::buffered_bytes)
                .sum::<usize>()
        );
    }
}

impl Session {
    fn cancel(&mut self, id: u32, reason: Option<u32>) {
        // A partially transmitted frame must finish. Entirely unsent DATA
        // can return its reservation to the other streams.
        self.reserved -= self.output.cancel(id) as i64;
        if let Some(reason) = reason {
            self.output
                .control(RST_STREAM, 0, id, &reason.to_be_bytes());
        }
    }

    fn fail(&mut self, id: u32, error: ErrorKind, reason: Option<u32>) {
        let Some(stream) = self.streams.get_mut(&id).filter(|s| s.error.is_none()) else {
            return;
        };
        self.stream_bytes -= stream.buffered_bytes();
        self.blocked.remove(&id);
        stream.error = Some(error);
        if let Some(at) = stream.closing.take() {
            self.deadlines.remove(&(at, id));
        }
        stream.head = None;
        stream.trailers = None;
        stream.request = None;
        let unread = std::mem::take(&mut stream.data).len();
        stream.waker.wake_by_ref();
        self.cancel(id, reason);
        self.receive.release(0, unread, &mut self.output);
    }

    pub(super) fn release(&mut self, id: u32) {
        let Some(stream) = self.streams.remove(&id) else {
            return;
        };
        self.stream_bytes -= stream.buffered_bytes();
        self.blocked.remove(&id);
        if let Some(at) = stream.closing {
            self.deadlines.remove(&(at, id));
        }
        if self.eof {
            return;
        }
        // Completed rejections can still have a queued empty END_STREAM.
        // Leave it in order. An abandoned stream needs a reset instead.
        if stream.error.is_none() && !(stream.remote_end && stream.local_end) {
            self.cancel(id, stream.started.then_some(CANCEL));
            if !stream.started {
                self.output.queue.shrink_to_fit();
            }
        }
        self.receive.release(0, stream.data.len(), &mut self.output);
    }

    pub(super) fn eof(&mut self) {
        // A final refusal or Close may be coalesced with the physical FIN.
        // Keep completed responses readable while retiring the connection.
        self.eof = true;
        self.deadlines.clear();
        self.blocked.clear();
        self.output = Output::default();
        for stream in self.streams.values_mut() {
            stream.closing = None;
            if !stream.remote_end && stream.error.is_none() {
                stream.error = Some(ErrorKind::UnexpectedEof);
            }
            stream.waker.wake_by_ref();
        }
    }

    fn settings(&mut self, f: &Frame<'_>) -> io::Result<()> {
        if f.flags & ACK != 0 {
            if !self.received_settings || self.acknowledged {
                return Err(INVALID.into());
            }
            self.acknowledged = true;
            return Ok(());
        }
        let first = !self.received_settings;
        let limits = (self.concurrent, self.header_limit);
        let mut initial = self.initial_window;
        let mut peak = initial;
        for field in f.payload.chunks_exact(6) {
            let value = number(&field[2..]);
            match u16::from_be_bytes([field[0], field[1]]) {
                2 if value != 0 => return Err(INVALID.into()),
                3 => self.concurrent = value,
                4 => {
                    initial = value.into();
                    peak = peak.max(initial);
                    if value > MAX_WINDOW {
                        return Err(INVALID.into());
                    }
                }
                5 if !(16_384..=16_777_215).contains(&value) => return Err(INVALID.into()),
                6 => self.header_limit = value as usize,
                8 if value == 1 => self.connect_enabled = true,
                8 if self.connect_enabled || value != 0 => return Err(INVALID.into()),
                9 if value > 1 => return Err(INVALID.into()),
                _ => {}
            }
        }
        if first && !self.connect_enabled && self.streams.values().any(|s| s.extended) {
            return Err(INVALID.into());
        }
        self.received_settings = true;
        let mut restored = Vec::new();
        for (&id, stream) in self.streams.iter_mut().filter(|(_, s)| s.error.is_none()) {
            if stream.send + peak - self.initial_window > i64::from(MAX_WINDOW) {
                return Err(INVALID.into());
            }
            let before = stream.send;
            stream.send += initial - self.initial_window;
            if before <= 0 && stream.send > 0 && matches!(stream.write_wait, WriteWait::Data) {
                restored.push(id);
            }
        }
        self.initial_window = initial;
        for id in restored {
            self.notify_writer(id);
        }
        self.output.control(SETTINGS, ACK, 0, &[]);
        if first {
            if let Some(&id) = self.streams.keys().next() {
                self.start(id);
            }
        } else if self.concurrent < limits.0 || self.header_limit < limits.1 {
            // A reduced limit never cancels a stream already on the wire.
            let mut used = 0;
            let mut refused = Vec::new();
            for (&id, stream) in self.streams.iter().filter(|(_, s)| s.error.is_none()) {
                if !stream.started
                    && (used >= self.concurrent || stream.request_size > self.header_limit)
                {
                    refused.push(id);
                } else {
                    used += 1;
                }
            }
            for id in refused {
                self.fail(id, INVALID, None);
            }
        }
        Ok(())
    }

    fn goaway(&mut self, payload: &[u8]) -> io::Result<()> {
        let last = number(payload) & MAX_WINDOW;
        if self.goaway.is_some_and(|prior| last > prior) {
            return Err(INVALID.into());
        }
        self.goaway = Some(last);
        let excluded: Vec<_> = self
            .streams
            .iter()
            .filter_map(|(&id, s)| (id > last || !s.started).then_some(id))
            .collect();
        for id in excluded {
            self.fail(id, ErrorKind::ConnectionAborted, None);
        }
        Ok(())
    }

    pub(super) fn frame(&mut self, f: &Frame<'_>) -> io::Result<()> {
        let id = f.id;
        if self.block.is_some() != (f.kind == CONTINUATION)
            || self.block.as_ref().is_some_and(|b| b.id != id)
            || (!self.received_settings && f.kind != SETTINGS)
            || (matches!(
                f.kind,
                HEADERS | DATA | CONTINUATION | WINDOW_UPDATE | RST_STREAM
            ) && id != 0
                && (id % 2 == 0 || id > self.last_sent))
        {
            return Err(INVALID.into());
        }
        match f.kind {
            SETTINGS => self.settings(f)?,
            HEADERS | CONTINUATION => self.headers(f)?,
            DATA => self.data(f)?,
            WINDOW_UPDATE => {
                let add = i64::from(number(f.payload) & MAX_WINDOW);
                if id == 0 {
                    if add == 0 || self.send + add > i64::from(MAX_WINDOW) {
                        return Err(INVALID.into());
                    }
                    self.send += add;
                } else if let Ok(stream) = self.get(id) {
                    if add == 0 || stream.send + add > i64::from(MAX_WINDOW) {
                        self.fail(
                            id,
                            INVALID,
                            Some(if add == 0 {
                                PROTOCOL_ERROR
                            } else {
                                FLOW_CONTROL_ERROR
                            }),
                        );
                    } else {
                        stream.send += add;
                        self.notify_writer(id);
                    }
                }
            }
            PING if f.flags & ACK == 0 => self.output.control(PING, ACK, 0, f.payload),
            PRIORITY if f.payload.len() != 5 || number(f.payload) & MAX_WINDOW == id => {
                self.fail(id, INVALID, Some(PROTOCOL_ERROR));
            }
            // A server may cancel an unnecessary upload with NO_ERROR
            // after sending the complete final HTTP response.
            RST_STREAM => {
                let Ok(stream) = self.get(id) else {
                    return Ok(());
                };
                // After NO_ERROR closed the stream, a late request DATA
                // can elicit STREAM_CLOSED. Preserve the completed reply.
                if stream.upload_reset {
                    return Ok(());
                }
                if number(f.payload) != NO_ERROR || !stream.remote_end {
                    self.fail(id, ErrorKind::ConnectionReset, None);
                } else if !stream.extended {
                    stream.upload_reset = true;
                    stream.local_end = true;
                    // A cancelled END_STREAM will never reach flushed().
                    stream.pending = false;
                    self.cancel(id, None);
                    self.notify_writer(id);
                }
            }
            GOAWAY => self.goaway(f.payload)?,
            _ => {}
        }
        Ok(())
    }

    fn data(&mut self, f: &Frame<'_>) -> io::Result<()> {
        let id = f.id;
        let (bytes, _) = f.fragment().map_err(|_| INVALID)?;
        let size = f.payload.len();
        self.receive.remaining = self.receive.remaining.checked_sub(size).ok_or(INVALID)?;
        // Even a cancelled stream's in-flight DATA spends connection credit.
        if let Ok(stream) = self.get(id) {
            if stream.status.is_none() || stream.remote_end {
                self.fail(id, INVALID, Some(PROTOCOL_ERROR));
            } else if size > stream.receive.remaining {
                self.fail(id, INVALID, Some(FLOW_CONTROL_ERROR));
            } else {
                stream.receive.remaining -= size;
                let before = stream.data.capacity();
                stream.data.extend(bytes);
                stream.remote_end = f.flags & END_STREAM != 0;
                stream.notify_reader();
                let growth = stream.data.capacity() - before;
                if stream.remote_end {
                    if let Some(at) = stream.closing.take() {
                        self.deadlines.remove(&(at, id));
                    }
                }
                self.stream_bytes += growth;
                self.consumed(id, size - bytes.len());
                return Ok(());
            }
        }
        self.receive.release(0, size, &mut self.output);
        Ok(())
    }

    fn headers(&mut self, f: &Frame<'_>) -> io::Result<()> {
        let id = f.id;
        let (fragment, dependent) = if f.kind == HEADERS {
            f.fragment().map_err(|_| INVALID)?
        } else {
            (f.payload, false)
        };
        if fragment.len() > MAX_RESPONSE_HEADER_BYTES {
            return Err(INVALID.into());
        }
        // A complete HEADERS block can be decoded in place. Only fragmented
        // sections need storage across reads. frame() enforces their order.
        let end = f.flags & END_STREAM != 0;
        if f.kind == HEADERS && f.flags & END_HEADERS != 0 {
            return self.decode_headers(id, fragment, dependent, end);
        }
        let block = self.block.get_or_insert_with(|| Block {
            id,
            bytes: Vec::new(),
            end,
            dependent,
            frames: 0,
        });
        block.frames += 1;
        if block.frames > FRAME_BUDGET
            || block.bytes.len() + fragment.len() > MAX_RESPONSE_HEADER_BYTES
        {
            return Err(INVALID.into());
        }
        block.bytes.extend_from_slice(fragment);
        if f.flags & END_HEADERS == 0 {
            return Ok(());
        }
        let block = self.block.take().unwrap();
        self.decode_headers(id, &block.bytes, block.dependent, block.end)
    }

    fn decode_headers(
        &mut self,
        id: u32,
        bytes: &[u8],
        dependent: bool,
        end: bool,
    ) -> io::Result<()> {
        // Decode even after a local reset, including a reset between
        // CONTINUATIONs. Every stream shares one HPACK dynamic table.
        let fields = self
            .decoder
            .decode(bytes, MAX_RESPONSE_HEADER_BYTES)
            .map_err(|_| INVALID)?;
        let Ok(stream) = self.get(id) else {
            return Ok(());
        };
        let Some(fields) = fields else {
            self.fail(id, INVALID, Some(ENHANCE_YOUR_CALM));
            return Ok(());
        };
        let had_status = stream.status.is_some();
        if dependent || stream.headers(fields, end).is_err() {
            self.fail(id, INVALID, Some(PROTOCOL_ERROR));
        } else {
            stream.notify_reader();
            let rejection = stream.extended && stream.status.is_some_and(|s| s >= 300);
            // Nonterminal headers can precede the last accepted upload
            // batch. Keep it in order until the peer finishes or resets.
            let stop_upload =
                stream.remote_end && stream.early_response() && !stream.local_end && stream.pending;
            let added = if had_status {
                stream.trailers.as_ref().map_or(0, trailer_bytes)
            } else {
                stream.head.as_ref().map_or(0, fields_bytes)
            };
            if stream.remote_end {
                if let Some(at) = stream.closing.take() {
                    self.deadlines.remove(&(at, id));
                }
            }
            self.stream_bytes += added;
            if rejection {
                self.end(id);
            } else if stop_upload {
                // Refund unsent DATA immediately. Keep the response half
                // readable until END_STREAM, then release resets the upload.
                self.cancel(id, None);
            }
        }
        Ok(())
    }
}

fn fields_bytes(fields: &Fields) -> usize {
    fields.capacity() * size_of::<crate::fields::Field>()
        + fields
            .iter()
            .map(|(name, value)| name.len() + value.capacity())
            .sum::<usize>()
}

impl Stream {
    pub(super) fn early_response(&self) -> bool {
        !self.extended && self.head.is_some()
    }

    fn buffered_bytes(&self) -> usize {
        self.data.capacity()
            + self.request.as_ref().map_or(0, Vec::capacity)
            + self.head.as_ref().map_or(0, fields_bytes)
            + self.trailers.as_ref().map_or(0, trailer_bytes)
    }

    fn notify_reader(&mut self) {
        if self.read_wait && (self.head.is_some() || !self.data.is_empty() || self.remote_end) {
            self.read_wait = false;
            self.waker.wake_by_ref();
        }
    }

    fn headers(&mut self, fields: Fields, end: bool) -> io::Result<()> {
        if self.remote_end || (self.extended && self.status.is_some_and(|s| s < 300)) {
            return Err(INVALID.into());
        }
        if self.status.is_some() {
            if !end {
                return Err(INVALID.into());
            }
            self.trailers = Some(response_trailers(fields)?);
            self.remote_end = true;
            return Ok(());
        }
        let Some(((name, value), rest)) = fields.split_first() else {
            return Err(INVALID.into());
        };
        if name.as_ref() != b":status" || value.len() != 3 || !value.iter().all(u8::is_ascii_digit)
        {
            return Err(INVALID.into());
        }
        match value[0] {
            b'1' if value != b"101" && !end && self.informational < 8 => {
                validate_fields(rest, false)?;
                self.informational += 1;
                return Ok(());
            }
            b'2' if !self.extended || !end => {}
            b'3'..=b'5' => {}
            _ => return Err(INVALID.into()),
        }
        // Final fields are validated by the common H2/H3 proxy.
        self.status = Some(std::str::from_utf8(value).unwrap().parse().unwrap());
        self.head = Some(fields);
        self.remote_end = end;
        Ok(())
    }
}
