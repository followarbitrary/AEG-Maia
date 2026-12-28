//! One FastCGI responder request per connection. Only STDOUT reaches HTTP.
use super::super::request::hop_by_hop;
use crate::Header;
use crate::types::{MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, is_token, valid_header_value};
use std::io::{self, ErrorKind, Read};

const STDOUT: u8 = 6;
const STDERR: u8 = 7;
const END_REQUEST: u8 = 3;
const BLOCK: usize = 8192;

thread_local! {
    // Only the prefix up to Records::end belongs to the current response.
    static READ_BLOCK: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid FastCGI response")
}

#[derive(Debug)]
pub(super) struct Head {
    pub(super) status: u16,
    pub(super) headers: Vec<Header>,
    pub(super) length: Option<u64>,
    pub(super) cache_veto: bool,
}

#[derive(Default)]
struct Records {
    wire: Vec<u8>,
    start: usize,
    end: usize,
    stdout: usize,
    skip: usize,
    stdout_closed: bool,
    stderr_closed: bool,
    done: bool,
}

// Bound both system calls and work on coalesced records in a single poll.
struct Budget {
    reads: usize,
    records: usize,
}

impl Budget {
    fn new() -> Self {
        Self {
            reads: 8,
            records: 64,
        }
    }
}

impl Drop for Records {
    fn drop(&mut self) {
        if self.wire.len() == BLOCK {
            READ_BLOCK.set(std::mem::take(&mut self.wire));
        }
    }
}

impl Records {
    fn ensure(&mut self, n: usize, input: &mut impl Read, budget: &mut Budget) -> io::Result<()> {
        while self.end - self.start < n {
            budget.reads = budget.reads.checked_sub(1).ok_or(ErrorKind::Interrupted)?;
            if self.wire.is_empty() {
                self.wire = READ_BLOCK.take();
                self.wire.resize(BLOCK, 0);
            }
            self.wire.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
            let count = input.read(&mut self.wire[self.end..])?;
            if count == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            self.end += count;
        }
        Ok(())
    }

    fn consume(&mut self, n: usize) {
        self.stdout -= n;
        self.start += n;
    }

    // The last STDOUT can arrive with END_REQUEST. Try the normal parser
    // past the payload without any socket reads. A split or invalid tail
    // leaves the streaming cursor unchanged, including its final-byte check.
    fn check_buffered_end(&mut self, mut budget: Budget) {
        let start = self.start + self.stdout;
        if start + self.skip + 16 > self.end {
            return;
        }
        budget.reads = 0;
        let mut tail = Self {
            wire: std::mem::take(&mut self.wire),
            start,
            end: self.end,
            skip: self.skip,
            stderr_closed: self.stderr_closed,
            ..Self::default()
        };
        if let Ok([]) = tail.next(&mut io::empty(), &mut budget) {
            // next() still serves the current STDOUT before reporting EOF.
            self.done = true;
            self.skip = 0;
        }
        self.wire = std::mem::take(&mut tail.wire);
    }

    // Strip padding and STDERR incrementally. An empty slice means that
    // END_REQUEST, including its own padding, has been fully consumed.
    fn next(&mut self, input: &mut impl Read, budget: &mut Budget) -> io::Result<&[u8]> {
        loop {
            if self.stdout != 0 {
                self.ensure(1, input, budget)?;
                return Ok(&self.wire[self.start..self.end.min(self.start + self.stdout)]);
            }
            if self.skip != 0 {
                self.ensure(1, input, budget)?;
                let n = self.skip.min(self.end - self.start);
                self.start += n;
                self.skip -= n;
                continue;
            }
            if self.done {
                return Ok(&[]);
            }
            budget.records = budget
                .records
                .checked_sub(1)
                .ok_or(ErrorKind::Interrupted)?;
            self.ensure(8, input, budget)?;
            let [1, kind, 0, 1, hi, lo, padding, _] = self.wire[self.start..self.start + 8] else {
                return Err(invalid());
            };
            let size = usize::from(u16::from_be_bytes([hi, lo]));
            match kind {
                STDOUT if !self.stdout_closed => {
                    self.stdout = size;
                    self.stdout_closed = size == 0;
                }
                STDERR if !self.stderr_closed => {
                    self.skip = size;
                    self.stderr_closed = size == 0;
                }
                // PHP-FPM can omit the empty STDOUT terminator. Check
                // protocolStatus here. appStatus is the CGI exit code.
                END_REQUEST if size == 8 => {
                    self.ensure(16, input, budget)?;
                    if self.wire[self.start + 12] != 0 {
                        return Err(invalid());
                    }
                    self.done = true;
                    self.start += 8;
                }
                _ => return Err(invalid()),
            }
            self.skip += usize::from(padding);
            self.start += 8;
        }
    }
}

#[derive(Default)]
pub(super) struct Decoder {
    records: Records,
    fields: Vec<u8>,
    pub(super) head_request: bool,
    bodyless: Option<Head>,
    remaining: Option<u64>,
    last: Option<u8>,
}

impl Decoder {
    pub(super) fn new(head_request: bool) -> Self {
        Self {
            head_request,
            ..Self::default()
        }
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.records.wire.capacity()
            + self.fields.capacity()
            + self
                .bodyless
                .as_ref()
                .map_or(0, |head| crate::types::trailer_bytes(&head.headers))
    }

    pub(super) fn body_buffered(&self) -> bool {
        self.records.done && self.records.stdout != 0
    }

    pub(super) fn read_head(&mut self, input: &mut impl Read) -> io::Result<Option<Head>> {
        match self.poll_head(input) {
            Ok(head) => Ok(Some(head)),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn poll_head(&mut self, input: &mut impl Read) -> io::Result<Head> {
        let mut budget = Budget::new();
        loop {
            let data = self.records.next(input, &mut budget)?;
            if data.is_empty() {
                return self.bodyless.take().ok_or_else(invalid);
            }
            if self.bodyless.is_some() {
                if !self.head_request {
                    return Err(invalid());
                }
                let n = data.len();
                self.records.consume(n);
                continue;
            }
            // CGI permits both LF and CRLF. Scan only new bytes, including
            // when a line or the empty separator spans multiple records.
            let mut n = 0;
            let mut complete = false;
            for part in data.split_inclusive(|&byte| byte == b'\n') {
                if self.fields.len() + part.len() > MAX_RESPONSE_HEADER_BYTES {
                    return Err(invalid());
                }
                self.fields.extend_from_slice(part);
                n += part.len();
                if self.fields.ends_with(b"\n\n") || self.fields.ends_with(b"\n\r\n") {
                    complete = true;
                    break;
                }
            }
            self.records.consume(n);
            if complete {
                let head = parse(&std::mem::take(&mut self.fields))?;
                if crate::response::send_body(head.status, head.length, self.head_request) {
                    if head.length.is_some_and(|n| n < self.records.stdout as u64) {
                        return Err(invalid());
                    }
                    if head.length == Some(self.records.stdout as u64) {
                        self.records.check_buffered_end(budget);
                    }
                    self.remaining = head.length;
                    return Ok(head);
                }
                // No body reader will be called for these responses.
                self.bodyless = Some(head);
            }
        }
    }

    pub(super) fn read_body(&mut self, input: &mut impl Read, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let buffered = self.body_buffered();
        let mut budget = Budget::new();
        loop {
            let data = self.records.next(input, &mut budget)?;
            if data.is_empty() {
                if self.remaining.is_some_and(|n| n != 0) {
                    return Err(invalid());
                }
                if let Some(byte) = self.last.take() {
                    out[0] = byte;
                    return Ok(1);
                }
                return Ok(0);
            }
            let n = out.len().min(data.len());
            if let Some(left) = &mut self.remaining {
                if data.len() as u64 > *left {
                    return Err(invalid());
                }
                *left -= n as u64;
                // A fixed-length HTTP body ends without another read. Hold
                // its final byte until END_REQUEST validates the exchange.
                if *left == 0 && !buffered {
                    self.last = Some(data[n - 1]);
                }
            }
            let deliver = n - usize::from(self.last.is_some());
            out[..deliver].copy_from_slice(&data[..deliver]);
            self.records.consume(n);
            if deliver != 0 {
                return Ok(deliver);
            }
        }
    }
}

fn parse(bytes: &[u8]) -> io::Result<Head> {
    let mut headers = super::super::response::take_fields();
    let mut nominated = Vec::new();
    let mut status = None;
    let mut length = None;
    let mut location = false;
    let mut content_type = false;
    let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    for (i, line) in text.lines().enumerate() {
        if line.is_empty() && i != 0 {
            break;
        }
        let (name, value) = line.split_once(':').ok_or_else(invalid)?;
        if i >= MAX_HEADERS || !is_token(name) || !valid_header_value(value) {
            return Err(invalid());
        }
        let value = value.trim_matches([' ', '\t']);
        match name {
            _ if name.eq_ignore_ascii_case("status") => {
                let (code, _) = value.split_once(' ').unwrap_or((value, ""));
                if status.is_some() || code.len() != 3 || !code.bytes().all(|c| c.is_ascii_digit())
                {
                    return Err(invalid());
                }
                status = Some(code.parse::<u16>().map_err(|_| invalid())?);
                continue;
            }
            _ if name.eq_ignore_ascii_case("content-length") => {
                if length.is_some() || !value.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(invalid());
                }
                length = Some(value.parse::<u64>().map_err(|_| invalid())?);
                continue;
            }
            _ if name.eq_ignore_ascii_case("transfer-encoding") => return Err(invalid()),
            _ if name.eq_ignore_ascii_case("connection")
                || name.eq_ignore_ascii_case("proxy-connection") =>
            {
                for field in value.split(',').map(|s| s.trim_matches([' ', '\t'])) {
                    if !is_token(field)
                        || nominated.len() >= MAX_HEADERS
                        || field.eq_ignore_ascii_case("content-length")
                        || field.eq_ignore_ascii_case("status")
                        || field.eq_ignore_ascii_case("location")
                        || field.eq_ignore_ascii_case("content-type")
                    {
                        return Err(invalid());
                    }
                    nominated.push(field);
                }
                continue;
            }
            _ if name.eq_ignore_ascii_case("location") => {
                if location || value.is_empty() {
                    return Err(invalid());
                }
                location = true;
            }
            _ if name.eq_ignore_ascii_case("content-type") => {
                if content_type || value.is_empty() {
                    return Err(invalid());
                }
                content_type = true;
            }
            _ if name.eq_ignore_ascii_case("x-request-id") || hop_by_hop(name) => continue,
            _ => {}
        }
        headers.push(name, value);
    }
    let mut headers = headers.finish();
    for header in &mut headers {
        header.name.make_ascii_lowercase();
    }
    // Nominations can hide cache policy such as Cache-Control or Vary.
    let before = headers.len();
    headers.retain(|h| {
        !nominated
            .iter()
            .any(|name| h.name.eq_ignore_ascii_case(name))
    });
    let status = status.unwrap_or(if location { 302 } else { 200 });
    let bytes: usize = headers
        .iter()
        .map(|h| h.name.len() + h.value.len() + 4)
        .sum();
    let (max_headers, max_bytes) = crate::config::response_limits(false);
    if !(200..=599).contains(&status)
        || (status == 204 && length.is_some())
        || (status == 205 && length.is_some_and(|n| n != 0))
        || headers.len() > max_headers
        || bytes > max_bytes
    {
        return Err(invalid());
    }
    Ok(Head {
        status,
        length,
        cache_veto: headers.len() != before,
        headers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(kind: u8, body: &[u8]) -> Vec<u8> {
        let [hi, lo] = u16::try_from(body.len()).unwrap().to_be_bytes();
        let mut wire = vec![1, kind, 0, 1, hi, lo, 2, 0];
        wire.extend_from_slice(body);
        wire.extend_from_slice(b"xx");
        wire
    }

    fn end() -> Vec<u8> {
        record(END_REQUEST, &[0; 8])
    }

    #[test]
    fn reused_read_block_exposes_only_the_new_input() {
        let mut decoder = Decoder::new(false);
        let wire = [record(STDOUT, b"Content-Length: 3\n\nold"), end()].concat();
        decoder.read_head(&mut wire.as_slice()).unwrap().unwrap();
        let address = decoder.records.wire.as_ptr();
        drop(decoder);
        let bytes = READ_BLOCK.take();
        assert_eq!(bytes.as_ptr(), address);
        READ_BLOCK.set(bytes);
        let mut next = Decoder::new(false);
        assert_eq!(next.buffered_bytes(), 0);
        assert!(next.read_head(&mut &wire[..12]).is_err());
        assert_eq!(next.records.wire.as_ptr(), address);
    }

    #[test]
    fn reuse_scrubbed_fields_with_normalized_names_and_no_extra_headers() {
        let old = parse(b"X-Tag: old\nX-Extra: stale\n\n").unwrap().headers;
        let address = old.as_ptr();
        super::super::super::response::recycle_fields(old);
        let head = parse(b"X-TAG: new\ncOnTent-Length: 2\n\n").unwrap();
        assert_eq!(head.headers.as_ptr(), address);
        assert_eq!(head.headers.len(), 1);
        assert_eq!(head.headers[0].name, "x-tag");
        assert_eq!(head.headers[0].value, "new");
        assert_eq!(head.length, Some(2));
    }

    #[test]
    fn special_end_to_end_fields_survive_validation_and_reuse() {
        let head = parse(b"lOcAtIoN: /other\r\nContent-TYPE: text/plain\r\n\r\n").unwrap();
        assert_eq!(head.status, 302);
        assert_eq!(head.headers.len(), 2);
        assert_eq!(head.headers[0].name, "location");
        assert_eq!(head.headers[0].value, "/other");
        assert_eq!(head.headers[1].name, "content-type");
        assert_eq!(head.headers[1].value, "text/plain");
    }

    #[test]
    fn validated_fixed_response_reads_in_one_call_or_smaller_slices() {
        for suffix in [
            end(),
            [record(STDERR, b"notice"), record(STDOUT, b""), end()].concat(),
        ] {
            let wire = [record(STDOUT, b"Content-Length: 3\r\n\r\nabc"), suffix].concat();
            for size in [1, 2, 3, 8] {
                let mut input = wire.as_slice();
                let mut decoder = Decoder::new(false);
                decoder.read_head(&mut input).unwrap().unwrap();
                assert!(decoder.body_buffered());
                let mut buf = [0; 8];
                let mut rest = b"abc".as_slice();
                while !rest.is_empty() {
                    let n = decoder.read_body(&mut input, &mut buf[..size]).unwrap();
                    assert_eq!(n, rest.len().min(size));
                    assert_eq!(&buf[..n], &rest[..n]);
                    rest = &rest[n..];
                }
                assert_eq!(decoder.read_body(&mut input, &mut buf).unwrap(), 0);
            }
        }
    }

    #[test]
    fn incomplete_or_invalid_tail_still_withholds_the_last_byte() {
        let stdout = record(STDOUT, b"Content-Length: 2\n\nok");
        let wire = [stdout.clone(), end()].concat();
        for split in stdout.len()..wire.len() {
            let mut decoder = Decoder::new(false);
            decoder.read_head(&mut &wire[..split]).unwrap().unwrap();
            assert!(!decoder.body_buffered());
            let mut buf = [0; 2];
            assert_eq!(decoder.read_body(&mut io::empty(), &mut buf).unwrap(), 1);
            assert_eq!(
                decoder
                    .read_body(&mut &wire[split..], &mut buf[1..])
                    .unwrap(),
                1
            );
            assert_eq!(&buf, b"ok");
        }
        let mut bad_status = end();
        bad_status[12] = 2;
        let mut bad_id = end();
        bad_id[3] = 2;
        for suffix in [
            end()[..17].to_vec(), // Missing final padding byte.
            bad_status,
            bad_id,
            [record(STDOUT, b"extra"), end()].concat(),
        ] {
            let wire = [stdout.clone(), suffix].concat();
            let mut input = wire.as_slice();
            let mut decoder = Decoder::new(false);
            decoder.read_head(&mut input).unwrap().unwrap();
            assert!(!decoder.body_buffered());
            let mut buf = [0; 2];
            assert_eq!(decoder.read_body(&mut input, &mut buf).unwrap(), 1);
            assert_eq!(buf[0], b'o');
            assert!(decoder.read_body(&mut input, &mut buf).is_err());
        }
    }

    #[test]
    fn fragmented_records_and_headers_keep_binary_output_and_drop_diagnostics() {
        let wire = [
            record(STDOUT, b"Status: 201 Created\r\nSet-Coo"),
            record(STDERR, b"private diagnostic"),
            record(
                STDOUT,
                b"kie: a=1\r\nSet-Cookie: b=2\r\nConnection: X-Internal\r\n",
            ),
            record(
                STDOUT,
                b"Keep-Alive: 1\r\nX-Internal: private\r\nX-Request-Id: bad\r\n\r",
            ),
            record(STDOUT, b"\n\0a\xff"),
            record(STDOUT, b""),
            end(),
        ]
        .concat();
        let mut decoder = Decoder::new(false);
        let mut head = None;
        let mut body = Vec::new();
        for byte in wire {
            // One byte per readiness notification. There is no transport EOF.
            struct Byte(Option<u8>);
            impl Read for Byte {
                fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                    out[0] = self.0.take().ok_or(ErrorKind::WouldBlock)?;
                    Ok(1)
                }
            }
            let mut read = Byte(Some(byte));
            if head.is_none() {
                head = decoder.read_head(&mut read).unwrap();
            } else {
                let mut out = [0; 8];
                match decoder.read_body(&mut read, &mut out) {
                    Ok(n) => body.extend_from_slice(&out[..n]),
                    Err(e) => assert_eq!(e.kind(), ErrorKind::WouldBlock),
                }
            }
        }
        let head = head.unwrap();
        assert_eq!((head.status, head.length), (201, None));
        assert_eq!(
            head.headers
                .iter()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect::<Vec<_>>(),
            [("set-cookie", "a=1"), ("set-cookie", "b=2")]
        );
        assert_eq!(body, b"\0a\xff");
        assert_eq!(decoder.read_body(&mut io::empty(), &mut [0]).unwrap(), 0);
    }

    #[test]
    fn validate_end_before_delivering_last_fixed_byte_or_bodyless_head() {
        let mut decoder = Decoder::new(false);
        let mut wire = record(STDOUT, b"Content-Length: 3\n\nabc");
        let mut input = wire.as_slice();
        let head = decoder.read_head(&mut input).unwrap().unwrap();
        assert_eq!((head.status, head.length), (200, Some(3)));
        let mut out = [0; 4];
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 2);
        assert_eq!(&out[..2], b"ab");
        // PHP-FPM can send END_REQUEST directly after nonempty STDOUT.
        wire = end();
        assert_eq!(
            decoder.read_body(&mut wire.as_slice(), &mut out).unwrap(),
            1
        );
        assert_eq!(out[0], b'c');
        for bytes in [
            b"Content-Length: 0\n\n".as_slice(),
            b"Status: 204 No Content\r\n\r\n",
        ] {
            assert!(
                Decoder::new(false)
                    .read_head(&mut record(STDOUT, bytes).as_slice())
                    .is_err()
            );
        }
        let wire = [
            record(STDOUT, b"Location: /other\nContent-Length: 12\n\n"),
            end(),
        ]
        .concat();
        let head = Decoder::new(true)
            .read_head(&mut wire.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!((head.status, head.length), (302, Some(12)));
    }

    #[test]
    fn rejects_malformed_or_oversized_cgi_fields() {
        for fields in [
            "Status: 101 Switching Protocols",
            "Status: 200bad",
            "Status: 200\nStatus: 200",
            "Content-Length: +2",
            "Content-Length: 1\nContent-Length: 2",
            "Transfer-Encoding: chunked",
            "X Test: x",
            "X-Test: a\rb",
            "X: v\0",
            "Connection: content-length",
            "Connection: location\nLocation: /moved",
            "Location:",
            "Content-Type: a\nContent-Type: b",
            &"X: a\n".repeat(65),
            &format!("X: {}", "x".repeat(16384)),
        ] {
            let wire = [record(STDOUT, format!("{fields}\n\n").as_bytes()), end()].concat();
            assert_eq!(
                Decoder::new(false)
                    .read_head(&mut wire.as_slice())
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData,
                "{fields}"
            );
        }
    }

    #[test]
    fn reject_declared_overrun_before_sending_head() {
        let wire = record(STDOUT, b"Content-Length: 1\n\nxx");
        // The record length already proves the overrun, even before the body arrives.
        assert_eq!(
            Decoder::new(false)
                .read_head(&mut &wire[..wire.len() - 4])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn rejects_record_errors_and_length_mismatches() {
        for mut first in [
            vec![2, STDOUT, 0, 1, 0, 0, 0, 0],
            vec![1, STDOUT, 0, 2, 0, 0, 0, 0],
            record(1, b""),
            record(STDOUT, b""),
            end(),
        ] {
            first.extend(record(STDOUT, b"Status: 200\n\n"));
            assert!(
                Decoder::new(false)
                    .read_head(&mut first.as_slice())
                    .is_err()
            );
        }
        for tail in [
            vec![],
            end(),
            record(END_REQUEST, &[0; 7]),
            record(STDOUT, b"xx"),
            [record(STDOUT, b""), record(STDOUT, b"x"), end()].concat(),
            [
                record(STDOUT, b"x"),
                record(END_REQUEST, &[0, 0, 0, 0, 2, 0, 0, 0]),
            ]
            .concat(),
            [record(STDOUT, b"x"), end()[..17].to_vec()].concat(),
        ] {
            let wire = [record(STDOUT, b"Content-Length: 1\r\n\r\n"), tail].concat();
            let mut decoder = Decoder::new(false);
            let mut input = wire.as_slice();
            decoder.read_head(&mut input).unwrap().unwrap();
            assert!(decoder.read_body(&mut input, &mut [0; 8]).is_err());
        }
    }

    #[test]
    fn many_diagnostics_yield_and_large_body_streams_in_constant_space() {
        let wire = [
            record(STDERR, b"message").repeat(100),
            record(STDOUT, b"Content-Type: text/plain\n\n"),
            record(STDOUT, &vec![b'x'; 65535]),
            end(),
        ]
        .concat();
        let mut input = wire.as_slice();
        let mut decoder = Decoder::new(false);
        assert_eq!(
            decoder.read_head(&mut input).unwrap_err().kind(),
            ErrorKind::Interrupted
        );
        while let Err(e) = decoder.read_head(&mut input) {
            assert_eq!(e.kind(), ErrorKind::Interrupted);
        }
        let mut n = 0;
        let mut out = [0; 997];
        loop {
            let size = decoder.read_body(&mut input, &mut out).unwrap();
            assert!(decoder.buffered_bytes() <= 8192);
            if size == 0 {
                break;
            }
            assert!(out[..size].iter().all(|&b| b == b'x'));
            n += size;
        }
        assert_eq!(n, 65535);
    }
}
