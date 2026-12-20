//! Wire client shared by the two assembled application test suites. Request
//! helpers use static HPACK indices and short, uncompressed literals. Tests
//! can also supply raw frames and check statuses against the worker log.
use std::io::{Read, Write};

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";

pub struct H2Client<T> {
    io: T,
    scheme: u8,
    completed: Option<u32>,
    /// Connection and stream send credit after the server preface.
    pub upload_windows: [usize; 2],
}

impl<T: Read + Write> H2Client<T> {
    pub fn new(io: T, tls: bool) -> Self {
        Self::with_settings(io, tls, &[])
    }

    pub fn with_settings(io: T, tls: bool, settings: &[u8]) -> Self {
        let mut client = Self::preface(io, tls);
        client.exchange_settings(settings);
        client
    }

    pub fn exchange_settings(&mut self, settings: &[u8]) -> Vec<u8> {
        self.frame(4, 0, 0, settings);
        // The server connection preface must be a non-ACK SETTINGS frame.
        let peer = self.expect_frame(4, 0, 0);
        assert_eq!(peer.len() % 6, 0);
        for field in peer.chunks_exact(6) {
            if field[..2] == [0, 4] {
                let window = u32::from_be_bytes(field[2..].try_into().unwrap());
                assert!(window <= 0x7fff_ffff);
                self.upload_windows[1] = window as usize;
            }
        }
        self.frame(4, 1, 0, &[]);
        let mut next = self.read_frame();
        if next.0 == 8 {
            assert_eq!((next.1, next.2), (0, 0));
            let increment = u32::from_be_bytes(next.3.try_into().unwrap()) & 0x7fff_ffff;
            assert!(increment > 0);
            self.upload_windows[0] += increment as usize;
            assert!(self.upload_windows[0] <= 0x7fff_ffff);
            next = self.read_frame();
        }
        assert_eq!(next, (4, 1, 0, Vec::new()));
        peer
    }

    /// Stop before the first frame to allow malformed handshake tests.
    pub fn preface(mut io: T, tls: bool) -> Self {
        io.write_all(&PREFACE[..24]).unwrap();
        Self {
            io,
            scheme: if tls { 0x87 } else { 0x86 },
            completed: None,
            upload_windows: [65_535; 2],
        }
    }

    pub fn frame(&mut self, kind: u8, flags: u8, id: u32, data: &[u8]) {
        assert!(data.len() <= 16_384);
        let mut frame = Vec::with_capacity(9 + data.len());
        frame.extend_from_slice(&(data.len() as u32).to_be_bytes()[1..]);
        frame.extend_from_slice(&[kind, flags]);
        frame.extend_from_slice(&id.to_be_bytes());
        frame.extend_from_slice(data);
        self.io.write_all(&frame).unwrap();
        self.io.flush().unwrap();
    }

    /// POST leaves the stream open for DATA. GET and HEAD have no body.
    pub fn request(&mut self, id: u32, method: &str, host: &str, path: &str) {
        let mut block = match method {
            "GET" => vec![0x82],
            "POST" => vec![0x83],
            "HEAD" => b"\x02\x04HEAD".to_vec(),
            _ => panic!("unsupported test method: {method}"),
        };
        block.push(self.scheme);
        for (name, value) in [(1, host), (4, path)] {
            assert!(value.len() < 127);
            block.extend_from_slice(&[name, value.len() as u8]);
            block.extend_from_slice(value.as_bytes());
        }
        self.frame(1, if method == "POST" { 4 } else { 5 }, id, &block);
    }

    pub fn read_frame(&mut self) -> (u8, u8, u32, Vec<u8>) {
        let mut header = [0; 9];
        self.io.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        assert!(len <= 16_384, "invalid frame length: {len}");
        let id = u32::from_be_bytes(header[5..].try_into().unwrap()) & 0x7fff_ffff;
        let mut payload = vec![0; len];
        self.io.read_exact(&mut payload).unwrap();
        (header[3], header[4], id, payload)
    }

    pub fn expect_frame(&mut self, kind: u8, flags: u8, id: u32) -> Vec<u8> {
        let (ty, bits, stream, payload) = self.read_frame();
        assert_eq!((ty, bits, stream), (kind, flags, id), "{payload:?}");
        payload
    }

    /// Expect one response while any other submitted requests remain pending.
    pub fn body(&mut self, expected: u32) -> Vec<u8> {
        self.read_body(expected, false)
    }

    pub fn read_body(&mut self, expected: u32, mut headers: bool) -> Vec<u8> {
        let mut body = Vec::new();
        for _ in 0..256 {
            let (kind, flags, id, payload) = self.read_frame();
            match kind {
                8 => continue, // WINDOW_UPDATE
                // A completed response to an unfinished upload (e.g. 408)
                // may be followed by RST_STREAM(NO_ERROR) for that stream.
                3 if self.completed == Some(id) && flags == 0 && payload == [0; 4] => {
                    self.completed = None;
                    continue;
                }
                1 if !headers => {
                    assert!(flags & 4 != 0 && !payload.is_empty());
                    headers = true;
                }
                0 if headers => {
                    body.extend_from_slice(&payload);
                    if !payload.is_empty() && flags & 1 == 0 {
                        // Return both credits so files can cross the default window.
                        let credit = (payload.len() as u32).to_be_bytes();
                        self.frame(8, 0, 0, &credit);
                        self.frame(8, 0, id, &credit);
                    }
                }
                _ => panic!("unexpected frame type {kind}, flags {flags}, stream {id}"),
            }
            assert_eq!(id, expected, "unexpected response stream");
            if flags & 1 != 0 {
                self.completed = Some(id);
                return body;
            }
        }
        panic!("missing END_STREAM on stream {expected}");
    }
}
