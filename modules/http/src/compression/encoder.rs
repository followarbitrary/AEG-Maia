//! Adapt a pull-based, potentially nonblocking reader to incremental writers.
//! Drain one encoded block before touching the source again. The writer never
//! sees WouldBlock, so an input prefix cannot be lost on a readiness retry.
use super::Coding;
use brotli::CompressorWriter;
use flate2::{Compression, write::GzEncoder};
use std::io::{self, Read, Write};

const BLOCK: usize = 8192;

enum Encoder {
    Gzip(GzEncoder<Vec<u8>>),
    Brotli(Box<CompressorWriter<Vec<u8>>>),
    Finished(Vec<u8>),
}

impl Encoder {
    fn new(coding: Coding) -> Self {
        let out = Vec::with_capacity(BLOCK + 256);
        match coding {
            Coding::Gzip => Self::Gzip(GzEncoder::new(out, Compression::fast())),
            Coding::Brotli => Self::Brotli(Box::new(CompressorWriter::new(out, BLOCK, 1, 16))),
        }
    }

    fn output(&mut self) -> &mut Vec<u8> {
        match self {
            Self::Gzip(writer) => writer.get_mut(),
            Self::Brotli(writer) => writer.get_mut(),
            Self::Finished(out) => out,
        }
    }

    fn write(&mut self, input: &[u8], flush: bool) -> io::Result<()> {
        let writer: &mut dyn Write = match self {
            Self::Gzip(writer) => writer,
            Self::Brotli(writer) => writer,
            Self::Finished(_) => unreachable!(),
        };
        writer.write_all(input)?;
        if flush {
            writer.flush()?;
        }
        Ok(())
    }

    fn finish(self) -> io::Result<Vec<u8>> {
        match self {
            Self::Gzip(writer) => writer.finish(),
            Self::Brotli(writer) => Ok(writer.into_inner()),
            Self::Finished(out) => Ok(out),
        }
    }
}

pub(super) fn buffered(coding: Coding, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = Encoder::new(coding);
    encoder.write(bytes, false)?;
    encoder.finish()
}

pub(super) struct Reader {
    source: Box<dyn Read + Send>,
    remaining: Option<u64>,
    asynchronous: bool,
    encoder: Encoder,
    sent: usize,
}

impl Reader {
    pub(super) fn new(
        coding: Coding,
        source: Box<dyn Read + Send>,
        remaining: Option<u64>,
        asynchronous: bool,
    ) -> Self {
        Self {
            source,
            remaining,
            asynchronous,
            encoder: Encoder::new(coding),
            sent: 0,
        }
    }

    fn fill(&mut self) -> io::Result<()> {
        let mut input = [0u8; BLOCK];
        let limit = self.remaining.unwrap_or(u64::MAX).min(BLOCK as u64) as usize;
        let n = match self.source.read(&mut input[..limit]) {
            // A synchronous reader cannot arm a wakeup. Charging the
            // encoder through an exchange must not change that contract.
            Err(e) if !self.asynchronous && e.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::ErrorKind::InvalidData.into());
            }
            other => other?,
        };
        if n > limit || (n == 0 && self.remaining.is_some()) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining -= n as u64;
        }
        let done = n == 0 || self.remaining == Some(0);
        if n != 0 {
            self.encoder.write(&input[..n], !done)?;
        }
        if done {
            let encoder = std::mem::replace(&mut self.encoder, Encoder::Finished(Vec::new()));
            self.encoder = Encoder::Finished(encoder.finish()?);
        }
        Ok(())
    }
}

impl Read for Reader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.sent == self.encoder.output().len() {
            if matches!(self.encoder, Encoder::Finished(_)) {
                return Ok(0);
            }
            self.sent = 0;
            self.encoder.output().clear();
            self.fill()?;
        }
        let n = (&self.encoder.output()[self.sent..]).read(out)?;
        self.sent += n;
        Ok(n)
    }
}
