//! One outstanding job per response. Linux can also send a recently read
//! small file in the worker, within the connection's current I/O budget.
use super::{FileReader, LargeBlock, Pending, Slot};
use aeg_maia::net::FileSender;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::task::Waker;

// Independent of the worker's copy budget. Return to the pool queue after
// each batch so one hot file cannot monopolize a file thread.
const QUANTUM: u64 = 256 * 1024;

// Move the owner into each pool job. A cancelled request can release queued
// work, but an in-progress send must keep the descriptor and cache charge live.
pub(super) enum Source {
    File(File),
    #[cfg(target_os = "linux")]
    Snapshot(crate::cache::SnapshotReader),
}

impl Source {
    fn send(
        &mut self,
        offset: u64,
        size: usize,
        send_at: impl FnOnce(&File, u64, usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let file = match self {
            Self::File(file) => file,
            // The descriptor is shared. The fallback reader also uses its own
            // position, so no send or fallback ever changes the file cursor.
            #[cfg(target_os = "linux")]
            Self::Snapshot(reader) => return send_at(reader.file(), offset, size),
        };
        let result = send_at(file, offset, size);
        if offset != 0
            && result
                .as_ref()
                .is_err_and(|e| e.kind() == io::ErrorKind::Unsupported)
        {
            // Resume ordinary reads on the same validated descriptor.
            file.seek(SeekFrom::Start(offset))
                .map_err(io::Error::other)?;
        }
        result
    }
}

type Completion = (Source, FileSender, io::Result<usize>);

pub struct Transfer {
    #[cfg(target_os = "linux")]
    warm: Option<super::hot::Warm>,
    ready: Option<(Slot, Source)>,
    sender: Option<FileSender>,
    pending: Option<Pending<Completion>>,
    offset: u64,
    end: u64,
    waker: Waker,
}

impl Transfer {
    pub(super) fn new(
        slot: Slot,
        source: Source,
        bytes: std::ops::Range<u64>,
        waker: Waker,
    ) -> Self {
        Self {
            #[cfg(target_os = "linux")]
            warm: None,
            ready: Some((slot, source)),
            sender: None,
            pending: None,
            offset: bytes.start,
            end: bytes.end,
            waker,
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn small(
        slot: Slot,
        file: File,
        length: u64,
        waker: Waker,
        warm: super::hot::Warm,
    ) -> Self {
        let mut transfer = Self::new(slot, Source::File(file), 0..length, waker);
        transfer.warm = Some(warm);
        transfer
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn inline(&self) -> bool {
        // A stalled header or a slow client may outlive the warm hint.
        self.warm
            .as_ref()
            .is_some_and(|hint| hint.at.elapsed() < super::hot::MAX_AGE)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn small_file(&self) -> bool {
        self.warm.is_some()
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn expire_warm_hint(&mut self) {
        self.warm.as_mut().unwrap().at -= super::hot::MAX_AGE;
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn send_small(
        &mut self,
        budget: usize,
        send_at: impl FnOnce(&File, u64, usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        debug_assert!(self.small_file() && self.pending.is_none() && budget > 0);
        // Keep only the offset across inline retries. Once the warm hint
        // expires, poll() can reserve an off-thread sender at that offset.
        debug_assert!(self.sender.is_none());
        let size = budget.min(self.remaining() as usize);
        let (_, source) = self.ready.as_mut().ok_or(io::ErrorKind::BrokenPipe)?;
        let n = source.send(self.offset, size, send_at)?;
        if n == 0 || n > size {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if n as u64 == self.end {
            // A short write or a resumed transfer cannot renew a warm hint.
            if let Some(hint) = &mut self.warm {
                hint.complete();
            }
        }
        self.offset += n as u64;
        Ok(n)
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.end - self.offset
    }

    /// None means the pool will wake us. WouldBlock is socket backpressure.
    pub(crate) fn poll(
        &mut self,
        sender: impl FnOnce() -> io::Result<FileSender>,
    ) -> io::Result<Option<usize>> {
        if let Some(task) = &self.pending {
            let Some((slot, (source, sender, result))) = task.take(&self.waker) else {
                return Ok(None);
            };
            self.pending = None;
            self.ready = Some((slot, source));
            self.sender = Some(sender);
            let n = result?;
            if n == 0 || n as u64 > self.end - self.offset {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.offset += n as u64;
            return Ok(Some(n));
        }
        let mut sender = match self.sender.take() {
            Some(sender) => sender,
            None => sender()?,
        };
        let (slot, mut source) = self.ready.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let offset = self.offset;
        let size = (self.end - offset).min(QUANTUM) as usize;
        self.pending = Some(slot.submit(&self.waker, move || {
            let result = source.send(offset, size, |file, at, len| sender.send_at(file, at, len));
            (source, sender, result)
        })?);
        Ok(None)
    }

    pub(crate) fn into_cache_reader(
        self,
        worker: &crate::ExchangeContext,
    ) -> (Box<dyn Read + Send>, usize) {
        let (block_size, credit) = worker.files.read_block(self.remaining());
        (self.into_reader(block_size, credit), block_size)
    }

    pub(crate) fn fallback(self, block_size: usize) -> Box<dyn Read + Send> {
        self.into_reader(block_size, None)
    }

    fn into_reader(
        mut self,
        block_size: usize,
        credit: Option<LargeBlock>,
    ) -> Box<dyn Read + Send> {
        let (slot, source) = self.ready.take().expect("no outstanding transfer");
        match source {
            Source::File(file) => Box::new(FileReader::new(
                slot,
                file,
                self.remaining(),
                self.waker,
                block_size,
                credit,
            )),
            #[cfg(target_os = "linux")]
            Source::Snapshot(mut reader) => {
                reader.set_offset(self.offset);
                Box::new(reader)
            }
        }
    }
}
