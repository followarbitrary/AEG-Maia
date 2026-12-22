//! One outstanding job per response. The worker handles socket readiness,
//! while potentially blocking page faults stay on the bounded file pool.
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
    fn send(&mut self, sender: &mut FileSender, offset: u64, size: usize) -> io::Result<usize> {
        let file = match self {
            Self::File(file) => file,
            // The descriptor is shared. The fallback reader also uses its own
            // position, so no send or fallback ever changes the file cursor.
            #[cfg(target_os = "linux")]
            Self::Snapshot(reader) => return sender.send_at(reader.file(), offset, size),
        };
        let result = sender.send_at(file, offset, size);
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
    ready: Option<(Slot, Source)>,
    sender: Option<FileSender>,
    pending: Option<Pending<Completion>>,
    offset: u64,
    length: u64,
    waker: Waker,
}

impl Transfer {
    pub(super) fn new(slot: Slot, source: Source, length: u64, waker: Waker) -> Self {
        Self {
            ready: Some((slot, source)),
            sender: None,
            pending: None,
            offset: 0,
            length,
            waker,
        }
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.length - self.offset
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
            if n == 0 || n as u64 > self.length - self.offset {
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
        let size = (self.length - offset).min(QUANTUM) as usize;
        self.pending = Some(slot.submit(&self.waker, move || {
            let result = source.send(&mut sender, offset, size);
            (source, sender, result)
        })?);
        Ok(None)
    }

    pub(crate) fn into_cache_reader(
        self,
        worker: &crate::ExchangeContext,
    ) -> (Box<dyn Read + Send>, usize) {
        debug_assert_eq!(self.offset, 0);
        let (block_size, credit) = worker.files.read_block(self.length);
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
