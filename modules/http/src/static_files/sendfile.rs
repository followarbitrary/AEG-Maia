//! One outstanding job per response. The worker handles socket readiness,
//! while potentially blocking page faults stay on the bounded file pool.
use super::{Block, FileReader, Pending, Slot};
use aeg_maia::net::FileSender;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::task::Waker;

// Independent of the worker's copy budget. Return to the pool queue after
// each batch so one hot file cannot monopolize a file thread.
const QUANTUM: u64 = 256 * 1024;

type Completion = (File, FileSender, io::Result<usize>);

pub struct Transfer {
    ready: Option<(Slot, File)>,
    sender: Option<FileSender>,
    pending: Option<Pending<Completion>>,
    offset: u64,
    length: u64,
    waker: Waker,
}

impl Transfer {
    pub(super) fn new(slot: Slot, file: File, length: u64, waker: Waker) -> Self {
        Self {
            ready: Some((slot, file)),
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
            let Some((slot, (file, sender, result))) = task.take(&self.waker) else {
                return Ok(None);
            };
            self.pending = None;
            self.ready = Some((slot, file));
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
        let (slot, mut file) = self.ready.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let offset = self.offset;
        let size = (self.length - offset).min(QUANTUM) as usize;
        self.pending = Some(slot.submit(&self.waker, move || {
            let mut result = sender.send_at(&file, offset, size);
            if offset != 0
                && result
                    .as_ref()
                    .is_err_and(|e| e.kind() == io::ErrorKind::Unsupported)
            {
                // Native sends used explicit offsets. Resume ordinary reads
                // on the same validated descriptor, without reopening the path.
                if let Err(e) = file.seek(SeekFrom::Start(offset)) {
                    result = Err(io::Error::other(e));
                }
            }
            (file, sender, result)
        })?);
        Ok(None)
    }

    pub(crate) fn fallback(mut self, block_size: usize) -> Box<dyn Read + Send> {
        let (slot, file) = self.ready.take().expect("no outstanding job on fallback");
        Box::new(FileReader {
            ready: Some((
                slot,
                Block {
                    file,
                    bytes: Vec::new(),
                    _credit: None,
                },
            )),
            pending: None,
            remaining: self.length - self.offset,
            block_size,
            offset: 0,
            waker: self.waker,
        })
    }
}
