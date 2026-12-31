//! Per-access terminal prefix. The control pipe survives a custody pipe
//! failure and authenticates the next channel and its initial watermark.
use super::*;

// A key is authenticated by the master/worker connection, the access and
// monotonically issued operation number. Epoch + seq uniquely identifies a
// particular OS transfer. No descriptor or WSAPROTOCOL_INFO is journalled.
const PREFIX: u8 = 0x82;
const HEADER: usize = 34;
const RETRIES: u8 = 3;

pub(super) fn transport_error(e: &io::Error) -> bool {
    // PIPE_NOWAIT reports ERROR_NO_DATA on write to a closing named pipe.
    // An empty live read is already mapped to Ok(None) by the transport.
    #[cfg(windows)]
    if e.raw_os_error().is_some_and(|code| {
        matches!(
            code as u32,
            windows_sys::Win32::Foundation::ERROR_NO_DATA
                | windows_sys::Win32::Foundation::ERROR_PIPE_NOT_CONNECTED
        )
    }) {
        return true;
    }
    matches!(
        e.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::NotConnected
    )
}

pub(super) struct Entry {
    pub msg: Msg,
    pub deadline: u64,
    attempts: u8,
}
impl Entry {
    fn encode(&self, access: u64, epoch: u64, seq: u64, resolve: bool) -> Vec<u8> {
        let mut prefix = [0; HEADER];
        prefix[0] = PREFIX;
        prefix[1] = self.attempts;
        for (dst, n) in prefix[2..]
            .chunks_exact_mut(8)
            .zip([access, epoch, seq, self.deadline])
        {
            dst.copy_from_slice(&n.to_le_bytes());
        }
        if let (true, Msg::Register(meta)) = (resolve, &self.msg) {
            return codec::prefixed(&Msg::Resolve(*meta), &prefix);
        }
        codec::prefixed(&self.msg, &prefix)
    }
}

#[derive(Default)]
pub(super) struct Book {
    access: u64,
    pub epoch: u64,
    pub processed: u64,
    pub entries: VecDeque<Entry>,
    capacity: usize,
    dirty: bool,
    staged: Option<(u64, u8)>,
}
impl Book {
    pub fn sender(access: u64, capacity: usize) -> Self {
        Self {
            access,
            capacity,
            ..Self::default()
        }
    }
    pub fn receiver(access: u64) -> Self {
        Self {
            access,
            ..Self::default()
        }
    }
    pub fn space(&self, n: usize) -> bool {
        self.access == 0
            || (self.entries.len() + n <= self.capacity
                && self.issued().checked_add(n as u64).is_some())
    }
    pub fn issued(&self) -> u64 {
        self.processed + self.entries.len() as u64
    }
    pub fn append(&mut self, msg: Msg, deadline: u64) -> io::Result<Vec<u8>> {
        if !self.space(1) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if self.access == 0 {
            return Ok(codec::encode(&msg));
        }
        let entry = Entry {
            msg,
            deadline,
            attempts: 1,
        };
        let bytes = entry.encode(self.access, self.epoch, self.issued() + 1, false);
        self.entries.push_back(entry);
        Ok(bytes)
    }
    pub fn confirm(&mut self, epoch: u64, through: u64) -> io::Result<()> {
        if epoch != self.epoch || through < self.processed || through > self.issued() {
            return Err(invalid("invalid UDP registry watermark"));
        }
        self.entries.drain(..(through - self.processed) as usize);
        // A stalled channel may have forced an unusually large allocation.
        // Return it once, off the normal short ACK path.
        if self.entries.is_empty() && self.entries.capacity() > 4096 {
            self.entries = VecDeque::new();
        }
        self.processed = through;
        Ok(())
    }
    pub fn rotate(&mut self, next: u64, through: u64) -> io::Result<()> {
        if self.staged.is_some() || self.epoch.checked_add(1) != Some(next) {
            return Err(invalid("stale UDP registry epoch"));
        }
        self.confirm(self.epoch, through)?;
        self.epoch = next;
        self.dirty = false;
        Ok(())
    }
    pub fn replay(&mut self, i: usize, resolve: bool) -> io::Result<Vec<u8>> {
        let e = self
            .entries
            .get_mut(i)
            .ok_or_else(|| invalid("missing UDP journal entry"))?;
        e.attempts = e
            .attempts
            .checked_add(1)
            .ok_or_else(|| invalid("UDP attempt overflow"))?;
        Ok(e.encode(
            self.access,
            self.epoch,
            self.processed + 1 + i as u64,
            resolve,
        ))
    }
    pub fn exhausted(&self, i: usize) -> bool {
        self.entries[i].attempts >= RETRIES
    }
    pub fn receipt(&mut self) -> Option<Msg> {
        std::mem::take(&mut self.dirty).then_some(Msg::Progress {
            epoch: self.epoch,
            through: self.processed,
        })
    }
    pub fn query(&mut self, epoch: u64) -> io::Result<()> {
        if epoch != self.epoch {
            return Err(invalid("stale UDP ledger query"));
        }
        self.dirty = true;
        Ok(())
    }
    pub fn accept(&mut self, bytes: &[u8]) -> io::Result<Msg> {
        if self.staged.is_some() {
            return Err(invalid("uncommitted UDP operation"));
        }
        let mut payload = bytes;
        let logged = bytes.first() == Some(&PREFIX);
        if logged {
            let (header, body) = bytes
                .split_at_checked(HEADER)
                .ok_or_else(|| invalid("short UDP operation"))?;
            let field = |n: usize| u64::from_le_bytes(header[n..n + 8].try_into().unwrap());
            if self.access == 0
                || self.capacity != 0
                || header[1] == 0
                || u64::from(header[1] - 1) > self.epoch
                || field(2) != self.access
                || field(10) != self.epoch
                || self.processed.checked_add(1) != Some(field(18))
                || field(26) == 0
            {
                return Err(invalid("wrong UDP access, epoch or operation order"));
            }
            self.staged = Some((field(26), header[1]));
            payload = body;
        }
        let msg = codec::decode(payload)?;
        if self.access != 0
            && logged != matches!(msg, Msg::Register(_) | Msg::Release(_) | Msg::Resolve(_))
        {
            return Err(invalid("missing or misplaced UDP operation prefix"));
        }
        Ok(msg)
    }
    pub fn expired(&self) -> bool {
        self.staged
            .is_some_and(|(deadline, attempt)| attempt > RETRIES || now_ms() >= deadline)
    }
    // Never acknowledge a decoded operation on a failed descriptor check,
    // failed admission or an interposed replacement channel.
    pub fn applied(&mut self) {
        if self.staged.take().is_some() {
            self.processed += 1;
            self.dirty = true;
        }
    }
}

impl Link {
    pub(super) fn mutation(&mut self, msg: Msg, fd: Option<&Arc<UdpSocket>>, deadline: u64) {
        // Service reserves capacity before creating or deleting a session.
        let bytes = self
            .book
            .append(msg, deadline.max(1))
            .expect("reserved UDP operation");
        self.out.push_back((bytes, fd.cloned()));
    }
    pub(super) fn replace_channel(
        &mut self,
        channel: UdpChannel,
        epoch: u64,
        through: u64,
    ) -> io::Result<()> {
        self.book.rotate(epoch, through)?;
        self.channel = channel;
        self.out.clear();
        self.broken = false;
        self.sent = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_new_pipe_can_only_resume_the_unconfirmed_suffix() {
        let key = ("127.0.0.1:5555".parse().unwrap(), 19);
        let mut book = Book::sender(31, 4);
        let mut target = Book::receiver(31);
        let first = book.append(Msg::Release(key), 100).unwrap();
        let second = book.append(Msg::Release((key.0, 20)), 100).unwrap();
        assert!(target.accept(&second).is_err());
        assert_eq!(target.accept(&first).unwrap(), Msg::Release(key));
        assert_eq!(target.processed, 0);
        assert!(target.rotate(1, 0).is_err());
        assert!(target.receipt().is_none());
        target.applied();
        assert_eq!(target.processed, 1);
        assert!(target.accept(&first).is_err());
        assert!(book.confirm(0, 3).is_err());
        assert!(book.confirm(1, 1).is_err());
        book.rotate(1, 1).unwrap();
        target.rotate(1, 1).unwrap();
        assert!(target.accept(&second).is_err());
        assert_eq!(book.entries.len(), 1);
        let replay = book.replay(0, false).unwrap();
        assert_ne!(second, replay);
        assert_eq!(target.accept(&replay).unwrap(), Msg::Release((key.0, 20)));
        target.applied();
        assert_eq!(target.processed, 2);
        book.confirm(1, 2).unwrap();
        assert!(book.entries.is_empty());
    }

    #[test]
    fn changing_access_or_skipping_an_epoch_cannot_reopen_the_ledger() {
        let mut book = Book::sender(7, 2);
        let msg = book
            .append(Msg::Release(("127.0.0.1:3".parse().unwrap(), 2)), 100)
            .unwrap();
        assert!(Book::receiver(8).accept(&msg).is_err());
        assert!(book.rotate(2, 0).is_err());
        assert!(book.rotate(1, 10).is_err());
        assert_eq!(book.epoch, 0);
        assert!(!book.space(2));
    }
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use crate::platform::Channel;
    #[cfg(windows)]
    use crate::platform::windows::{Channel, Namespace};

    fn pair() -> (UdpChannel, UdpChannel) {
        let pid = std::process::id();
        #[cfg(target_os = "linux")]
        let (a, b) = Channel::pair().unwrap();
        #[cfg(windows)]
        let (a, b) = {
            let name = Namespace::new().unwrap().0;
            let server = Channel::listen(&name).unwrap();
            (server, Channel::connect(&name, pid).unwrap())
        };
        (UdpChannel::new(a, pid), UdpChannel::new(b, pid))
    }

    #[test]
    fn fresh_transfer_preserves_one_queued_reply_across_broken_transport() {
        let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let source = socket.local_addr().unwrap();
        let addr = backend.local_addr().unwrap();
        socket.connect(addr).unwrap();
        socket.set_nonblocking(true).unwrap();
        let meta = Meta {
            key: (addr, 9),
            slot: 0,
            client: addr,
            local: addr,
            backend: addr,
            source,
            partition: 0,
        };
        let (a, b) = pair();
        let (mut worker, mut master) = (Link::new(a), Link::new(b));
        worker.book = Book::sender(11, 8);
        master.book = Book::receiver(11);
        assert!(master.recv().unwrap().is_none());
        worker.mutation(Msg::Register(meta), Some(&socket), now_ms() + 2000);
        worker.flush().unwrap();
        // The receiver imported a reference but did not commit it.
        let (msg, fd) = master.recv().unwrap().unwrap();
        assert_eq!(msg, Msg::Register(meta));
        drop(Record::checked(meta, fd).unwrap());
        drop(master);
        assert!(worker.recv().is_err());
        assert!(worker.broken);
        backend.send_to(b"late", source).unwrap();
        let (a, b) = pair();
        worker.replace_channel(a, 1, 0).unwrap();
        let mut master = Link::new(b);
        master.book = Book::receiver(11);
        master.book.rotate(1, 0).unwrap();
        assert!(master.recv().unwrap().is_none());
        let retry = worker.book.replay(0, false).unwrap();
        worker.out.push_back((retry, Some(socket.clone())));
        worker.flush().unwrap();
        let (msg, fd) = master.recv().unwrap().unwrap();
        assert_eq!(msg, Msg::Register(meta));
        let record = Record::checked(meta, fd).unwrap();
        master.book.applied();
        drop(worker);
        drop(socket);
        let mut buf = [0; 16];
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            match record.socket.recv(&mut buf) {
                Ok(n) => {
                    assert_eq!(&buf[..n], b"late");
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                    std::thread::yield_now()
                }
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(
            record.socket.recv(&mut buf).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
}
