//! One unconnected loopback endpoint per worker. Wake datagrams contain no
//! authority or payload. A worker validates its directory and actual cursors
//! on every turn, even after a lost, duplicated or spurious hint.
use super::*;
use crate::net::udp::ManagedUdp;
use std::net::{Ipv4Addr, UdpSocket};
use std::sync::Arc;

const STATE: usize = 0;
const PORT: usize = 1;
pub(super) const WAITING: usize = 2;
const SLEEPING: u64 = 1 << 63;
const DRAIN: usize = 32;

// Bind explicitly. Never briefly acquire or quarantine a port in an
// upstream pool, even if the OS ephemeral range overlaps a configured pool.
pub(crate) fn bind<'a>(
    plans: impl Iterator<Item = &'a ManagedUdp> + Clone,
) -> io::Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    const FIRST: u32 = 1024;
    const COUNT: u32 = 65536 - FIRST;
    static OFFSET: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let start = std::process::id()
        .wrapping_mul(7919)
        .wrapping_add(OFFSET.fetch_add(1, Relaxed))
        % COUNT;
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    #[cfg(windows)]
    crate::platform::windows::exclusive(&socket)?;
    socket.set_nonblocking(true)?;
    let mut attempts = 0;
    for index in 0..COUNT {
        let port = (FIRST + (index + start) % COUNT) as u16;
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        if plans.clone().any(|p| p.conflicts(addr)) {
            continue;
        }
        match socket.bind(&addr.into()) {
            Ok(()) => {
                let socket: UdpSocket = socket.into();
                if socket.local_addr()? != addr {
                    return Err(invalid("unexpected UDP wake binding"));
                }
                return Ok(socket);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                ) =>
            {
                attempts += 1;
                if attempts >= 256 {
                    break;
                }
            }
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrNotAvailable,
        "no loopback wake port outside UDP source pools",
    ))
}

pub(crate) struct Wake {
    socket: UdpSocket,
    bank: Bank,
    max: usize,
    workers: usize,
    revision: u64,
    generation: u64,
    reader: usize,
    access: u64,
    send_errors: AtomicU64,
    receive_errors: AtomicU64,
    retry_at: AtomicU64,
}

impl Wake {
    pub(super) fn new(socket: UdpSocket, first: &Forward) -> io::Result<Arc<Self>> {
        let words = first.bank.words()?;
        let max = first.layout.plan.max_receivers;
        let row = Layout::wake(words, max, first.reader);
        if Layout::installed(words, first.reader) != first.access
            || Layout::revision(words) != first.revision
        {
            return Err(invalid("stale UDP wake installation"));
        }
        let address = socket.local_addr()?;
        if address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
            return Err(invalid("invalid UDP wake address"));
        }
        row[PORT].store(address.port().into(), Release);
        row[STATE].store(first.access, SeqCst);
        Ok(Arc::new(Self {
            socket,
            bank: first.bank.clone(),
            max,
            workers: first.roster.workers,
            revision: first.revision,
            generation: first.generation,
            reader: first.reader,
            access: first.access,
            send_errors: AtomicU64::new(0),
            receive_errors: AtomicU64::new(0),
            retry_at: AtomicU64::new(0),
        }))
    }
    fn own(&self) -> io::Result<&[AtomicU64]> {
        let words = self.bank.words()?;
        if Layout::revision(words) != self.revision
            || Layout::generation(words) != self.generation
            || Layout::access(words, self.reader) != self.access
        {
            return Err(invalid("stale UDP wake authority"));
        }
        Ok(Layout::wake(words, self.max, self.reader))
    }

    fn hint(&self, reader: usize, access: u64) -> io::Result<()> {
        // The sleep word is scoped to the target incarnation. Only the
        // publisher winning Sleeping -> Notified pays for a system call.
        let words = self.bank.words()?;
        let row = Layout::wake(words, self.max, reader);
        let sleep = SLEEPING | access;
        if row[STATE].load(SeqCst) != sleep {
            return Ok(());
        }
        let port = row[PORT].load(Acquire) as u16;
        if port == 0
            || Layout::generation(words) != self.generation
            || Layout::revision(words) != self.revision
            || Layout::access(words, reader) != access
        {
            return Ok(());
        }
        if row[STATE]
            .compare_exchange(sleep, access, SeqCst, SeqCst)
            .is_ok()
            && self
                .socket
                .send_to(&[1], (Ipv4Addr::LOCALHOST, port))
                .is_err()
        {
            // Leave Notified in place. A failed hint cannot roll back
            // publication or transfer the data a second time.
            self.send_errors.fetch_add(1, Relaxed);
        }
        Ok(())
    }
    pub(crate) fn arm(&self) -> io::Result<()> {
        self.own()?[STATE]
            .compare_exchange(self.access, self.access | SLEEPING, SeqCst, SeqCst)
            .map_err(|_| invalid("invalid UDP wake transition"))?;
        Ok(())
    }
    pub(crate) fn armed(&self) -> io::Result<bool> {
        Ok(self.own()?[STATE].load(SeqCst) == (self.access | SLEEPING))
    }
    pub(crate) fn disarm(&self) -> io::Result<()> {
        let word = &self.own()?[STATE];
        let _ = word.compare_exchange(self.access | SLEEPING, self.access, SeqCst, SeqCst);
        Ok(())
    }
    pub(crate) fn watch(&self, now: u64) -> Option<&UdpSocket> {
        (self.retry_at.load(Relaxed) <= now).then_some(&self.socket)
    }
    pub(crate) fn drain(&self, now: u64) {
        if self.watch(now).is_none() {
            return;
        }
        let mut b = [0; 64];
        for _ in 0..DRAIN {
            match self.socket.recv_from(&mut b) {
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return,
                Err(_) => {
                    self.receive_errors.fetch_add(1, Relaxed);
                    self.retry_at.store(now.saturating_add(1), Relaxed);
                    return;
                }
            }
        }
        // A flood of stale or forged hints must not force indefinite
        // zero-timeout polling. Limit the poll interest, not data progress.
        self.retry_at.store(now.saturating_add(1), Relaxed);
    }
    pub(crate) fn errors(&self) -> (u64, u64) {
        (
            self.send_errors.load(Relaxed),
            self.receive_errors.load(Relaxed),
        )
    }
}

impl Forward {
    pub(crate) fn attach_wake(&mut self, socket: UdpSocket) -> io::Result<Arc<Wake>> {
        if self.wake.is_some() {
            return Err(invalid("duplicate UDP wake installation"));
        }
        let wake = Wake::new(socket, self)?;
        self.share_wake(&wake)?;
        Ok(wake)
    }
    pub(crate) fn share_wake(&mut self, wake: &Arc<Wake>) -> io::Result<()> {
        if self.generation != wake.generation
            || self.access != wake.access
            || self.reader != wake.reader
            || self.roster.workers != wake.workers
            || self.wake.is_some()
        {
            return Err(invalid("incompatible UDP wake identity"));
        }
        self.wake = Some(wake.clone());
        Ok(())
    }
    pub(super) fn notify(&self, target: usize, access: u64) -> io::Result<()> {
        if let Some(wake) = &self.wake {
            wake.hint(target, access)?;
        }
        Ok(())
    }
}
