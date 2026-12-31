//! Worker-private read interests for connected UDP sockets. The owner
//! removes each registration before closing its socket. Only local tokens
//! cross the scheduling boundary, never borrowed descriptors.
use super::BATCH;
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, RawFd};
#[cfg(windows)]
use std::{collections::BTreeMap, ops::Bound, os::windows::io::AsRawSocket};
use std::{io, net::UdpSocket};
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::{
    POLLRDNORM, SOCKET, WSAGetLastError, WSAPOLLFD, WSAPoll,
};

#[cfg(target_os = "linux")]
pub(super) struct Ready(crate::platform::Poller);

#[cfg(target_os = "linux")]
impl AsRawFd for Ready {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

#[cfg(target_os = "linux")]
impl Ready {
    pub(super) fn new() -> io::Result<Self> {
        let mut poller = crate::platform::Poller::new()?;
        // The service can visit every returned id at least once. Linux
        // rotates through the rest of a larger ready set on the next poll.
        poller.set_event_batch(BATCH);
        Ok(Self(poller))
    }

    pub(super) fn add(&mut self, socket: &UdpSocket, id: u64) -> io::Result<()> {
        self.0.add(socket.as_raw_fd(), id)
    }

    pub(super) fn remove(&mut self, socket: &UdpSocket, _id: u64) {
        // Closing this process's copy alone leaves the watch alive while
        // the master or a candidate still owns the same file description.
        let _ = self.0.delete(socket.as_raw_fd());
    }

    pub(super) fn poll(&mut self, ids: &mut Vec<u64>) -> io::Result<()> {
        self.0.wait_into(0, ids)
    }
}

#[cfg(windows)]
const SCAN: usize = 1024;

#[cfg(windows)]
pub(super) struct Ready {
    sockets: BTreeMap<u64, SOCKET>,
    // Keep the end of a sweep fixed. Continuous insertions above the last
    // key must not postpone revisiting older sockets indefinitely.
    resume: Option<(u64, u64)>,
    covering: bool,
    fds: Vec<WSAPOLLFD>,
}

#[cfg(windows)]
impl Ready {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self {
            sockets: BTreeMap::new(),
            resume: None,
            covering: false,
            fds: Vec::with_capacity(SCAN),
        })
    }

    pub(super) fn add(&mut self, socket: &UdpSocket, id: u64) -> io::Result<()> {
        use std::collections::btree_map::Entry;
        let Entry::Vacant(entry) = self.sockets.entry(id) else {
            return Err(io::ErrorKind::AlreadyExists.into());
        };
        entry.insert(socket.as_raw_socket() as SOCKET);
        Ok(())
    }

    pub(super) fn remove(&mut self, socket: &UdpSocket, id: u64) {
        if self.sockets.get(&id) == Some(&(socket.as_raw_socket() as SOCKET)) {
            self.sockets.remove(&id);
        }
    }

    /// Take a high-water mark at Serve/Resume. Session ids start at 1.
    /// Ignore subsequent additions when deciding whether the original
    /// socket set has been visited. Never restart an interrupted old sweep.
    pub(super) fn begin_cover(&mut self) {
        self.resume = self.sockets.last_key_value().map(|(&end, _)| (0, end));
        self.covering = self.resume.is_some();
    }

    pub(super) fn covering(&self) -> bool {
        self.covering
    }

    pub(super) fn poll(&mut self, ids: &mut Vec<u64>) -> io::Result<()> {
        ids.clear();
        self.fds.clear();
        let mut sweep_end = 0;
        // If all remaining sockets were removed, immediately wrap once.
        for _ in 0..2 {
            let (from, end) = match self.resume.take() {
                Some((last, end)) => (Bound::Excluded(last), end),
                None => match self.sockets.last_key_value() {
                    Some((&end, _)) => (Bound::Unbounded, end),
                    None => return Ok(()),
                },
            };
            for (&id, &fd) in self.sockets.range((from, Bound::Included(end))).take(SCAN) {
                self.fds.push(WSAPOLLFD {
                    fd,
                    events: POLLRDNORM,
                    revents: 0,
                });
                ids.push(id);
            }
            if let Some(&last) = ids.last() {
                sweep_end = end;
                self.resume = (last < end).then_some((last, end));
                break;
            }
            // The unvisited suffix was removed while this sweep ran.
            self.covering = false;
        }
        if self.fds.is_empty() {
            return Ok(());
        }
        // SAFETY: all descriptors are owned by this thread's UDP driver,
        // the initialized slice is nonempty and contains at most SCAN fds.
        let count = unsafe { WSAPoll(self.fds.as_mut_ptr(), self.fds.len() as u32, 0) };
        if count < 0 {
            // SAFETY: this is the error of the immediately preceding call.
            let error = io::Error::from_raw_os_error(unsafe { WSAGetLastError() });
            ids.clear();
            return Err(error);
        }
        let mut results = self.fds.iter();
        ids.retain(|_| results.next().unwrap().revents != 0);
        if ids.len() > BATCH {
            // Don't skip an unvisited suffix when the first sockets in a
            // page are continuously hot. Resume after the last served id.
            ids.truncate(BATCH);
            self.resume = Some((ids[BATCH - 1], sweep_end));
        }
        self.covering &= self.resume.is_some();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn first_sweep_waits_for_cold_tail_and_ignores_later_insertions() {
        let mut ready = Ready::new().unwrap();
        let sockets: Vec<_> = (1..=SCAN + 2)
            .map(|id| {
                let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
                ready.add(&socket, id as u64).unwrap();
                socket
            })
            .collect();
        let mut ids = Vec::new();
        ready.begin_cover();
        ready.poll(&mut ids).unwrap();
        assert!(ready.covering());
        let new = UdpSocket::bind("127.0.0.1:0").unwrap();
        ready.add(&new, (SCAN + 3) as u64).unwrap();
        ready.remove(&sockets[SCAN + 1], (SCAN + 2) as u64);
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        peer.send_to(b"one", sockets[SCAN].local_addr().unwrap())
            .unwrap();
        ready.poll(&mut ids).unwrap();
        assert_eq!(ids, [(SCAN + 1) as u64]);
        if ready.covering() {
            // Deletion of the final id needs at most one empty suffix check.
            ready.poll(&mut ids).unwrap();
        }
        assert!(!ready.covering());
    }

    #[test]
    fn continuously_readable_prefix_does_not_starve_later_sockets() {
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut ready = Ready::new().unwrap();
        let mut sockets = Vec::new();
        for id in 0..=BATCH {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.connect(peer.local_addr().unwrap()).unwrap();
            socket.set_nonblocking(true).unwrap();
            ready.add(&socket, id as u64).unwrap();
            peer.send_to(b"hot", socket.local_addr().unwrap()).unwrap();
            sockets.push(socket);
        }
        // Deliberately leave every packet unread.
        let mut seen = std::collections::BTreeSet::new();
        let mut ids = Vec::new();
        let end = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while seen.len() < sockets.len() {
            ready.poll(&mut ids).unwrap();
            assert!(ids.len() <= BATCH);
            seen.extend(ids.iter().copied());
            assert!(std::time::Instant::now() < end);
        }
    }

    #[test]
    fn pending_reply_survives_preinstall_and_remove_clears_the_watch() {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        a.connect(peer.local_addr().unwrap()).unwrap();
        a.set_nonblocking(true).unwrap();
        let mut ready = Ready::new().unwrap();
        let mut ids = vec![999];
        ready.poll(&mut ids).unwrap();
        assert!(ids.is_empty());
        ready.add(&a, 41).unwrap();
        let duplicate = a.try_clone().unwrap();
        peer.send_to(b"once", a.local_addr().unwrap()).unwrap();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while ids.is_empty() {
            ready.poll(&mut ids).unwrap();
            assert!(std::time::Instant::now() < until);
        }
        assert_eq!(ids, [41]);
        ready.poll(&mut ids).unwrap();
        assert_eq!(ids, [41]);
        ready.remove(&a, 41);
        drop(a);
        ready.poll(&mut ids).unwrap();
        assert!(ids.is_empty());
        ready.add(&duplicate, 42).unwrap();
        ready.poll(&mut ids).unwrap();
        assert_eq!(ids, [42]);
        let mut bytes = [0; 4];
        assert_eq!(duplicate.recv(&mut bytes).unwrap(), 4);
        assert_eq!(&bytes, b"once");
        ready.poll(&mut ids).unwrap();
        assert!(ids.is_empty());
    }
}
