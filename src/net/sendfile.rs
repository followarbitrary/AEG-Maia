//! A file worker may hold the socket while the reactor continues polling it.
use super::{Connection, ConnectionState, Transport};
use socket2::Socket;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex, Weak};

/// Plain TCP sendfile capability. No socket or descriptor is exposed.
/// Drop before half-closing, upgrading the connection or starting another transfer.
pub struct FileSender {
    socket: Weak<Socket>,
    state: Weak<Mutex<ConnectionState>>,
}

impl ConnectionState {
    pub(super) fn check_no_file_sender(&self) -> io::Result<()> {
        // On Linux and macOS only a live FileSender holds a weak socket
        // reference, including while its worker sends outside the state lock.
        if self
            .socket()
            .is_some_and(|s| Arc::weak_count(&s.inner) != 0)
        {
            return Err(io::Error::other("plaintext file transfer in progress"));
        }
        Ok(())
    }

    fn file_socket(&self) -> io::Result<&Arc<Socket>> {
        if self.cancelled {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.check_failure()?;
        if self.write_shutdown {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let Some(Transport::Plain(socket)) = &self.transport else {
            return Err(io::ErrorKind::Unsupported.into());
        };
        socket.tcp_socket()
    }

    fn available_file_socket(&self) -> io::Result<&Arc<Socket>> {
        let stream = self.file_socket()?;
        self.check_no_file_sender()?;
        Ok(stream)
    }
}

impl Connection {
    /// Write a plaintext header immediately followed by an in-turn file send.
    /// The hint applies to this write only and does not change socket options.
    #[cfg(target_os = "linux")]
    pub fn write_before_file(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let state = self.lock();
        let socket = state.file_socket()?;
        // SAFETY: the lock pins the nonblocking socket and bytes is a live
        // readable slice. No pointers are retained after send returns.
        let n = unsafe {
            libc::send(
                socket.as_raw_fd(),
                bytes.as_ptr().cast(),
                bytes.len(),
                libc::MSG_MORE | libc::MSG_NOSIGNAL,
            )
        };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }

    /// Make one in-turn sendfile attempt on a warm plaintext transfer.
    /// See [`FileSender::send_at`] for backpressure and page fault constraints.
    #[cfg(target_os = "linux")]
    pub fn send_file_at(&mut self, file: &File, offset: u64, len: usize) -> io::Result<usize> {
        // The exclusive borrow prevents upgrades while sending. Pin the socket
        // under the state lock, then release the lock before touching the file.
        let pinned = self.lock().available_file_socket()?.clone();
        FileSender::send_pinned(&pinned, file, offset, len)
    }

    /// Reserve a plaintext socket for an off-thread file transfer. The caller
    /// serializes writes and handles readiness through the owning connection.
    /// An outstanding sender prevents write shutdown and TLS upgrades.
    pub fn file_sender(&mut self) -> io::Result<FileSender> {
        let state = self.lock();
        let socket = state.available_file_socket()?;
        Ok(FileSender {
            socket: Arc::downgrade(socket),
            state: Arc::downgrade(&self.state),
        })
    }
}

impl FileSender {
    /// Make one bounded sendfile attempt, without changing the file cursor.
    /// Socket writes are nonblocking, but a file page fault can block. Use a
    /// file thread unless the caller accepts this risk for warm files.
    /// Retry WouldBlock only after write readiness. Keep the
    /// source contents immutable until clients have consumed the file.
    pub fn send_at(&mut self, file: &File, offset: u64, len: usize) -> io::Result<usize> {
        // A queued or idle job must not delay close (including epoll
        // deregistration). Pin only for this syscall. Recheck sticky reactor
        // failures on every attempt, never hold the lock during file I/O.
        let pinned = {
            let state = self.state.upgrade().ok_or(io::ErrorKind::NotConnected)?;
            let state = state.lock().unwrap_or_else(|p| p.into_inner());
            if state.cancelled {
                return Err(io::ErrorKind::NotConnected.into());
            }
            state.check_failure()?;
            self.socket.upgrade().ok_or(io::ErrorKind::NotConnected)?
        };
        Self::send_pinned(&pinned, file, offset, len)
    }

    fn send_pinned(pinned: &Socket, file: &File, offset: u64, len: usize) -> io::Result<usize> {
        if len == 0 {
            return Ok(0);
        }
        let offset = libc::off_t::try_from(offset).map_err(|_| io::ErrorKind::Unsupported)?;
        let len = len.min(0x7fff_f000);
        let socket = pinned.as_raw_fd();
        let file = file.as_raw_fd();
        #[cfg(target_os = "linux")]
        let error = {
            let mut pos = offset;
            // SAFETY: Both descriptors are pinned for this call, with a
            // writable explicit offset, and the kernel never retains its pointer.
            let n = unsafe { libc::sendfile(socket, file, &mut pos, len) };
            if n >= 0 {
                return Ok(n as usize);
            }
            io::Error::last_os_error()
        };
        #[cfg(target_os = "macos")]
        let error = {
            let mut sent = len as libc::off_t;
            // SAFETY: Descriptors remain live, sent is an in/out length, and
            // no ancillary headers/trailers are requested.
            let result =
                unsafe { libc::sendfile(file, socket, offset, &mut sent, std::ptr::null_mut(), 0) };
            if result == 0 {
                return Ok(sent as usize);
            }
            let error = io::Error::last_os_error();
            // Darwin reports progress together with EAGAIN or EINTR. Consume
            // it exactly once, including when the entire range was accepted.
            if sent > 0
                && matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                )
            {
                return Ok(sent as usize);
            }
            // Darwin assigns different numbers to ENOTSUP and EOPNOTSUPP.
            if error.raw_os_error() == Some(libc::ENOTSUP) {
                return Err(io::ErrorKind::Unsupported.into());
            }
            error
        };
        if error.kind() == io::ErrorKind::Unsupported
            || matches!(
                error.raw_os_error(),
                Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)
            )
        {
            Err(io::ErrorKind::Unsupported.into())
        } else {
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    #[test]
    fn write_half_close_excludes_file_transfers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let mut connection = Connection::new(stream);
        let sender = connection.file_sender().unwrap();
        assert!(connection.shutdown_write().is_err());
        // A reserved sender still permits the owner to write its header.
        #[cfg(target_os = "linux")]
        assert_eq!(connection.write_before_file(b"x").unwrap(), 1);
        #[cfg(target_os = "macos")]
        connection.write_all(b"x").unwrap();
        drop(sender);
        connection.shutdown_write().unwrap();
        let mut data = Vec::new();
        peer.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"x");
        assert_eq!(
            connection.file_sender().err().unwrap().kind(),
            io::ErrorKind::BrokenPipe
        );
        #[cfg(target_os = "linux")]
        {
            assert_eq!(
                connection.write_before_file(b"more").unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
            let file = File::open(std::env::current_exe().unwrap()).unwrap();
            assert_eq!(
                connection.send_file_at(&file, 0, 0).unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn inline_send_checks_ownership_and_hands_partial_transfer_to_worker() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let mut connection = Connection::new(stream);
        let path = std::env::temp_dir().join(format!("maia-inline-{}", std::process::id()));
        let mut file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(path).unwrap();
        file.write_all(b"abcdefgh").unwrap();
        assert_eq!(connection.send_file_at(&file, 1, 3).unwrap(), 3);
        let mut sender = connection.file_sender().unwrap();
        assert!(connection.send_file_at(&file, 4, 1).is_err());
        assert_eq!(sender.send_at(&file, 4, 2).unwrap(), 2);
        drop(sender);
        assert_eq!(connection.send_file_at(&file, 6, 2).unwrap(), 2);
        let mut received = [0; 7];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(&received, b"bcdefgh");
        assert_eq!(file.stream_position().unwrap(), 8);
        connection.lock().failure = Some(io::ErrorKind::ConnectionAborted.into());
        assert_eq!(
            connection.send_file_at(&file, 0, 1).unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
    }

    #[test]
    fn explicit_offsets_survive_backpressure_and_cancel_on_connection_drop() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        socket2::SockRef::from(&stream)
            .set_send_buffer_size(8192)
            .unwrap();
        peer.set_nonblocking(true).unwrap();
        let mut connection = Connection::new(stream);
        let mut sender = connection.file_sender().unwrap();
        assert!(connection.file_sender().is_err());
        assert!(
            connection
                .start_tls(Duration::from_secs(1), |_| panic!(
                    "cannot upgrade during sendfile"
                ))
                .is_err()
        );

        let path = std::env::temp_dir().join(format!("maia-sendfile-{}", std::process::id()));
        let mut file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(path).unwrap();
        let data: Vec<u8> = (0..2_000_000).map(|i| (i % 251) as u8).collect();
        file.write_all(&data).unwrap();
        file.seek(SeekFrom::Start(7)).unwrap();
        assert_eq!(sender.send_at(&file, 99, 0).unwrap(), 0);
        let mut received = Vec::new();
        let mut offset = 31;
        let end = data.len() - 13;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut read = false;
        while received.len() < end - 31 {
            assert!(Instant::now() < deadline, "file send stalled at {offset}");
            if offset < end {
                match sender.send_at(&file, offset as u64, (end - offset).min(256 * 1024)) {
                    Ok(0) => panic!("unexpected EOF"),
                    Ok(n) => offset += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => read = true,
                    Err(e) => panic!("sendfile: {e}"),
                }
            }
            if read || offset == end {
                let mut block = [0; 32768];
                match peer.read(&mut block) {
                    Ok(n) => received.extend_from_slice(&block[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
                    Err(e) => panic!("{e}"),
                }
            }
        }
        assert!(received == data[31..end]);
        assert_eq!(offset, end);
        assert_eq!(file.stream_position().unwrap(), 7);
        connection.lock().failure = Some(io::ErrorKind::ConnectionAborted.into());
        assert_eq!(
            sender.send_at(&file, 0, 1).unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
        drop(connection);
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        assert_eq!(peer.read(&mut [0; 1]).unwrap(), 0);
        assert_eq!(
            sender.send_at(&file, 0, 1).unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
    }
}
