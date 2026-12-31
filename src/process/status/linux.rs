//! One snapshot per local stream. The kernel supplies the peer identity on
//! both ends. Nothing is written to the PID file or to a sidecar on disk.
use super::{MAX_BYTES, TIMEOUT};
use crate::process::{PidFile, peer_pid};
use socket2::{Domain, SockAddr, Socket, Type};
use std::{
    fs::File,
    io::{self, Read},
    os::{
        fd::{AsRawFd, RawFd},
        unix::fs::MetadataExt,
    },
    time::{Duration, Instant},
};

fn address(file: &File, pid: i32) -> io::Result<SockAddr> {
    let meta = file.metadata()?;
    SockAddr::unix(format!(
        "\0maia-status-v1/{pid}/{}/{}",
        meta.dev(),
        meta.ino()
    ))
}

fn socket() -> io::Result<Socket> {
    Socket::new(Domain::UNIX, Type::STREAM.nonblocking(), None)
}

struct Reply {
    client: Socket,
    bytes: Vec<u8>,
    sent: usize,
    deadline: Instant,
}

pub(super) struct Endpoint {
    listener: Socket,
    reply: Option<Reply>,
}

impl Endpoint {
    pub(super) fn bind(pid: &PidFile) -> io::Result<Self> {
        let listener = socket()?;
        listener.bind(&address(&pid.file, std::process::id() as i32)?)?;
        listener.listen(64)?;
        Ok(Self {
            listener,
            reply: None,
        })
    }

    pub(super) fn close_in_child(&self, fds: &mut Vec<RawFd>) {
        fds.push(self.listener.as_raw_fd());
        if let Some(reply) = &self.reply {
            fds.push(reply.client.as_raw_fd());
        }
    }

    // Wake supervision on arrival, including just after a reap. Continue to
    // serve one reply at the end of every regular turn, so coalesced arrivals
    // get serviced even if the listener never becomes empty. A pending reply
    // must not turn an unread accept backlog into a level-triggered spin.
    pub(super) fn watch(&self, poller: &crate::platform::Poller) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLET) as u32,
            u64: super::WAKE,
        };
        // SAFETY: the listener and poller own their FDs and the event lives
        // through epoll_ctl. Closing the listener removes its watch.
        if unsafe {
            libc::epoll_ctl(
                poller.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                self.listener.as_raw_fd(),
                &mut event,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    // Keep at most one partial response. A slow reader must never delay
    // supervision or force the master to buffer an unbounded set of replies.
    pub(super) fn serve(&mut self, snapshot: impl FnOnce() -> Vec<u8>) {
        let mut reply = match self.reply.take() {
            Some(reply) if Instant::now() < reply.deadline => reply,
            _ => {
                let Ok((client, _)) = self.listener.accept() else {
                    return;
                };
                if peer_pid(&client).is_err() {
                    return;
                }
                Reply {
                    client,
                    bytes: snapshot(),
                    sent: 0,
                    deadline: Instant::now() + TIMEOUT,
                }
            }
        };
        // accept does not inherit O_NONBLOCK on Linux.
        let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
        match reply
            .client
            .send_with_flags(&reply.bytes[reply.sent..], flags)
        {
            Ok(0) => return,
            Ok(n) => reply.sent += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => return,
        }
        if reply.sent < reply.bytes.len() {
            self.reply = Some(reply);
        }
    }
}

fn set_read_timeout(client: &Socket, remaining: Duration) -> io::Result<()> {
    // SO_RCVTIMEO uses whole microseconds. A zero timeval would disable it.
    if remaining.as_micros() == 0 {
        return Err(io::ErrorKind::TimedOut.into());
    }
    client.set_read_timeout(Some(remaining))
}

pub(super) fn query(file: &File, pid: i32) -> io::Result<Vec<u8>> {
    let mut client = socket()?;
    client.connect(&address(file, pid)?)?;
    if peer_pid(&client)? != pid {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    client.set_nonblocking(false)?;
    let deadline = Instant::now() + TIMEOUT;
    let mut bytes = Vec::new();
    let mut buf = [0; 16384];
    loop {
        set_read_timeout(&client, deadline.saturating_duration_since(Instant::now()))?;
        let n = match client.read(&mut buf) {
            Ok(0) => return Ok(bytes),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Err(e) => return Err(e),
        };
        if bytes.len() + n > MAX_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        bytes.extend_from_slice(&buf[..n]);
    }
}

#[test]
fn new_status_clients_wake_idle_master_once_without_spinning_on_backlog() {
    super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
        let addr = address(&master.pid_file().file, std::process::id() as i32).unwrap();
        for _ in 0..2 {
            let mut client = socket().unwrap();
            client.connect(&addr).unwrap();
            assert_eq!(master.poller.wait(100).unwrap(), [super::WAKE]);
            // A slow previous reply may prevent accept for several turns.
            assert!(master.poller.wait(0).unwrap().is_empty());
            master.serve_status();
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).unwrap();
            // This in-process client verifies the wake and the accept,
            // but must never pass the independent peer credential check.
            assert!(bytes.is_empty());
        }
    });
}

#[test]
fn submicrosecond_deadline_never_disables_the_socket_timeout() {
    let client = socket().unwrap();
    for remaining in [Duration::ZERO, Duration::from_nanos(999)] {
        assert_eq!(
            set_read_timeout(&client, remaining).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }
    set_read_timeout(&client, Duration::from_micros(1)).unwrap();
    assert!(client.read_timeout().unwrap().is_some());
}

#[test]
fn partial_snapshot_resumes_without_rebuilding_and_releases_client() {
    let mut endpoint = Endpoint {
        listener: socket().unwrap(),
        reply: None,
    };
    for disconnect in [false, true] {
        let (client, mut reader) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
        client.set_send_buffer_size(4096).unwrap();
        reader.set_read_timeout(Some(TIMEOUT)).unwrap();
        let client_fd = client.as_raw_fd();
        let bytes = (0..128 * 1024).map(|i| i as u8).collect::<Vec<_>>();
        endpoint.reply = Some(Reply {
            client,
            bytes: bytes.clone(),
            sent: 0,
            deadline: Instant::now() + TIMEOUT,
        });
        let unexpected = || panic!("must finish the original snapshot");
        endpoint.serve(unexpected);
        let first = endpoint.reply.as_ref().unwrap().sent;
        assert!(first > 0 && first < bytes.len());
        let mut fds = Vec::new();
        endpoint.close_in_child(&mut fds);
        assert_eq!(fds, [endpoint.listener.as_raw_fd(), client_fd]);
        if disconnect {
            // A concurrent fork can retain a copy of the reader. Disconnect
            // the socket itself so the next send sees the closed peer.
            let _inherited = reader.try_clone().unwrap();
            reader.shutdown(std::net::Shutdown::Both).unwrap();
            drop(reader);
            endpoint.serve(unexpected);
            assert!(endpoint.reply.is_none());
        } else {
            let mut received = vec![0; bytes.len()];
            let mut offset = 0;
            while endpoint.reply.is_some() {
                let n = reader.read(&mut received[offset..]).unwrap();
                assert_ne!(n, 0);
                offset += n;
                endpoint.serve(unexpected);
            }
            reader.read_exact(&mut received[offset..]).unwrap();
            assert_eq!(received, bytes);
        }
    }
}
