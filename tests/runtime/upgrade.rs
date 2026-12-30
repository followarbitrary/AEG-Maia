//! A v1 serving peer controls when descriptors and decisions reach a real candidate.
use super::*;
use aeg_maia::{ipc::Packet, platform::Channel};
use socket2::{Domain, SockAddr, Socket, Type};
use std::os::{fd::AsRawFd, unix::fs::MetadataExt};

struct Frame(u8);

impl Packet for Frame {
    fn encode(&self) -> io::Result<Vec<u8>> {
        Ok(vec![b'M', b'U', 1, self.0])
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        match bytes {
            [b'M', b'U', 1, kind] => Ok(Self(*kind)),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }
    fn descriptor_count(&self) -> usize {
        usize::from(matches!(self.0, 2 | 5)) // Listener or Lock
    }
}

fn expect(session: &Channel, kind: u8) {
    let packet = poll("upgrade frame", || session.recv::<Frame>().unwrap());
    assert_eq!(packet.message.0, kind);
}

fn candidate(timeout_ms: u64) -> (Runtime, Channel, TcpListener, fs::File) {
    let directory = TempDirectory::new("upgrade-peer");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    fs::write(
        directory.0.join("maia.toml"),
        config(address, 1)
            .replace("max_retries = 5", "max_retries = 0")
            .replace(
                "startup_timeout_ms = 3000",
                &format!("startup_timeout_ms = {timeout_ms}"),
            ),
    )
    .unwrap();
    let mut pid = fs::File::create_new(directory.0.join("aeg-maia.pid")).unwrap();
    // SAFETY: keep the same open file description locked through the decision.
    assert_eq!(unsafe { libc::flock(pid.as_raw_fd(), libc::LOCK_EX) }, 0);
    let old = std::process::id();
    writeln!(pid, "{old}").unwrap();
    let meta = pid.metadata().unwrap();
    let name = format!("\0maia-upgrade-v1/{old}/{}/{}", meta.dev(), meta.ino());
    let endpoint = Socket::new(Domain::UNIX, Type::SEQPACKET.nonblocking(), None).unwrap();
    endpoint.bind(&SockAddr::unix(name).unwrap()).unwrap();
    endpoint.listen(1).unwrap();
    let mut next = Runtime {
        master: ManagedChild::spawn(&directory.0, "next", &["-s", "upgrade"]),
        directory,
        address,
    };
    let (socket, _) = poll("upgrade session", || {
        next.master.assert_running();
        endpoint.accept().ok()
    });
    let session = Channel::from_owned(socket.into());
    session.send(&Frame(0), None).unwrap(); // Welcome
    expect(&session, 1); // Request
    (next, session, listener, pid)
}

fn send_listener(session: &Channel, listener: &TcpListener) {
    session.send(&Frame(2), Some(listener.as_raw_fd())).unwrap();
    session.send(&Frame(3), None).unwrap(); // End
}

#[test]
fn binary_upgrade_rejects_listeners_queued_after_transfer_deadline() {
    const TIMEOUT_MS: u64 = 500;
    let (mut next, session, listener, _pid) = candidate(TIMEOUT_MS);
    // Request means the transfer deadline is already armed. Ensure the
    // entire remaining batch is readable on wakeup, even though it is late.
    send_signal(next.master.id(), libc::SIGSTOP);
    wait_stopped(next.master.id());
    thread::sleep(Duration::from_millis(TIMEOUT_MS + 50));
    send_listener(&session, &listener);
    send_signal(next.master.id(), libc::SIGCONT);

    assert!(!next.master.wait().success());
    let logs = next.master.logs();
    assert!(!logs.contains("master: spawned "), "{logs}");
    assert!(
        logs.contains("timed out") || logs.contains("timeout"),
        "{logs}"
    );
}

#[test]
fn binary_upgrade_rolls_back_if_worker_exits_before_committed() {
    let (mut next, session, listener, pid) = candidate(3000);
    send_listener(&session, &listener);
    expect(&session, 4); // Activated
    session.send(&Frame(5), Some(pid.as_raw_fd())).unwrap();
    expect(&session, 6); // Commit

    // Give the candidate half its one-second decision window to revoke
    // admission. A queued Committed would retire the only healthy generation.
    send_signal(next.children()[0], libc::SIGKILL);
    let until = Instant::now() + Duration::from_millis(500);
    poll("candidate cancellation", || {
        (session.recv::<Frame>().is_err() || Instant::now() >= until).then_some(())
    });
    assert!(
        session.send(&Frame(7), None).is_err(),
        "candidate accepted Committed after losing its only worker"
    );
    assert!(!next.master.wait().success(), "{}", next.master.logs());
    assert!(!next.master.logs().contains("master: active generation="));
    // The failed candidate received a duplicate of the serving master's
    // lock. Closing its copy must leave the original exclusive lock intact.
    assert!(aeg_maia::process::is_master_running(&next.pidfile()));
}
