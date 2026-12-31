//! Native smoke test. Helper processes execute the same test entry point,
//! receiving PID-specific Winsock records over their private standard input.
//! The parent never receives on the listener or distributes client packets.
use crate::{
    net::{bind_udp_listener, packet_info::PacketReader},
    platform::windows::{duplicate, import},
};
use std::{
    collections::BTreeSet,
    io::{self, Read, Write},
    net::{SocketAddr, UdpSocket},
    os::windows::io::AsRawSocket,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use windows_sys::Win32::Networking::WinSock::{
    POLLRDNORM, WSAGetLastError, WSAPOLLFD, WSAPROTOCOL_INFOW, WSAPoll,
};

const CONTROL: &str = "AEG_MAIA_TEST_FORWARD_CONTROL";

fn helper(parent: SocketAddr) -> io::Result<()> {
    // Initialize Winsock in the newly spawned process before WSASocketW.
    let control = UdpSocket::bind("127.0.0.1:0")?;
    control.connect(parent)?;
    control.set_nonblocking(true)?;
    let mut bytes = vec![0; size_of::<WSAPROTOCOL_INFOW>()];
    io::stdin().read_exact(&mut bytes)?;
    let socket = UdpSocket::from(import(&bytes)?);
    let bound = socket.local_addr()?;
    let reader = PacketReader::default();
    let id = std::process::id().to_le_bytes();
    control.send(&id)?;
    let mut fds = [socket.as_raw_socket(), control.as_raw_socket()].map(|fd| WSAPOLLFD {
        fd: fd as _,
        events: POLLRDNORM,
        revents: 0,
    });
    let end = Instant::now() + Duration::from_secs(45);
    while Instant::now() < end {
        // SAFETY: both nonblocking sockets and both entries stay alive.
        if unsafe { WSAPoll(fds.as_mut_ptr(), 2, 100) } < 0 {
            // SAFETY: capture this thread's Winsock error immediately.
            return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
        }
        if fds[1].revents != 0 {
            let mut stop = [0; 4];
            if control.recv(&mut stop)? == 4 && stop == id {
                return Ok(());
            }
        }
        if fds[0].revents != 0 {
            let mut response = [0; 8];
            match reader.receive_local(&socket, &mut response[..4], bound) {
                Ok((n @ (0 | 4), peer, local, _)) => {
                    assert_eq!(local, SocketAddr::from(([127, 0, 0, 1], bound.port())));
                    response[4..].copy_from_slice(&id);
                    if n == 0 {
                        response[..4].fill(0)
                    }
                    assert_eq!(reader.send_local(&socket, &response, local, peer)?, 8);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                Err(e) => return Err(e),
                _ => return Err(io::Error::other("unexpected test datagram")),
            }
        }
    }
    Err(io::ErrorKind::TimedOut.into())
}

struct Readers(Vec<Child>);

impl Drop for Readers {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn simultaneous_processes_receive_from_one_exclusive_socket() -> io::Result<()> {
    if let Ok(addr) = std::env::var(CONTROL) {
        return helper(addr.parse().unwrap());
    }
    for count in [1, 2, 4, 8] {
        cohort(count)?;
    }
    Ok(())
}

fn cohort(count: usize) -> io::Result<()> {
    // Exercise each process's own WSARecvMsg lookup and IP_PKTINFO on the
    // duplicated wildcard listener. A connected client checks the reply source.
    let listener = bind_udp_listener("0.0.0.0:0".parse().unwrap())?;
    let control = UdpSocket::bind("127.0.0.1:0")?;
    control.set_read_timeout(Some(Duration::from_secs(5)))?;
    let destination = SocketAddr::from(([127, 0, 0, 1], listener.local_addr()?.port()));
    let mut clients = Vec::new();
    for _ in 0..8 {
        let client = UdpSocket::bind("127.0.0.1:0")?;
        client.connect(destination)?;
        client.set_read_timeout(Some(Duration::from_millis(20)))?;
        clients.push(client);
    }
    let mut readers = Readers(Vec::new());
    let mut controls = Vec::new();
    for _ in 0..count {
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.arg("--exact")
            .arg("net::udp::forward::windows::simultaneous_processes_receive_from_one_exclusive_socket")
            .arg("--nocapture")
            .env(CONTROL, control.local_addr()?.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::null());
        readers.0.push(cmd.spawn()?);
        let child = readers.0.last_mut().unwrap();
        let id = child.id();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&duplicate(&listener, id)?)?;
        let mut bytes = [0; 4];
        let (n, endpoint) = control.recv_from(&mut bytes)?;
        assert_eq!((n, u32::from_le_bytes(bytes)), (4, id));
        controls.push(endpoint);
    }
    // All readers are active before the first probe. A zero-length UDP
    // datagram is a success and cannot be mistaken for an empty poll.
    clients[0].set_read_timeout(Some(Duration::from_secs(5)))?;
    clients[0].send(&[])?;
    let mut empty = [0; 8];
    assert_eq!(clients[0].recv(&mut empty)?, 8);
    assert_eq!(&empty[..4], &[0; 4]);
    clients[0].set_read_timeout(Some(Duration::from_millis(20)))?;
    let pid = u32::from_le_bytes(empty[4..].try_into().unwrap());
    assert!(readers.0.iter().any(|child| child.id() == pid));
    // Two disjoint sequence ranges. Count successful direct replies only
    // in their own window, so late replies cannot mask starvation.
    let mut seen = BTreeSet::new();
    let mut sent = 0u32;
    for flows in [1, clients.len()] {
        let mut counts = vec![0usize; count];
        let end = Instant::now() + Duration::from_secs(5);
        let first = sent + 1;
        let mut burst = 0;
        while Instant::now() < end && (burst < flows || counts.iter().any(|n| *n < 8)) {
            let client = &clients[burst % flows];
            burst += 1;
            for _ in 0..16 {
                sent += 1;
                client.send(&sent.to_le_bytes())?;
            }
            for _ in 0..16 {
                let mut bytes = [0; 8];
                match client.recv(&mut bytes) {
                    Ok(8) => {
                        let seq = u32::from_le_bytes(bytes[..4].try_into().unwrap());
                        let pid = u32::from_le_bytes(bytes[4..].try_into().unwrap());
                        assert!((1..=sent).contains(&seq) && seen.insert(seq));
                        let reader = readers
                            .0
                            .iter()
                            .position(|child| child.id() == pid)
                            .unwrap();
                        if seq >= first {
                            counts[reader] += 1;
                        }
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                        ) =>
                    {
                        break;
                    }
                    Err(e) => return Err(e),
                    _ => panic!("bad UDP reply length"),
                }
            }
        }
        assert!(
            counts.iter().all(|n| *n >= 8),
            "direct replies per PID ({flows} flows): {counts:?}"
        );
    }
    for (child, addr) in readers.0.iter_mut().zip(controls) {
        control.send_to(&child.id().to_le_bytes(), addr)?;
        assert!(child.wait()?.success());
    }
    Ok(())
}

// No control pipe, public UDP traffic or timer can wake this wait. The
// receiver and sender run in different PIDs with a named shared mapping.
fn wait_for_hint(wake: &super::wake::Wake) -> io::Result<()> {
    let connector = crate::net::Connector::new();
    let listener = bind_udp_listener("127.0.0.1:0".parse().unwrap())?;
    let socket = wake.watch(1).unwrap();
    let mut accepts = Vec::new();
    let start = Instant::now();
    let follower = connector.wait_windows_managed(
        std::iter::empty(),
        [&listener, socket].into_iter(),
        5000,
        &mut accepts,
    )?;
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "WSAPoll missed the last notification"
    );
    assert!(accepts.is_empty() && !follower);
    assert_eq!(socket.recv_from(&mut [0; 8])?.0, 1);
    assert!(!wake.armed()?);
    wake.disarm()
}

#[test]
fn last_packet_and_returned_credit_wake_a_sleeping_peer_process() -> io::Result<()> {
    use crate::memory::SharedMemory;
    use std::sync::Arc;
    const NS: &str = "AEG_MAIA_TEST_UDP_WAKE_NAMESPACE";
    let plan = super::Plan {
        max_receivers: 2,
        partitions: 2,
        descriptors: 1,
        blocks: [1; 3],
    };
    let zones = [plan.zone("forward")?];
    let bytes = SharedMemory::minimum_zone_bytes(&zones)?;
    let attach = |memory, reader| -> io::Result<_> {
        let memory: Arc<SharedMemory> = Arc::new(memory);
        let mut f = plan.attach(
            memory.region("forward")?,
            1,
            2,
            0,
            reader,
            11 + reader as u64,
            0,
        )?;
        let wake = f.attach_wake(super::wake::bind(std::iter::empty())?)?;
        f.activate()?;
        Ok((f, wake))
    };
    if let Ok(namespace) = std::env::var(NS) {
        let (mut tx, wake) = attach(
            SharedMemory::open_named_zones(&namespace, bytes, &zones)?,
            1,
        )?;
        tx.wait_credit(true)?;
        wake.arm()?;
        let packet = super::Packet {
            peer: "127.0.0.1:10001".parse().unwrap(),
            local: "127.0.0.1:443".parse().unwrap(),
            interface: 0,
            sequence: 1,
            received_ms: 1,
            delete_seq: 0,
            route_sample: 11,
        };
        std::thread::sleep(Duration::from_millis(25));
        assert!(tx.try_send(0, 11, &packet, b"last")?);
        wait_for_hint(&wake)?;
        assert!(tx.reclaim_credits()?);
        // Payload returns precede settlement. The receiver may still be
        // running its callback when the sender wakes on another CPU.
        let end = Instant::now() + Duration::from_secs(2);
        while !tx.is_drained()? {
            assert!(Instant::now() < end, "missing completion");
            std::thread::yield_now();
        }
        return Ok(());
    }
    let namespace = format!("wake{}", std::process::id());
    let (mut rx, wake) = attach(
        SharedMemory::create_named_zones(&namespace, bytes, &zones)?,
        0,
    )?;
    wake.arm()?;
    let child=Command::new(std::env::current_exe()?)
        .arg("--exact")
        .arg("net::udp::forward::windows::last_packet_and_returned_credit_wake_a_sleeping_peer_process")
        .arg("--nocapture")
        .env(NS,namespace)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()?;
    let mut guard = Readers(vec![child]);
    wait_for_hint(&wake)?;
    std::thread::sleep(Duration::from_millis(25));
    let mut buf = [0; 4];
    let (ticket, _, n) = rx.try_recv(1, 12, 0, &mut buf)?.unwrap();
    assert_eq!((n, &buf), (4, b"last"));
    rx.settle(ticket)?;
    assert!(guard.0[0].wait()?.success());
    Ok(())
}

// A named test-only checkpoint orders observations. It is never a wait
// handle or a replacement for the production wake socket under test.
#[test]
fn partition_repair_keeps_sibling_live_across_processes() -> io::Result<()> {
    use super::{Packet, Plan, ZoneSpec};
    use crate::memory::SharedMemory;
    use std::sync::{
        Arc,
        atomic::Ordering::{Acquire, Release},
    };
    const NS: &str = "AEG_MAIA_TEST_UDP_PARTITION_NAMESPACE";
    let plan = Plan {
        max_receivers: 2,
        partitions: 4,
        descriptors: 1,
        blocks: [2; 3],
    };
    let zones = [plan.zone("forward")?, ZoneSpec::atomic("checkpoint", 8)];
    let bytes = SharedMemory::minimum_zone_bytes(&zones)?;
    let child = std::env::var(NS).ok();
    let namespace = child
        .clone()
        .unwrap_or_else(|| format!("partition{}", std::process::id()));
    let reader = usize::from(child.is_some());
    let shared = Arc::new(if child.is_some() {
        SharedMemory::open_named_zones(&namespace, bytes, &zones)?
    } else {
        SharedMemory::create_named_zones(&namespace, bytes, &zones)?
    });
    let checkpoint = shared.region("checkpoint")?;
    let phase = &checkpoint.atomic_words(0)?[0];
    let mut forward = plan.attach(
        shared.region("forward")?,
        1,
        2,
        0,
        reader,
        11 + reader as u64,
        0,
    )?;
    let wake = forward.attach_wake(super::wake::bind(std::iter::empty())?)?;
    forward.activate()?;
    let wait = |until: u64| {
        let end = Instant::now() + Duration::from_secs(10);
        while phase.load(Acquire) < until {
            assert!(Instant::now() < end, "missing partition checkpoint {until}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    if reader == 1 {
        let packet = Packet {
            peer: "127.0.0.1:10001".parse().unwrap(),
            local: "127.0.0.1:443".parse().unwrap(),
            interface: 0,
            sequence: 1,
            received_ms: 1,
            delete_seq: 0,
            route_sample: 11,
        };
        assert!(forward.try_send(2, 11, &packet, b"old")?);
        wake.arm()?;
        phase.store(1, Release);
        wait_for_hint(&wake)?;
        assert_eq!(forward.target(2)?, 0);
        assert!(forward.try_send(
            0,
            11,
            &Packet {
                sequence: 2,
                ..packet
            },
            b"live"
        )?);
        phase.store(2, Release);
        wait(3);
        let mut changes = 0;
        forward.retire_directions(&mut changes, |q| assert_eq!(q, 2))?;
        wait(4);
        assert_eq!(forward.target(2)?, 31);
        assert!(!forward.try_send(2, 11, &packet, b"old")?);
        assert!(forward.try_send(
            2,
            31,
            &Packet {
                sequence: 3,
                route_sample: 31,
                ..packet
            },
            b"new"
        )?);
        wait(5);
        assert!(forward.is_drained()?);
        return Ok(());
    }
    let worker = Command::new(std::env::current_exe()?)
        .arg("--exact")
        .arg("net::udp::forward::windows::partition_repair_keeps_sibling_live_across_processes")
        .arg("--nocapture")
        .env(NS, namespace)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()?;
    let mut guard = Readers(vec![worker]);
    wait(1);
    assert_eq!(
        forward.pause_partition(2).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    wait(2);
    let mut buf = [0; 4];
    let (ticket, _, n) = forward.try_recv(1, 12, 0, &mut buf)?.unwrap();
    assert_eq!(&buf[..n], b"live");
    forward.settle(ticket)?;
    wake.arm()?;
    phase.store(3, Release);
    wait_for_hint(&wake)?;
    assert_eq!(forward.pause_partition(2)?, 1);
    wake.arm()?;
    forward.resume_partition(2, 31)?;
    phase.store(4, Release);
    wait_for_hint(&wake)?;
    let (ticket, _, n) = forward.try_recv(1, 12, 2, &mut buf)?.unwrap();
    assert_eq!(&buf[..n], b"new");
    forward.settle(ticket)?;
    phase.store(5, Release);
    assert!(guard.0[0].wait()?.success());
    Ok(())
}
