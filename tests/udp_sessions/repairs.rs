//! Live-worker recovery through the real supervisor, grant and restore paths.
use super::*;
use crate::probe::{REPAIR_PROBE, repair_marker};

// Neither the kernel's reuseport hash nor the Windows listener salt is a
// test input. Select a pair by callbacks, retaining all client sockets so
// the OS cannot recycle one of the tuples while we are searching.
fn sibling_flows(master: &Master, server: &UdpSocket) -> (Client, Client, usize) {
    let mut candidates: Vec<Client> = Vec::new();
    for _ in 0..64 {
        let mut stream = Client::new();
        stream.exchange(master, server, &[0, 61]);
        let q = stream.identity.unwrap().partition;
        if let Some(index) = candidates
            .iter()
            .position(|other| other.owner == stream.owner && other.identity.unwrap().partition != q)
        {
            let other = candidates.swap_remove(index);
            let other_q = other.identity.unwrap().partition;
            assert_eq!(other_q.abs_diff(q), 4);
            let count = candidates.len() + 2;
            return if q > other_q {
                (stream, other, count)
            } else {
                (other, stream, count)
            };
        }
        candidates.push(stream);
    }
    panic!("no sibling partitions on one PID");
}

pub(super) fn partition(request: bool) {
    let (server, next) = (socket(), socket());
    let mut master = Master::start(request, &server, NORMAL);
    let (mut repaired, mut healthy, sessions) = sibling_flows(&master, &server);
    let pid = repaired.owner;
    let id = repaired.identity.unwrap();
    let marker = master.dir.join(repair_marker(pid, id.partition));
    wait("registered sibling sessions", || {
        process::status(&master.pid())
            .unwrap()
            .managed_udp
            .unwrap()
            .registered_sessions
            == sessions
    });
    #[cfg(target_os = "linux")]
    let original = [id.source, healthy.identity.unwrap().source].map(|addr| {
        let set = inodes(addr);
        assert_eq!(set.len(), 1);
        let inode = *set.first().unwrap();
        assert!(owns(pid, inode) && owns(master.child.id(), inode));
        (addr, inode)
    });

    // Keep one reply outstanding while the owner retires just this q.
    let delayed = repaired.send(&master, &server, &REPAIR_PROBE);
    assert_eq!(repaired.owner, pid);
    fs::write(&marker, []).unwrap();
    wait("partition marker consumed", || !marker.exists());
    healthy.exchange(&master, &server, &[1, 62]);
    assert_eq!(healthy.owner, pid);
    wait("live PID single partition reinstalled", || {
        let s = process::status(&master.pid()).unwrap();
        let udp = s.managed_udp.unwrap();
        assert_eq!(s.active_generation, Some(master.generation));
        assert_eq!(udp.reinstalled_readers, 0);
        assert_eq!(udp.registry_reconnects, 0);
        assert!(udp.partition_repairs <= 1);
        udp.phase == process::UdpPhase::Serving
            && udp.serving_partitions == 8
            && udp.partition_repairs == 1
            && udp.registered_sessions == sessions
    });
    master.wait_original_active();
    repaired.exchange(&master, &server, &[2, 63]);
    assert_eq!(repaired.owner, pid);
    server.send_to(&delayed.wire, delayed.source).unwrap();
    assert_eq!(repaired.check_reply(&master, &delayed), pid);
    healthy.exchange(&master, &server, &[2, 64]);
    assert_eq!(healthy.owner, pid);
    #[cfg(target_os = "linux")]
    for (addr, inode) in original {
        assert_eq!(inodes(addr), BTreeSet::from([inode]));
        assert!(owns(pid, inode) && owns(master.child.id(), inode));
    }

    // Re-export both Socket A references from the repaired worker. The
    // candidate uses a different backend for genuinely new sessions.
    let delayed = repaired.send(&master, &server, &[3, 65]);
    fs::write(master.dir.join("release"), []).unwrap();
    master.reload(2, &next);
    repaired.reply(&master, &server, &delayed);
    repaired.exchange(&master, &server, &[4, 66]);
    healthy.exchange(&master, &server, &[4, 67]);
    #[cfg(target_os = "linux")]
    for (addr, inode) in original {
        assert_eq!(inodes(addr), BTreeSet::from([inode]));
    }
    master.stop();
}

#[cfg(target_os = "linux")]
pub(super) fn registration_channel() {
    let (server, next) = (socket(), socket());
    let mut master = Master::start(false, &server, NORMAL);
    let mut client = Client::new();
    let marker = master.dir.join("disconnect-registry");
    fs::write(&marker, []).unwrap();
    let first = client.send(&master, &server, b"disconnect-registry");
    assert!(!marker.exists());
    let pid = client.owner;
    let old = inodes(first.source);
    assert_eq!(old.len(), 1);
    let inode = *old.first().unwrap();
    wait("registry replay on a replacement channel", || {
        let udp = process::status(&master.pid()).unwrap().managed_udp.unwrap();
        assert_eq!(udp.reinstalled_readers, 0);
        assert_eq!(udp.partition_repairs, 0);
        assert!(udp.registry_reconnects <= 1);
        udp.phase == process::UdpPhase::Serving
            && udp.registry_reconnects == 1
            && udp.registered_sessions == 1
            && owns(master.child.id(), inode)
    });
    master.wait_original_active();
    assert!(owns(pid, inode));
    // Replaying the custody entry may not resend its user datagram.
    server
        .set_read_timeout(Some(Duration::from_millis(150)))
        .unwrap();
    let error = server.recv_from(&mut [0; 64]).unwrap_err();
    assert!(matches!(
        error.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    ));
    server
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    server.send_to(&first.wire, first.source).unwrap();
    assert_eq!(client.check_reply(&master, &first), pid);
    let delayed = client.send(&master, &server, b"after-reconnect");
    assert_eq!(client.owner, pid);
    fs::write(master.dir.join("release"), []).unwrap();
    master.reload(2, &next);
    client.reply(&master, &server, &delayed);
    client.exchange(&master, &server, b"after-reload");
    assert_eq!(inodes(first.source), old);
    master.stop();
}
