//! Linux-only diagnostics. The kernel's aggregate UDP memory counter is
//! approximate. Per-queue drops and socket charges are sampled separately.
use std::{
    fs,
    io::{BufRead, BufReader},
    net::{SocketAddr, UdpSocket},
    os::fd::AsRawFd,
};

#[derive(Debug, Default, PartialEq)]
struct Queues {
    sockets: u64,
    drops: u64,
}

#[derive(Default)]
struct Table {
    listener: Queues,
    backend: Queues,
    clients: Queues,
    upstream: Queues,
}

fn parse_addr(field: &str) -> Option<SocketAddr> {
    let (raw, port) = field.split_once(':')?;
    let ip = u32::from_str_radix(raw, 16).ok()?.to_ne_bytes();
    Some(SocketAddr::from((ip, u16::from_str_radix(port, 16).ok()?)))
}

impl Table {
    fn observe_ss(&mut self, line: &str, listen: SocketAddr, backend: SocketAddr) -> bool {
        let mut fields = line.split_ascii_whitespace().skip(3);
        let Some(local) = fields.next().and_then(|f| f.parse().ok()) else {
            return false;
        };
        let Some(peer) = fields.next().and_then(|f| match f {
            "0.0.0.0:*" | "*:*" => Some(SocketAddr::from(([0; 4], 0))),
            _ => f.parse().ok(),
        }) else {
            return false;
        };
        let Some(drops) = fields
            .next()
            .and_then(|s| s.strip_prefix("skmem:("))
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|s| s.split(',').find_map(|field| field.strip_prefix('d')))
            .and_then(|s| s.parse().ok())
        else {
            return false;
        };
        self.add(local, peer, drops, listen, backend);
        true
    }

    // seq_file on the test kernel repeatedly walks UDP hash buckets.
    // Prefer a single streaming inet_diag dump via iproute2 when available.
    fn fast_dump(listen: SocketAddr, backend: SocketAddr) -> Option<Self> {
        use std::process::{Command, Stdio};
        let mut child = Command::new("ss")
            .args([
                "-H",
                "-O",
                "-4",
                "-u",
                "-a",
                "-m",
                "-n",
                "( src 127.0.0.0/8 )",
            ])
            .env("LC_ALL", "C")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let mut table = Self::default();
        let mut line = String::new();
        let mut reader = BufReader::new(child.stdout.take().expect("piped output"));
        let valid = loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break true,
                Ok(_) if table.observe_ss(&line, listen, backend) => {}
                _ => break false,
            }
        };
        drop(reader);
        (child.wait().ok()?.success()
            && valid
            && table.listener.sockets > 0
            && table.backend.sockets == 1)
            .then_some(table)
    }

    fn observe(&mut self, line: &str, listen: SocketAddr, backend: SocketAddr) {
        let mut fields = line.split_ascii_whitespace().skip(1);
        let (Some(local), Some(peer)) = (
            fields.next().and_then(parse_addr),
            fields.next().and_then(parse_addr),
        ) else {
            return;
        };
        let Some(drops) = fields.nth(9).and_then(|s| s.parse::<u64>().ok()) else {
            return;
        };
        self.add(local, peer, drops, listen, backend);
    }

    fn add(
        &mut self,
        local: SocketAddr,
        peer: SocketAddr,
        drops: u64,
        listen: SocketAddr,
        backend: SocketAddr,
    ) {
        let queue = if local == listen {
            &mut self.listener
        } else if local == backend {
            &mut self.backend
        } else {
            let std::net::IpAddr::V4(ip) = local.ip() else {
                return;
            };
            match ip.octets() {
                [127, 1, _, 1] if peer == listen => &mut self.clients,
                [127, 2, _, 1] if peer == backend => &mut self.upstream,
                _ => return,
            }
        };
        queue.sockets += 1;
        queue.drops += drops;
    }
}

fn proc_dump(listen: SocketAddr, backend: SocketAddr) -> Option<Table> {
    let file = fs::File::open("/proc/net/udp").ok()?;
    let mut reader = BufReader::new(file);
    let mut table = Table::default();
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => table.observe(&line, listen, backend),
            Err(_) => return None,
        }
    }
    Some(table)
}

pub(super) fn queues(label: &str, listen: SocketAddr, backend: SocketAddr) {
    let Some(table) = Table::fast_dump(listen, backend).or_else(|| proc_dump(listen, backend))
    else {
        return;
    };
    for (kind, q) in [
        ("listener", table.listener),
        ("backend", table.backend),
        ("clients", table.clients),
        ("upstream", table.upstream),
    ] {
        println!(
            "queues={label} kind={kind} sockets={} drops={}",
            q.sockets, q.drops
        )
    }
}

fn classify(used: u64, limits: [u64; 3], pages: u64) -> &'static str {
    let estimate = used.saturating_add(pages);
    if estimate > limits[2] {
        "over_max"
    } else if estimate > limits[0] {
        "over_min"
    } else {
        "under_min"
    }
}

pub(super) fn plan(count: usize, clients: usize) {
    let Ok(stats) = fs::read_to_string("/proc/net/sockstat") else {
        return;
    };
    let Ok(limits) = fs::read_to_string("/proc/sys/net/ipv4/udp_mem") else {
        return;
    };
    let Some(used) = stats
        .lines()
        .find_map(|line| line.strip_prefix("UDP:"))
        .and_then(|s| s.split_once("mem "))
        .and_then(|(_, n)| n.trim().parse::<u64>().ok())
    else {
        return;
    };
    let Some([low, middle, high]) = limits
        .split_ascii_whitespace()
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()
        .ok()
        .and_then(|v| <[u64; 3]>::try_from(v).ok())
    else {
        return;
    };
    // The observed small datagram workload keeps about one accounting
    // page per socket after its first receive. 8 listeners, 2 backends
    // and one extra client/upstream pair for the new-backend probe.
    let pages = (count + clients + 12) as u64;
    let risk = classify(used, [low, middle, high], pages);
    // SAFETY: reads the system page size without changing any parameters.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    println!(
        "plan=udp page_bytes={size} existing_pages={used} estimated_extra_pages={pages} risk={risk} epoll_watches_approx={}",
        2 * count
    );
}

pub(super) fn charge(label: &str, socket: &UdpSocket) {
    let mut words = [0u32; libc::SK_MEMINFO_DROPS as usize + 1];
    let mut len = size_of_val(&words) as libc::socklen_t;
    // SAFETY: valid socket and writable fixed-size u32 buffer. The kernel
    // returns the actual byte count, checked before accessing the fields.
    let rc = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_MEMINFO,
            words.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc == 0 && len as usize == size_of_val(&words) {
        println!(
            "socket={label} rx_bytes={} fwd_alloc_bytes={} drops={}",
            words[libc::SK_MEMINFO_RMEM_ALLOC as usize],
            words[libc::SK_MEMINFO_FWD_ALLOC as usize],
            words[libc::SK_MEMINFO_DROPS as usize]
        );
    }
}

pub(super) fn process(label: &str, role: &str, pid: u32) {
    let Ok(smaps) = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")) else {
        return;
    };
    let kb = |key: &str| {
        smaps
            .lines()
            .find_map(|l| l.strip_prefix(key))
            .and_then(|s| s.split_ascii_whitespace().next())
            .unwrap_or("?")
    };
    let Ok(fds) = fs::read_dir(format!("/proc/{pid}/fd")) else {
        return;
    };
    let mut count = 0;
    let mut highest = 0;
    for fd in fds.flatten() {
        if let Ok(number) = fd.file_name().to_string_lossy().parse::<u32>() {
            count += 1;
            highest = highest.max(number);
        }
    }
    println!(
        "process={label} role={role} pid={pid} rss_kib={} pss_kib={} private_dirty_kib={} fds={count} highest_fd={highest}",
        kb("Rss:"),
        kb("Pss:"),
        kb("Private_Dirty:")
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_shared_port_queues_and_excludes_other_processes() {
        let listen: SocketAddr = "127.0.0.1:41000".parse().unwrap();
        let echo: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let mut t = Table::default();
        t.observe("sl local_address rem_address st", listen, echo);
        for (local, remote, drops) in [
            (listen, None, 2),
            (listen, None, 1),
            (echo, None, 31),
            ("127.1.0.1:10000".parse().unwrap(), Some(listen), 4),
            ("127.2.0.1:10001".parse().unwrap(), Some(echo), 7),
            ("127.2.0.1:10001".parse().unwrap(), None, 99),
            ("127.0.0.2:41000".parse().unwrap(), None, 88),
            ("127.1.0.1:10002".parse().unwrap(), Some(echo), 77),
        ] {
            let address = |a: SocketAddr| {
                let std::net::IpAddr::V4(ip) = a.ip() else {
                    unreachable!()
                };
                format!("{:08X}:{:04X}", u32::from_ne_bytes(ip.octets()), a.port())
            };
            let remote = remote.unwrap_or_else(|| "0.0.0.0:0".parse().unwrap());
            t.observe(
                &format!(
                    "123: {} {} 07 00:00 00:00 00 0 0 456 2 00 {drops}",
                    address(local),
                    address(remote)
                ),
                listen,
                echo,
            );
        }
        assert_eq!(
            t.listener,
            Queues {
                sockets: 2,
                drops: 3
            }
        );
        assert_eq!(
            t.backend,
            Queues {
                sockets: 1,
                drops: 31
            }
        );
        assert_eq!(
            t.clients,
            Queues {
                sockets: 1,
                drops: 4
            }
        );
        assert_eq!(
            t.upstream,
            Queues {
                sockets: 1,
                drops: 7
            }
        );
    }

    #[test]
    fn reads_ss_single_line_memory_and_rejects_incomplete_output() {
        let listen: SocketAddr = "127.0.0.1:41000".parse().unwrap();
        let echo: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let mut t = Table::default();
        for line in [
            "UNCONN 0      0       127.0.0.1:41000  0.0.0.0:* skmem:(r0,rb212992,t0,tb212992,f4096,w0,o0,bl0,d3)",
            "ESTAB 0 0 127.2.0.1:10000 127.0.0.1:41001 skmem:(r0,rb212992,t0,tb212992,f4096,w0,o0,bl0,d42)",
        ] {
            assert!(t.observe_ss(line, listen, echo));
        }
        assert!(!t.observe_ss("ESTAB 0 0 127.2.0.1:10000 127.0.0.1:41001", listen, echo));
        assert_eq!(
            t.listener,
            Queues {
                sockets: 1,
                drops: 3
            }
        );
        assert_eq!(
            t.upstream,
            Queues {
                sockets: 1,
                drops: 42
            }
        );
    }
    #[test]
    fn capacity_considers_current_use_and_both_receiver_sets() {
        let limits = [89295, 119063, 178590];
        assert_eq!(classify(344, limits, 200010), "over_max");
        assert_eq!(classify(344, limits, 100074), "over_min");
        assert_eq!(classify(344, limits, 80010), "under_min");
        assert_eq!(classify(u64::MAX, limits, 1), "over_max");
    }
}
