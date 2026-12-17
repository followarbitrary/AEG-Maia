//! Opt-in end-to-end HTTP/3 measurements. No root privileges or external network.
use super::*;
use std::collections::VecDeque;
use std::net::UdpSocket;

fn server(extra: &str) -> Runtime {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let reservation = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let option = if std::env::var_os("AEG_MAIA_BENCH_H3_COALESCE").is_some() {
        "http3_coalesce_small_responses = true\n"
    } else {
        ""
    };
    let config = configuration(&directory.0, address, "ok")
        .replace(
            "version = \"v1\"",
            &format!("version = \"v3\"\n{option}access_log = false\nmax_body_bytes = 4194304"),
        )
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        + extra;
    fs::create_dir(directory.0.join("public")).unwrap();
    fs::write(directory.0.join("https.toml"), config).unwrap();
    drop(reservation);
    let master = ManagedChild::spawn(
        &directory.0,
        "master",
        binary(),
        &["run", "-c", "https.toml"],
    );
    let mut runtime = Runtime {
        master,
        directory,
        address,
    };
    runtime.wait_log("|master: active generation=1|");
    runtime
}

#[test]
#[ignore = "release measurement with HTTP/3 curl"]
fn small_h3_round_trips() {
    let mut runtime = server("");
    let mut curl = http3_client(
        &runtime,
        "/health?i=[1-1100]",
        &[
            "--fail",
            "--write-out",
            " %{http_version} %{response_code} %{num_connects} %{time_total}\n",
        ],
    );
    assert!(curl.wait().success(), "{}", curl.logs());
    let output = curl.stdout();
    let mut samples = Vec::new();
    for (i, line) in output.lines().enumerate() {
        let prefix = if i == 0 { "ok 3 200 1 " } else { "ok 3 200 0 " };
        let seconds: f64 = line.strip_prefix(prefix).expect(line).parse().unwrap();
        if i >= 100 {
            if seconds >= 0.001 {
                // Match this transfer to the corresponding client qlog stream.
                println!("slow,H3,{},{:.0}", i + 1, seconds * 1e6);
            }
            samples.push((seconds * 1e9).round() as u64);
        }
    }
    assert_eq!(samples.len(), 1000);
    samples.sort_unstable();
    println!(
        "sample,H3,1000,{},{},{}",
        samples.iter().sum::<u64>() / 1000,
        samples[499],
        samples[989]
    );
    println!(
        "tail,H3,{},{},{}",
        samples[998],
        samples[999],
        samples.iter().filter(|&&ns| ns >= 1_000_000).count()
    );
    // Count server datagrams separately to keep the relay out of latency
    // samples. Include handshake and control packets from this connection.
    let (out, packets) = relay(
        &runtime,
        0,
        "/health?i=[1-1000]",
        &[
            "--write-out",
            " %{http_version} %{response_code} %{num_connects}\n",
        ],
    );
    let mut lines = out.lines();
    assert_eq!(lines.next(), Some("ok 3 200 1"));
    assert_eq!(lines.filter(|line| *line == "ok 3 200 0").count(), 999);
    println!("datagrams,H3,1000,{packets}");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

// One client and one origin per run. Hold datagrams for half the selected
// added RTT in each direction. Bound the queue and fail on packet loss here.
fn relay(runtime: &Runtime, rtt: u64, path: &str, options: &[&str]) -> (String, usize) {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket2::SockRef::from(&socket)
        .set_recv_buffer_size(4 * 1024 * 1024)
        .unwrap();
    let dest = format!(
        "localhost:{}:{}",
        runtime.address.port(),
        socket.local_addr().unwrap()
    );
    let mut args = vec![
        "--fail",
        "--connect-to",
        &dest,
        "--write-out",
        "%{http_version} %{response_code} %{time_total}",
        "--max-time",
        "9",
    ];
    args.extend_from_slice(options);
    let mut curl = http3_client(runtime, path, &args);
    let mut queue = VecDeque::<(Instant, Vec<u8>, SocketAddr)>::new();
    let mut client = None;
    let mut buf = [0; 65536];
    let mut packets = 0;
    let deadline = Instant::now() + WAIT;
    let delay = Duration::from_millis(rtt / 2);
    loop {
        let now = Instant::now();
        assert!(now < deadline, "{}", curl.logs());
        while queue.front().is_some_and(|(at, _, _)| *at <= now) {
            let (_, bytes, to) = queue.pop_front().unwrap();
            socket.send_to(&bytes, to).unwrap();
        }
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                let to = if from == runtime.address {
                    packets += 1;
                    client.unwrap()
                } else {
                    assert_eq!(*client.get_or_insert(from), from);
                    runtime.address
                };
                assert!(queue.len() < 8192);
                queue.push_back((now + delay, buf[..n].to_vec(), to));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if let Some(status) = curl.child.try_wait().unwrap() {
                    assert!(status.success(), "{}", curl.logs());
                    break;
                }
                thread::sleep(Duration::from_micros(100));
            }
            Err(e) => panic!("{e}"),
        }
    }
    (curl.stdout(), packets)
}

fn transfer(runtime: &Runtime, rtt: u64, upload: bool) {
    let (out, packets) = if upload {
        relay(
            runtime,
            rtt,
            "/upload",
            &["-H", "Expect:", "--upload-file", "public/file.bin"],
        )
    } else {
        relay(runtime, rtt, "/file.bin", &["--output", "received.bin"])
    };
    let prefix = if upload { "ok3 200 " } else { "3 200 " };
    let seconds: f64 = out.strip_prefix(prefix).expect(&out).parse().unwrap();
    let direction = if upload { "upload" } else { "download" };
    println!("transfer,{direction},{rtt},{seconds:.6},{packets}");
}

#[test]
#[ignore = "release measurement with HTTP/3 curl and a loopback delay queue"]
fn http3_window_transfer() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = server(&format!(
        "\n[[modules.http.routes]]\npath='/file.bin'\nstatic_root='public'\n[[modules.http.routes]]\npath='/upload'\nmethod='PUT'\nproxy_pass='{}'\n",
        origin.local_addr().unwrap()
    ));
    let file: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    fs::write(runtime.directory.0.join("public/file.bin"), &file).unwrap();
    for rtt in [10, 50, 100] {
        transfer(&runtime, rtt, false);
        let dest = runtime.directory.0.join("received.bin");
        assert!(fs::read(&dest).unwrap() == file);
        fs::remove_file(dest).unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                let mut peer = accept_origin(&origin);
                peer.set_read_timeout(Some(WAIT)).unwrap();
                let mut reader = BufReader::new(&peer);
                let head = read_head(&mut reader).to_ascii_lowercase();
                assert!(head.contains(&format!("content-length: {}\r\n", file.len())));
                let mut body = vec![0; file.len()];
                reader.read_exact(&mut body).unwrap();
                assert!(body == file);
                peer.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                )
                .unwrap();
            });
            transfer(&runtime, rtt, true);
        });
    }
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}
