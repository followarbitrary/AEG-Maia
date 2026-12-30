//! A FastCGI responder on the other end of a real worker connection.
use super::*;
use std::os::unix::net::UnixListener;

fn record(input: &mut impl Read, kind: u8) -> Vec<u8> {
    let mut header = [0; 8];
    input.read_exact(&mut header).unwrap();
    assert_eq!(header[..4], [1, kind, 0, 1]);
    let len = u16::from_be_bytes([header[4], header[5]]) as usize;
    let mut data = vec![0; len + header[6] as usize];
    input.read_exact(&mut data).unwrap();
    data.truncate(len);
    data
}

fn stream(input: &mut impl Read, kind: u8) -> Vec<u8> {
    let mut data = Vec::new();
    loop {
        let chunk = record(input, kind);
        if chunk.is_empty() {
            return data;
        }
        data.extend(chunk);
    }
}

fn length(bytes: &mut &[u8]) -> usize {
    if bytes[0] < 128 {
        let (first, rest) = bytes.split_first().unwrap();
        *bytes = rest;
        *first as usize
    } else {
        let mut n = [0; 4];
        bytes.read_exact(&mut n).unwrap();
        (u32::from_be_bytes(n) & 0x7fff_ffff) as usize
    }
}

fn request(input: &mut impl Read, body: &[u8]) -> BTreeMap<String, String> {
    assert_eq!(record(input, 1), [0, 1, 0, 0, 0, 0, 0, 0]); // Responder, no keepalive.
    let params = stream(input, 4);
    let mut bytes = params.as_slice();
    let mut fields = BTreeMap::new();
    while !bytes.is_empty() {
        let name = length(&mut bytes);
        let value = length(&mut bytes);
        let (key, rest) = bytes.split_at(name);
        let (val, rest) = rest.split_at(value);
        let key = std::str::from_utf8(key).unwrap().to_owned();
        let val = std::str::from_utf8(val).unwrap().to_owned();
        assert!(fields.insert(key, val).is_none());
        bytes = rest;
    }
    assert_eq!(stream(input, 5), body);
    fields
}

fn send(output: &mut impl Write, kind: u8, data: &[u8]) {
    let [hi, lo] = u16::try_from(data.len()).unwrap().to_be_bytes();
    let mut bytes = vec![1, kind, 0, 1, hi, lo, 1, 0];
    bytes.extend(data);
    bytes.push(0); // padding
    output.write_all(&bytes).unwrap();
}

#[test]
fn http2_unix_post_measures_data_and_streams_a_split_cgi_response() {
    let directory = TempDirectory::new("fpm");
    let socket = directory.0.join("php.sock");
    let origin = UnixListener::bind(&socket).unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_in(directory, "", &["edge.test"], |text| {
        http2_config(text)
            + &format!(
                "\n[[modules.http.routes]]\npath = '/app'\nmethod = 'POST'\nfastcgi_pass = 'unix:{}'\nfastcgi_script = '/srv/index.php'\n",
                socket.display()
            )
    });
    let mut client = runtime.connect_h2();
    client.request(1, "POST", "edge.test", "/app?x=a%2Fb");
    client.frame(0, 0, 1, b"a\0");
    client.frame(0, 1, 1, b"\xffb");
    let mut peer = poll("FastCGI connection", || match origin.accept() {
        Ok((stream, _)) => Some(stream),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
        Err(e) => panic!("accept: {e}"),
    });
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let params = request(&mut peer, b"a\0\xffb");
    assert_eq!(params["REQUEST_METHOD"], "POST");
    assert_eq!(params["REQUEST_URI"], "/app?x=a%2Fb");
    assert_eq!(params["QUERY_STRING"], "x=a%2Fb");
    assert_eq!(params["SCRIPT_FILENAME"], "/srv/index.php");
    assert_eq!(params["HTTP_HOST"], "edge.test");
    assert_eq!(params["CONTENT_LENGTH"], "4");

    send(&mut peer, 6, b"Status: 201 Created\r\nContent-");
    send(&mut peer, 7, b"diagnostic");
    client.request(3, "GET", "edge.test", "/health");
    assert_eq!(client.body(3), b"ok\n");
    send(&mut peer, 6, b"Type: application/octet-stream\r\n\r\n\0");
    assert!(!client.expect_frame(1, 4, 1).is_empty());
    assert_eq!(client.expect_frame(0, 0, 1), b"\0");
    send(&mut peer, 6, b"\xff");
    send(&mut peer, 3, &[0; 8]); // PHP-FPM can omit an empty STDOUT.
    assert_eq!(client.read_body(1, true), b"\xff");
    runtime.wait_log("|method=POST|status=201|");
    drop(client);
    runtime.stop();
}

#[test]
fn tcp_forwards_headers_and_rejects_wrong_ids_stalls_and_missing_sockets() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let directory = TempDirectory::new("fcgi");
    let missing = directory.0.join("missing.sock");
    let mut runtime = Runtime::start_in(directory, "", &["edge.test"], |text| {
        text.replace("idle_timeout_ms = 15000", "proxy_response_timeout_ms = 500")
            + &format!(
                r#"
[[modules.http.routes]]
path = "/app"
fastcgi_pass = "{}"
fastcgi_script = "/srv/index.php"
[[modules.http.routes]]
path = "/missing"
fastcgi_pass = "unix:{}"
fastcgi_script = "/srv/index.php"
"#,
                origin.local_addr().unwrap(),
                missing.display()
            )
    });
    let value = "z".repeat(130);
    for status in [202, 502, 504] {
        let mut client = runtime.connect();
        client.send(&format!(
            "GET /app HTTP/1.1\r\nHost: edge.test\r\nX-Trace: {value}\r\nConnection: close\r\n\r\n"
        ));
        let mut peer = accept_upstream(&origin);
        assert_eq!(request(&mut peer.0, b"")["HTTP_X_TRACE"], value);
        match status {
            202 => {
                send(
                    peer.0.get_mut(),
                    6,
                    b"Status: 202 Accepted\r\nX-App: yes\r\nContent-Length: 2\r\n\r\nok",
                );
                send(peer.0.get_mut(), 6, b"");
                send(peer.0.get_mut(), 3, &[0; 8]);
            }
            502 => peer
                .0
                .get_mut()
                .write_all(&[1, 6, 0, 2, 0, 0, 0, 0])
                .unwrap(),
            _ => send(peer.0.get_mut(), 6, b"Status: 200"),
        }
        let reply = client.response(false);
        assert_eq!(reply.status, status);
        if status == 202 {
            assert_eq!(reply.body, b"ok");
            assert_eq!(reply.header("x-app"), "yes");
            assert!(!reply.headers.contains_key("status"));
        }
        peer.assert_closed();
    }
    let missing = runtime.exchange("GET /missing HTTP/1.1\r\nHost: edge.test\r\n\r\n", false);
    assert_eq!(missing.status, 502);
    runtime.stop();
}

#[test]
fn early_response_keeps_stdin_open_until_the_final_client_bytes() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("fcgi-duplex", "", &["edge.test"], |text| {
        format!(
            "{text}\n[[modules.http.routes]]\npath='/app'\nmethod='POST'\nfastcgi_pass='{}'\n\
             response_set_headers = {{ X-Route = 'app' }}\nresponse_remove_headers = ['X-Powered-By']\n",
            origin.local_addr().unwrap()
        )
    });
    for status in [200, 422] {
        split_upload(&runtime, &origin, status);
    }
    runtime.stop();
}

fn split_upload(runtime: &Runtime, origin: &TcpListener, status: u16) {
    let mut client = runtime.connect();
    client.send("POST /app HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 6\r\n\r\none");
    let mut peer = accept_upstream(origin);
    record(&mut peer.0, 1);
    stream(&mut peer.0, 4);
    assert_eq!(record(&mut peer.0, 5), b"one");
    let head =
        format!("Status: {status}\r\nContent-Type: text/plain\r\nX-Powered-By: backend\r\n\r\nack");
    send(peer.0.get_mut(), 6, head.as_bytes());
    let response = client.response(true);
    assert_eq!(response.status, status);
    assert_eq!(response.header("x-route"), "app");
    assert!(!response.headers.contains_key("x-powered-by"));
    let mut body = Vec::new();
    while body.len() < 3 {
        assert_ne!(client.read_chunk(&mut body, 3), 0);
    }
    assert_eq!(body, b"ack");
    client.send("two");
    peer.0
        .get_mut()
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(stream(&mut peer.0, 5), b"two");
    send(peer.0.get_mut(), 6, b"done");
    send(peer.0.get_mut(), 3, &[0; 8]);
    body.clear();
    while body.len() < 4 {
        assert_ne!(client.read_chunk(&mut body, 4), 0);
    }
    assert_eq!(body, b"done");
    assert_eq!(client.read_chunk(&mut body, 4), 0);
}

#[test]
fn filtered_cache_directives_still_prevent_fastcgi_cache_fills() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("fcgi-cache", "", &["edge.test"], |text| {
        format!(
            "{text}\n[[modules.http.routes]]\npath='/app'\nfastcgi_pass='{}'\ncache={{ttl_secs=60}}\n",
            origin.local_addr().unwrap()
        )
    });
    let get = "GET /app HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n";
    for (fields, body) in [
        (
            "Connection: Cache-Control\r\nCache-Control: no-store",
            "private",
        ),
        ("Proxy-Connection: Set-Cookie\r\nSet-Cookie: session=1", ""),
        ("Connection: close", "public"),
    ] {
        let mut client = runtime.connect();
        client.send(get);
        let mut peer = accept_upstream(&origin);
        request(&mut peer.0, b"");
        let reply = format!("{fields}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        send(peer.0.get_mut(), 6, reply.as_bytes());
        send(peer.0.get_mut(), 3, &[0; 8]);
        let reply = client.response(false);
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, body.as_bytes());
        for name in ["age", "cache-control", "set-cookie"] {
            assert!(!reply.headers.contains_key(name));
        }
    }
    let hit = runtime.exchange(get, false);
    assert!(hit.headers.contains_key("age"));
    assert_eq!(hit.body, b"public");
    runtime.stop();
}
