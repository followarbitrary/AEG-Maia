use super::*;

fn write_api_health(directory: &Path, body: &str) {
    fs::write(
        directory.join("sites/health.toml"),
        format!("[[routes]]\npath = '/health'\nbody = {body:?}\n"),
    )
    .unwrap();
}

pub(super) fn mixed_config(directory: &Path, address: SocketAddr) -> String {
    let cert = rcgen::generate_simple_self_signed(vec!["api.test".into()]).unwrap();
    fs::write(directory.join("api.pem"), cert.cert.pem()).unwrap();
    fs::write(directory.join("api-key.pem"), cert.key_pair.serialize_pem()).unwrap();
    fs::create_dir(directory.join("sites")).unwrap();
    fs::write(
        directory.join("sites/api.toml"),
        r#"server_names = ["api.test"]
include = "health.toml"
[tls]
certificate = "api.pem"
private_key = "api-key.pem"
"#,
    )
    .unwrap();
    write_api_health(directory, "api");
    configuration(directory, address, "main")
        .replace("version = \"v1\"", "versions = ['v1', 'v2', 'v3']")
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        .replace(
            "[[modules.http.routes]]",
            "[[modules.http.sites]]\ninclude = 'sites/api.toml'\n\
             [[modules.http.sites]]\nserver_names = ['localhost']\n[[modules.http.sites.routes]]",
        )
}

pub(super) fn check_http2(runtime: &mut Runtime, expected: &str) {
    // Trust only the second site's certificate and put HTTP/1 first in the offer.
    let mut tls = tls_client_for(runtime, "api.test", "api.pem", &[b"http/1.1", b"h2"]);
    let mut h2 = h2_client::H2Client::new(&mut tls, true);
    h2.request(1, "GET", "api.test", "/health");
    assert_eq!(h2.body(1), expected.as_bytes());
    h2.request(3, "GET", "localhost", "/health");
    assert!(h2.body(3).is_empty());
    runtime.wait_log("|status=421|TLS|sni=api.test|alpn=h2|");
    h2.request(5, "GET", "api.test", "/health");
    assert_eq!(h2.body(5), expected.as_bytes());
    assert_eq!(tls.conn.alpn_protocol(), Some(b"h2".as_slice()));
}

#[test]
fn mixed_tls_negotiates_alpn_and_reloads_an_independent_site() {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (tcp, udp) = reserve_tcp_udp();
    let address = tcp.local_addr().unwrap();
    fs::write(
        directory.0.join("https.toml"),
        // A one-event poll batch must still deliver both ALPN outcomes and
        // continue driving the mixed listener across a site-only reload.
        mixed_config(&directory.0, address)
            .replace("[process]", "[process]\nnetwork_event_batch = 1"),
    )
    .unwrap();
    drop((tcp, udp));
    let mut runtime = Runtime::launch(directory, address, &[]);
    runtime.health("main");
    check_http2(&mut runtime, "api");

    // HTTP/1 must choose the site before inviting a client to send a body.
    // Keep the body unsent so a late rejection cannot pass this check.
    {
        let mut tls = tls_client_for(&runtime, "api.test", "api.pem", &[b"http/1.1"]);
        tls.write_all(
            b"POST /health HTTP/1.1\r\nHost: localhost\r\nContent-Length: 12\r\nExpect: 100-continue\r\n\r\n",
        )
        .unwrap();
        tls.flush().unwrap();
        let head = read_head(&mut BufReader::new(tls));
        assert!(head.starts_with("HTTP/1.1 421 "), "{head}");
        runtime.wait_log("|status=421|TLS|sni=api.test|alpn=http/1.1|");
    }

    // No ALPN offer must still serve HTTP/1 on a mixed TLS listener.
    let mut tls = tls_client_with_alpn(&runtime, &[]);
    tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    tls.flush().unwrap();
    let mut response = String::new();
    tls.read_to_string(&mut response).unwrap();
    assert_eq!(tls.conn.alpn_protocol(), None);
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    assert!(response.ends_with("\r\n\r\nmain"), "{response}");

    // Only the nested route file changes. A broken replacement must leave
    // the last successfully loaded route active.
    write_api_health(&runtime.directory.0, "updated");
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");
    runtime.health("main");
    check_http2(&mut runtime, "updated");
    write_api_health(&runtime.directory.0, "conditional");
    runtime.master.signal(libc::SIGUSR1);
    runtime.wait_log("|master: active generation=3|");
    runtime.wait_log("master: reaped generation=2 ");
    runtime.health("main");
    check_http2(&mut runtime, "conditional");
    fs::write(runtime.directory.0.join("sites/health.toml"), "routes = [").unwrap();
    runtime.master.signal(libc::SIGHUP);
    let events = runtime.wait_log("master: reload rejected:");
    assert!(events.contains("health.toml"), "{events}");
    check_http2(&mut runtime, "conditional");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}
