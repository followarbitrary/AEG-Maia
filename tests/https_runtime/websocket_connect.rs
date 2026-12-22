//! HTTP/3 Extended CONNECT interoperability with an independent QUIC client.
use super::*;

#[test]
#[ignore = "build tests/common/websocket_connect.go with tools/http-load, or set WS_CONNECT_BIN"]
fn http3_echo_and_verified_wss_proxy_share_the_connection_with_normal_requests() {
    let helper = std::env::var_os("WS_CONNECT_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("target/ws-run/ws-connect"));
    assert!(
        helper.is_absolute() && helper.is_file(),
        "missing WebSocket client at {}",
        helper.display()
    );

    // A separate verified HTTP/1.1 origin receives the proxy's Upgrade.
    let mut origin = Runtime::start();
    let origin_config = configuration(&origin.directory.0, origin.address, "origin")
        + "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\n";
    origin.reload(&origin_config);
    origin.wait_log("|master: active generation=2|");
    origin.wait_log("master: reaped generation=1 ");

    let directory = TempDirectory::new();
    certificates(&directory.0);
    let reservation = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let base = configuration(&directory.0, address, "ok")
        .replace("version = \"v1\"", "version = \"v3\"")
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000");
    let config = websocket::configure(base)
        + &format!(
            "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\n\
         proxy_pass = 'wss://{}'\nproxy_tls = {{ server_name = 'localhost', ca_file = {} }}\n",
            origin.address,
            quoted_path(&origin.directory.0.join("cert.pem"))
        );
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
    let mut client = ManagedChild::spawn(
        &runtime.directory.0,
        "ws-connect",
        helper,
        &[&address.to_string()],
    );
    assert!(client.wait().success(), "{}", client.logs());
    for path in ["/ws", "/proxy"] {
        runtime.wait_log(&format!(
            "|uri={path}|status=200|TLS|sni=localhost|alpn=h3|"
        ));
    }
    origin.wait_log("|uri=/proxy|status=101|TLS|sni=localhost|alpn=http/1.1|");
    for server in [&mut runtime, &mut origin] {
        server.master.signal(libc::SIGQUIT);
        assert!(server.master.wait().success());
    }
}
