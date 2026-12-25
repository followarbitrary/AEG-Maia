//! RFC 8441 over a prior-knowledge HTTP/2 connection.
use super::*;

#[test]
fn http2_echo_and_http1_proxy_share_the_connection_with_normal_requests() {
    let mut origin = Runtime::start_configured("ws-h2-origin", "root", &["*"], |text| {
        text + "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\n"
    });
    let mut runtime = Runtime::start_configured("ws-h2", "root", &["localhost"], |text| {
        websocket::configure(http2_config(text))
            + &format!(
                "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\nproxy_pass = 'ws://{}'\n",
                origin.address
            )
    });
    websocket::exercise_h2(runtime.connect().0.into_inner(), false);
    origin.wait_log("|method=GET|status=101|path=/proxy|");
    runtime.stop();
    origin.stop();
}

#[test]
fn rejected_connects_never_switch_or_share_challenges_and_release_proxy_capacity() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let mut runtime = Runtime::start_configured("ws-h2-refusal", "root", &["localhost"], |text| {
        http2_config(text)
            + &format!(
                "\n[[modules.http.routes]]\npath = '/ws'\nwebsocket = true\nproxy_pass = 'ws://{address}'\nproxy_max_in_flight = 1\n"
            )
    });
    let mut client = runtime.connect_h2();
    let mut keys = std::collections::BTreeSet::new();
    for (id, origin_reply, expected) in [
        (1, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", 502),
        (3, websocket::SWITCHING, 502), // accept for a different challenge
        (
            5,
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied",
            403,
        ),
    ] {
        websocket::send_connect(&mut client, id, "/ws", false);
        let mut peer = accept_upstream(&origin);
        let mut line = String::new();
        peer.0.read_line(&mut line).unwrap();
        assert_eq!(line, "GET /ws HTTP/1.1\r\n");
        let fields = peer.headers();
        assert_eq!(fields["host"], address.to_string());
        assert_eq!(fields["sec-websocket-version"], "13");
        assert_eq!(fields["sec-websocket-key"].len(), 24);
        assert!(keys.insert(fields["sec-websocket-key"].clone()));
        peer.send(origin_reply);
        let body = client.body(id);
        if expected == 403 {
            assert_eq!(body, b"denied");
        }
        runtime.wait_log(&format!("|method=CONNECT|status={expected}|path=/ws|"));
        peer.assert_closed();
    }
    client.request(7, "GET", "localhost", "/health");
    assert_eq!(client.body(7), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn prior_knowledge_upstream_accepts_both_upgrade_and_extended_connect() {
    let mut origin = Runtime::start_configured("ws-origin", "root", &["*"], |text| {
        websocket::configure(http2_config(text))
            + "\n[[modules.http.routes]]\npath='/proxy'\nwebsocket=true\n"
    });
    for h2 in [false, true] {
        let mut runtime = Runtime::start_configured("ws-proxy", "root", &["localhost"], |text| {
            let base = if h2 { http2_config(text) } else { text };
            let mut config = format!(
                "{base}\n[modules.http.upstreams.chat]\nbackends=[{{address='ws://{}'}}]\n",
                origin.address
            );
            for path in ["/ws", "/proxy"] {
                config += &format!(
                    "\n[[modules.http.routes]]\npath='{path}'\nwebsocket=true\nproxy_upstream='chat'\nwebsocket_upstream_version='v2'\n"
                );
            }
            config
        });
        if h2 {
            websocket::exercise_h2(runtime.connect().0.into_inner(), false);
        } else {
            websocket::exercise_echo(runtime.connect().0);
        }
        runtime.stop();
    }
    origin.wait_log("|method=CONNECT|status=200|path=/proxy|");
    origin.stop();
}

#[test]
fn upstream_without_extended_connect_is_not_downgraded() {
    let mut origin = Runtime::start_configured("ws-off", "root", &["*"], http2_config);
    let mut runtime = Runtime::start_configured("ws-proxy", "root", &["localhost"], |text| {
        format!(
            "{text}\n[[modules.http.routes]]\npath='/ws'\nwebsocket=true\nproxy_pass='ws://{}'\nwebsocket_upstream_version='v2'\nproxy_max_in_flight=1\n",
            origin.address
        )
    });
    for _ in 0..2 {
        let response = runtime.exchange(websocket::UPGRADE, false);
        assert_eq!(response.status, 502);
    }
    runtime.stop();
    origin.stop();
}

#[test]
fn failover_is_limited_to_before_the_first_connect_request_byte() {
    let mut ready = Runtime::start_configured("ws-available", "root", &["*"], |text| {
        websocket::configure(http2_config(text))
    });
    for advertised in [false, true] {
        let mut first = Runtime::start_configured("ws-first", "root", &["*"], |text| {
            let mut config = http2_config(text);
            if advertised {
                // The peer accepts extended CONNECT but has no /ws route.
                config += "\n[[modules.http.routes]]\npath='/other'\nwebsocket=true\n";
            }
            config
        });
        let mut proxy = Runtime::start_configured("ws-failover", "root", &["localhost"], |text| {
            format!(
                "{text}\n[[modules.http.routes]]\npath='/ws'\nwebsocket=true\n\
                websocket_upstream_version='v2'\nproxy_backends=[\
                {{address='ws://{}', weight=2}},{{address='ws://{}'}}]\n",
                first.address, ready.address
            )
        });
        if advertised {
            assert_eq!(proxy.exchange(websocket::UPGRADE, false).status, 404);
            first.wait_log("|method=CONNECT|status=404|path=/ws|");
        } else {
            websocket::exercise_echo(proxy.connect().0);
            ready.wait_log("|method=CONNECT|status=200|path=/ws|");
        }
        proxy.stop();
        first.stop();
    }
    ready.stop();
    assert_eq!(
        ready
            .logs()
            .matches("|method=CONNECT|status=200|path=/ws|")
            .count(),
        1
    );
}
