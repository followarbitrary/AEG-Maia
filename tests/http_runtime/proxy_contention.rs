//! Exercise shared admission while many small proxy requests repeatedly park and resume.
use super::*;

#[test]
#[ignore = "multi-worker loopback stress; run with a release server on Linux"]
fn keep_alive_survives_concurrent_proxy_exchanges() {
    concurrent_exchanges(false);
}

#[test]
#[ignore = "multi-worker loopback stress; run with a release server on Linux"]
fn keep_alive_survives_mixed_proxy_protocol_versions() {
    concurrent_exchanges(true);
}

fn concurrent_exchanges(proxy_protocol: bool) {
    let configure = |text: String| {
        let text = if proxy_protocol {
            proxy_protocol::enabled(&text)
        } else {
            text
        };
        text.replace(
            "access_log = true",
            "access_log = false\nproxy_pool_max_idle = 256",
        )
        .replace(
            "max_connections = 128",
            "max_connections = 256\nmax_connections_per_ip = 256",
        ) + "\n[[modules.http.routes]]\npath = '/bench'\n"
    };
    let mut origin = Runtime::start_configured("origin", "root", &["*"], |text| {
        configure(text) + "body = 'ok'\n"
    });
    let mut proxy = Runtime::start_configured("proxy-contention", "root", &["*"], |text| {
        let mut config = configure(text.replace("workers = 1", "workers = 4"))
            + &format!("proxy_pass = '{}'\n", origin.address);
        if proxy_protocol {
            config.push_str("send_proxy_protocol = 'auto'\n");
        }
        config
    });

    // One in-flight request per socket. Never redial or retry after a missing response.
    let address = proxy.address;
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let mut clients: Vec<_> =
                    (0..16).map(|_| Client::connect(address).unwrap()).collect();
                if proxy_protocol {
                    // The same advertised endpoints must not collapse the 128
                    // downstreams into one upstream pool partition.
                    let versions = [proxy_protocol::V1, proxy_protocol::V2];
                    for (client, prefix) in clients.iter_mut().zip(versions.into_iter().cycle()) {
                        client.0.get_mut().write_all(prefix).unwrap();
                    }
                }
                const ROUNDS: usize = 1024;
                for round in 1..=ROUNDS {
                    let last = round == ROUNDS;
                    for client in &mut clients {
                        client.send(if last {
                            "GET /bench HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                        } else {
                            "GET /bench HTTP/1.1\r\nHost: localhost\r\n\r\n"
                        });
                    }
                    for client in &mut clients {
                        let response = client.response(false);
                        assert_eq!(response.status, 200, "round {round}: {response:?}");
                        assert_eq!(response.body, b"ok", "round {round}");
                        if last {
                            client.assert_closed();
                        }
                    }
                }
            });
        }
    });
    proxy.stop();
    origin.stop();
}
