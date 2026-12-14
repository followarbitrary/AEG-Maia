use super::*;
use rustls::client::{ClientSessionStore, Tls12ClientSessionValue, Tls13ClientSessionValue};
use rustls::pki_types::ServerName;
use std::sync::Mutex;

/// Deliberately malicious cache: ignores hostname isolation and offers a ticket
/// obtained for one SNI to a different SNI. Only used to test server rejection.
#[derive(Debug, Default)]
struct CrossSniTickets {
    tickets: Mutex<Vec<Tls13ClientSessionValue>>,
    offered: AtomicUsize,
}

impl ClientSessionStore for CrossSniTickets {
    fn set_kx_hint(&self, _: ServerName<'static>, _: rustls::NamedGroup) {}
    fn kx_hint(&self, _: &ServerName<'_>) -> Option<rustls::NamedGroup> {
        None
    }
    fn set_tls12_session(&self, _: ServerName<'static>, _: Tls12ClientSessionValue) {}
    fn tls12_session(&self, _: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        None
    }
    fn remove_tls12_session(&self, _: &ServerName<'static>) {}
    fn insert_tls13_ticket(&self, _: ServerName<'static>, value: Tls13ClientSessionValue) {
        self.tickets.lock().unwrap().push(value);
    }
    fn take_tls13_ticket(&self, _: &ServerName<'static>) -> Option<Tls13ClientSessionValue> {
        let value = self.tickets.lock().unwrap().pop();
        if value.is_some() {
            self.offered.fetch_add(1, Ordering::Relaxed);
        }
        value
    }
}

#[test]
fn server_refuses_ticket_replayed_under_another_sni() {
    let mut default = Fixture::new();
    let other = Fixture::new();
    default.tls.server_names = vec!["default.example".into()];
    default.tls.sni = vec![entry(&other, &["other.example"])];
    let server = default.tls.load().unwrap();
    let tickets = Arc::new(CrossSniTickets::default());
    let mut client = (*client_config(&[&default, &other], true)).clone();
    client.resumption = rustls::client::Resumption::store(tickets.clone());
    let client = Arc::new(client);
    let (_, first) = handshake(server.clone(), client.clone(), "default.example").unwrap();
    assert_eq!(first.handshake_kind(), Some(rustls::HandshakeKind::Full));
    assert_eq!(tickets.offered.load(Ordering::Relaxed), 0);
    assert!(!tickets.tickets.lock().unwrap().is_empty());
    let (peer, replayed) = handshake(server, client, "other.example").unwrap();
    assert_eq!(tickets.offered.load(Ordering::Relaxed), 1);
    assert_eq!(replayed.handshake_kind(), Some(rustls::HandshakeKind::Full));
    assert_certificate(&peer, &other);
}
