//! Receive-only 0-RTT protection. The peer's Finished still gates all
//! application callbacks, including stream creation and cancellation.
use super::packet::{self, Header};
use rustls::quic::DirectionalKeys;
use rustls::server::StoresServerSessions;
use std::sync::Arc;
use std::time::Instant;

// Bound both retained plaintext and the work of releasing it in one turn.
// A packet beyond this limit stays unacknowledged for 1-RTT retransmission.
const MAX_PENDING: usize = 64;

pub(super) struct Early {
    keys: DirectionalKeys,
    failures: u64,
    pending: Vec<Box<[u8]>>,
    bytes: usize,
    pub(super) expires: Option<Instant>,
    pub(super) first_one_rtt: u64,
}

impl Early {
    pub(super) fn new(keys: DirectionalKeys) -> Box<Self> {
        Box::new(Self {
            keys,
            failures: 0,
            pending: Vec::new(),
            bytes: 0,
            expires: None,
            first_one_rtt: u64::MAX,
        })
    }

    pub(super) fn open<'a>(
        &mut self,
        header: &Header<'_>,
        protected: &'a mut [u8],
        expected: u64,
        now: Instant,
    ) -> Result<Option<(u64, &'a [u8])>, u64> {
        if self.pending.len() == MAX_PENDING
            || self.expires.is_some_and(|at| now >= at)
            || self.failures >= self.keys.packet.integrity_limit()
        {
            return Ok(None);
        }
        let Some((pn, payload)) =
            packet::open_checked_in_place(header, protected, &self.keys, expected)?
        else {
            self.failures += 1;
            return Ok(None);
        };
        Ok((pn < self.first_one_rtt).then_some((pn, payload)))
    }

    pub(super) fn push(&mut self, payload: &[u8]) {
        self.pending.push(payload.into());
        self.bytes += payload.len();
    }

    pub(super) fn take(&mut self, expires: Instant) -> Vec<Box<[u8]>> {
        self.expires = Some(expires);
        self.bytes = 0;
        std::mem::take(&mut self.pending)
    }

    pub(super) fn buffered(&self) -> usize {
        self.bytes + self.pending.capacity() * size_of::<Box<[u8]>>()
    }
}

// A worker can share its TLS configuration across listeners with different
// initial stream windows. Bind tickets to the variable receive limits, so
// incompatible 0-RTT attempts fall back to a full handshake (RFC 9000 §7.4.1).
// The other limits are constant, and each generation has its own cache.
#[derive(Debug)]
struct ScopedSessions {
    sessions: Arc<dyn StoresServerSessions>,
    bidi_streams: usize,
    bidi_window: u64,
}

impl ScopedSessions {
    fn key(&self, id: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(size_of::<usize>() + 8 + id.len());
        key.extend(self.bidi_streams.to_be_bytes());
        key.extend(self.bidi_window.to_be_bytes());
        key.extend(id);
        key
    }
}

impl StoresServerSessions for ScopedSessions {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        self.sessions.put(self.key(&key), value)
    }
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.sessions.get(&self.key(key))
    }
    fn take(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.sessions.take(&self.key(key))
    }
    fn can_cache(&self) -> bool {
        self.sessions.can_cache()
    }
}

pub(super) fn scoped_tls(
    tls: &Arc<rustls::ServerConfig>,
    bidi_streams: usize,
    bidi_window: u64,
) -> Arc<rustls::ServerConfig> {
    if tls.max_early_data_size != u32::MAX {
        return tls.clone();
    }
    let mut config = (**tls).clone();
    config.session_storage = Arc::new(ScopedSessions {
        sessions: config.session_storage,
        bidi_streams,
        bidi_window,
    });
    Arc::new(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::quic::{flows, handshake::tests::configs};

    #[test]
    fn tickets_are_single_use_and_bound_to_the_receive_limits() {
        let (mut tls, _) = configs(b"h3");
        Arc::get_mut(&mut tls).unwrap().max_early_data_size = u32::MAX;
        let original = scoped_tls(&tls, 128, flows::WINDOW);
        assert!(original.session_storage.put(vec![3], vec![5]));
        for other in [
            scoped_tls(&tls, 127, flows::WINDOW),
            scoped_tls(&tls, 128, flows::SHARED_WINDOW),
        ] {
            assert_eq!(other.session_storage.take(&[3]), None);
        }
        let same = scoped_tls(&tls, 128, flows::WINDOW);
        assert_eq!(same.session_storage.take(&[3]), Some(vec![5]));
        assert_eq!(original.session_storage.take(&[3]), None);
    }
}
