//! A single issuer appends immutable proof records to a shared atomic zone.
//! Independent validation agents can read the same token simultaneously.
use aeg_maia::memory::{Region, SharedMemory};
use ring::digest::{Context, SHA256};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::SeqCst},
};

const REGION: &str = "acme::http_01";
// Header (order serial and 8-bit count), deadline, generation, then a 32-byte lookup
// digest and 43-byte public thumbprint rounded up to whole atomic words.
const HEADER: usize = 24;
const RECORD: usize = 80;
const COUNT: u64 = 0xff;
pub(crate) const BYTES: usize = HEADER + crate::config::MAX_DOMAINS * RECORD;

fn fingerprint(host: &str, token: &str) -> [u8; 32] {
    let mut digest = Context::new(&SHA256);
    digest.update(host.to_ascii_lowercase().as_bytes());
    digest.update(&[0]);
    digest.update(token.as_bytes());
    digest.finish().as_ref().try_into().unwrap()
}

fn word(region: &Region, offset: usize) -> &AtomicU64 {
    region
        .atomic(0, offset)
        .expect("validated ACME atomic layout")
}

/// Match the effective DNS host and original, unescaped token for HTTP-01.
pub fn resolve(
    shared: &Arc<SharedMemory>,
    host: &str,
    token: &str,
) -> Result<Option<String>, String> {
    if !(22..=256).contains(&token.len())
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Ok(None);
    }
    let region = shared.region(REGION).map_err(|e| e.to_string())?;
    let header = word(&region, 0);
    let snapshot = header.load(SeqCst);
    let count = (snapshot & COUNT) as usize;
    if count == 0
        || count > crate::config::MAX_DOMAINS
        || crate::now() >= word(&region, 8).load(SeqCst) as i64
    {
        return Ok(None);
    }
    let key = fingerprint(host, token);
    for index in 0..count {
        let base = HEADER + RECORD * index;
        if key
            .as_chunks::<8>()
            .0
            .iter()
            .enumerate()
            .any(|(i, &part)| word(&region, base + i * 8).load(SeqCst).to_le_bytes() != part)
        {
            continue;
        }
        let mut thumb = [0u8; 48];
        for (i, chunk) in thumb.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            *chunk = word(&region, base + 32 + i * 8).load(SeqCst).to_le_bytes();
        }
        // Concurrent appends keep existing records valid. A different order
        // may have recycled these slots, in which case discard the snapshot.
        let control = shared.region("acme::control").map_err(|e| e.to_string())?;
        if word(&control, 0).load(SeqCst) != word(&region, 16).load(SeqCst) {
            return Ok(None);
        }
        let current = header.load(SeqCst);
        if current & !COUNT != snapshot & !COUNT || current & COUNT == 0 {
            return Ok(None);
        }
        let thumb = std::str::from_utf8(&thumb[..43]).map_err(|_| "invalid shared thumbprint")?;
        return Ok(Some(format!("{token}.{thumb}")));
    }
    Ok(None)
}

pub(crate) struct Proofs {
    region: Region,
    control: Region,
    generation: u64,
    snapshot: u64,
}

impl Proofs {
    pub fn clear_abandoned(shared: &Arc<SharedMemory>) -> Result<(), String> {
        let region = shared.region(REGION).map_err(|e| e.to_string())?;
        word(&region, 0).fetch_and(!COUNT, SeqCst);
        Ok(())
    }

    pub fn new(shared: &Arc<SharedMemory>, generation: u64) -> Result<Self, String> {
        let control = shared.region("acme::control").map_err(|e| e.to_string())?;
        if generation == 0 || word(&control, 0).load(SeqCst) != generation {
            return Err("generation retired".into());
        }
        let region = shared.region(REGION).map_err(|e| e.to_string())?;
        // The issuer guard serializes writers. Invalidate a crashed predecessor's
        // entries before reusing any word. Expiry also bounds orphan lifetime.
        let header = word(&region, 0);
        let snapshot = (header.load(SeqCst) & !COUNT).wrapping_add(COUNT + 1);
        header.store(snapshot, SeqCst);
        word(&region, 8).store((crate::now() + 300) as u64, SeqCst);
        word(&region, 16).store(generation, SeqCst);
        Ok(Self {
            region,
            snapshot,
            control,
            generation,
        })
    }

    pub fn publish(&mut self, host: &str, authorization: &str) -> Result<(), String> {
        if word(&self.control, 0).load(SeqCst) != self.generation
            || word(&self.region, 0).load(SeqCst) != self.snapshot
        {
            return Err("stale HTTP-01 publication".into());
        }
        let (token, thumbprint) = authorization
            .split_once('.')
            .ok_or("invalid HTTP-01 key authorization")?;
        if !(22..=256).contains(&token.len())
            || thumbprint.len() != 43
            || !token
                .bytes()
                .chain(thumbprint.bytes())
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err("invalid HTTP-01 token".into());
        }
        let index = (self.snapshot & COUNT) as usize;
        if index >= crate::config::MAX_DOMAINS {
            return Err("HTTP-01 proof set too large".into());
        }
        let mut record = [0u8; RECORD];
        record[..32].copy_from_slice(&fingerprint(host, token));
        record[32..75].copy_from_slice(thumbprint.as_bytes());
        let base = HEADER + RECORD * index;
        for (i, &part) in record.as_chunks::<8>().0.iter().enumerate() {
            word(&self.region, base + i * 8).store(u64::from_le_bytes(part), SeqCst);
        }
        self.snapshot += 1;
        word(&self.region, 0).store(self.snapshot, SeqCst);
        Ok(())
    }
}

impl Drop for Proofs {
    fn drop(&mut self) {
        // On completion, failure, cancellation or timeout, unpublish all
        // records with one atomic write before releasing the issuer lock.
        let _ = word(&self.region, 0).compare_exchange(
            self.snapshot,
            self.snapshot & !COUNT,
            SeqCst,
            SeqCst,
        );
    }
}
