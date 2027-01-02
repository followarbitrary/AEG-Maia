//! Versioned, length-bounded disk records. Hash the lookup ID together with
//! the data, so even an intact record under the wrong name cannot hit.

use super::{Header, Id, Record};
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, forbidden_response_header, is_token, valid_h2_h3_field,
};
use ring::digest::{Context, Digest, SHA256};
use std::time::{Duration, UNIX_EPOCH};

const MAGIC: &[u8; 8] = b"MAIACAC1";
const PREFIX: usize = MAGIC.len() + 4 * 8 + 2;
pub(super) const DIGEST: usize = 32;
pub(super) const OVERHEAD: usize = PREFIX + MAX_RESPONSE_HEADER_BYTES + DIGEST;

pub(in crate::cache) fn checksum(id: Id, metadata: &[u8], body: &[u8]) -> Digest {
    let mut hash = Context::new(&SHA256);
    hash.update(&id);
    hash.update(metadata);
    hash.update(body);
    hash.finish()
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (bytes, tail) = input.split_at_checked(n)?;
    *input = tail;
    Some(bytes)
}

fn size(input: &mut &[u8]) -> Option<usize> {
    Some(u16::from_le_bytes(take(input, 2)?.try_into().ok()?) as usize)
}

fn text(input: &mut &[u8]) -> Option<String> {
    let len = size(input)?;
    Some(std::str::from_utf8(take(input, len)?).ok()?.into())
}

fn valid(header: &Header) -> bool {
    is_token(&header.name)
        && !forbidden_response_header(&header.name)
        && !header.name.eq_ignore_ascii_case("age")
        && !header.name.eq_ignore_ascii_case("x-request-id")
        && valid_h2_h3_field(&header.name, &header.value)
}

impl Record {
    pub(super) fn live(&self) -> bool {
        !self.lifetime.is_zero()
            && self.retention >= self.lifetime
            && self.stored.elapsed().is_ok_and(|age| age < self.retention)
    }

    pub(in crate::cache) fn metadata(&self) -> Option<Vec<u8>> {
        if !self.live() || self.headers.len() > MAX_HEADERS {
            return None;
        }
        let mut data = MAGIC.to_vec();
        for time in [
            self.stored.duration_since(UNIX_EPOCH).ok()?,
            self.age,
            self.lifetime,
            self.retention,
        ] {
            data.extend_from_slice(&u64::try_from(time.as_nanos()).ok()?.to_le_bytes());
        }
        data.extend_from_slice(&(self.headers.len() as u16).to_le_bytes());
        for header in &self.headers {
            if !valid(header) {
                return None;
            }
            for field in [&header.name, &header.value] {
                if data.len() + 2 + field.len() > PREFIX + MAX_RESPONSE_HEADER_BYTES {
                    return None;
                }
                data.extend_from_slice(&(field.len() as u16).to_le_bytes());
                data.extend_from_slice(field.as_bytes());
            }
        }
        Some(data)
    }

    pub(in crate::cache) fn decode(id: Id, bytes: &[u8], max_body: usize) -> Option<Self> {
        let (mut data, digest) = bytes.split_at_checked(bytes.len().checked_sub(DIGEST)?)?;
        if checksum(id, data, &[]).as_ref() != digest || take(&mut data, MAGIC.len())? != MAGIC {
            return None;
        }
        let mut duration = || {
            Some(Duration::from_nanos(u64::from_le_bytes(
                take(&mut data, 8)?.try_into().ok()?,
            )))
        };
        let stored = UNIX_EPOCH.checked_add(duration()?)?;
        let age = duration()?;
        let lifetime = duration()?;
        let retention = duration()?;
        let count = size(&mut data)?;
        if count > MAX_HEADERS {
            return None;
        }
        let mut headers = Vec::with_capacity(count);
        let initial = data.len();
        for _ in 0..count {
            let header = Header {
                name: text(&mut data)?,
                value: text(&mut data)?,
            };
            if initial - data.len() > MAX_RESPONSE_HEADER_BYTES || !valid(&header) {
                return None;
            }
            headers.push(header);
        }
        if data.len() > max_body {
            return None;
        }
        let record = Self {
            headers,
            body: data.into(),
            stored,
            age,
            lifetime,
            retention,
        };
        record.live().then_some(record)
    }
}
