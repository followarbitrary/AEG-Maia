//! Fixed directory of nullable handles, separate chaining in a shard-local
//! slab. Each node stores next, key length, key and value. Equality compares
//! the entire key. A size-changing replacement allocates before unlinking.
use crate::memory::{Error, Handle, Region, Result, Slab, ZoneSpec};
use std::collections::BTreeSet;

const TAG: u64 = u64::from_le_bytes(*b"DICT0001");
const LINK: usize = 16;
const PREFIX: usize = LINK + 8;
type Link = Option<Handle>;

fn link(bytes: &[u8]) -> Result<Link> {
    let offset = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    let generation = u64::from_le_bytes(bytes[8..LINK].try_into().unwrap());
    match (offset, generation) {
        (0, 0) => Ok(None),
        (0, _) | (_, 0) => Err(Error::Corrupt),
        _ => Ok(Some(Handle { offset, generation })),
    }
}
fn write_link(bytes: &mut [u8], next: Link) {
    if let Some(h) = next {
        bytes[..8].copy_from_slice(&h.offset.to_le_bytes());
        bytes[8..LINK].copy_from_slice(&h.generation.to_le_bytes());
    } else {
        bytes[..LINK].fill(0);
    }
}

struct Entry<'a> {
    next: Link,
    key: &'a [u8],
    value: &'a [u8],
}
fn entry<'a>(s: &'a Slab<'_>, h: Handle) -> Result<Entry<'a>> {
    let bytes = s.get(h).map_err(|_| Error::Corrupt)?;
    if bytes.len() < PREFIX {
        return Err(Error::Corrupt);
    }
    let n = u64::from_le_bytes(bytes[LINK..PREFIX].try_into().unwrap());
    if n > (bytes.len() - PREFIX) as u64 {
        return Err(Error::Corrupt);
    }
    let (key, value) = bytes[PREFIX..].split_at(n as usize);
    Ok(Entry {
        next: link(bytes)?,
        key,
        value,
    })
}

#[derive(Clone, Debug)]
pub struct Dict(Region);
impl Dict {
    pub fn zone(name: &str, bytes: usize, shards: usize, buckets: usize) -> Result<ZoneSpec> {
        if shards == 0 || buckets == 0 {
            return Err(Error::Invalid);
        }
        let root = buckets.checked_mul(LINK).ok_or(Error::Invalid)?;
        crate::memory::slab::validate_size(bytes, root)?;
        Ok(ZoneSpec::slab(name, bytes, root)
            .sharded(shards)
            .schema(1, TAG)
            .parameter(buckets as u64))
    }
    pub fn attach(r: Region) -> Result<Self> {
        let spec = r.spec();
        if !spec.matches_layout(Self::zone(
            &spec.name,
            spec.bytes,
            spec.shards,
            spec.parameter as usize,
        )?) {
            return Err(Error::Invalid);
        }
        Ok(Self(r))
    }
    fn position(&self, key: &[u8]) -> (usize, usize) {
        let hash = self.0.hash(key);
        let n = self.0.spec().shards as u64;
        (
            (hash % n) as usize,
            ((hash / n) % self.0.spec().parameter) as usize * LINK,
        )
    }
    fn check(&self, s: &Slab<'_>, shard: usize) -> Result<()> {
        let mut keys = BTreeSet::new();
        for (i, bucket) in s.root().chunks_exact(LINK).enumerate() {
            let mut cursor = link(bucket)?;
            while let Some(h) = cursor {
                let node = entry(s, h)?;
                if self.position(node.key) != (shard, i * LINK) || !keys.insert(node.key) {
                    return Err(Error::Corrupt);
                }
                cursor = node.next;
            }
        }
        if keys.len() != s.live()? {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
    /// Checks each shard independently, without taking a cross-shard lock.
    pub fn validate(&self) -> Result<()> {
        for i in 0..self.0.spec().shards {
            self.0.read_slab(
                i,
                |s| self.check(s, i),
                |s| {
                    s.validate()?;
                    self.check(s, i)
                },
            )?;
        }
        Ok(())
    }
    fn lookup(s: &Slab<'_>, bucket: usize, key: &[u8]) -> Result<(Link, Link)> {
        let mut cursor = link(&s.root()[bucket..])?;
        let mut prev = None;
        let mut remaining = s.live()?;
        while let Some(h) = cursor {
            remaining = remaining.checked_sub(1).ok_or(Error::Corrupt)?;
            let node = entry(s, h)?;
            if node.key == key {
                break;
            }
            prev = Some(h);
            cursor = node.next;
        }
        Ok((prev, cursor))
    }
    fn access<T>(
        &self,
        key: &[u8],
        op: impl FnOnce(&mut Slab<'_>, usize, Link, Link) -> Result<T>,
    ) -> Result<T> {
        let (shard, bucket) = self.position(key);
        self.0.with_slab(
            shard,
            |s| self.check(s, shard),
            |s| {
                let (prev, cursor) = Self::lookup(s, bucket, key)?;
                op(s, bucket, prev, cursor)
            },
        )
    }
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (shard, bucket) = self.position(key);
        self.0.read_slab(
            shard,
            |s| self.check(s, shard),
            |s| {
                let (_, current) = Self::lookup(s, bucket, key)?;
                current.map(|h| Ok(entry(s, h)?.value.to_vec())).transpose()
            },
        )
    }
    fn publish(s: &mut Slab<'_>, bucket: usize, prev: Link, next: Link) -> Result<()> {
        let dest = if let Some(h) = prev {
            s.get_mut(h).map_err(|_| Error::Corrupt)?
        } else {
            &mut s.root_mut()[bucket..]
        };
        write_link(dest, next);
        Ok(())
    }
    pub fn remove(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.access(key, |s, bucket, prev, current| {
            let Some(h) = current else { return Ok(None) };
            let node = entry(s, h)?;
            let value = node.value.to_vec();
            Self::publish(s, bucket, prev, node.next)?;
            s.free(h).map_err(|_| Error::Corrupt)?;
            Ok(Some(value))
        })
    }
    /// Returns the previous value on replacement.
    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<Option<Vec<u8>>> {
        self.write(key, value, false)
    }
    /// One critical section covers both the lookup and publication.
    pub fn insert_if_absent(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        Ok(self.write(key, value, true)?.is_none())
    }
    fn write(&self, key: &[u8], value: &[u8], only_new: bool) -> Result<Option<Vec<u8>>> {
        self.access(key, |s, bucket, prev, current| {
            let (old, next) = if let Some(h) = current {
                if only_new {
                    return Ok(Some(Vec::new()));
                }
                let node = entry(s, h)?;
                let old = node.value.to_vec();
                if old.len() == value.len() {
                    s.get_mut(h).map_err(|_| Error::Corrupt)?[PREFIX + key.len()..]
                        .copy_from_slice(value);
                    return Ok(Some(old));
                }
                (Some(old), node.next)
            } else {
                (None, None)
            };
            let len = PREFIX
                .checked_add(key.len())
                .and_then(|x| x.checked_add(value.len()))
                .ok_or(Error::Full)?;
            let new = s.alloc(len)?;
            let dest = s.get_mut(new).map_err(|_| Error::Corrupt)?;
            write_link(dest, next);
            dest[LINK..PREFIX].copy_from_slice(&(key.len() as u64).to_le_bytes());
            dest[PREFIX..PREFIX + key.len()].copy_from_slice(key);
            #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
            crate::memory::fault("container");
            dest[PREFIX + key.len()..].copy_from_slice(value);
            Self::publish(s, bucket, prev, Some(new))?;
            if let Some(h) = current {
                s.free(h).map_err(|_| Error::Corrupt)?;
            }
            Ok(old)
        })
    }
}
