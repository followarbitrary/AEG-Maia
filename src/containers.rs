//! Optional pointer-free containers for shared regions.
#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests;

use crate::memory::{Error, Region, Result, ZoneSpec};
use std::sync::atomic::{AtomicU64, Ordering};

mod dict;
pub use dict::Dict;
mod tree;

const COUNT: u64 = u64::from_le_bytes(*b"COUNT001");
const BITS: u64 = u64::from_le_bytes(*b"BITMAP01");
const TREE: u64 = u64::from_le_bytes(*b"RBTREE01");

/// All operations are sequentially consistent. Add/sub wrap modulo 2^64
/// and return the previous value.
#[derive(Clone, Debug)]
pub struct Counter(Region);
impl Counter {
    pub fn zone(name: &str) -> ZoneSpec {
        ZoneSpec::atomic(name, 8).schema(1, COUNT)
    }
    pub fn attach(r: Region) -> Result<Self> {
        if !r.spec().matches_layout(Self::zone(&r.spec().name)) {
            return Err(Error::Invalid);
        }
        Ok(Self(r))
    }
    fn word(&self) -> &AtomicU64 {
        self.0.atomic(0, 0).expect("validated counter geometry")
    }
    pub fn load(&self) -> u64 {
        self.word().load(Ordering::SeqCst)
    }
    pub fn add(&self, by: u64) -> u64 {
        self.word().fetch_add(by, Ordering::SeqCst)
    }
    pub fn sub(&self, by: u64) -> u64 {
        self.word().fetch_sub(by, Ordering::SeqCst)
    }
}

/// Each bit operation is atomic. Multiple words do not form a snapshot.
#[derive(Clone, Debug)]
pub struct Bitmap(Region);
impl Bitmap {
    pub fn zone(name: &str, bits: usize) -> Result<ZoneSpec> {
        if bits == 0 {
            return Err(Error::Invalid);
        }
        Ok(ZoneSpec::atomic(name, bits.div_ceil(64) * 8)
            .schema(1, BITS)
            .parameter(bits as u64))
    }
    pub fn attach(r: Region) -> Result<Self> {
        let spec = r.spec();
        if !spec.matches_layout(Self::zone(&spec.name, spec.parameter as usize)?) {
            return Err(Error::Invalid);
        }
        Ok(Self(r))
    }
    fn bit(&self, i: usize) -> Result<(&AtomicU64, u64)> {
        if i >= self.0.spec().parameter as usize {
            return Err(Error::Invalid);
        }
        let word = self.0.atomic(0, i / 64 * 8).map_err(|_| Error::Invalid)?;
        Ok((word, 1 << (i % 64)))
    }
    pub fn test(&self, i: usize) -> Result<bool> {
        let (word, mask) = self.bit(i)?;
        Ok(word.load(Ordering::SeqCst) & mask != 0)
    }
    pub fn set(&self, i: usize) -> Result<()> {
        self.test_and_set(i).map(drop)
    }
    /// Returns the previous bit.
    pub fn test_and_set(&self, i: usize) -> Result<bool> {
        let (word, mask) = self.bit(i)?;
        Ok(word.fetch_or(mask, Ordering::SeqCst) & mask != 0)
    }
    pub fn clear(&self, i: usize) -> Result<()> {
        let (word, mask) = self.bit(i)?;
        word.fetch_and(!mask, Ordering::SeqCst);
        Ok(())
    }
}

/// A single ordered set of u64 keys and u64 values. Inserting an existing
/// key replaces its value and returns the previous one.
#[derive(Clone, Debug)]
pub struct RBTree(Region);
impl RBTree {
    pub fn zone(name: &str, bytes: usize) -> ZoneSpec {
        ZoneSpec::slab(name, bytes, tree::ROOT).schema(1, TREE)
    }
    pub fn attach(r: Region) -> Result<Self> {
        if !r
            .spec()
            .matches_layout(Self::zone(&r.spec().name, r.spec().bytes))
        {
            return Err(Error::Invalid);
        }
        Ok(Self(r))
    }
    pub fn insert(&self, key: u64, value: u64) -> Result<Option<u64>> {
        self.0
            .with_slab(0, tree::validate, |s| tree::insert(s, key, value))
    }
    pub fn get(&self, key: u64) -> Result<Option<u64>> {
        self.0.read_slab(0, tree::validate, |s| tree::get(s, key))
    }
    pub fn remove(&self, key: u64) -> Result<Option<u64>> {
        self.0
            .with_slab(0, tree::validate, |s| tree::remove(s, key))
    }
    pub fn lower_bound(&self, key: u64) -> Result<Option<(u64, u64)>> {
        self.0
            .read_slab(0, tree::validate, |s| tree::lower_bound(s, key))
    }
    pub fn validate(&self) -> Result<()> {
        self.0.read_slab(0, tree::validate, |s| {
            s.validate()?;
            tree::validate(s)
        })
    }
}

mod fifo;
pub use fifo::{Queue, RingBuffer};
