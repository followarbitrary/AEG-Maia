//! Each FIFO occupies a single shard. All producers and consumers take the
//! same nonblocking process-shared lock. Empty is Ok(None), contention Busy,
//! and a failed push never evicts an older item.

use crate::memory::{Error, Handle, Region, Result, Slab, ZoneSpec};

const LINK: usize = 16;
const QUEUE: u64 = u64::from_le_bytes(*b"MAIAQUE1");
const RING: u64 = u64::from_le_bytes(*b"MAIARNG1");
const HEADER: usize = 16;

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("fixed eight-byte field"))
}

fn link(bytes: &[u8]) -> Result<Option<Handle>> {
    let b = bytes.get(..LINK).ok_or(Error::Corrupt)?;
    match (word(&b[..8]), word(&b[8..])) {
        (0, 0) => Ok(None),
        (0, _) | (_, 0) => Err(Error::Corrupt),
        (offset, generation) => Ok(Some(Handle { offset, generation })),
    }
}

fn write_link(bytes: &mut [u8], h: Handle) {
    bytes[..8].copy_from_slice(&h.offset.to_le_bytes());
    bytes[8..LINK].copy_from_slice(&h.generation.to_le_bytes());
}

fn node<'s>(s: &'s Slab<'_>, h: Handle) -> Result<&'s [u8]> {
    s.get(h).map_err(|_| Error::Corrupt)
}

fn ends(s: &Slab<'_>) -> Result<Option<(Handle, Handle)>> {
    let count = s.live()?;
    match (link(s.root())?, link(&s.root()[LINK..])?) {
        (None, None) if count == 0 => Ok(None),
        (Some(head), Some(tail)) if count > 0 && (head == tail) == (count == 1) => {
            if link(node(s, tail)?)?.is_some() {
                return Err(Error::Corrupt);
            }
            let next = link(node(s, head)?)?;
            if next == Some(head)
                || next.is_some() != (count > 1)
                || (next == Some(tail)) != (count == 2)
            {
                return Err(Error::Corrupt);
            }
            if let Some(next) = next {
                link(node(s, next)?)?;
            }
            Ok(Some((head, tail)))
        }
        _ => Err(Error::Corrupt),
    }
}

fn check_queue(s: &Slab<'_>) -> Result<()> {
    let Some((mut current, tail)) = ends(s)? else {
        return Ok(());
    };
    // A singly linked chain that reaches its null terminator after exactly
    // live() steps cannot contain cycles, duplicate links or orphan nodes.
    for _ in 1..s.live()? {
        current = link(node(s, current)?)?.ok_or(Error::Corrupt)?;
    }
    if current != tail {
        return Err(Error::Corrupt);
    }
    Ok(())
}

/// Dynamic FIFO of variable-length byte strings, including empty strings.
/// The slab root holds head and tail. Each allocation contains one nullable
/// next handle followed by the item. No process-private address is stored.
#[derive(Clone, Debug)]
pub struct Queue(Region);

impl Queue {
    pub fn zone(name: &str, bytes: usize) -> ZoneSpec {
        ZoneSpec::slab(name, bytes, 2 * LINK).schema(1, QUEUE)
    }

    pub fn attach(region: Region) -> Result<Self> {
        let spec = region.spec();
        if !spec.matches_layout(Self::zone(&spec.name, spec.bytes)) {
            return Err(Error::Invalid);
        }
        Ok(Self(region))
    }

    pub fn push(&self, item: &[u8]) -> Result<()> {
        let size = LINK.checked_add(item.len()).ok_or(Error::Full)?;
        self.0.with_slab(0, check_queue, |s| {
            let ends = ends(s)?;
            // Allocation is the only capacity failure, and precedes linking.
            let id = s.alloc(size)?;
            let new = s.get_mut(id).map_err(|_| Error::Corrupt)?;
            new[..LINK].fill(0);
            new[LINK..].copy_from_slice(item);
            if let Some((_, tail)) = ends {
                write_link(s.get_mut(tail).map_err(|_| Error::Corrupt)?, id);
            } else {
                write_link(s.root_mut(), id);
            }
            write_link(&mut s.root_mut()[LINK..], id);
            Ok(())
        })
    }

    pub fn pop(&self) -> Result<Option<Vec<u8>>> {
        self.0.with_slab(0, check_queue, |s| {
            let Some((head, _)) = ends(s)? else {
                return Ok(None);
            };
            let first = node(s, head)?;
            let next = link(first)?;
            let item = first[LINK..].to_vec();
            s.free(head).map_err(|_| Error::Corrupt)?;
            if let Some(next) = next {
                write_link(s.root_mut(), next);
            } else {
                s.root_mut().fill(0);
            }
            Ok(Some(item))
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.0.read_slab(0, check_queue, |s| {
            s.validate()?;
            check_queue(s)
        })
    }
}

/// Preallocated fixed-width FIFO. The first two u64 words store head and
/// count. A full ring refuses all writes until an item is popped.
#[derive(Clone, Debug)]
pub struct RingBuffer {
    region: Region,
    capacity: usize,
    width: usize,
}

impl RingBuffer {
    pub fn zone(name: &str, capacity: usize, item_bytes: usize) -> Result<ZoneSpec> {
        let bytes = capacity
            .checked_mul(item_bytes)
            .and_then(|n| n.checked_add(HEADER))
            .filter(|&n| n > HEADER && n <= isize::MAX as usize)
            .ok_or(Error::Invalid)?;
        Ok(ZoneSpec::raw(name, bytes)
            .schema(1, RING)
            .parameter(item_bytes as u64))
    }

    pub fn attach(region: Region) -> Result<Self> {
        let spec = region.spec();
        let width = usize::try_from(spec.parameter).map_err(|_| Error::Invalid)?;
        let capacity = spec
            .bytes
            .checked_sub(HEADER)
            .and_then(|n| n.checked_div(width))
            .ok_or(Error::Invalid)?;
        if !spec.matches_layout(Self::zone(&spec.name, capacity, width)?) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            region,
            capacity,
            width,
        })
    }

    fn state(&self, bytes: &[u8]) -> Result<(usize, usize)> {
        let head = word(&bytes[..8]);
        let count = word(&bytes[8..HEADER]);
        if head >= self.capacity as u64 || count > self.capacity as u64 {
            return Err(Error::Corrupt);
        }
        Ok((head as usize, count as usize))
    }

    fn access<T>(&self, operation: impl FnOnce(&mut [u8], usize, usize) -> Result<T>) -> Result<T> {
        self.region.transaction(
            0,
            |b| self.state(b).map(drop),
            |b| {
                let (head, count) = self.state(b)?;
                operation(b, head, count)
            },
        )
    }

    pub fn push(&self, item: &[u8]) -> Result<()> {
        if item.len() != self.width {
            return Err(Error::Invalid);
        }
        self.access(|b, head, count| {
            if count == self.capacity {
                return Err(Error::Full);
            }
            // Both indices are bounded by capacity <= isize::MAX - HEADER.
            let at = HEADER + ((head + count) % self.capacity) * self.width;
            b[at..at + self.width].copy_from_slice(item);
            b[8..HEADER].copy_from_slice(&((count + 1) as u64).to_le_bytes());
            Ok(())
        })
    }

    pub fn pop(&self) -> Result<Option<Vec<u8>>> {
        self.access(|b, head, count| {
            if count == 0 {
                return Ok(None);
            }
            let at = HEADER + head * self.width;
            let item = b[at..at + self.width].to_vec();
            b[..8].copy_from_slice(&(((head + 1) % self.capacity) as u64).to_le_bytes());
            b[8..HEADER].copy_from_slice(&((count - 1) as u64).to_le_bytes());
            Ok(Some(item))
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.region.validate_raw(0, |b| self.state(b).map(drop))
    }
}

#[cfg(all(test, any(target_os = "linux", windows), target_has_atomic = "64"))]
mod tests {
    use super::*;
    use crate::memory::SharedMemory;
    use std::sync::Arc;

    fn region(plan: ZoneSpec) -> Region {
        Arc::new(SharedMemory::create_with_zones(65_536, std::slice::from_ref(&plan)).unwrap())
            .region(&plan.name)
            .unwrap()
    }

    #[test]
    fn queue_copies_variable_items_and_preserves_queue_on_exhaustion() {
        let r = region(Queue::zone("q", 16_384));
        let writer = Queue::attach(r.clone()).unwrap();
        let reader = Queue::attach(r).unwrap();
        assert_eq!(reader.pop(), Ok(None));
        let mut first = vec![11; 3000];
        writer.push(&first).unwrap();
        first.fill(22);
        writer.push(&[]).unwrap();
        writer.push(b"third").unwrap();
        assert_eq!(writer.push(&[7; 16_384]), Err(Error::Full));
        reader.validate().unwrap();
        for item in [vec![11; 3000], vec![], b"third".to_vec()] {
            assert_eq!(reader.pop(), Ok(Some(item)));
        }
        assert_eq!(reader.pop(), Ok(None));
        writer.push(&[5; 8_000]).unwrap();
        assert_eq!(reader.pop(), Ok(Some(vec![5; 8_000])));
        reader.validate().unwrap();
    }

    #[test]
    fn ring_wraps_and_rejects_full_or_wrong_size_writes() {
        let r = region(RingBuffer::zone("r", 3, 2).unwrap());
        let a = RingBuffer::attach(r.clone()).unwrap();
        let b = RingBuffer::attach(r.clone()).unwrap();
        assert_eq!(a.pop(), Ok(None));
        assert_eq!(a.push(&[1]), Err(Error::Invalid));
        let lock = r.try_lock(0).unwrap().unwrap();
        assert_eq!(b.push(&[1, 2]), Err(Error::Busy));
        drop(lock);
        for i in 0u16..3 {
            a.push(&i.to_le_bytes()).unwrap();
        }
        for i in 0u16..20 {
            assert_eq!(a.push(&[5, 6]), Err(Error::Full));
            assert_eq!(b.pop(), Ok(Some(i.to_le_bytes().to_vec())));
            a.push(&(i + 3).to_le_bytes()).unwrap();
        }
        for i in 20u16..23 {
            assert_eq!(b.pop(), Ok(Some(i.to_le_bytes().to_vec())));
        }
        b.validate().unwrap();
        assert_eq!(a.pop(), Ok(None));
    }

    #[test]
    fn fifo_layout_is_checked_before_access() {
        for (capacity, width) in [(0, 1), (1, 0), (usize::MAX, 1), (3, usize::MAX)] {
            assert_eq!(RingBuffer::zone("r", capacity, width), Err(Error::Invalid));
        }
        let r = region(RingBuffer::zone("r", 1, 2).unwrap());
        assert!(matches!(Queue::attach(r), Err(Error::Invalid)));
        let q = region(Queue::zone("q", 16_384));
        assert!(matches!(RingBuffer::attach(q), Err(Error::Invalid)));
        let q = region(Queue::zone("q", 16_384).sharded(2));
        assert!(matches!(Queue::attach(q), Err(Error::Invalid)));
        let r = region(RingBuffer::zone("r", 2, 3).unwrap().parameter(4));
        assert!(matches!(RingBuffer::attach(r), Err(Error::Invalid)));
    }

    #[test]
    fn malformed_links_and_ring_indices_quarantine_the_fifo() {
        let r = region(RingBuffer::zone("r", 1, 2).unwrap());
        let ring = RingBuffer::attach(r.clone()).unwrap();
        r.try_lock(0)
            .unwrap()
            .unwrap()
            .write(0, &1u64.to_le_bytes(), 8)
            .unwrap();
        assert_eq!(ring.pop(), Err(Error::Corrupt));
        assert_eq!(ring.validate(), Err(Error::Quarantined));

        let q = region(Queue::zone("q", 16_384));
        let queue = Queue::attach(q.clone()).unwrap();
        for i in 0..3 {
            queue.push(&[i]).unwrap();
        }
        q.with_slab(
            0,
            |_| Ok(()),
            |s| {
                s.root_mut()[8..16].fill(255);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(queue.validate(), Err(Error::Corrupt));
        assert_eq!(queue.pop(), Err(Error::Quarantined));
    }
}
