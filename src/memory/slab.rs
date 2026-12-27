//! One allocator per locked shard. All words are little endian. The shard
//! contains the fixed user root, 8-byte padding, a 32-byte header, a dense
//! directory (two words per page), then the 4096-byte logical pages.
//!
//! A directory entry is (0, 0), (small class, live slots), (large length,
//! generation) or (TAIL, generation). Each small slot has its own (exact
//! length, generation) prefix. Empty pages may change class. Large allocations
//! use contiguous pages. First-fit scans only this shard's directory, never a
//! shared free list. A failed search does not mutate the mapping.
//!
//! The caller holds the shard lock and manages the dirty/commit protocol.
//! Never use a handle outside its originating shard. Randomized generation
//! bases help catch such mistakes, but are not access control.

use super::{Error, Result};

const PAGE: usize = 4096;
const HEADER: usize = 32;
const PAIR: usize = 16;
const MIN: usize = 16;
const MAX: usize = 1024;
const TAIL: u64 = u64::MAX;
const FORMAT: u64 = u64::from_le_bytes(*b"MAIASLB1");

/// Relative to the start of one shard. Both words must be stored together.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Handle {
    pub offset: u64,
    pub generation: u64,
}

struct Layout {
    root: usize,
    header: usize,
    data: usize,
    pages: usize,
}

impl Layout {
    fn new(bytes: usize, root: usize) -> Result<Self> {
        let header = root.checked_next_multiple_of(8).ok_or(Error::Invalid)?;
        let directory = header.checked_add(HEADER).ok_or(Error::Invalid)?;
        let pages = bytes.checked_sub(directory).ok_or(Error::Invalid)? / (PAGE + PAIR);
        if pages == 0 || bytes > isize::MAX as usize {
            return Err(Error::Invalid);
        }
        Ok(Self {
            root,
            header,
            pages,
            data: directory + pages * PAIR,
        })
    }

    fn entry(&self, page: usize) -> usize {
        self.header + HEADER + page * PAIR
    }

    fn start(&self, page: usize) -> usize {
        self.data + page * PAGE
    }
}

pub(crate) fn validate_size(bytes: usize, root_bytes: usize) -> Result<()> {
    Layout::new(bytes, root_bytes).map(drop)
}

fn read(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn write(bytes: &mut [u8], at: usize, word: u64) {
    bytes[at..at + 8].copy_from_slice(&word.to_le_bytes());
}

// Directory entries and slot prefixes are always complete pairs. Check the
// whole interval once before decoding or updating either word under the lock.
fn read_pair(bytes: &[u8], at: usize) -> (u64, u64) {
    let fields = &bytes[at..at + PAIR];
    (read(fields, 0), read(fields, 8))
}

fn pair(bytes: &mut [u8], at: usize, first: u64, second: u64) {
    let fields = &mut bytes[at..at + PAIR];
    write(fields, 0, first);
    write(fields, 8, second);
}

/// Only the creator calls this, on a fresh zero-filled mapping.
#[cfg(any(test, target_os = "linux", windows))]
pub(crate) fn initialize(bytes: &mut [u8], root_bytes: usize, nonce: u64) -> Result<()> {
    let layout = Layout::new(bytes.len(), root_bytes)?;
    let at = layout.header;
    if read(bytes, at) != 0 {
        return Err(Error::Corrupt);
    }
    let seed = (nonce & (u64::MAX >> 1)).max(1);
    pair(bytes, at, FORMAT ^ root_bytes as u64, seed);
    pair(bytes, at + 16, seed, 0);
    Ok(())
}

enum Page {
    Empty,
    Small { class: usize, used: usize },
    Large { len: usize, generation: u64 },
    Tail(u64),
}

fn slots(class: usize) -> usize {
    PAGE / (PAIR + class)
}

/// A scoped allocator view. User slices never include allocator metadata and
/// cannot survive a mutable allocator operation or release of the shard lock.
pub struct Slab<'a> {
    bytes: &'a mut [u8],
    layout: Layout,
}

impl<'a> Slab<'a> {
    pub(crate) fn open(bytes: &'a mut [u8], root_bytes: usize) -> Result<Self> {
        let layout = Layout::new(bytes.len(), root_bytes)?;
        let at = layout.header;
        let seed = read(bytes, at + 8);
        if read(bytes, at) != FORMAT ^ root_bytes as u64
            || seed == 0
            || seed > u64::MAX >> 1
            || seed > read(bytes, at + 16)
        {
            return Err(Error::Corrupt);
        }
        let slab = Self { bytes, layout };
        slab.live()?;
        Ok(slab)
    }

    pub fn root(&self) -> &[u8] {
        &self.bytes[..self.layout.root]
    }

    pub fn root_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.layout.root]
    }

    pub fn live(&self) -> Result<usize> {
        let n = read(self.bytes, self.layout.header + 24);
        if n > (self.layout.pages * slots(MIN)) as u64 {
            return Err(Error::Corrupt);
        }
        Ok(n as usize)
    }

    fn check_generation(&self, generation: u64) -> Result<()> {
        let h = self.layout.header;
        if !(read(self.bytes, h + 8)..read(self.bytes, h + 16)).contains(&generation) {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    #[inline]
    fn page(&self, page: usize) -> Result<Page> {
        let at = self.layout.entry(page);
        let (kind, value) = read_pair(self.bytes, at);
        match kind {
            0 if value == 0 => Ok(Page::Empty),
            TAIL => Ok(Page::Tail(value)),
            n if n > MAX as u64 => {
                if n > ((self.layout.pages - page) * PAGE) as u64 {
                    return Err(Error::Corrupt);
                }
                self.check_generation(value)?;
                Ok(Page::Large {
                    len: n as usize,
                    generation: value,
                })
            }
            n if n >= MIN as u64
                && n.is_power_of_two()
                && (1..=slots(n as usize) as u64).contains(&value) =>
            {
                Ok(Page::Small {
                    class: n as usize,
                    used: value as usize,
                })
            }
            _ => Err(Error::Corrupt),
        }
    }

    #[inline]
    fn slot(&self, at: usize, class: usize) -> Result<Option<(usize, u64)>> {
        let (len, generation) = read_pair(self.bytes, at);
        if len == 0 && generation == 0 {
            return Ok(None);
        }
        if len == 0 || len > class as u64 || (class > MIN && len <= (class / 2) as u64) {
            return Err(Error::Corrupt);
        }
        self.check_generation(generation)?;
        Ok(Some((len as usize, generation)))
    }

    fn check_extent(&self, page: usize, len: usize, generation: u64) -> Result<()> {
        for i in page + 1..page + len.div_ceil(PAGE) {
            if !matches!(self.page(i)?, Page::Tail(g) if g == generation) {
                return Err(Error::Corrupt);
            }
        }
        Ok(())
    }

    // Walk only page heads. Validate the whole span before considering the
    // next free page so a damaged tail can never be allocated a second time.
    fn next_page(&self, cursor: &mut usize) -> Result<Page> {
        let page = self.page(*cursor)?;
        *cursor += match page {
            Page::Tail(_) => return Err(Error::Corrupt),
            Page::Large { len, generation } => {
                self.check_extent(*cursor, len, generation)?;
                len.div_ceil(PAGE)
            }
            _ => 1,
        };
        Ok(page)
    }

    /// Verify every small slot, extent, generation and allocation count. Called
    /// before accepting a clean allocator following owner death.
    pub fn validate(&self) -> Result<()> {
        let mut generations = std::collections::BTreeSet::new();
        let mut cursor = 0;
        while cursor < self.layout.pages {
            let page = cursor;
            match self.next_page(&mut cursor)? {
                Page::Empty => {}
                Page::Tail(_) => return Err(Error::Corrupt),
                Page::Small { class, used } => {
                    let mut count = 0;
                    for i in 0..slots(class) {
                        let at = self.layout.start(page) + i * (class + PAIR);
                        if let Some((_, generation)) = self.slot(at, class)? {
                            if !generations.insert(generation) {
                                return Err(Error::Corrupt);
                            }
                            count += 1;
                        }
                    }
                    if count != used {
                        return Err(Error::Corrupt);
                    }
                }
                Page::Large { generation, .. } => {
                    if !generations.insert(generation) {
                        return Err(Error::Corrupt);
                    }
                }
            }
        }
        if self.live()? != generations.len() {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    // Prefer a partly used page before assigning a new page to this class.
    fn find_small(&self, class: usize) -> Result<(usize, usize, usize)> {
        let mut vacant = None;
        let mut cursor = 0;
        while cursor < self.layout.pages {
            let page = cursor;
            match self.next_page(&mut cursor)? {
                Page::Empty if vacant.is_none() => {
                    vacant = Some((page, self.layout.start(page), 0))
                }
                Page::Small { class: c, used } if c == class && used < slots(class) => {
                    for i in 0..slots(class) {
                        let at = self.layout.start(page) + i * (class + PAIR);
                        if self.slot(at, class)?.is_none() {
                            return Ok((page, at, used));
                        }
                    }
                    return Err(Error::Corrupt);
                }
                _ => {}
            }
        }
        vacant.ok_or(Error::Full)
    }

    fn find_extent(&self, count: usize) -> Result<usize> {
        let mut run = 0;
        let mut cursor = 0;
        while cursor < self.layout.pages {
            if matches!(self.next_page(&mut cursor)?, Page::Empty) {
                run += 1;
                if run == count {
                    return Ok(cursor - run);
                }
            } else {
                run = 0;
            }
        }
        Err(Error::Full)
    }

    /// Allocate exactly `len` zeroed bytes. Zero is invalid. Fragmentation,
    /// no remaining generations, or insufficient capacity returns Full.
    pub fn alloc(&mut self, len: usize) -> Result<Handle> {
        if len == 0 {
            return Err(Error::Invalid);
        }
        let header = self.layout.header;
        let generation = read(self.bytes, header + 16);
        let next = generation.checked_add(1).ok_or(Error::Full)?;
        let live = self.live()?;
        let offset = if len <= MAX {
            let class = len.next_power_of_two().max(MIN);
            let (page, at, used) = self.find_small(class)?;
            if used == 0 {
                self.bytes[at..at + PAGE].fill(0);
            }
            pair(
                self.bytes,
                self.layout.entry(page),
                class as u64,
                used as u64 + 1,
            );
            pair(self.bytes, at, len as u64, generation);
            at + PAIR
        } else {
            let count = len.div_ceil(PAGE);
            let page = self.find_extent(count)?;
            pair(self.bytes, self.layout.entry(page), len as u64, generation);
            for i in page + 1..page + count {
                pair(self.bytes, self.layout.entry(i), TAIL, generation);
            }
            self.layout.start(page)
        };
        #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
        super::fault("allocator");
        self.bytes[offset..offset + len].fill(0);
        pair(self.bytes, header + 16, next, live as u64 + 1);
        Ok(Handle {
            offset: offset as u64,
            generation,
        })
    }

    fn resolve(&self, handle: Handle) -> Result<(usize, usize, Page)> {
        let offset = usize::try_from(handle.offset).map_err(|_| Error::Stale)?;
        let relative = offset.checked_sub(self.layout.data).ok_or(Error::Stale)?;
        let index = relative / PAGE;
        if index >= self.layout.pages {
            return Err(Error::Stale);
        }
        let page = self.page(index)?;
        let within = relative % PAGE;
        let len = match page {
            Page::Small { class, .. } => {
                let slot = within.checked_sub(PAIR).ok_or(Error::Stale)?;
                if slot % (class + PAIR) != 0 || slot / (class + PAIR) >= slots(class) {
                    return Err(Error::Stale);
                }
                let (len, generation) = self.slot(offset - PAIR, class)?.ok_or(Error::Stale)?;
                if generation != handle.generation {
                    return Err(Error::Stale);
                }
                len
            }
            Page::Large { len, generation } if within == 0 && handle.generation == generation => {
                self.check_extent(index, len, generation)?;
                len
            }
            _ => return Err(Error::Stale),
        };
        Ok((index, len, page))
    }

    pub fn get(&self, handle: Handle) -> Result<&[u8]> {
        let (_, len, _) = self.resolve(handle)?;
        let at = handle.offset as usize;
        Ok(&self.bytes[at..at + len])
    }

    pub fn get_mut(&mut self, handle: Handle) -> Result<&mut [u8]> {
        let (_, len, _) = self.resolve(handle)?;
        let at = handle.offset as usize;
        Ok(&mut self.bytes[at..at + len])
    }

    pub fn free(&mut self, handle: Handle) -> Result<()> {
        let (index, len, page) = self.resolve(handle)?;
        let live = self.live()?.checked_sub(1).ok_or(Error::Corrupt)?;
        let entry = self.layout.entry(index);
        match page {
            Page::Small { used, .. } if used > 1 => {
                pair(self.bytes, handle.offset as usize - PAIR, 0, 0);
                write(self.bytes, entry + 8, (used - 1) as u64);
            }
            _ => self.bytes[entry..entry + PAIR * len.div_ceil(PAGE)].fill(0),
        }
        write(self.bytes, self.layout.header + 24, live as u64);
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_geometry_and_preserve_root() {
        let mut bytes = vec![0; 8 + 32 + 16 + 4096];
        for (len, root) in [
            (0, 0),
            (bytes.len() - 1, 1),
            (bytes.len(), 9),
            (4096, usize::MAX),
        ] {
            assert_eq!(validate_size(len, root), Err(Error::Invalid));
        }
        assert!(Slab::open(&mut bytes, 1).is_err());
        initialize(&mut bytes, 1, 123).unwrap();
        let mut slab = Slab::open(&mut bytes, 1).unwrap();
        slab.root_mut()[0] = 7;
        let h = slab.alloc(4096).unwrap();
        assert_eq!(h.offset % 8, 0);
        slab.get_mut(h).unwrap().fill(99);
        let slab = Slab::open(&mut bytes, 1).unwrap();
        assert_eq!(slab.root(), &[7]);
        assert_eq!(slab.get(h).unwrap(), &[99; 4096]);
        slab.validate().unwrap();
    }

    #[test]
    fn exhaustion_preserves_allocations_and_reuse_revokes_old_handles() {
        let mut bytes = vec![0; 32 + 16 + 4096];
        initialize(&mut bytes, 0, 2).unwrap();
        let mut slab = Slab::open(&mut bytes, 0).unwrap();
        assert_eq!(slab.alloc(0), Err(Error::Invalid));
        assert_eq!(slab.alloc(usize::MAX), Err(Error::Full));
        let mut slots = Vec::new();
        while let Ok(h) = slab.alloc(9) {
            slab.get_mut(h).unwrap().fill(slots.len() as u8);
            slots.push(h);
        }
        assert_eq!(slots.len(), 128);
        assert_eq!(slab.alloc(9), Err(Error::Full));
        assert_eq!(slab.alloc(1024), Err(Error::Full));
        for (i, h) in slots.iter().enumerate() {
            assert_eq!(slab.get(*h).unwrap(), &[i as u8; 9]);
        }
        let first = slots.pop().unwrap();
        slab.free(first).unwrap();
        assert_eq!(slab.free(first), Err(Error::Stale));
        let replacement = slab.alloc(9).unwrap();
        assert_eq!(first.offset, replacement.offset);
        assert_ne!(first.generation, replacement.generation);
        assert_eq!(slab.get(first), Err(Error::Stale));
        assert_eq!(slab.get(replacement).unwrap(), &[0; 9]);
        slab.free(replacement).unwrap();
        for h in slots {
            slab.free(h).unwrap();
        }
        let large = slab.alloc(4096).unwrap();
        assert_eq!(slab.get(large).unwrap(), &[0; 4096]);
        slab.free(large).unwrap();
        assert_eq!(slab.live(), Ok(0));
        slab.validate().unwrap();
    }

    #[test]
    fn large_extents_require_contiguous_pages() {
        let mut bytes = vec![0; 32 + 4 * (16 + 4096)];
        initialize(&mut bytes, 0, 3).unwrap();
        let mut slab = Slab::open(&mut bytes, 0).unwrap();
        let a = slab.alloc(4096).unwrap();
        let b = slab.alloc(1700).unwrap();
        let c = slab.alloc(8192).unwrap();
        slab.get_mut(c).unwrap().fill(1);
        slab.free(a).unwrap();
        assert_eq!(slab.alloc(4097), Err(Error::Full));
        assert_eq!(slab.get(c).unwrap(), &[1; 8192]);
        for offset in [0, u64::MAX, b.offset, c.offset + 1, c.offset + 4096] {
            assert_eq!(slab.free(Handle { offset, ..c }), Err(Error::Stale));
        }
        slab.free(b).unwrap();
        let d = slab.alloc(4097).unwrap();
        assert_eq!(slab.get(d).unwrap(), &[0; 4097]);
        slab.validate().unwrap();
        slab.free(c).unwrap();
        slab.free(d).unwrap();
        slab.validate().unwrap();
    }

    #[test]
    fn allocation_never_reuses_a_damaged_extent_tail() {
        for request in [16, PAGE] {
            let mut bytes = vec![0; HEADER + 2 * (PAIR + PAGE)];
            initialize(&mut bytes, 0, 5).unwrap();
            let mut slab = Slab::open(&mut bytes, 0).unwrap();
            let owner = slab.alloc(2 * PAGE).unwrap();
            slab.get_mut(owner).unwrap().fill(0x55);
            // The head still claims two pages. A missing tail must never
            // make the second page available to either allocation path.
            let tail = slab.layout.entry(1);
            pair(slab.bytes, tail, 0, 0);
            let original = slab.bytes.to_vec();
            assert_eq!(slab.alloc(request), Err(Error::Corrupt));
            assert_eq!(*slab.bytes, original);
        }
    }

    #[test]
    fn generation_exhaustion_and_foreign_handles() {
        let mut bytes = vec![0; 8192];
        let mut other = bytes.clone();
        initialize(&mut bytes, 0, 45).unwrap();
        initialize(&mut other, 0, 67).unwrap();
        let mut one = Slab::open(&mut bytes, 0).unwrap();
        let mut two = Slab::open(&mut other, 0).unwrap();
        let a = one.alloc(1).unwrap();
        let b = two.alloc(1).unwrap();
        assert_eq!(one.get(b), Err(Error::Stale));
        assert_eq!(two.free(a), Err(Error::Stale));
        bytes[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
        let mut one = Slab::open(&mut bytes, 0).unwrap();
        assert_eq!(one.alloc(1), Err(Error::Full));
        assert!(one.get(a).is_ok());
    }

    #[test]
    fn malformed_metadata_is_detected_without_unchecked_offsets() {
        let mut bytes = vec![0; 32 + 3 * (16 + 4096)];
        initialize(&mut bytes, 0, 5).unwrap();
        let mut slab = Slab::open(&mut bytes, 0).unwrap();
        let h = slab.alloc(19).unwrap();
        slab.alloc(4100).unwrap();
        slab.validate().unwrap();
        // Header, small-page count, extent length, tail marker, slot metadata.
        for offset in [
            0,
            8,
            16,
            24,
            32,
            40,
            48,
            56,
            64,
            72,
            h.offset as usize - 16,
            h.offset as usize - 8,
        ] {
            let mut corrupted = bytes.clone();
            corrupted[offset..offset + 8].fill(0);
            let result = Slab::open(&mut corrupted, 0).and_then(|s| s.validate());
            assert_eq!(result, Err(Error::Corrupt), "offset {offset}");
        }
    }

    #[test]
    fn mixed_sizes_repeatedly_reuse_pages_without_overlap() {
        let mut bytes = vec![0; 65_536];
        initialize(&mut bytes, 13, 9).unwrap();
        let mut slab = Slab::open(&mut bytes, 13).unwrap();
        let mut active = Vec::<(Handle, Vec<u8>)>::new();
        let mut state = 73_u32;
        for i in 0..2000 {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            let len = 1 + (state as usize % (1 << (i % 14)));
            match slab.alloc(len) {
                Ok(h) => {
                    assert_eq!(slab.get(h).unwrap(), vec![0; len]);
                    let data = vec![(state >> 8) as u8; len];
                    slab.get_mut(h).unwrap().copy_from_slice(&data);
                    active.push((h, data));
                }
                Err(Error::Full) => {
                    let (old, _) = active.swap_remove(state as usize % active.len());
                    slab.free(old).unwrap();
                    assert_eq!(slab.get(old), Err(Error::Stale));
                }
                Err(e) => panic!("{e:?}"),
            }
            for (h, data) in &active {
                assert_eq!(slab.get(*h).unwrap(), data);
            }
            assert_eq!(slab.live(), Ok(active.len()));
            slab.validate().unwrap();
        }
    }
}
