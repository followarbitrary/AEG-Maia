//! A left-leaning red-black tree inside one locked slab. The root is one
//! nullable handle. Nodes encode little-endian key, value, two handles and a
//! color byte. All rotations operate on copies and persist handles, never
//! addresses. The enclosing shard transaction protects intermediate writes.

use crate::memory::{Error, Handle, Result, Slab};
use std::cmp::Ordering;

type Link = Option<Handle>;
pub(super) const ROOT: usize = 16;
const NODE: usize = 49;
// A red-black tree has height <= 2 log2(n+1). Every node occupies at
// least one byte. Cap walks even if the stored links form a cycle.
const HEIGHT: usize = 2 * usize::BITS as usize;

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("fixed eight-byte field"))
}

fn link(bytes: &[u8]) -> Result<Link> {
    if bytes.len() != ROOT {
        return Err(Error::Corrupt);
    }
    match (word(&bytes[..8]), word(&bytes[8..])) {
        (0, 0) => Ok(None),
        (0, _) | (_, 0) => Err(Error::Corrupt),
        (offset, generation) => Ok(Some(Handle { offset, generation })),
    }
}

fn put_link(bytes: &mut [u8], id: Link) {
    if let Some(id) = id {
        bytes[..8].copy_from_slice(&id.offset.to_le_bytes());
        bytes[8..].copy_from_slice(&id.generation.to_le_bytes());
    } else {
        bytes.fill(0);
    }
}

fn root(s: &Slab<'_>) -> Result<Link> {
    link(s.root())
}

struct Node {
    id: Handle,
    key: u64,
    value: u64,
    left: Link,
    right: Link,
    red: bool,
}

impl Node {
    fn read(s: &Slab<'_>, child: Link) -> Result<Self> {
        let id = child.ok_or(Error::Corrupt)?;
        let b = s.get(id).map_err(|_| Error::Corrupt)?;
        if b.len() != NODE || b[48] > 1 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            id,
            key: word(&b[..8]),
            value: word(&b[8..16]),
            left: link(&b[16..32])?,
            right: link(&b[32..48])?,
            red: b[48] != 0,
        })
    }

    fn save(self, s: &mut Slab<'_>) -> Result<Link> {
        let b = s.get_mut(self.id).map_err(|_| Error::Corrupt)?;
        if b.len() != NODE {
            return Err(Error::Corrupt);
        }
        b[..8].copy_from_slice(&self.key.to_le_bytes());
        b[8..16].copy_from_slice(&self.value.to_le_bytes());
        put_link(&mut b[16..32], self.left);
        put_link(&mut b[32..48], self.right);
        b[48] = u8::from(self.red);
        Ok(Some(self.id))
    }

    fn rotate_left(mut self, s: &mut Slab<'_>) -> Result<Self> {
        let mut pivot = Self::read(s, self.right)?;
        self.right = pivot.left;
        pivot.red = self.red;
        self.red = true;
        pivot.left = self.save(s)?;
        Ok(pivot)
    }

    fn rotate_right(mut self, s: &mut Slab<'_>) -> Result<Self> {
        let mut pivot = Self::read(s, self.left)?;
        self.left = pivot.right;
        pivot.red = self.red;
        self.red = true;
        pivot.right = self.save(s)?;
        Ok(pivot)
    }

    fn flip(&mut self, s: &mut Slab<'_>) -> Result<()> {
        self.red = !self.red;
        for child in [self.left, self.right] {
            let mut n = Self::read(s, child)?;
            n.red = !n.red;
            n.save(s)?;
        }
        Ok(())
    }

    fn balance(mut self, s: &mut Slab<'_>) -> Result<Self> {
        if red(s, self.right)? && !red(s, self.left)? {
            self = self.rotate_left(s)?;
        }
        if red(s, self.left)? && left_red(s, self.left)? {
            self = self.rotate_right(s)?;
        }
        if red(s, self.left)? && red(s, self.right)? {
            self.flip(s)?;
        }
        Ok(self)
    }
}

fn red(s: &Slab<'_>, id: Link) -> Result<bool> {
    Ok(id.is_some() && Node::read(s, id)?.red)
}

fn left_red(s: &Slab<'_>, id: Link) -> Result<bool> {
    Ok(id.is_some() && red(s, Node::read(s, id)?.left)?)
}

fn seek(s: &Slab<'_>, mut id: Link, key: u64) -> Result<Option<(u64, u64)>> {
    let mut candidate = None;
    for _ in 0..HEIGHT {
        if id.is_none() {
            return Ok(candidate);
        }
        let n = Node::read(s, id)?;
        match key.cmp(&n.key) {
            Ordering::Equal => return Ok(Some((n.key, n.value))),
            Ordering::Less => {
                candidate = Some((n.key, n.value));
                id = n.left;
            }
            Ordering::Greater => id = n.right,
        }
    }
    Err(Error::Corrupt)
}

pub(super) fn lower_bound(s: &Slab<'_>, key: u64) -> Result<Option<(u64, u64)>> {
    seek(s, root(s)?, key)
}

pub(super) fn get(s: &Slab<'_>, key: u64) -> Result<Option<u64>> {
    Ok(lower_bound(s, key)?
        .filter(|&(k, _)| k == key)
        .map(|(_, v)| v))
}

fn publish(s: &mut Slab<'_>, node: Option<Node>) -> Result<()> {
    let id = if let Some(mut node) = node {
        node.red = false;
        node.save(s)?
    } else {
        None
    };
    put_link(s.root_mut(), id);
    Ok(())
}

fn put(
    s: &mut Slab<'_>,
    id: Link,
    key: u64,
    value: u64,
    depth: usize,
) -> Result<(Node, Option<u64>)> {
    if depth >= HEIGHT {
        return Err(Error::Corrupt);
    }
    // No ancestor is written until the only allocation succeeds. Replacing a
    // value never needs additional space, including when the slab is full.
    if id.is_none() {
        return Ok((
            Node {
                id: s.alloc(NODE)?,
                key,
                value,
                left: None,
                right: None,
                red: true,
            },
            None,
        ));
    }
    let mut n = Node::read(s, id)?;
    let child = match key.cmp(&n.key) {
        Ordering::Equal => {
            let old = std::mem::replace(&mut n.value, value);
            return Ok((n, Some(old)));
        }
        Ordering::Less => &mut n.left,
        Ordering::Greater => &mut n.right,
    };
    let (node, old) = put(s, *child, key, value, depth + 1)?;
    *child = node.save(s)?;
    Ok((n.balance(s)?, old))
}

pub(super) fn insert(s: &mut Slab<'_>, key: u64, value: u64) -> Result<Option<u64>> {
    let (node, old) = put(s, root(s)?, key, value, 0)?;
    publish(s, Some(node))?;
    Ok(old)
}

// Before descending, move a red link into an all-black child to avoid
// deleting a black leaf. Restore the left-leaning representation on return.
fn delete(s: &mut Slab<'_>, mut n: Node, mut key: u64, depth: usize) -> Result<Option<Node>> {
    if depth >= HEIGHT {
        return Err(Error::Corrupt);
    }
    let branch = if key < n.key {
        if !red(s, n.left)? && !left_red(s, n.left)? {
            n.flip(s)?;
            if left_red(s, n.right)? {
                n.right = Node::read(s, n.right)?.rotate_right(s)?.save(s)?;
                n = n.rotate_left(s)?;
                n.flip(s)?;
            }
        }
        &mut n.left
    } else {
        if red(s, n.left)? {
            n = n.rotate_right(s)?;
        }
        if key == n.key && n.right.is_none() {
            if n.left.is_some() || !n.red {
                return Err(Error::Corrupt);
            }
            s.free(n.id).map_err(|_| Error::Corrupt)?;
            return Ok(None);
        }
        if !red(s, n.right)? && !left_red(s, n.right)? {
            n.flip(s)?;
            if left_red(s, n.left)? {
                n = n.rotate_right(s)?;
                n.flip(s)?;
            }
        }
        if key == n.key {
            (n.key, n.value) = seek(s, n.right, 0)?.ok_or(Error::Corrupt)?;
            key = n.key;
        }
        &mut n.right
    };
    let child = Node::read(s, *branch)?;
    *branch = match delete(s, child, key, depth + 1)? {
        Some(child) => child.save(s)?,
        None => None,
    };
    Ok(Some(n.balance(s)?))
}

pub(super) fn remove(s: &mut Slab<'_>, key: u64) -> Result<Option<u64>> {
    // The top-down algorithm needs a known-present key before it can rotate.
    let Some(value) = get(s, key)? else {
        return Ok(None);
    };
    let mut node = Node::read(s, root(s)?)?;
    if !red(s, node.left)? && !red(s, node.right)? {
        node.red = true;
    }
    let next = delete(s, node, key, 0)?;
    publish(s, next)?;
    Ok(Some(value))
}

pub(super) fn validate(s: &Slab<'_>) -> Result<()> {
    // A strict, shrinking key interval excludes cycles and shared subtrees.
    // Requiring exactly live() reachable nodes also catches orphan allocations.
    fn walk(
        s: &Slab<'_>,
        id: Link,
        low: Option<u64>,
        high: Option<u64>,
        allow_red: bool,
        depth: usize,
        remaining: &mut usize,
    ) -> Result<usize> {
        if id.is_none() {
            return Ok(0);
        }
        if depth >= HEIGHT || *remaining == 0 {
            return Err(Error::Corrupt);
        }
        *remaining -= 1;
        let n = Node::read(s, id)?;
        if (!allow_red && n.red)
            || low.is_some_and(|k| k >= n.key)
            || high.is_some_and(|k| k <= n.key)
        {
            return Err(Error::Corrupt);
        }
        let left = walk(s, n.left, low, Some(n.key), !n.red, depth + 1, remaining)?;
        let right = walk(s, n.right, Some(n.key), high, false, depth + 1, remaining)?;
        if left != right {
            return Err(Error::Corrupt);
        }
        Ok(left + usize::from(!n.red))
    }
    let mut remaining = s.live()?;
    walk(s, root(s)?, None, None, false, 0, &mut remaining)?;
    if remaining != 0 {
        return Err(Error::Corrupt);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::slab::initialize;
    use std::collections::BTreeMap;

    fn tree(bytes: &mut [u8]) -> Slab<'_> {
        initialize(bytes, ROOT, 111).unwrap();
        Slab::open(bytes, ROOT).unwrap()
    }

    #[test]
    fn empty_extremes_overwrite_and_lower_bound() {
        let mut bytes = vec![0; 32 * 1024];
        let mut s = tree(&mut bytes);
        assert_eq!(lower_bound(&s, 0).unwrap(), None);
        assert_eq!(remove(&mut s, 0).unwrap(), None);
        for (key, value) in [(0, 1), (9, 4), (u64::MAX, 2)] {
            assert_eq!(insert(&mut s, key, value).unwrap(), None);
        }
        assert_eq!(insert(&mut s, 9, 7).unwrap(), Some(4));
        assert_eq!(s.live().unwrap(), 3);
        assert_eq!(get(&s, 0).unwrap(), Some(1));
        assert_eq!(get(&s, 8).unwrap(), None);
        assert_eq!(lower_bound(&s, 1).unwrap(), Some((9, 7)));
        assert_eq!(lower_bound(&s, 9).unwrap(), Some((9, 7)));
        assert_eq!(lower_bound(&s, 10).unwrap(), Some((u64::MAX, 2)));
        assert_eq!(remove(&mut s, u64::MAX).unwrap(), Some(2));
        assert_eq!(lower_bound(&s, 10).unwrap(), None);
        validate(&s).unwrap();
    }

    #[test]
    fn full_does_not_mutate_existing_tree_and_delete_returns_capacity() {
        let mut bytes = vec![0; 32 * 1024];
        let mut s = tree(&mut bytes);
        let mut next = 0;
        loop {
            match insert(&mut s, next, next + 1) {
                Ok(None) => next += 1,
                Err(Error::Full) => break,
                other => panic!("unexpected insert: {other:?}"),
            }
            assert!(next <= 1024);
        }
        validate(&s).unwrap();
        assert!(next > 0);
        for key in 0..next {
            assert_eq!(get(&s, key).unwrap(), Some(key + 1));
        }
        assert_eq!(insert(&mut s, 0, 42).unwrap(), Some(1));
        assert_eq!(remove(&mut s, 0).unwrap(), Some(42));
        assert_eq!(insert(&mut s, next, 3).unwrap(), None);
        validate(&s).unwrap();
    }

    #[test]
    fn rotations_and_deletion_match_ordered_map() {
        let mut bytes = vec![0; 32 * 1024];
        let mut s = tree(&mut bytes);
        let mut expected = BTreeMap::new();
        let mut x = 0x7274_7265_656d_6170_u64;
        for step in 0..4096 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let k = x % 129;
            if x & 1 == 0 {
                assert_eq!(insert(&mut s, k, step).unwrap(), expected.insert(k, step));
            } else {
                assert_eq!(remove(&mut s, k).unwrap(), expected.remove(&k));
            }
            let next = expected.range(k..).next().map(|(&k, &v)| (k, v));
            assert_eq!(lower_bound(&s, k).unwrap(), next);
            validate(&s).unwrap();
        }
        while let Some((k, v)) = expected.pop_last() {
            assert_eq!(remove(&mut s, k).unwrap(), Some(v));
            validate(&s).unwrap();
        }
        assert_eq!(s.live().unwrap(), 0);
    }

    #[test]
    fn relocated_tree_rejects_black_height_and_right_leaning_violations() {
        let mut bytes = vec![0; 32 * 1024];
        let mut s = tree(&mut bytes);
        for key in [1, 2, 3] {
            insert(&mut s, key, key).unwrap();
        }
        let mut moved = bytes.clone();
        let mut s = Slab::open(&mut moved, ROOT).unwrap();
        validate(&s).unwrap();
        assert_eq!(lower_bound(&s, 2).unwrap(), Some((2, 2)));
        let n = Node::read(&s, root(&s).unwrap()).unwrap();
        // Recoloring one child changes black height, recoloring both restores
        // equal black heights but leaves a forbidden right-leaning red link.
        for child in [n.left, n.right] {
            s.get_mut(child.unwrap()).unwrap()[48] = 1;
            assert!(matches!(validate(&s), Err(Error::Corrupt)));
        }
    }

    #[test]
    fn reject_invalid_color_order_cycles_stale_links_and_unreachable_nodes() {
        let mut bytes = vec![0; 32 * 1024];
        let mut s = tree(&mut bytes);
        for key in [2, 1, 3] {
            insert(&mut s, key, 0).unwrap();
        }
        let id = root(&s).unwrap().unwrap();
        let original = s.get(id).unwrap().to_vec();
        for color in [1, 2] {
            s.get_mut(id).unwrap()[48] = color;
            assert!(matches!(validate(&s), Err(Error::Corrupt)));
        }
        let root_bytes = s.root().to_vec();
        s.get_mut(id).unwrap().copy_from_slice(&original);
        s.get_mut(id).unwrap()[..8].copy_from_slice(&0u64.to_le_bytes());
        assert!(matches!(validate(&s), Err(Error::Corrupt)));
        s.get_mut(id).unwrap().copy_from_slice(&original);
        s.get_mut(id).unwrap()[16..32].copy_from_slice(&root_bytes);
        assert!(matches!(validate(&s), Err(Error::Corrupt)));
        assert!(matches!(get(&s, 0), Err(Error::Corrupt)));
        s.get_mut(id).unwrap().copy_from_slice(&original);
        s.root_mut().fill(0);
        assert!(matches!(validate(&s), Err(Error::Corrupt)));
        s.root_mut().copy_from_slice(&root_bytes);
        s.free(id).unwrap();
        assert!(matches!(validate(&s), Err(Error::Corrupt)));
    }
}
