//! Boxed LLRB reference for benchmarks, NOT the production intrusive RB backend.
//! Test-only ordered map: a genuine left-leaning red-black tree, not BTreeMap.
//! Top-down deletion follows the usual move-red-left/right LLRB algorithm.
#![cfg(test)]

use std::cmp::Ordering;

type Link<K, V> = Option<Box<Node<K, V>>>;

struct Node<K, V> {
    key: K,
    value: V,
    red: bool,
    left: Link<K, V>,
    right: Link<K, V>,
}

pub(crate) struct RbTree<K, V> {
    root: Link<K, V>,
    len: usize,
}

fn red<K, V>(node: &Link<K, V>) -> bool {
    node.as_ref().is_some_and(|node| node.red)
}

fn left_red<K, V>(node: &Link<K, V>) -> bool {
    node.as_ref().is_some_and(|node| red(&node.left))
}

fn rotate_left<K, V>(mut node: Box<Node<K, V>>) -> Box<Node<K, V>> {
    let mut right = node
        .right
        .take()
        .expect("rotate_left requires a right child");
    node.right = right.left.take();
    right.red = node.red;
    node.red = true;
    right.left = Some(node);
    right
}

fn rotate_right<K, V>(mut node: Box<Node<K, V>>) -> Box<Node<K, V>> {
    let mut left = node
        .left
        .take()
        .expect("rotate_right requires a left child");
    node.left = left.right.take();
    left.red = node.red;
    node.red = true;
    left.right = Some(node);
    left
}

fn flip_colors<K, V>(node: &mut Node<K, V>) {
    node.red = !node.red;
    if let Some(left) = node.left.as_mut() {
        left.red = !left.red;
    }
    if let Some(right) = node.right.as_mut() {
        right.red = !right.red;
    }
}

fn fix_up<K, V>(mut node: Box<Node<K, V>>) -> Box<Node<K, V>> {
    if red(&node.right) {
        node = rotate_left(node);
    }
    if red(&node.left) && left_red(&node.left) {
        node = rotate_right(node);
    }
    if red(&node.left) && red(&node.right) {
        flip_colors(&mut node);
    }
    node
}

fn move_red_left<K, V>(mut node: Box<Node<K, V>>) -> Box<Node<K, V>> {
    flip_colors(&mut node);
    if left_red(&node.right) {
        node.right = node.right.take().map(rotate_right);
        node = rotate_left(node);
        flip_colors(&mut node);
    }
    node
}

fn move_red_right<K, V>(mut node: Box<Node<K, V>>) -> Box<Node<K, V>> {
    flip_colors(&mut node);
    if left_red(&node.left) {
        node = rotate_right(node);
        flip_colors(&mut node);
    }
    node
}

fn insert_node<K: Ord, V>(
    link: Link<K, V>,
    key: K,
    value: V,
    previous: &mut Option<V>,
) -> Box<Node<K, V>> {
    let Some(mut node) = link else {
        return Box::new(Node {
            key,
            value,
            red: true,
            left: None,
            right: None,
        });
    };
    match key.cmp(&node.key) {
        Ordering::Less => node.left = Some(insert_node(node.left.take(), key, value, previous)),
        Ordering::Greater => {
            node.right = Some(insert_node(node.right.take(), key, value, previous))
        }
        Ordering::Equal => *previous = Some(std::mem::replace(&mut node.value, value)),
    }
    if red(&node.right) && !red(&node.left) {
        node = rotate_left(node);
    }
    if red(&node.left) && left_red(&node.left) {
        node = rotate_right(node);
    }
    if red(&node.left) && red(&node.right) {
        flip_colors(&mut node);
    }
    node
}

fn pop_min<K, V>(mut node: Box<Node<K, V>>) -> (Link<K, V>, (K, V)) {
    if node.left.is_none() {
        return (node.right.take(), (node.key, node.value));
    }
    if !red(&node.left) && !left_red(&node.left) {
        node = move_red_left(node);
    }
    let (left, removed) = pop_min(node.left.take().unwrap());
    node.left = left;
    (Some(fix_up(node)), removed)
}

fn remove_node<K: Ord, V>(mut node: Box<Node<K, V>>, key: &K) -> (Link<K, V>, Option<V>) {
    let removed;
    if key < &node.key {
        if !red(&node.left) && !left_red(&node.left) {
            node = move_red_left(node);
        }
        let (left, value) = remove_node(node.left.take().unwrap(), key);
        node.left = left;
        removed = value;
    } else {
        if red(&node.left) {
            node = rotate_right(node);
        }
        if key == &node.key && node.right.is_none() {
            return (node.left.take(), Some(node.value));
        }
        if !red(&node.right) && !left_red(&node.right) {
            node = move_red_right(node);
        }
        if key == &node.key {
            let (right, (next_key, next_value)) = pop_min(node.right.take().unwrap());
            node.right = right;
            node.key = next_key;
            removed = Some(std::mem::replace(&mut node.value, next_value));
        } else {
            let (right, value) = remove_node(node.right.take().unwrap(), key);
            node.right = right;
            removed = value;
        }
    }
    (Some(fix_up(node)), removed)
}

impl<K: Ord, V> RbTree<K, V> {
    pub(crate) fn new() -> Self {
        Self { root: None, len: 0 }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn first(&self) -> Option<(&K, &V)> {
        let mut node = self.root.as_ref()?;
        while let Some(left) = node.left.as_ref() {
            node = left;
        }
        Some((&node.key, &node.value))
    }

    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        let mut previous = None;
        self.root = Some(insert_node(self.root.take(), key, value, &mut previous));
        self.root.as_mut().unwrap().red = false;
        if previous.is_none() {
            self.len += 1;
        }
        previous
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        // Top-down deletion assumes existence. This preliminary O(log n) lookup
        // also makes missing-key removal a non-mutating operation.
        let mut current = self.root.as_ref();
        loop {
            let node = current?;
            match key.cmp(&node.key) {
                Ordering::Less => current = node.left.as_ref(),
                Ordering::Greater => current = node.right.as_ref(),
                Ordering::Equal => break,
            }
        }
        let mut root = self.root.take().unwrap();
        if !red(&root.left) && !red(&root.right) {
            root.red = true;
        }
        let (root, removed) = remove_node(root, key);
        self.root = root;
        if let Some(root) = self.root.as_mut() {
            root.red = false;
        }
        self.len -= 1;
        removed
    }

    pub(crate) fn pop_first(&mut self) -> Option<(K, V)> {
        let mut root = self.root.take()?;
        if !red(&root.left) && !red(&root.right) {
            root.red = true;
        }
        let (root, removed) = pop_min(root);
        self.root = root;
        if let Some(root) = self.root.as_mut() {
            root.red = false;
        }
        self.len -= 1;
        Some(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn check<K: Ord + std::fmt::Debug, V>(tree: &RbTree<K, V>) {
        fn walk<K: Ord + std::fmt::Debug, V>(
            link: &Link<K, V>,
            lower: Option<&K>,
            upper: Option<&K>,
            parent_red: bool,
        ) -> (usize, usize) {
            let Some(node) = link else { return (1, 0) };
            assert!(lower.is_none_or(|key| key < &node.key));
            assert!(upper.is_none_or(|key| &node.key < key));
            assert!(
                !red(&node.right),
                "right-leaning red link at {:?}",
                node.key
            );
            assert!(
                !(parent_red && node.red),
                "consecutive red links at {:?}",
                node.key
            );
            let (left_height, left_count) = walk(&node.left, lower, Some(&node.key), node.red);
            let (right_height, right_count) = walk(&node.right, Some(&node.key), upper, node.red);
            assert_eq!(
                left_height, right_height,
                "black height differs at {:?}",
                node.key
            );
            (
                left_height + usize::from(!node.red),
                left_count + right_count + 1,
            )
        }
        assert!(!red(&tree.root), "root must be black");
        assert_eq!(walk(&tree.root, None, None, false).1, tree.len());
    }

    #[test]
    fn ordered_insert_remove_and_pop_preserve_red_black_invariants() {
        for reverse in [false, true] {
            let mut tree = RbTree::new();
            for i in 0..1024 {
                let key = if reverse { 1023 - i } else { i };
                assert_eq!(tree.insert(key, key * 3), None);
                check(&tree);
            }
            for i in (0..1024).step_by(2) {
                assert_eq!(tree.remove(&i), Some(i * 3));
                assert_eq!(tree.remove(&i), None);
                check(&tree);
            }
            for i in (1..1024).step_by(2) {
                assert_eq!(tree.first(), Some((&i, &(i * 3))));
                assert_eq!(tree.pop_first(), Some((i, i * 3)));
                check(&tree);
            }
            assert_eq!(tree.pop_first(), None);
            assert_eq!(tree.first(), None);
        }
    }

    #[test]
    fn random_operations_match_btree_map_and_red_black_invariants() {
        for seed in [1_u64, 0x1234_5678_9abc_def0, u64::MAX] {
            let mut random = seed;
            let mut tree = RbTree::new();
            let mut reference = BTreeMap::new();
            for step in 0..30_000 {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let key = (random >> 8) % 512;
                match random % 5 {
                    0..=2 => assert_eq!(tree.insert(key, step), reference.insert(key, step)),
                    3 => assert_eq!(tree.remove(&key), reference.remove(&key)),
                    _ => assert_eq!(tree.pop_first(), reference.pop_first()),
                }
                assert_eq!(tree.first(), reference.first_key_value());
                assert_eq!(tree.len(), reference.len());
                check(&tree);
            }
            while !reference.is_empty() {
                assert_eq!(tree.pop_first(), reference.pop_first());
                check(&tree);
            }
        }
    }

    #[test]
    fn owned_non_copy_keys_and_replacement_work() {
        let mut tree = RbTree::new();
        assert_eq!(tree.insert("b".to_owned(), vec![1]), None);
        tree.insert("a".to_owned(), vec![2]);
        tree.insert("c".to_owned(), vec![3]);
        assert_eq!(tree.insert("b".to_owned(), vec![4]), Some(vec![1]));
        assert_eq!(tree.len(), 3);
        assert_eq!(tree.remove(&"b".to_owned()), Some(vec![4]));
        check(&tree);
        assert_eq!(tree.pop_first(), Some(("a".to_owned(), vec![2])));
        assert_eq!(tree.pop_first(), Some(("c".to_owned(), vec![3])));
        check(&tree);
    }
}
