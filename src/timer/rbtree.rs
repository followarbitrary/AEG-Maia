//! Intrusive red-black deadline index. Every link is a stable event ID.
//! Rotations/transplants only change links: payloads and identities never move
//! between events, and reset reuses the same embedded links without allocation.

use super::{DispatchBudget, Instant, READY, TimingWheel};

#[derive(Default, Clone, Copy)]
pub(super) struct Links {
    pub(super) parent: Option<u64>,
    pub(super) left: Option<u64>,
    pub(super) right: Option<u64>,
    pub(super) red: bool,
    pub(super) linked: bool,
}

impl TimingWheel {
    fn parent(&self, id: u64) -> Option<u64> {
        self.entries[&id].rb.parent
    }
    fn left(&self, id: Option<u64>) -> Option<u64> {
        id.and_then(|id| self.entries[&id].rb.left)
    }
    fn right(&self, id: Option<u64>) -> Option<u64> {
        id.and_then(|id| self.entries[&id].rb.right)
    }
    fn red(&self, id: Option<u64>) -> bool {
        id.is_some_and(|id| self.entries[&id].rb.red)
    }
    fn set_red(&mut self, id: Option<u64>, red: bool) {
        if let Some(id) = id {
            self.entries.get_mut(&id).unwrap().rb.red = red;
        }
    }
    fn tree_min(&self, mut id: u64) -> u64 {
        while let Some(left) = self.left(Some(id)) {
            id = left;
        }
        id
    }

    fn rotate_left(&mut self, x: u64) {
        let y = self.right(Some(x)).unwrap();
        let middle = self.left(Some(y));
        self.entries.get_mut(&x).unwrap().rb.right = middle;
        if let Some(middle) = middle {
            self.entries.get_mut(&middle).unwrap().rb.parent = Some(x);
        }
        let parent = self.parent(x);
        self.entries.get_mut(&y).unwrap().rb.parent = parent;
        if let Some(parent) = parent {
            if self.left(Some(parent)) == Some(x) {
                self.entries.get_mut(&parent).unwrap().rb.left = Some(y);
            } else {
                self.entries.get_mut(&parent).unwrap().rb.right = Some(y);
            }
        } else {
            self.root = Some(y);
        }
        self.entries.get_mut(&y).unwrap().rb.left = Some(x);
        self.entries.get_mut(&x).unwrap().rb.parent = Some(y);
    }

    fn rotate_right(&mut self, x: u64) {
        let y = self.left(Some(x)).unwrap();
        let middle = self.right(Some(y));
        self.entries.get_mut(&x).unwrap().rb.left = middle;
        if let Some(middle) = middle {
            self.entries.get_mut(&middle).unwrap().rb.parent = Some(x);
        }
        let parent = self.parent(x);
        self.entries.get_mut(&y).unwrap().rb.parent = parent;
        if let Some(parent) = parent {
            if self.left(Some(parent)) == Some(x) {
                self.entries.get_mut(&parent).unwrap().rb.left = Some(y);
            } else {
                self.entries.get_mut(&parent).unwrap().rb.right = Some(y);
            }
        } else {
            self.root = Some(y);
        }
        self.entries.get_mut(&y).unwrap().rb.right = Some(x);
        self.entries.get_mut(&x).unwrap().rb.parent = Some(y);
    }

    pub(super) fn rb_insert(&mut self, id: u64) {
        let key = (self.entries[&id].deadline, id);
        let mut parent = None;
        let mut current = self.root;
        while let Some(node) = current {
            parent = current;
            current = if key < (self.entries[&node].deadline, node) {
                self.left(current)
            } else {
                self.right(current)
            };
        }
        {
            let entry = self.entries.get_mut(&id).unwrap();
            entry.bucket = READY + 1;
            entry.previous = None;
            entry.next = None;
            entry.rb = Links {
                parent,
                red: true,
                linked: true,
                ..Links::default()
            };
        }
        if let Some(parent) = parent {
            if key < (self.entries[&parent].deadline, parent) {
                self.entries.get_mut(&parent).unwrap().rb.left = Some(id);
            } else {
                self.entries.get_mut(&parent).unwrap().rb.right = Some(id);
            }
        } else {
            self.root = Some(id);
        }
        if self
            .minimum
            .is_none_or(|min| key < (self.entries[&min].deadline, min))
        {
            self.minimum = Some(id);
        }
        let mut node = id;
        while let Some(parent) = self.parent(node).filter(|&parent| self.red(Some(parent))) {
            let grand = self.parent(parent).unwrap();
            if self.left(Some(grand)) == Some(parent) {
                let uncle = self.right(Some(grand));
                if self.red(uncle) {
                    self.set_red(Some(parent), false);
                    self.set_red(uncle, false);
                    self.set_red(Some(grand), true);
                    node = grand;
                } else {
                    if self.right(Some(parent)) == Some(node) {
                        node = parent;
                        self.rotate_left(node);
                    }
                    let parent = self.parent(node).unwrap();
                    let grand = self.parent(parent).unwrap();
                    self.set_red(Some(parent), false);
                    self.set_red(Some(grand), true);
                    self.rotate_right(grand);
                }
            } else {
                let uncle = self.left(Some(grand));
                if self.red(uncle) {
                    self.set_red(Some(parent), false);
                    self.set_red(uncle, false);
                    self.set_red(Some(grand), true);
                    node = grand;
                } else {
                    if self.left(Some(parent)) == Some(node) {
                        node = parent;
                        self.rotate_right(node);
                    }
                    let parent = self.parent(node).unwrap();
                    let grand = self.parent(parent).unwrap();
                    self.set_red(Some(parent), false);
                    self.set_red(Some(grand), true);
                    self.rotate_left(grand);
                }
            }
        }
        self.set_red(self.root, false);
    }

    fn transplant(&mut self, old: u64, new: Option<u64>) {
        let parent = self.parent(old);
        if let Some(parent) = parent {
            if self.left(Some(parent)) == Some(old) {
                self.entries.get_mut(&parent).unwrap().rb.left = new;
            } else {
                self.entries.get_mut(&parent).unwrap().rb.right = new;
            }
        } else {
            self.root = new;
        }
        if let Some(new) = new {
            self.entries.get_mut(&new).unwrap().rb.parent = parent;
        }
    }

    pub(super) fn rb_remove(&mut self, id: u64) {
        debug_assert!(self.entries[&id].rb.linked);
        let was_minimum = self.minimum == Some(id);
        let mut removed_red = self.red(Some(id));
        let (child, parent);
        if self.left(Some(id)).is_none() {
            child = self.right(Some(id));
            parent = self.parent(id);
            self.transplant(id, child);
        } else if self.right(Some(id)).is_none() {
            child = self.left(Some(id));
            parent = self.parent(id);
            self.transplant(id, child);
        } else {
            // Move the successor INDEX into this position, never swap event
            // payloads: foreign IDs must keep their own callbacks and intervals.
            let successor = self.tree_min(self.right(Some(id)).unwrap());
            removed_red = self.red(Some(successor));
            child = self.right(Some(successor));
            if self.parent(successor) == Some(id) {
                parent = Some(successor);
            } else {
                parent = self.parent(successor);
                self.transplant(successor, child);
                let right = self.right(Some(id));
                self.entries.get_mut(&successor).unwrap().rb.right = right;
                self.entries.get_mut(&right.unwrap()).unwrap().rb.parent = Some(successor);
            }
            self.transplant(id, Some(successor));
            let left = self.left(Some(id));
            let red = self.red(Some(id));
            {
                let links = &mut self.entries.get_mut(&successor).unwrap().rb;
                links.left = left;
                links.red = red;
            }
            self.entries.get_mut(&left.unwrap()).unwrap().rb.parent = Some(successor);
            if let Some(child) = child {
                self.entries.get_mut(&child).unwrap().rb.parent = parent;
            }
        }
        self.entries.get_mut(&id).unwrap().rb = Links::default();
        if !removed_red {
            self.remove_fixup(child, parent);
        }
        if was_minimum {
            self.minimum = self.root.map(|root| self.tree_min(root));
        }
    }

    fn remove_fixup(&mut self, mut node: Option<u64>, mut parent: Option<u64>) {
        while node != self.root && !self.red(node) {
            let Some(p) = parent else {
                break;
            };
            if self.left(Some(p)) == node {
                let mut sibling = self.right(Some(p));
                if self.red(sibling) {
                    self.set_red(sibling, false);
                    self.set_red(Some(p), true);
                    self.rotate_left(p);
                    sibling = self.right(Some(p));
                }
                if !self.red(self.left(sibling)) && !self.red(self.right(sibling)) {
                    self.set_red(sibling, true);
                    node = Some(p);
                    parent = self.parent(p);
                } else {
                    if !self.red(self.right(sibling)) {
                        self.set_red(self.left(sibling), false);
                        self.set_red(sibling, true);
                        self.rotate_right(sibling.unwrap());
                        sibling = self.right(Some(p));
                    }
                    self.set_red(sibling, self.red(Some(p)));
                    self.set_red(Some(p), false);
                    self.set_red(self.right(sibling), false);
                    self.rotate_left(p);
                    node = self.root;
                    parent = None;
                }
            } else {
                let mut sibling = self.left(Some(p));
                if self.red(sibling) {
                    self.set_red(sibling, false);
                    self.set_red(Some(p), true);
                    self.rotate_right(p);
                    sibling = self.left(Some(p));
                }
                if !self.red(self.right(sibling)) && !self.red(self.left(sibling)) {
                    self.set_red(sibling, true);
                    node = Some(p);
                    parent = self.parent(p);
                } else {
                    if !self.red(self.left(sibling)) {
                        self.set_red(self.right(sibling), false);
                        self.set_red(sibling, true);
                        self.rotate_left(sibling.unwrap());
                        sibling = self.left(Some(p));
                    }
                    self.set_red(sibling, self.red(Some(p)));
                    self.set_red(Some(p), false);
                    self.set_red(self.left(sibling), false);
                    self.rotate_right(p);
                    node = self.root;
                    parent = None;
                }
            }
        }
        self.set_red(node, false);
    }

    pub(super) fn rb_advance(&mut self, budget: DispatchBudget, started: Instant) -> usize {
        let mut moved = 0;
        while let Some(id) = self.minimum {
            let deadline = self.entries[&id].deadline;
            if deadline > self.observed {
                break;
            }
            if moved >= budget.max_maintenance || started.elapsed() >= budget.max_duration {
                return moved;
            }
            self.cursor = deadline;
            self.rb_remove(id);
            self.link_bucket(id, READY, deadline);
            moved += 1;
        }
        self.cursor = self.observed;
        moved
    }
}
