use std::collections::HashMap;

use rustc_hash::FxHashMap;

use crate::{HashNode, Id};

#[derive(Debug, Clone, Default)]
pub struct Delivery {
    /// Ops waiting on a dependency, keyed by their canonical missing ref.
    /// Applying that id wakes exactly these waiters. Each bucket is
    /// keyed by node id (computed by us with BLAKE3, so Fx-safe) to ensure idempotency
    ///
    /// Outer keys are adversary-chosen bytes (an op can name any id as a
    /// dep), so the outer map stays a std `HashMap` for SipHash's HashDoS
    /// protection.
    pub(crate) orphaned: HashMap<Id, FxHashMap<Id, HashNode>>,
    /// Bundles that go by text of which an element is not here, waiting for that:
    /// which ops they hold is not known until then. Keyed like `orphaned`.
    pub(crate) held: HashMap<Id, Vec<Vec<u8>>>,
}

impl Delivery {
    pub(crate) fn orphan(&mut self, key: Id, id: Id, node: HashNode) -> bool {
        match self.orphaned.entry(key).or_default().entry(id) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(node);
                true
            }
            std::collections::hash_map::Entry::Occupied(_) => false,
        }
    }

    pub(crate) fn wake(&mut self, id: &Id, queue: &mut Vec<(Id, HashNode)>) {
        if !self.orphaned.is_empty()
            && let Some(waiting) = self.orphaned.remove(id)
        {
            queue.extend(waiting);
        }
    }

    /// Keep a bundle until `id` arrives; whether it is new.
    pub(crate) fn hold(&mut self, id: Id, bundle: &[u8]) -> bool {
        let waiting = self.held.entry(id).or_default();
        let new = !waiting.iter().any(|b| b == bundle);
        if new {
            waiting.push(bundle.to_vec());
        }
        new
    }

    /// The bundles that waited for `id`.
    pub(crate) fn release(&mut self, id: &Id) -> Vec<Vec<u8>> {
        if self.held.is_empty() {
            return Vec::new();
        }
        self.held.remove(id).unwrap_or_default()
    }

    /// How many ops wait. Of a held bundle that is not known: by its size, for who bounds this.
    pub fn waiting(&self) -> usize {
        self.orphans().count() + self.held.values().flatten().map(|b| 1 + b.len() / 256).sum::<usize>()
    }

    pub fn orphans(&self) -> impl Iterator<Item = (&Id, &HashNode)> {
        self.orphaned.values().flatten()
    }

    /// Everything waiting: orphans, then held bundles.
    pub(crate) fn into_waiting(
        self,
    ) -> (impl Iterator<Item = (Id, HashNode)>, impl Iterator<Item = Vec<u8>>) {
        (self.orphaned.into_values().flatten(), self.held.into_values().flatten())
    }
}
