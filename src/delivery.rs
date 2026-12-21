use std::collections::HashMap;

use rustc_hash::FxHashMap;

use crate::run::RemoveSpan;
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
    /// Remove spans waiting for the element they end at: what they remove is
    /// not known until it is here. Keyed like `orphaned`.
    pub(crate) held: HashMap<Id, Vec<RemoveSpan>>,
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

    /// Keep a span until its end arrives; whether it is new.
    pub(crate) fn hold(&mut self, span: RemoveSpan) -> bool {
        let waiting = self.held.entry(span.end).or_default();
        let new = !waiting.contains(&span);
        if new {
            waiting.push(span);
        }
        new
    }

    /// The spans that waited for `id`.
    pub(crate) fn release(&mut self, id: &Id) -> Vec<RemoveSpan> {
        if self.held.is_empty() {
            return Vec::new();
        }
        self.held.remove(id).unwrap_or_default()
    }

    pub fn orphans(&self) -> impl Iterator<Item = (&Id, &HashNode)> {
        self.orphaned.values().flatten()
    }

    /// Everything waiting: orphans, then held spans.
    pub(crate) fn into_waiting(
        self,
    ) -> (impl Iterator<Item = (Id, HashNode)>, impl Iterator<Item = RemoveSpan>) {
        (self.orphaned.into_values().flatten(), self.held.into_values().flatten())
    }
}
