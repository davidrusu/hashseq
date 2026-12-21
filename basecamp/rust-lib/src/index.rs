//! What the hub keeps about a space's objects so as not to walk them all: the diff since they were
//! last looked at, what waits on ops not here, the digest and the artifacts not held. Only the
//! objects touched since are read (`HashWeb::take_touched`).

use std::collections::HashMap;

use hashseq::hashweb::{DeltaGroup, HashWebClock};
use hashseq::{Clock, HashNode, HashWeb, Id};

use crate::sync;

/// The most ops kept for others they build on. A lost frame leaves a few, a join cut short some
/// thousands; more is a peer's junk, or a sync the next exchange does over.
#[cfg(not(test))]
pub(crate) const MAX_WAITING: usize = 100_000;
#[cfg(test)]
pub(crate) const MAX_WAITING: usize = 1_000;

pub(crate) struct Index {
    /// Each object as last looked at.
    known: HashWebClock,
    /// Ops found since that were not a peer's: authored here, not yet drained.
    authored: Vec<DeltaGroup>,
    waiting: HashMap<Id, usize>,
    waiting_total: usize,
    digest: Option<Vec<u8>>,
    /// Artifacts named and maybe not held, with an object naming each. None until asked for:
    /// that first time reads the whole space.
    lacking: Option<HashMap<Id, Id>>,
}

impl Index {
    pub(crate) fn new(web: &mut HashWeb) -> Self {
        web.take_touched();
        let waiting: HashMap<Id, usize> =
            web.objects().map(|o| (*o, web.waiting_in(o))).filter(|(_, n)| *n > 0).collect();
        Index {
            known: web.clock(),
            authored: Vec::new(),
            waiting_total: waiting.values().sum(),
            waiting,
            digest: None,
            lacking: None,
        }
    }

    /// Reads what changed; the ops new since the last time.
    fn read(&mut self, web: &mut HashWeb) -> Vec<DeltaGroup> {
        let empty = Clock::default();
        let mut groups = Vec::new();
        for obj in web.take_touched() {
            let n = web.waiting_in(&obj);
            let before = if n == 0 { self.waiting.remove(&obj) } else { self.waiting.insert(obj, n) };
            self.waiting_total = self.waiting_total + n - before.unwrap_or(0);
            let Some(group) = web.delta_of(&obj, self.known.obj(&obj).unwrap_or(&empty)) else { continue };
            self.known.set(obj, web.clock_of(&obj).expect("it has a delta"));
            self.digest = None;
            if let Some(lacking) = &mut self.lacking {
                for id in group.2.iter().flat_map(HashNode::value_refs) {
                    if sync::lacks(web, &obj, id) {
                        lacking.insert(*id, obj);
                    }
                }
            }
            groups.push((obj, group));
        }
        groups.sort_by_key(|(obj, _)| *obj);
        groups.into_iter().map(|(_, g)| g).collect()
    }

    /// Notes what was authored here.
    pub(crate) fn note_authored(&mut self, web: &mut HashWeb) {
        let groups = self.read(web);
        self.authored.extend(groups);
    }

    /// Notes what a peer's frame brought: no diff of ours carries it.
    pub(crate) fn note_heard(&mut self, web: &mut HashWeb) {
        self.read(web);
    }

    /// What was authored since the last call.
    pub(crate) fn take_authored(&mut self, web: &mut HashWeb) -> Vec<DeltaGroup> {
        self.note_authored(web);
        std::mem::take(&mut self.authored)
    }

    /// Ops held for others they build on.
    pub(crate) fn waiting(&self) -> usize {
        self.waiting_total
    }

    /// Past `MAX_WAITING`, lets go of those of the objects that hold the most, down to half: junk
    /// for one object costs no other its own.
    pub(crate) fn bound_waiting(&mut self, web: &mut HashWeb) {
        if self.waiting_total <= MAX_WAITING {
            return;
        }
        let mut most: Vec<(usize, Id)> = self.waiting.iter().map(|(o, n)| (*n, *o)).collect();
        most.sort_unstable();
        let mut left = self.waiting_total;
        while let Some((n, obj)) = most.pop().filter(|_| left > MAX_WAITING / 2) {
            web.forget_waiting(&obj);
            left -= n;
        }
        self.read(web);
    }

    /// `sync::digest_frame`, made again only after a change. The caller has noted those.
    pub(crate) fn digest(&mut self, web: &HashWeb) -> Vec<u8> {
        self.digest.get_or_insert_with(|| sync::digest_frame(web)).clone()
    }

    /// The artifacts this store's ops name and it does not hold, but for those to `skip`, as
    /// (object, id), at most `max`.
    pub(crate) fn lacking(&mut self, web: &HashWeb, skip: impl Fn(&Id) -> bool, max: usize) -> Vec<(Id, Id)> {
        let lacking = self.lacking.get_or_insert_with(|| {
            sync::missing_artifacts(web, |_| false, usize::MAX).into_iter().map(|(obj, id)| (id, obj)).collect()
        });
        lacking.retain(|id, obj| sync::lacks(web, obj, id));
        lacking.iter().filter(|(id, _)| !skip(id)).map(|(id, obj)| (*obj, *id)).take(max).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{kb_edit, space};
    use hashseq::value::Value;

    /// What the index says against what reading the whole store says.
    fn check(sp: &mut space::SpaceState, sent: &HashWebClock) {
        let mut slow = sp.web.deltas_for(sent);
        let mut fast = sp.index.take_authored(&mut sp.web);
        slow.sort_by_key(|g| g.1);
        fast.sort_by_key(|g| g.1);
        assert_eq!(fast, slow);
        assert_eq!(sp.index.digest(&sp.web), sync::digest_frame(&sp.web));
        let waiting: usize = sp.web.objects().map(|o| sp.web.waiting_in(o)).sum();
        assert_eq!(sp.index.waiting(), waiting);
        let mut lacking: Vec<Id> = sp.index.lacking(&sp.web, |_| false, usize::MAX).into_iter().map(|(_, id)| id).collect();
        let mut all: Vec<Id> = sync::missing_artifacts(&sp.web, |_| false, usize::MAX).into_iter().map(|(_, id)| id).collect();
        lacking.sort();
        all.sort();
        assert_eq!(lacking, all);
    }

    #[test]
    fn it_says_what_reading_everything_says() {
        let mut a = space::in_memory();
        let mut b = space::in_memory();
        let page = kb_edit::create_page(&mut a, None).unwrap();
        let mut last = kb_edit::append_block(&mut a, &page).unwrap().block;
        check(&mut a, &HashWebClock::new());
        for i in 0..60usize {
            let sent = a.web.clock();
            match i % 6 {
                0 => last = kb_edit::append_block(&mut a, &page).unwrap().block,
                1 => kb_edit::edit(&mut a, &last, 0, 0, "some text here").unwrap(),
                2 => kb_edit::mark_range(&mut a, &last, 1, 6, &format!("a mark kind of this very name, number {i}, long"), "on").unwrap(),
                3 => drop(kb_edit::split_block(&mut a, &page, &last, 4).map(|f| last = f.block)),
                4 => kb_edit::edit(&mut a, &last, 0, 3, "").unwrap(),
                _ => {
                    let mut png = vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, i as u8];
                    png.resize(3000, i as u8);
                    kb_edit::insert_image(&mut a, &page, &last, &Value::Bytes(png)).unwrap();
                }
            }
            let groups = a.web.deltas_for(&sent);
            check(&mut a, &sent);
            // Every third frame is lost, and pictures travel apart (inline up to 1/8 of the cap).
            for (n, frame) in sync::delta_frames(&a.web, &groups, 4096).into_iter().enumerate() {
                if (i + n) % 3 != 0 {
                    space::merge_frame(&mut b, &frame, 4096).unwrap();
                }
                let heard = b.web.clock();
                check(&mut b, &heard);
            }
        }
        assert!(b.index.waiting() > 0);
        for (_, id) in b.index.lacking(&b.web, |_| false, usize::MAX) {
            if let Some(bytes) = a.web.artifact_bytes(&id).cloned() {
                space::merge_frame(&mut b, &space::artifact_frame(&bytes), 4096).unwrap();
            }
        }
        let heard = b.web.clock();
        check(&mut b, &heard);
    }

    #[test]
    fn ops_that_wait_for_nothing_are_let_go() {
        let mut sp = space::in_memory();
        let page = kb_edit::create_page(&mut sp, None).unwrap();
        let far = |n: usize| {
            let mut id = [9; 32];
            id[..8].copy_from_slice(&n.to_le_bytes());
            Id(id)
        };
        // A few for one object, then a flood for another.
        let junk = |origin: u8, from: usize, n: usize| {
            let nodes = (from..from + n)
                .map(|i| hashseq::hash_node::HashNode { pins: [far(i)].into(), op: hashseq::Op::Remove(far(i + 1_000_000)) })
                .collect::<Vec<_>>();
            hashseq::encoding::encode_delta(|_| None, &[], &[(hashseq::value::KIND_SEQ, Id([origin; 32]), nodes)])
        };
        space::merge_frame(&mut sp, &junk(1, 0, 5), usize::MAX).unwrap();
        for i in 0..40 {
            space::merge_frame(&mut sp, &junk(2, 1000 + i * 100, 100), usize::MAX).unwrap();
            assert!(sp.index.waiting() <= MAX_WAITING);
        }
        assert_eq!(sp.web.waiting_in(&hashseq::object_id(hashseq::value::KIND_SEQ, &Id([1; 32]))), 5);
        assert!(crate::kb::page_blocks(&sp.web, &page).is_ok());
    }
}
