//! The versions of blocks that views are looking at, so an edit means what its author saw.
//!
//! A view edits the text it last showed while peers' ops land here. Its positions count
//! characters in that text, not in ours, so applying them to the current text put typing in
//! the wrong place and deleted the wrong characters. hashseq's answer is the `Cursor`: an
//! anchor and the tips visible when it was placed, from which an insert lands where it was
//! meant to however the sequence has moved on.
//!
//! A `Version` is what every cursor in one text needs: the ids of its elements in order, and
//! its tips. The hub numbers the ones it hands out; an edit names the number it was made
//! against (`base`), and gets back the number of that version with the edit made: the text the
//! view shows now, which is not the current text when a peer has edited too. So a view types on
//! from its own last keystroke, and never waits for ours.
//!
//! Replica-local and in memory. A version that is no longer kept, or no `base`, means the
//! current text.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use hashseq::hash_node::Anchor;
use hashseq::hashseq::Loc;
use hashseq::{Cursor, EncodableOp, HashNode, HashSeq, Id, InternedId, Op};

/// Versions kept of one block: a view that shows an older one is that many foreign edits behind.
const KEEP: usize = 64;
/// Elements kept over all versions (8 bytes each); the blocks used longest ago go first.
const BUDGET: usize = 4 << 20;

/// One text of a block, as a view shows it.
pub(crate) struct Version {
    /// Handles into the sequence's id table, which only grows.
    elems: Vec<InternedId>,
    chars: Vec<char>,
    tips: BTreeSet<Id>,
}

impl Version {
    fn of(seq: &HashSeq) -> Self {
        let handle = |id: &Id| seq.interns.get(id).expect("a rendered element is interned");
        Version { elems: seq.iter_ids().map(handle).collect(), chars: seq.iter().collect(), tips: seq.tips() }
    }

    /// Elements before UTF-16 position `pos` (clamped; inside a surrogate pair floors).
    fn index(&self, pos: usize) -> usize {
        let mut units = 0;
        self.chars.iter().take_while(|c| { units += c.len_utf16(); units <= pos }).count()
    }
}

struct Block {
    versions: VecDeque<(u64, Arc<Version>)>,
    /// When it was last used, by `Seen::clock`.
    used: u64,
}

pub(crate) struct Seen {
    blocks: HashMap<Id, Block>,
    /// The last version number. Starts past any an earlier run of the hub gave out, so a view
    /// that outlived it names nothing rather than something else. Below 2^53: views keep it in
    /// a double.
    last: u64,
    clock: u64,
    kept: usize,
}

impl Seen {
    pub(crate) fn new() -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        Seen { blocks: HashMap::new(), last: (now & ((1 << 43) - 1)) << 10, clock: 0, kept: 0 }
    }

    fn get(&mut self, obj: &Id, number: u64) -> Option<Arc<Version>> {
        self.clock += 1;
        let b = self.blocks.get_mut(obj)?;
        b.used = self.clock;
        b.versions.iter().rev().find(|(n, _)| *n == number).map(|(_, v)| Arc::clone(v))
    }

    fn keep(&mut self, obj: Id, v: Version) -> u64 {
        self.last += 1;
        self.clock += 1;
        self.kept += v.elems.len();
        let b = self.blocks.entry(obj).or_insert_with(|| Block { versions: VecDeque::new(), used: 0 });
        b.used = self.clock;
        b.versions.push_back((self.last, Arc::new(v)));
        if b.versions.len() > KEEP
            && let Some((_, old)) = b.versions.pop_front()
        {
            self.kept -= old.elems.len();
        }
        while self.kept > BUDGET && self.blocks.len() > 1 {
            let oldest = self.blocks.iter().filter(|(o, _)| **o != obj).min_by_key(|(_, b)| b.used).map(|(o, _)| *o);
            let Some(gone) = oldest.and_then(|o| self.blocks.remove(&o)) else { break };
            self.kept -= gone.versions.iter().map(|(_, v)| v.elems.len()).sum::<usize>();
        }
        self.last
    }

    /// The number of the sequence's current version.
    pub(crate) fn current(&mut self, obj: Id, seq: &HashSeq) -> u64 {
        let tips = seq.tips();
        if let Some(b) = self.blocks.get_mut(&obj)
            && let Some((n, _)) = b.versions.iter().rev().find(|(_, v)| v.tips == tips)
        {
            self.clock += 1;
            b.used = self.clock;
            return *n;
        }
        self.keep(obj, Version::of(seq))
    }

    /// The version `base` names, when it is kept and is not the current text.
    fn older(&mut self, obj: &Id, seq: &HashSeq, base: Option<u64>) -> Option<Arc<Version>> {
        self.get(obj, base?).filter(|v| v.tips != seq.tips())
    }

    /// Where UTF-16 position `pos` of version `base` is in the current text (UTF-16 too): after
    /// the nearest element to its left that is still there.
    pub(crate) fn place(&mut self, obj: &Id, seq: &HashSeq, base: Option<u64>, pos: usize) -> usize {
        match self.older(obj, seq, base) {
            Some(v) => {
                let at = v.index(pos);
                let left = v.elems[..at].iter().rev().find_map(|e| seq.position_of(seq.interns.id(*e)));
                units(seq, left.map_or(0, |p| p + 1))
            }
            None => pos,
        }
    }

    /// The current range of what is left of UTF-16 [start, end) of version `base` (UTF-16 too);
    /// empty when nothing is.
    pub(crate) fn range(&mut self, obj: &Id, seq: &HashSeq, base: Option<u64>, start: usize, end: usize) -> (usize, usize) {
        match self.older(obj, seq, base) {
            Some(v) => {
                let (s, e) = (v.index(start), v.index(end));
                let mut left = v.elems[s..e.max(s)].iter().filter_map(|x| seq.position_of(seq.interns.id(*x)));
                let Some(first) = left.next() else { return (0, 0) };
                (units(seq, first), units(seq, left.next_back().unwrap_or(first) + 1))
            }
            None => (start, end),
        }
    }

    /// Replaces `removed` UTF-16 units at `pos` of version `base` by `inserted`: exactly the
    /// characters the author saw go, and the text goes between the ones they saw it between.
    /// The number of `base` with the edit made.
    pub(crate) fn edit(&mut self, obj: Id, seq: &mut HashSeq, base: Option<u64>, pos: usize, removed: usize, inserted: &str) -> u64 {
        let Some(v) = self.older(&obj, seq, base) else {
            let at = index_in(seq, pos);
            let n = index_in(seq, pos.saturating_add(removed)) - at;
            if n > 0 {
                seq.remove_batch(at, n);
            }
            if !inserted.is_empty() {
                seq.insert_batch(at, inserted.chars());
            }
            return self.current(obj, seq);
        };

        let at = v.index(pos);
        let end = v.index(pos.saturating_add(removed));
        // The ops know what the author knew: that version, then each other.
        let mut tips = v.tips.clone();
        for e in v.elems[at..end].iter().rev() {
            let target = *seq.interns.id(*e);
            tips.remove(&target);
            let node = HashNode { pins: tips, op: Op::Remove(target) };
            tips = BTreeSet::from([node.id()]);
            let _ = seq.apply(node);
        }
        let mut elems = v.elems.clone();
        let mut chars = v.chars.clone();
        let mut typed = inserted.chars();
        let mut new: Vec<InternedId> = Vec::new();
        if let Some(first) = typed.next() {
            let anchor = anchor(seq, at.checked_sub(1).map(|i| v.elems[i]), v.elems.get(at).copied());
            tips.remove(anchor.id());
            let mut run = Cursor { at: anchor, pins: tips }.into_run(first);
            for c in typed {
                run.extend(c);
            }
            let ids = run.elements.clone();
            seq.apply_op(EncodableOp::Run(run));
            tips = ids.last().copied().into_iter().collect();
            new = ids.iter().filter_map(|id| seq.interns.get(id)).collect();
        }
        elems.splice(at..end, new);
        chars.splice(at..end, inserted.chars());
        self.keep(obj, Version { elems, chars, tips })
    }
}

/// Elements before UTF-16 position `pos` of the current text.
fn index_in(seq: &HashSeq, pos: usize) -> usize {
    let mut units = 0;
    seq.iter().take_while(|c| { units += c.len_utf16(); units <= pos }).count()
}

/// UTF-16 units in the first `n` elements of the current text.
fn units(seq: &HashSeq, n: usize) -> usize {
    seq.iter().take(n).map(char::len_utf16).sum()
}

/// Where text typed between two neighbours of a version anchors (the Fugue rule, as of that
/// version). `right` is the element that followed `left`, removed since or not: when it was
/// written somewhere after `left`, the new text goes right before it; when it was not, `left`
/// ended what it was typed in, and the text carries on from it.
fn anchor(seq: &HashSeq, left: Option<InternedId>, right: Option<InternedId>) -> Anchor {
    let id = |e: InternedId| *seq.interns.id(e);
    match (left, right) {
        (None, None) => Anchor::After(seq.origin()),
        (None, Some(r)) => Anchor::Before(id(r)),
        (Some(l), Some(r)) if follows(seq, l, r) => Anchor::Before(id(r)),
        (Some(l), _) => Anchor::After(id(l)),
    }
}

/// Whether `x` sits in what was written after `left`: up `x`'s anchors, a run at a time.
fn follows(seq: &HashSeq, left: InternedId, mut x: InternedId) -> bool {
    loop {
        let Loc::Run { run, pos } = seq.loc_of(x) else { return false };
        if let Loc::Run { run: r, pos: p } = seq.loc_of(left)
            && r == run
        {
            return p < pos;
        }
        let at = &seq.runs[&run].at;
        if at.idx() == left {
            return at.is_after();
        }
        x = at.idx();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &HashSeq) -> String {
        s.iter().collect()
    }

    /// A shared text, a peer's copy of it, and a view that has read ours.
    fn shared(t: &str) -> (HashSeq, HashSeq, Seen, Id, u64) {
        let mut ours = HashSeq::default();
        ours.insert_batch(0, t.chars());
        let mut seen = Seen::new();
        let obj = ours.origin();
        let base = seen.current(obj, &ours);
        (ours.clone(), ours, seen, obj, base)
    }

    /// The review's failure: a view that has not redrawn types on at the end of its text while
    /// a peer types before it. Every key landed at an old offset, inside the word.
    #[test]
    fn typing_behind_a_peer_stays_together() {
        let (mut ours, mut peer, mut seen, obj, mut base) = shared("alpha");
        peer.insert_batch(0, "PPP ".chars());
        ours.merge(peer);
        for (i, c) in "XYZWVUTSR".chars().enumerate() {
            base = seen.edit(obj, &mut ours, Some(base), 5 + i, 0, &c.to_string());
        }
        assert_eq!(text(&ours), "PPP alphaXYZWVUTSR");
    }

    /// The same edits against the current text scramble: the old behaviour, and what no `base`
    /// still means.
    #[test]
    fn without_a_base_positions_are_the_current_texts() {
        let (mut ours, mut peer, mut seen, obj, _) = shared("alpha");
        peer.insert_batch(0, "PPP ".chars());
        ours.merge(peer);
        seen.edit(obj, &mut ours, None, 5, 0, "X");
        assert_eq!(text(&ours), "PPP aXlpha");
    }

    #[test]
    fn deleting_takes_only_what_was_seen() {
        let (mut ours, mut peer, mut seen, obj, base) = shared("keep drop keep");
        peer.insert_batch(7, "NEW".chars()); // inside what the view deletes
        peer.insert_batch(0, "first ".chars());
        peer.remove_batch(text(&peer).find("op ").unwrap(), 1); // one of its characters, too
        ours.merge(peer);
        let next = seen.edit(obj, &mut ours, Some(base), 5, 5, "");
        assert_eq!(text(&ours), "first keep NEWkeep");
        // The view shows its own text still, and backspaces on in it.
        seen.edit(obj, &mut ours, Some(next), 4, 1, "");
        assert_eq!(text(&ours), "first keepNEWkeep");
    }

    #[test]
    fn text_typed_where_a_peer_deleted_lands_there() {
        let (mut ours, mut peer, mut seen, obj, base) = shared("one two three");
        peer.remove_batch(4, 4);
        ours.merge(peer);
        assert_eq!(seen.place(&obj, &ours, Some(base), 6), 4);
        assert_eq!(seen.range(&obj, &ours, Some(base), 5, 10), (4, 6), "what is left of it");
        assert_eq!(seen.range(&obj, &ours, Some(base), 5, 7), (0, 0), "nothing is left of it");
        seen.edit(obj, &mut ours, Some(base), 7, 0, "!");
        assert_eq!(text(&ours), "one !three");
    }

    #[test]
    fn positions_are_utf16() {
        let (mut ours, mut peer, mut seen, obj, base) = shared("a😀b");
        peer.insert_batch(0, "😀".chars());
        ours.merge(peer);
        let base = seen.edit(obj, &mut ours, Some(base), 3, 0, "é");
        assert_eq!(text(&ours), "😀a😀éb");
        assert_eq!(seen.place(&obj, &ours, Some(base), 3), 5);
        seen.edit(obj, &mut ours, Some(base), 1, 2, "");
        assert_eq!(text(&ours), "😀aéb");
    }

    #[test]
    fn a_version_is_kept_for_a_while() {
        let (mut ours, _, mut seen, obj, base) = shared("x");
        for _ in 0..KEEP {
            ours.insert_batch(0, "y".chars());
            seen.current(obj, &ours);
        }
        assert!(seen.older(&obj, &ours, Some(base)).is_none());
        assert_eq!(seen.kept, seen.blocks[&obj].versions.iter().map(|(_, v)| v.elems.len()).sum::<usize>());
        assert_eq!(seen.current(obj, &ours), seen.current(obj, &ours), "the same version, the same number");
    }

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// Two people type, paste and delete at random in views that redraw only now and then,
    /// while their replicas trade ops. What each view shows is always the text its version
    /// number stands for, a character nobody deleted is never lost, one somebody deleted is
    /// gone, and the replicas end equal.
    #[test]
    fn views_behind_their_replicas_mean_what_they_show() {
        for seed in 0..400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) + 1);
            let (a, b, seen, obj, _) = shared("shared text");
            let mut web = [a, b];
            let mut seen = [seen, Seen::new()];
            let mut shown = ["shared text".to_string(), "shared text".to_string()];
            let mut base = [seen[0].current(obj, &web[0]), seen[1].current(obj, &web[1])];
            let mut deleted: BTreeSet<char> = BTreeSet::new();
            let mut typed: BTreeSet<char> = shown[0].chars().collect();
            let mut next = '\u{4E00}'; // every typed character is its own
            for _ in 0..40 {
                let me = rng.below(2);
                match rng.below(6) {
                    0 => {
                        let other = web[1 - me].clone();
                        web[me].merge(other);
                    }
                    1 => {
                        shown[me] = text(&web[me]);
                        base[me] = seen[me].current(obj, &web[me]);
                    }
                    _ => {
                        let chars: Vec<char> = shown[me].chars().collect();
                        let at = rng.below(chars.len() + 1);
                        let n = rng.below(4).min(chars.len() - at);
                        let new: String = (0..rng.below(4))
                            .map(|_| {
                                next = char::from_u32(next as u32 + 1).unwrap();
                                next
                            })
                            .collect();
                        deleted.extend(chars[at..at + n].iter().copied().filter(|c| *c >= '\u{4E00}'));
                        typed.extend(new.chars());
                        base[me] = seen[me].edit(obj, &mut web[me], Some(base[me]), at, n, &new);
                        shown[me] = [chars[..at].iter().collect(), new.clone(), chars[at + n..].iter().collect::<String>()].concat();
                        let v = seen[me].get(&obj, base[me]).unwrap();
                        assert_eq!(v.chars.iter().collect::<String>(), shown[me], "seed {seed}");
                        assert!(text(&web[me]).contains(&new), "seed {seed}: {new} was split");
                    }
                }
            }
            let [mut a, mut b] = web;
            b.merge(a.clone());
            a.merge(b.clone());
            assert_eq!(text(&a), text(&b), "seed {seed}");
            assert_eq!((a.tips(), a.waiting()), (b.tips(), 0), "seed {seed}");
            let left: BTreeSet<char> = text(&a).chars().collect();
            for c in typed.iter().filter(|c| **c >= '\u{4E00}') {
                assert_eq!(left.contains(c), !deleted.contains(c), "seed {seed}: {c}");
            }
        }
    }
}
