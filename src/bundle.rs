//! A bundle: any set of ops of one object, as bytes (ENCODING_SPEC.md).
//!
//! A reference to an op of the bundle is a position in it; a reference to any other op is that
//! op's id, listed once. A snapshot is the bundle of every op an object holds, a delta the bundle
//! of those a peer lacks. Nothing here knows which of the two it is.
//!
//! No op's id is written: the reader derives each from the op's content. Blocks may refer to ops
//! that come later, so it reads them all, then hashes each as soon as what it refers to is.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use rustc_hash::FxHashMap;

use crate::encoding::{
    Cursor, DecodeError, TAG_REMOVE, decode_id, decode_node_with, decode_varint, encode_id,
    encode_node_with, encode_string, encode_varint, validate_node,
};
use crate::{Anchor, HashNode, Id, Op, Payload};

/// The element an element was typed after, by the text its reader or writer holds.
pub type TypedAfter<'f> = &'f dyn Fn(&Id) -> Option<Id>;

/// Letters typed one after another, `After` or `Before` their anchor. An op that is no letter and
/// no remove is a block of its own, under its own tag (`encode_node_with`).
const RUN_AFTER: u8 = 0;
const RUN_BEFORE: u8 = 2;
/// Removes one after another, of text typed in one stretch.
const REMOVES: u8 = TAG_REMOVE;

/// Where an op is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Ref {
    /// Not in the bundle: which of the listed ids. The first, not written, is the origin.
    Outside(usize),
    /// Which run, and which of its letters.
    Run(usize, usize),
    Removes(usize, usize),
    Node(usize),
}

// ---- writing ----------------------------------------------------------------

struct Chain {
    /// By their index among the ops.
    ops: Vec<usize>,
    kind: Kind,
}

#[derive(Clone, Copy)]
enum Kind {
    Run,
    /// The last-typed element of the stretch, and whether it was removed last.
    Removes {
        end: Id,
        forward: bool,
    },
    Node,
}

fn is_letter(n: &HashNode) -> bool {
    matches!(
        n.op,
        Op::Insert {
            payload: Payload::Char(_),
            ..
        }
    )
}

fn typed_on(n: &HashNode) -> Option<Id> {
    match n.op {
        Op::Insert {
            at: Anchor::After(p),
            payload: Payload::Char(_),
        } => Some(p),
        _ => None,
    }
}

fn removed(n: &HashNode) -> Id {
    match n.op {
        Op::Remove(t) => t,
        _ => unreachable!("a remove"),
    }
}

/// How deep each op is among these: one more than the deepest it refers to.
fn depths(ops: &[(Id, &HashNode)], at: &FxHashMap<Id, usize>) -> Vec<u32> {
    let mut depth = vec![0; ops.len()];
    // By a stack of its own: a text is one long chain.
    let mut open = Vec::new();
    for first in 0..ops.len() {
        open.push(first);
        while let Some(&i) = open.last() {
            if depth[i] > 0 {
                open.pop();
                continue;
            }
            let (mut deepest, below) = (0, open.len());
            for &r in ops[i].1.iter_refs().filter_map(|r| at.get(r)) {
                match depth[r] {
                    0 => open.push(r),
                    d => deepest = deepest.max(d),
                }
            }
            if open.len() == below {
                depth[i] = deepest + 1;
                open.pop();
            }
        }
    }
    depth
}

/// The ops as blocks, in the order they are written: a function of the set alone, but for the
/// text outside it that its removes are of.
fn chains(
    ops: &[(Id, &HashNode)],
    at: &FxHashMap<Id, usize>,
    typed_after: TypedAfter,
) -> Vec<Chain> {
    let depth = depths(ops, at);
    let key = |i: usize| (depth[i], ops[i].0);
    // What an op goes on from: a letter from the one it was typed after, a remove from its only
    // pin. Where several do, the shallowest does: the one written next.
    let from = |i: usize| -> Option<usize> {
        let n = ops[i].1;
        let on = match n.op {
            Op::Remove(_) if n.pins.len() == 1 => *n.pins.first()?,
            _ => typed_on(n)?,
        };
        at.get(&on).copied().filter(|&p| match n.op {
            Op::Remove(_) => matches!(ops[p].1.op, Op::Remove(_)),
            _ => is_letter(ops[p].1),
        })
    };
    let from: Vec<Option<usize>> = (0..ops.len()).map(from).collect();
    let mut next: Vec<Option<usize>> = vec![None; ops.len()];
    for (i, on) in from.iter().enumerate() {
        if let Some(p) = *on
            && next[p].is_none_or(|n| key(i) < key(n))
        {
            next[p] = Some(i);
        }
    }
    let goes_on = |i: usize| from[i].is_some_and(|p| next[p] == Some(i));
    let typed_after = |id: &Id| match at.get(id) {
        Some(&i) => typed_on(ops[i].1),
        None => typed_after(id),
    };

    let mut chains = Vec::new();
    for head in (0..ops.len()).filter(|&i| !goes_on(i)) {
        let chain: Vec<usize> = std::iter::successors(Some(head), |&i| next[i]).collect();
        if !matches!(ops[head].1.op, Op::Remove(_)) {
            let kind = if is_letter(ops[head].1) {
                Kind::Run
            } else {
                Kind::Node
            };
            chains.push(Chain { ops: chain, kind });
            continue;
        }
        // Cut where what is removed was not typed in one stretch, or not in one direction.
        let mut rest = chain.as_slice();
        while let [first, ..] = rest {
            let (mut n, mut way) = (1, None);
            while let Some(&i) = rest.get(n) {
                let (one, other) = (removed(ops[rest[n - 1]].1), removed(ops[i].1));
                way = if way != Some(true) && typed_after(&one) == Some(other) {
                    Some(false)
                } else if way != Some(false) && typed_after(&other) == Some(one) {
                    Some(true)
                } else {
                    break;
                };
                n += 1;
            }
            let forward = way == Some(true);
            let end = removed(ops[if forward { rest[n - 1] } else { *first }].1);
            chains.push(Chain {
                ops: rest[..n].to_vec(),
                kind: Kind::Removes { end, forward },
            });
            rest = &rest[n..];
        }
    }
    chains.sort_unstable_by_key(|c| key(c.ops[0]));
    chains
}

/// The bundle of these ops, each once, of the object at `origin`.
pub fn write(ops: &[(Id, &HashNode)], origin: &Id, typed_after: TypedAfter) -> Vec<u8> {
    let at: FxHashMap<Id, usize> = ops
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (*id, i))
        .collect();
    let chains = chains(ops, &at, typed_after);

    let mut place = vec![Ref::Outside(0); ops.len()];
    let (mut runs, mut removes, mut nodes) = (0, 0, 0);
    let mut outside: BTreeSet<Id> = BTreeSet::new();
    for c in &chains {
        let rank = match c.kind {
            Kind::Run => &mut runs,
            Kind::Removes { .. } => &mut removes,
            Kind::Node => &mut nodes,
        };
        for (k, &i) in c.ops.iter().enumerate() {
            place[i] = match c.kind {
                Kind::Run => Ref::Run(*rank, k),
                Kind::Removes { .. } => Ref::Removes(*rank, k),
                Kind::Node => Ref::Node(*rank),
            };
        }
        *rank += 1;
        let mut note = |id: &Id| {
            if id != origin && !at.contains_key(id) {
                outside.insert(*id);
            }
        };
        if let Kind::Removes { end, .. } = &c.kind {
            note(end);
            ops[c.ops[0]].1.pins.iter().for_each(note);
        } else {
            c.ops
                .iter()
                .flat_map(|&i| ops[i].1.iter_refs())
                .for_each(note);
        }
    }

    let mut buf = Vec::new();
    encode_varint(outside.len(), &mut buf);
    outside.iter().for_each(|id| encode_id(id, &mut buf));
    encode_varint(chains.len(), &mut buf);

    let listed: FxHashMap<Id, usize> = std::iter::once(origin)
        .chain(&outside)
        .copied()
        .zip(0..)
        .collect();
    let put = |id: &Id, buf: &mut Vec<u8>| match at
        .get(id)
        .map_or_else(|| Ref::Outside(listed[id]), |&i| place[i])
    {
        Ref::Run(run, k) => {
            encode_varint(run << 1 | 1, buf);
            encode_varint(k, buf);
        }
        Ref::Removes(chain, k) => {
            encode_varint(chain << 2 | 2, buf);
            encode_varint(k, buf);
        }
        Ref::Outside(i) => encode_varint(i << 2, buf),
        Ref::Node(i) => encode_varint((listed.len() + i) << 2, buf),
    };
    let put_all = |ids: &BTreeSet<Id>, buf: &mut Vec<u8>| {
        encode_varint(ids.len(), buf);
        ids.iter().for_each(|id| put(id, buf));
    };
    let mut text = String::new();
    for c in &chains {
        let first = ops[c.ops[0]].1;
        match c.kind {
            Kind::Run => {
                let Op::Insert { at, .. } = first.op else {
                    unreachable!("a letter")
                };
                buf.push(if at.is_after() { RUN_AFTER } else { RUN_BEFORE });
                put(at.id(), &mut buf);
                put_all(&first.pins, &mut buf);
                text.clear();
                text.extend(c.ops.iter().filter_map(|&i| match ops[i].1.op {
                    Op::Insert {
                        payload: Payload::Char(ch),
                        ..
                    } => Some(ch),
                    _ => None,
                }));
                encode_string(&text, &mut buf);
                let pinned = || {
                    c.ops
                        .iter()
                        .map(|&i| &ops[i].1.pins)
                        .enumerate()
                        .skip(1)
                        .filter(|(_, p)| !p.is_empty())
                };
                encode_varint(pinned().count(), &mut buf);
                for (k, pins) in pinned() {
                    encode_varint(k, &mut buf);
                    put_all(pins, &mut buf);
                }
            }
            Kind::Removes { end, forward } => {
                buf.push(REMOVES);
                put_all(&first.pins, &mut buf);
                put(&end, &mut buf);
                encode_varint(c.ops.len() << 1 | usize::from(forward), &mut buf);
            }
            Kind::Node => encode_node_with(
                first,
                &mut buf,
                &mut |id, buf| put(id, buf),
                &mut |ids, buf| put_all(ids, buf),
            ),
        }
    }
    buf
}

// ---- reading ----------------------------------------------------------------

/// A bundle as it is written: its form is right, its references not looked up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle<'a> {
    bytes: &'a [u8],
    outside: Vec<Id>,
    blocks: Vec<Block<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Block<'a> {
    Run {
        after: bool,
        text: &'a str,
        /// What a letter refers to beside the one before it: the first one's anchor and pins, then
        /// the pins of those that have any.
        refs: Vec<(usize, Vec<Ref>)>,
    },
    /// The end of the stretch, then the first one's pins.
    Removes {
        refs: Vec<Ref>,
        count: usize,
        forward: bool,
    },
    Node {
        bytes: &'a [u8],
        refs: Vec<Ref>,
    },
}

/// Why a bundle's ops cannot be had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unread {
    Refused(DecodeError),
    /// It removes text by its end, and that text is not here (yet).
    Missing(Id),
}

impl From<DecodeError> for Unread {
    fn from(e: DecodeError) -> Self {
        Unread::Refused(e)
    }
}

fn read_ref(c: &mut Cursor, listed: usize) -> Result<Ref, DecodeError> {
    let head = c.step(decode_varint)?;
    Ok(match head & 3 {
        1 | 3 => Ref::Run(head >> 1, c.step(decode_varint)?),
        2 => Ref::Removes(head >> 2, c.step(decode_varint)?),
        _ if head >> 2 < listed => Ref::Outside(head >> 2),
        _ => Ref::Node((head >> 2) - listed),
    })
}

fn read_refs(c: &mut Cursor, listed: usize, into: &mut Vec<Ref>) -> Result<(), DecodeError> {
    for _ in 0..c.count(1)? {
        into.push(read_ref(c, listed)?);
    }
    Ok(())
}

impl<'a> Bundle<'a> {
    pub fn read(bytes: &'a [u8]) -> Result<Self, DecodeError> {
        let mut c = Cursor { bytes, pos: 0 };
        let outside = (0..c.count(32)?)
            .map(|_| c.step(decode_id))
            .collect::<Result<Vec<Id>, _>>()?;
        let listed = outside.len() + 1;
        let blocks = (0..c.count(3)?)
            .map(|_| Block::read(&mut c, listed))
            .collect::<Result<_, _>>()?;
        if c.pos < bytes.len() {
            return Err(DecodeError::NotCanonical);
        }
        Ok(Bundle {
            bytes,
            outside,
            blocks,
        })
    }

    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// The ids of the ops it builds on and does not hold.
    pub fn outside(&self) -> &[Id] {
        &self.outside
    }

    /// How many removes it stands for: a few dozen bytes can be thousands, so who does not trust
    /// its sender bounds this, too.
    pub fn removes(&self) -> usize {
        let counts = self.blocks.iter().map(|b| {
            if let Block::Removes { count, .. } = b {
                *count
            } else {
                0
            }
        });
        counts.fold(0, usize::saturating_add)
    }

    /// Whether any of it writes or removes text.
    pub(crate) fn has_text(&self) -> bool {
        self.blocks.iter().any(|b| !matches!(b, Block::Node { .. }))
    }

    /// Its ops, each after those of them it refers to.
    pub fn ops(&self, origin: &Id, typed_after: TypedAfter) -> Result<Vec<(Id, HashNode)>, Unread> {
        let mut r = Reader::new(self, origin, typed_after);
        // Which blocks wait for an op. The key is the sender's choice, so no plain hash of it.
        let mut waiting: BTreeMap<Ref, Vec<usize>> = BTreeMap::new();
        let mut woken = Vec::new();
        for i in 0..self.blocks.len() {
            woken.push(i);
            while let Some(i) = woken.pop() {
                if let Some(on) = r.go_on(i)? {
                    waiting.entry(on).or_default().push(i);
                }
                for op in r.told.drain(..) {
                    woken.extend(waiting.remove(&op).into_iter().flatten());
                }
            }
        }
        if waiting.is_empty() {
            Ok(r.ops)
        } else {
            Err(DecodeError::Unresolved.into())
        }
    }
}

impl<'a> Block<'a> {
    fn read(c: &mut Cursor<'a>, listed: usize) -> Result<Self, DecodeError> {
        let start = c.pos;
        Ok(match c.byte()? {
            tag @ (RUN_AFTER | RUN_BEFORE) => {
                let mut first = vec![read_ref(c, listed)?];
                read_refs(c, listed, &mut first)?;
                let mut refs = vec![(0, first)];
                let len = c.step(decode_varint)?;
                let text =
                    std::str::from_utf8(c.take(len)?).map_err(|_| DecodeError::InvalidUtf8)?;
                if text.is_empty() {
                    return Err(DecodeError::EmptyRun);
                }
                for _ in 0..c.count(2)? {
                    let k = c.step(decode_varint)?;
                    // (No text has more letters than bytes; whether it has this one is seen later.)
                    if k <= refs.last().map_or(0, |r| r.0) || k >= len {
                        return Err(DecodeError::InvalidDepOffset(k));
                    }
                    let mut pins = Vec::new();
                    read_refs(c, listed, &mut pins)?;
                    refs.push((k, pins));
                }
                Block::Run {
                    after: tag == RUN_AFTER,
                    text,
                    refs,
                }
            }
            REMOVES => {
                let mut pins = Vec::new();
                read_refs(c, listed, &mut pins)?;
                let mut refs = vec![read_ref(c, listed)?];
                refs.append(&mut pins);
                let count = c.step(decode_varint)?;
                if count < 2 {
                    return Err(DecodeError::InvalidSpan(0));
                }
                Block::Removes {
                    refs,
                    count: count >> 1,
                    forward: count & 1 == 1,
                }
            }
            _ => {
                // Read once with other ids in the place of its references: they are not known yet.
                c.pos = start;
                let refs = RefCell::new(Vec::new());
                let stand_in = |r: Ref| {
                    let mut id = [0xEE; 32];
                    id[..8].copy_from_slice(&(refs.borrow().len() as u64).to_le_bytes());
                    refs.borrow_mut().push(r);
                    Id(id)
                };
                decode_node_with(c, &mut |c| Ok(stand_in(read_ref(c, listed)?)), &mut |c| {
                    let mut all = Vec::new();
                    read_refs(c, listed, &mut all)?;
                    Ok(all.into_iter().map(stand_in).collect())
                })?;
                Block::Node {
                    bytes: &c.bytes[start..c.pos],
                    refs: refs.into_inner(),
                }
            }
        })
    }
}

/// What is known of a bundle's ops so far.
struct Reader<'a, 'b> {
    of: &'b Bundle<'a>,
    typed_after: TypedAfter<'b>,
    listed: Vec<Id>,
    runs: Vec<Run<'a>>,
    removes: Vec<Vec<Id>>,
    nodes: Vec<Option<Id>>,
    /// A block's rank among those of its kind.
    ranks: Vec<usize>,
    /// How many of the references a block needs next are known, so none is looked up twice.
    met: Vec<usize>,
    ops: Vec<(Id, HashNode)>,
    /// Where the ops known since this was last looked at are.
    told: Vec<Ref>,
}

struct Run<'a> {
    ids: Vec<Id>,
    rest: std::str::Chars<'a>,
    /// How many of its `refs` are used.
    used: usize,
    /// What its first letter was typed after.
    on: Option<Ref>,
}

impl<'a, 'b> Reader<'a, 'b> {
    fn new(of: &'b Bundle<'a>, origin: &Id, typed_after: TypedAfter<'b>) -> Self {
        let (mut runs, mut removes, mut nodes, mut ranks) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for b in &of.blocks {
            match b {
                Block::Run { after, text, refs } => {
                    ranks.push(runs.len());
                    let on = after.then(|| refs[0].1[0]);
                    runs.push(Run {
                        ids: Vec::new(),
                        rest: text.chars(),
                        used: 0,
                        on,
                    });
                }
                Block::Removes { .. } => {
                    ranks.push(removes.len());
                    removes.push(Vec::new());
                }
                Block::Node { .. } => {
                    ranks.push(nodes.len());
                    nodes.push(None);
                }
            }
        }
        Reader {
            of,
            typed_after,
            listed: std::iter::once(origin)
                .chain(&of.outside)
                .copied()
                .collect(),
            runs,
            removes,
            nodes,
            ranks,
            met: vec![0; of.blocks.len()],
            ops: Vec::new(),
            told: Vec::new(),
        }
    }

    fn get(&self, r: Ref) -> Option<Id> {
        match r {
            Ref::Outside(i) => self.listed.get(i).copied(),
            Ref::Run(run, k) => self.runs.get(run)?.ids.get(k).copied(),
            Ref::Removes(chain, k) => self.removes.get(chain)?.get(k).copied(),
            Ref::Node(i) => *self.nodes.get(i)?,
        }
    }

    /// The first of `refs` that is not known.
    fn wants(&mut self, block: usize, refs: &[Ref]) -> Option<Ref> {
        while let Some(&r) = refs.get(self.met[block]) {
            if self.get(r).is_none() {
                return Some(r);
            }
            self.met[block] += 1;
        }
        self.met[block] = 0;
        None
    }

    /// Of references that are known.
    fn ids(&self, refs: &[Ref]) -> BTreeSet<Id> {
        refs.iter().filter_map(|&r| self.get(r)).collect()
    }

    fn tell(&mut self, at: Ref, node: HashNode) -> Result<Id, DecodeError> {
        validate_node(&node)?;
        let id = node.id();
        self.ops.push((id, node));
        self.told.push(at);
        Ok(id)
    }

    /// As much of a block as can be told; the op it waits for, if that is not all.
    fn go_on(&mut self, block: usize) -> Result<Option<Ref>, Unread> {
        let (of, rank) = (self.of, self.ranks[block]);
        match &of.blocks[block] {
            Block::Run { after, refs, .. } => loop {
                let run = &self.runs[rank];
                let (k, used) = (run.ids.len(), run.used);
                let mut rest = run.rest.clone();
                let Some(ch) = rest.next() else {
                    // Pins of a letter it does not have.
                    return refs
                        .get(used)
                        .map_or(Ok(None), |r| Err(DecodeError::InvalidDepOffset(r.0).into()));
                };
                let refs = refs.get(used).filter(|r| r.0 == k).map(|r| r.1.as_slice());
                if let Some(on) = refs.and_then(|r| self.wants(block, r)) {
                    return Ok(Some(on));
                }
                let (at, pins) = match (refs, self.runs[rank].ids.last()) {
                    (pins, Some(&last)) => (Anchor::After(last), pins),
                    (Some([anchor, pins @ ..]), None) => {
                        let id = self.get(*anchor).expect("is known");
                        (
                            if *after {
                                Anchor::After(id)
                            } else {
                                Anchor::Before(id)
                            },
                            Some(pins),
                        )
                    }
                    _ => unreachable!("a run is read with its anchor"),
                };
                let pins = pins.map(|p| self.ids(p)).unwrap_or_default();
                let id = self.tell(
                    Ref::Run(rank, k),
                    HashNode {
                        pins,
                        op: Op::insert(at, Payload::Char(ch)),
                    },
                )?;
                let run = &mut self.runs[rank];
                run.ids.push(id);
                run.rest = rest;
                run.used += usize::from(refs.is_some());
            },
            Block::Removes {
                refs,
                count,
                forward,
            } => {
                if let Some(on) = self.wants(block, refs) {
                    return Ok(Some(on));
                }
                let mut stretch = self.stretch(refs[0], *count)?;
                if *forward {
                    stretch.reverse();
                }
                let mut pins = self.ids(&refs[1..]);
                for (k, of) in stretch.into_iter().enumerate() {
                    let id = self.tell(
                        Ref::Removes(rank, k),
                        HashNode {
                            pins,
                            op: Op::Remove(of),
                        },
                    )?;
                    self.removes[rank].push(id);
                    pins = BTreeSet::from([id]);
                }
                Ok(None)
            }
            Block::Node { bytes, refs } => {
                if let Some(on) = self.wants(block, refs) {
                    return Ok(Some(on));
                }
                let listed = self.listed.len();
                let known = |r: Ref| self.get(r).ok_or(DecodeError::Unresolved);
                let node = decode_node_with(
                    &mut Cursor { bytes, pos: 0 },
                    &mut |c| known(read_ref(c, listed)?),
                    &mut |c| {
                        let mut all = Vec::new();
                        read_refs(c, listed, &mut all)?;
                        all.into_iter().map(known).collect()
                    },
                )?;
                self.nodes[rank] = Some(self.tell(Ref::Node(rank), node)?);
                Ok(None)
            }
        }
    }

    /// `count` elements from `end`, which is known, back: each is what the one before it was typed
    /// after, which every replica that has it agrees on.
    fn stretch(&self, end: Ref, count: usize) -> Result<Vec<Id>, Unread> {
        let (mut at, mut id) = (end, self.get(end).expect("is known"));
        // Not sized from `count`: it is the sender's word, and the walk is not.
        let mut all = vec![id];
        while all.len() < count {
            let before = match at {
                Ref::Run(run, 0) => self.runs[run].on,
                Ref::Run(run, k) => Some(Ref::Run(run, k - 1)),
                Ref::Outside(_) => None,
                Ref::Removes(..) | Ref::Node(_) => {
                    return Err(DecodeError::InvalidSpan(count).into());
                }
            };
            id = match before {
                Some(before) => {
                    at = before;
                    self.get(before).expect("comes before one that is known")
                }
                None if matches!(at, Ref::Run(..)) => {
                    return Err(DecodeError::InvalidSpan(count).into());
                }
                None => (self.typed_after)(&id).ok_or(Unread::Missing(id))?,
            };
            all.push(id);
        }
        Ok(all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::{decode_hashseq, decode_hashseq_strict, encode_hashseq, encode_ops};
    use crate::{Clock, HashSeq, Value};

    fn oid(n: u8) -> Id {
        Id([n; 32])
    }

    fn typed(text: &str) -> HashSeq {
        let mut seq = HashSeq::new(oid(1));
        seq.insert_batch(0, text.chars());
        seq
    }

    /// The bundle of what `seq` has over `clock`.
    fn since(seq: &HashSeq, clock: &Clock) -> Vec<u8> {
        encode_ops(&seq.delta_for(clock), &seq.origin(), Some(seq))
    }

    /// `n` ids, `m` blocks.
    fn by_hand(ids: &[Id], blocks: &[&[u8]]) -> Vec<u8> {
        let mut b = vec![ids.len() as u8];
        ids.iter().for_each(|id| encode_id(id, &mut b));
        b.push(blocks.len() as u8);
        b.extend(blocks.concat());
        b
    }

    fn alone(bytes: &[u8]) -> Result<Vec<(Id, HashNode)>, Unread> {
        Bundle::read(bytes)?.ops(&oid(1), &|_| None)
    }

    /// Typed and deleted, moved, marked, placed, with a value in it.
    fn worked_in() -> HashSeq {
        let mut seq = typed("hello world");
        seq.place(oid(7));
        let (a, z) = (seq.id_at(0).unwrap(), seq.id_at(5).unwrap());
        seq.move_element(a, Anchor::After(z)).unwrap();
        seq.insert_batch(3, "éx😀".chars());
        let (s, t) = (seq.id_at(1).unwrap(), seq.id_at(4).unwrap());
        seq.mark_range(
            Anchor::Before(s),
            Anchor::After(t),
            Value::String("bold".into()).value_id(),
            Value::Bool(true).value_id(),
        )
        .unwrap();
        seq.insert_value(4, oid(9));
        seq.insert_batch(5, "after".chars());
        seq.remove_batch(1, 7);
        (0..3).for_each(|_| seq.remove(2));
        seq.insert(0, '>');
        seq
    }

    #[test]
    fn a_bundle_of_all_ops_lists_no_ids() {
        for seq in [HashSeq::new(oid(1)), typed("one"), worked_in()] {
            let bytes = encode_hashseq(&seq);
            assert_eq!(Bundle::read(&bytes[32..]).unwrap().outside(), []);
            let back = decode_hashseq_strict(&bytes).unwrap();
            assert_eq!(back, seq);
            assert_eq!(
                back.iter().collect::<String>(),
                seq.iter().collect::<String>()
            );
            // It is the delta against nothing.
            assert_eq!(since(&seq, &Clock::default()), bytes[32..]);
        }
    }

    /// Goes to the end after deleting a letter: the run and the remove name each other.
    #[test]
    fn blocks_that_refer_to_each_other() {
        let mut seq = typed("abc");
        seq.remove(0);
        seq.insert(2, 'd');
        #[rustfmt::skip]
        let by_hand = by_hand(&[], &[
            // "abcd" after the origin; the fourth letter pins the first remove.
            &[0, 0, 0, 4, b'a', b'b', b'c', b'd', 1, 3, 1, 2, 0],
            // Pins the third letter, removes one from the first.
            &[7, 1, 1, 2, 1, 0, 2],
        ]);
        assert_eq!(encode_hashseq(&seq)[32..], by_hand);
        assert_eq!(decode_hashseq_strict(&encode_hashseq(&seq)).unwrap(), seq);
    }

    /// What it lists is what the other side must have, no more.
    #[test]
    fn a_delta_lists_what_it_builds_on() {
        let mut seq = typed("hello world");
        let (before, last) = (seq.clock(), seq.id_at(10).unwrap());
        seq.insert_batch(5, ", dear".chars());
        seq.insert_batch(0, "so ".chars());
        let (first, sixth) = (seq.id_at(3).unwrap(), seq.id_at(14).unwrap());
        let bytes = since(&seq, &before);
        let bundle = Bundle::read(&bytes).unwrap();
        assert_eq!(
            bundle.outside(),
            BTreeSet::from([first, sixth, last])
                .into_iter()
                .collect::<Vec<_>>()
        );

        let mut other = typed("hello world");
        assert_eq!(other.apply_bundle(&bundle), Ok(9));
        assert_eq!(encode_hashseq(&other), encode_hashseq(&seq));
        assert_eq!(other.apply_bundle(&bundle), Ok(0), "again it is no news");
    }

    /// An op whose references have not come is in the bundle, and what it lacks is listed.
    #[test]
    fn ops_that_wait_are_kept() {
        let mut seq = typed("ab");
        let lost = HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(oid(8), 'x'),
        };
        let on_it = HashNode {
            pins: [lost.id()].into(),
            op: Op::insert_after(seq.id_at(0).unwrap(), 'y'),
        };
        let _ = seq.apply(on_it);
        let _ = seq.apply(lost);
        let bytes = encode_hashseq(&seq);
        assert_eq!(Bundle::read(&bytes[32..]).unwrap().outside(), [oid(8)]);
        let back = decode_hashseq_strict(&bytes).unwrap();
        assert_eq!((back.waiting(), back), (2, seq));
    }

    /// Every way of deleting is one block, and arrives as the same ops.
    #[test]
    fn removes_of_a_stretch_are_one_block() {
        type Edit = fn(&mut HashSeq);
        let cases: [(&str, Edit, usize); 4] = [
            ("selection", |s| _ = s.remove_batch(10, 5000), 1),
            (
                "backspace",
                |s| (0..500).rev().for_each(|i| s.remove(10 + i)),
                1,
            ),
            ("delete", |s| (0..500).for_each(|_| s.remove(10)), 1),
            (
                "across pieces",
                |s| {
                    s.insert_batch(300, "inserted ".chars());
                    s.remove_batch(10, 509);
                },
                4,
            ),
        ];
        for (name, edit, blocks) in cases {
            let mut seq = typed(&"0123456789".repeat(600));
            let (before, mut other) = (seq.clock(), seq.clone());
            edit(&mut seq);
            let bytes = since(&seq, &before);
            let bundle = Bundle::read(&bytes).unwrap();
            assert_eq!(bundle.blocks.len(), blocks, "{name}");
            assert!(bytes.len() < 250, "{name}: {} bytes", bytes.len());
            other.apply_bundle(&bundle).unwrap();
            assert_eq!(encode_hashseq(&other), encode_hashseq(&seq), "{name}");
            assert_eq!(
                decode_hashseq_strict(&encode_hashseq(&seq)).unwrap(),
                seq,
                "{name}"
            );
        }
    }

    #[test]
    fn stretches_that_are_none_are_refused() {
        let mut seq = typed("abc");
        let (first, last) = (seq.id_at(0).unwrap(), seq.id_at(2).unwrap());
        let mut apply =
            |ids: &[Id], block: &[u8]| seq.apply_bundle(&Bundle::read(&by_hand(ids, &[block]))?);
        // Past the start of the text, and what no text is long enough for.
        assert_eq!(
            apply(&[last], &[7, 0, 4, 4 << 1]),
            Err(DecodeError::InvalidSpan(4))
        );
        let many = [&[7, 0, 4][..], &[0xFF; 9], &[1]].concat();
        assert_eq!(
            apply(&[last], &many),
            Err(DecodeError::InvalidSpan(usize::MAX >> 1))
        );
        // None at all; one whose pin repeats what it removes.
        assert_eq!(
            apply(&[last], &[7, 0, 4, 1]),
            Err(DecodeError::InvalidSpan(0))
        );
        assert_eq!(
            apply(&[first], &[7, 1, 4, 4, 2]),
            Err(DecodeError::RedundantPin)
        );
        assert_eq!(apply(&[last], &[7, 0, 4, 3 << 1]), Ok(3));
        assert_eq!(seq.len(), 0);
    }

    #[test]
    fn malformed_bundles_are_refused() {
        let a: &[u8] = &[0, 0, 0, 1, b'a', 0]; // after the origin
        assert_eq!(alone(&by_hand(&[], &[a])).unwrap().len(), 1);
        let cases: [(&str, Vec<u8>, DecodeError); 13] = [
            (
                "more after it",
                [by_hand(&[], &[a]), vec![0]].concat(),
                DecodeError::NotCanonical,
            ),
            (
                "a tag of none",
                by_hand(&[], &[&[8, 0, 0]]),
                DecodeError::InvalidOpTag(8),
            ),
            (
                "no text",
                by_hand(&[], &[&[0, 0, 0, 0, 0]]),
                DecodeError::EmptyRun,
            ),
            (
                "no letter to pin",
                by_hand(&[], &[&[0, 0, 0, 1, b'a', 1, 1, 0]]),
                DecodeError::InvalidDepOffset(1),
            ),
            (
                "fewer letters than bytes",
                by_hand(&[], &[&[0, 0, 0, 2, 0xC3, 0xA9, 1, 1, 0]]),
                DecodeError::InvalidDepOffset(1),
            ),
            (
                "pins out of order",
                by_hand(&[], &[&[0, 0, 0, 3, b'a', b'b', b'c', 2, 2, 1, 1, 0, 1, 0]]),
                DecodeError::InvalidDepOffset(1),
            ),
            (
                "pins its anchor",
                by_hand(&[], &[&[0, 0, 1, 0, 1, b'a', 0]]),
                DecodeError::RedundantPin,
            ),
            (
                "pins the letter before",
                by_hand(&[], &[&[0, 0, 0, 2, b'a', b'b', 1, 1, 1, 1, 0]]),
                DecodeError::RedundantPin,
            ),
            (
                "on itself",
                by_hand(&[], &[&[0, 1, 0, 0, 1, b'a', 0]]),
                DecodeError::Unresolved,
            ),
            (
                "on each other",
                by_hand(&[], &[&[0, 3, 0, 0, 1, b'a', 0], &[0, 1, 0, 0, 1, b'b', 0]]),
                DecodeError::Unresolved,
            ),
            (
                "on no block",
                by_hand(&[], &[&[0, 9, 0, 0, 1, b'a', 0]]),
                DecodeError::Unresolved,
            ),
            (
                "on no letter",
                by_hand(&[], &[a, &[0, 1, 5, 0, 1, b'b', 0]]),
                DecodeError::Unresolved,
            ),
            (
                "no references",
                by_hand(&[], &[&[&[4, 0][..], &[3; 64], &[0]].concat()]),
                DecodeError::NoRefs,
            ),
        ];
        for (name, bytes, e) in cases {
            assert_eq!(alone(&bytes), Err(e.into()), "{name}");
        }
        // Counts are not believed.
        for bytes in [vec![0xFF; 9], [&[0][..], &[0xFF; 9], &[1]].concat()] {
            assert!(Bundle::read(&bytes).is_err());
        }
    }

    /// Two letters in a row as two runs are read, and are not what is written for them.
    #[test]
    fn only_one_form_is_canonical() {
        let two = by_hand(&[], &[&[0, 0, 0, 1, b'a', 0], &[0, 1, 0, 0, 1, b'b', 0]]);
        let bytes = [&oid(1).0[..], &two].concat();
        assert_eq!(decode_hashseq(&bytes).unwrap(), typed("ab"));
        assert_eq!(
            decode_hashseq_strict(&bytes),
            Err(DecodeError::NotCanonical)
        );
    }

    /// A letter by the id of its value is that letter.
    #[test]
    fn a_letter_by_its_id_is_a_letter() {
        let mut block = vec![1, 0, 1, 0];
        encode_id(&crate::value::char_value_id('z'), &mut block);
        let ops = alone(&by_hand(&[], &[&block])).unwrap();
        assert_eq!(ops[0].1.op, Op::insert_after(oid(1), 'z'));
    }

    /// Made for the reader to wait at every step, it still looks at each reference once or twice.
    #[test]
    fn waiting_costs_no_more_than_the_bytes() {
        let n = 20_000;
        let var = |n: usize| {
            let mut b = Vec::new();
            encode_varint(n, &mut b);
            b
        };
        let run = |rank: usize| var(rank << 1 | 1);
        let of = |blocks: Vec<Vec<u8>>| [vec![0], var(blocks.len()), blocks.concat()].concat();
        let letter = |anchor: Vec<u8>| [vec![0], anchor, vec![0, 1, b'a', 0]].concat();
        // Each on the next; one that pins all the others, written before them.
        let chain = (0..n).map(|i| {
            letter(if i + 1 < n {
                [run(i + 1), vec![0]].concat()
            } else {
                vec![0]
            })
        });
        let pins: Vec<u8> = (1..=n).flat_map(|i| [run(i), vec![0]].concat()).collect();
        let fan = std::iter::once([vec![0, 0], var(n), pins, vec![1, b'z', 0]].concat());
        let fan = fan.chain(
            (0..n).map(|i| [vec![0, 0, 0, 6], format!("{i:06}").into_bytes(), vec![0]].concat()),
        );
        let start = std::time::Instant::now();
        assert_eq!(alone(&of(chain.collect())).unwrap().len(), n);
        assert_eq!(alone(&of(fan.collect())).unwrap().len(), 6 * n + 1);
        assert!(start.elapsed().as_secs() < 20, "{:?}", start.elapsed());
    }

    /// Two people write in a text of all kinds of ops, hearing of each other by bundles, some of
    /// which come late: both end at the same bytes, and those are read as the same text.
    #[quickcheck_macros::quickcheck]
    fn prop_two_replicas(edits: Vec<(u8, u8, u8, u8)>) -> bool {
        let mut seqs = [worked_in(), worked_in()];
        let mut late: Vec<(usize, Vec<u8>)> = Vec::new();
        for (who, what, at, n) in edits {
            let me = usize::from(who % 2);
            let (before, seq) = (seqs[me].clock(), &mut seqs[me]);
            let (len, at, n) = (
                seq.len(),
                usize::from(at) % (seq.len() + 1),
                usize::from(n) % 9,
            );
            let id = |k: usize| seq.id_at(k % len.max(1));
            match (what % 9, id(at), id(at + n)) {
                (0..=3, ..) => seq.insert_batch(at, "añ😀 b\ncde".chars().take(n)),
                (4, ..) => drop(seq.remove_batch(at, n)),
                (5, ..) => (0..n.min(len - at)).for_each(|_| seq.remove(at)),
                (6, Some(a), Some(b)) => drop(seq.move_element(a, Anchor::Before(b))),
                (7, Some(a), Some(b)) => {
                    drop(seq.mark_range(Anchor::Before(a), Anchor::After(b), oid(5), oid(6)))
                }
                _ => drop(seq.insert_value(at, oid(n as u8))),
            }
            late.push((1 - me, since(&seqs[me], &before)));
            if who > 90 {
                let (to, bytes) = late.swap_remove(usize::from(who) % late.len());
                seqs[to]
                    .apply_bundle(&Bundle::read(&bytes).unwrap())
                    .unwrap();
            }
            // Read back with what it still waits for.
            let bytes = encode_hashseq(&seqs[0]);
            if decode_hashseq_strict(&bytes).is_err() {
                return false;
            }
        }
        for (to, bytes) in late.into_iter().rev() {
            seqs[to]
                .apply_bundle(&Bundle::read(&bytes).unwrap())
                .unwrap();
        }
        let [a, b] = seqs.each_ref().map(encode_hashseq);
        seqs.iter().all(|s| s.waiting() == 0)
            && a == b
            && Bundle::read(&a[32..]).unwrap().outside().is_empty()
    }
}
