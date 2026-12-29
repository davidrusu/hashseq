//! A bundle: any set of ops of one object, as bytes (ENCODING_SPEC.md).
//!
//! Ops are written in an order they can have been made in, so what one builds on is said by how far
//! back it is, and mostly not at all: it is the op before. The ids of ops that are not in the
//! bundle come first, each once, then all the text in one piece. A snapshot is the bundle of every
//! op an object holds, a delta the bundle of those a peer lacks. Nothing here knows which of the
//! two it is.
//!
//! No op's id is written: the reader derives each from the op's content.

use std::collections::{BTreeSet, HashMap};
use std::convert::Infallible;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::encoding::{
    Cursor, DecodeError, decode_id, decode_op_with, decode_varint, encode_id, encode_op_with,
    encode_varint, validate_node,
};
use crate::{Anchor, HashNode, Id, Op, Payload};

/// The element an element was typed after, by the text its reader or writer holds.
pub type TypedAfter<'f> = &'f dyn Fn(&Id) -> Option<Id>;

// A step's first number: its kind, two flags, and above them how many bytes of text or removes.
const AFTER: usize = 0;
const BEFORE: usize = 1;
/// Each the element before the last, of those not deleted yet. Forward, the last is named all the same.
const REMOVES: usize = 2;
const REMOVES_FORWARD: usize = 3;
/// With no count, `REMOVES_FORWARD` is an op of another kind.
const OTHER: usize = REMOVES_FORWARD;
const KINDS: usize = 4;
/// Its pins are written. Otherwise it has seen just the op before it.
const PINS: usize = 4;
/// It goes on where the last step left off: its anchor or target is not written.
const THERE: usize = 8;
const COUNT: usize = 16;
/// How many deleted elements are passed in search of one that is not. Part of the format: writer
/// and reader must give up at the same place.
const LIMIT: usize = 256;

fn typed_on(n: &HashNode) -> Option<Id> {
    match n.op {
        Op::Insert {
            at: Anchor::After(p),
            payload: Payload::Char(_),
        } => Some(p),
        _ => None,
    }
}

// ---- the text as the bundle tells it ----------------------------------------

/// An element of `Text`: an op of the bundle by its place in it, or an outside id by when it came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct At(usize);

impl At {
    fn op(k: usize) -> At {
        At(k * 2)
    }
}

/// What stands directly before an element.
#[derive(Debug, Clone, Copy)]
enum Left {
    Is(At),
    /// Nothing in this piece of text, which began with this element alone.
    Start(At),
}

#[derive(Debug, Clone)]
struct Place {
    left: Left,
    right: Option<At>,
    deleted: bool,
}

/// The elements in the order the bundle's own inserts put them, and which of them its steps have
/// deleted. It is the document's order for one author, and for more a prediction: what matters is
/// that writer and reader predict the same, so nothing they know from elsewhere goes in here.
#[derive(Default)]
struct Text {
    ops: Vec<Place>,
    outside: Vec<(Id, Place)>,
    /// (Not by a fast hash: whoever wrote the bundle chose these.)
    met: HashMap<Id, At>,
}

impl Text {
    fn alone(at: At) -> Place {
        Place {
            left: Left::Start(at),
            right: None,
            deleted: false,
        }
    }

    /// The element of an id from outside the bundle.
    fn outside(&mut self, id: &Id) -> At {
        *self.met.entry(*id).or_insert_with(|| {
            let at = At(self.outside.len() * 2 + 1);
            self.outside.push((*id, Text::alone(at)));
            at
        })
    }

    fn place(&mut self, at: At) -> &mut Place {
        if at.0.is_multiple_of(2) {
            &mut self.ops[at.0 / 2]
        } else {
            &mut self.outside[at.0 / 2].1
        }
    }

    /// The next `n` ops insert, one after another, the first of them beside `at`.
    fn insert(&mut self, n: usize, at: At, after: bool) {
        let (first, last) = (At::op(self.ops.len()), At::op(self.ops.len() + n - 1));
        let (left, right) = if after {
            (Left::Is(at), self.place(at).right.replace(first))
        } else {
            (
                std::mem::replace(&mut self.place(at).left, Left::Is(last)),
                Some(at),
            )
        };
        match left {
            Left::Is(l) => self.place(l).right = Some(first),
            Left::Start(_) => {}
        }
        if let Some(r) = right {
            self.place(r).left = Left::Is(last);
        }
        self.ops.extend((first.0 / 2..=last.0 / 2).map(|k| Place {
            left: if k == first.0 / 2 { left } else { Left::Is(At::op(k - 1)) },
            right: if k == last.0 / 2 { right } else { Some(At::op(k + 1)) },
            deleted: false,
        }));
    }

    /// The next op inserts nothing.
    fn skip(&mut self) {
        self.ops.push(Text::alone(At::op(self.ops.len())));
    }

    /// The nearest element before `x` that is not deleted. Between pieces it goes by what an
    /// outside element was typed after (`old`), on which all who hold that one agree.
    fn before<E>(
        &mut self,
        mut x: At,
        old: &dyn Fn(&Id) -> Result<Option<Id>, E>,
    ) -> Result<Option<At>, E> {
        for _ in 0..=LIMIT {
            x = match self.place(x).left {
                Left::Is(q) => q,
                Left::Start(s) if s.0.is_multiple_of(2) => return Ok(None),
                Left::Start(s) => match old(&self.outside[s.0 / 2].0)? {
                    Some(p) => self.outside(&p),
                    None => return Ok(None),
                },
            };
            if !self.place(x).deleted {
                return Ok(Some(x));
            }
        }
        Ok(None)
    }
}

/// Where the last step left off.
#[derive(Debug, Clone, Copy)]
enum There {
    Nowhere,
    /// At this element.
    On(At),
    /// Where it removed text, of which this was the first.
    Hole(At),
}

impl There {
    /// What a step of this kind goes on from.
    fn target<E>(
        self,
        kind: usize,
        text: &mut Text,
        old: &dyn Fn(&Id) -> Result<Option<Id>, E>,
    ) -> Result<Option<At>, E> {
        match self {
            There::Nowhere => Ok(None),
            There::On(at) => Ok(Some(at)),
            There::Hole(low) if kind == BEFORE => Ok(Some(low)),
            There::Hole(low) => text.before(low, old),
        }
    }
}

// ---- writing ----------------------------------------------------------------

/// The ops in an order they can have been made in, a function of their set alone: after an op, one
/// that waited only for it, by the smallest id; else back to the last place where there was more.
fn order(ops: &[(Id, &HashNode)], at: &FxHashMap<Id, usize>) -> Vec<usize> {
    let refs = |i: usize| ops[i].1.iter_refs().filter_map(|r| at.get(r).copied());
    // The ops that refer to each: `on[start[i]..start[i + 1]]`.
    let mut start = vec![0; ops.len() + 1];
    let mut lacks = vec![0; ops.len()];
    for (i, lacks) in lacks.iter_mut().enumerate() {
        for r in refs(i) {
            start[r + 1] += 1;
            *lacks += 1;
        }
    }
    for i in 0..ops.len() {
        start[i + 1] += start[i];
    }
    let (mut on, mut next) = (vec![0; start[ops.len()]], start.clone());
    for i in 0..ops.len() {
        for r in refs(i) {
            on[next[r]] = i;
            next[r] += 1;
        }
    }
    let last_first = |v: &mut [usize]| v.sort_unstable_by_key(|&i| std::cmp::Reverse(ops[i].0));
    let mut open: Vec<usize> = (0..ops.len()).filter(|&i| lacks[i] == 0).collect();
    last_first(&mut open);
    let mut order = Vec::with_capacity(ops.len());
    while let Some(i) = open.pop() {
        order.push(i);
        let more = open.len();
        for &j in &on[start[i]..start[i + 1]] {
            lacks[j] -= 1;
            if lacks[j] == 0 {
                open.push(j);
            }
        }
        last_first(&mut open[more..]);
    }
    order
}

/// Ops one after another that are written as one.
struct Step {
    kind: usize,
    from: usize,
    to: usize,
    /// The anchor of its first letter, or the last in the text of the elements it removes. Ops of other
    /// kinds have none.
    target: Option<Id>,
    /// The op before it, and whether the target is where that left off.
    prev: Option<Id>,
    goes_on: bool,
}

/// Whether an op has seen just `prev`, and says so by its pins alone or by what it names.
fn saw_just(n: &HashNode, prev: Option<Id>) -> bool {
    prev.is_some_and(|p| match n.pins.len() {
        0 => n.iter_refs().any(|r| *r == p),
        1 => n.pins.contains(&p),
        _ => false,
    })
}

/// The bundle of these ops, each once, of the object at `origin`.
pub fn write(ops: &[(Id, &HashNode)], origin: &Id, typed_after: TypedAfter) -> Vec<u8> {
    let at: FxHashMap<Id, usize> = ops
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (*id, i))
        .collect();
    let order = order(ops, &at);
    let node = |k: usize| ops[order[k]].1;
    let mut place = vec![0; ops.len()];
    order.iter().zip(0..).for_each(|(&i, k)| place[i] = k);
    let old = |id: &Id| Ok::<_, Infallible>(typed_after(id).filter(|p| !at.contains_key(p)));
    let mut text = Text::default();
    let find = |id: &Id, text: &mut Text| match at.get(id) {
        Some(&i) => At::op(place[i]),
        None => text.outside(id),
    };

    let mut steps: Vec<Step> = Vec::new();
    let (mut k, mut prev, mut there) = (0, None, There::Nowhere);
    while k < order.len() {
        let from = k;
        k += 1;
        // (What the step does to the text is done after it.)
        let (kind, target, removed) = match &node(from).op {
            Op::Insert {
                at,
                payload: Payload::Char(_),
            } => {
                while k < order.len()
                    && node(k).pins.is_empty()
                    && typed_on(node(k)) == Some(ops[order[k - 1]].0)
                {
                    k += 1;
                }
                (
                    if at.is_after() { AFTER } else { BEFORE },
                    Some(*at.id()),
                    Vec::new(),
                )
            }
            Op::Remove(first) => {
                let mut all = vec![find(first, &mut text)];
                let mut end = *first;
                let next = |k: usize| match order.get(k).map(|&i| ops[i].1) {
                    Some(n) if n.pins.iter().eq([&ops[order[k - 1]].0]) => match n.op {
                        Op::Remove(t) => Some(t),
                        _ => None,
                    },
                    _ => None,
                };
                while let Some(t) = next(k)
                    && let t = find(&t, &mut text)
                    && text.before(all[all.len() - 1], &old) == Ok(Some(t))
                {
                    all.push(t);
                    k += 1;
                }
                let forward = all.len() == 1;
                while forward
                    && let Some(id) = next(k)
                    && let t = find(&id, &mut text)
                    && text.before(t, &old) == Ok(Some(all[all.len() - 1]))
                {
                    all.push(t);
                    end = id;
                    k += 1;
                }
                let kind = if forward && all.len() > 1 { REMOVES_FORWARD } else { REMOVES };
                if kind == REMOVES_FORWARD {
                    all.reverse(); // from its end back, either way
                }
                (kind, Some(end), all)
            }
            _ => (OTHER, None, Vec::new()),
        };
        let Ok(goes_on) = there.target(kind, &mut text, &old);
        let goes_on = target.is_some_and(|t| goes_on == Some(find(&t, &mut text)));
        steps.push(Step {
            kind,
            from,
            to: k,
            target,
            prev,
            goes_on,
        });
        there = match &node(from).op {
            Op::Insert { at, payload } => {
                let at_ = find(at.id(), &mut text);
                text.insert(k - from, at_, at.is_after());
                match payload {
                    Payload::Char(_) => There::On(At::op(k - 1)),
                    Payload::Id(_) => There::Nowhere,
                }
            }
            _ => {
                (from..k).for_each(|_| text.skip());
                removed.iter().for_each(|t| text.place(*t).deleted = true);
                removed.last().map_or(There::Nowhere, |low| There::Hole(*low))
            }
        };
        prev = Some(ops[order[k - 1]].0);
    }

    // What is named and not here, the first named last: the first step goes on from it.
    let mut listed: Vec<Id> = Vec::new();
    let mut seen = BTreeSet::from([*origin]);
    for s in &steps {
        let n = node(s.from);
        let pins = n.pins.iter().filter(|_| !saw_just(n, s.prev));
        let named = n
            .iter_refs()
            .filter(|r| s.target.is_none() && !n.pins.contains(r));
        let target = s.target.iter().filter(|_| !s.goes_on);
        for id in pins.chain(target).chain(named) {
            if !at.contains_key(id) && seen.insert(*id) {
                listed.push(*id);
            }
        }
    }
    listed.reverse();
    let start = *listed.last().unwrap_or(origin);
    if let Some(s) = steps.first_mut() {
        (s.prev, s.goes_on) = (Some(start), s.target == Some(start));
    }

    let mut buf = Vec::new();
    encode_varint(listed.len(), &mut buf);
    listed.iter().for_each(|id| encode_id(id, &mut buf));
    let letter = |k: usize| match node(k).op {
        Op::Insert {
            payload: Payload::Char(c),
            ..
        } => Some(c),
        _ => None,
    };
    let text: String = (0..order.len()).filter_map(letter).collect();
    encode_varint(text.len(), &mut buf);
    buf.extend_from_slice(text.as_bytes());
    // Every id has a number: the origin, the listed ones, the ops.
    let outside: FxHashMap<&Id, usize> = std::iter::once(origin).chain(&listed).zip(0..).collect();
    let mut number = vec![0; ops.len()];
    order
        .iter()
        .zip(outside.len()..)
        .for_each(|(&i, n)| number[i] = n);
    for s in &steps {
        let (first, me) = (node(s.from), outside.len() + s.from);
        let back = |id: &Id| me - at.get(id).map_or_else(|| outside[id], |&i| number[i]);
        let put = |id: &Id, buf: &mut Vec<u8>| encode_varint(back(id), buf);
        // The nearest first.
        let put_all = |ids: &BTreeSet<Id>, buf: &mut Vec<u8>| {
            let mut all: Vec<usize> = ids.iter().map(back).collect();
            all.sort_unstable();
            encode_varint(all.len(), buf);
            all.into_iter().for_each(|n| encode_varint(n, buf));
        };
        let count = match s.kind {
            AFTER | BEFORE => (s.from..s.to).filter_map(letter).map(char::len_utf8).sum(),
            _ => s.to - s.from,
        };
        let pins = !saw_just(first, s.prev);
        // (One is the usual count.)
        let head = s.kind
            + usize::from(pins) * PINS
            + usize::from(s.goes_on) * THERE
            + if count == 1 { 0 } else { count * COUNT };
        encode_varint(head, &mut buf);
        if pins {
            put_all(&first.pins, &mut buf);
        }
        if let Some(t) = s.target.as_ref().filter(|_| !s.goes_on) {
            put(t, &mut buf);
        }
        if s.target.is_none() {
            encode_op_with(
                &first.op,
                &mut buf,
                &mut |id, buf| put(id, buf),
                &mut |ids, buf| put_all(ids, buf),
            );
        }
    }
    buf
}

// ---- reading ----------------------------------------------------------------

/// A bundle as it is written: its form is right, and every reference is to something before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle<'a> {
    bytes: &'a [u8],
    outside: Vec<Id>,
    steps: Vec<Read<'a>>,
}

/// References are numbers: 0 is the origin, then come the listed ids, then the ops.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Read<'a> {
    /// None: it saw just the op before.
    pins: Option<Vec<usize>>,
    /// None: where the last step left off.
    target: Option<usize>,
    what: What<'a>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum What<'a> {
    Text { after: bool, text: &'a str },
    Removes { count: usize, forward: bool },
    Other(&'a [u8]),
}

/// Why a bundle's ops cannot be had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unread {
    Refused(DecodeError),
    /// It is about text from outside the bundle, and this element of it is not here (yet).
    Missing(Id),
}

impl From<DecodeError> for Unread {
    fn from(e: DecodeError) -> Self {
        Unread::Refused(e)
    }
}

/// A reference by the op with number `me`.
fn read_ref(c: &mut Cursor, me: usize) -> Result<usize, DecodeError> {
    let back = c.step(decode_varint)?;
    if back == 0 {
        Err(DecodeError::Unresolved)
    } else {
        me.checked_sub(back).ok_or(DecodeError::Unresolved)
    }
}

fn read_refs(c: &mut Cursor, me: usize) -> Result<Vec<usize>, DecodeError> {
    (0..c.count(1)?).map(|_| read_ref(c, me)).collect()
}

fn tell(node: HashNode, ids: &mut Vec<Id>, ops: &mut Vec<(Id, HashNode)>) -> Id {
    let id = node.id();
    ids.push(id);
    ops.push((id, node));
    id
}

impl<'a> Bundle<'a> {
    pub fn read(bytes: &'a [u8]) -> Result<Self, DecodeError> {
        let mut c = Cursor { bytes, pos: 0 };
        let outside = (0..c.count(32)?)
            .map(|_| c.step(decode_id))
            .collect::<Result<Vec<Id>, _>>()?;
        let len = c.step(decode_varint)?;
        let mut unread = std::str::from_utf8(c.take(len)?).map_err(|_| DecodeError::InvalidUtf8)?;
        let (mut steps, mut me) = (Vec::new(), outside.len() + 1);
        while c.pos < bytes.len() {
            let head = c.step(decode_varint)?;
            let (kind, count) = (head % KINDS, head / COUNT);
            let pins = if head & PINS != 0 {
                Some(read_refs(&mut c, me)?)
            } else {
                None
            };
            let other = kind == OTHER && count == 0;
            let target = if other || head & THERE != 0 {
                None
            } else {
                Some(read_ref(&mut c, me)?)
            };
            let (what, n) = match kind {
                AFTER | BEFORE => {
                    let (text, rest) = unread
                        .split_at_checked(count.max(1))
                        .ok_or(DecodeError::InvalidUtf8)?;
                    unread = rest;
                    (
                        What::Text {
                            after: kind == AFTER,
                            text,
                        },
                        text.chars().count(),
                    )
                }
                _ if other => {
                    // (Read for its form alone, with other ids in the place of its references.)
                    let start = c.pos;
                    let id = |n: usize| {
                        let mut id = [0xEE; 32];
                        id[..8].copy_from_slice(&(n as u64).to_le_bytes());
                        Id(id)
                    };
                    decode_op_with(&mut c, &mut |c| Ok(id(read_ref(c, me)?)), &mut |c| {
                        Ok(read_refs(c, me)?.into_iter().map(id).collect())
                    })?;
                    (What::Other(&bytes[start..c.pos]), 1)
                }
                _ => (
                    What::Removes {
                        count: count.max(1),
                        forward: kind == REMOVES_FORWARD,
                    },
                    count.max(1),
                ),
            };
            me = me.checked_add(n).ok_or(DecodeError::InvalidSpan(n))?;
            steps.push(Read { pins, target, what });
        }
        if !unread.is_empty() {
            return Err(DecodeError::NotCanonical);
        }
        Ok(Bundle {
            bytes,
            outside,
            steps,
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
        let counts = self.steps.iter().map(|s| {
            if let What::Removes { count, .. } = s.what {
                count
            } else {
                0
            }
        });
        counts.fold(0, usize::saturating_add)
    }

    /// Whether any of it writes or removes text.
    pub(crate) fn has_text(&self) -> bool {
        self.steps.iter().any(|s| !matches!(s.what, What::Other(_)))
    }

    /// Its ops, each after those of them it refers to.
    pub fn ops(&self, origin: &Id, typed_after: TypedAfter) -> Result<Vec<(Id, HashNode)>, Unread> {
        let outside = self.outside.len() + 1;
        let mut ids: Vec<Id> = std::iter::once(origin)
            .chain(&self.outside)
            .copied()
            .collect();
        let mut ops: Vec<(Id, HashNode)> = Vec::new();
        let mut text = Text::default();
        // By number.
        let find = |n: usize, ids: &[Id], text: &mut Text| match n.checked_sub(outside) {
            Some(k) => At::op(k),
            None => text.outside(&ids[n]),
        };
        let mut there = There::On(text.outside(&ids[outside - 1]));
        // The ids of its ops, if it builds on text of others at all.
        let (mut own, mut known): (FxHashSet<Id>, usize) = (FxHashSet::default(), outside);
        for s in &self.steps {
            if outside > 1 {
                own.extend(&ids[known..]);
                known = ids.len();
            }
            let prev = ids[ids.len() - 1];
            // (An op of the bundle is no answer.)
            let old = |id: &Id| match typed_after(id) {
                Some(p) => Ok(Some(p).filter(|p| !own.contains(p))),
                // (The object's origin is no text to wait for.)
                None if id == origin => Ok(None),
                None => Err(Unread::Missing(*id)),
            };
            let id_of = |at: At, text: &Text| {
                if at.0.is_multiple_of(2) {
                    ops[at.0 / 2].0
                } else {
                    text.outside[at.0 / 2].0
                }
            };
            let pins = |named: &dyn Fn(&Id) -> bool| match &s.pins {
                Some(pins) => pins.iter().map(|&n| ids[n]).collect(),
                None if named(&prev) => BTreeSet::new(),
                None => BTreeSet::from([prev]),
            };
            let target = |kind: usize, text: &mut Text| match s.target {
                Some(n) => Ok(find(n, &ids, text)),
                None => there
                    .target(kind, text, &old)?
                    .ok_or(Unread::Refused(DecodeError::Unresolved)),
            };
            match s.what {
                What::Text { after, text: letters } => {
                    let place = target(if after { AFTER } else { BEFORE }, &mut text)?;
                    let at = id_of(place, &text);
                    let mut pins = pins(&|p| *p == at);
                    let mut at = if after {
                        Anchor::After(at)
                    } else {
                        Anchor::Before(at)
                    };
                    let from = ops.len();
                    for c in letters.chars() {
                        let node = HashNode {
                            pins: std::mem::take(&mut pins),
                            op: Op::Insert {
                                at,
                                payload: Payload::Char(c),
                            },
                        };
                        if !node.pins.is_empty() {
                            validate_node(&node)?;
                        }
                        at = Anchor::After(tell(node, &mut ids, &mut ops));
                    }
                    text.insert(ops.len() - from, place, after);
                    there = There::On(At::op(ops.len() - 1));
                }
                What::Removes { count, forward } => {
                    let mut stretch = vec![target(REMOVES, &mut text)?];
                    let origin = text.outside(origin);
                    for _ in 1..count {
                        let next = text.before(stretch[stretch.len() - 1], &old)?;
                        stretch.push(
                            next.filter(|at| *at != origin)
                                .ok_or(DecodeError::InvalidSpan(count))?,
                        );
                    }
                    let mut targets: Vec<Id> = stretch.iter().map(|at| id_of(*at, &text)).collect();
                    if forward {
                        targets.reverse();
                    }
                    let mut pins = pins(&|p| *p == targets[0]);
                    for t in targets {
                        let node = HashNode {
                            pins: std::mem::take(&mut pins),
                            op: Op::Remove(t),
                        };
                        validate_node(&node)?;
                        pins = BTreeSet::from([tell(node, &mut ids, &mut ops)]);
                        text.skip();
                    }
                    stretch.iter().for_each(|at| text.place(*at).deleted = true);
                    there = There::Hole(stretch[stretch.len() - 1]);
                }
                What::Other(bytes) => {
                    let me = ids.len();
                    let mut last = 0;
                    let op = decode_op_with(
                        &mut Cursor { bytes, pos: 0 },
                        &mut |c| {
                            last = read_ref(c, me)?;
                            Ok(ids[last])
                        },
                        &mut |c| Ok(read_refs(c, me)?.into_iter().map(|n| ids[n]).collect()),
                    )?;
                    let bare = HashNode {
                        pins: BTreeSet::new(),
                        op,
                    };
                    let node = HashNode {
                        pins: pins(&|p| bare.iter_refs().any(|r| r == p)),
                        op: bare.op,
                    };
                    validate_node(&node)?;
                    if let Op::Insert { at, .. } = &node.op {
                        // (Its anchor is the one reference it has.)
                        let place = find(last, &ids, &mut text);
                        text.insert(1, place, at.is_after());
                    } else {
                        text.skip();
                    }
                    tell(node, &mut ids, &mut ops);
                    there = There::Nowhere;
                }
            }
        }
        Ok(ops)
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

    fn by_hand(ids: &[Id], text: &str, steps: &[u8]) -> Vec<u8> {
        let mut b = vec![ids.len() as u8];
        ids.iter().for_each(|id| encode_id(id, &mut b));
        b.push(text.len() as u8);
        [&b, text.as_bytes(), steps].concat()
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

    /// Goes to the end after deleting a letter. In the numbers: the origin 0, then the ops in order.
    #[test]
    fn what_was_just_done_is_not_written() {
        let mut seq = typed("abc");
        seq.remove(0);
        seq.insert(2, 'd');
        #[rustfmt::skip]
        let by_hand = by_hand(&[], "abcd", &[
            THERE + 3 * COUNT, // three letters after the origin
            REMOVES, 3,        // of the op three back
            AFTER, 2,          // a letter after the op two back
        ].map(|n| n as u8));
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
        assert_eq!(bundle.outside().len(), 3);
        assert_eq!(
            BTreeSet::from_iter(bundle.outside().iter().copied()),
            BTreeSet::from([first, sixth, last])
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

    /// Every way of deleting is one step, and arrives as the same ops.
    #[test]
    fn removes_of_a_stretch_are_one_step() {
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
                2,
            ),
        ];
        for (name, edit, steps) in cases {
            let mut seq = typed(&"0123456789".repeat(600));
            let (before, mut other) = (seq.clock(), seq.clone());
            edit(&mut seq);
            let bytes = since(&seq, &before);
            let bundle = Bundle::read(&bytes).unwrap();
            assert_eq!(bundle.steps.len(), steps, "{name}");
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

    /// Edits, and the steps they are written as.
    #[test]
    fn steps_follow_the_text() {
        type Edit = fn(&mut HashSeq);
        let cases: [(&str, Edit, &str, &[u8]); 5] = [
            (
                "abc",
                |s| {
                    s.remove(1);
                    s.insert(1, 'x');
                },
                "abcx",
                &[56, 2, 2, 9],
            ),
            (
                "ac",
                |s| {
                    s.insert(1, 'b');
                    s.remove_batch(0, 3);
                },
                "acb",
                &[40, 9, 50, 2],
            ),
            (
                "ac",
                |s| {
                    s.insert(1, 'b');
                    (0..3).for_each(|_| s.remove(0));
                },
                "acb",
                &[40, 9, 51, 2],
            ),
            (
                "abc",
                |s| {
                    s.remove(1);
                    s.insert(2, 'd');
                    s.remove_batch(0, 3);
                },
                "abcd",
                &[56, 2, 2, 0, 2, 58],
            ),
            (
                "abc",
                |s| {
                    s.remove(1);
                    s.remove_batch(0, 2);
                },
                "abc",
                &[56, 43, 10],
            ),
        ];
        for (text, edit, letters, steps) in cases {
            let mut seq = typed(text);
            edit(&mut seq);
            let bytes = encode_hashseq(&seq);
            assert_eq!(bytes[32..], by_hand(&[], letters, steps), "{letters}");
            assert_eq!(decode_hashseq_strict(&bytes).unwrap(), seq, "{letters}");
        }
    }

    /// `seq` as it is after `edit`, sent to one that has it from before: how many steps that takes.
    fn arrives(seq: &mut HashSeq, edit: impl FnOnce(&mut HashSeq)) -> usize {
        let (before, mut other) = (seq.clock(), seq.clone());
        edit(seq);
        let bytes = since(seq, &before);
        let bundle = Bundle::read(&bytes).unwrap();
        other.apply_bundle(&bundle).unwrap();
        assert_eq!(encode_hashseq(&other), encode_hashseq(seq));
        assert_eq!(decode_hashseq_strict(&encode_hashseq(seq)).unwrap(), *seq);
        bundle.steps.len()
    }

    #[test]
    fn deleted_text_is_passed_up_to_a_limit() {
        for (n, steps) in [(LIMIT, 1), (LIMIT + 1, 2)] {
            let mut seq = typed(&"x".repeat(n + 2));
            seq.remove_batch(1, n);
            let all = encode_hashseq(&seq);
            let had = Bundle::read(&all[32..]).unwrap().steps.len();
            seq.remove_batch(0, 2);
            let all = encode_hashseq(&seq);
            assert_eq!(Bundle::read(&all[32..]).unwrap().steps.len(), had + steps);
            assert_eq!(decode_hashseq_strict(&all).unwrap(), seq);
        }
    }

    /// What the sender knows to be deleted, but not by this delta, the receiver may not know.
    #[test]
    fn a_step_ends_at_what_was_deleted_elsewhere() {
        let mut seq = typed("hello world");
        seq.remove_batch(4, 3);
        assert_eq!(arrives(&mut seq, |s| _ = s.remove_batch(2, 4)), 2);
    }

    #[test]
    fn removes_go_across_values_and_moved_text() {
        let mut seq = typed("hello world");
        let steps = arrives(&mut seq, |s| {
            s.insert_value(5, oid(9));
            s.remove_batch(3, 5);
        });
        assert_eq!(steps, 2);
        let mut seq = typed("hello world");
        arrives(&mut seq, |s| {
            let (a, z) = (s.id_at(2).unwrap(), s.id_at(8).unwrap());
            s.move_element(a, Anchor::After(z)).unwrap();
            s.remove_batch(1, 9);
        });
    }

    #[test]
    fn two_delete_the_same_text() {
        let (mut a, mut b) = (typed("hello world"), typed("hello world"));
        let before = a.clock();
        a.remove_batch(2, 5);
        b.remove_batch(4, 5);
        b.insert(4, '!');
        let (from_a, from_b) = (since(&a, &before), since(&b, &before));
        a.apply_bundle(&Bundle::read(&from_b).unwrap()).unwrap();
        b.apply_bundle(&Bundle::read(&from_a).unwrap()).unwrap();
        let bytes = encode_hashseq(&a);
        assert_eq!(encode_hashseq(&b), bytes);
        assert_eq!(decode_hashseq_strict(&bytes).unwrap(), a);
        assert_eq!(a.iter().collect::<String>(), "he!ld");
    }

    /// The text such a removal crosses is typed before a letter that has not come: it waits for that.
    #[test]
    fn a_delta_waits_for_any_text_it_crosses() {
        let mut seq = typed("ab");
        let start = seq.clone();
        seq.insert(2, 'c');
        let (letter, had) = (since(&seq, &start.clock()), seq.clock());
        seq.insert_batch(2, "xy".chars()); // before the c
        seq.remove_batch(1, 4);
        let bytes = since(&seq, &had);
        let bundle = Bundle::read(&bytes).unwrap();
        for late in [false, true] {
            let mut other = start.clone();
            let letter = Bundle::read(&letter).unwrap();
            let both = if late { [&bundle, &letter] } else { [&letter, &bundle] };
            for b in both {
                other.apply_bundle(b).unwrap();
            }
            assert_eq!(encode_hashseq(&other), encode_hashseq(&seq), "{late}");
            assert_eq!(other.waiting(), 0);
        }
    }

    /// Whichever way they go, only the end of the stretch is named.
    #[test]
    fn removes_list_one_id() {
        for forward in [false, true] {
            let mut seq = typed("hello world");
            seq.insert(0, '>'); // (so that the end is not the last op)
            let before = seq.clock();
            for k in 0..4 {
                seq.remove(if forward { 3 } else { 6 - k });
            }
            let bytes = since(&seq, &before);
            assert_eq!(
                Bundle::read(&bytes).unwrap().outside().len(),
                2,
                "{forward}"
            );
        }
    }

    #[test]
    fn stretches_that_are_none_are_refused() {
        let mut seq = typed("abc");
        let (first, last) = (seq.id_at(0).unwrap(), seq.id_at(2).unwrap());
        let mut apply = |id: Id, steps: &[usize]| {
            let mut bytes = Vec::new();
            steps.iter().for_each(|&n| encode_varint(n, &mut bytes));
            seq.apply_bundle(&Bundle::read(&by_hand(&[id], "", &bytes))?)
        };
        // Past the start of the text, and what no text is long enough for.
        for n in [4, usize::MAX / COUNT] {
            assert_eq!(
                apply(last, &[REMOVES + THERE + n * COUNT]),
                Err(DecodeError::InvalidSpan(n))
            );
        }
        // One whose pin repeats what it removes.
        assert_eq!(
            apply(first, &[REMOVES + PINS, 1, 1, 1]),
            Err(DecodeError::RedundantPin)
        );
        assert_eq!(apply(last, &[REMOVES + THERE + 3 * COUNT]), Ok(3));
        assert_eq!(seq.len(), 0);
    }

    #[test]
    fn malformed_bundles_are_refused() {
        const A: u8 = THERE as u8; // a letter after the origin
        assert_eq!(alone(&by_hand(&[], "a", &[A])).unwrap().len(), 1);
        let value = [&[OTHER as u8, 1, 1, 1][..], &[7; 32], &[A]].concat();
        let put = [&[(OTHER + PINS) as u8, 0, 4][..], &[3; 64], &[0]].concat();
        let cases: [(&str, &str, &[u8], DecodeError); 10] = [
            ("text of no step", "ab", &[A], DecodeError::NotCanonical),
            ("a step of no text", "", &[A], DecodeError::InvalidUtf8),
            ("half a letter", "é", &[A, A], DecodeError::InvalidUtf8),
            (
                "a kind of none",
                "",
                &[OTHER as u8, 8],
                DecodeError::InvalidOpTag(8),
            ),
            ("on itself", "a", &[AFTER as u8, 0], DecodeError::Unresolved),
            (
                "on what is before all",
                "a",
                &[AFTER as u8, 2],
                DecodeError::Unresolved,
            ),
            (
                "after what leaves off nowhere",
                "a",
                &value,
                DecodeError::Unresolved,
            ),
            (
                "past the start",
                "a",
                &[A, (REMOVES + THERE + 3 * COUNT) as u8],
                DecodeError::InvalidSpan(3),
            ),
            (
                "pins its anchor",
                "a",
                &[PINS as u8 + A, 1, 1],
                DecodeError::RedundantPin,
            ),
            ("no references", "", &put, DecodeError::NoRefs),
        ];
        for (name, text, steps, e) in cases {
            assert_eq!(alone(&by_hand(&[], text, steps)), Err(e.into()), "{name}");
        }
        // Counts are not believed.
        for bytes in [vec![0xFF; 9], [&[0][..], &[0xFF; 9], &[1]].concat()] {
            assert!(Bundle::read(&bytes).is_err());
        }
    }

    /// Two letters in a row as two steps are read, and are not what is written for them.
    #[test]
    fn only_one_form_is_canonical() {
        let bytes = [&oid(1).0[..], &by_hand(&[], "ab", &[THERE as u8; 2])].concat();
        assert_eq!(decode_hashseq(&bytes).unwrap(), typed("ab"));
        assert_eq!(
            decode_hashseq_strict(&bytes),
            Err(DecodeError::NotCanonical)
        );
    }

    /// A letter by the id of its value is that letter.
    #[test]
    fn a_letter_by_its_id_is_a_letter() {
        let mut step = vec![OTHER as u8, 1, 1, 1];
        encode_id(&crate::value::char_value_id('z'), &mut step);
        let ops = alone(&by_hand(&[], "", &step)).unwrap();
        assert_eq!(ops[0].1.op, Op::insert_after(oid(1), 'z'));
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
