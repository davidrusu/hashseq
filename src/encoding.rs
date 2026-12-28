use std::collections::{BTreeMap, BTreeSet, HashMap};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::hashkv::HashKv;
use crate::hashseq::Loc;
use crate::hashweb::{DeltaGroup, HashWeb};
use crate::run::{RemoveSpan, RunError};
use crate::{Anchor, HashNode, HashSeq, Id, InternedId, Op, Payload, Run};
use crate::{Clock, HashWebClock, Outcome};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    UnexpectedEof,
    InvalidVarint,
    InvalidUtf8,
    InvalidOpTag(u8),
    EmptyRun,
    InvalidIdIndex(usize),
    /// A node's pins repeat an id one of its roles already names; nodes are
    /// stored normalized (`pins = refs ∖ named`) and the wire form must be.
    RedundantPin,
    /// A node with no refs at all (GRAMMAR_SPEC Part A: `ref_count = 0` is
    /// malformed) — it would anchor nowhere yet apply as a permanent tip.
    NoRefs,
    /// A run block's interior-deps offset addresses no element after the
    /// first.
    InvalidDepOffset(usize),
    /// A remove span of this many removes: none, or past `MAX_PACKED_RUN`.
    InvalidSpan(usize),
    /// The bytes decode but are not the canonical encoding of their op set
    /// (strict acceptance mode, ENCODING_SPEC.md).
    NotCanonical,
}

impl From<RunError> for DecodeError {
    fn from(e: RunError) -> Self {
        match e {
            RunError::Empty => DecodeError::EmptyRun,
            RunError::RedundantDep => DecodeError::RedundantPin,
            RunError::DepOffsetOutOfRange(off) => DecodeError::InvalidDepOffset(off),
        }
    }
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::UnexpectedEof => write!(f, "unexpected end of input"),
            DecodeError::InvalidVarint => write!(f, "invalid varint encoding"),
            DecodeError::InvalidUtf8 => write!(f, "invalid UTF-8 encoding"),
            DecodeError::InvalidOpTag(tag) => write!(f, "invalid operation tag: {}", tag),
            DecodeError::EmptyRun => write!(f, "run string cannot be empty"),
            DecodeError::InvalidIdIndex(idx) => write!(f, "invalid ID index: {}", idx),
            DecodeError::RedundantPin => write!(f, "pins repeat an id the op names"),
            DecodeError::NoRefs => write!(f, "node has no refs"),
            DecodeError::InvalidDepOffset(off) => {
                write!(f, "interior deps offset {} is outside the run", off)
            }
            DecodeError::InvalidSpan(n) => write!(f, "a remove span of {} removes", n),
            DecodeError::NotCanonical => write!(f, "bytes are not a canonical snapshot"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Byte cursor for decoding: threads the position through the
/// `fn(&[u8]) -> (value, consumed)` decoders below via `step`.
struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn step<T>(
        &mut self,
        f: impl FnOnce(&[u8]) -> Result<(T, usize), DecodeError>,
    ) -> Result<T, DecodeError> {
        let (v, n) = f(&self.bytes[self.pos..])?;
        self.pos += n;
        Ok(v)
    }

    fn byte(&mut self) -> Result<u8, DecodeError> {
        let b = *self.bytes.get(self.pos).ok_or(DecodeError::UnexpectedEof)?;
        self.pos += 1;
        Ok(b)
    }

    /// A wire-supplied element count, checked against the bytes left: each
    /// element costs at least `min_bytes` to encode, so a count the input
    /// cannot possibly carry is `UnexpectedEof` up front rather than a
    /// pre-allocation sized by an untrusted varint.
    /// The next `len` bytes, or `UnexpectedEof` — including when `len` is
    /// large enough that `pos + len` would wrap.
    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(DecodeError::UnexpectedEof)?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or(DecodeError::UnexpectedEof)?;
        self.pos = end;
        Ok(slice)
    }

    fn count(&mut self, min_bytes: usize) -> Result<usize, DecodeError> {
        let n = self.step(decode_varint)?;
        let remaining = self.bytes.len().saturating_sub(self.pos);
        if n > remaining / min_bytes.max(1) {
            return Err(DecodeError::UnexpectedEof);
        }
        Ok(n)
    }
}

/// Wire nodes must arrive in the stored form (`pins = refs ∖ named`): a
/// pin that repeats a named id would hash to the same id yet re-encode to
/// different bytes, so it is rejected rather than silently accepted. And
/// every node commits to at least one ref (GRAMMAR_SPEC Part A): a
/// ref-less node (an empty Remove, a Put/Place with no pins and nothing
/// overwritten) would apply as a permanent tip and re-encode byte-identical,
/// shipping to every peer. Run blocks are immune (their anchor is a ref).
fn validate_node(node: &HashNode) -> Result<(), DecodeError> {
    if !node.is_normalized() {
        return Err(DecodeError::RedundantPin);
    }
    if node.iter_refs().next().is_none() {
        return Err(DecodeError::NoRefs);
    }
    Ok(())
}

// Reference-position codecs: the standalone node form writes refs as raw ids,
// the snapshot orphan section writes them positionally. One layout, two codecs.
type PutRef<'f> = dyn FnMut(&Id, &mut Vec<u8>) + 'f;
type PutRefSet<'f> = dyn FnMut(&BTreeSet<Id>, &mut Vec<u8>) + 'f;
type GetRef<'f> = dyn FnMut(&mut Cursor) -> Result<Id, DecodeError> + 'f;
type GetRefSet<'f> = dyn FnMut(&mut Cursor) -> Result<BTreeSet<Id>, DecodeError> + 'f;

// Stream framing tags — the transport tag space (distinct from the GRAMMAR
// kind tags, which live inside node preimages).
const TAG_RUN: u8 = 0x00;
pub(crate) const TAG_INSERT: u8 = 0x01;
pub(crate) const TAG_MOVE: u8 = 0x03;
pub(crate) const TAG_PUT: u8 = 0x04;
pub(crate) const TAG_MARK: u8 = 0x05;
pub(crate) const TAG_PLACE: u8 = 0x06;
/// 0x02 was the remove of a set of targets; nothing reads it any more.
pub(crate) const TAG_REMOVE: u8 = 0x07;
/// A run of removes on the wire (`RemoveSpan`); like `TAG_RUN`, not a node.
const TAG_REMOVE_SPAN: u8 = 0x08;

// --- Varint (LEB128) encoding/decoding ---

pub fn encode_varint(mut value: usize, buf: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// Minimal LEB128 only (GRAMMAR_SPEC canonicality meta-rules): every
/// value has exactly one accepted byte string — no `80 00` for 0, and the
/// 10th byte carries the top bit only (`[0x80×9, 0x7F]` is rejected, not
/// truncated to `1<<63`). Accumulates in u64 so wasm32 sees the same
/// verdicts; a value above `usize::MAX` is invalid there.
pub fn decode_varint(bytes: &[u8]) -> Result<(usize, usize), DecodeError> {
    let mut result: u64 = 0;
    let mut shift = 0;
    let mut pos = 0;

    loop {
        if pos >= bytes.len() {
            return Err(DecodeError::UnexpectedEof);
        }
        let byte = bytes[pos];
        pos += 1;

        if shift == 63 && byte > 1 {
            return Err(DecodeError::InvalidVarint);
        }
        result |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            if pos > 1 && byte == 0 {
                return Err(DecodeError::InvalidVarint);
            }
            let result = usize::try_from(result).map_err(|_| DecodeError::InvalidVarint)?;
            return Ok((result, pos));
        }
        shift += 7;
        if shift >= 64 {
            return Err(DecodeError::InvalidVarint);
        }
    }
}

// --- Id encoding/decoding ---

pub fn encode_id(id: &Id, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&id.0);
}

pub fn decode_id(bytes: &[u8]) -> Result<(Id, usize), DecodeError> {
    if bytes.len() < 32 {
        return Err(DecodeError::UnexpectedEof);
    }
    let mut id = [0u8; 32];
    id.copy_from_slice(&bytes[..32]);
    Ok((Id(id), 32))
}

// --- UTF-8 char encoding/decoding ---

pub fn encode_utf8_char(ch: char, buf: &mut Vec<u8>) {
    let mut tmp = [0u8; 4];
    let encoded = ch.encode_utf8(&mut tmp);
    buf.extend_from_slice(encoded.as_bytes());
}

pub fn decode_utf8_char(bytes: &[u8]) -> Result<(char, usize), DecodeError> {
    if bytes.is_empty() {
        return Err(DecodeError::UnexpectedEof);
    }

    // Determine UTF-8 character length from first byte
    let len = match bytes[0] {
        0x00..=0x7F => 1,
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF7 => 4,
        _ => return Err(DecodeError::InvalidUtf8),
    };

    if bytes.len() < len {
        return Err(DecodeError::UnexpectedEof);
    }

    let s = std::str::from_utf8(&bytes[..len]).map_err(|_| DecodeError::InvalidUtf8)?;
    let ch = s.chars().next().ok_or(DecodeError::InvalidUtf8)?;
    Ok((ch, len))
}

// --- String encoding/decoding ---

pub fn encode_string(s: &str, buf: &mut Vec<u8>) {
    encode_varint(s.len(), buf);
    buf.extend_from_slice(s.as_bytes());
}

pub fn decode_string(bytes: &[u8]) -> Result<(String, usize), DecodeError> {
    let (len, varint_size) = decode_varint(bytes)?;
    let bytes = &bytes[varint_size..];

    if bytes.len() < len {
        return Err(DecodeError::UnexpectedEof);
    }

    let s = std::str::from_utf8(&bytes[..len]).map_err(|_| DecodeError::InvalidUtf8)?;
    Ok((s.to_string(), varint_size + len))
}

// --- Id set encoding/decoding ---

pub fn encode_id_set(ids: &BTreeSet<Id>, buf: &mut Vec<u8>) {
    encode_varint(ids.len(), buf);
    for id in ids {
        encode_id(id, buf);
    }
}

pub fn decode_id_set(bytes: &[u8]) -> Result<(BTreeSet<Id>, usize), DecodeError> {
    let (len, mut pos) = decode_varint(bytes)?;
    let mut ids = BTreeSet::new();

    for _ in 0..len {
        let (id, id_size) = decode_id(&bytes[pos..])?;
        ids.insert(id);
        pos += id_size;
    }

    Ok((ids, pos))
}

// --- Run encoding/decoding ---

// First-op tag for wire-format runs. Internal-storage runs in encode_hashseq
// always use After and omit the tag for compactness.
const RUN_OP_AFTER: u8 = 0x00;
const RUN_OP_BEFORE: u8 = 0x01;

pub fn encode_run(run: &Run, buf: &mut Vec<u8>) {
    buf.push(match run.at {
        Anchor::After(_) => RUN_OP_AFTER,
        Anchor::Before(_) => RUN_OP_BEFORE,
    });
    encode_id(run.at.id(), buf);
    encode_id_set(&run.first_pins, buf);
    encode_string(&run.run, buf);
    // Interior extra-deps: varint count + (varint offset, id_set) entries,
    // ascending offsets (BTreeMap iteration order).
    encode_varint(run.interior_pins.len(), buf);
    for (offset, deps) in &run.interior_pins {
        encode_varint(*offset, buf);
        encode_id_set(deps, buf);
    }
}

/// Decode a run body after its first-op tag: `anchor ‖ first_extra_deps ‖
/// text ‖ interior deps`. Shared by the standalone form (raw ids) and the
/// snapshot run block (positional refs).
fn decode_run_with(
    c: &mut Cursor,
    at: Anchor,
    ref_set: &mut GetRefSet,
) -> Result<Run, DecodeError> {
    let first_pins = ref_set(c)?;
    let text = c.step(decode_string)?;
    let num_interior = c.step(decode_varint)?;
    let mut interior_pins = BTreeMap::new();
    for _ in 0..num_interior {
        let offset = c.step(decode_varint)?;
        interior_pins.insert(offset, ref_set(c)?);
    }
    Ok(Run::from_text(at, first_pins, &text, interior_pins)?)
}

pub fn decode_run(bytes: &[u8]) -> Result<(Run, usize), DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };
    let anchor = match c.byte()? {
        RUN_OP_AFTER => Anchor::After(c.step(decode_id)?),
        RUN_OP_BEFORE => Anchor::Before(c.step(decode_id)?),
        other => return Err(DecodeError::InvalidOpTag(other)),
    };
    let run = decode_run_with(&mut c, anchor, &mut |c| c.step(decode_id_set))?;
    Ok((run, c.pos))
}

// --- HashNode wire + preimage encoding/decoding ---

/// Wire form of a value payload (GRAMMAR_SPEC.md Part B "value elision"):
/// `0x00 len artifact_bytes` inline iff the canonical artifact encoding is at
/// or below the hash size (a rule, not a choice); `0x01 id` otherwise. The
/// preimage always hashes the value id, so this never changes identity.
pub fn encode_payload(p: &Payload, buf: &mut Vec<u8>) {
    match p {
        Payload::Char(c) => {
            let mut tmp = [0u8; 5];
            let artifact = crate::value::char_artifact(*c, &mut tmp);
            buf.push(0x00);
            encode_varint(artifact.len(), buf);
            buf.extend_from_slice(artifact);
        }
        Payload::Id(id) => {
            buf.push(0x01);
            encode_id(id, buf);
        }
    }
}

pub fn decode_payload(bytes: &[u8]) -> Result<(Payload, usize), DecodeError> {
    let (&form, rest) = bytes.split_first().ok_or(DecodeError::UnexpectedEof)?;
    match form {
        0x00 => {
            let (len, mut pos) = decode_varint(rest)?;
            if len > 32 {
                // inline is mandatory-iff-small; larger inline is malformed
                return Err(DecodeError::InvalidOpTag(form));
            }
            let artifact = rest.get(pos..pos + len).ok_or(DecodeError::UnexpectedEof)?;
            pos += len;
            let payload = match crate::value::Value::decode(artifact) {
                Some(crate::value::Value::Char(c)) => Payload::Char(c),
                // Any other (or unknown) inline artifact: commit by derived id.
                _ => Payload::Id(crate::value::value_id_of_bytes(artifact)),
            };
            Ok((payload, 1 + pos))
        }
        0x01 => {
            let (id, n) = decode_id(rest)?;
            // By-id is legal transport even for a small value (the sender
            // may not hold the artifact); resolve it here when this replica
            // can, so one node id has one stored form.
            Ok((Payload::Id(id).resolved(), 1 + n))
        }
        other => Err(DecodeError::InvalidOpTag(other)),
    }
}

/// The Part A canonical preimage (GRAMMAR_SPEC.md identity grammar):
/// `kind ‖ ref_count ‖ refs ‖ body_len ‖ body`, value fields in their
/// preimage form (`value::value_field`).
/// This is the reference encoder that `HashNode::id`'s streaming hasher is
/// locked to by test.
pub fn encode_node_preimage(node: &HashNode, buf: &mut Vec<u8>) {
    use crate::hash_node::{
        KIND_INSERT, KIND_MARK, KIND_MOVE, KIND_PLACE, KIND_PUT, KIND_REMOVE,
        sorted_subset_indices, varint_len,
    };

    let mut refs: Vec<Id> = node.iter_refs().copied().collect();
    refs.sort_unstable();
    refs.dedup();
    let ref_idx = |id: &Id| -> usize {
        refs.binary_search(id)
            .expect("named id is in the refs table")
    };
    let subset_idxs = |set: &BTreeSet<Id>| sorted_subset_indices(&refs, set);
    let field = |id: &Id| {
        let mut out = [0u8; crate::value::VALUE_FIELD_MAX];
        let n = crate::value::value_field(id, &mut out);
        out[..n].to_vec()
    };

    let kind = match &node.op {
        Op::Insert { .. } => KIND_INSERT,
        Op::Remove(_) => KIND_REMOVE,
        Op::Move { .. } => KIND_MOVE,
        Op::Put { .. } => KIND_PUT,
        Op::Mark { .. } => KIND_MARK,
        Op::Place { .. } => KIND_PLACE,
    };
    buf.push(kind);
    encode_varint(refs.len(), buf);
    for r in &refs {
        encode_id(r, buf);
    }

    match &node.op {
        Op::Insert { at, payload } => {
            let packed = (ref_idx(at.id()) << 1) | at.side_bit();
            let f = field(&payload.value_id());
            encode_varint(varint_len(packed) + f.len(), buf); // body_len
            encode_varint(packed, buf);
            buf.extend_from_slice(&f);
        }
        Op::Remove(target) => {
            let t = ref_idx(target);
            encode_varint(1 + varint_len(t), buf); // body_len
            encode_varint(1, buf);
            encode_varint(t, buf);
        }
        Op::Move {
            target,
            to,
            overwrites,
        } => {
            let t = ref_idx(target);
            let packed = (ref_idx(to.id()) << 1) | to.side_bit();
            let idxs = subset_idxs(overwrites);
            let body_len = varint_len(t)
                + varint_len(packed)
                + varint_len(idxs.len())
                + idxs.iter().map(|&i| varint_len(i)).sum::<usize>();
            encode_varint(body_len, buf);
            encode_varint(t, buf);
            encode_varint(packed, buf);
            encode_varint(idxs.len(), buf);
            for i in idxs {
                encode_varint(i, buf);
            }
        }
        Op::Put {
            key,
            value,
            overwrites,
        } => {
            let idxs = subset_idxs(overwrites);
            let (kf, vf) = (field(key), field(value));
            let body_len = kf.len()
                + vf.len()
                + varint_len(idxs.len())
                + idxs.iter().map(|&i| varint_len(i)).sum::<usize>();
            encode_varint(body_len, buf);
            buf.extend_from_slice(&kf);
            buf.extend_from_slice(&vf);
            encode_varint(idxs.len(), buf);
            for i in idxs {
                encode_varint(i, buf);
            }
        }
        Op::Mark {
            start,
            end,
            kind_v,
            value,
            overwrites,
        } => {
            let sp = (ref_idx(start.id()) << 1) | start.side_bit();
            let ep = (ref_idx(end.id()) << 1) | end.side_bit();
            let idxs = subset_idxs(overwrites);
            let (kf, vf) = (field(kind_v), field(value));
            let body_len = varint_len(sp)
                + varint_len(ep)
                + kf.len()
                + vf.len()
                + varint_len(idxs.len())
                + idxs.iter().map(|&i| varint_len(i)).sum::<usize>();
            encode_varint(body_len, buf);
            encode_varint(sp, buf);
            encode_varint(ep, buf);
            buf.extend_from_slice(&kf);
            buf.extend_from_slice(&vf);
            encode_varint(idxs.len(), buf);
            for i in idxs {
                encode_varint(i, buf);
            }
        }
        Op::Place {
            placed_at,
            overwrites,
        } => {
            let idxs = subset_idxs(overwrites);
            let pf = field(placed_at);
            let body_len = pf.len()
                + varint_len(idxs.len())
                + idxs.iter().map(|&i| varint_len(i)).sum::<usize>();
            encode_varint(body_len, buf);
            buf.extend_from_slice(&pf);
            encode_varint(idxs.len(), buf);
            for i in idxs {
                encode_varint(i, buf);
            }
        }
    }
}

/// One wire layout for a whole node — `tag ‖ pins ‖ per-kind fields` — shared
/// by the standalone form (refs as raw ids) and the snapshot orphan section
/// (refs positional). Reference fields go through `ref_`/`ref_set`; value
/// fields (payload, Put key/value, Mark kind/value) always ride raw — values
/// are not references.
fn encode_node_with(
    node: &HashNode,
    buf: &mut Vec<u8>,
    ref_: &mut PutRef,
    ref_set: &mut PutRefSet,
) {
    fn anchor(a: &Anchor, buf: &mut Vec<u8>, ref_: &mut PutRef) {
        buf.push(a.side_bit() as u8);
        ref_(a.id(), buf);
    }
    match &node.op {
        Op::Insert { at, payload } => {
            buf.push(TAG_INSERT);
            ref_set(&node.pins, buf);
            anchor(at, buf, ref_);
            encode_payload(payload, buf);
        }
        Op::Remove(target) => {
            buf.push(TAG_REMOVE);
            ref_set(&node.pins, buf);
            ref_(target, buf);
        }
        Op::Move {
            target,
            to,
            overwrites,
        } => {
            buf.push(TAG_MOVE);
            ref_set(&node.pins, buf);
            ref_(target, buf);
            anchor(to, buf, ref_);
            ref_set(overwrites, buf);
        }
        Op::Put {
            key,
            value,
            overwrites,
        } => {
            buf.push(TAG_PUT);
            ref_set(&node.pins, buf);
            encode_id(key, buf);
            encode_id(value, buf);
            ref_set(overwrites, buf);
        }
        Op::Mark {
            start,
            end,
            kind_v,
            value,
            overwrites,
        } => {
            buf.push(TAG_MARK);
            ref_set(&node.pins, buf);
            anchor(start, buf, ref_);
            anchor(end, buf, ref_);
            encode_id(kind_v, buf);
            encode_id(value, buf);
            ref_set(overwrites, buf);
        }
        Op::Place {
            placed_at,
            overwrites,
        } => {
            buf.push(TAG_PLACE);
            ref_set(&node.pins, buf);
            // placed_at is a value commitment (a foreign op id) — raw,
            // never through the ref table.
            encode_id(placed_at, buf);
            ref_set(overwrites, buf);
        }
    }
}

/// Standalone wire form of a node (full ids; payload in elision form).
/// Used for batches and anywhere a node travels outside a snapshot stream.
pub fn encode_hash_node(node: &HashNode, buf: &mut Vec<u8>) {
    encode_node_with(
        node,
        buf,
        &mut |id, buf| encode_id(id, buf),
        &mut |ids, buf| encode_id_set(ids, buf),
    );
}

/// Inverse of `encode_node_with`: decode a node body after its `tag`.
fn decode_node_with(
    tag: u8,
    c: &mut Cursor,
    ref_: &mut GetRef,
    ref_set: &mut GetRefSet,
) -> Result<HashNode, DecodeError> {
    fn anchor(c: &mut Cursor, ref_: &mut GetRef) -> Result<Anchor, DecodeError> {
        match c.byte()? {
            0 => Ok(Anchor::Before(ref_(c)?)),
            1 => Ok(Anchor::After(ref_(c)?)),
            other => Err(DecodeError::InvalidOpTag(other)),
        }
    }
    let pins = ref_set(c)?;
    let op = match tag {
        TAG_INSERT => Op::Insert {
            at: anchor(c, ref_)?,
            payload: c.step(decode_payload)?,
        },
        TAG_REMOVE => Op::Remove(ref_(c)?),
        TAG_MOVE => Op::Move {
            target: ref_(c)?,
            to: anchor(c, ref_)?,
            overwrites: ref_set(c)?,
        },
        TAG_PUT => Op::Put {
            key: c.step(decode_id)?,
            value: c.step(decode_id)?,
            overwrites: ref_set(c)?,
        },
        TAG_MARK => Op::Mark {
            start: anchor(c, ref_)?,
            end: anchor(c, ref_)?,
            kind_v: c.step(decode_id)?,
            value: c.step(decode_id)?,
            overwrites: ref_set(c)?,
        },
        TAG_PLACE => Op::Place {
            placed_at: c.step(decode_id)?,
            overwrites: ref_set(c)?,
        },
        other => return Err(DecodeError::InvalidOpTag(other)),
    };
    let node = HashNode { pins, op };
    validate_node(&node)?;
    Ok(node)
}

// --- Unified operation type for batch encoding ---

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodableOp {
    Run(Run),
    Removes(RemoveSpan),
    Node(HashNode),
}

pub fn encode_op(op: &EncodableOp, buf: &mut Vec<u8>) {
    match op {
        EncodableOp::Run(run) => {
            buf.push(TAG_RUN);
            encode_run(run, buf);
        }
        EncodableOp::Removes(span) => {
            buf.push(TAG_REMOVE_SPAN);
            encode_id_set(&span.pins, buf);
            encode_id(&span.end, buf);
            encode_varint((span.count << 1) | usize::from(span.forward), buf);
        }
        EncodableOp::Node(node) => encode_hash_node(node, buf),
    }
}

pub fn decode_op(bytes: &[u8]) -> Result<(EncodableOp, usize), DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };
    let tag = c.byte()?;
    let op = if tag == TAG_RUN {
        EncodableOp::Run(c.step(decode_run)?)
    } else if tag == TAG_REMOVE_SPAN {
        let pins = c.step(decode_id_set)?;
        let end = c.step(decode_id)?;
        let v = c.step(decode_varint)?;
        let count = v >> 1;
        // An honest span is a packed one; the cap bounds what one entry of
        // a few dozen bytes can make a receiver do.
        if !(1..=MAX_PACKED_RUN).contains(&count) {
            return Err(DecodeError::InvalidSpan(count));
        }
        EncodableOp::Removes(RemoveSpan {
            pins,
            end,
            count,
            forward: v & 1 == 1,
        })
    } else {
        let node = decode_node_with(tag, &mut c, &mut |c| c.step(decode_id), &mut |c| {
            c.step(decode_id_set)
        })?;
        EncodableOp::Node(node)
    };
    Ok((op, c.pos))
}

// --- HashSeq encoding/decoding ---
//
// Runs and removes share one dependency-ordered stream of tagged *blocks*.
// Every block exposes a list of ids — a run exposes its element ids, a remove
// block exposes its remove-op ids — and any id can be referenced positionally
// by its rank *within its kind*: `(run_rank, offset)` for a run element,
// `(remove_rank, offset)` for a remove op. This lets a run reference a remove
// it typed across (and a remove reference the run it deletes) without spending
// a 32-byte dictionary entry, while keeping both index spaces compact so the
// millions of remove targets in a delete-heavy doc don't pay for interleaving.
// Only ids no ref can resolve positionally — the origin, orphan deps on unknown
// nodes, and refs broken by a dependency cycle — fall back to the dictionary.
//
// Format: [origin][id_dict][blocks][orphans]

// Block tags (the blocks section only; orphans reuse the TAG_* op tags).
const BLK_RUN_AFTER: u8 = 0;
const BLK_RUN_BEFORE: u8 = 1;
const BLK_REMOVE_FWD: u8 = 2;
const BLK_REMOVE_BWD: u8 = 3;
const BLK_REMOVE_SINGLE: u8 = 4;

/// Encode a HashSeq to a compact byte representation.
///
/// Format:
/// - [origin: 32 bytes]               the document id (implicit dict entry 0)
/// - [num_ids: varint][id_1..id_n: 32 bytes each]
/// - [num_blocks][blocks...]          each block is `u8 tag` then, by tag:
///   - RUN_AFTER/BEFORE: { ref anchor, ref_set first_extra_deps, string,
///     varint n, n × (varint offset, ref_set) interior deps }; exposes its
///     element ids in order.
///   - REMOVE_FWD/BWD: { ref_set first_extra_deps, varint target_run_rank,
///     varint start, varint end } — a chain of single removes over a contiguous
///     span of that run's elements; exposes the link ids.
///   - REMOVE_SINGLE: { ref_set extra_deps, ref target }; exposes the link id.
/// - [num_orphans][orphans...]        tagged HashNodes with ref-encoded IDs
///
/// A `ref` is a varint whose low bits select the form, keeping the common
/// run-element ref at the cheapest 1-bit cost: `r1` → run element
/// `(run_rank << 1) | 1` + a varint offset; `00` → dictionary `dict_idx << 2`;
/// `10` → remove op `(remove_rank << 2) | 2` + a varint offset.
///
/// Blocks are emitted in one interleaved Kahn order (min-id tie-break) so a run
/// can reference a remove and vice-versa. Every remove → (run it targets) is a
/// *hard* edge with no dictionary fallback, so a remove never precedes a run it
/// deletes; the hard graph is bipartite (remove → run), hence acyclic, so an
/// order always exists. Soft edges (anchors, extra_deps) may cycle — concurrent
/// typists, or a run typed across a delete of its own element — and are broken
/// by force-emitting the smallest-id block whose hard edges are satisfied; its
/// unresolved soft refs fall back to the dictionary.
pub fn encode_hashseq(seq: &HashSeq) -> Vec<u8> {
    let origin = seq.origin();

    // A block emitted to the wire. Each exposes `exposed` (the ids it
    // produces, in offset order); references to those ids resolve to
    // `(this block's emit pos, offset)`.
    enum Payload {
        Run(usize),
        RemoveSpan {
            backwards: bool,
            first_extra_deps: BTreeSet<Id>,
            target_run: usize,
            start: usize,
            end: usize,
        },
        Single {
            extra_deps: BTreeSet<Id>,
            target: Id,
        },
    }
    struct Block {
        head: InternedId,
        head_id: Id,
        exposed: Vec<Id>,
        payload: Payload,
    }

    // --- Canonical block derivation (a pure function of the op set) ---
    // Stored chain grouping is an arrival-order artifact (under concurrency,
    // whichever extension applied first extended the stored run); blocks
    // must not depend on it — deriving them from the op set is what makes
    // equal op sets encode to identical bytes (ENCODING_SPEC.md).
    //
    // Canonical insert chains follow the fast-path relation — element x
    // continues element p's chain iff x's op is `Insert{After(p)}` — with
    // the fork rule: the smallest-id extender continues the chain, every
    // other extender heads its own block. Chains extend *through* interior
    // extra-deps (typing across a delete never splits a canonical run).
    struct CanonRun {
        at: Anchor,
        first_pins: BTreeSet<Id>,
        text: String,
        interior: BTreeMap<usize, BTreeSet<Id>>,
        elements: Vec<InternedId>,
    }

    // Causal depth of every applied node: depth(u) = 1 + max depth(refs(u)),
    // origin = 0. Handles are allocated in apply order and a node's refs are
    // always applied before it, so one forward pass suffices. The fork rule
    // uses depth as the op-set-visible proxy for authoring time: the true
    // typing continuation of p was authored the moment after p (its refs
    // reach only ops that existed then, so depth ≈ depth(p)+1), while a
    // come-back-later fork child pins a later frontier and sits deeper.
    // Choosing the shallowest extender reconstructs first-arrival grouping
    // on honest histories — from the op set alone — which keeps blocks
    // temporally contiguous and the block graph near-acyclic (few dict
    // spills; ENCODING_SPEC.md open problem 5).
    let mut depth: Vec<u64> = vec![0; seq.interns.len()];
    for i in 0..seq.interns.len() {
        // Refs only: a Place's `placed_at` is a foreign commitment — not in
        // this object's id table, so it cannot affect depth.
        let mut d = 0u64;
        seq.for_each_ref(InternedId(i as u32), |r| d = d.max(depth[r.0 as usize] + 1));
        depth[i] = d;
    }

    // The canonical extender of an element: the causally shallowest
    // After-child continues (ties by smallest id). Stored-interior elements
    // never carry explicit afters (forks split the stored run), so their
    // stored successor is their only extender; at stored tails the `afters`
    // set decides (move-op siblings are not extenders).
    let chain_child = |p: InternedId| -> Option<InternedId> {
        if seq.is_atom(p) {
            return None; // atoms never chain: their text is a placeholder
        }
        if let Loc::Run { run, pos } = seq.loc_of(p) {
            let r = &seq.runs[&run];
            if (pos as usize) + 1 < r.elements.len() {
                return Some(r.elements[pos as usize + 1]);
            }
        }
        seq.afters
            .get(&p)
            .into_iter()
            .flatten()
            .filter(|a| matches!(seq.loc_of(*a), Loc::Run { .. }) && !seq.is_atom(*a))
            .min_by_key(|h| (depth[h.0 as usize], *seq.interns.id(*h)))
    };
    // Pins of one insert element, from wherever its stored run keeps them.
    let elem_pins = |e: InternedId| -> BTreeSet<Id> {
        let Loc::Run { run, pos } = seq.loc_of(e) else {
            unreachable!("insert elements live in runs")
        };
        let r = &seq.runs[&run];
        if pos == 0 {
            r.first_pins.to_id_set(&seq.interns)
        } else {
            r.interior_pins
                .get(&(pos as usize))
                .map(|d| d.to_id_set(&seq.interns))
                .unwrap_or_default()
        }
    };
    // One element's anchor: (side, anchor id, anchor element if it is one).
    let elem_anchor = |e: InternedId| -> (Anchor, Option<InternedId>) {
        let Loc::Run { run, pos } = seq.loc_of(e) else {
            unreachable!("insert elements live in runs")
        };
        if pos > 0 {
            let p = seq.runs[&run].elements[pos as usize - 1];
            (Anchor::After(*seq.interns.id(p)), Some(p))
        } else {
            let r = &seq.runs[&run];
            let anchor_elem =
                Some(r.at.idx()).filter(|a| matches!(seq.loc_of(*a), Loc::Run { .. }));
            (r.at.to_anchor(&seq.interns), anchor_elem)
        }
    };

    let mut canon_runs: Vec<CanonRun> = Vec::new();
    // element handle -> (canonical run index, offset); u32::MAX = unset.
    let mut elem_canon: Vec<(u32, u32)> = vec![(u32::MAX, 0); seq.interns.len()];
    for stored in seq.runs.values() {
        for &e in &stored.elements {
            if seq.is_atom(e) {
                continue; // atoms travel as individual trailing nodes
            }
            let (anchor, anchor_elem) = elem_anchor(e);
            if anchor.is_after() && anchor_elem.is_some_and(|p| chain_child(p) == Some(e)) {
                continue; // an interior member of some canonical chain
            }
            // e heads a canonical run: walk smallest-child extensions.
            let ci = canon_runs.len() as u32;
            let mut elements: Vec<InternedId> = Vec::new();
            let mut text = String::new();
            let mut interior = BTreeMap::new();
            let mut cur = e;
            // Chains mostly walk a stored run in order; keep one `Chars`
            // cursor per stored run instead of an O(pos) `nth` per element.
            let mut chars: Option<(InternedId, u32, std::str::Chars<'_>)> = None;
            loop {
                elem_canon[cur.0 as usize] = (ci, elements.len() as u32);
                if !elements.is_empty() {
                    let pins = elem_pins(cur);
                    if !pins.is_empty() {
                        interior.insert(elements.len(), pins);
                    }
                }
                elements.push(cur);
                let Loc::Run { run, pos } = seq.loc_of(cur) else {
                    unreachable!("insert elements live in runs")
                };
                let ch = match &mut chars {
                    Some((r, next, it)) if *r == run && *next == pos => {
                        *next += 1;
                        it.next().expect("pos < run len")
                    }
                    _ => {
                        let mut it = seq.runs[&run].text.chars();
                        let ch = it.nth(pos as usize).expect("pos < run len");
                        chars = Some((run, pos + 1, it));
                        ch
                    }
                };
                text.push(ch);
                match chain_child(cur) {
                    Some(next) => cur = next,
                    None => break,
                }
            }
            canon_runs.push(CanonRun {
                at: anchor,
                first_pins: elem_pins(e),
                text,
                interior,
                elements,
            });
        }
    }

    let mut blocks: Vec<Block> = Vec::new();
    for (ci, cr) in canon_runs.iter().enumerate() {
        let exposed: Vec<Id> = cr.elements.iter().map(|e| *seq.interns.id(*e)).collect();
        blocks.push(Block {
            head: cr.elements[0],
            head_id: exposed[0],
            exposed,
            payload: Payload::Run(ci),
        });
    }

    // Canonical remove chains: link r2 continues r1 iff r2's pins are
    // exactly `{id(r1)}` — the relation decode synthesizes — with the same
    // smallest-id fork rule. The derivation may join chains a replica
    // stored apart and split where a smaller-id contender chains the same
    // link; a link that loses its fork heads a chain whose first deps are
    // `{predecessor}`, which reconstructs identically.
    // link -> (stored chain key, index within it)
    let mut link_pos: FxHashMap<InternedId, (InternedId, usize)> = FxHashMap::default();
    for (&key, chain) in &seq.remove_runs {
        for (i, &l) in chain.links.iter().enumerate() {
            link_pos.insert(l, (key, i));
        }
    }
    // link r -> stored-chain heads whose first deps are exactly {id(r)}.
    let mut heads_pinning: FxHashMap<InternedId, Vec<InternedId>> = FxHashMap::default();
    for chain in seq.remove_runs.values() {
        if let [di] = *chain.first_extra_deps.as_slice()
            && link_pos.contains_key(&di)
        {
            heads_pinning.entry(di).or_default().push(chain.links[0]);
        }
    }
    let next_link = |r: InternedId| -> Option<InternedId> {
        let (key, i) = link_pos[&r];
        let stored_next = seq.remove_runs[&key].links.get(i + 1).copied();
        let contenders = heads_pinning.get(&r).into_iter().flatten().copied();
        // Same shallowest-continues rule as insert chains.
        stored_next
            .into_iter()
            .chain(contenders)
            .min_by_key(|l| (depth[l.0 as usize], *seq.interns.id(*l)))
    };
    // Does r canonically continue its pinned predecessor?
    let link_continues = |r: InternedId| -> bool {
        let (key, i) = link_pos[&r];
        let parent = if i > 0 {
            Some(seq.remove_runs[&key].links[i - 1])
        } else {
            match *seq.remove_runs[&key].first_extra_deps.as_slice() {
                [di] => Some(di).filter(|di| link_pos.contains_key(di)),
                _ => None,
            }
        };
        parent.is_some_and(|p| next_link(p) == Some(r))
    };

    // Remove blocks: each canonical chain is segmented into maximal spans
    // contiguous within one canonical run. Multi-link spans become
    // remove-runs; isolated links and non-element targets become singles. Segments after the first synthesize extra_deps =
    // {previous remove id} — exactly the deps those links carry, so decode
    // reconstructs identical nodes.
    let elem_of = |idx: InternedId| -> Option<(usize, usize)> {
        let (ci, off) = elem_canon[idx.0 as usize];
        (ci != u32::MAX).then_some((ci as usize, off as usize))
    };

    let mut canon_chains: Vec<(Vec<InternedId>, Vec<InternedId>, BTreeSet<Id>)> = Vec::new();
    for stored in seq.remove_runs.values() {
        for (i, &l) in stored.links.iter().enumerate() {
            if link_continues(l) {
                continue;
            }
            let first_deps = if i > 0 {
                BTreeSet::from_iter([*seq.interns.id(stored.links[i - 1])])
            } else {
                stored.first_extra_deps.to_id_set(&seq.interns)
            };
            let mut links = Vec::new();
            let mut targets = Vec::new();
            let mut cur = l;
            loop {
                let (key, j) = link_pos[&cur];
                links.push(cur);
                targets.push(seq.remove_runs[&key].targets[j]);
                match next_link(cur) {
                    Some(next) => cur = next,
                    None => break,
                }
            }
            canon_chains.push((links, targets, first_deps));
        }
    }
    canon_chains.sort_by_key(|(links, _, _)| *seq.interns.id(links[0]));
    for (links, targets, first_deps) in &canon_chains {
        let mut i = 0;
        while i < targets.len() {
            let deps = if i == 0 {
                first_deps.clone()
            } else {
                BTreeSet::from_iter([*seq.interns.id(links[i - 1])])
            };
            match elem_of(targets[i]) {
                Some((run_head, elem_idx)) => {
                    // Greedy span: stay in the same canonical run, stepping
                    // ±1 in a consistent direction.
                    let mut j = i + 1;
                    let mut backwards = None;
                    let mut last = elem_idx;
                    while j < targets.len() {
                        let Some((r2, e2)) = elem_of(targets[j]) else {
                            break;
                        };
                        if r2 != run_head {
                            break;
                        }
                        let step = match backwards {
                            None if e2 == last + 1 => Some(false),
                            None if e2 + 1 == last => Some(true),
                            Some(false) if e2 == last + 1 => Some(false),
                            Some(true) if e2 + 1 == last => Some(true),
                            _ => break,
                        };
                        backwards = step;
                        last = e2;
                        j += 1;
                    }
                    let exposed: Vec<Id> =
                        links[i..j].iter().map(|l| *seq.interns.id(*l)).collect();
                    if j - i > 1 {
                        blocks.push(Block {
                            head: links[i],
                            head_id: exposed[0],
                            exposed,
                            payload: Payload::RemoveSpan {
                                backwards: backwards == Some(true),
                                first_extra_deps: deps,
                                target_run: run_head,
                                start: elem_idx,
                                end: last,
                            },
                        });
                    } else {
                        blocks.push(Block {
                            head: links[i],
                            head_id: exposed[0],
                            exposed,
                            payload: Payload::Single {
                                extra_deps: deps,
                                target: *seq.interns.id(targets[i]),
                            },
                        });
                    }
                    i = j;
                }
                None => {
                    let id = *seq.interns.id(links[i]);
                    blocks.push(Block {
                        head: links[i],
                        head_id: id,
                        exposed: vec![id],
                        payload: Payload::Single {
                            extra_deps: deps,
                            target: *seq.interns.id(targets[i]),
                        },
                    });
                    i += 1;
                }
            }
        }
    }

    // Sort blocks by head id so provisional index == id order: BTreeSet<usize>
    // frontiers below are then deterministic, and the min-id tie-break is just
    // the smallest index.
    blocks.sort_by_key(|b| b.head_id);
    let nb = blocks.len();

    // id -> (block, offset) that exposes it.
    let mut producer: FxHashMap<Id, (usize, usize)> = FxHashMap::default();
    for (b, block) in blocks.iter().enumerate() {
        for (off, id) in block.exposed.iter().enumerate() {
            producer.insert(*id, (b, off));
        }
    }
    // canonical run index -> block index (remove-span target edges + emit).
    let mut run_block: FxHashMap<usize, usize> = FxHashMap::default();
    for (b, block) in blocks.iter().enumerate() {
        if let Payload::Run(ci) = block.payload {
            run_block.insert(ci, b);
        }
    }

    // --- Dependency-order the blocks ---
    // Runs and removes interleave in one emit order so a run can positionally
    // reference a remove it typed across (run→remove) and a remove can reference
    // an earlier remove (remove→remove) — both used to spend a dictionary entry.
    // But positional refs address an id by its rank *within its kind*
    // (`run_rank` / `remove_rank`), not by global emit position, so a remove
    // target still indexes into the compact `0..num_runs` range regardless of
    // interleaving — no varint inflation on the millions of target refs.
    //
    // `hard_indeg` counts the unbreakable edges — every remove → (run it
    // targets). A remove's targets are addressed with no dictionary fallback, so
    // a remove must never be emitted before a run it deletes. This also pins
    // wide multi-target removes behind all their targets, so one cyclic
    // reference can't force a remove ahead of the hundreds of innocent runs it
    // points at (dumping every such target into the dict). The hard graph is
    // bipartite (remove → run only), hence acyclic, so a valid order always
    // exists; only soft edges (refs that *can* fall back to the dict — anchors,
    // extra_deps) are broken to resolve a cycle.
    let is_run = |b: usize| matches!(blocks[b].payload, Payload::Run(_));

    // Every id-valued position in a block body; `hard` marks remove→target
    // refs (encoded with no dictionary fallback). A RemoveSpan's target is a
    // raw run rank, not an id ref — its hard edge is added separately below.
    let visit_refs = |block: &Block, f: &mut dyn FnMut(&Id, bool)| match &block.payload {
        Payload::Run(ci) => {
            let cr = &canon_runs[*ci];
            f(cr.at.id(), false);
            for id in &cr.first_pins {
                f(id, false);
            }
            for deps in cr.interior.values() {
                for id in deps {
                    f(id, false);
                }
            }
        }
        Payload::RemoveSpan {
            first_extra_deps, ..
        } => {
            for id in first_extra_deps {
                f(id, false);
            }
        }
        Payload::Single { extra_deps, target } => {
            for id in extra_deps {
                f(id, false);
            }
            f(target, true);
        }
    };

    let mut indeg = vec![0usize; nb];
    let mut hard_indeg = vec![0usize; nb];
    let mut children: Vec<Vec<(usize, bool)>> = vec![Vec::new(); nb];
    {
        let mut soft: FxHashSet<usize> = FxHashSet::default();
        let mut hard: FxHashSet<usize> = FxHashSet::default();
        for (b, block) in blocks.iter().enumerate() {
            soft.clear();
            hard.clear();
            visit_refs(block, &mut |id, is_hard| {
                if let Some(&(pb, _)) = producer.get(id)
                    && pb != b
                {
                    if is_hard { &mut hard } else { &mut soft }.insert(pb);
                }
            });
            if let Payload::RemoveSpan { target_run, .. } = &block.payload
                && let Some(&tb) = run_block.get(target_run)
                && tb != b
            {
                hard.insert(tb);
            }
            for h in &hard {
                soft.remove(h); // a parent referenced both ways counts as hard
            }
            hard_indeg[b] = hard.len();
            indeg[b] = soft.len() + hard.len();
            for &p in &hard {
                children[p].push((b, true));
            }
            for &p in &soft {
                children[p].push((b, false));
            }
        }
    }

    // Causal depth of each block's head: force-emit victims are chosen in
    // causal-time order, not id order. A soft cycle pairs an old chain with
    // the newer blocks anchored into it (the chain's late interior deps
    // reference them back); emitting the causally oldest block first lets
    // every anchor into it resolve positionally, so only that block's own
    // late deps spill to the dictionary — an id-order pick would instead
    // force-emit an essentially random cycle member, spilling anchor after
    // anchor until the old chain happens to be chosen.
    let block_depth: Vec<u64> = blocks.iter().map(|b| depth[b.head.0 as usize]).collect();

    let mut emit_pos = vec![usize::MAX; nb]; // block index -> emit position
    let mut order: Vec<usize> = Vec::with_capacity(nb);
    {
        let mut ready: BTreeSet<usize> = (0..nb).filter(|&i| indeg[i] == 0).collect();
        let mut blocked: BTreeSet<usize> = (0..nb).filter(|&i| indeg[i] != 0).collect();
        while order.len() < nb {
            let i = match ready.pop_first() {
                Some(i) => i,
                // Soft cycle: force-emit the causally shallowest block whose
                // hard edges are satisfied (one always exists — the hard
                // graph is acyclic), ties by id order.
                None => {
                    let i = *blocked
                        .iter()
                        .filter(|&&i| hard_indeg[i] == 0)
                        .min_by_key(|&&i| (block_depth[i], i))
                        .expect("hard-edge DAG always has a free block");
                    blocked.remove(&i);
                    i
                }
            };
            emit_pos[i] = order.len();
            order.push(i);
            for &(c, hard) in &children[i] {
                if emit_pos[c] != usize::MAX {
                    continue;
                }
                indeg[c] -= 1;
                if hard {
                    hard_indeg[c] -= 1;
                }
                if indeg[c] == 0 && blocked.remove(&c) {
                    ready.insert(c);
                }
            }
        }
    }

    // Rank of each block within its kind, in emit order: positional refs address
    // a run element by (run_rank, offset) and a remove id by (remove_rank,
    // offset), keeping both index spaces compact.
    let mut run_rank = vec![usize::MAX; nb];
    let mut remove_rank = vec![usize::MAX; nb];
    {
        let mut nr = 0;
        let mut nrm = 0;
        for &b in &order {
            if is_run(b) {
                run_rank[b] = nr;
                nr += 1;
            } else {
                remove_rank[b] = nrm;
                nrm += 1;
            }
        }
    }

    const NO_LIMIT: usize = usize::MAX;
    // Resolve an id to an earlier-emitted block: (is_run, within-kind rank,
    // offset). `limit` is the referencing block's emit position; a ref may only
    // point at a strictly-earlier block.
    let resolve = |id: &Id, limit: usize| -> Option<(bool, usize, usize)> {
        let &(pb, off) = producer.get(id)?;
        if emit_pos[pb] >= limit {
            return None;
        }
        if is_run(pb) {
            Some((true, run_rank[pb], off))
        } else {
            Some((false, remove_rank[pb], off))
        }
    };

    // The trailing node section carries everything that is not a block:
    // orphans and applied move ops (placement registers) — all as
    // tagged nodes with ref-encoded ids, sorted by node id for
    // deterministic bytes.
    let orphans: Vec<HashNode> = {
        let mut nodes: Vec<(Id, HashNode)> = seq
            .delivery
            .orphans()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        let applied = (seq.move_nodes.keys())
            .chain(seq.mark_nodes.keys())
            .chain(seq.place_nodes.keys())
            .chain(seq.elem_payloads.keys());
        for &idx in applied {
            let node = seq.node_at(idx).expect("op and atom handles hold nodes");
            nodes.push((*seq.interns.id(idx), node));
        }
        nodes.sort_by_key(|(id, _)| *id);
        nodes.into_iter().map(|(_, node)| node).collect()
    };

    // --- Build the ID dictionary ---
    // Only ids no ref can resolve positionally: the origin, refs to a block
    // not yet emitted (cycle-broken), same-block refs, and orphan deps on
    // unknown nodes. Remove-span targets are raw block indices (never dict).
    let mut id_set: BTreeSet<Id> = BTreeSet::new();
    {
        let mut note = |id: &Id, limit: usize| {
            if resolve(id, limit).is_none() {
                id_set.insert(*id);
            }
        };
        for (b, block) in blocks.iter().enumerate() {
            let limit = emit_pos[b];
            visit_refs(block, &mut |id, _| note(id, limit));
        }
        // Orphan refs are exactly `refs(u)` — value fields (Put key/value,
        // Mark kind/value) are commitments, not refs, and ride raw 32 B.
        for orphan in &orphans {
            for id in orphan.iter_refs() {
                note(id, NO_LIMIT);
            }
        }
    }

    // The origin is the implicit first dictionary entry: written once in the
    // header, refs to it cost a 1-byte dict ref.
    id_set.remove(&origin);
    let id_list: Vec<Id> = std::iter::once(origin).chain(id_set).collect();
    let id_to_idx: HashMap<Id, usize> =
        id_list.iter().enumerate().map(|(i, id)| (*id, i)).collect();

    // --- Emit ---
    let mut buf = Vec::new();

    encode_id(&origin, &mut buf);
    encode_varint(id_list.len() - 1, &mut buf);
    for id in &id_list[1..] {
        encode_id(id, &mut buf);
    }

    // Ref forms (low bits pick the form, keeping the common run-element ref at
    // the cheapest 1-bit cost): `xxx1` run element (rank<<1|1) + offset;
    // `xx00` dict (idx<<2); `xx10` remove (rank<<2|2) + offset.
    let encode_ref = |id: &Id, limit: usize, buf: &mut Vec<u8>| match resolve(id, limit) {
        Some((true, rank, off)) => {
            encode_varint((rank << 1) | 1, buf);
            encode_varint(off, buf);
        }
        Some((false, rank, off)) => {
            encode_varint((rank << 2) | 0b10, buf);
            encode_varint(off, buf);
        }
        None => encode_varint(id_to_idx[id] << 2, buf),
    };
    let encode_ref_set = |ids: &BTreeSet<Id>, limit: usize, buf: &mut Vec<u8>| {
        encode_varint(ids.len(), buf);
        for id in ids {
            encode_ref(id, limit, buf);
        }
    };

    encode_varint(nb, &mut buf);
    for (pe, &bi) in order.iter().enumerate() {
        let block = &blocks[bi];
        match &block.payload {
            Payload::Run(ci) => {
                let cr = &canon_runs[*ci];
                buf.push(match cr.at {
                    Anchor::After(_) => BLK_RUN_AFTER,
                    Anchor::Before(_) => BLK_RUN_BEFORE,
                });
                encode_ref(cr.at.id(), pe, &mut buf);
                encode_ref_set(&cr.first_pins, pe, &mut buf);
                encode_string(&cr.text, &mut buf);
                encode_varint(cr.interior.len(), &mut buf);
                for (offset, deps) in &cr.interior {
                    encode_varint(*offset, &mut buf);
                    encode_ref_set(deps, pe, &mut buf);
                }
            }
            Payload::RemoveSpan {
                backwards,
                first_extra_deps,
                target_run,
                start,
                end,
            } => {
                buf.push(if *backwards {
                    BLK_REMOVE_BWD
                } else {
                    BLK_REMOVE_FWD
                });
                encode_ref_set(first_extra_deps, pe, &mut buf);
                // Hard edge guarantees the target run is already emitted; address
                // it by run rank (the same compact space run-element refs use).
                encode_varint(run_rank[run_block[target_run]], &mut buf);
                encode_varint(*start, &mut buf);
                encode_varint(*end, &mut buf);
            }
            Payload::Single { extra_deps, target } => {
                buf.push(BLK_REMOVE_SINGLE);
                encode_ref_set(extra_deps, pe, &mut buf);
                encode_ref(target, pe, &mut buf);
            }
        }
    }

    // Orphans: the shared node layout with ref-encoded IDs.
    encode_varint(orphans.len(), &mut buf);
    for orphan in &orphans {
        encode_node_with(
            orphan,
            &mut buf,
            &mut |id, buf| encode_ref(id, NO_LIMIT, buf),
            &mut |ids, buf| encode_ref_set(ids, NO_LIMIT, buf),
        );
    }

    buf
}

/// Decoded ids addressable by positional refs, by within-kind rank in emit
/// order: a run block appends its element ids to `runs`, a remove block its
/// remove-op ids to `removes`.
struct Ranks {
    runs: Vec<Vec<Id>>,
    removes: Vec<Vec<Id>>,
}

impl Ranks {
    fn run_elem(&self, rank: usize, off: usize) -> Result<Id, DecodeError> {
        self.runs
            .get(rank)
            .and_then(|e| e.get(off))
            .copied()
            .ok_or(DecodeError::InvalidIdIndex(rank))
    }
}

/// Resolve a wire `ref`: `xxx1` run element (rank, offset); `xx00` dictionary
/// index; `xx10` remove op (rank, offset).
fn decode_ref(c: &mut Cursor, id_list: &[Id], ranks: &Ranks) -> Result<Id, DecodeError> {
    let v = c.step(decode_varint)?;
    ref_from_head(v, c, id_list, ranks)
}

/// The tail of a ref whose head varint is already consumed (`BLK_REMOVE_OTHER`
/// segment heads reuse the ref forms, with run-element heads meaning a range).
fn ref_from_head(
    v: usize,
    c: &mut Cursor,
    id_list: &[Id],
    ranks: &Ranks,
) -> Result<Id, DecodeError> {
    if v & 1 == 1 {
        let off = c.step(decode_varint)?;
        ranks.run_elem(v >> 1, off)
    } else if v & 2 == 0 {
        id_list
            .get(v >> 2)
            .copied()
            .ok_or(DecodeError::InvalidIdIndex(v >> 2))
    } else {
        let off = c.step(decode_varint)?;
        ranks
            .removes
            .get(v >> 2)
            .and_then(|e| e.get(off))
            .copied()
            .ok_or(DecodeError::InvalidIdIndex(v >> 2))
    }
}

fn decode_ref_set(
    c: &mut Cursor,
    id_list: &[Id],
    ranks: &Ranks,
) -> Result<BTreeSet<Id>, DecodeError> {
    let count = c.step(decode_varint)?;
    let mut ids = BTreeSet::new();
    for _ in 0..count {
        ids.insert(decode_ref(c, id_list, ranks)?);
    }
    Ok(ids)
}

/// Strict acceptance (ENCODING_SPEC.md): decode, then verify the bytes are
/// the canonical encoding of the decoded op set by re-encoding. Only
/// strict-verified bytes may be cached, deduped, or fingerprinted as
/// canonical; `decode_hashseq` alone is transport mode (any well-formed
/// stream decodes — ops are self-certifying — but the bytes carry no
/// canonical status).
pub fn decode_hashseq_strict(bytes: &[u8]) -> Result<HashSeq, DecodeError> {
    let seq = decode_hashseq(bytes)?;
    if encode_hashseq(&seq) != bytes {
        return Err(DecodeError::NotCanonical);
    }
    Ok(seq)
}

/// Decode a HashSeq from its byte representation.
pub fn decode_hashseq(bytes: &[u8]) -> Result<HashSeq, DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };

    // Origin header (also the implicit first dictionary entry)
    let origin = c.step(decode_id)?;
    let num_ids = c.count(32)?;
    let mut id_list: Vec<Id> = Vec::with_capacity(num_ids + 1);
    id_list.push(origin);
    for _ in 0..num_ids {
        id_list.push(c.step(decode_id)?);
    }

    let mut seq = HashSeq::new(origin);
    // Positional refs index `ranks` by within-kind rank (the ref's low bits
    // pick which kind); refs always point at an earlier block of that kind.
    let mut ranks = Ranks {
        runs: Vec::new(),
        removes: Vec::new(),
    };

    let mut blocks: Vec<(Id, HashNode)> = Vec::new();
    let num_blocks = c.step(decode_varint)?;
    for _ in 0..num_blocks {
        let tag = c.byte()?;
        match tag {
            BLK_RUN_AFTER | BLK_RUN_BEFORE => {
                let anchor = if tag == BLK_RUN_AFTER {
                    Anchor::After(decode_ref(&mut c, &id_list, &ranks)?)
                } else {
                    Anchor::Before(decode_ref(&mut c, &id_list, &ranks)?)
                };
                let run =
                    decode_run_with(&mut c, anchor, &mut |c| decode_ref_set(c, &id_list, &ranks))?;

                // `from_text` computed the element ids from the wire content —
                // the authoritative derivation, so apply without rehashing.
                blocks.extend(run.decompress_with_ids());
                ranks.runs.push(run.elements);
            }
            BLK_REMOVE_FWD | BLK_REMOVE_BWD => {
                // A chain of single-element removes over a contiguous span of
                // the target run's elements, each depending on the previous.
                // Forward walks the span ascending (delete-key bursts),
                // backward descending (backspace bursts).
                let first_extra_deps = decode_ref_set(&mut c, &id_list, &ranks)?;
                let target_run = c.step(decode_varint)?;
                let start_idx = c.step(decode_varint)?;
                let end_idx = c.step(decode_varint)?;

                // Both ends are untrusted: bound them by the target run
                // before sizing anything by their distance. An inverted span
                // is empty, as the range would be.
                let backward = tag == BLK_REMOVE_BWD;
                let (lo, hi) = if backward {
                    (end_idx, start_idx)
                } else {
                    (start_idx, end_idx)
                };
                let run_len = ranks
                    .runs
                    .get(target_run)
                    .map(Vec::len)
                    .ok_or(DecodeError::InvalidIdIndex(target_run))?;
                if lo <= hi && hi >= run_len {
                    return Err(DecodeError::InvalidIdIndex(target_run));
                }
                let count = if lo <= hi { hi - lo + 1 } else { 0 };
                let mut exposed = Vec::with_capacity(count);
                let mut prev_remove_id: Option<Id> = None;
                for i in 0..count {
                    let elem_idx = if backward { hi - i } else { lo + i };
                    let removed_id = ranks.run_elem(target_run, elem_idx)?;
                    let pins = match prev_remove_id {
                        Some(prev_id) => BTreeSet::from_iter([prev_id]),
                        None => first_extra_deps.clone(),
                    };
                    let node = HashNode {
                        pins,
                        op: Op::Remove(removed_id),
                    };
                    validate_node(&node)?;
                    let id = node.id();
                    prev_remove_id = Some(id);
                    exposed.push(id);
                    blocks.push((id, node));
                }
                ranks.removes.push(exposed);
            }
            BLK_REMOVE_SINGLE => {
                let pins = decode_ref_set(&mut c, &id_list, &ranks)?;
                let target = decode_ref(&mut c, &id_list, &ranks)?;
                let node = HashNode {
                    pins,
                    op: Op::Remove(target),
                };
                validate_node(&node)?;
                let id = node.id();
                ranks.removes.push(vec![id]);
                blocks.push((id, node));
            }
            other => return Err(DecodeError::InvalidOpTag(other)),
        }
    }

    // Orphans: the shared node layout with ref-encoded IDs. Placements apply
    // before the blocks: a text's first insert depends on where the text was
    // placed, and applied after it, every element would wait as an orphan.
    let mut trailing: Vec<HashNode> = Vec::new();
    let num_orphans = c.step(decode_varint)?;
    for _ in 0..num_orphans {
        let tag = c.byte()?;
        let node = decode_node_with(
            tag,
            &mut c,
            &mut |c| decode_ref(c, &id_list, &ranks),
            &mut |c| decode_ref_set(c, &id_list, &ranks),
        )?;
        if matches!(node.op, Op::Place { .. }) {
            let _ = seq.apply(node);
        } else {
            trailing.push(node);
        }
    }
    for (id, node) in blocks {
        let _ = seq.apply_with_id(id, node);
    }
    for node in trailing {
        let _ = seq.apply(node);
    }

    Ok(seq)
}

// --- HashKv snapshot encoding/decoding ---
//
// Format: [origin][puts][trailing][artifacts]. Applied kv nodes are all
// puts, and put refs are causal (always to already-applied puts or the
// origin), so the node-level dependency graph is acyclic: the stream is a
// plain topological order (smallest id first among ready nodes) with no
// cycle machinery and a one-entry implicit dictionary (the origin). Refs
// encode as `varint(0)` = origin, `varint(rank + 1)` = the rank-th put in
// the stream. Keys and values are commitments — raw 32 B, never refs.
// Trailing nodes (orphans, id-sorted) carry full ids. The artifact
// section (id-sorted canonical value encodings) makes the snapshot
// self-contained; it is a function of the replica's artifact store, so the
// canonicality claim is scoped: equal op sets AND equal artifact stores
// encode identically.

pub fn encode_hashkv(kv: &HashKv) -> Vec<u8> {
    encode_hashkv_with_store(kv, true)
}

/// `include_store = false` for web-nested maps: the composition snapshot
/// carries one document-wide artifact section instead (inner stores are
/// replica-local views — what the object happened to see — and would break
/// byte canonicality across merge orders).
fn encode_hashkv_with_store(kv: &HashKv, include_store: bool) -> Vec<u8> {
    let origin = kv.origin();
    let mut nodes: Vec<(Id, HashNode)> = kv.all_nodes();
    nodes.sort_by_key(|(id, _)| *id);
    let index_of: FxHashMap<Id, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (*id, i))
        .collect();

    // Kahn order, smallest id first among ready puts.
    let n = nodes.len();
    let mut indeg = vec![0usize; n];
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, (_, node)) in nodes.iter().enumerate() {
        for r in node.iter_refs() {
            if let Some(&p) = index_of.get(r) {
                indeg[i] += 1;
                children[p].push(i);
            }
        }
    }
    let mut ready: BTreeSet<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
    let mut order: Vec<usize> = Vec::with_capacity(n);
    let mut rank = vec![usize::MAX; n];
    while let Some(i) = ready.pop_first() {
        rank[i] = order.len();
        order.push(i);
        for &c in &children[i] {
            indeg[c] -= 1;
            if indeg[c] == 0 {
                ready.insert(c);
            }
        }
    }
    debug_assert_eq!(order.len(), n, "put refs are causal, hence acyclic");

    let mut buf = Vec::new();
    encode_id(&origin, &mut buf);
    let put_ref = |id: &Id, buf: &mut Vec<u8>| {
        if *id == origin {
            encode_varint(0, buf);
        } else {
            encode_varint(rank[index_of[id]] + 1, buf);
        }
    };
    encode_varint(n, &mut buf);
    for &i in &order {
        let (_, node) = &nodes[i];
        // Per-node kind tag (snapshot v2): 0 = Put, 1 = Place. The kv
        // section predating Place was tagless (every node a Put); the
        // legacy decode path still reads that form.
        match &node.op {
            Op::Put {
                key,
                value,
                overwrites,
            } => {
                encode_varint(0, &mut buf);
                encode_varint(node.pins.len(), &mut buf);
                for r in &node.pins {
                    put_ref(r, &mut buf);
                }
                encode_id(key, &mut buf);
                encode_id(value, &mut buf);
                encode_varint(overwrites.len(), &mut buf);
                for r in overwrites {
                    put_ref(r, &mut buf);
                }
            }
            Op::Place {
                placed_at,
                overwrites,
            } => {
                encode_varint(1, &mut buf);
                encode_varint(node.pins.len(), &mut buf);
                for r in &node.pins {
                    put_ref(r, &mut buf);
                }
                // placed_at: a foreign commitment — raw id, never a ref.
                encode_id(placed_at, &mut buf);
                encode_varint(overwrites.len(), &mut buf);
                for r in overwrites {
                    put_ref(r, &mut buf);
                }
            }
            _ => unreachable!("applied kv nodes are puts or places"),
        }
    }

    // Trailing: orphans, id-sorted, full ids.
    let mut held: Vec<(Id, &HashNode)> = kv.delivery.orphans().map(|(i, n)| (*i, n)).collect();
    held.sort_by_key(|(id, _)| *id);
    encode_varint(held.len(), &mut buf);
    for (_, node) in &held {
        encode_hash_node(node, &mut buf);
    }

    // Artifact store, id-sorted canonical encodings.
    if include_store {
        let mut artifacts: Vec<(&Id, &Vec<u8>)> = kv.values.iter().collect();
        artifacts.sort_by_key(|(id, _)| **id);
        encode_varint(artifacts.len(), &mut buf);
        for (_, bytes) in &artifacts {
            encode_varint(bytes.len(), &mut buf);
            buf.extend_from_slice(bytes);
        }
    } else {
        encode_varint(0, &mut buf);
    }
    buf
}

pub fn decode_hashkv(bytes: &[u8]) -> Result<HashKv, DecodeError> {
    decode_hashkv_v(bytes, true)
}

/// `tagged`: v2 form (per-node kind tag). Legacy (pre-Place) kv sections
/// are tagless all-Put; `decode_hashweb` selects by the stream magic.
fn decode_hashkv_v(bytes: &[u8], tagged: bool) -> Result<HashKv, DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };
    let origin = c.step(decode_id)?;
    let mut kv = HashKv::new(origin);

    let n = c.count(1)?;
    let mut emitted: Vec<Id> = Vec::with_capacity(n);
    for _ in 0..n {
        let get_ref = |c: &mut Cursor| -> Result<Id, DecodeError> {
            let v = c.step(decode_varint)?;
            if v == 0 {
                Ok(origin)
            } else {
                emitted
                    .get(v - 1)
                    .copied()
                    .ok_or(DecodeError::InvalidIdIndex(v - 1))
            }
        };
        let tag = if tagged { c.step(decode_varint)? } else { 0 };
        let mut pins = BTreeSet::new();
        let np = c.step(decode_varint)?;
        for _ in 0..np {
            pins.insert(get_ref(&mut c)?);
        }
        let op = match tag {
            0 => {
                let key = c.step(decode_id)?;
                let value = c.step(decode_id)?;
                let mut overwrites = BTreeSet::new();
                let no = c.step(decode_varint)?;
                for _ in 0..no {
                    overwrites.insert(get_ref(&mut c)?);
                }
                Op::Put {
                    key,
                    value,
                    overwrites,
                }
            }
            1 => {
                let placed_at = c.step(decode_id)?;
                let mut overwrites = BTreeSet::new();
                let no = c.step(decode_varint)?;
                for _ in 0..no {
                    overwrites.insert(get_ref(&mut c)?);
                }
                Op::Place {
                    placed_at,
                    overwrites,
                }
            }
            other => return Err(DecodeError::InvalidOpTag(other as u8)),
        };
        let node = HashNode { pins, op };
        validate_node(&node)?;
        // Recomputed ids are the authoritative derivation.
        let id = node.id();
        emitted.push(id);
        let _ = kv.apply_with_id(id, node);
    }

    let held = c.step(decode_varint)?;
    for _ in 0..held {
        let (op, used) = decode_op(&bytes[c.pos..])?;
        c.pos += used;
        match op {
            EncodableOp::Node(node) => {
                let _ = kv.apply(node);
            }
            EncodableOp::Run(_) => return Err(DecodeError::InvalidOpTag(TAG_RUN)),
            EncodableOp::Removes(_) => return Err(DecodeError::InvalidOpTag(TAG_REMOVE_SPAN)),
        }
    }

    let na = c.step(decode_varint)?;
    for _ in 0..na {
        let len = c.step(decode_varint)?;
        let b = c.take(len)?.to_vec();
        let vid = crate::value::value_id_of_bytes(&b);
        // An identity-form artifact is its id; stores never hold one (so a
        // stream carrying one re-encodes differently: strict rejects it).
        if !crate::value::is_identity(&vid) {
            kv.values.entry(vid).or_insert(b);
        }
    }
    Ok(kv)
}

/// Strict acceptance for kv snapshots (see `decode_hashseq_strict`).
pub fn decode_hashkv_strict(bytes: &[u8]) -> Result<HashKv, DecodeError> {
    let kv = decode_hashkv(bytes)?;
    if encode_hashkv(&kv) != bytes {
        return Err(DecodeError::NotCanonical);
    }
    Ok(kv)
}

// --- HashWeb (object store) snapshot encoding/decoding ---
//
// Format: [artifacts][objects][trailing]. The store has no identity — a
// snapshot is a replica's knowledge: every object it holds, each nesting
// its own canonical stream (`encode_hashseq` / `encode_hashkv`), sorted by
// origin id, plus the store-level trailing section (store-wide orphaned
// envelopes, full ids). Root objects' (origin, kind)
// pairs travel as the object sections themselves. Nesting keeps every
// object self-contained (holonic — any object is a replica root); the
// spec's fully interleaved cross-object stream is a future refinement of
// this same canonical form (ENCODING_SPEC.md "Interaction with the
// family").

use crate::value::{KIND_KV as OBJ_KV, KIND_SEQ as OBJ_SEQ};

/// Store-snapshot magic, v2 (Place op / tagged kv nodes). Snapshots
/// without the magic are the pre-Place legacy form; `decode_hashweb`
/// accepts both, `encode_hashweb` always emits v2 — a legacy state file
/// silently upgrades on its next persist.
const HASHWEB_MAGIC_V2: &[u8; 4] = b"HWB2";

pub fn encode_hashweb(web: &HashWeb) -> Vec<u8> {
    encode_hashweb_with(web, true)
}

/// Artifacts at or below this size ride wire snapshots; larger ones
/// travel by 0xAF push / lazy content-addressed GET. Small scalar
/// artifacts (titles, mark kinds, code-block languages) are semantic
/// load-bearing state — stripping them renders every fresh session
/// title-less and mark-blind (found live); only BLOBS are worth
/// lazy-loading. Both sides of every quiesce comparison use the same
/// threshold, so the split is a pure function of state.
pub const WIRE_ARTIFACT_MAX: usize = 1024;

/// The wire snapshot: full op state, artifacts only up to
/// `WIRE_ARTIFACT_MAX` (the decoder is unchanged — the section is just
/// shorter). Large blobs verify by id (the pending state) and arrive by
/// 0xAF push or lazy GET, where the immutable id makes the receiver's
/// HTTP cache the artifact store.
pub fn encode_hashweb_ops(web: &HashWeb) -> Vec<u8> {
    encode_hashweb_with(web, false)
}

fn encode_hashweb_with(web: &HashWeb, include_all_artifacts: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(HASHWEB_MAGIC_V2);

    // One store-wide artifact section: the store's values unioned with
    // every map's local store (inner stores are excluded from the nested
    // streams — they are replica-local views, not canonical state).
    let mut artifacts: BTreeMap<Id, &Vec<u8>> = BTreeMap::new();
    for (id, bytes) in web.values.iter() {
        if include_all_artifacts || bytes.len() <= WIRE_ARTIFACT_MAX {
            artifacts.insert(*id, bytes);
        }
    }
    for m in web.kvs.values() {
        for (id, bytes) in m.values.iter() {
            if include_all_artifacts || bytes.len() <= WIRE_ARTIFACT_MAX {
                artifacts.entry(*id).or_insert(bytes);
            }
        }
    }
    encode_varint(artifacts.len(), &mut buf);
    for bytes in artifacts.values() {
        encode_varint(bytes.len(), &mut buf);
        buf.extend_from_slice(bytes);
    }

    enum ObjRef<'a> {
        Map(&'a HashKv),
        Seq(&'a HashSeq),
    }
    let mut objects: Vec<(&Id, ObjRef)> = web
        .kvs
        .iter()
        .map(|(o, m)| (o, ObjRef::Map(m)))
        .chain(web.seqs.iter().map(|(o, s)| (o, ObjRef::Seq(s))))
        .collect();
    objects.sort_by_key(|(id, _)| **id);
    encode_varint(objects.len(), &mut buf);
    // No object id on the wire: the store key is derived,
    // object_id(kind ‖ inner origin) — encoding it would be redundant and
    // let a non-derived key survive strict decode.
    for (_, obj) in objects {
        let inner = match obj {
            ObjRef::Map(m) => {
                buf.push(OBJ_KV);
                encode_hashkv_with_store(m, false)
            }
            ObjRef::Seq(s) => {
                buf.push(OBJ_SEQ);
                encode_hashseq(s)
            }
        };
        encode_varint(inner.len(), &mut buf);
        buf.extend_from_slice(&inner);
    }

    // Trailing section: store-orphaned envelopes, `obj_id ‖ node`, sorted by
    // (object, node id) for canonicality.
    let mut orphaned: Vec<(Id, Id, &HashNode)> = web
        .orphaned
        .iter()
        .flat_map(|(obj, envs)| envs.iter().map(move |(id, n)| (*obj, *id, n)))
        .collect();
    orphaned.sort_by_key(|(obj, id, _)| (*obj, *id));
    encode_varint(orphaned.len(), &mut buf);
    for (obj, _, node) in &orphaned {
        encode_id(obj, &mut buf);
        encode_hash_node(node, &mut buf);
    }
    buf
}

pub fn decode_hashweb(bytes: &[u8]) -> Result<HashWeb, DecodeError> {
    let tagged = bytes.starts_with(HASHWEB_MAGIC_V2);
    let mut c = Cursor {
        bytes,
        pos: if tagged { HASHWEB_MAGIC_V2.len() } else { 0 },
    };
    let mut web = HashWeb::new();

    let na = c.step(decode_varint)?;
    for _ in 0..na {
        let len = c.step(decode_varint)?;
        let b = c.take(len)?.to_vec();
        let vid = crate::value::value_id_of_bytes(&b);
        if !crate::value::is_identity(&vid) {
            web.values.entry(vid).or_insert(b);
        }
    }

    let no = c.step(decode_varint)?;
    for _ in 0..no {
        let kind = c.byte()?;
        let len = c.step(decode_varint)?;
        let inner = c.take(len)?;
        // The store key is derived from the object's kind and inner
        // origin — never read from the wire.
        match kind {
            OBJ_KV => {
                let mut m = decode_hashkv_v(inner, tagged)?;
                // The artifact section is store-wide; the object's own
                // store is its view of it (see `HashKv::hydrate`).
                m.hydrate_all(&web.values);
                web.kvs
                    .insert(crate::value::object_id(OBJ_KV, &m.origin()), m);
            }
            OBJ_SEQ => {
                let s = decode_hashseq(inner)?;
                web.seqs
                    .insert(crate::value::object_id(OBJ_SEQ, &s.origin()), s);
            }
            other => return Err(DecodeError::InvalidOpTag(other)),
        }
    }

    let orphaned = c.step(decode_varint)?;
    for _ in 0..orphaned {
        let obj = c.step(decode_id)?;
        let (op, used) = decode_op(&bytes[c.pos..])?;
        c.pos += used;
        match op {
            EncodableOp::Node(node) => {
                let _ = web.apply_to(obj, node);
            }
            EncodableOp::Run(_) => return Err(DecodeError::InvalidOpTag(TAG_RUN)),
            EncodableOp::Removes(_) => return Err(DecodeError::InvalidOpTag(TAG_REMOVE_SPAN)),
        }
    }
    Ok(web)
}

/// Strict acceptance for web snapshots (see `decode_hashseq_strict`).
pub fn decode_hashweb_strict(bytes: &[u8]) -> Result<HashWeb, DecodeError> {
    let web = decode_hashweb(bytes)?;
    if encode_hashweb(&web) != bytes {
        return Err(DecodeError::NotCanonical);
    }
    Ok(web)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quickcheck_macros::quickcheck;

    fn test_id(n: u8) -> Id {
        let mut id = [0u8; 32];
        id[0] = n;
        Id(id)
    }

    #[test]
    fn test_varint_roundtrip() {
        for value in [0, 1, 127, 128, 255, 256, 16383, 16384, usize::MAX / 2] {
            let mut buf = Vec::new();
            encode_varint(value, &mut buf);
            let (decoded, size) = decode_varint(&buf).unwrap();
            assert_eq!(decoded, value);
            assert_eq!(size, buf.len());
        }
    }

    // ---- untrusted counts never size an allocation (2026-09-02 review) ----
    // Sizes here are chosen so a regression fails fast (capacity overflow
    // panics immediately); mid-range sizes would instead fill all memory.

    /// Minimal LEB128 only: one accepted byte string per value.
    #[test]
    fn varint_rejects_non_minimal_and_overflow() {
        assert_eq!(decode_varint(&[0x00]).unwrap(), (0, 1));
        assert_eq!(
            decode_varint(&[0x80, 0x00]).err(),
            Some(DecodeError::InvalidVarint)
        );
        assert_eq!(
            decode_varint(&[0x81, 0x80, 0x00]).err(),
            Some(DecodeError::InvalidVarint)
        );
        // 10th byte may carry the top bit only.
        let mut b = vec![0x80u8; 9];
        b.push(0x7F);
        assert_eq!(decode_varint(&b).err(), Some(DecodeError::InvalidVarint));
        let mut b = vec![0x80u8; 9];
        b.push(0x02);
        assert_eq!(decode_varint(&b).err(), Some(DecodeError::InvalidVarint));
        let mut max = vec![0xFFu8; 9];
        max.push(0x01);
        if usize::BITS == 64 {
            assert_eq!(decode_varint(&max).unwrap(), (usize::MAX, 10));
        } else {
            assert_eq!(decode_varint(&max).err(), Some(DecodeError::InvalidVarint));
        }
        // 11 bytes of continuation is past 64 bits.
        let mut long = vec![0x80u8; 10];
        long.push(0x01);
        assert_eq!(decode_varint(&long).err(), Some(DecodeError::InvalidVarint));
        // Every encoder output is minimal.
        for v in [0usize, 1, 127, 128, 300, 1 << 20, 1 << 35, usize::MAX] {
            let mut buf = Vec::new();
            encode_varint(v, &mut buf);
            assert_eq!(decode_varint(&buf).unwrap(), (v, buf.len()));
        }
    }

    /// GRAMMAR_SPEC Part A: `ref_count = 0` is malformed. A ref-less node
    /// would apply as a permanent tip and re-encode byte-identical, so it
    /// is rejected at every decoder arm.
    #[test]
    fn zero_ref_nodes_are_rejected() {
        // Standalone node: a Put with no pins and nothing overwritten.
        let mut put = vec![TAG_PUT, 0];
        put.extend_from_slice(&[3u8; 32]); // key
        put.extend_from_slice(&[4u8; 32]); // value
        put.push(0);
        assert_eq!(decode_op(&put).err(), Some(DecodeError::NoRefs));

        // Kv snapshot: a Put with no pins and nothing overwritten.
        let mut b = test_id(2).0.to_vec();
        b.extend_from_slice(&[1, 0, 0]); // n=1 ‖ tag=Put ‖ pins=0
        b.extend_from_slice(&[3u8; 32]); // key
        b.extend_from_slice(&[4u8; 32]); // value
        b.extend_from_slice(&[0, 0, 0]); // overwrites=0 ‖ held=0 ‖ artifacts=0
        assert_eq!(decode_hashkv(&b).err(), Some(DecodeError::NoRefs));

        // Delivery through a web delta refuses it too.
        let mut d = vec![DELTA_TAG, 0, OBJ_KV];
        d.extend_from_slice(&test_id(1).0);
        d.extend_from_slice(&[1, put.len() as u8]);
        d.extend_from_slice(&put);
        let mut web = HashWeb::new();
        assert_eq!(apply_delta(&mut web, &d).err(), Some(DecodeError::NoRefs));
    }

    fn origin_then_varint(v: usize) -> Vec<u8> {
        let mut b = vec![0u8; 32];
        encode_varint(v, &mut b);
        b
    }

    #[test]
    fn hashseq_num_ids_bounded_by_input() {
        let bytes = origin_then_varint(1 << 60);
        assert_eq!(
            decode_hashseq(&bytes).err(),
            Some(DecodeError::UnexpectedEof)
        );
        // usize::MAX also used to overflow `num_ids + 1` in debug builds.
        let bytes = origin_then_varint(usize::MAX);
        assert_eq!(
            decode_hashseq(&bytes).err(),
            Some(DecodeError::UnexpectedEof)
        );
    }

    #[test]
    fn hashkv_entry_count_bounded_by_input() {
        let bytes = origin_then_varint(1 << 60);
        assert_eq!(
            decode_hashkv(&bytes).err(),
            Some(DecodeError::UnexpectedEof)
        );
    }

    #[test]
    fn remove_span_bounds_checked_before_walk() {
        // origin ‖ num_ids=0 ‖ num_blocks=1 ‖ BLK_REMOVE_FWD ‖ deps=0 ‖
        // target_run=0 ‖ start=0 ‖ end=usize::MAX — no run exists at all.
        let mut b = vec![0u8; 32];
        for v in [0, 1] {
            encode_varint(v, &mut b);
        }
        b.push(BLK_REMOVE_FWD);
        for v in [0, 0, 0, usize::MAX] {
            encode_varint(v, &mut b);
        }
        assert_eq!(
            decode_hashseq(&b).err(),
            Some(DecodeError::InvalidIdIndex(0))
        );

        // With a real one-element run, a span ending at the run length is
        // still out of range; a proper span decodes.
        let mut seq = HashSeq::new(test_id(7));
        seq.insert(0, 'a');
        let mut b = encode_hashseq(&seq);
        // Splice a second block: bump num_blocks and append the remove span.
        let num_blocks_pos = 32 + 1; // origin ‖ num_ids=0 ‖ num_blocks
        assert_eq!(b[num_blocks_pos], 1);
        b[num_blocks_pos] = 2;
        let orphans = b.pop(); // trailing orphan count
        assert_eq!(orphans, Some(0));
        let mut bad = b.clone();
        bad.push(BLK_REMOVE_FWD);
        for v in [0, 0, 0, 1] {
            encode_varint(v, &mut bad);
        }
        bad.push(0);
        assert_eq!(
            decode_hashseq(&bad).err(),
            Some(DecodeError::InvalidIdIndex(0))
        );

        let mut good = b;
        good.push(BLK_REMOVE_FWD);
        for v in [0, 0, 0, 0] {
            encode_varint(v, &mut good);
        }
        good.push(0);
        let decoded = decode_hashseq(&good).expect("in-range span decodes");
        assert_eq!(decoded.iter().collect::<String>(), "");
    }

    #[test]
    fn wire_pins_naming_a_named_id_are_rejected() {
        // Honest form: Insert after `a` with no pins.
        let a = test_id(1);
        let honest = HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(a, 'z'),
        };
        let mut bytes = Vec::new();
        encode_op(&EncodableOp::Node(honest.clone()), &mut bytes);
        // Standalone layout: TAG ‖ pins(count ‖ raw ids) ‖ anchor ‖ payload.
        assert_eq!(bytes[1], 0, "pins count");
        assert!(matches!(decode_op(&bytes), Ok((EncodableOp::Node(n), _)) if n == honest));
        // Malleated form: the same op with `a` repeated in its pins. It would
        // hash to the same id but re-encode to different bytes; refuse it.
        let mut malleated = bytes.clone();
        malleated[1] = 1;
        malleated.splice(2..2, a.0);
        assert_eq!(decode_op(&malleated).err(), Some(DecodeError::RedundantPin));
    }

    #[test]
    fn run_deps_naming_the_chain_anchor_are_rejected() {
        let anchor = test_id(1);
        let stray = test_id(9);
        let honest = Run::from_text(
            Anchor::After(anchor),
            BTreeSet::from([stray]),
            "ab",
            BTreeMap::new(),
        )
        .unwrap();
        // First deps repeat the anchor.
        let r = Run::from_text(
            Anchor::After(anchor),
            BTreeSet::from([stray, anchor]),
            "ab",
            BTreeMap::new(),
        );
        assert_eq!(r.err(), Some(RunError::RedundantDep));
        // Interior deps at offset 1 repeat the first element (its chain anchor).
        let interior = BTreeMap::from([(1, BTreeSet::from([honest.elements[0]]))]);
        let r = Run::from_text(
            Anchor::After(anchor),
            BTreeSet::from([stray]),
            "ab",
            interior,
        );
        assert_eq!(r.err(), Some(RunError::RedundantDep));
    }

    #[test]
    fn run_interior_dep_offsets_must_address_an_element() {
        let anchor = test_id(1);
        let dep = test_id(9);
        for bad in [0usize, 2, 5] {
            let interior = BTreeMap::from([(bad, BTreeSet::from([dep]))]);
            let r = Run::from_text(Anchor::After(anchor), BTreeSet::new(), "ab", interior);
            assert_eq!(
                r.err(),
                Some(RunError::DepOffsetOutOfRange(bad)),
                "offset {bad}"
            );
        }
        let interior = BTreeMap::from([(1usize, BTreeSet::from([dep]))]);
        let run = Run::from_text(
            Anchor::After(anchor),
            BTreeSet::new(),
            "ab",
            interior.clone(),
        )
        .unwrap();
        assert_eq!(run.interior_pins, interior);
    }

    #[test]
    fn by_id_payload_for_a_known_char_resolves_on_decode() {
        let a = test_id(1);
        let inline = HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(a, 'z'),
        };
        let by_id = HashNode {
            pins: BTreeSet::new(),
            op: Op::Insert {
                at: Anchor::After(a),
                payload: Payload::Id(crate::value::char_value_id('z')),
            },
        };
        // Same node id (the preimage hashes the value id) ...
        assert_eq!(inline.id(), by_id.id());
        // ... and the by-id wire form decodes to the resolved (inline) node,
        // so it re-encodes canonically.
        let mut bytes = Vec::new();
        encode_op(&EncodableOp::Node(by_id), &mut bytes);
        let (op, _) = decode_op(&bytes).unwrap();
        assert_eq!(op, EncodableOp::Node(inline.clone()));
        let mut canonical = Vec::new();
        encode_op(&EncodableOp::Node(inline), &mut canonical);
        assert_ne!(canonical, bytes);
        // Genuine by-id atoms (links, embeds, large values) stay by id.
        let link = HashNode {
            pins: BTreeSet::new(),
            op: Op::Insert {
                at: Anchor::After(a),
                payload: Payload::Id(test_id(200)),
            },
        };
        let mut bytes = Vec::new();
        encode_op(&EncodableOp::Node(link.clone()), &mut bytes);
        assert!(matches!(decode_op(&bytes), Ok((EncodableOp::Node(n), _)) if n == link));
    }

    #[test]
    fn cursor_take_rejects_wrapping_length() {
        let bytes = [1u8, 2, 3];
        let mut c = Cursor {
            bytes: &bytes,
            pos: 2,
        };
        assert_eq!(c.take(usize::MAX).err(), Some(DecodeError::UnexpectedEof));
        assert_eq!(c.take(2).err(), Some(DecodeError::UnexpectedEof));
        assert_eq!(c.take(1), Ok(&bytes[2..]));
        assert_eq!(c.pos, 3);
    }

    #[test]
    fn test_id_roundtrip() {
        let id = test_id(42);
        let mut buf = Vec::new();
        encode_id(&id, &mut buf);
        assert_eq!(buf.len(), 32);

        let (decoded, size) = decode_id(&buf).unwrap();
        assert_eq!(decoded, id);
        assert_eq!(size, 32);
    }

    #[test]
    fn test_utf8_char_roundtrip() {
        for ch in ['a', 'z', '\u{00e9}', '\u{1f600}', '\u{4e2d}'] {
            let mut buf = Vec::new();
            encode_utf8_char(ch, &mut buf);
            let (decoded, size) = decode_utf8_char(&buf).unwrap();
            assert_eq!(decoded, ch);
            assert_eq!(size, buf.len());
        }
    }

    #[test]
    fn test_string_roundtrip() {
        for s in ["", "hello", "hello world", "\u{1f600}\u{1f601}"] {
            let mut buf = Vec::new();
            encode_string(s, &mut buf);
            let (decoded, size) = decode_string(&buf).unwrap();
            assert_eq!(decoded, s);
            assert_eq!(size, buf.len());
        }
    }

    #[test]
    fn test_run_roundtrip() {
        let anchor = test_id(0);
        let mut run = Run::new(Anchor::After(anchor), BTreeSet::new(), 'a');
        run.extend('b');
        run.extend('c');

        let mut buf = Vec::new();
        encode_run(&run, &mut buf);

        let (decoded, size) = decode_run(&buf).unwrap();
        assert_eq!(decoded, run);
        assert_eq!(size, buf.len());
    }

    #[test]
    fn test_run_with_deps_roundtrip() {
        let anchor = test_id(0);
        let mut deps = BTreeSet::new();
        deps.insert(test_id(1));
        deps.insert(test_id(2));

        let mut run = Run::new(Anchor::After(anchor), deps, 'x');
        run.extend('y');

        let mut buf = Vec::new();
        encode_run(&run, &mut buf);

        let (decoded, size) = decode_run(&buf).unwrap();
        assert_eq!(decoded, run);
        assert_eq!(size, buf.len());
    }

    fn node_roundtrips(pins: impl IntoIterator<Item = Id>, op: Op) {
        let node = HashNode {
            pins: pins.into_iter().collect(),
            op,
        };
        let mut buf = Vec::new();
        encode_hash_node(&node, &mut buf);
        let (decoded, size) = decode_op(&buf).unwrap();
        assert_eq!(decoded, EncodableOp::Node(node));
        assert_eq!(size, buf.len());
    }

    /// Every op kind's standalone wire form roundtrips through the shared
    /// node layout, with and without pins.
    #[test]
    fn test_standalone_node_forms_roundtrip() {
        node_roundtrips([], Op::insert_after(Id::default(), 'a'));
        node_roundtrips([test_id(9)], Op::insert_before(test_id(5), 'z'));
        node_roundtrips([], Op::Remove(test_id(1)));
        node_roundtrips(
            [test_id(9)],
            Op::Move {
                target: test_id(1),
                to: Anchor::After(test_id(2)),
                overwrites: [test_id(3)].into(),
            },
        );
        node_roundtrips(
            [],
            Op::Put {
                key: test_id(4),
                value: test_id(5),
                overwrites: [test_id(6), test_id(7)].into(),
            },
        );
        node_roundtrips(
            [test_id(9)],
            Op::Mark {
                start: Anchor::Before(test_id(1)),
                end: Anchor::After(test_id(2)),
                kind_v: test_id(3),
                value: test_id(4),
                overwrites: [].into(),
            },
        );
    }

    #[test]
    fn test_unicode_run() {
        let anchor = test_id(0);
        let mut run = Run::new(Anchor::After(anchor), BTreeSet::new(), '\u{1f600}');
        run.extend('\u{4e2d}');
        run.extend('\u{00e9}');

        let mut buf = Vec::new();
        encode_run(&run, &mut buf);

        let (decoded, size) = decode_run(&buf).unwrap();
        assert_eq!(decoded, run);
        assert_eq!(size, buf.len());
    }

    #[quickcheck]
    fn prop_run_roundtrip(run: Run) -> bool {
        let mut buf = Vec::new();
        encode_run(&run, &mut buf);

        let (decoded, size) = decode_run(&buf).unwrap();
        size == buf.len() && decoded == run
    }

    // --- HashSeq encoder roundtrip tests ---

    #[test]
    fn test_hashseq_empty_roundtrip() {
        let seq = HashSeq::default();
        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(
            seq.iter().collect::<String>(),
            decoded.iter().collect::<String>()
        );
        assert_eq!(seq, decoded);
    }

    #[test]
    fn test_hashseq_simple_roundtrip() {
        let mut seq = HashSeq::default();
        seq.insert(0, 'h');
        seq.insert(1, 'e');
        seq.insert(2, 'l');
        seq.insert(3, 'l');
        seq.insert(4, 'o');

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(decoded.iter().collect::<String>(), "hello");
        assert_eq!(seq, decoded);
    }

    #[test]
    fn test_hashseq_with_removes_roundtrip() {
        let mut seq = HashSeq::default();
        seq.insert(0, 'a');
        seq.insert(1, 'b');
        seq.insert(2, 'c');
        seq.remove(1);

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(decoded.iter().collect::<String>(), "ac");
        assert_eq!(seq, decoded);
    }

    #[test]
    fn test_hashseq_batch_insert_roundtrip() {
        let mut seq = HashSeq::default();
        seq.insert_batch(0, "hello world".chars());

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(decoded.iter().collect::<String>(), "hello world");
        assert_eq!(seq, decoded);
    }

    #[test]
    fn test_hashseq_complex_roundtrip() {
        let mut seq = HashSeq::default();

        seq.insert_batch(0, "hello".chars());
        seq.insert(0, 'X');
        seq.insert(6, 'Y');
        seq.remove(3);

        let original_str: String = seq.iter().collect();

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(decoded.iter().collect::<String>(), original_str);
        assert_eq!(seq, decoded);
    }

    /// A backspace burst — chains the OpRef encoder compresses heavily.
    #[test]
    fn test_hashseq_backspace_chain() {
        let mut seq = HashSeq::default();
        seq.insert_batch(0, "abcdefghij".chars());
        for _ in 0..5 {
            seq.remove(seq.len() - 1);
        }

        let original_str: String = seq.iter().collect();
        assert_eq!(original_str, "abcde");

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(decoded.iter().collect::<String>(), original_str);
        assert_eq!(seq, decoded);
    }

    /// Two replicas editing concurrently with periodic cross-merges: each
    /// side's runs carry deps on the other's elements, producing exactly the
    /// run-level reference cycles the encoder's dependency ordering must
    /// break deterministically (force-emit + dict fallback).
    #[quickcheck]
    fn prop_roundtrip_after_merge(a: Vec<(bool, u8, char)>, b: Vec<(bool, u8, char)>) -> bool {
        fn apply(seq: &mut HashSeq, ops: &[(bool, u8, char)]) {
            for &(is_insert, idx, ch) in ops {
                let idx = idx as usize;
                if is_insert {
                    seq.insert(idx.min(seq.len()), ch);
                } else if !seq.is_empty() {
                    seq.remove(idx.min(seq.len() - 1));
                }
            }
        }
        let mut seq_a = HashSeq::default();
        let mut seq_b = HashSeq::default();
        for (chunk_a, chunk_b) in a.chunks(3).zip(b.chunks(3)) {
            apply(&mut seq_a, chunk_a);
            apply(&mut seq_b, chunk_b);
            seq_a.merge(seq_b.clone());
            seq_b.merge(seq_a.clone());
        }

        let encoded = encode_hashseq(&seq_a);
        let decoded = decode_hashseq(&encoded).unwrap();
        // Blocks derive from the op set, never replica storage, so the
        // encoding is byte-canonical: the decoded copy (whose stored chain
        // grouping may differ) re-encodes to identical bytes, and the two
        // replicas (equal op sets, different arrival orders) encode
        // identically too.
        let encoded2 = encode_hashseq(&decoded);
        decoded == seq_a
            && decoded.iter().collect::<String>() == seq_a.iter().collect::<String>()
            && encoded2 == encoded
            && encode_hashseq(&seq_b) == encoded
            && decode_hashseq_strict(&encoded).is_ok()
    }

    /// The canonical snapshot vector (owed by GRAMMAR_SPEC.md once Part B
    /// normalized): one concurrent document's exact bytes, locked by hash.
    /// A change to block derivation or the stream grammar is a
    /// canonical-form change and must update this hash *knowingly* —
    /// unlike the Part A identity vectors, which never change.
    #[test]
    fn canonical_snapshot_vector() {
        let mut a = HashSeq::default();
        let mut b = HashSeq::default();
        a.insert_batch(0, "hello world".chars());
        b.merge(a.clone());
        a.insert(5, '!');
        b.remove_batch(0, 3);
        a.merge(b.clone());
        b.merge(a.clone());
        assert_eq!(a, b);
        // A move, a splice-anchored insert, and a mark, for trailing-section
        // coverage.
        let e0 = a.id_at(0).unwrap();
        let last = a.id_at(a.len() - 1).unwrap();
        let mv = a.move_element(e0, crate::Anchor::After(last)).unwrap();
        let _ = a.apply(HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(mv.id(), 'x'),
        });
        let s0 = a.id_at(0).unwrap();
        let s2 = a.id_at(2).unwrap();
        a.mark_range(
            crate::Anchor::Before(s0),
            crate::Anchor::After(s2),
            crate::value::Value::String("bold".into()).value_id(),
            crate::value::Value::Bool(true).value_id(),
        )
        .unwrap();
        b.merge(a.clone());

        let bytes = encode_hashseq(&a);
        assert_eq!(encode_hashseq(&b), bytes, "equal sets, equal bytes");
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            "6ad5a035d169815ed53c2ef6926cb132d4de3878a5f9432b205b9a2b0085a14d",
            "canonical snapshot bytes moved — bump knowingly"
        );
    }

    /// Strict mode rejects well-formed but noncanonical bytes: a two-char
    /// typing chain encoded as two single-element run blocks decodes to the
    /// same op set the canonical single-block form does — transport mode
    /// accepts it, strict mode does not.
    #[test]
    fn strict_decode_rejects_noncanonical_grouping() {
        let mut noncanon = Vec::new();
        encode_id(&Id::default(), &mut noncanon); // origin header
        encode_varint(0, &mut noncanon); // empty dict
        encode_varint(2, &mut noncanon); // two blocks
        // block 0: run "a" anchored at the origin (dict entry 0)
        noncanon.push(BLK_RUN_AFTER);
        encode_varint(0 << 2, &mut noncanon); // dict ref 0
        encode_varint(0, &mut noncanon); // no first deps
        encode_string("a", &mut noncanon);
        encode_varint(0, &mut noncanon); // no interior deps
        // block 1: run "b" anchored After(run 0, elem 0) — the canonical
        // form would extend block 0 instead (sole extender = smallest).
        noncanon.push(BLK_RUN_AFTER);
        encode_varint(1, &mut noncanon); // run-element ref (rank 0, ...)
        encode_varint(0, &mut noncanon); // ... offset 0
        encode_varint(0, &mut noncanon);
        encode_string("b", &mut noncanon);
        encode_varint(0, &mut noncanon);
        encode_varint(0, &mut noncanon); // no orphans

        let decoded = decode_hashseq(&noncanon).expect("transport mode accepts");
        assert_eq!(decoded.iter().collect::<String>(), "ab");
        assert_eq!(
            decode_hashseq_strict(&noncanon),
            Err(DecodeError::NotCanonical)
        );
        // The canonical bytes for the same op set: one two-element run.
        let canonical = encode_hashseq(&decoded);
        assert_ne!(canonical, noncanon);
        let strict = decode_hashseq_strict(&canonical).expect("canonical bytes verify");
        assert_eq!(strict, decoded);
    }

    /// Equal op sets encode to identical bytes even when replicas stored
    /// their chains differently: a fork whose smaller-id extender arrived
    /// second is grouped by id, not arrival.
    #[test]
    fn encoding_is_storage_independent() {
        // Replica 1: type "ab", then a concurrent fork "c" after 'a' arrives.
        let mut r1 = HashSeq::default();
        r1.insert_batch(0, "ab".chars());
        let a = r1.id_at(0).unwrap();
        let fork = HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(a, 'c'),
        };
        let mut r2 = HashSeq::default();
        // Replica 2 sees the fork before the run continuation.
        for (id, node) in r1.all_nodes().into_iter().take(1) {
            let _ = r2.apply_with_id(id, node); // 'a'
        }
        let _ = r2.apply(fork.clone());
        for (id, node) in r1.all_nodes() {
            let _ = r2.apply_with_id(id, node); // 'b' (and 'a' dedup)
        }
        let _ = r1.apply(fork);

        assert_eq!(r1, r2);
        assert_eq!(encode_hashseq(&r1), encode_hashseq(&r2));
    }

    /// Deterministic cycle shape: two concurrent runs that each extend with
    /// an interior dep on the other's element.
    #[test]
    fn roundtrip_with_run_level_dep_cycle() {
        let mut a = HashSeq::default();
        let mut b = HashSeq::default();
        a.insert(0, 'a');
        b.insert(0, 'b');
        a.merge(b.clone());
        b.merge(a.clone());
        assert_eq!(a, b);

        // Extend the trailing run with a dep on the other run's tip (insert
        // at end), then extend the leading run likewise (insert at pos 1).
        a.insert(2, 'x');
        a.insert(1, 'y');

        let encoded = encode_hashseq(&a);
        let decoded = decode_hashseq(&encoded).unwrap();
        assert_eq!(decoded, a);
        assert_eq!(
            decoded.iter().collect::<String>(),
            a.iter().collect::<String>()
        );
        assert_eq!(encode_hashseq(&decoded), encoded);
    }

    /// Drive a seq from fuzz ops: (insert?, index, char), indices clamped.
    fn seq_from_ops(ops: &[(bool, u8, char)]) -> HashSeq {
        let mut seq = HashSeq::default();
        for &(is_insert, idx, ch) in ops {
            let idx = idx as usize;
            if is_insert {
                let at = if seq.is_empty() {
                    0
                } else {
                    idx % (seq.len() + 1)
                };
                seq.insert(at, ch);
            } else if !seq.is_empty() {
                seq.remove(idx % seq.len());
            }
        }
        seq
    }

    #[quickcheck]
    fn prop_hashseq_roundtrip_preserves_content(ops: Vec<(bool, u8, char)>) -> bool {
        let seq = seq_from_ops(&ops);
        let decoded = decode_hashseq(&encode_hashseq(&seq)).unwrap();
        seq.iter().collect::<String>() == decoded.iter().collect::<String>()
    }

    #[quickcheck]
    fn prop_hashseq_roundtrip_preserves_equality(ops: Vec<(bool, u8, char)>) -> bool {
        let seq = seq_from_ops(&ops);
        seq == decode_hashseq(&encode_hashseq(&seq)).unwrap()
    }

    /// Encoding the same logical state twice must produce bit-identical bytes,
    /// even when the underlying `HashMap`s have different randomization seeds.
    /// Decoded seqs use fresh `HashMap`s, so this round-trip is a real cross-seed test.
    #[quickcheck]
    fn prop_encoding_is_deterministic(ops: Vec<(bool, u8, char)>) -> bool {
        let seq = seq_from_ops(&ops);
        let first = encode_hashseq(&seq);
        let second = encode_hashseq(&decode_hashseq(&first).unwrap());
        first == second
    }

    #[quickcheck]
    fn prop_hashseq_batch_roundtrip(text: String, remove_indices: Vec<u8>) -> bool {
        let mut seq = HashSeq::default();

        if !text.is_empty() {
            seq.insert_batch(0, text.chars());

            for idx in remove_indices {
                if !seq.is_empty() {
                    let remove_idx = idx as usize % seq.len();
                    seq.remove(remove_idx);
                }
            }
        }

        let original_str: String = seq.iter().collect();

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        original_str == decoded.iter().collect::<String>() && seq == decoded
    }
}

#[cfg(test)]
mod family_wire {
    use super::*;
    use crate::hashweb::tests::{get, insert_value, put, read_text, type_text};
    use crate::value::Value;
    use quickcheck_macros::quickcheck;

    fn s(v: &str) -> Value {
        Value::String(v.into())
    }

    fn kv_script(kv: &mut HashKv, ops: &[(u8, u8, bool)]) {
        for &(k, v, del) in ops {
            let key = Value::Int(k as i64 % 4);
            if del {
                kv.del(key);
            } else {
                kv.put(key, Value::Int(v as i64));
            }
        }
    }

    fn kv_reads(kv: &HashKv) -> Vec<(i64, crate::hashkv::Read)> {
        (0..4).map(|k| (k, kv.read(&Value::Int(k)))).collect()
    }

    #[test]
    fn kv_roundtrip_preserves_reads_and_values() {
        let mut kv = HashKv::default();
        kv.put(s("name"), s("david"));
        kv.put(s("n"), Value::Int(7));
        kv.del(s("n"));
        kv.put(s("n"), Value::Int(9));

        let bytes = encode_hashkv(&kv);
        let decoded = decode_hashkv_strict(&bytes).expect("strict");
        assert_eq!(decoded, kv);
        assert_eq!(kv_reads(&decoded), kv_reads(&kv));
        assert_eq!(
            decoded.get(&s("name")),
            Some(s("david")),
            "artifacts travel"
        );
        assert_eq!(decoded.get(&s("n")), Some(Value::Int(9)));
        assert_eq!(decoded.tips(), kv.tips());
    }

    #[test]
    fn kv_refused_ops_vanish_and_conflicts_roundtrip() {
        let mut a = HashKv::default();
        let mut b = HashKv::default();
        a.put(s("k"), s("from-a"));
        b.put(s("k"), s("from-b"));
        a.merge(b);
        // a seq op is refused in a map — dropped, so the wire never sees it
        let before = encode_hashkv(&a);
        let origin = a.origin();
        let bad = HashNode {
            pins: BTreeSet::new(),
            op: Op::insert_after(origin, 'x'),
        };
        let bad_id = bad.id();
        let _ = a.apply(bad);
        assert!(!a.contains_node(&bad_id));
        assert_eq!(encode_hashkv(&a), before);

        let decoded = decode_hashkv_strict(&encode_hashkv(&a)).expect("strict");
        assert_eq!(decoded, a);
        assert_eq!(decoded.delivery.orphans().count(), 0);
        assert!(matches!(
            decoded.read(&s("k")),
            crate::hashkv::Read::Conflict(_)
        ));
    }

    /// Equal op sets (and stores) encode identically across merge orders.
    #[quickcheck]
    fn prop_kv_bytes_canonical(a: Vec<(u8, u8, bool)>, b: Vec<(u8, u8, bool)>) -> bool {
        let mut kv_a = HashKv::default();
        let mut kv_b = HashKv::default();
        kv_script(&mut kv_a, &a);
        kv_script(&mut kv_b, &b);
        let mut ab = kv_a.clone();
        ab.merge(kv_b.clone());
        let mut ba = kv_b;
        ba.merge(kv_a);
        let bytes = encode_hashkv(&ab);
        bytes == encode_hashkv(&ba)
            && encode_hashkv(&decode_hashkv(&bytes).unwrap()) == bytes
            && decode_hashkv_strict(&bytes).is_ok()
    }

    #[test]
    fn web_roundtrip_block_document() {
        let mut doc = HashWeb::new();
        let root = doc.create_kv(Id([9; 32]));
        let p1 = put(&mut doc, &root, s("block-1"), s("kv"));
        let block = doc.create_kv(p1.id());
        let p2 = put(&mut doc, &block, s("content"), s("seq"));
        let content = doc.create_seq(p2.id());
        put(&mut doc, &block, s("color"), s("blue"));
        type_text(&mut doc, &content, 0, "hello world");
        let pi = insert_value(&mut doc, &content, 5, &s("embed"));
        let inner = doc.create_seq(pi.id());
        type_text(&mut doc, &inner, 0, "embedded");

        let bytes = encode_hashweb(&doc);
        let decoded = decode_hashweb_strict(&bytes).expect("strict");
        assert_eq!(decoded, doc);
        assert_eq!(read_text(&decoded, &inner), "embedded");
        // Register state is intact in the inner map; artifact bytes resolve
        // through the document-wide store (inner stores are replica-local
        // views and deliberately not canonical snapshot state).
        assert!(matches!(
            decoded.kv(&block).unwrap().read(&s("color")),
            crate::hashkv::Read::One(_)
        ));
        assert_eq!(get(&decoded, &block, &s("color")), Some(s("blue")));
        // Routing survives: an edit applied to the decoded copy routes home.
        let mut decoded = decoded;
        type_text(&mut decoded, &inner, 8, "!");
        assert_eq!(read_text(&decoded, &inner), "embedded!");
    }

    /// Loading a placed text leaves nothing behind in the waiting list: its
    /// elements never pass through it.
    #[test]
    fn a_placed_text_loads_without_waiting() {
        let mut seq = HashSeq::new(Id([7; 32]));
        seq.place(Id([8; 32]));
        seq.insert_batch(0, "a text that hangs on its placement".chars());
        let bytes = encode_hashseq(&seq);
        let decoded = decode_hashseq(&bytes).unwrap();
        assert_eq!(decoded.delivery.orphaned.capacity(), 0);
        assert_eq!(decoded.iter().collect::<String>(), seq.iter().collect::<String>());
        assert_eq!(encode_hashseq(&decoded), bytes);
    }

    #[test]
    fn web_parked_orphans_roundtrip() {
        // An object's ops delivered before this replica knows the object
        // orphan store-wide on its object id; the snapshot carries the
        // envelopes and decode re-orphans.
        let mut a = HashWeb::new();
        let root = a.create_kv(Id([9; 32]));
        let p = put(&mut a, &root, s("t"), s("seq"));
        let child = a.create_seq(p.id());
        type_text(&mut a, &child, 0, "x");
        let child_nodes = a.seq(&child).unwrap().all_nodes();

        let mut fresh = HashWeb::new();
        for (id, node) in child_nodes {
            let _ = fresh.apply_to_with_id(child, id, node);
        }
        assert_eq!(fresh.orphans().count(), 1);

        let decoded = decode_hashweb_strict(&encode_hashweb(&fresh)).expect("strict");
        assert_eq!(decoded.orphans().count(), 1);
        // Opening the object wakes the re-orphaned envelope.
        let mut decoded = decoded;
        assert_eq!(decoded.create_seq(p.id()), child);
        assert_eq!(decoded.orphans().count(), 0);
        assert_eq!(read_text(&decoded, &child), "x");
    }

    /// A snapshot whose trailing section repeats a orphaned envelope decodes
    /// to ONE orphaned envelope (store-wide orphaning dedups by node id); the
    /// doubled bytes are then non-canonical and strict rejects them.
    #[test]
    fn web_duplicated_parked_envelope_decodes_once() {
        let mut a = HashWeb::new();
        let child = a.create_seq(Id([5; 32]));
        type_text(&mut a, &child, 0, "x");
        let child_nodes = a.seq(&child).unwrap().all_nodes();
        let mut fresh = HashWeb::new();
        for (id, node) in &child_nodes {
            let _ = fresh.apply_to_with_id(child, *id, node.clone());
        }
        let bytes = encode_hashweb(&fresh);

        // The trailing section is `count ‖ (obj ‖ node)*`; rebuild it with
        // the single envelope repeated.
        let mut envelope = Vec::new();
        encode_id(&child, &mut envelope);
        encode_hash_node(&child_nodes[0].1, &mut envelope);
        let head = bytes.len() - envelope.len() - 1;
        assert_eq!(bytes[head], 1);
        assert_eq!(&bytes[head + 1..], &envelope[..]);
        let mut doubled = bytes[..head].to_vec();
        doubled.push(2);
        doubled.extend_from_slice(&envelope);
        doubled.extend_from_slice(&envelope);

        let decoded = decode_hashweb(&doubled).expect("transport decode");
        assert_eq!(decoded.orphans().count(), 1);
        assert_eq!(encode_hashweb(&decoded), bytes);
        assert_eq!(
            decode_hashweb_strict(&doubled).err(),
            Some(DecodeError::NotCanonical)
        );
    }

    #[test]
    fn web_bytes_canonical_across_merge_orders() {
        let mut base = HashWeb::new();
        let root = base.create_kv(Id([9; 32]));
        let pt = put(&mut base, &root, s("text"), s("seq"));
        let text = base.create_seq(pt.id());
        let pm = put(&mut base, &root, s("meta"), s("kv"));
        let meta = base.create_kv(pm.id());

        let mut r1 = base.clone();
        let mut r2 = base.clone();
        type_text(&mut r1, &text, 0, "hello");
        put(&mut r2, &meta, s("status"), s("draft"));

        let mut m1 = r1.clone();
        m1.merge(r2.clone());
        let mut m2 = r2;
        m2.merge(r1);
        assert_eq!(encode_hashweb(&m1), encode_hashweb(&m2));
    }
}

#[cfg(test)]
mod remove_roundtrip {
    use super::*;
    use quickcheck_macros::quickcheck;

    /// An op depending on a removed stretch keeps its dependency through a
    /// snapshot, and the stretch is one block.
    #[test]
    fn test_removed_stretch_roundtrip_identity() {
        let mut seq = HashSeq::default();
        seq.insert_batch(0, "abc".chars());
        seq.remove_batch(0, 2);
        assert_eq!(seq.remove_runs.len(), 1, "stored as one run");
        seq.insert(0, 'x'); // depends on the last remove's id

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        assert_eq!(
            decoded.iter().collect::<String>(),
            seq.iter().collect::<String>(),
        );
        assert_eq!(seq, decoded, "tips must survive the roundtrip");
    }

    /// Backspace bursts coalesce into a single in-memory RemoveRun.
    #[test]
    fn test_backspace_burst_coalesces() {
        let mut seq = HashSeq::default();
        seq.insert_batch(0, "abcdefgh".chars());
        for _ in 0..5 {
            seq.remove(seq.len() - 1);
        }
        assert_eq!(seq.iter().collect::<String>(), "abc");
        assert_eq!(seq.remove_runs.len(), 1, "one chain for the whole burst");
        let chain = seq.remove_runs.values().next().unwrap();
        assert_eq!(chain.len(), 5);

        // The chain decompresses to the exact nodes a peer would have seen.
        let mut other = HashSeq::default();
        other.merge(seq.clone());
        assert_eq!(other, seq);
    }

    /// Roundtrip with mixed single and batch removes (exercises remove chains,
    /// the other-removes section, and ops depending on remove ids).
    #[quickcheck]
    fn prop_batch_remove_roundtrip(text: String, edits: Vec<(u8, u8, bool)>) -> bool {
        let mut seq = HashSeq::default();
        if !text.is_empty() {
            seq.insert_batch(0, text.chars());
        }
        for (idx, amount, insert_after) in edits {
            if !seq.is_empty() {
                let idx = idx as usize % seq.len();
                let amount = 1 + amount as usize % 5;
                seq.remove_batch(idx, amount);
            }
            if insert_after {
                let pos = if seq.is_empty() {
                    0
                } else {
                    idx as usize % (seq.len() + 1)
                };
                seq.insert(pos, 'x');
            }
        }

        let encoded = encode_hashseq(&seq);
        let decoded = decode_hashseq(&encoded).unwrap();

        decoded.iter().collect::<String>() == seq.iter().collect::<String>() && seq == decoded
    }
}

#[cfg(test)]
mod legacy_compat {
    /// Manual check: decode a pre-Place (legacy, no-magic) state file and
    /// verify it re-encodes as v2 and round-trips. Run with
    /// `LEGACY_SNAPSHOT=/path cargo test legacy_snapshot_upgrades -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn legacy_snapshot_upgrades() {
        let path = std::env::var("LEGACY_SNAPSHOT").expect("set LEGACY_SNAPSHOT");
        let bytes = std::fs::read(&path).expect("read snapshot");
        let web = super::decode_hashweb(&bytes).expect("legacy decode");
        eprintln!(
            "decoded {} objects from legacy snapshot",
            web.object_count()
        );
        assert!(web.object_count() > 0);
        let v2 = super::encode_hashweb(&web);
        assert!(v2.starts_with(b"HWB2"));
        let web2 = super::decode_hashweb_strict(&v2).expect("v2 strict");
        assert_eq!(web2, web, "legacy state upgrades losslessly to v2");
    }
}

// --- Delta wire frames (APP_NOTES #8: authored-ops deltas) ---
//
// Steady-state sync ships ops, not snapshots. A delta message is
//
//   0xDF ‖ artifacts ‖ [ kind:u8 ‖ origin:32 ‖ n:varint ‖ n × (len:varint ‖ op) ]*
//   artifacts = n:varint ‖ n × (len:varint ‖ artifact bytes)
//
// where `op` is a standalone tagged node (`encode_hash_node`) or, in a
// sequence, a run of chained char inserts (`TAG_RUN`, `encode_run`; see
// `pack_ops`): full ids only at the chain's edges. Frames
// are addressed by **(kind, origin)** — the openable address — never by
// object id: the id derivation is one-way, so a receiver could not open
// an unknown object addressed by id, and its ops would orphan forever.
// Apply is idempotent (dedup at the object layer), so echo and replay
// are harmless; out-of-order arrival orphans on refs per the ordinary
// orphan machinery.
//
// The artifact section holds the values the message's own ops name and
// cannot spell (a key or title past the identity form): the sender picks
// them (`HashWeb::artifacts_named`), the receiver derives each id from the
// bytes. Ops and their names then arrive or are lost together; a peer asks
// again for ops it lacks, never for a name. A blob too large to share a
// message travels alone, once, as a 0xAF frame (tag ‖ raw bytes).
//
// (0xDE was the delta without the section; nothing reads it any more.)

pub const DELTA_TAG: u8 = 0xDF;
pub const ARTIFACT_TAG: u8 = 0xAF;

/// The longest run `pack_ops` builds (chars): keeps one delta entry far below
/// any transport's frame cap, so frames can always be cut between entries.
pub const MAX_PACKED_RUN: usize = 4096;

/// An op set of one object (in apply order) as delta entries: each maximal
/// chain of adjacent char inserts — `Insert{After(previous)}`, the typing
/// shape — becomes one `Run`, and each maximal chain of adjacent removes along
/// typed text one `RemoveSpan` (full ids only at the edges); every other node
/// stays standalone. Only adjacent nodes join, so the entries apply in the
/// same order as the nodes. Both rebuild the identical nodes, so packing
/// changes bytes, not ops. `seq` is the sequence the ops come from (it knows
/// what was typed after what); without it, removes stay standalone.
pub fn pack_ops(nodes: &[HashNode], seq: Option<&HashSeq>) -> Vec<EncodableOp> {
    /// The chain being grown.
    enum Open {
        Run(Run),
        /// The span, its last remove's id, and that remove's target.
        Removes(RemoveSpan, Id, Id),
    }
    fn flush(open: Option<Open>, start: &HashNode, out: &mut Vec<EncodableOp>) {
        match open {
            Some(Open::Run(r)) if r.len() > 1 => out.push(EncodableOp::Run(r)),
            Some(Open::Removes(s, ..)) if s.count > 1 => out.push(EncodableOp::Removes(s)),
            Some(_) => out.push(EncodableOp::Node(start.clone())),
            None => {}
        }
    }
    let typed_after = |id: &Id| seq.and_then(|s| s.typed_after_id(id));
    let mut out = Vec::with_capacity(nodes.len());
    let mut open: Option<Open> = None;
    let mut start = 0usize;
    for (i, n) in nodes.iter().enumerate() {
        match (open.as_mut(), &n.op) {
            (
                Some(Open::Run(r)),
                Op::Insert {
                    at: Anchor::After(p),
                    payload: Payload::Char(ch),
                },
            ) => {
                let last = *r.elements.last().expect("a run has an element");
                if *p == last && !n.pins.contains(&last) && r.len() < MAX_PACKED_RUN {
                    r.extend_with_pins(*ch, n.pins.clone());
                    continue;
                }
            }
            (Some(Open::Removes(s, last, removed)), Op::Remove(t))
                if s.count < MAX_PACKED_RUN && n.pins.len() == 1 && n.pins.contains(last) =>
            {
                let back = typed_after(removed) == Some(t);
                let forward = typed_after(t) == Some(&*removed);
                if (back && (s.count == 1 || !s.forward))
                    || (forward && (s.count == 1 || s.forward))
                {
                    s.forward = forward;
                    s.count += 1;
                    if forward {
                        s.end = *t;
                    }
                    (*last, *removed) = (n.id(), *t);
                    continue;
                }
            }
            _ => {}
        }
        flush(open.take(), &nodes[start], &mut out);
        start = i;
        open = match &n.op {
            Op::Insert {
                at,
                payload: Payload::Char(ch),
            } if !n.pins.contains(at.id()) => {
                Some(Open::Run(Run::new(*at, n.pins.clone(), *ch)))
            }
            Op::Remove(t) if seq.is_some() => {
                let span = RemoveSpan {
                    pins: n.pins.clone(),
                    end: *t,
                    count: 1,
                    forward: false,
                };
                Some(Open::Removes(span, n.id(), *t))
            }
            _ => {
                out.push(EncodableOp::Node(n.clone()));
                None
            }
        };
    }
    if open.is_some() {
        flush(open, &nodes[start], &mut out);
    }
    out
}

/// One object's delta entries, each `len ‖ op` (`pack_ops`, `encode_op`).
pub fn encode_delta_entries(nodes: &[HashNode], seq: Option<&HashSeq>) -> Vec<Vec<u8>> {
    pack_ops(nodes, seq)
        .iter()
        .map(|op| {
            let mut e = Vec::new();
            encode_op(op, &mut e);
            e
        })
        .collect()
}

/// Encode delta groups (`HashWeb::deltas_for`) and the artifacts that ride
/// with them (`HashWeb::artifacts_named`) as one message. `seq_of` finds the
/// sequence a group's ops come from, by object id (`HashWeb::seq`).
pub fn encode_delta<'a>(
    seq_of: impl Fn(&Id) -> Option<&'a HashSeq>,
    artifacts: &[&[u8]],
    groups: &[DeltaGroup],
) -> Vec<u8> {
    let mut buf = vec![DELTA_TAG];
    encode_varint(artifacts.len(), &mut buf);
    for a in artifacts {
        encode_varint(a.len(), &mut buf);
        buf.extend_from_slice(a);
    }
    for (kind, origin, nodes) in groups {
        buf.push(*kind);
        encode_id(origin, &mut buf);
        let seq = seq_of(&crate::object_id(*kind, origin));
        let entries = encode_delta_entries(nodes, seq);
        encode_varint(entries.len(), &mut buf);
        for e in entries {
            encode_varint(e.len(), &mut buf);
            buf.extend_from_slice(&e);
        }
    }
    buf
}

/// A decoded delta message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delta {
    /// Canonical value bytes; each one's id is their hash.
    pub artifacts: Vec<Vec<u8>>,
    pub groups: Vec<DecodedGroup>,
}

/// One object's `(kind, origin, ops)`, in apply order.
pub type DecodedGroup = (u8, Id, Vec<DeltaOp>);

/// One op of a decoded delta.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaOp {
    /// A node and the id decoding derived for it.
    Node(Id, HashNode),
    /// A run of removes; the sequence it lands in knows which.
    Removes(RemoveSpan),
}

/// Decode a delta message, runs unpacked into their nodes.
pub fn decode_delta(bytes: &[u8]) -> Result<Delta, DecodeError> {
    if bytes.first() != Some(&DELTA_TAG) {
        return Err(DecodeError::InvalidOpTag(
            bytes.first().copied().unwrap_or(0),
        ));
    }
    let mut c = Cursor { bytes, pos: 1 };
    // Counts are untrusted: nothing is sized from them.
    let mut artifacts = Vec::new();
    for _ in 0..c.step(decode_varint)? {
        let len = c.step(decode_varint)?;
        artifacts.push(c.take(len)?.to_vec());
    }
    let mut groups = Vec::new();
    while c.pos < bytes.len() {
        let kind = c.byte()?;
        if kind != OBJ_SEQ && kind != OBJ_KV {
            return Err(DecodeError::InvalidOpTag(kind));
        }
        let origin = c.step(decode_id)?;
        let mut nodes = Vec::new();
        for _ in 0..c.step(decode_varint)? {
            let len = c.step(decode_varint)?;
            let slice = c.take(len)?;
            let (op, used) = decode_op(slice)?;
            if used != len {
                return Err(DecodeError::UnexpectedEof);
            }
            match op {
                EncodableOp::Node(node) => nodes.push(DeltaOp::Node(node.id(), node)),
                // A typing chain (`pack_ops`): `decode_run` validated it and
                // derived each element's id from content. Only sequences type.
                EncodableOp::Run(run) if kind == OBJ_SEQ => nodes.extend(
                    run.decompress_with_ids().into_iter().map(|(id, n)| DeltaOp::Node(id, n)),
                ),
                EncodableOp::Run(_) => return Err(DecodeError::InvalidOpTag(TAG_RUN)),
                EncodableOp::Removes(span) if kind == OBJ_SEQ => nodes.push(DeltaOp::Removes(span)),
                EncodableOp::Removes(_) => return Err(DecodeError::InvalidOpTag(TAG_REMOVE_SPAN)),
            }
        }
        groups.push((kind, origin, nodes));
    }
    Ok(Delta { artifacts, groups })
}

impl Delta {
    /// How many removes its spans stand for: a span of a few dozen bytes is thousands of ops, so
    /// a receiver that does not trust the sender bounds this, too.
    pub fn removes(&self) -> usize {
        let ops = self.groups.iter().flat_map(|(_, _, ops)| ops);
        ops.map(|op| match op {
            DeltaOp::Removes(span) => span.count,
            DeltaOp::Node(..) => 0,
        })
        .sum()
    }

    /// Apply to a store: keep the artifacts, then open each addressed object
    /// (idempotent) and deliver its nodes through the normal apply path.
    /// Returns how much was news — artifacts not held, nodes applied or newly
    /// orphaned; echoes and replays count zero.
    pub fn apply(self, web: &mut HashWeb) -> usize {
        let mut news = 0usize;
        // First: a map copies the names its ops use as they are delivered.
        for bytes in self.artifacts {
            let id = crate::value::value_id_of_bytes(&bytes);
            if !crate::value::is_identity(&id) && web.artifact_bytes(&id).is_none() {
                web.provide_artifact_bytes(bytes);
                news += 1;
            }
        }
        for (kind, origin, nodes) in self.groups {
            let obj = if kind == OBJ_SEQ { web.create_seq(origin) } else { web.create_kv(origin) };
            for op in nodes {
                news += match op {
                    DeltaOp::Node(id, node) => {
                        usize::from(web.apply_to_with_id(obj, id, node).is_ok_and(Outcome::is_news))
                    }
                    // Only a sequence's group carries one (`decode_delta`).
                    DeltaOp::Removes(span) => {
                        web.seq_mut(&obj).map_or(0, |s| s.apply_remove_span(span).unwrap_or(0))
                    }
                };
            }
        }
        news
    }
}

/// Decode a delta message and apply it (`Delta::apply`). A message that does
/// not decode changes nothing.
pub fn apply_delta(web: &mut HashWeb, bytes: &[u8]) -> Result<usize, DecodeError> {
    Ok(decode_delta(bytes)?.apply(web))
}

// ---- frontier frames ------------------------------------------------------
//
//   0xC1 ‖ [ kind:u8 ‖ origin:32 ‖ n:varint ‖ n × id:32 ]*
//
// A replica's clock, object by object: the tips of each object it
// holds. The receiver decodes it as the sender's clock
// (`decode_frontier`) and answers with `deltas_for` — a hello that
// costs the tips, not the history. An object absent from the frame is
// one the sender does not hold, so the whole object ships.

pub const FRONTIER_TAG: u8 = 0xC1;

/// Encode `web`'s frontier (`HashWeb::frontier`) as one 0xC1 frame.
pub fn encode_frontier(web: &HashWeb) -> Vec<u8> {
    let mut buf = vec![FRONTIER_TAG];
    for (kind, origin, tips) in web.frontier() {
        buf.push(kind);
        encode_id(&origin, &mut buf);
        encode_id_set(&tips, &mut buf);
    }
    buf
}

/// A peer's 0xC1 frontier frame as its clock: the peer holds exactly
/// the objects named, at exactly those tips.
pub fn decode_frontier(bytes: &[u8]) -> Result<HashWebClock, DecodeError> {
    if bytes.first() != Some(&FRONTIER_TAG) {
        return Err(DecodeError::InvalidOpTag(
            bytes.first().copied().unwrap_or(0),
        ));
    }
    let mut c = Cursor { bytes, pos: 1 };
    let mut clock = HashWebClock::new();
    while c.pos < bytes.len() {
        let kind = c.byte()?;
        if kind != OBJ_SEQ && kind != OBJ_KV {
            return Err(DecodeError::InvalidOpTag(kind));
        }
        let origin = c.step(decode_id)?;
        let tips = c.step(decode_id_set)?;
        clock
            .objs
            .insert(crate::object_id(kind, &origin), Clock(tips));
    }
    Ok(clock)
}

#[cfg(test)]
mod delta_tests {
    use super::*;

    fn oid(n: u8) -> Id {
        Id([n; 32])
    }

    /// The delta's nodes encoded one standalone node per entry (the old form).
    fn nodewise_len(groups: &[(u8, Id, Vec<HashNode>)]) -> usize {
        groups
            .iter()
            .flat_map(|g| &g.2)
            .map(|n| {
                let mut b = Vec::new();
                encode_hash_node(n, &mut b);
                b.len() + 1
            })
            .sum()
    }

    /// Typing chains ride as runs: the same op set arrives (B converges to
    /// A's canonical bytes) for a fraction of the node-by-node size, across
    /// removes typed through (interior pins), a Before-anchored start, a
    /// mid-text insert and an atom in between.
    #[test]
    fn typing_packs_into_runs_and_replays_exactly() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        let seq = a.seq_mut(&s).unwrap();
        seq.insert_batch(0, "the quick brown fox".chars());
        seq.remove_batch(4, 6); // "the brown fox"
        for (i, c) in " jumps".chars().enumerate() {
            seq.insert(13 + i, c); // typed one key at a time, after a remove
        }
        seq.insert(0, '>');
        seq.insert_batch(5, "very ".chars());
        seq.insert_value(3, oid(9));
        seq.remove(1);
        let text: String = a.seq(&s).unwrap().iter().collect();

        let groups = a.deltas_for(&HashWebClock::new());
        let entries = pack_ops(&groups[0].2, a.seq(&s));
        assert!(entries.iter().any(|e| matches!(e, EncodableOp::Run(r) if r.len() > 5)));
        assert!(entries.len() < groups[0].2.len() / 3, "{} entries", entries.len());
        let msg = encode_delta(|o| a.seq(o), &[], &groups);
        assert!(msg.len() * 2 < nodewise_len(&groups), "{} vs {}", msg.len(), nodewise_len(&groups));

        let mut b = HashWeb::new();
        let delivered = apply_delta(&mut b, &msg).unwrap();
        assert_eq!(delivered, groups[0].2.len());
        assert_eq!(b.seq(&s).unwrap().iter().collect::<String>(), text);
        assert_eq!(encode_hashweb(&a), encode_hashweb(&b));
        assert_eq!(apply_delta(&mut b, &msg).unwrap(), 0, "replay is a no-op");
    }

    /// A delta that only extends what the peer holds: the run's anchor is a
    /// node outside the set (a full id), and it applies on top.
    #[test]
    fn a_run_anchors_on_what_the_peer_already_has() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let mut b = HashWeb::new();
        apply_delta(&mut b, &encode_delta(|o| a.seq(o), &[], &a.deltas_for(&HashWebClock::new()))).unwrap();
        let seen = b.clock();
        a.seq_mut(&s).unwrap().insert_batch(5, " world".chars());
        let groups = a.deltas_for(&seen);
        assert_eq!(pack_ops(&groups[0].2, a.seq(&s)).len(), 1, "one run");
        apply_delta(&mut b, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap();
        assert_eq!(b.seq(&s).unwrap().iter().collect::<String>(), "hello world");
    }

    /// Long pastes split at MAX_PACKED_RUN, so no entry outgrows a frame.
    #[test]
    fn long_runs_split() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        let text: String = (0..MAX_PACKED_RUN * 2 + 10).map(|i| (b'a' + (i % 26) as u8) as char).collect();
        a.seq_mut(&s).unwrap().insert_batch(0, text.chars());
        let groups = a.deltas_for(&HashWebClock::new());
        let entries = pack_ops(&groups[0].2, a.seq(&s));
        assert_eq!(entries.len(), 3);
        assert!(entries.iter().all(|e| matches!(e, EncodableOp::Run(r) if r.len() <= MAX_PACKED_RUN)));
        let mut b = HashWeb::new();
        apply_delta(&mut b, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap();
        assert_eq!(b.seq(&s).unwrap().iter().collect::<String>(), text);
    }

    /// Every way of deleting packs, and arrives as the same ops: a removed
    /// selection and a Backspace burst (from the end), a Delete burst (from
    /// the start), a selection over text typed in pieces.
    #[test]
    fn removes_pack_into_spans_and_replay_exactly() {
        let cases: [(&str, fn(&mut HashSeq), bool, usize); 4] = [
            ("selection", |s| { s.remove_batch(10, 500); }, false, 1),
            ("backspace", |s| (0..500).rev().for_each(|i| s.remove(10 + i)), false, 1),
            ("delete", |s| (0..500).for_each(|_| s.remove(10)), true, 1),
            ("across pieces", |s| { s.insert_batch(300, "inserted ".chars()); s.remove_batch(10, 509); }, false, 3),
        ];
        for (name, edit, forward, spans) in cases {
            let mut a = HashWeb::new();
            let s = a.create_seq(oid(1));
            a.seq_mut(&s).unwrap().insert_batch(0, "0123456789".repeat(60).chars());
            let mut b = decode_hashweb(&encode_hashweb(&a)).unwrap();
            let seen = a.clock();
            edit(a.seq_mut(&s).unwrap());

            let groups = a.deltas_for(&seen);
            let ops = pack_ops(&groups[0].2, a.seq(&s));
            let packed: Vec<&RemoveSpan> =
                ops.iter().filter_map(|o| if let EncodableOp::Removes(r) = o { Some(r) } else { None }).collect();
            assert_eq!(packed.len(), spans, "{name}");
            assert!(packed.iter().all(|r| r.forward == forward), "{name}");
            let msg = encode_delta(|o| a.seq(o), &[], &groups);
            assert!(msg.len() < 400, "{name}: {} bytes", msg.len());
            assert_eq!(apply_delta(&mut b, &msg).unwrap(), groups[0].2.len(), "{name}");
            assert_eq!(encode_hashweb(&a), encode_hashweb(&b), "{name}");
            assert_eq!(apply_delta(&mut b, &msg).unwrap(), 0, "{name}: replay is a no-op");
        }
    }

    /// A stretch past MAX_PACKED_RUN is several spans, so no entry outgrows a frame
    /// however much is deleted.
    #[test]
    fn long_removes_split() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_batch(0, "x".repeat(MAX_PACKED_RUN * 3).chars());
        let mut b = decode_hashweb(&encode_hashweb(&a)).unwrap();
        let seen = a.clock();
        a.seq_mut(&s).unwrap().remove_batch(0, usize::MAX);
        let groups = a.deltas_for(&seen);
        assert_eq!(pack_ops(&groups[0].2, a.seq(&s)).len(), 3);
        apply_delta(&mut b, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap();
        assert!(b.seq(&s).unwrap().is_empty());
        assert_eq!(encode_hashweb(&a), encode_hashweb(&b));
    }

    /// Removes that overtake their text wait for it, through a merge too; the
    /// clock does not claim them meanwhile.
    #[test]
    fn a_span_waits_for_its_text() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let text = encode_delta(|o| a.seq(o), &[], &a.deltas_for(&HashWebClock::new()));
        let seen = a.clock();
        a.seq_mut(&s).unwrap().remove_batch(1, 3);
        let removes = encode_delta(|o| a.seq(o), &[], &a.deltas_for(&seen));

        let mut b = HashWeb::new();
        assert_eq!(apply_delta(&mut b, &removes).unwrap(), 1, "held");
        assert_eq!(apply_delta(&mut b, &removes).unwrap(), 0, "once");
        assert_eq!(b.seq(&s).unwrap().waiting(), 1);
        assert_eq!(a.deltas_for(&b.clock())[0].2.len(), 5 + 3, "a peer would send them again");

        let mut c = HashWeb::new();
        c.merge(b.clone());
        for web in [&mut b, &mut c] {
            apply_delta(web, &text).unwrap();
            assert_eq!(web.seq(&s).unwrap().waiting(), 0);
            assert_eq!(web.seq(&s).unwrap().iter().collect::<String>(), "ho");
            assert_eq!(encode_hashweb(web), encode_hashweb(&a));
        }
    }

    /// A span that names no stretch changes nothing, and an absurd one does
    /// not decode.
    #[test]
    fn hostile_spans_are_refused() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        let seq = a.seq_mut(&s).unwrap();
        seq.insert_batch(0, "abc".chars());
        let (first, last) = (seq.id_at(0).unwrap(), seq.id_at(2).unwrap());
        let span = |end, count, pins: &[Id]| RemoveSpan {
            pins: pins.iter().copied().collect(),
            end,
            count,
            forward: false,
        };
        // Past the start of the text; an end that is no element; a first pin
        // that repeats the target.
        for bad in [span(last, 4, &[]), span(oid(1), 1, &[]), span(first, 1, &[first])] {
            assert!(seq.apply_remove_span(bad).is_err());
        }
        assert_eq!(seq.iter().collect::<String>(), "abc");
        for count in [0, MAX_PACKED_RUN + 1, usize::MAX >> 1] {
            let mut bytes = Vec::new();
            encode_op(&EncodableOp::Removes(span(last, count, &[])), &mut bytes);
            assert_eq!(decode_op(&bytes).err(), Some(DecodeError::InvalidSpan(count)));
        }
    }

    /// Random typing and deleting on two replicas, each edit sent as a delta
    /// and delivered in any order: both end at the same bytes.
    #[quickcheck_macros::quickcheck]
    fn prop_deltas_converge_in_any_order(edits: Vec<(bool, u8, u8, u8)>, seed: u64) -> bool {
        let mut webs = [HashWeb::new(), HashWeb::new()];
        let s = webs[0].create_seq(oid(1));
        webs[1].create_seq(oid(1));
        let mut wires: [Vec<Vec<u8>>; 2] = [Vec::new(), Vec::new()];
        let mut rng = seed | 1;
        let mut next = move |n: usize| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng as usize) % n
        };
        for (who, at, del, ins) in edits {
            let me = usize::from(who);
            let seen = webs[me].clock();
            let seq = webs[me].seq_mut(&s).unwrap();
            let at = at as usize % (seq.len() + 1);
            seq.remove_batch(at, del as usize % 12);
            seq.insert_batch(at, (0..ins % 12).map(|i| (b'a' + i) as char));
            let groups = webs[me].deltas_for(&seen);
            if !groups.is_empty() {
                let web = &webs[me];
                wires[me].push(encode_delta(|o| web.seq(o), &[], &groups));
            }
            // Sometimes the other hears one of them, out of order.
            if next(3) == 0 && !wires[me].is_empty() {
                let i = next(wires[me].len());
                let msg = wires[me].swap_remove(i);
                apply_delta(&mut webs[1 - me], &msg).unwrap();
            }
        }
        for me in 0..2 {
            while !wires[me].is_empty() {
                let i = next(wires[me].len());
                let msg = wires[me].swap_remove(i);
                apply_delta(&mut webs[1 - me], &msg).unwrap();
            }
        }
        webs[0].seq(&s).unwrap().waiting() == 0
            && encode_hashweb(&webs[0]) == encode_hashweb(&webs[1])
            && decode_hashweb(&encode_hashweb(&webs[0])).unwrap().clock() == webs[0].clock()
    }

    /// Runs are sequence ops: a kv group carrying one is refused.
    #[test]
    fn a_run_in_a_kv_group_is_refused() {
        let run = Run::from_text(Anchor::After(oid(2)), BTreeSet::new(), "ab", BTreeMap::new()).unwrap();
        let mut entry = Vec::new();
        encode_op(&EncodableOp::Run(run), &mut entry);
        let mut msg = vec![DELTA_TAG, 0, OBJ_KV];
        encode_id(&oid(2), &mut msg);
        encode_varint(1, &mut msg);
        encode_varint(entry.len(), &mut msg);
        msg.extend_from_slice(&entry);
        assert_eq!(apply_delta(&mut HashWeb::new(), &msg).err(), Some(DecodeError::InvalidOpTag(TAG_RUN)));
    }

    /// The delta loop end to end: author on A, drain,
    /// apply on B — states converge to identical canonical bytes; replay
    /// and echo are no-ops.
    #[test]
    fn delta_roundtrip_replay_and_convergence() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        let k = a.create_kv(oid(2));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let key = a.provide_value(&crate::value::Value::String("title".into()));
        let val = a.provide_value(&crate::value::Value::String("Doc".into()));
        a.kv_mut(&k).unwrap().put_ids(key, val);
        let link = a.seq_mut(&s).unwrap().insert_value(5, oid(3));
        a.seq_mut(&s).unwrap().place(link.id());

        let groups = a.deltas_for(&HashWebClock::new()); // B holds nothing yet
        assert!(!groups.is_empty());
        let msg = encode_delta(|o| a.seq(o), &[], &groups);
        assert_eq!(msg[0], DELTA_TAG);
        // Last sent: against our own clock a second take is empty.
        let b_clock = a.clock();
        assert!(a.deltas_for(&b_clock).is_empty());

        // B receives the delta cold — objects opened from (kind, origin).
        let mut b = HashWeb::new();
        let delivered = apply_delta(&mut b, &msg).expect("applies");
        assert_eq!(delivered, 5 + 1 + 1 + 1); // chars + put + atom + place
        assert_eq!(encode_hashweb(&a), encode_hashweb(&b));

        // Echo/replay: applying the same delta again changes nothing —
        // and reports nothing new (clients skip the re-render on 0).
        assert_eq!(apply_delta(&mut b, &msg).expect("replay ok"), 0);
        assert_eq!(encode_hashweb(&a), encode_hashweb(&b));
        // A receiver that knows the sender's clock (its frontier frame,
        // or its snapshot) never echoes: the delta's nodes are under it.
        let mut c2 = HashWeb::new();
        apply_delta(&mut c2, &msg).expect("applies");
        let a_clock = decode_frontier(&encode_frontier(&a)).unwrap();
        assert!(c2.deltas_for(&a_clock).is_empty(), "remote ops never echo");
        // Against an empty clock the receiver assumes nothing about the
        // sender and ships everything.
        assert_eq!(c2.deltas_for(&HashWebClock::new()).len(), 2);
    }

    /// The hello path: a peer states its frontier (0xC1); the reply is
    /// the exact suffix it lacks, which replays into the same canonical
    /// bytes. Objects the peer does not name ship whole; a frontier from
    /// a peer that lost state resets what we assumed it held.
    #[test]
    fn frontier_frame_yields_the_catch_up_delta() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        let k = a.create_kv(oid(2));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let key = a.provide_value(&crate::value::Value::String("t".into()));
        a.kv_mut(&k).unwrap().put_ids(key, oid(5));
        let mut b = decode_hashweb(&encode_hashweb(&a)).unwrap();
        // A moves on: more text, a new object.
        a.seq_mut(&s).unwrap().insert_batch(5, " world".chars());
        let s2 = a.create_seq(oid(7));
        a.seq_mut(&s2).unwrap().insert_batch(0, "new".chars());

        let hello = encode_frontier(&b);
        assert_eq!(hello[0], FRONTIER_TAG);
        let b_clock = decode_frontier(&hello).unwrap();
        assert_eq!(b_clock.objects().count(), 2);
        let groups = a.deltas_for(&b_clock);
        let shipped: usize = groups.iter().map(|(_, _, n)| n.len()).sum();
        assert_eq!(
            shipped,
            6 + 3,
            "the suffix and the new object, nothing else"
        );
        let msg = encode_delta(|o| a.seq(o), &[], &groups);
        assert_eq!(apply_delta(&mut b, &msg).unwrap(), 9);
        assert_eq!(encode_hashweb(&a), encode_hashweb(&b));
        assert!(a.deltas_for(&a.clock()).is_empty(), "last sent");
        assert!(a.deltas_for(&b.clock()).is_empty(), "B's word");

        // The frontier round-trips through the frame exactly.
        let c = decode_frontier(&encode_frontier(&a)).unwrap();
        assert_eq!(c, a.clock());
        assert!(a.deltas_for(&c).is_empty(), "equal frontiers, empty delta");

        // B forgets everything and says so: A ships the whole store again.
        let b_clock = decode_frontier(&encode_frontier(&HashWeb::new())).unwrap();
        assert_eq!(b_clock.objects().count(), 0);
        let groups = a.deltas_for(&b_clock);
        let shipped: usize = groups.iter().map(|(_, _, n)| n.len()).sum();
        assert_eq!(shipped, 5 + 6 + 1 + 3);
    }

    /// A name too long for its op rides in the same message, so the ops are
    /// readable the moment they land; what is already held is no news.
    #[test]
    fn a_delta_brings_the_names_its_ops_use() {
        use crate::value::Value;
        let mut a = HashWeb::new();
        let k = a.create_kv(oid(2));
        let key = Value::String("a key past the thirty-two byte identity form".into());
        let value = Value::String("a value past the thirty-two byte identity form".into());
        a.kv_mut(&k).unwrap().put(key.clone(), value.clone());
        let blob = a.provide_value(&Value::Bytes(vec![7; WIRE_ARTIFACT_MAX + 1]));
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_value(0, blob);

        let groups = a.deltas_for(&HashWebClock::new());
        let msg = encode_delta(|o| a.seq(o), &a.artifacts_named(&groups, WIRE_ARTIFACT_MAX), &groups);
        let mut b = HashWeb::new();
        assert_eq!(apply_delta(&mut b, &msg).unwrap(), 2 + 2, "two names, two ops");
        assert_eq!(b.kv(&k).unwrap().get(&key), Some(value));
        assert!(b.artifact_bytes(&blob).is_none(), "the blob travels alone");
        assert_eq!(apply_delta(&mut b, &msg).unwrap(), 0, "replay is a no-op");

        // Ops that came first without their names: the names alone are news.
        let mut c = HashWeb::new();
        assert_eq!(apply_delta(&mut c, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap(), 2);
        assert_eq!(apply_delta(&mut c, &msg).unwrap(), 2);
    }

    /// Hostile counts and lengths are refused without sizing anything from
    /// them, and a message that breaks part way changes nothing.
    #[test]
    fn a_broken_delta_is_refused_whole() {
        for (n, len) in [(1usize << 60, 0usize), (1, usize::MAX - 1)] {
            let mut msg = vec![DELTA_TAG];
            encode_varint(n, &mut msg);
            encode_varint(len, &mut msg);
            assert_eq!(decode_delta(&msg).err(), Some(DecodeError::UnexpectedEof));
        }
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let mut msg = encode_delta(|o| a.seq(o), &[b"\x04a name"], &a.deltas_for(&HashWebClock::new()));
        for cut in 1..msg.len() {
            let mut b = HashWeb::new();
            if apply_delta(&mut b, &msg[..cut]).is_err() {
                assert_eq!(b.object_count(), 0, "cut at {cut}");
                assert!(b.values.is_empty(), "cut at {cut}");
            }
        }
        msg.push(9); // a group of no known kind
        assert!(apply_delta(&mut HashWeb::new(), &msg).is_err());
        msg[0] = 0xDE;
        assert!(apply_delta(&mut HashWeb::new(), &msg).is_err(), "the old delta");
    }
}
