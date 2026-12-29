use std::collections::{BTreeMap, BTreeSet};

use crate::bundle::{self, Bundle, Unread};
use crate::hashkv::HashKv;
use crate::hashweb::{DeltaGroup, HashWeb};
use crate::{Anchor, Clock, HashNode, HashSeq, HashWebClock, Id, Op, Outcome, Payload};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    UnexpectedEof,
    InvalidVarint,
    InvalidUtf8,
    InvalidOpTag(u8),
    EmptyRun,
    /// A reference to nothing the bytes hold, or that leads back to itself.
    Unresolved,
    /// A node's pins repeat an id one of its roles already names; nodes are
    /// stored normalized (`pins = refs ∖ named`) and the wire form must be.
    RedundantPin,
    /// A node with no refs at all (GRAMMAR_SPEC: `ref_count = 0` is
    /// malformed) — it would anchor nowhere yet apply as a permanent tip.
    NoRefs,
    /// A run block's interior-deps offset addresses no element after the
    /// first.
    InvalidDepOffset(usize),
    /// Removes of this many elements typed in one stretch: none, or more than it has.
    InvalidSpan(usize),
    /// The bytes decode but are not the canonical encoding of their op set
    /// (strict acceptance mode, ENCODING_SPEC.md).
    NotCanonical,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::UnexpectedEof => write!(f, "unexpected end of input"),
            DecodeError::InvalidVarint => write!(f, "invalid varint encoding"),
            DecodeError::InvalidUtf8 => write!(f, "invalid UTF-8 encoding"),
            DecodeError::InvalidOpTag(tag) => write!(f, "invalid operation tag: {}", tag),
            DecodeError::EmptyRun => write!(f, "run string cannot be empty"),
            DecodeError::Unresolved => write!(f, "a reference that leads nowhere"),
            DecodeError::RedundantPin => write!(f, "pins repeat an id the op names"),
            DecodeError::NoRefs => write!(f, "node has no refs"),
            DecodeError::InvalidDepOffset(off) => {
                write!(f, "interior deps offset {} is outside the run", off)
            }
            DecodeError::InvalidSpan(n) => write!(f, "no stretch of {} removes", n),
            DecodeError::NotCanonical => write!(f, "bytes are not in canonical form"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Byte cursor for decoding: threads the position through the
/// `fn(&[u8]) -> (value, consumed)` decoders below via `step`.
pub(crate) struct Cursor<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn step<T>(
        &mut self,
        f: impl FnOnce(&[u8]) -> Result<(T, usize), DecodeError>,
    ) -> Result<T, DecodeError> {
        let (v, n) = f(&self.bytes[self.pos..])?;
        self.pos += n;
        Ok(v)
    }

    pub(crate) fn byte(&mut self) -> Result<u8, DecodeError> {
        let b = *self.bytes.get(self.pos).ok_or(DecodeError::UnexpectedEof)?;
        self.pos += 1;
        Ok(b)
    }

    /// The next `len` bytes, or `UnexpectedEof` — including when `len` is
    /// large enough that `pos + len` would wrap.
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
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

    /// A wire-supplied element count, checked against the bytes left: each
    /// element costs at least `min_bytes` to encode, so a count the input
    /// cannot possibly carry is `UnexpectedEof` up front rather than a
    /// pre-allocation sized by an untrusted varint.
    pub(crate) fn count(&mut self, min_bytes: usize) -> Result<usize, DecodeError> {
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
/// every node commits to at least one ref (GRAMMAR_SPEC): a
/// ref-less node (an empty Remove, a Put/Place with no pins and nothing
/// overwritten) would apply as a permanent tip and re-encode byte-identical,
/// shipping to every peer.
pub(crate) fn validate_node(node: &HashNode) -> Result<(), DecodeError> {
    if !node.is_normalized() {
        return Err(DecodeError::RedundantPin);
    }
    if node.iter_refs().next().is_none() {
        return Err(DecodeError::NoRefs);
    }
    Ok(())
}

// How a node's references are written and read: the caller's to say (`bundle`).
type PutRef<'f> = dyn FnMut(&Id, &mut Vec<u8>) + 'f;
type PutRefSet<'f> = dyn FnMut(&BTreeSet<Id>, &mut Vec<u8>) + 'f;
type GetRef<'f> = dyn FnMut(&mut Cursor) -> Result<Id, DecodeError> + 'f;
type GetRefSet<'f> = dyn FnMut(&mut Cursor) -> Result<BTreeSet<Id>, DecodeError> + 'f;

// Block tags: the transport tag space (distinct from the GRAMMAR kind tags,
// which live inside node preimages). 0 and 2 are runs (`bundle`).
pub(crate) const TAG_INSERT: u8 = 0x01;
pub(crate) const TAG_MOVE: u8 = 0x03;
pub(crate) const TAG_PUT: u8 = 0x04;
pub(crate) const TAG_MARK: u8 = 0x05;
pub(crate) const TAG_PLACE: u8 = 0x06;
pub(crate) const TAG_REMOVE: u8 = 0x07;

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

// ---- nodes ----------------------------------------------------------------

/// The canonical preimage (GRAMMAR_SPEC.md):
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

/// An op on its own: `tag ‖ pins ‖ per-kind fields`. References go through `ref_`/`ref_set`;
/// value fields (a payload, a Put's key and value, a Mark's kind and value) ride raw: they are
/// not references. Letters and removes are written as chains instead (`bundle`).
pub(crate) fn encode_node_with(
    node: &HashNode,
    buf: &mut Vec<u8>,
    ref_: &mut PutRef,
    ref_set: &mut PutRefSet,
) {
    fn anchor(a: &Anchor, buf: &mut Vec<u8>, ref_: &mut PutRef) {
        buf.push(a.side_bit() as u8);
        ref_(a.id(), buf);
    }
    buf.push(match node.op {
        Op::Insert { .. } => TAG_INSERT,
        Op::Move { .. } => TAG_MOVE,
        Op::Put { .. } => TAG_PUT,
        Op::Mark { .. } => TAG_MARK,
        Op::Place { .. } => TAG_PLACE,
        Op::Remove(_) => TAG_REMOVE,
    });
    ref_set(&node.pins, buf);
    match &node.op {
        Op::Insert { at, payload } => {
            anchor(at, buf, ref_);
            encode_id(&payload.value_id(), buf);
        }
        Op::Move {
            target,
            to,
            overwrites,
        } => {
            ref_(target, buf);
            anchor(to, buf, ref_);
            ref_set(overwrites, buf);
        }
        Op::Put {
            key,
            value,
            overwrites,
        } => {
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
            // A value commitment (a foreign op id), never a reference.
            encode_id(placed_at, buf);
            ref_set(overwrites, buf);
        }
        Op::Remove(target) => ref_(target, buf),
    }
}

/// See [`encode_node_with`]. No remove: those are read as chains.
pub(crate) fn decode_node_with(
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
    let tag = c.byte()?;
    if !(TAG_INSERT..TAG_REMOVE).contains(&tag) {
        return Err(DecodeError::InvalidOpTag(tag));
    }
    let pins = ref_set(c)?;
    let op = match tag {
        TAG_INSERT => Op::Insert {
            at: anchor(c, ref_)?,
            // (One node id has one stored form: a letter's id is read as the letter.)
            payload: Payload::Id(c.step(decode_id)?).resolved(),
        },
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

// ---- one object -----------------------------------------------------------
//
//   seq = origin:32 ‖ bundle            kv = origin:32 ‖ artifacts ‖ bundle
//
// The bundle holds every op, so equal op sets (and, for a kv, equal artifact
// stores) are equal bytes (ENCODING_SPEC.md).

/// Every op a text holds, those that wait for others too.
fn seq_bundle(seq: &HashSeq) -> Vec<u8> {
    let applied = seq.all_nodes();
    let waiting = seq.delivery.orphans().map(|(id, n)| (*id, n));
    let ops: Vec<(Id, &HashNode)> = applied
        .iter()
        .map(|(id, n)| (*id, n))
        .chain(waiting)
        .collect();
    bundle::write(&ops, &seq.origin(), &|_| None)
}

fn kv_bundle(kv: &HashKv) -> Vec<u8> {
    let applied = kv.all_nodes();
    let waiting = kv.delivery.orphans().map(|(id, n)| (*id, n));
    let ops: Vec<(Id, &HashNode)> = applied
        .iter()
        .map(|(id, n)| (*id, n))
        .chain(waiting)
        .collect();
    bundle::write(&ops, &kv.origin(), &|_| None)
}

/// Every op of a bundle that builds on nothing it does not hold.
fn whole(b: &Bundle, origin: &Id) -> Result<Vec<(Id, HashNode)>, DecodeError> {
    b.ops(origin, &|_| None).map_err(|e| match e {
        Unread::Refused(e) => e,
        Unread::Missing(_) => DecodeError::Unresolved,
    })
}

fn read_seq(origin: Id, b: &Bundle) -> Result<HashSeq, DecodeError> {
    let mut seq = HashSeq::new(origin);
    for (id, node) in whole(b, &origin)? {
        let _ = seq.apply_with_id(id, node);
    }
    Ok(seq)
}

fn read_kv(origin: Id, b: &Bundle) -> Result<HashKv, DecodeError> {
    if b.has_text() {
        return Err(DecodeError::InvalidOpTag(TAG_REMOVE));
    }
    let mut kv = HashKv::new(origin);
    for (id, node) in whole(b, &origin)? {
        let _ = kv.apply_with_id(id, node);
    }
    Ok(kv)
}

pub fn encode_hashseq(seq: &HashSeq) -> Vec<u8> {
    let mut buf = seq.origin().0.to_vec();
    buf.extend(seq_bundle(seq));
    buf
}

pub fn decode_hashseq(bytes: &[u8]) -> Result<HashSeq, DecodeError> {
    let (origin, n) = decode_id(bytes)?;
    read_seq(origin, &Bundle::read(&bytes[n..])?)
}

/// Accepts only what [`encode_hashseq`] writes: what is cached, deduplicated or signed by its
/// bytes.
pub fn decode_hashseq_strict(bytes: &[u8]) -> Result<HashSeq, DecodeError> {
    let seq = decode_hashseq(bytes)?;
    if encode_hashseq(&seq) == bytes {
        Ok(seq)
    } else {
        Err(DecodeError::NotCanonical)
    }
}

pub fn encode_hashkv(kv: &HashKv) -> Vec<u8> {
    let mut buf = kv.origin().0.to_vec();
    let artifacts: BTreeMap<&Id, &[u8]> =
        kv.value_store().map(|(id, b)| (id, b.as_slice())).collect();
    encode_artifacts(artifacts.into_values(), &mut buf);
    buf.extend(kv_bundle(kv));
    buf
}

pub fn decode_hashkv(bytes: &[u8]) -> Result<HashKv, DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };
    let origin = c.step(decode_id)?;
    let artifacts = decode_artifacts(&mut c)?;
    let mut kv = read_kv(origin, &Bundle::read(&bytes[c.pos..])?)?;
    for b in artifacts {
        let id = crate::value::value_id_of_bytes(b);
        if !crate::value::is_identity(&id) {
            kv.values.entry(id).or_insert_with(|| b.to_vec());
        }
    }
    Ok(kv)
}

/// See [`decode_hashseq_strict`].
pub fn decode_hashkv_strict(bytes: &[u8]) -> Result<HashKv, DecodeError> {
    let kv = decode_hashkv(bytes)?;
    if encode_hashkv(&kv) == bytes {
        Ok(kv)
    } else {
        Err(DecodeError::NotCanonical)
    }
}

/// `n ‖ n × (len ‖ bytes)`: values, whose ids are the hashes of these bytes.
fn encode_artifacts<'a>(artifacts: impl ExactSizeIterator<Item = &'a [u8]>, buf: &mut Vec<u8>) {
    encode_varint(artifacts.len(), buf);
    for a in artifacts {
        encode_varint(a.len(), buf);
        buf.extend_from_slice(a);
    }
}

fn decode_artifacts<'a>(c: &mut Cursor<'a>) -> Result<Vec<&'a [u8]>, DecodeError> {
    (0..c.count(1)?)
        .map(|_| {
            let len = c.step(decode_varint)?;
            c.take(len)
        })
        .collect()
}

// ---- a store: whole, or what a peer lacks of it ---------------------------
//
//   0xDB ‖ artifacts ‖ [ kind:u8 ‖ origin:32 ‖ len ‖ bundle ]*
//
// The one frame for both. A snapshot has every object, a delta those with ops
// the peer lacks, with the values the ops name: text and its names arrive
// together, or a receiver could store ops it cannot read. Objects are
// addressed by (kind, origin), never by the derived object id: a receiver
// can open an object from it. For a blob too large to share a frame there is
// its own: 0xAF ‖ artifact bytes, once per upload, content-addressed at the
// receiver.

use crate::value::{KIND_KV as OBJ_KV, KIND_SEQ as OBJ_SEQ};

/// In the place of a kind: ops for an object nobody here has opened. All that is known of it is
/// its id, which stands in the place of the origin.
const OBJ_UNOPENED: u8 = 0xFF;

pub const DELTA_TAG: u8 = 0xDB;
pub const ARTIFACT_TAG: u8 = 0xAF;

/// Artifacts at or below this size ride with the ops that name them; larger
/// ones travel by 0xAF push / lazy content-addressed GET. Small scalar
/// artifacts (titles, mark kinds, code-block languages) are semantic
/// load-bearing state — stripping them renders every fresh session
/// title-less and mark-blind (found live); only BLOBS are worth
/// lazy-loading. Both sides of every quiesce comparison use the same
/// threshold, so the split is a pure function of state.
pub const WIRE_ARTIFACT_MAX: usize = 1024;

/// One object's part of a frame.
pub fn encode_group(kind: u8, origin: &Id, bundle: &[u8], buf: &mut Vec<u8>) {
    buf.push(kind);
    encode_id(origin, buf);
    encode_varint(bundle.len(), buf);
    buf.extend_from_slice(bundle);
}

/// A frame of these artifacts, for its groups to be added to (`encode_group`).
pub fn encode_frame<'a>(artifacts: impl ExactSizeIterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut buf = vec![DELTA_TAG];
    encode_artifacts(artifacts, &mut buf);
    buf
}

/// Some ops of one object as a bundle. `seq`: the text they are of, for removes of what the
/// bundle does not hold.
pub fn encode_ops(nodes: &[HashNode], origin: &Id, seq: Option<&HashSeq>) -> Vec<u8> {
    let ops: Vec<(Id, &HashNode)> = nodes.iter().map(|n| (n.id(), n)).collect();
    bundle::write(&ops, origin, &|id| seq?.typed_after_id(id).copied())
}

/// Encode delta groups (`HashWeb::deltas_for`) and the artifacts that ride
/// with them (`HashWeb::artifacts_named`) as one message. `seq_of` finds the
/// sequence a group's ops come from, by object id (`HashWeb::seq`).
pub fn encode_delta<'a>(
    seq_of: impl Fn(&Id) -> Option<&'a HashSeq>,
    artifacts: &[&[u8]],
    groups: &[DeltaGroup],
) -> Vec<u8> {
    let mut buf = encode_frame(artifacts.iter().copied());
    for (kind, origin, nodes) in groups {
        let seq = seq_of(&crate::object_id(*kind, origin));
        encode_group(*kind, origin, &encode_ops(nodes, origin, seq), &mut buf);
    }
    buf
}

/// The whole store: equal stores are equal bytes.
pub fn encode_hashweb(web: &HashWeb) -> Vec<u8> {
    encode_hashweb_with(web, usize::MAX)
}

/// The whole store, artifacts only up to [`WIRE_ARTIFACT_MAX`]. Larger blobs
/// verify by id (the pending state) and arrive by 0xAF push or lazy GET,
/// where the immutable id makes the receiver's HTTP cache the artifact store.
pub fn encode_hashweb_ops(web: &HashWeb) -> Vec<u8> {
    encode_hashweb_with(web, WIRE_ARTIFACT_MAX)
}

fn encode_hashweb_with(web: &HashWeb, artifact_max: usize) -> Vec<u8> {
    // The store's values and every map's own: which of them holds one is what the object happened
    // to see, no part of the state.
    let artifacts: BTreeMap<&Id, &[u8]> = web
        .values
        .iter()
        .chain(web.kvs.values().flat_map(HashKv::value_store))
        .filter(|(_, b)| b.len() <= artifact_max)
        .map(|(id, b)| (id, b.as_slice()))
        .collect();
    let mut buf = encode_frame(artifacts.into_values());
    // One at a time: the ops of a whole space are gigabytes.
    let mut objects: Vec<&Id> = web.objects().collect();
    objects.sort_unstable();
    for obj in objects {
        if let Some(s) = web.seqs.get(obj) {
            encode_group(OBJ_SEQ, &s.origin(), &seq_bundle(s), &mut buf);
        } else if let Some(m) = web.kvs.get(obj) {
            encode_group(OBJ_KV, &m.origin(), &kv_bundle(m), &mut buf);
        }
    }
    let unopened: BTreeMap<&Id, _> = web.orphaned.iter().collect();
    for (obj, envelopes) in unopened {
        let ops: Vec<(Id, &HashNode)> = envelopes.iter().map(|(id, n)| (*id, n)).collect();
        encode_group(
            OBJ_UNOPENED,
            obj,
            &bundle::write(&ops, obj, &|_| None),
            &mut buf,
        );
    }
    buf
}

fn read_frame<'a>(bytes: &'a [u8]) -> Result<(Vec<&'a [u8]>, Cursor<'a>), DecodeError> {
    let mut c = Cursor { bytes, pos: 0 };
    let tag = c.byte()?;
    if tag != DELTA_TAG {
        return Err(DecodeError::InvalidOpTag(tag));
    }
    Ok((decode_artifacts(&mut c)?, c))
}

/// One object's `(kind, origin, ops)`.
pub type DecodedGroup<'a> = (u8, Id, Bundle<'a>);

fn read_group<'a>(c: &mut Cursor<'a>) -> Result<DecodedGroup<'a>, DecodeError> {
    let kind = c.byte()?;
    if ![OBJ_SEQ, OBJ_KV, OBJ_UNOPENED].contains(&kind) {
        return Err(DecodeError::InvalidOpTag(kind));
    }
    let origin = c.step(decode_id)?;
    let len = c.step(decode_varint)?;
    let bundle = Bundle::read(c.take(len)?)?;
    if kind == OBJ_KV && bundle.has_text() {
        return Err(DecodeError::InvalidOpTag(TAG_REMOVE));
    }
    Ok((kind, origin, bundle))
}

/// A store of its own from the bytes of a whole one.
pub fn decode_hashweb(bytes: &[u8]) -> Result<HashWeb, DecodeError> {
    let (artifacts, mut c) = read_frame(bytes)?;
    let mut web = HashWeb::new();
    for a in artifacts {
        web.provide_artifact_bytes(a.to_vec());
    }
    while c.pos < bytes.len() {
        let (kind, origin, bundle) = read_group(&mut c)?;
        let obj = crate::object_id(kind, &origin);
        // (Of an object listed twice, one of the two would be lost.)
        if web.seqs.contains_key(&obj) || web.kvs.contains_key(&obj) {
            return Err(DecodeError::NotCanonical);
        }
        match kind {
            OBJ_SEQ => drop(web.seqs.insert(obj, read_seq(origin, &bundle)?)),
            OBJ_KV => {
                let mut kv = read_kv(origin, &bundle)?;
                // The object's own store is its view of the one there is (`HashKv::hydrate`).
                kv.hydrate_all(&web.values);
                web.kvs.insert(obj, kv);
            }
            _ => {
                for (id, node) in whole(&bundle, &origin)? {
                    let _ = web.apply_to_with_id(origin, id, node);
                }
            }
        }
    }
    Ok(web)
}

/// See [`decode_hashseq_strict`].
pub fn decode_hashweb_strict(bytes: &[u8]) -> Result<HashWeb, DecodeError> {
    let web = decode_hashweb(bytes)?;
    if encode_hashweb(&web) == bytes {
        Ok(web)
    } else {
        Err(DecodeError::NotCanonical)
    }
}

/// A frame, read and not yet applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delta<'a> {
    /// Canonical value bytes; each one's id is their hash.
    pub artifacts: Vec<&'a [u8]>,
    pub groups: Vec<DecodedGroup<'a>>,
}

pub fn decode_delta(bytes: &[u8]) -> Result<Delta<'_>, DecodeError> {
    let (artifacts, mut c) = read_frame(bytes)?;
    let mut groups = Vec::new();
    while c.pos < bytes.len() {
        groups.push(read_group(&mut c)?);
    }
    Ok(Delta { artifacts, groups })
}

impl Delta<'_> {
    /// See [`Bundle::removes`].
    pub fn removes(&self) -> usize {
        self.groups
            .iter()
            .map(|(.., b)| b.removes())
            .fold(0, usize::saturating_add)
    }

    /// Apply to a store: keep the artifacts, then open each addressed object
    /// (idempotent) and deliver its nodes through the normal apply path.
    /// Returns how much was news — artifacts not held, nodes applied or newly
    /// orphaned; echoes and replays count zero. Refused, it changes nothing.
    pub fn apply(&self, web: &mut HashWeb) -> Result<usize, DecodeError> {
        let mut read = Vec::with_capacity(self.groups.len());
        for (kind, origin, bundle) in &self.groups {
            let seq = web.seq(&crate::object_id(*kind, origin));
            read.push(
                match bundle.ops(origin, &|id| seq?.typed_after_id(id).copied()) {
                    Ok(ops) => Some(ops),
                    Err(Unread::Refused(e)) => return Err(e),
                    Err(Unread::Missing(end)) if seq.is_some_and(|s| s.contains_node(&end)) => {
                        return Err(DecodeError::InvalidSpan(bundle.removes()));
                    }
                    Err(Unread::Missing(_)) => None,
                },
            );
        }
        let mut news = 0usize;
        // First: a map copies the names its ops use as they are delivered.
        for bytes in &self.artifacts {
            let id = crate::value::value_id_of_bytes(bytes);
            if !crate::value::is_identity(&id) && web.artifact_bytes(&id).is_none() {
                web.provide_artifact_bytes(bytes.to_vec());
                news += 1;
            }
        }
        for ((kind, origin, bundle), ops) in self.groups.iter().zip(read) {
            let obj = match *kind {
                OBJ_SEQ => web.create_seq(*origin),
                OBJ_KV => web.create_kv(*origin),
                _ => *origin,
            };
            match ops {
                Some(ops) => {
                    for (id, node) in ops {
                        news += usize::from(
                            web.apply_to_with_id(obj, id, node)
                                .is_ok_and(Outcome::is_news),
                        );
                    }
                }
                // Removes that overtook their text wait for it.
                None => {
                    news += web
                        .seq_mut(&obj)
                        .map_or(Ok(0), |s| s.apply_bundle(bundle))
                        .unwrap_or(0)
                }
            }
        }
        Ok(news)
    }
}

/// Decode a delta message and apply it (`Delta::apply`). A message that does
/// not decode changes nothing.
pub fn apply_delta(web: &mut HashWeb, bytes: &[u8]) -> Result<usize, DecodeError> {
    decode_delta(bytes)?.apply(web)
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
    fn test_string_roundtrip() {
        for s in ["", "hello", "hello world", "\u{1f600}\u{1f601}"] {
            let mut buf = Vec::new();
            encode_string(s, &mut buf);
            let (decoded, size) = decode_string(&buf).unwrap();
            assert_eq!(decoded, s);
            assert_eq!(size, buf.len());
        }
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

    /// The canonical snapshot vector of ENCODING_SPEC.md: one concurrent document's exact bytes, locked by hash.
    /// A change to block derivation or the stream grammar is a
    /// canonical-form change and must update this hash *knowingly* —
    /// unlike the identity vectors, which never change.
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
            "8731f6d407f74c77d90076b81ad8ea054e33109f71c62e00b3a4725075abdb94",
            "canonical snapshot bytes moved — bump knowingly"
        );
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
        assert_eq!(
            decoded.iter().collect::<String>(),
            seq.iter().collect::<String>()
        );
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
mod delta_tests {
    use super::*;

    fn oid(n: u8) -> Id {
        Id([n; 32])
    }

    /// A delta that only extends what the peer holds: the run's anchor is a
    /// node outside the set (a full id), and it applies on top.
    #[test]
    fn a_run_anchors_on_what_the_peer_already_has() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(1));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        let mut b = HashWeb::new();
        apply_delta(
            &mut b,
            &encode_delta(|o| a.seq(o), &[], &a.deltas_for(&HashWebClock::new())),
        )
        .unwrap();
        let seen = b.clock();
        a.seq_mut(&s).unwrap().insert_batch(5, " world".chars());
        let groups = a.deltas_for(&seen);
        apply_delta(&mut b, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap();
        assert_eq!(b.seq(&s).unwrap().iter().collect::<String>(), "hello world");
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
        assert_eq!(
            a.deltas_for(&b.clock())[0].2.len(),
            5 + 3,
            "a peer would send them again"
        );

        let mut c = HashWeb::new();
        c.merge(b.clone());
        for web in [&mut b, &mut c] {
            apply_delta(web, &text).unwrap();
            assert_eq!(web.seq(&s).unwrap().waiting(), 0);
            assert_eq!(web.seq(&s).unwrap().iter().collect::<String>(), "ho");
            assert_eq!(encode_hashweb(web), encode_hashweb(&a));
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

    /// A saved store is the delta against nothing, byte for byte; an object with nothing in it
    /// yet is only in the saved one.
    #[test]
    fn a_snapshot_is_the_delta_against_nothing() {
        let mut a = HashWeb::new();
        let (s, k) = (a.create_seq(oid(1)), a.create_kv(oid(2)));
        a.seq_mut(&s).unwrap().insert_batch(0, "hello".chars());
        a.seq_mut(&s).unwrap().remove_batch(1, 3);
        let title =
            crate::value::Value::String("a title past the thirty-two byte identity form".into());
        a.kv_mut(&k)
            .unwrap()
            .put(crate::value::Value::String("title".into()), title);
        let groups = a.deltas_for(&HashWebClock::new());
        let delta = encode_delta(
            |o| a.seq(o),
            &a.artifacts_named(&groups, usize::MAX),
            &groups,
        );
        assert_eq!(delta, encode_hashweb(&a));
        a.create_seq(oid(3));
        assert_eq!(
            decode_hashweb_strict(&encode_hashweb(&a))
                .unwrap()
                .object_count(),
            3
        );
        // The same object twice is none.
        let mut b = HashWeb::new();
        b.create_seq(oid(1));
        let once = encode_hashweb(&b);
        let twice = [&once[..], &once[2..]].concat();
        assert_eq!(
            decode_hashweb(&twice).err(),
            Some(DecodeError::NotCanonical)
        );
    }

    /// Text is a sequence's: a map's group that writes any is refused.
    #[test]
    fn text_in_a_kv_group_is_refused() {
        let mut a = HashWeb::new();
        let s = a.create_seq(oid(2));
        a.seq_mut(&s).unwrap().insert(0, 'x');
        let mut msg = encode_hashweb(&a);
        assert_eq!(msg[2], OBJ_SEQ);
        msg[2] = OBJ_KV;
        assert!(apply_delta(&mut HashWeb::new(), &msg).is_err());
        assert!(decode_hashweb(&msg).is_err());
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
        let msg = encode_delta(
            |o| a.seq(o),
            &a.artifacts_named(&groups, WIRE_ARTIFACT_MAX),
            &groups,
        );
        let mut b = HashWeb::new();
        assert_eq!(
            apply_delta(&mut b, &msg).unwrap(),
            2 + 2,
            "two names, two ops"
        );
        assert_eq!(b.kv(&k).unwrap().get(&key), Some(value));
        assert!(b.artifact_bytes(&blob).is_none(), "the blob travels alone");
        assert_eq!(apply_delta(&mut b, &msg).unwrap(), 0, "replay is a no-op");

        // Ops that came first without their names: the names alone are news.
        let mut c = HashWeb::new();
        assert_eq!(
            apply_delta(&mut c, &encode_delta(|o| a.seq(o), &[], &groups)).unwrap(),
            2
        );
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
        let mut msg = encode_delta(
            |o| a.seq(o),
            &[b"\x04a name"],
            &a.deltas_for(&HashWebClock::new()),
        );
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
        assert!(
            apply_delta(&mut HashWeb::new(), &msg).is_err(),
            "the old delta"
        );
    }
}
