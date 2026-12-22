//! Anti-entropy and live sync in frames that fit the network's cap.
//!
//! The pieces of anti-entropy: what goes in a frame, not who sends it (`exchange` decides that).
//!
//! A *digest* sums up a replica: `0xC3 ‖ 256 × 8 bytes`, one hash per first byte of the object
//! ids, over those objects' ids and tips. Equal digests mean equal ops; a converged pair
//! compares one 2 KiB frame.
//!
//! Where digests differ, a *ranged frontier* states the asker's frontier (each object's tips)
//! for the ranges that differ: `0xC2 ‖ lo:32 ‖ hi:32 ‖ <0xC1 frontier frame>`, naming every
//! object the sender holds in `[lo, hi]` (inclusive) and nothing else. A frame is therefore
//! self-contained: an object in the range that it does not name is one the sender lacks.
//!
//! The answer to a range is what the asker lacks there, as 0xDF delta frames packed under the
//! cap: the missing ops, each in the same frame as the small artifacts it names, with the large
//! ones (pictures) in frames of their own ahead of their ops. The order is that of `steps`.
//! When the asker may hold something the answerer lacks, the answerer gets its own frontier
//! for the range back, to ask in turn.
//!
//! A digest only compares ops, so a picture lost on the way never shows there: a replica lists
//! the artifacts its ops name and it lacks (`missing_artifacts`), and a peer answers the list
//! with what it holds (`answer_want`).
//!
//! The frames are the hub's: hashseq's 0xC1 and 0xDF encodings are used as they are.

use std::collections::{BTreeSet, HashSet};

use hashseq::encoding::{
    DELTA_TAG, EncodableOp, FRONTIER_TAG, WIRE_ARTIFACT_MAX, decode_frontier, encode_id,
    encode_id_set, encode_op, encode_varint, pack_ops,
};
use hashseq::hash_node::{Op, Payload};
use hashseq::hashweb::{DeltaGroup, HashWebClock};
use hashseq::value::{KIND_KV, KIND_SEQ};
use hashseq::{Clock, HashNode, HashWeb, Id};

use crate::space::artifact_frame;

/// A hello range: `0xC2 ‖ lo ‖ hi ‖ 0xC1 frontier`.
pub(crate) const RANGED_FRONTIER_TAG: u8 = 0xC2;

/// A hello digest: `0xC3 ‖ 256 × 8 bytes`.
pub(crate) const DIGEST_TAG: u8 = 0xC3;
const BUCKETS: usize = 256;
const DIGEST: usize = 8;

const RANGE_HEADER: usize = 1 + 32 + 32;
/// A delta frame's own header, bounded: tag, artifact count (a varint under 2^21).
const DELTA_HEADER_MAX: usize = 1 + 3;
/// A delta group's header, bounded: kind, origin, node count (likewise).
const GROUP_HEADER_MAX: usize = 1 + 32 + 3;

/// The largest artifact that rides in the delta naming it; a larger one gets its own frame.
/// Far below the cap, so an op and its artifacts always fit a frame together.
pub(crate) fn inline_max(cap: usize) -> usize {
    WIRE_ARTIFACT_MAX.min(cap / 4)
}

pub(crate) const ID_MIN: Id = Id([0; 32]);
pub(crate) const ID_MAX: Id = Id([0xFF; 32]);

/// Object ids `lo..=hi`.
pub(crate) type Range = (Id, Id);

struct Obj {
    id: Id,
    kind: u8,
    origin: Id,
    tips: BTreeSet<Id>,
}

/// The objects held in `[lo, hi]` with at least one applied op, by id. An empty object (its
/// only tip its origin: opened, never written) carries nothing a peer could fetch: naming it
/// would have the peer ask for it forever, each side answering the other's frontier with
/// its own.
fn objects_in(web: &HashWeb, lo: &Id, hi: &Id) -> Vec<Obj> {
    let mut out: Vec<Obj> = web
        .objects()
        .filter(|id| *id >= lo && *id <= hi)
        .filter_map(|id| {
            if let Some(s) = web.seq(id) {
                Some(Obj { id: *id, kind: KIND_SEQ, origin: s.origin(), tips: s.tips() })
            } else {
                web.kv(id).map(|k| Obj { id: *id, kind: KIND_KV, origin: k.origin(), tips: k.tips().clone() })
            }
        })
        .filter(|o| !(o.tips.len() == 1 && o.tips.contains(&o.origin)))
        .collect();
    out.sort_by_key(|o| o.id);
    out
}

/// The id just below `id` (`id` > 0).
fn pred(id: &Id) -> Id {
    let mut b = id.0;
    for byte in b.iter_mut().rev() {
        if *byte == 0 {
            *byte = 0xFF;
        } else {
            *byte -= 1;
            break;
        }
    }
    Id(b)
}

fn ranged_frame(lo: &Id, hi: &Id, groups: &[Vec<u8>]) -> Vec<u8> {
    let len = RANGE_HEADER + 1 + groups.iter().map(Vec::len).sum::<usize>();
    let mut f = Vec::with_capacity(len);
    f.push(RANGED_FRONTIER_TAG);
    encode_id(lo, &mut f);
    encode_id(hi, &mut f);
    f.push(FRONTIER_TAG);
    for g in groups {
        f.extend_from_slice(g);
    }
    f
}

/// A whole-store hello: the frontier when it fits one frame, else its digest.
pub(crate) fn hello_frames(web: &HashWeb, cap: usize) -> Vec<Vec<u8>> {
    let frames = frontier_frames(web, &ID_MIN, &ID_MAX, cap);
    if frames.len() > 1 && cap > BUCKETS * DIGEST { vec![digest_frame(web)] } else { frames }
}

/// One hash per first id byte, over the ids and tips of the objects there.
fn digests(web: &HashWeb) -> Vec<[u8; DIGEST]> {
    let mut hashers = vec![blake3::Hasher::new(); BUCKETS];
    for o in objects_in(web, &ID_MIN, &ID_MAX) {
        let h = &mut hashers[o.id.0[0] as usize];
        h.update(&o.id.0);
        h.update(&(o.tips.len() as u64).to_le_bytes());
        for t in &o.tips {
            h.update(&t.0);
        }
    }
    hashers.iter().map(|h| h.finalize().as_bytes()[..DIGEST].try_into().expect("8 of 32")).collect()
}

pub(crate) fn digest_frame(web: &HashWeb) -> Vec<u8> {
    let mut f = vec![DIGEST_TAG];
    f.extend(digests(web).iter().flatten());
    f
}

/// The answer to a peer's digest: this replica's frontier wherever the two differ.
pub(crate) fn answer_digest(web: &HashWeb, frame: &[u8], cap: usize) -> Result<Vec<Vec<u8>>, String> {
    if frame.len() != 1 + BUCKETS * DIGEST {
        return Err(format!("not a digest ({} bytes)", frame.len()));
    }
    let ours = digests(web);
    let differs: Vec<bool> = ours.iter().zip(frame[1..].as_chunks::<DIGEST>().0).map(|(a, b)| a != b).collect();
    let mut frames = Vec::new();
    let mut at = 0;
    while at < BUCKETS {
        if !differs[at] {
            at += 1;
            continue;
        }
        let end = (at..BUCKETS).take_while(|b| differs[*b]).last().expect("at differs");
        let (mut lo, mut hi) = (ID_MIN, ID_MAX);
        (lo.0[0], hi.0[0]) = (at as u8, end as u8);
        frames.extend(frontier_frames(web, &lo, &hi, cap));
        at = end + 1;
    }
    // Scattered differences make a frame each; naming what lies between them too is often
    // fewer, and delivery limits how many messages go out, not how full they are.
    if frames.len() > 1 {
        let (mut lo, mut hi) = (ID_MIN, ID_MAX);
        lo.0[0] = differs.iter().position(|d| *d).expect("some differ") as u8;
        hi.0[0] = differs.iter().rposition(|d| *d).expect("some differ") as u8;
        let whole = frontier_frames(web, &lo, &hi, cap);
        if whole.len() < frames.len() {
            return Ok(whole);
        }
    }
    Ok(frames)
}

/// The frontier of `[lo, hi]` in sub-ranges, each frame within `cap` (an object whose tips
/// alone overflow it goes out alone, for the cap check to count).
fn frontier_frames(web: &HashWeb, lo: &Id, hi: &Id, cap: usize) -> Vec<Vec<u8>> {
    let budget = cap.saturating_sub(RANGE_HEADER + 1);
    // Chunks of (first object id, encoded groups).
    let mut chunks: Vec<(Id, Vec<Vec<u8>>, usize)> = Vec::new();
    for o in objects_in(web, lo, hi) {
        let mut g = vec![o.kind];
        encode_id(&o.origin, &mut g);
        encode_id_set(&o.tips, &mut g);
        match chunks.last_mut() {
            Some((_, groups, size)) if *size + g.len() <= budget => {
                *size += g.len();
                groups.push(g);
            }
            _ => {
                let size = g.len();
                chunks.push((o.id, vec![g], size));
            }
        }
    }
    if chunks.is_empty() {
        return vec![ranged_frame(lo, hi, &[])];
    }
    let starts: Vec<Id> = chunks.iter().map(|(first, _, _)| *first).collect();
    chunks
        .iter()
        .enumerate()
        .map(|(i, (_, groups, _))| {
            let from = if i == 0 { *lo } else { starts[i] };
            let to = starts.get(i + 1).map_or(*hi, pred);
            ranged_frame(&from, &to, groups)
        })
        .collect()
}

/// A 0xC2 frame as `(lo, hi, the sender's clock for [lo, hi])`.
pub(crate) fn decode_ranged(frame: &[u8]) -> Result<(Id, Id, HashWebClock), String> {
    if frame.len() < RANGE_HEADER + 1 || frame[0] != RANGED_FRONTIER_TAG {
        return Err(format!("not a ranged frontier ({} bytes)", frame.len()));
    }
    let lo = Id(frame[1..33].try_into().expect("32 bytes"));
    let hi = Id(frame[33..65].try_into().expect("32 bytes"));
    if lo > hi {
        return Err("an empty range".into());
    }
    let clock = decode_frontier(&frame[RANGE_HEADER..]).map_err(|e| format!("{e:?}"))?;
    if clock.objects().any(|(id, _)| *id < lo || *id > hi) {
        return Err("an object outside the frame's range".into());
    }
    Ok((lo, hi, clock))
}

/// The answer to a peer's frontier for `[lo, hi]`: the artifacts its missing ops name, those
/// ops, and, when this replica may lack something the peer holds there, this replica's own
/// frontier for the range. Empty when both hold the same.
pub(crate) fn answer(web: &HashWeb, lo: &Id, hi: &Id, theirs: &HashWebClock, cap: usize) -> Vec<Vec<u8>> {
    let empty = Clock::default();
    let mut groups: Vec<DeltaGroup> = Vec::new();
    let mut maybe_behind = false;
    for o in objects_in(web, lo, hi) {
        let clock = theirs.obj(&o.id);
        if clock.is_some_and(|c| c.0 == o.tips) {
            continue;
        }
        if let Some(c) = clock {
            // Their tips are all ours (seqs can tell; kvs cannot, so assume not).
            let have_all = web.seq(&o.id).is_some_and(|s| c.0.iter().all(|t| s.contains_node(t)));
            maybe_behind |= !have_all;
        }
        let nodes = match web.seq(&o.id) {
            Some(s) => s.delta_for(clock.unwrap_or(&empty)),
            None => web.kv(&o.id).map(|k| k.delta_for(clock.unwrap_or(&empty))).unwrap_or_default(),
        };
        if !nodes.is_empty() {
            groups.push((o.kind, o.origin, nodes));
        }
    }
    // Objects they hold that we do not.
    maybe_behind |= theirs.objects().any(|(id, _)| web.seq(id).is_none() && web.kv(id).is_none());

    let mut seen = HashSet::new();
    let mut frames = Vec::new();
    for step in steps(web, groups, inline_max(cap)) {
        frames.extend(artifact_frames(web, &step, cap, &mut seen));
        frames.extend(delta_frames(web, &step, cap));
    }
    if maybe_behind {
        frames.extend(frontier_frames(web, lo, hi, cap));
    }
    frames
}

/// The most removes a frame may stand for. Spans pack thousands of them into a few dozen bytes,
/// so a frame's size does not bound the memory it takes.
pub(crate) const MAX_REMOVES: usize = 1 << 18;

/// Room for one wanted artifact in a frame: the object that names it, and its id.
const WANT_ENTRY: usize = 64;

/// The artifacts this store's ops name and it does not hold, but for those to `skip`, as
/// (object, id), at most `max`.
/// A digest compares ops, so a picture whose frame was lost never shows there (found live:
/// 32 of 524 lost on the way, edits all fine).
pub(crate) fn missing_artifacts(web: &HashWeb, skip: impl Fn(&Id) -> bool, max: usize) -> Vec<(Id, Id)> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for (kind, origin, nodes) in web.deltas_for(&HashWebClock::new()) {
        let obj = hashseq::value::object_id(kind, &origin);
        for id in nodes.iter().flat_map(HashNode::value_refs) {
            if !skip(id) && lacks(web, &obj, id) && seen.insert(*id) {
                out.push((obj, *id));
                if out.len() == max {
                    return out;
                }
            }
        }
    }
    out
}

/// Whether an op of `obj` naming `id` names an artifact this store does not hold.
pub(crate) fn lacks(web: &HashWeb, obj: &Id, id: &Id) -> bool {
    !hashseq::value::is_identity(id) && web.artifact_bytes_in(obj, id).is_none() && !names_object(web, id)
}

/// Whether `id` names an object (a page's id or origin) rather than an artifact.
fn names_object(web: &HashWeb, id: &Id) -> bool {
    use hashseq::value::{KIND_KV, KIND_SEQ, object_id};
    web.seq(id).is_some()
        || web.kv(id).is_some()
        || web.seq(&object_id(KIND_SEQ, id)).is_some()
        || web.kv(&object_id(KIND_KV, id)).is_some()
}

/// How many wanted artifacts fit a frame body of `room`.
pub(crate) fn wants_in(room: usize) -> usize {
    room / WANT_ENTRY
}

/// A list of wanted artifacts, as a frame's body.
pub(crate) fn want_body(wanted: &[(Id, Id)]) -> Vec<u8> {
    let mut body = Vec::new();
    for (obj, id) in wanted {
        encode_id(obj, &mut body);
        encode_id(id, &mut body);
    }
    body
}

/// The answer to a list of wanted artifacts: what this store holds of them, the small ones
/// packed in deltas without ops and the large ones in frames of their own.
pub(crate) fn answer_want(web: &HashWeb, body: &[u8], cap: usize) -> Vec<Vec<u8>> {
    let id = |b: &[u8]| Id(b.try_into().expect("32 bytes"));
    let held = body.as_chunks::<WANT_ENTRY>().0.iter().filter_map(|e| web.artifact_bytes_in(&id(&e[..32]), &id(&e[32..])));
    let (mut frames, mut small): (Vec<Vec<u8>>, Vec<&[u8]>) = (Vec::new(), Vec::new());
    let mut size = DELTA_HEADER_MAX;
    for bytes in held {
        if bytes.len() > inline_max(cap) {
            frames.push(artifact_frame(bytes));
            continue;
        }
        if size + bytes.len() + 3 > cap {
            frames.push(hashseq::encoding::encode_delta(|_| None, &small, &[]));
            (small, size) = (Vec::new(), DELTA_HEADER_MAX);
        }
        size += bytes.len() + 3;
        small.push(bytes);
    }
    if !small.is_empty() {
        frames.push(hashseq::encoding::encode_delta(|_| None, &small, &[]));
    }
    frames
}

/// How many pictures a step gathers before the ops that name them go.
const STEP_PICTURES: usize = 32;

/// An answer's ops in the order they are sent, so a large space shows up at once and fills in:
/// pages, boards and text first, then what waits on artifacts past `inline` bytes (pictures).
///
/// Every step's pictures go before its ops, never after: a peer asks for ops it lacks, not for
/// artifacts, so one cut off after the ops would never be asked for again. For the same reason
/// an op never overtakes one it builds on: each object is cut once, at its first op that waits
/// (a group is in apply order).
fn steps(web: &HashWeb, groups: Vec<DeltaGroup>, inline: usize) -> Vec<Vec<DeltaGroup>> {
    // Maps (pages), then the lists that name other objects, then text.
    let rank = |(kind, _, nodes): &DeltaGroup| match *kind {
        KIND_KV => 0,
        _ if nodes.iter().any(|n| matches!(n.op, Op::Insert { payload: Payload::Id(_), .. })) => 1,
        _ => 2,
    };
    let mut first = Vec::new();
    let mut late = Vec::new();
    let (mut step, mut pictures) = (Vec::new(), 0);
    for (kind, origin, mut nodes) in groups {
        let obj = hashseq::object_id(kind, &origin);
        let waits = |n: &HashNode| {
            n.value_refs().any(|id| web.artifact_bytes_in(&obj, id).is_some_and(|b| b.len() > inline))
        };
        let rest = nodes.split_off(nodes.iter().position(waits).unwrap_or(nodes.len()));
        if !nodes.is_empty() {
            first.push((kind, origin, nodes));
        }
        if !rest.is_empty() {
            pictures += rest.iter().filter(|n| waits(n)).count();
            step.push((kind, origin, rest));
            if pictures >= STEP_PICTURES {
                late.push(std::mem::take(&mut step));
                pictures = 0;
            }
        }
    }
    first.sort_by_key(rank);
    let mut out = vec![first];
    out.extend(late);
    out.push(step);
    out
}

/// The large artifacts these ops name that this replica holds and the cap can carry, as 0xAF
/// frames, once each (`seen`): a peer missing the ops is likely missing what they name.
fn artifact_frames(web: &HashWeb, groups: &[DeltaGroup], cap: usize, seen: &mut HashSet<Id>) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    for (kind, origin, nodes) in groups {
        let obj = hashseq::object_id(*kind, origin);
        for id in nodes.iter().flat_map(HashNode::value_refs) {
            if let Some(bytes) = web.artifact_bytes_in(&obj, id)
                && (inline_max(cap) + 1..cap).contains(&bytes.len())
                && seen.insert(*id)
            {
                frames.push(artifact_frame(bytes));
            }
        }
    }
    frames
}

/// Delta groups with every artifact they name, as frames of any size: for a file, not the network.
pub(crate) fn whole_frames(web: &HashWeb, groups: &[DeltaGroup]) -> Vec<Vec<u8>> {
    let mut frames = artifact_frames(web, groups, usize::MAX, &mut HashSet::new());
    frames.extend(delta_frames(web, groups, usize::MAX));
    frames
}

/// Delta groups as 0xDF frames within `cap`, entries in order: typing chains packed as runs,
/// other nodes standalone (`pack_ops`), and with each entry the small artifacts it names that no
/// earlier frame of this call carries. A group splits across frames between entries; a lost
/// frame orphans what follows until a later answer fills the gap. An entry that alone overflows
/// the cap goes out alone, for the cap check to count.
pub(crate) fn delta_frames(web: &HashWeb, groups: &[DeltaGroup], cap: usize) -> Vec<Vec<u8>> {
    #[derive(Default)]
    struct Frame {
        artifacts: usize,
        artifact_bytes: Vec<u8>,
        groups: Vec<(u8, Id, usize, Vec<u8>)>,
        size: usize,
        removes: usize,
    }
    impl Frame {
        fn finish(self, out: &mut Vec<Vec<u8>>) {
            if self.groups.is_empty() {
                return;
            }
            let mut f = vec![DELTA_TAG];
            encode_varint(self.artifacts, &mut f);
            f.extend_from_slice(&self.artifact_bytes);
            for (kind, origin, n, entries) in self.groups {
                f.push(kind);
                encode_id(&origin, &mut f);
                encode_varint(n, &mut f);
                f.extend_from_slice(&entries);
            }
            out.push(f);
        }
    }
    let counted = |bytes: &[u8], to: &mut Vec<u8>| {
        encode_varint(bytes.len(), to);
        to.extend_from_slice(bytes);
    };

    let mut out = Vec::new();
    let mut frame = Frame { size: DELTA_HEADER_MAX, ..Frame::default() };
    let mut sent: HashSet<Id> = HashSet::new();
    for (kind, origin, nodes) in groups {
        let obj = hashseq::object_id(*kind, origin);
        let mut opened = false;
        for op in pack_ops(nodes, web.seq(&obj)) {
            let mut bytes = Vec::new();
            encode_op(&op, &mut bytes);
            let mut entry = Vec::with_capacity(bytes.len() + 3);
            counted(&bytes, &mut entry);
            let (mut names, mut named) = (Vec::new(), 0);
            if let EncodableOp::Node(node) = &op {
                for id in node.value_refs() {
                    if let Some(b) = web.artifact_bytes_in(&obj, id)
                        && b.len() <= inline_max(cap)
                        && sent.insert(*id)
                    {
                        counted(b, &mut names);
                        named += 1;
                    }
                }
            }
            let need = names.len() + entry.len() + if opened { 0 } else { GROUP_HEADER_MAX };
            let removes = if let EncodableOp::Removes(span) = &op { span.count } else { 0 };
            if (frame.size + need > cap || frame.removes + removes > MAX_REMOVES) && !frame.groups.is_empty() {
                let next = Frame { size: DELTA_HEADER_MAX, ..Frame::default() };
                std::mem::replace(&mut frame, next).finish(&mut out);
                opened = false;
            }
            if !opened {
                frame.groups.push((*kind, *origin, 0, Vec::new()));
                frame.size += GROUP_HEADER_MAX;
                opened = true;
            }
            frame.size += names.len() + entry.len();
            frame.removes += removes;
            frame.artifacts += named;
            frame.artifact_bytes.extend_from_slice(&names);
            let group = frame.groups.last_mut().expect("opened");
            group.2 += 1;
            group.3.extend_from_slice(&entry);
        }
    }
    frame.finish(&mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::space::{self, Merged};
    use hashseq::encoding::{encode_delta, encode_hashweb_ops};
    use hashseq::value::Value;

    fn seeded(tag: u8) -> Id {
        Id([tag; 32])
    }

    /// A store with `blocks` seqs of text, and a kv naming a title artifact.
    fn web_with(blocks: u8, text: &str) -> HashWeb {
        let mut web = HashWeb::new();
        for b in 0..blocks {
            let obj = web.create_seq(seeded(b));
            let seq = web.seq_mut(&obj).unwrap();
            for (i, c) in text.chars().enumerate() {
                seq.insert(i, c);
            }
        }
        let kv = web.create_kv(seeded(200));
        web.kv_mut(&kv).unwrap().put(Value::String("title".into()), title());
        web
    }

    fn title() -> Value {
        Value::String("a title long enough to be a held artifact, not an identity id".into())
    }

    /// Runs the exchange between two replicas the way two hubs on one topic do (every frame
    /// reaches the other side, and its own echo is dropped), from `a`'s hello. Returns the
    /// largest frame seen and how many frames moved.
    fn exchange(a: &mut space::SpaceState, b: &mut space::SpaceState, cap: usize) -> (usize, usize) {
        let mut inflight: Vec<(bool, Vec<u8>)> = hello_frames(&a.web, cap).into_iter().map(|f| (true, f)).collect();
        let (mut largest, mut moved) = (0, 0);
        while let Some((from_a, frame)) = (!inflight.is_empty()).then(|| inflight.remove(0)) {
            largest = largest.max(frame.len());
            moved += 1;
            assert!(moved < 10_000, "the exchange does not quiesce");
            let to = if from_a { &mut *b } else { &mut *a };
            if let Ok(Merged::Answer(frames)) = space::merge_frame(to, &frame, cap) {
                inflight.extend(frames.into_iter().map(|f| (!from_a, f)));
            }
        }
        (largest, moved)
    }

    #[test]
    fn packed_deltas_decode_like_one_delta() {
        let web = web_with(3, "hello world");
        let groups = web.deltas_for(&HashWebClock::new());
        let names = web.artifacts_named(&groups, WIRE_ARTIFACT_MAX);
        assert_eq!(names.len(), 1, "the title");
        assert_eq!(delta_frames(&web, &groups, usize::MAX), vec![encode_delta(|o| web.seq(o), &names, &groups)]);
        // Typing packs into runs, so a cap this small is what forces a split (an entry too big
        // for any frame still goes out, alone).
        let small = delta_frames(&web, &groups, 120);
        assert!(small.len() >= 3, "{:?}", small.iter().map(Vec::len).collect::<Vec<_>>());
        let mut other = HashWeb::new();
        for f in &small {
            hashseq::encoding::apply_delta(&mut other, f).unwrap();
        }
        assert_eq!(other.clock(), web.clock());
    }

    #[test]
    fn hello_ranges_cover_every_id_and_fit() {
        let web = web_with(40, "x");
        let frames = hello_frames(&web, 400);
        assert!(frames.len() > 1);
        let mut expect_lo = ID_MIN;
        let mut named = 0;
        for f in &frames {
            assert!(f.len() <= 400);
            let (lo, hi, clock) = decode_ranged(f).unwrap();
            assert_eq!(lo, expect_lo);
            named += clock.objects().count();
            if hi != ID_MAX {
                expect_lo = Id({
                    let mut b = hi.0;
                    for byte in b.iter_mut().rev() {
                        let (v, carry) = byte.overflowing_add(1);
                        *byte = v;
                        if !carry {
                            break;
                        }
                    }
                    b
                });
            }
        }
        assert_eq!(decode_ranged(frames.last().unwrap()).unwrap().1, ID_MAX);
        assert_eq!(named, web.object_count());
    }

    #[test]
    fn a_large_space_heals_a_blank_peer_under_a_small_cap() {
        let cap = 600;
        let mut a = space::in_memory_with(web_with(120, "some text in every block"));
        let mut b = space::in_memory();
        let snap = encode_hashweb_ops(&a.web).len();
        assert!(snap > 10 * cap, "the snapshot alone would never fit: {snap}");
        // b says hello: a answers with everything, in frames under the cap.
        let (largest, _) = exchange(&mut b, &mut a, cap);
        assert!(largest <= cap, "{largest}");
        assert_eq!(encode_hashweb_ops(&a.web), encode_hashweb_ops(&b.web));
        // The title artifact came along with the op that names it.
        assert!(!hashseq::value::is_identity(&title().value_id()));
        assert_eq!(b.web.resolve(&title().value_id()), Some(title()));
    }

    #[test]
    fn diverged_peers_converge_from_either_hello_and_then_go_quiet() {
        let cap = 500;
        let base = web_with(10, "shared");
        let mut a = space::in_memory_with(base.clone());
        let mut b = space::in_memory_with(base);
        // Each authors on its own side of a partition.
        for (sp, text) in [(&mut a, "from a"), (&mut b, "from b")] {
            let obj = sp.web.create_seq(seeded(if text == "from a" { 100 } else { 101 }));
            let seq = sp.web.seq_mut(&obj).unwrap();
            for (i, c) in text.chars().enumerate() {
                seq.insert(i, c);
            }
            let shared = *sp.web.objects().find(|o| sp.web.seq(o).is_some_and(|s| s.len() == 6)).unwrap();
            sp.web.seq_mut(&shared).unwrap().insert(0, text.chars().last().unwrap());
        }
        exchange(&mut a, &mut b, cap);
        assert_eq!(encode_hashweb_ops(&a.web), encode_hashweb_ops(&b.web));
        // Converged: a hello now draws no answer at all.
        let (_, moved) = exchange(&mut a, &mut b, cap);
        assert_eq!(moved, hello_frames(&a.web, cap).len());
    }

    #[test]
    fn a_lost_push_shows_as_a_gap_and_the_hello_heals_it() {
        let cap = 2000;
        let base = web_with(3, "abc");
        let mut a = space::in_memory_with(base.clone());
        let mut b = space::in_memory_with(base);
        let obj = *a.web.objects().find(|o| a.web.seq(o).is_some()).unwrap();
        // Two pushes; the second builds on the first.
        a.web.seq_mut(&obj).unwrap().insert(3, 'd');
        let lost = a.drain_deltas(cap);
        a.web.seq_mut(&obj).unwrap().insert(4, 'e');
        let arrives = a.drain_deltas(cap);
        assert_eq!((lost.len(), arrives.len()), (1, 1));
        // Only the second reaches b: its op waits on one b never saw.
        match space::merge_frame(&mut b, &arrives[0], cap).unwrap() {
            Merged::Relay { gap } => assert!(gap),
            _ => panic!("a delta relays"),
        }
        // A delta that fills nothing missing is no gap.
        let mut c = space::in_memory_with(a.web.clone());
        c.web.seq_mut(&obj).unwrap().insert(5, 'f');
        let fine = c.drain_deltas(cap);
        assert!(matches!(space::merge_frame(&mut a, &fine[0], cap).unwrap(), Merged::Relay { gap: false }));
        // b's hello draws the missing op; the waiting one applies with it.
        exchange(&mut b, &mut a, cap);
        assert_eq!(encode_hashweb_ops(&a.web), encode_hashweb_ops(&b.web));
        assert_eq!(b.web.seq(&obj).unwrap().iter().collect::<String>(), "abcdef");
    }

    // Delivery takes one frame at a time; keystrokes authored while a send waits go out
    // together in the next one, not one frame each.
    #[test]
    fn authored_edits_coalesce_into_one_network_frame() {
        let cap = 2000;
        let base = web_with(3, "abc");
        let mut a = space::in_memory_with(base.clone());
        let mut b = space::in_memory_with(base);
        let obj = *a.web.objects().find(|o| a.web.seq(o).is_some()).unwrap();
        let mut local = 0;
        for (i, c) in "def".chars().enumerate() {
            a.web.seq_mut(&obj).unwrap().insert(3 + i, c);
            local += a.drain_deltas(cap).len(); // the per-edit local echo
        }
        assert_eq!(local, 3);
        let net = a.take_net_frames(cap);
        assert_eq!(net.len(), 1, "one frame for all three edits");
        assert!(a.take_net_frames(cap).is_empty(), "taken once");
        // It carries them all, in order: b converges from it alone, with no gap.
        assert!(matches!(space::merge_frame(&mut b, &net[0], cap).unwrap(), Merged::Relay { gap: false }));
        assert_eq!(b.web.seq(&obj).unwrap().iter().collect::<String>(), "abcdef");
        // Ops merged from a peer are not ours to send.
        a.web.seq_mut(&obj).unwrap().insert(6, 'g');
        let from_a = a.drain_deltas(cap);
        space::merge_frame(&mut b, &from_a[0], cap).unwrap();
        assert!(b.take_net_frames(cap).is_empty());
    }

    // A name minted by an edit goes out in the edit's own frame; a picture ahead of it.
    #[test]
    fn an_edit_carries_the_names_it_mints() {
        let cap = crate::net::DEFAULT_MAX_FRAME;
        let mut a = space::in_memory_with(web_with(1, "abc"));
        let mut b = space::in_memory_with(a.web.clone());
        let page = *a.web.objects().find(|o| a.web.kv(o).is_some()).unwrap();
        let name = Value::String("blockKind: a key too long to be its own identity".into());
        a.provide_value(&name);
        a.web.kv_mut(&page).unwrap().put(name.clone(), Value::String("bullet".into()));
        assert!(a.drain_new_artifacts(cap).is_empty());
        a.drain_deltas(cap);
        let net = a.take_net_frames(cap);
        assert_eq!(net.len(), 1);
        space::merge_frame(&mut b, &net[0], cap).unwrap();
        assert_eq!(b.web.kv(&page).unwrap().get(&name), Some(Value::String("bullet".into())));

        a.provide_value(&Value::Bytes(vec![7; 5000]));
        assert_eq!(a.drain_new_artifacts(cap).len(), 1);
    }

    #[test]
    fn a_large_space_says_hello_in_one_small_frame() {
        let cap = 3000;
        let mut a = space::in_memory_with(web_with(180, "hello"));
        assert!(frontier_frames(&a.web, &ID_MIN, &ID_MAX, cap).len() > 1);
        let hello = hello_frames(&a.web, cap);
        assert_eq!((hello.len(), hello[0][0], hello[0].len()), (1, DIGEST_TAG, 1 + BUCKETS * DIGEST));

        // From nothing, in step, and after both sides moved on.
        let mut b = space::in_memory_with(HashWeb::new());
        exchange(&mut a, &mut b, cap);
        assert_eq!(encode_hashweb_ops(&a.web), encode_hashweb_ops(&b.web));
        assert_eq!(exchange(&mut a, &mut b, cap), (1 + BUCKETS * DIGEST, 1));
        for (ours, b0, c) in [(true, 3, 'x'), (false, 90, 'y'), (false, 250, 'z')] {
            let sp = if ours { &mut a } else { &mut b };
            let obj = sp.web.create_seq(seeded(b0));
            sp.web.seq_mut(&obj).unwrap().insert(0, c);
        }
        let (_, moved) = exchange(&mut a, &mut b, cap);
        assert!(moved < 12, "{moved} frames for three edits");
        assert_eq!(encode_hashweb_ops(&a.web), encode_hashweb_ops(&b.web));
        assert!(answer_digest(&a.web, &[DIGEST_TAG; 9], cap).is_err());
    }

    #[test]
    fn foreign_ranges_are_refused() {
        let web = web_with(2, "x");
        let mut f = hello_frames(&web, 10_000).remove(0);
        // Shrink the stated range so the named objects fall outside it.
        f[33..65].copy_from_slice(&[0; 32]);
        assert!(decode_ranged(&f).is_err());
    }


    // Caught live: three idle peers at 140% CPU. Each held an object the others lacked
    // that had never been written (a new block's text seq, a page kv), so its frontier
    // named it, there were no ops to send, and the two sides traded frontiers forever.
    #[test]
    fn empty_objects_do_not_start_a_frontier_ping_pong() {
        let base = web_with(4, "same");
        let (mut a, mut b) = (space::in_memory_with(base.clone()), space::in_memory_with(base));
        a.web.create_seq(Id([7; 32]));
        b.web.create_kv(Id([9; 32]));
        assert_eq!(hello_frames(&a.web, 600), hello_frames(&b.web, 600));
        // A hello between equals is answered by silence, whichever side says it.
        let hello = hello_frames(&a.web, 600).len();
        assert_eq!(exchange(&mut a, &mut b, 600).1, hello);
        assert_eq!(exchange(&mut b, &mut a, 600).1, hello);
    }


    const CAP: usize = crate::net::DEFAULT_MAX_FRAME;

    /// Pages, text, pictures and list styles.
    fn illustrated() -> HashWeb {
        use crate::import::{Block, Embed, Space};
        let mut s = Space::default();
        let board = s.board(None, "A board with quite a long name, past thirty-two bytes").unwrap();
        for d in 0..6 {
            let doc = s.doc(Some(board), &format!("Document {d}, also with quite a long name")).unwrap();
            let mut blocks = vec![Block { text: format!("Body {d}"), ..Block::default() }];
            for i in 0..8u8 {
                let png = [&[0x89, 0x50, 0x4E, 0x47][..], &[d, i], &[0; 5000]].concat();
                blocks.push(Block { text: "item".into(), kind: "bullet".into(), ..Block::default() });
                blocks.push(Block { text: "\u{FFFC}".into(), embeds: vec![Embed::Image(png)], ..Block::default() });
            }
            s.fill(doc, blocks).unwrap();
        }
        hashseq::encoding::decode_hashweb(&s.encode()).unwrap()
    }

    fn take(web: &mut HashWeb, frame: &[u8]) {
        if frame[0] == DELTA_TAG {
            hashseq::encoding::apply_delta(web, frame).unwrap();
        } else {
            web.provide_artifact_bytes(frame[1..].to_vec());
        }
    }

    /// Every op, and every artifact an op names. (Not the encoded bytes: those also list objects
    /// opened but never written, which no exchange carries.)
    fn same(got: &HashWeb, want: &HashWeb) {
        assert_eq!(digests(got), digests(want));
        let nothing = Clock::default();
        for o in objects_in(want, &ID_MIN, &ID_MAX) {
            let nodes = match want.seq(&o.id) {
                Some(s) => s.delta_for(&nothing),
                None => want.kv(&o.id).unwrap().delta_for(&nothing),
            };
            for id in nodes.iter().flat_map(HashNode::value_refs) {
                assert_eq!(got.artifact_bytes(id).is_some(), want.artifact_bytes(id).is_some(), "{id:?}");
            }
        }
    }

    #[test]
    fn documents_and_text_arrive_before_pictures() {
        let web = illustrated();
        let frames = answer(&web, &ID_MIN, &ID_MAX, &HashWebClock::default(), CAP);
        let first_picture = frames.iter().position(|f| f[0] != DELTA_TAG && f.len() > 4096).unwrap();
        let mut got = HashWeb::new();
        frames[..first_picture].iter().for_each(|f| take(&mut got, f));
        let (want, have) = (crate::kb::page_tree(&web), crate::kb::page_tree(&got));
        assert_eq!(format!("{have:?}"), format!("{want:?}"));
        // Every style's name and every title came inside a delta, so pictures are all that is left.
        assert!(frames.iter().all(|f| f[0] == DELTA_TAG || f.len() > 4096));
        assert_eq!(frames.iter().filter(|f| f[0] != DELTA_TAG).count(), 48);
        frames[first_picture..].iter().for_each(|f| take(&mut got, f));
        same(&got, &web);
    }

    /// Cut off anywhere, the next exchange brings the rest, artifacts included.
    #[test]
    fn an_answer_cut_short_loses_nothing() {
        let web = illustrated();
        let frames = answer(&web, &ID_MIN, &ID_MAX, &HashWebClock::default(), CAP);
        for cut in 0..=frames.len() {
            let mut got = HashWeb::new();
                frames[..cut].iter().for_each(|f| take(&mut got, f));
            assert_eq!(got.orphans().count(), 0);
            for hello in frontier_frames(&got, &ID_MIN, &ID_MAX, CAP) {
                let (lo, hi, theirs) = decode_ranged(&hello).unwrap();
                let rest = answer(&web, &lo, &hi, &theirs, CAP);
                rest.iter().filter(|f| f[0] != RANGED_FRONTIER_TAG).for_each(|f| take(&mut got, f));
            }
            same(&got, &web);
        }
    }

    /// What a blank peer sees of a real space as it arrives:
    /// `SPACE=/path.bin cargo test --release arrival -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn arrival() {
        let web = hashseq::encoding::decode_hashweb(&std::fs::read(std::env::var("SPACE").expect("set SPACE")).unwrap()).unwrap();
        let t = std::time::Instant::now();
        let frames = answer(&web, &ID_MIN, &ID_MAX, &HashWebClock::default(), crate::net::DEFAULT_MAX_FRAME);
        println!("{} frames, {} KiB, in {:?}", frames.len(), frames.iter().map(Vec::len).sum::<usize>() / 1024, t.elapsed());
        let mut got = HashWeb::new();
        let mut pictures = 0;
        for (i, f) in frames.iter().enumerate() {
            take(&mut got, f);
            pictures += usize::from(f[0] != DELTA_TAG && f.len() > 2048);
            let n = i + 1;
            if [50, 100, 200, 300, 350, 400, 600, 900, 1500, 3000, 6000].contains(&n) || n == frames.len() {
                let pages = crate::kb::page_tree(&got);
                let named = pages.iter().filter(|p| !p.title.is_empty()).count();
                let text: usize = got.objects().filter_map(|o| got.seq(o)).map(|s| s.len()).sum();
                println!("{n:>6}: {} pages ({named} named), {text} characters, {pictures} pictures", pages.len());
            }
        }
        same(&got, &web);
    }
}
