//! Anti-entropy and live sync in frames that fit the network's cap.
//!
//! A hello states this replica's frontier (each object's tips), cut by object id into ranges
//! so every frame fits: `0xC2 ‖ lo:32 ‖ hi:32 ‖ <0xC1 frontier frame>`, where the frontier
//! names every object the sender holds in `[lo, hi]` (inclusive) and nothing else. A frame is
//! therefore self-contained: an object in the range that it does not name is one the sender
//! lacks. The ranges of one hello cover the whole id space, so a lost frame only delays its
//! range to the next hello.
//!
//! The answer to a range is what the sender lacks there: the artifacts the missing ops name,
//! then the ops as 0xDE delta frames, packed under the cap. When the receiver may lack
//! something the sender holds, it adds its own frontier for the range, and the sender answers
//! that in turn. Equal tips cost nothing, so a converged space quiesces after the hellos.
//!
//! A large space's frontier is megabytes, and a hello repeats every few minutes. So when it
//! takes more than one frame, the hello is a digest instead: `0xC3 ‖ 256 × 8 bytes`, one hash
//! per first byte of the object ids, over those objects' ids and tips. A peer that differs
//! answers with its own frontier for the ranges that differ, and the exchange goes on from
//! there as above; a converged pair moves one 2 KiB frame. (Hubs before 0xC3 ignore it, and
//! still hear from their own hellos.)
//!
//! The frames are the hub's: hashseq's 0xC1 and 0xDE encodings are used as they are.

use std::collections::{BTreeSet, HashSet};

use hashseq::encoding::{
    DELTA_TAG, FRONTIER_TAG, decode_frontier, encode_delta_entries, encode_id, encode_id_set,
    encode_varint,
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
/// A delta group's header, bounded: kind, origin, node count (a varint under 2^21).
const GROUP_HEADER_MAX: usize = 1 + 32 + 3;

const ID_MIN: Id = Id([0; 32]);
const ID_MAX: Id = Id([0xFF; 32]);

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

fn digest_frame(web: &HashWeb) -> Vec<u8> {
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
    let differs: Vec<bool> = ours.iter().zip(frame[1..].chunks_exact(DIGEST)).map(|(a, b)| a != b).collect();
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

    let mut frames = artifact_frames(web, &groups, cap);
    frames.extend(delta_frames(&groups, cap));
    if maybe_behind {
        frames.extend(frontier_frames(web, lo, hi, cap));
    }
    frames
}

/// The value artifacts these ops name that this replica holds and the cap can carry, once
/// each, as 0xAF frames: a peer missing the ops is likely missing what they name.
fn artifact_frames(web: &HashWeb, groups: &[DeltaGroup], cap: usize) -> Vec<Vec<u8>> {
    let mut seen = HashSet::new();
    let mut frames = Vec::new();
    for (kind, origin, nodes) in groups {
        // A kv's own values may sit in its local store rather than the store-wide one.
        let kv = (*kind == KIND_KV).then(|| web.kv(&hashseq::object_id(*kind, origin))).flatten();
        for id in nodes.iter().flat_map(value_refs) {
            if !seen.insert(id) {
                continue;
            }
            let bytes = web.artifact_bytes(&id).or_else(|| kv.and_then(|k| k.artifact_bytes(&id)));
            if let Some(bytes) = bytes.filter(|b| b.len() < cap) {
                frames.push(artifact_frame(bytes));
            }
        }
    }
    frames
}

/// The value commitments an op names (which may or may not be held artifacts).
fn value_refs(node: &HashNode) -> Vec<Id> {
    match &node.op {
        Op::Insert { payload: Payload::Id(id), .. } => vec![*id],
        Op::Put { key, value, .. } => vec![*key, *value],
        Op::Mark { kind_v, value, .. } => vec![*kind_v, *value],
        _ => Vec::new(),
    }
}

/// Delta groups as 0xDE frames within `cap`, entries in order: typing chains packed as runs,
/// other nodes standalone (`encode_delta_entries`). A group splits across frames between
/// entries; a lost frame orphans what follows until a later answer fills the gap. An entry
/// that alone overflows the cap goes out alone, for the cap check to count.
pub(crate) fn delta_frames(groups: &[DeltaGroup], cap: usize) -> Vec<Vec<u8>> {
    struct Part<'a> {
        kind: u8,
        origin: &'a Id,
        entries: Vec<Vec<u8>>,
    }
    fn flush(parts: &mut Vec<Part<'_>>, out: &mut Vec<Vec<u8>>) {
        if parts.is_empty() {
            return;
        }
        let mut f = vec![DELTA_TAG];
        for p in parts.drain(..) {
            f.push(p.kind);
            encode_id(p.origin, &mut f);
            encode_varint(p.entries.len(), &mut f);
            for e in p.entries {
                f.extend_from_slice(&e);
            }
        }
        out.push(f);
    }

    let mut out = Vec::new();
    let mut parts: Vec<Part> = Vec::new();
    let mut size = 1usize;
    for (kind, origin, nodes) in groups {
        let mut opened = false;
        for nb in encode_delta_entries(nodes) {
            let mut entry = Vec::with_capacity(nb.len() + 3);
            encode_varint(nb.len(), &mut entry);
            entry.extend_from_slice(&nb);
            let need = entry.len() + if opened { 0 } else { GROUP_HEADER_MAX };
            if size + need > cap && !parts.is_empty() {
                flush(&mut parts, &mut out);
                size = 1;
                opened = false;
            }
            if !opened {
                parts.push(Part { kind: *kind, origin, entries: Vec::new() });
                size += GROUP_HEADER_MAX;
                opened = true;
            }
            size += entry.len();
            parts.last_mut().expect("opened").entries.push(entry);
        }
    }
    flush(&mut parts, &mut out);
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
        web.enable_delta_sync();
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
        assert_eq!(delta_frames(&groups, usize::MAX), vec![encode_delta(&groups)]);
        // Typing packs into runs, so a cap this small is what forces a split (an entry too big
        // for any frame still goes out, alone).
        let small = delta_frames(&groups, 120);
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

}
