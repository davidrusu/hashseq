//! Per-space state: the replica, its persistence, and frame application: sync-server's relay
//! semantics (sync-server/src/main.rs) on module soil. Disk gets the FULL encoding (artifacts
//! included: the state file is the artifact store); the wire carries ops-only snapshots.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use hashseq::encoding::{
    ARTIFACT_TAG, DELTA_TAG, apply_delta, decode_hashweb, encode_hashweb, encode_hashweb_ops,
};
use hashseq::hashweb::DeltaGroup;
use hashseq::{HashWeb, HashWebClock, Id};

use crate::cursor::HubCursor;
use crate::seen::Seen;
use crate::exchange::Exchange;
use crate::sync;
use crate::error::{HubError, HubResult};

pub(crate) struct SpaceState {
    pub web: HashWeb,
    /// Ops or artifacts landed since the state file was last written; cleared when the network
    /// worker's persist tick takes a snapshot of the space.
    pub dirty: bool,
    /// Hub-held caret state (cursor.rs). Replica-local, never encoded: cursors end with the space.
    pub cursors: HashMap<u64, HubCursor>,
    pub next_cursor: u64,
    /// The versions of blocks that views are looking at (seen.rs). Replica-local, like cursors.
    pub seen: Seen,
    /// Value artifacts minted here since the last drain. Small ones (titles, mark kinds and
    /// values, keys) ride in the delta that names them; a large one is published as a 0xAF
    /// frame ahead of it.
    pub new_artifacts: Vec<Id>,
    /// Frames kept off the network for exceeding the frame cap (an oversize artifact or, past
    /// the cliff, every snapshot hello), and the last one's size.
    pub dropped_frames: u64,
    pub last_dropped_bytes: u64,
    /// Sends delivery refused.
    pub send_failures: u64,
    /// The replica's clock as of the last drain or merge: a drain is the diff against it, so it
    /// carries exactly the ops authored here since (inbound ops advance it as they land, and
    /// authoring drains under the same lock, so nothing inbound is ever re-broadcast as ours).
    sent: HashWebClock,
    /// Authored ops not yet on the network, merged per object in apply order. Delivery
    /// takes one frame at a time and pushes back when its queue is full, so a frame per
    /// keystroke fell seconds behind; the network worker drains this whole buffer per send
    /// instead (`take_net_frames`), and each send carries everything typed meanwhile.
    net_pending: Vec<DeltaGroup>,
    /// A `NetCmd::Flush` for this space is queued and not yet taken.
    pub flush_queued: bool,
    /// The id ranges being answered, with how many frames of each are still queued for the
    /// network. An ask for a range that overlaps one draws no second answer: the first is
    /// still arriving (on the shared topic, at every peer), and answering again only re-sent
    /// it, several times over, behind delivery's queue (found live: ~520 frames for a 97-frame
    /// catch-up). By range, as a large space is asked for in dozens of them: refusing all while one
    /// was answered healed a slice per hello (found live: a catch-up that seemed to stall).
    pub answering: Vec<(sync::Range, usize)>,
    /// When a frame for this space last arrived: a gap's hello waits for the stream to quiet.
    pub last_inbound: Option<std::time::Instant>,
    /// Hashes of the last delta frames this hub put on the wire. The relay echoes our own
    /// publishes back; a byte-identical inbound delta is that echo (already applied, already
    /// emitted), so it is dropped instead of costing every local peer a second rebuild.
    recent_sent: VecDeque<u64>,
    /// Hellos, and who answers them.
    pub exchange: Exchange,
}

/// How many published delta hashes the echo filter remembers per space.
const RECENT_SENT_CAP: usize = 256;

fn frame_hash(frame: &[u8]) -> u64 {
    let mut h = DefaultHasher::new();
    frame.hash(&mut h);
    h.finish()
}

/// An artifact's 0xAF frame: `[ARTIFACT_TAG] ‖ canonical bytes`.
pub(crate) fn artifact_frame(canonical: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(1 + canonical.len());
    frame.push(ARTIFACT_TAG);
    frame.extend_from_slice(canonical);
    frame
}

impl SpaceState {
    fn new(web: HashWeb) -> Self {
        SpaceState {
            sent: web.clock(),
            net_pending: Vec::new(),
            flush_queued: false,
            answering: Vec::new(),
            last_inbound: None,
            web,
            dirty: false,
            cursors: HashMap::new(),
            next_cursor: 1,
            seen: Seen::new(),
            new_artifacts: Vec::new(),
            dropped_frames: 0,
            last_dropped_bytes: 0,
            send_failures: 0,
            recent_sent: VecDeque::new(),
            exchange: Exchange::new(),
        }
    }

    /// The ops-only wire snapshot (hello, bootstrap, quiesce compare).
    pub(crate) fn snapshot(&self) -> Vec<u8> {
        encode_hashweb_ops(&self.web)
    }

    /// Stores a value artifact, remembering it for the next drain if this replica did not
    /// hold it before. Every authoring path that mints a value goes through here.
    pub(crate) fn provide_value(&mut self, v: &hashseq::value::Value) -> Id {
        let id = v.value_id();
        if self.web.artifact_bytes(&id).is_none() {
            self.new_artifacts.push(id);
        }
        self.web.provide_value(v)
    }

    /// Whether a range that overlaps this one is still being answered.
    pub(crate) fn is_answering(&self, range: sync::Range) -> bool {
        self.answering.iter().any(|((lo, hi), _)| *lo <= range.1 && range.0 <= *hi)
    }

    /// One more frame of the answer to `range` is queued for the network.
    pub(crate) fn answer_queued(&mut self, range: sync::Range) {
        match self.answering.iter_mut().find(|(r, _)| *r == range) {
            Some((_, n)) => *n += 1,
            None => self.answering.push((range, 1)),
        }
    }

    /// One left the queue (sent or refused).
    pub(crate) fn answer_sent(&mut self, range: sync::Range) {
        if let Some((_, n)) = self.answering.iter_mut().find(|(r, _)| *r == range) {
            *n -= 1;
        }
        self.answering.retain(|(_, n)| *n > 0);
    }

    /// The artifacts minted since the last drain that are too large to ride in a delta under
    /// `cap`, as 0xAF frames, deduplicated, in mint order.
    pub(crate) fn drain_new_artifacts(&mut self, cap: usize) -> Vec<Vec<u8>> {
        let ids = std::mem::take(&mut self.new_artifacts);
        self.dirty |= !ids.is_empty(); // the state file is the artifact store
        let mut seen = HashSet::new();
        ids.into_iter()
            .filter(|id| seen.insert(*id))
            .filter_map(|id| self.web.artifact_bytes(&id))
            .filter(|b| b.len() > sync::inline_max(cap))
            .map(|b| artifact_frame(b))
            .collect()
    }

    /// The ops authored since the last drain, as 0xDF delta frames within `cap`.
    /// Also queues them for the network (`take_net_frames`).
    pub(crate) fn drain_deltas(&mut self, cap: usize) -> Vec<Vec<u8>> {
        let groups = self.web.deltas_for(&self.sent);
        self.sent = self.web.clock();
        if groups.is_empty() {
            return Vec::new();
        }
        self.dirty = true;
        let frames = sync::delta_frames(&self.web, &groups, cap);
        for (kind, origin, nodes) in groups {
            match self.net_pending.iter_mut().find(|g| g.0 == kind && g.1 == origin) {
                Some(g) => g.2.extend(nodes),
                None => self.net_pending.push((kind, origin, nodes)),
            }
        }
        frames
    }

    /// Everything authored since the last take, as cap-sized 0xDF frames (noted for the echo
    /// filter): what the network worker sends when it gets to this space's flush.
    pub(crate) fn take_net_frames(&mut self, cap: usize) -> Vec<Vec<u8>> {
        self.flush_queued = false;
        let groups = std::mem::take(&mut self.net_pending);
        let frames = sync::delta_frames(&self.web, &groups, cap);
        for f in &frames {
            self.note_sent(f);
        }
        frames
    }

    /// Remembers a delta about to go on the wire (echo filter).
    pub(crate) fn note_sent(&mut self, frame: &[u8]) {
        if self.recent_sent.len() >= RECENT_SENT_CAP {
            self.recent_sent.pop_front();
        }
        self.recent_sent.push_back(frame_hash(frame));
    }

    fn is_echo(&self, frame: &[u8]) -> bool {
        let h = frame_hash(frame);
        self.recent_sent.contains(&h)
    }
}

fn state_path(dir: &Path, space: &str) -> PathBuf {
    dir.join(format!("{space}.bin"))
}

/// A fresh replica, for an instance without a state directory.
pub(crate) fn in_memory() -> SpaceState {
    SpaceState::new(HashWeb::new())
}

#[cfg(test)]
pub(crate) fn in_memory_with(web: HashWeb) -> SpaceState {
    SpaceState::new(web)
}

/// The space's replica from its state file, or a fresh one when there is no file. A file that
/// cannot be read, or set aside when it does not decode, fails the join: starting empty beside
/// it would have the next persist overwrite it.
pub(crate) fn load_or_create(dir: &Path, space: &str) -> HubResult<SpaceState> {
    let path = state_path(dir, space);
    let web = match std::fs::read(&path) {
        Ok(bytes) => match decode_hashweb(&bytes) {
            Ok(web) => web,
            Err(e) => {
                // Never let the next persist overwrite evidence: set the undecodable file aside
                // under a timestamped name first.
                let ts = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let aside = path.with_extension(format!("bin.corrupt-{ts}"));
                std::fs::rename(&path, &aside).map_err(|re| {
                    HubError::failed(format!(
                        "the saved space does not decode ({e}) and could not be set aside: {re}"
                    ))
                })?;
                eprintln!(
                    "nool_module: {} undecodable ({e:?}); moved to {}, starting empty",
                    path.display(),
                    aside.display()
                );
                HashWeb::new()
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashWeb::new(),
        Err(e) => return Err(HubError::failed(format!("the saved space cannot be read: {e}"))),
    };
    Ok(SpaceState::new(web))
}

/// The spaces persisted in `dir`, by their state files.
pub(crate) fn persisted(dir: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let stem = name.strip_suffix(".bin")?;
            let ok = !stem.is_empty()
                && stem.len() <= 64
                && !stem.starts_with('.')
                && stem
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.');
            ok.then(|| stem.to_string())
        })
        .collect()
}

/// Takes a dirty space's full encoding for writing, clearing its dirty flag. Encode under the
/// lock, write outside it ([`write_state`]).
pub(crate) fn take_for_persist(space: &mut SpaceState) -> Option<Vec<u8>> {
    if !space.dirty {
        return None;
    }
    space.dirty = false;
    Some(encode_hashweb(&space.web))
}

/// Atomic (tmp + sync + rename) write of a space's state file. One writer at a time
/// (`Shared::writer`): they share the tmp file, and an older encoding must not land last.
pub(crate) fn write_state(dir: &Path, space: &str, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let path = state_path(dir, space);
    let tmp = dir.join(format!("{space}.bin.tmp"));
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(bytes)?;
    // Otherwise a power cut can leave the renamed file empty.
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, &path)
}

/// What the hub does after merging a frame: sync-server's per-client reply logic, in broadcast
/// form. Snapshot comparisons happen in ops-encoding space: equal op sets give identical
/// snapshots, so byte equality is the convergence test and exchanges provably quiesce.
pub(crate) enum Merged {
    /// A delta or artifact merged: relay the raw frame onward. `gap`: it left ops waiting on
    /// ops this replica never received (a push was lost): time for a hello.
    Relay { gap: bool },
    /// A snapshot taught us something: relay the merged snapshot locally AND broadcast it.
    Learned(Vec<u8>),
    /// A snapshot taught us nothing and its sender is strictly behind: answer with ours.
    CatchUp(Vec<u8>),
    /// A peer's hello range: these frames answer it (what it lacks there, and our own
    /// frontier for the range when we may lack something it holds).
    Answer(Vec<Vec<u8>>),
    /// Converged: silence ends the exchange.
    Quiet,
}

/// Merges one frame; `cap` sizes any answer.
pub(crate) fn merge_frame(space: &mut SpaceState, frame: &[u8], cap: usize) -> HubResult<Merged> {
    let merged = merge(space, frame, cap);
    // What landed is not ours to broadcast as a delta.
    space.sent = space.web.clock();
    merged
}

/// Ops held back for a missing ref, in every object and store-wide (for an unopened object).
fn orphan_count(web: &HashWeb) -> usize {
    let held: usize = web
        .objects()
        .map(|id| match web.seq(id) {
            Some(s) => s.waiting(),
            None => web.kv(id).map_or(0, |k| k.orphans().count()),
        })
        .sum();
    held + web.orphans().count()
}

fn merge(space: &mut SpaceState, frame: &[u8], cap: usize) -> HubResult<Merged> {
    match frame.first() {
        // A hello range: answer what the peer lacks there. Our own, echoed, draws nothing.
        Some(&sync::RANGED_FRONTIER_TAG) => {
            let (lo, hi, theirs) = sync::decode_ranged(frame).map_err(HubError::invalid)?;
            let frames = sync::answer(&space.web, &lo, &hi, &theirs, cap);
            Ok(if frames.is_empty() { Merged::Quiet } else { Merged::Answer(frames) })
        }
        // A large space's hello: ask about the ranges where the two differ.
        Some(&sync::DIGEST_TAG) => {
            let frames = sync::answer_digest(&space.web, frame, cap).map_err(HubError::invalid)?;
            Ok(if frames.is_empty() { Merged::Quiet } else { Merged::Answer(frames) })
        }
        // Steady state: a delta of authored ops. Apply (opens unknown objects from kind and
        // origin, idempotent) and relay the raw bytes. Our own frame echoed back by the relay,
        // or an empty delta, taught nothing.
        Some(&DELTA_TAG) => {
            if space.is_echo(frame) {
                return Ok(Merged::Quiet);
            }
            let orphans = orphan_count(&space.web);
            match apply_delta(&mut space.web, frame) {
                Ok(0) => Ok(Merged::Quiet),
                Ok(_) => {
                    space.dirty = true;
                    Ok(Merged::Relay { gap: orphan_count(&space.web) > orphans })
                }
                Err(e) => Err(HubError::invalid(format!(
                    "bad delta ({} bytes): {e:?}",
                    frame.len()
                ))),
            }
        }
        // An artifact travels once, at upload: store and relay.
        Some(&ARTIFACT_TAG) => {
            if space.web.artifact_bytes(&hashseq::value::value_id_of_bytes(&frame[1..])).is_some() {
                return Ok(Merged::Quiet);
            }
            space.web.provide_artifact_bytes(frame[1..].to_vec());
            space.dirty = true;
            Ok(Merged::Relay { gap: false })
        }
        // Anything else is a snapshot (hello, resync): merge and quiesce.
        Some(_) => {
            let theirs = decode_hashweb(frame).map_err(|e| {
                HubError::invalid(format!("undecodable snapshot ({} bytes): {e:?}", frame.len()))
            })?;
            let theirs_ops = encode_hashweb_ops(&theirs);
            let before = space.snapshot();
            space.web.merge(theirs);
            let merged = space.snapshot();
            if merged != before {
                space.dirty = true;
                Ok(Merged::Learned(merged))
            } else if theirs_ops != merged {
                Ok(Merged::CatchUp(merged))
            } else {
                Ok(Merged::Quiet)
            }
        }
        None => Err(HubError::invalid("empty frame")),
    }
}

#[cfg(test)]
mod persist_tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("nool-space-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn a_space_that_cannot_be_read_is_not_a_new_one() {
        let d = dir("unreadable");
        assert_eq!(load_or_create(&d, "new").unwrap().web.object_count(), 0);

        // A directory in its place fails to read, as a file without permission does.
        std::fs::create_dir(d.join("held.bin")).unwrap();
        assert!(load_or_create(&d, "held").is_err());
        assert!(d.join("held.bin").is_dir());

        let mut web = HashWeb::new();
        web.create_seq(Id([1; 32]));
        write_state(&d, "kept", &encode_hashweb(&web)).unwrap();
        assert_eq!(load_or_create(&d, "kept").unwrap().web.object_count(), 1);

        std::fs::write(d.join("bad.bin"), b"not a space").unwrap();
        assert_eq!(load_or_create(&d, "bad").unwrap().web.object_count(), 0);
        let names: Vec<String> = std::fs::read_dir(&d).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        assert!(names.iter().any(|n| n.starts_with("bad.bin.corrupt-")), "set aside: {names:?}");
        assert_eq!(persisted(&d).len(), 2, "held and kept: {names:?}");
        std::fs::remove_dir_all(&d).unwrap();
    }
}
