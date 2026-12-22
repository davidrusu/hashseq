//! Committed versions of documents. What editors write is the draft; a version is the draft at one
//! moment, named by a hash; the review log says which were put up for commit and committed.
//!
//! A version is the frontier of every object the document is made of, as a 0xC1 frame. Op ids
//! cover the ops they build on, so the frame's hash stands for the document's whole history, and
//! the document is read back by replaying the ops under that frontier into a fresh store.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use hashseq::encoding::{FRONTIER_TAG, decode_frontier};
use hashseq::hash_node::{Op, Payload};
use hashseq::value::{KIND_KV, KIND_SEQ, Value, object_id};
use hashseq::{HashNode, HashWeb, Id};

use crate::error::{HubError, HubResult, core_id, wire_id, wire_idx};
use crate::generated::nool_module_types::nool as t;
use crate::kb_edit::{Actor, append_line, insert_ref, open_seq};
use crate::space::SpaceState;
use crate::{dag, kb};

fn origin_named(label: &[u8]) -> Id {
    let mut b = [0u8; 32];
    b[..label.len()].copy_from_slice(label);
    Id(b)
}

/// The seq that keeps the frames of the versions named in the log.
fn frames_origin() -> Id {
    origin_named(b"nool.versions.v1")
}

fn log_origin() -> Id {
    origin_named(b"nool.review-log.v1")
}

// --- versions ------------------------------------------------------------------------------------

fn varint(mut n: usize, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// The document as it is now: `encoding::encode_frontier`'s frame, of its objects alone.
fn frame_of(web: &HashWeb, page: &Id) -> HubResult<Vec<u8>> {
    if web.kv(page).is_none() {
        return Err(HubError::not_found("no such page"));
    }
    let mut objects: Vec<(Id, u8, Id)> = dag::objects_of(web, page)
        .into_iter()
        .filter_map(|obj| match web.seq(&obj) {
            Some(s) => Some((obj, KIND_SEQ, s.origin())),
            None => web.kv(&obj).map(|k| (obj, KIND_KV, k.origin())),
        })
        .collect();
    objects.sort();
    let mut frame = vec![FRONTIER_TAG];
    for (obj, kind, origin) in objects {
        let tips = web.clock_of(&obj).expect("held").0;
        frame.push(kind);
        frame.extend(origin.0);
        varint(tips.len(), &mut frame);
        tips.iter().for_each(|t| frame.extend(t.0));
    }
    Ok(frame)
}

/// An object's nodes under `tips`, in apply order; None when a tip is not held.
fn under(nodes: Vec<(Id, HashNode)>, origin: Id, tips: impl Iterator<Item = Id>) -> Option<Vec<(Id, HashNode)>> {
    let mut want: HashSet<Id> = tips.collect();
    want.remove(&origin);
    let mut out = Vec::new();
    for (id, node) in nodes.into_iter().rev() {
        if want.remove(&id) {
            want.extend(node.iter_refs().filter(|r| **r != origin).copied());
            out.push((id, node));
        }
    }
    out.reverse();
    want.is_empty().then_some(out)
}

/// A store with the document as of `version`, and nothing else but the titles of the pages it
/// links to, which are today's.
fn web_at(web: &HashWeb, version: &Id) -> HubResult<HashWeb> {
    let missing = || HubError::not_found("this version is still arriving");
    let Some(Value::Bytes(frame)) = web.resolve(version) else { return Err(missing()) };
    let clock = decode_frontier(&frame).map_err(|e| HubError::failed(format!("not a version: {e:?}")))?;
    let mut at = HashWeb::new();
    let mut linked = HashSet::new();
    for (obj, tips) in clock.objects() {
        let (kind, origin, nodes) = match (web.seq(obj), web.kv(obj)) {
            (Some(s), _) => (KIND_SEQ, s.origin(), s.nodes_in_apply_order().collect()),
            (_, Some(k)) => (KIND_KV, k.origin(), k.nodes_in_apply_order().collect()),
            _ => return Err(missing()),
        };
        let nodes = under(nodes, origin, tips.0.iter().copied()).ok_or_else(missing)?;
        if kind == KIND_SEQ { at.create_seq(origin) } else { at.create_kv(origin) };
        let (ids, nodes): (Vec<Id>, Vec<HashNode>) = nodes.into_iter().unzip();
        linked.extend(nodes.iter().filter_map(|n| match &n.op {
            Op::Insert { payload: Payload::Id(p), .. } if web.kv(p).is_some() => Some(*p),
            _ => None,
        }));
        let group = [(kind, origin, nodes)];
        for bytes in web.artifacts_named(&group, usize::MAX) {
            at.provide_artifact_bytes(bytes.to_vec());
        }
        let [(_, _, nodes)] = group;
        for (id, node) in ids.into_iter().zip(nodes) {
            // Each was applied once, over the same ops.
            at.apply_to_with_id(*obj, id, node).map_err(|_| HubError::failed("a version that does not apply"))?;
        }
    }
    for page in linked {
        if at.kv(&page).is_some() {
            continue;
        }
        let kv = web.kv(&page).expect("filtered");
        let title = kb::strings_of(web, kv, "title").into_iter().next().unwrap_or_default();
        let page = at.create_kv(kv.origin());
        at.kv_mut(&page).expect("opened").put(Value::String("title".into()), Value::String(title));
    }
    Ok(at)
}

/// A document as of a version, as views show it.
pub(crate) struct Shown {
    pub render: t::KbPageRender,
    pub card: kb::Card,
}

/// The versions read lately: replaying a long document takes a moment, and cards ask often.
#[derive(Default)]
pub(crate) struct Versions(HashMap<(Id, Id), Arc<Shown>>);

const VERSIONS_KEPT: usize = 1024;

pub(crate) fn shown(sp: &mut SpaceState, page: &Id, version: &Id) -> HubResult<Arc<Shown>> {
    if let Some(s) = sp.versions.0.get(&(*page, *version)) {
        return Ok(Arc::clone(s));
    }
    let web = web_at(&sp.web, version)?;
    let render = kb::page_blocks(&web, page)?;
    let whole = !render.leaves.iter().flat_map(|l| &l.embeds).any(is_pending);
    let s = Arc::new(Shown { card: kb::card(&web, page), render });
    // A picture still on its way is looked for again.
    if whole {
        if sp.versions.0.len() >= VERSIONS_KEPT {
            sp.versions.0.clear();
        }
        sp.versions.0.insert((*page, *version), Arc::clone(&s));
    }
    Ok(s)
}

fn is_pending(e: &t::KbEmbed) -> bool {
    matches!(e, t::KbEmbed::MapIndexKindPayload(e) if e.kind == t::KbEmbed_MapIndexKindPayload_Kind::Pending)
}

/// Every committed document as of its committed version, as far as that is here.
pub(crate) fn committed_cards(sp: &mut SpaceState) -> HashMap<Id, Arc<Shown>> {
    let all = reviews(&sp.web);
    all.into_iter()
        .filter_map(|(page, r)| Some((page, shown(sp, &page, &r.commits.last()?.version).ok()?)))
        .collect()
}

// --- the review log ------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Entry {
    pub version: Id,
    pub author: String,
    pub at_ms: u64,
    pub note: String,
}

/// What the log says of one document.
#[derive(Default)]
pub(crate) struct Review {
    /// Oldest first.
    pub commits: Vec<Entry>,
    pub ready: Option<Entry>,
}

/// The log read through, in the order the seq merged its lines: the same everywhere, whatever the
/// writers' clocks said.
fn reviews(web: &HashWeb) -> BTreeMap<Id, Review> {
    let mut out: BTreeMap<Id, Review> = BTreeMap::new();
    let Some(log) = web.seq(&object_id(KIND_SEQ, &log_origin())) else { return out };
    let text = kb::wire_text(log.iter().collect());
    for (op, page, entry) in text.split('\n').filter_map(entry) {
        let r = out.entry(page).or_default();
        match (op.as_str(), entry) {
            ("ready", Some(e)) => r.ready = Some(e),
            ("withdraw", _) => r.ready = None,
            ("commit", Some(e)) => {
                r.ready = None;
                r.commits.push(e);
            }
            _ => {}
        }
    }
    out
}

pub(crate) fn review_of(web: &HashWeb, page: &Id) -> Review {
    reviews(web).remove(page).unwrap_or_default()
}

fn entry(line: &str) -> Option<(String, Id, Option<Entry>)> {
    let mut parts = line.splitn(4, kb::AUTHOR_SEP);
    let (_lead, author, at, json) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let v: serde_json::Value = serde_json::from_str(json).ok()?;
    let id = |k: &str| v[k].as_str().and_then(kb::parse_tag);
    let version = id("version").map(|version| Entry {
        version,
        author: author.to_string(),
        at_ms: at.parse().unwrap_or(0),
        note: kb::wire_text(v["note"].as_str().unwrap_or_default().to_string()),
    });
    Some((v["op"].as_str()?.to_string(), id("page")?, version))
}

fn log(sp: &mut SpaceState, actor: &Actor, op: &str, page: &Id, version: Option<&Id>, note: &str) -> HubResult<()> {
    let mut entry = serde_json::json!({ "op": op, "page": hex::encode(page.0) });
    if let Some(v) = version {
        entry["version"] = hex::encode(v.0).into();
        entry["note"] = note.into();
    }
    append_line(sp, log_origin(), actor, &entry)
}

/// Names the document as it is now, and keeps the frame that says what that is.
fn take(sp: &mut SpaceState, page: &Id, max: usize) -> HubResult<Id> {
    let frame = frame_of(&sp.web, page)?;
    // It travels whole, in one message.
    if frame.len() + 64 > max {
        return Err(HubError::too_large("this document has too many blocks to commit as one"));
    }
    let frame = Value::Bytes(frame);
    let version = frame.value_id();
    if sp.web.artifact_bytes(&version).is_none() {
        sp.provide_value(&frame);
        let frames = open_seq(sp, frames_origin());
        let at = sp.web.seq(&frames).map_or(0, |s| s.len());
        insert_ref(sp, &frames, at, version)?;
    }
    Ok(version)
}

pub(crate) fn mark_ready(sp: &mut SpaceState, page: &Id, max: usize, actor: &Actor, note: &str) -> HubResult<Id> {
    let version = take(sp, page, max)?;
    if review_of(&sp.web, page).commits.last().is_some_and(|c| c.version == version) {
        return Err(HubError::invalid("this version is committed already"));
    }
    log(sp, actor, "ready", page, Some(&version), note)?;
    Ok(version)
}

pub(crate) fn withdraw(sp: &mut SpaceState, page: &Id, actor: &Actor) -> HubResult<()> {
    match review_of(&sp.web, page).ready {
        Some(_) => log(sp, actor, "withdraw", page, None, ""),
        None => Ok(()),
    }
}

pub(crate) fn commit(sp: &mut SpaceState, page: &Id, version: Option<Id>, max: usize, actor: &Actor, note: &str) -> HubResult<Id> {
    let version = match version {
        // Only what can be read, and is of this document.
        Some(v) => {
            shown(sp, page, &v)?;
            v
        }
        None => take(sp, page, max)?,
    };
    log(sp, actor, "commit", page, Some(&version), note)?;
    Ok(version)
}

pub(crate) fn wire(e: &Entry) -> t::KbCommit {
    t::KbCommit { version: wire_id(&e.version), author: e.author.clone(), at_ms: e.at_ms, note: e.note.clone() }
}

pub(crate) fn review(sp: &mut SpaceState, page: &Id) -> HubResult<t::KbReview> {
    let r = review_of(&sp.web, page);
    let draft = match r.commits.last() {
        None => true,
        // One not all here yet cannot be compared; the draft is all there is to show.
        Some(c) => match shown(sp, page, &c.version) {
            Ok(old) => !changes(Some(&old.render), &kb::page_blocks(&sp.web, page)?).is_empty(),
            Err(_) => true,
        },
    };
    Ok(t::KbReview {
        draft,
        committed: r.commits.last().map(wire),
        ready: r.ready.as_ref().map(wire),
        commits: wire_idx(r.commits.len()),
    })
}

// --- what changed --------------------------------------------------------------------------------

/// A block as compared: comments are talk about the document, not part of it.
struct Block {
    obj: Id,
    parent: Id,
    kind: String,
    /// Its text with its objects by name.
    text: String,
    marks: Vec<(String, Vec<t::Mark>)>,
    objects: Vec<t::Id>,
}

fn blocks(page: &t::KbPageRender) -> Vec<Block> {
    page.leaves
        .iter()
        .map(|l| {
            let mut marks: Vec<(String, Vec<t::Mark>)> = Vec::new();
            for s in &l.spans {
                let on: Vec<t::Mark> = s.marks.iter().filter(|m| !m.kind.starts_with("comment:")).cloned().collect();
                match marks.last_mut() {
                    Some((text, last)) if *last == on => text.push_str(&s.text),
                    _ => marks.push((s.text.clone(), on)),
                }
            }
            Block {
                obj: core_id(&l.block.obj),
                parent: core_id(&l.block.parent_obj),
                kind: l.kind.clone(),
                text: named(l),
                marks,
                objects: l.embeds.iter().map(payload_of).collect(),
            }
        })
        .collect()
}

fn payload_of(e: &t::KbEmbed) -> t::Id {
    match e {
        t::KbEmbed::Page(e) => e.payload.clone(),
        t::KbEmbed::Table(e) => e.payload.clone(),
        t::KbEmbed::MapIndexKindPayload(e) => e.payload.clone(),
    }
}

fn named(l: &t::KbLeaf) -> String {
    let mut embeds = l.embeds.iter();
    let mut out = String::new();
    for c in l.text.chars() {
        match (c, if c == '\u{FFFC}' { embeds.next() } else { None }) {
            (_, Some(t::KbEmbed::Page(p))) => {
                out.push_str(if p.title.is_empty() { "untitled" } else { &p.title });
            }
            (_, Some(t::KbEmbed::Table(table))) => {
                let rows: Vec<String> = table
                    .rows
                    .iter()
                    .map(|r| r.iter().map(|c| c.text.as_str()).collect::<Vec<_>>().join(" | "))
                    .collect();
                out.push_str(&rows.join("\n"));
            }
            (_, Some(t::KbEmbed::MapIndexKindPayload(_))) => out.push_str("[picture]"),
            _ => out.push(c),
        }
    }
    out
}

/// The indices of a longest increasing subsequence.
fn rising(xs: &[usize]) -> HashSet<usize> {
    let mut ends: Vec<usize> = Vec::new();
    let mut before: Vec<Option<usize>> = Vec::with_capacity(xs.len());
    for (i, x) in xs.iter().enumerate() {
        let at = ends.partition_point(|&e| xs[e] < *x);
        before.push(at.checked_sub(1).map(|k| ends[k]));
        if at == ends.len() { ends.push(i) } else { ends[at] = i }
    }
    std::iter::successors(ends.last().copied(), |i| before[*i]).collect()
}

/// What differs from `old` (None: an empty document) to `new`, in reading order.
pub(crate) fn changes(old: Option<&t::KbPageRender>, new: &t::KbPageRender) -> Vec<t::KbChange> {
    use t::KbChange_Change as C;
    use t::KbChangePart_Op as P;
    let (was, now) = (old.map(blocks).unwrap_or_default(), blocks(new));
    let old_at: HashMap<Id, usize> = was.iter().enumerate().map(|(i, b)| (b.obj, i)).collect();
    let kept: HashSet<Id> = now.iter().map(|b| b.obj).filter(|o| old_at.contains_key(o)).collect();

    // The most blocks that kept their order; the others in both are the ones that moved.
    let both: Vec<usize> = (0..now.len()).filter(|i| old_at.contains_key(&now[*i].obj)).collect();
    let order: Vec<usize> = both.iter().map(|i| old_at[&now[*i].obj]).collect();
    let still: HashSet<usize> = rising(&order).into_iter().map(|k| both[k]).collect();

    let mut out = Vec::new();
    let mut gap = 0;
    let push = |out: &mut Vec<t::KbChange>, gap: &mut usize, change, b: &Block, parts| {
        out.push(t::KbChange { change, kind: b.kind.clone(), gap: wire_idx(std::mem::take(gap)), parts, obj: Some(wire_id(&b.obj)) });
    };
    let whole = |op, text: &str| if text.is_empty() { Vec::new() } else { vec![part(op, text)] };

    let title = old.map_or("", |o| o.title.as_str());
    if title != new.title {
        out.push(t::KbChange { change: C::Changed, kind: "title".into(), gap: 0, parts: words(title, &new.title), obj: None });
    }
    // Where the old document has been read up to: what went is told where it was.
    let mut read = 0;
    let gone = |out: &mut Vec<t::KbChange>, gap: &mut usize, read: &mut usize, to: usize| {
        for b in &was[(*read).min(to)..to] {
            if !kept.contains(&b.obj) && !b.text.trim().is_empty() {
                push(out, gap, C::Removed, b, whole(P::Removed, &b.text));
            }
        }
        *read = (*read).max(to);
    };
    for (i, b) in now.iter().enumerate() {
        let Some(&at) = old_at.get(&b.obj) else {
            // An empty line is not a change worth telling.
            if !b.text.trim().is_empty() {
                push(&mut out, &mut gap, C::Added, b, whole(P::Added, &b.text));
            }
            continue;
        };
        let before = &was[at];
        if still.contains(&i) {
            gone(&mut out, &mut gap, &mut read, at);
        }
        if before.text != b.text {
            push(&mut out, &mut gap, C::Changed, b, words(&before.text, &b.text));
        } else if !still.contains(&i) || before.parent != b.parent {
            push(&mut out, &mut gap, C::Moved, b, whole(P::Same, &b.text));
        } else if before.kind != b.kind || before.marks != b.marks || before.objects != b.objects {
            push(&mut out, &mut gap, C::Format, b, whole(P::Same, &b.text));
        } else {
            gap += 1;
        }
    }
    gone(&mut out, &mut gap, &mut read, was.len());
    out
}

fn part(op: t::KbChangePart_Op, text: &str) -> t::KbChangePart {
    t::KbChangePart { op, text: text.to_string() }
}

/// A text cut into words, runs of spaces, and single other characters.
fn tokens(s: &str) -> Vec<&str> {
    let class = |c: char| if c.is_alphanumeric() { 0 } else if c.is_whitespace() { 1 } else { 2 };
    let mut out = Vec::new();
    let mut start = 0;
    let mut last = None;
    for (i, c) in s.char_indices() {
        let k = class(c);
        if last.is_some_and(|l| l != k || k == 2) {
            out.push(&s[start..i]);
            start = i;
        }
        last = Some(k);
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

/// Past this many cells, two texts are compared no further: one went, the other came.
const WORDS_MAX: usize = 4_000_000;

/// The words two texts share and do not.
fn words(old: &str, new: &str) -> Vec<t::KbChangePart> {
    use t::KbChangePart_Op as P;
    let (a, b) = (tokens(old), tokens(new));
    let head = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let tail = a[head..].iter().rev().zip(b[head..].iter().rev()).take_while(|(x, y)| x == y).count();
    let (ma, mb) = (&a[head..a.len() - tail], &b[head..b.len() - tail]);
    let mut out: Vec<t::KbChangePart> = Vec::new();
    let mut push = |op: P, text: &str| match out.last_mut() {
        Some(p) if p.op == op => p.text.push_str(text),
        _ => out.push(part(op, text)),
    };
    a[..head].iter().for_each(|w| push(P::Same, w));
    if ma.len().saturating_mul(mb.len()) > WORDS_MAX {
        ma.iter().for_each(|w| push(P::Removed, w));
        mb.iter().for_each(|w| push(P::Added, w));
    } else {
        // The longest run of words in common from each pair of places on.
        let w = mb.len() + 1;
        let mut common = vec![0u32; (ma.len() + 1) * w];
        for i in (0..ma.len()).rev() {
            for j in (0..mb.len()).rev() {
                common[i * w + j] = if ma[i] == mb[j] {
                    common[(i + 1) * w + j + 1] + 1
                } else {
                    common[(i + 1) * w + j].max(common[i * w + j + 1])
                };
            }
        }
        let (mut i, mut j) = (0, 0);
        while i < ma.len() || j < mb.len() {
            if i < ma.len() && j < mb.len() && ma[i] == mb[j] {
                push(P::Same, ma[i]);
                (i, j) = (i + 1, j + 1);
            } else if j == mb.len() || (i < ma.len() && common[(i + 1) * w + j] >= common[i * w + j + 1]) {
                push(P::Removed, ma[i]);
                i += 1;
            } else {
                push(P::Added, mb[j]);
                j += 1;
            }
        }
    }
    a[a.len() - tail..].iter().for_each(|w| push(P::Same, w));
    out
}

#[cfg(test)]
#[path = "version_tests.rs"]
mod tests;
