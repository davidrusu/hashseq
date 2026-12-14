//! The kb editor's composed reads: kb.js's render-pass walks (childNodes2 / allLeaves /
//! openPagesUnder / bodyOf) done hub-side, one response per render. Ported 1:1 from web/kb.js
//! so a Qt peer and the web editor agree on membership, dedup, and conflict surfacing. The
//! gestures that author against these walks live in `kb_edit`. Text positions in what this
//! module answers are UTF-16 code units, the kb editors' unit.

use std::collections::{BTreeMap, HashMap, HashSet};

use hashseq::value::{KIND_KV, KIND_SEQ, TOMBSTONE, Value, object_id};
use hashseq::{HashKv, HashWeb, Id};

use crate::doc::marked_spans;
use crate::error::{HubError, HubResult, wire_id, wire_idx};
use crate::generated::hashweb_module_types::hashweb as t;

type EmbedKind = t::KbEmbed_MapIndexKindPayload_Kind;

/// kb.js CONTAINER_MARK: the Bytes value `[0x1a,0x63,0x74,0x72]`. A layout
/// node whose first atom carries this payload is a container; the rest of
/// its elements are child refs. Pure derivation — no store needed.
pub(crate) fn container_mark_id() -> Id {
    Value::Bytes(vec![0x1a, 0x63, 0x74, 0x72]).value_id()
}

/// kb.js WS_ORIGIN: ASCII "hashweb-kb.workspace.v1" zero-padded to 32
/// bytes. The workspace kv every kb client in a space converges on.
pub(crate) fn ws_origin() -> Id {
    let mut b = [0u8; 32];
    let label = b"hashweb-kb.workspace.v1";
    b[..label.len()].copy_from_slice(label);
    Id(b)
}

pub(crate) fn ws_obj() -> Id {
    object_id(KIND_KV, &ws_origin())
}

/// kb.js childrenListOf: every object implicitly owns an ordered children
/// list — a seq whose ORIGIN is `seqId(parentObj)` (double derivation).
pub(crate) fn children_list_origin(parent_obj: &Id) -> Id {
    object_id(KIND_SEQ, parent_obj)
}

fn kv_placement_live(web: &HashWeb, kv_obj: &Id, atom: &Id) -> Option<bool> {
    let kv = web.kv(kv_obj)?;
    let pl = kv.placement();
    if pl.is_empty() {
        return Some(true);
    }
    let head = pl.chain().first().copied();
    Some(head == Some(*atom) && head != Some(*TOMBSTONE))
}

fn kv_conflicted(web: &HashWeb, kv_obj: &Id) -> bool {
    web.kv(kv_obj).map(|kv| kv.placement().conflicted()).unwrap_or(false)
}

fn seq_conflicted(web: &HashWeb, obj: &Id) -> bool {
    web.seq(obj).map(|s| s.placement().conflicted()).unwrap_or(false)
}

/// String values of a kv key (kb.js stringsOf): MVR-aware, resolve-filtered.
pub(crate) fn strings_of(web: &HashWeb, kv: &HashKv, key: &str) -> Vec<String> {
    let vids = match kv.read(&Value::String(key.to_owned())) {
        hashseq::hashkv::Read::Absent => return Vec::new(),
        hashseq::hashkv::Read::One(v) => vec![v],
        hashseq::hashkv::Read::Conflict(vs) => vs,
    };
    vids.iter()
        .filter_map(|vid| match web.resolve(vid).or_else(|| kv.resolve(vid)) {
            Some(Value::String(s)) => Some(s),
            _ => None,
        })
        .collect()
}

/// Ref-typed values of a kv key (kb.js refsOf): raw ids that resolve to no
/// artifact — links / origins by convention.
fn refs_of(web: &HashWeb, kv: &HashKv, key: &str) -> Vec<Id> {
    let vids = match kv.read(&Value::String(key.to_owned())) {
        hashseq::hashkv::Read::Absent => return Vec::new(),
        hashseq::hashkv::Read::One(v) => vec![v],
        hashseq::hashkv::Read::Conflict(vs) => vs,
    };
    vids.into_iter()
        .filter(|vid| *vid != *TOMBSTONE)
        .filter(|vid| web.resolve(vid).is_none() && kv.resolve(vid).is_none())
        .collect()
}

/// kb.js bodyOf: the page's body seq origin — smallest ref under 'body'
/// (deterministic on conflict; the loser is unrendered, not lost).
pub(crate) fn body_origin_of(web: &HashWeb, page_obj: &Id) -> Option<Id> {
    let kv = web.kv(page_obj)?;
    let mut refs = refs_of(web, kv, "body");
    refs.sort();
    refs.into_iter().next()
}

struct LayoutChild {
    raw_idx: usize,
    origin: Id,
    atom: Id,
    conflicted: bool,
}

/// The freeze-walk substrate (PLACEMENT_SPEC.md "Freeze"): each registered
/// node's EFFECTIVE atom — the first chain entry that actually renders in
/// this page's tree. chain[0] alone is not enough: a placement can name an
/// atom inside a container that was itself deleted (normalize hygiene, or
/// a concurrent-drag freeze landing in a dead wrap), and the walk must
/// fall further down the chain — typically to the retained ghost at the
/// node's old slot — instead of rendering the node nowhere.
///
/// Fixpoint: which atoms are visible depends on which containers render,
/// which depends on effective atoms. Trees are tiny; iterate until stable.
fn effective_atoms(
    web: &HashWeb,
    body_origin: &Id,
) -> HashMap<Id, Id> {
    let mark = container_mark_id();
    let mut eff: HashMap<Id, Id> = Default::default();
    for _pass in 0..6 {
        // Live atoms of every container rendered under the CURRENT eff map.
        let mut atom_ids = HashSet::new();
        let mut rendered = HashSet::new();
        collect_rendered(web, body_origin, body_origin, &eff, &mut rendered, &mut atom_ids);

        let mut next: HashMap<Id, Id> = Default::default();
        // Candidates: every payload seen in a rendered container.
        let mut candidates = HashSet::new();
        for cont in &rendered {
            let obj = object_id(KIND_SEQ, cont);
            let Some(seq) = web.seq(&obj) else { continue };
            for i in 0..seq.len() {
                if let Some(id) = seq.id_at(i) {
                    if let Some(p) = seq.payload_of(&id) {
                        if p != mark {
                            candidates.insert(p);
                        }
                    }
                }
            }
        }
        for origin in candidates {
            let obj = object_id(KIND_SEQ, &origin);
            let Some(seq) = web.seq(&obj) else { continue };
            let reg = seq.placement();
            if reg.is_empty() {
                continue; // legacy rule: presence decides, no register walk
            }
            for (k, entry) in reg.chain().iter().enumerate() {
                if *entry == *TOMBSTONE {
                    if k == 0 {
                        break; // detached by intent: deletion semantics
                    }
                    continue; // skipped: tombstone with history below
                }
                if atom_ids.contains(entry) {
                    next.insert(origin, *entry);
                    break;
                }
                // else: names an atom no rendered container holds — dead
                // ghost hygiene or a foreign home; fall down the chain.
            }
        }
        if next == eff {
            break;
        }
        eff = next;
    }
    eff
}

/// Containers reachable under `eff`, plus the live atom-id set they hold.
fn collect_rendered(
    web: &HashWeb,
    node_origin: &Id,
    body_origin: &Id,
    eff: &HashMap<Id, Id>,
    rendered: &mut HashSet<Id>,
    atom_ids: &mut HashSet<Id>,
) {
    if !rendered.insert(*node_origin) {
        return;
    }
    let obj = object_id(KIND_SEQ, node_origin);
    let Some(seq) = web.seq(&obj) else { return };
    let mark = container_mark_id();
    let mut seen = HashSet::new();
    for i in 0..seq.len() {
        let Some(atom) = seq.id_at(i) else { continue };
        let Some(payload) = seq.payload_of(&atom) else { continue };
        if payload == mark {
            continue;
        }
        atom_ids.insert(atom);
        if seen.contains(&payload) {
            continue;
        }
        let live = child_live_at(web, &payload, &atom, eff);
        if !live {
            continue;
        }
        seen.insert(payload);
        if node_is_container(web, &payload) {
            let child = payload;
            let _ = body_origin;
            collect_rendered(web, &child, body_origin, eff, rendered, atom_ids);
        }
    }
}

/// Membership under an effective-atom map: registered nodes render only at
/// their effective atom; legacy nodes by presence.
fn child_live_at(
    web: &HashWeb,
    origin: &Id,
    atom: &Id,
    eff: &HashMap<Id, Id>,
) -> bool {
    let obj = object_id(KIND_SEQ, origin);
    let Some(seq) = web.seq(&obj) else {
        // Never opened: no ops heard yet — legacy-present.
        return true;
    };
    if seq.placement().is_empty() {
        return true; // legacy presence rule
    }
    eff.get(origin) == Some(atom)
}

/// kb.js childNodes2: child node refs of a layout node (or the body),
/// membership-filtered — registered children only at their EFFECTIVE atom
/// (the freeze-walk result), legacy children by presence, deduped, ghosts
/// invisible. `is_body` skips the container-mark offset.
fn layout_children_eff(
    web: &HashWeb,
    node_origin: &Id,
    is_body: bool,
    eff: &HashMap<Id, Id>,
) -> Vec<LayoutChild> {
    let obj = object_id(KIND_SEQ, node_origin);
    let Some(seq) = web.seq(&obj) else {
        return Vec::new();
    };
    let mark = container_mark_id();
    let off = if is_body || !node_is_container(web, node_origin) { 0 } else { 1 };
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for i in off..seq.len() {
        let Some(atom) = seq.id_at(i) else { continue };
        let Some(payload) = seq.payload_of(&atom) else { continue };
        if payload == mark || seen.contains(&payload) {
            continue;
        }
        if !child_live_at(web, &payload, &atom, eff) {
            continue;
        }
        seen.insert(payload);
        out.push(LayoutChild {
            raw_idx: i,
            origin: payload,
            atom,
            conflicted: seq_conflicted(web, &object_id(KIND_SEQ, &payload)),
        });
    }
    out
}

pub(crate) fn node_is_container(web: &HashWeb, origin: &Id) -> bool {
    let obj = object_id(KIND_SEQ, origin);
    let Some(seq) = web.seq(&obj) else {
        return false;
    };
    !seq.is_empty()
        && seq
            .id_at(0)
            .and_then(|id| seq.payload_of(&id))
            .map(|p| p == container_mark_id())
            .unwrap_or(false)
}

/// kb.js allLeaves, with render context: every leaf block of the layout
/// tree under `body_origin` in document order, deduped across the WHOLE
/// tree. Emits (leaf, parent_origin, depth).
fn all_leaves(
    web: &HashWeb,
    node_origin: &Id,
    body_origin: &Id,
    depth: usize,
    eff: &HashMap<Id, Id>,
    seen: &mut HashSet<Id>,
    out: &mut Vec<(LayoutChild, Id, usize)>,
) {
    for c in layout_children_eff(web, node_origin, node_origin == body_origin, eff) {
        if seen.contains(&c.origin) {
            continue;
        }
        seen.insert(c.origin);
        if node_is_container(web, &c.origin) {
            let child_origin = c.origin;
            all_leaves(web, &child_origin, body_origin, depth + 1, eff, seen, out);
        } else {
            out.push((c, *node_origin, depth));
        }
    }
}

/// kb.js sniffImage: magic-number probe of decoded artifact bytes.
pub(crate) fn sniff_image(b: &[u8]) -> Option<&'static str> {
    if b.len() < 12 {
        return None;
    }
    if b[0] == 0x89 && b[1] == 0x50 {
        return Some("image/png");
    }
    if b[0] == 0xff && b[1] == 0xd8 {
        return Some("image/jpeg");
    }
    if b[0] == 0x47 && b[1] == 0x49 {
        return Some("image/gif");
    }
    if b[8] == 0x57 && b[9] == 0x45 && b[10] == 0x42 && b[11] == 0x50 {
        return Some("image/webp");
    }
    None
}

/// kb.js objTableNode's read: rows of cells, each cell a text seq. `table_origin` is the embed
/// payload (the table seq's origin).
fn table_rows(web: &HashWeb, table_origin: &Id) -> Vec<Vec<t::KbCell>> {
    let table_obj = object_id(KIND_SEQ, table_origin);
    let Some(table) = web.seq(&table_obj) else {
        return Vec::new();
    };
    let payloads = |seq: &hashseq::HashSeq| -> Vec<Id> {
        (0..seq.len())
            .filter_map(|i| seq.id_at(i).and_then(|id| seq.payload_of(&id)))
            .collect()
    };
    payloads(table)
        .into_iter()
        .filter_map(|row_origin| web.seq(&object_id(KIND_SEQ, &row_origin)))
        .map(|row| {
            payloads(row)
                .into_iter()
                .map(|cell_origin| {
                    let cell_obj = object_id(KIND_SEQ, &cell_origin);
                    t::KbCell { obj: wire_id(&cell_obj), text: text_of(web, &cell_obj) }
                })
                .collect()
        })
        .collect()
}

fn text_of(web: &HashWeb, obj: &Id) -> String {
    web.seq(obj).map(|s| s.iter().collect()).unwrap_or_default()
}

/// kb.js renderEmbed's classification, hub-side, with what each face renders: a page link (a
/// known kv object id) with its title, a table (a non-empty seq at the derived id; an empty one
/// there is #13 debris) with its rows, an image, an inert chip, or pending: an unresolved value
/// stays a placeholder until its artifact arrives, since structural probes during that window
/// lie (kb #13).
fn embed(web: &HashWeb, index: usize, payload: Id) -> t::KbEmbed {
    let index = wire_idx(index);
    if let Some(kv) = web.kv(&payload) {
        let title = strings_of(web, kv, "title")
            .into_iter()
            .next()
            .unwrap_or_else(|| "Untitled".into());
        return t::KbEmbed::Page(t::KbEmbed_Page { index, payload: wire_id(&payload), title });
    }
    let table_obj = object_id(KIND_SEQ, &payload);
    if web.seq(&table_obj).is_some_and(|s| !s.is_empty()) {
        return t::KbEmbed::Table(t::KbEmbed_Table {
            index,
            payload: wire_id(&payload),
            rows: table_rows(web, &payload),
        });
    }
    let kind = match web.resolve(&payload) {
        Some(Value::Bytes(b)) if sniff_image(&b).is_some() => EmbedKind::Image,
        Some(_) => EmbedKind::Chip,
        None => EmbedKind::Pending,
    };
    t::KbEmbed::MapIndexKindPayload(t::KbEmbed_MapIndexKindPayload {
        index,
        payload: wire_id(&payload),
        kind,
    })
}

/// The embedded atoms of a block, by UTF-16 position.
fn embeds_of(web: &HashWeb, obj: &Id) -> Vec<t::KbEmbed> {
    let Some(seq) = web.seq(obj) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut at16 = 0;
    for (i, c) in seq.iter().enumerate() {
        if let Some(payload) = seq.id_at(i).and_then(|id| seq.payload_of(&id)) {
            out.push(embed(web, at16, payload));
        }
        at16 += c.len_utf16();
    }
    out
}

fn block(c: &LayoutChild, parent_origin: &Id, depth: usize) -> t::KbBlock {
    t::KbBlock {
        origin: wire_id(&c.origin),
        obj: wire_id(&object_id(KIND_SEQ, &c.origin)),
        atom: wire_id(&c.atom),
        parent_origin: wire_id(parent_origin),
        parent_obj: wire_id(&object_id(KIND_SEQ, parent_origin)),
        raw_idx: wire_idx(c.raw_idx),
        depth: wire_idx(depth),
        conflicted: c.conflicted,
    }
}

/// What every render face needs of a text block.
fn leaf(
    web: &HashWeb,
    kv: &HashKv,
    c: &LayoutChild,
    parent_origin: &Id,
    depth: usize,
    number: u32,
) -> t::KbLeaf {
    let obj = object_id(KIND_SEQ, &c.origin);
    t::KbLeaf {
        block: block(c, parent_origin, depth),
        kind: leaf_kind(web, kv, &c.origin),
        number,
        text: text_of(web, &obj),
        spans: web.seq(&obj).map(|s| marked_spans(web, s)).unwrap_or_default(),
        embeds: embeds_of(web, &obj),
    }
}

fn leaf_kind(web: &HashWeb, kv: &HashKv, origin: &Id) -> String {
    strings_of(web, kv, &format!("blockKind:{}", hex::encode(origin.0)))
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// kb.js renderNodeInto: the layout subtree under `node_origin`. Numbered-list ordinals count
/// consecutive numbered siblings within one container (kb renumberLists: any other block or
/// boundary resets).
fn layout_tree(
    web: &HashWeb,
    kv: &HashKv,
    node_origin: &Id,
    body_origin: &Id,
    depth: usize,
    eff: &HashMap<Id, Id>,
    seen: &mut HashSet<Id>,
) -> Vec<t::KbNode> {
    let mut out = Vec::new();
    let mut number = 0u32;
    for c in layout_children_eff(web, node_origin, node_origin == body_origin, eff) {
        if !seen.insert(c.origin) {
            continue;
        }
        if node_is_container(web, &c.origin) {
            number = 0;
            let children = layout_tree(web, kv, &c.origin, body_origin, depth + 1, eff, seen);
            out.push(t::KbNode::MapChildrenContainer(t::KbNode_MapChildrenContainer {
                container: block(&c, node_origin, depth),
                children,
            }));
        } else {
            number = if leaf_kind(web, kv, &c.origin) == "number" { number + 1 } else { 0 };
            out.push(t::KbNode::MapLeaf(t::KbNode_MapLeaf {
                leaf: leaf(web, kv, &c, node_origin, depth, number),
            }));
        }
    }
    out
}

/// One page's render state: its title (all of them on a conflict), its body ids, the flattened
/// leaves (the structural ops' anchors) and the nested layout tree.
pub(crate) fn page_blocks(web: &HashWeb, page_obj: &Id) -> HubResult<t::KbPageRender> {
    let kv = web.kv(page_obj).ok_or_else(|| HubError::not_found("no such page"))?;
    let titles = strings_of(web, kv, "title");
    let body_origin = body_origin_of(web, page_obj);

    let mut leaves = Vec::new();
    let mut tree = Vec::new();
    if let Some(body_origin) = body_origin {
        let eff = effective_atoms(web, &body_origin);
        let mut flat = Vec::new();
        all_leaves(web, &body_origin, &body_origin, 0, &eff, &mut HashSet::new(), &mut flat);
        leaves = flat
            .iter()
            .map(|(c, parent_origin, depth)| leaf(web, kv, c, parent_origin, *depth, 0))
            .collect();
        tree = layout_tree(web, kv, &body_origin, &body_origin, 1, &eff, &mut HashSet::new());
    }

    Ok(t::KbPageRender {
        title: titles.first().cloned().unwrap_or_else(|| "Untitled".into()),
        title_conflict: if titles.len() > 1 { titles } else { Vec::new() },
        body_origin: body_origin.map(|o| wire_id(&o)),
        body_obj: body_origin.map(|o| wire_id(&object_id(KIND_SEQ, &o))),
        leaves,
        tree,
    })
}

/// A comment fragment: a contiguous run of one thread's mark within a block, in chars and in
/// UTF-16 code units.
struct Frag {
    obj: Id,
    start: usize,
    end: usize,
    start16: usize,
    end16: usize,
    quote: String,
}

/// kb.js collectComments, hub-side: every `comment:<tag>` mark across the page's blocks,
/// coalesced into contiguous fragments, by thread tag.
fn comment_frags(web: &HashWeb, page_obj: &Id) -> HubResult<BTreeMap<Id, Vec<Frag>>> {
    if web.kv(page_obj).is_none() {
        return Err(HubError::not_found("no such page"));
    }
    let mut by_tag: BTreeMap<Id, Vec<Frag>> = BTreeMap::new();
    let Some(body_origin) = body_origin_of(web, page_obj) else {
        return Ok(by_tag);
    };
    let eff = effective_atoms(web, &body_origin);
    let mut flat = Vec::new();
    all_leaves(web, &body_origin, &body_origin, 0, &eff, &mut HashSet::new(), &mut flat);

    for (c, _, _) in &flat {
        let obj = object_id(KIND_SEQ, &c.origin);
        let Some(seq) = web.seq(&obj) else { continue };
        let (mut pos, mut pos16) = (0usize, 0usize);
        for (text, set) in seq.marked_spans().iter() {
            let (n, n16) = (text.chars().count(), text.encode_utf16().count());
            for (kind_id, lives) in set.iter() {
                if !lives.iter().any(|(_, v)| *v != *TOMBSTONE) {
                    continue; // fully unmarked
                }
                let Some(Value::String(kind)) = web.resolve(kind_id) else { continue };
                let Some(tag) = kind.strip_prefix("comment:").and_then(parse_tag) else {
                    continue; // not a thread-tagged comment
                };
                let frags = by_tag.entry(tag).or_default();
                match frags.last_mut() {
                    Some(last) if last.obj == obj && last.end == pos => {
                        last.quote.push_str(text);
                        last.end = pos + n;
                        last.end16 = pos16 + n16;
                    }
                    _ => frags.push(Frag {
                        obj,
                        start: pos,
                        end: pos + n,
                        start16: pos16,
                        end16: pos16 + n16,
                        quote: text.clone(),
                    }),
                }
            }
            pos += n;
            pos16 += n16;
        }
    }
    Ok(by_tag)
}

/// Splits a thread line's author from its text (see `kb_edit::reply_comment`).
pub(crate) const AUTHOR_SEP: char = '\u{1F}';

/// A thread line as a message: `<author> U+001F <text>`, or unattributed text.
pub(crate) fn message_of(line: &str) -> t::KbMessage {
    match line.split_once(AUTHOR_SEP) {
        Some((author, text)) => t::KbMessage { author: author.to_string(), text: text.to_string() },
        None => t::KbMessage { author: String::new(), text: line.to_string() },
    }
}

/// The page's comment threads, with each thread's messages (the tag is the thread seq's
/// origin; messages are its non-empty lines).
pub(crate) fn comments(web: &HashWeb, page_obj: &Id) -> HubResult<Vec<t::KbThread>> {
    Ok(comment_frags(web, page_obj)?
        .into_iter()
        .map(|(tag, frags)| {
            let thread_obj = object_id(KIND_SEQ, &tag);
            t::KbThread {
                tag: wire_id(&tag),
                thread_obj: wire_id(&thread_obj),
                fragments: frags
                    .into_iter()
                    .map(|f| t::KbFragment {
                        obj: wire_id(&f.obj),
                        start: wire_idx(f.start16),
                        end: wire_idx(f.end16),
                        quote: f.quote,
                    })
                    .collect(),
                messages: text_of(web, &thread_obj)
                    .split('\n')
                    .filter(|l| !l.is_empty())
                    .map(message_of)
                    .collect(),
            }
        })
        .collect())
}

/// Thread `tag`'s fragments on the page as (block, start, end) in chars: what resolving it
/// unmarks.
pub(crate) fn comment_ranges(web: &HashWeb, page_obj: &Id, tag: &Id) -> HubResult<Vec<(Id, usize, usize)>> {
    Ok(comment_frags(web, page_obj)?
        .remove(tag)
        .unwrap_or_default()
        .into_iter()
        .map(|f| (f.obj, f.start, f.end))
        .collect())
}

/// A thread tag: 64 hex digits.
pub(crate) fn parse_tag(tag: &str) -> Option<Id> {
    let raw: [u8; 32] = hex::decode(tag).ok()?.try_into().ok()?;
    Some(Id(raw))
}

struct PageChild {
    raw_idx: usize,
    origin: Id,
    atom: Id,
    list_obj: Id,
    conflicted: bool,
}

/// kb.js childrenOf: the child pages of a parent object, membership-filtered like the layout
/// tree but against each page kv's placement register.
fn page_children(web: &HashWeb, parent_obj: &Id) -> Vec<PageChild> {
    let list_obj = object_id(KIND_SEQ, &children_list_origin(parent_obj));
    let Some(seq) = web.seq(&list_obj) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for i in 0..seq.len() {
        let Some(atom) = seq.id_at(i) else { continue };
        let Some(origin) = seq.payload_of(&atom) else { continue };
        if seen.contains(&origin) {
            continue;
        }
        let page_obj = object_id(KIND_KV, &origin);
        if !kv_placement_live(web, &page_obj, &atom).unwrap_or(true) {
            continue;
        }
        seen.insert(origin);
        out.push(PageChild {
            raw_idx: i,
            origin,
            atom,
            list_obj,
            conflicted: kv_conflicted(web, &page_obj),
        });
    }
    out
}

/// kb.js openPagesUnder and the orphan scan, flattened pre-order: the workspace's page tree,
/// then every registered page the walk never reached (a cycle, a conflict without agreement, a
/// stale delete), so none silently vanishes. Unregistered (legacy-unreachable) pages stay out.
pub(crate) fn page_tree(web: &HashWeb) -> Vec<t::KbPage> {
    let ws = ws_obj();
    let mut out = Vec::new();
    let mut visited = HashSet::new();
    walk_pages(web, &ws, 0, &mut visited, &mut out, false);

    let mut kvs: Vec<(Id, Id)> = web
        .objects()
        .filter_map(|obj| web.kv(obj).map(|kv| (*obj, kv.origin())))
        .collect();
    kvs.sort();
    for (obj, origin) in kvs {
        if obj == ws || visited.contains(&obj) {
            continue;
        }
        let Some(kv) = web.kv(&obj) else { continue };
        let titles = strings_of(web, kv, "title");
        if titles.is_empty() {
            continue; // not a page
        }
        let pl = kv.placement();
        if pl.is_empty() || pl.chain().first() == Some(&*TOMBSTONE) {
            continue; // legacy-dead or deleted
        }
        visited.insert(obj);
        out.push(page_entry(&obj, &origin, titles, None, 0, true, None));
        walk_pages(web, &obj, 1, &mut visited, &mut out, true);
    }
    out
}

fn walk_pages(
    web: &HashWeb,
    parent_obj: &Id,
    depth: usize,
    visited: &mut HashSet<Id>,
    out: &mut Vec<t::KbPage>,
    orphan: bool,
) {
    for c in page_children(web, parent_obj) {
        let page_obj = object_id(KIND_KV, &c.origin);
        if !visited.insert(page_obj) {
            continue; // duplicate atom, or a cycle
        }
        let titles = web.kv(&page_obj).map(|kv| strings_of(web, kv, "title")).unwrap_or_default();
        out.push(page_entry(&page_obj, &c.origin, titles, Some(*parent_obj), depth, orphan, Some(&c)));
        walk_pages(web, &page_obj, depth + 1, visited, out, orphan);
    }
}

fn page_entry(
    obj: &Id,
    origin: &Id,
    titles: Vec<String>,
    parent: Option<Id>,
    depth: usize,
    orphan: bool,
    child: Option<&PageChild>,
) -> t::KbPage {
    t::KbPage {
        obj: wire_id(obj),
        origin: wire_id(origin),
        title: titles.first().cloned().unwrap_or_else(|| "Untitled".into()),
        title_conflict: if titles.len() > 1 { titles } else { Vec::new() },
        parent: parent.map(|p| wire_id(&p)),
        depth: wire_idx(depth),
        orphan,
        conflicted: child.is_some_and(|c| c.conflicted),
        atom: child.map(|c| wire_id(&c.atom)),
        list_obj: child.map(|c| wire_id(&c.list_obj)),
        raw_idx: child.map(|c| wire_idx(c.raw_idx)),
    }
}
