//! The kb editor's composed reads: kb.js's render-pass walks (childNodes2 / allLeaves /
//! openPagesUnder / bodyOf) done hub-side, one response per render. Ported 1:1 from web/kb.js
//! so a Qt peer and the web editor agree on membership, dedup, and conflict surfacing. The
//! gestures that author against these walks live in `kb_edit`. Text positions in what this
//! module answers are UTF-16 code units, the kb editors' unit.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use hashseq::value::{KIND_KV, KIND_SEQ, TOMBSTONE, Value, object_id};
use hashseq::{HashKv, HashWeb, Id};

use crate::doc::marked_spans;
use crate::error::{HubError, HubResult, wire_id, wire_idx};
use crate::generated::nool_module_types::nool as t;
use crate::version::Shown as AsOf;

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
            Some(Value::String(s)) => Some(wire_text(s)),
            _ => None,
        })
        .collect()
}

/// The wire's text has no NUL: one from a peer would fail every read of the page it is on.
pub(crate) fn wire_text(s: String) -> String {
    if s.contains('\0') { s.replace('\0', "\u{FFFD}") } else { s }
}

fn wire_char(c: char) -> char {
    if c == '\0' { '\u{FFFD}' } else { c }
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

/// A block or container where a page shows it.
struct Shown {
    raw_idx: usize,
    origin: Id,
    /// The slot it is shown at, in `parent`: its own, or that of the container it is alone in.
    atom: Id,
    parent: Id,
    depth: usize,
    conflicted: bool,
    /// Some for containers.
    children: Option<Vec<Shown>>,
}

/// Containers nested deeper than this are not read: gestures nest a handful, and a peer's ops can
/// nest enough to overflow the stack.
const LAYOUT_DEPTH: usize = 64;

/// The slot each block and container of a page is at (PLACEMENT_SPEC.md "Freeze").
///
/// Each has its register's choices, newest first; one whose newest is in a loop (two people drag
/// two rows into each other), or in a container that is itself nowhere, takes its next. In a loop
/// only one gives way, the smallest that can, so every replica breaks it alike and the other
/// drag stands. Choices are only ever passed over, never returned to, so this ends.
fn slots(web: &HashWeb, body: &Id) -> HashMap<Id, Id> {
    let mark = container_mark_id();
    let mut home: HashMap<Id, Id> = HashMap::new(); // slot -> the container it is in
    let mut found: BTreeMap<Id, Vec<Id>> = BTreeMap::new(); // -> the slots holding it
    let mut opened = HashSet::from([*body]);
    let mut queue = VecDeque::from([*body]);
    while let Some(container) = queue.pop_front() {
        let Some(seq) = web.seq(&object_id(KIND_SEQ, &container)) else { continue };
        for i in 0..seq.len() {
            let Some(atom) = seq.id_at(i) else { continue };
            let Some(origin) = seq.payload_of(&atom).filter(|p| *p != mark && p != body) else { continue };
            home.insert(atom, container);
            found.entry(origin).or_default().push(atom);
            if !opened.contains(&origin) && node_is_container(web, &origin) {
                opened.insert(origin);
                queue.push_back(origin);
            }
        }
    }

    let mut choices: BTreeMap<Id, VecDeque<Id>> = found
        .into_iter()
        .map(|(origin, held)| (origin, choices_of(web, &origin, held, &home)))
        .collect();
    loop {
        // In a container that is nowhere: on to the next choice.
        loop {
            let nowhere: Vec<Id> = choices
                .iter()
                .filter(|(_, c)| {
                    let at = c.front().map(|slot| home[slot]);
                    at.is_some_and(|at| at != *body && choices[&at].is_empty())
                })
                .map(|(origin, _)| *origin)
                .collect();
            if nowhere.is_empty() {
                break;
            }
            for origin in nowhere {
                choices.get_mut(&origin).expect("listed").pop_front();
            }
        }
        // What is left out now is in a loop, or below one.
        let mut done: HashSet<Id> = HashSet::from([*body]);
        let mut gives_way = Vec::new();
        for start in &opened {
            let mut path = Vec::new();
            let mut at = *start;
            while done.insert(at) {
                path.push(at);
                let Some(slot) = choices[&at].front() else { break };
                at = home[slot];
            }
            if let Some(i) = path.iter().position(|p| *p == at).filter(|_| !choices.get(&at).is_none_or(|c| c.is_empty())) {
                let ring = &path[i..];
                let last_choice = |o: &Id| choices[o].len() < 2;
                gives_way.extend(ring.iter().min_by_key(|o| (last_choice(o), **o)));
            }
        }
        if gives_way.is_empty() {
            break;
        }
        for origin in gives_way {
            choices.get_mut(&origin).expect("a container").pop_front();
        }
    }
    choices.into_iter().filter_map(|(origin, c)| Some((origin, *c.front()?))).collect()
}

/// The slots a block may be at, best first; none when it is deleted. `held` are those holding it.
fn choices_of(web: &HashWeb, origin: &Id, held: Vec<Id>, home: &HashMap<Id, Id>) -> VecDeque<Id> {
    // Never opened, or never placed: where it is, it is.
    let Some(seq) = web.seq(&object_id(KIND_SEQ, origin)) else { return held.into() };
    if seq.placement().is_empty() {
        return held.into();
    }
    let mut chain = seq.placement().chain().into_iter().filter(|slot| *slot != *TOMBSTONE);
    if deleted(seq) {
        // Deleting a block takes its text away. Text there now came from someone who had not
        // seen that, so the block is back where it was, with that text.
        if seq.is_empty() || node_is_container(web, origin) {
            return VecDeque::new();
        }
        return chain.next().filter(|slot| home.contains_key(slot)).into_iter().collect();
    }
    chain.filter(|slot| home.contains_key(slot)).collect()
}

/// Whether a block's last word on its place is that it has none.
pub(crate) fn deleted(seq: &hashseq::HashSeq) -> bool {
    let place = seq.placement();
    !place.is_empty() && place.heads().iter().all(|h| place.entry(h).is_some_and(|e| e.placed_at == *TOMBSTONE))
}

/// The page's layout as shown. Containers are never undone: one with nothing in it is not
/// shown, and one block alone in a container is shown in its place. So what a peer adds to a
/// row while it empties is still somewhere.
fn layout(web: &HashWeb, body: &Id) -> Vec<Shown> {
    shown(web, body, 1, &slots(web, body), &mut HashSet::new())
}

fn shown(web: &HashWeb, node: &Id, depth: usize, slots: &HashMap<Id, Id>, seen: &mut HashSet<Id>) -> Vec<Shown> {
    let mut out = Vec::new();
    if depth > LAYOUT_DEPTH + 1 {
        return out; // the body is depth 1 here
    }
    let Some(seq) = web.seq(&object_id(KIND_SEQ, node)) else { return out };
    for raw_idx in 0..seq.len() {
        let Some(atom) = seq.id_at(raw_idx) else { continue };
        let Some(origin) = seq.payload_of(&atom) else { continue };
        if slots.get(&origin) != Some(&atom) || !seen.insert(origin) {
            continue;
        }
        let here = Shown {
            raw_idx,
            origin,
            atom,
            parent: *node,
            depth,
            conflicted: seq_conflicted(web, &object_id(KIND_SEQ, &origin)),
            children: None,
        };
        if !node_is_container(web, &origin) {
            out.push(here);
            continue;
        }
        let mut children = shown(web, &origin, depth + 1, slots, seen);
        match children.as_slice() {
            [] => {}
            [one] if one.children.is_none() => {
                let one = children.remove(0);
                out.push(Shown { origin: one.origin, conflicted: one.conflicted, ..here });
            }
            _ => out.push(Shown { children: Some(children), ..here }),
        }
    }
    out
}

/// The blocks of a layout, in document order.
fn leaves_of(tree: &[Shown]) -> Vec<&Shown> {
    let mut out = Vec::new();
    for n in tree {
        match &n.children {
            Some(children) => out.extend(leaves_of(children)),
            None => out.push(n),
        }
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
/// A table's cells, by origin, row by row: every row as wide as the first.
///
/// A column added since tables had columns has an id, and its cell in a row is derived from the
/// two (`cell_origin`): columns added at once by two people are in the first row's order in every
/// row, and a row added while a column was has its cell, too. Older cells go by their order.
pub(crate) fn table_cells(web: &HashWeb, table_origin: &Id) -> Vec<Vec<Id>> {
    let payloads = |origin: &Id| -> Vec<Id> {
        let Some(seq) = web.seq(&object_id(KIND_SEQ, origin)) else { return Vec::new() };
        (0..seq.len()).filter_map(|i| seq.id_at(i).and_then(|id| seq.payload_of(&id))).collect()
    };
    let rows = payloads(table_origin);
    let Some(first) = rows.first() else { return Vec::new() };
    let columns: Vec<Option<[u8; 16]>> = payloads(first).iter().map(|c| column_of(c, first)).collect();
    rows.iter()
        .map(|row| {
            let mut plain = payloads(row).into_iter().filter(|c| column_of(c, row).is_none());
            columns
                .iter()
                .enumerate()
                .map(|(i, column)| match column {
                    Some(column) => cell_origin(column, row),
                    // A cell short: one derived from its place, the same everywhere.
                    None => plain.next().unwrap_or_else(|| cell_origin(&(i as u128).to_le_bytes(), row)),
                })
                .collect()
        })
        .collect()
}

/// The cell of `column` in `row`.
pub(crate) fn cell_origin(column: &[u8; 16], row: &Id) -> Id {
    let mut origin = [0; 32];
    origin[..16].copy_from_slice(column);
    origin[16..].copy_from_slice(&row.0[..16]);
    let tag = object_id(KIND_SEQ, &Id(origin));
    origin[16..].copy_from_slice(&tag.0[..16]);
    Id(origin)
}

/// The column a cell of `row` names, if it names one.
pub(crate) fn column_of(cell: &Id, row: &Id) -> Option<[u8; 16]> {
    let column = cell.0[..16].try_into().expect("16 of 32");
    (cell_origin(&column, row) == *cell).then_some(column)
}

fn table_rows(web: &HashWeb, table_origin: &Id) -> Vec<Vec<t::KbCell>> {
    let cell = |origin: Id| {
        let obj = object_id(KIND_SEQ, &origin);
        t::KbCell { obj: wire_id(&obj), text: text_of(web, &obj), rev: 0 }
    };
    table_cells(web, table_origin).into_iter().map(|row| row.into_iter().map(cell).collect()).collect()
}

fn text_of(web: &HashWeb, obj: &Id) -> String {
    web.seq(obj).map(|s| s.iter().map(wire_char).collect()).unwrap_or_default()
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
            .unwrap_or_default();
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

fn block(c: &Shown) -> t::KbBlock {
    t::KbBlock {
        origin: wire_id(&c.origin),
        obj: wire_id(&object_id(KIND_SEQ, &c.origin)),
        atom: wire_id(&c.atom),
        parent_origin: wire_id(&c.parent),
        parent_obj: wire_id(&object_id(KIND_SEQ, &c.parent)),
        raw_idx: wire_idx(c.raw_idx),
        depth: wire_idx(c.depth),
        conflicted: c.conflicted,
    }
}

/// What every render face needs of a text block.
fn leaf(
    web: &HashWeb,
    kv: &HashKv,
    c: &Shown,
    number: u32,
) -> t::KbLeaf {
    let obj = object_id(KIND_SEQ, &c.origin);
    t::KbLeaf {
        block: block(c),
        kind: leaf_kind(web, kv, &c.origin),
        number,
        text: text_of(web, &obj),
        spans: web.seq(&obj).map(|s| marked_spans(web, s)).unwrap_or_default(),
        embeds: embeds_of(web, &obj),
        rev: 0, // `kb_edit::number_versions`, for a view
    }
}

fn leaf_kind(web: &HashWeb, kv: &HashKv, origin: &Id) -> String {
    strings_of(web, kv, &format!("blockKind:{}", hex::encode(origin.0)))
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// A list item's kind: `bullet` or `number`, then `:<level>` when nested (the top level is 0)
/// and `@<n>` when its number is given, for a list that carries on after something else.
pub(crate) struct ListKind {
    pub numbered: bool,
    pub level: usize,
    pub start: Option<u32>,
}

/// The deepest level a list item can sit at; kinds come from peers.
const LIST_LEVELS: usize = 8;

pub(crate) fn list_kind(kind: &str) -> Option<ListKind> {
    let (kind, start) = match kind.split_once('@') {
        Some((k, n)) => (k, Some(n.parse().ok()?)),
        None => (kind, None),
    };
    let (base, level) = match kind.split_once(':') {
        Some((b, l)) => (b, l.parse::<usize>().ok()?.min(LIST_LEVELS - 1)),
        None => (kind, 0),
    };
    let numbered = match base {
        "bullet" => false,
        "number" => true,
        _ => return None,
    };
    Some(ListKind { numbered, level, start })
}

/// A heading's level, 1 to 3, by its "# " to "### " prefix; 0 for other text.
pub(crate) fn heading_level(text: &str) -> usize {
    let n = text.bytes().take_while(|b| *b == b'#').count();
    if (1..=3).contains(&n) && text[n..].starts_with(' ') { n } else { 0 }
}

/// Numbers the items of one container's lists: consecutive numbered siblings count up, per
/// level. Any other block ends every list, a bullet those at its level and deeper.
#[derive(Default)]
struct Ordinals([u32; LIST_LEVELS]);

impl Ordinals {
    /// The number of the next sibling, by its kind; 0 when it has none.
    fn next(&mut self, kind: &str) -> u32 {
        let Some(item) = list_kind(kind) else {
            self.0.fill(0);
            return 0;
        };
        self.0[item.level + 1..].fill(0);
        let at = &mut self.0[item.level];
        *at = match (item.numbered, item.start) {
            (false, _) => 0,
            (true, Some(n)) => n,
            (true, None) => at.saturating_add(1),
        };
        *at
    }
}

/// kb.js renderNodeInto: the layout subtree under `node_origin`.
fn wire_tree(web: &HashWeb, kv: &HashKv, tree: &[Shown]) -> Vec<t::KbNode> {
    let mut ordinals = Ordinals::default();
    tree.iter()
        .map(|c| match &c.children {
            Some(children) => {
                ordinals = Ordinals::default();
                t::KbNode::MapChildrenContainer(t::KbNode_MapChildrenContainer {
                    container: block(c),
                    children: wire_tree(web, kv, children),
                })
            }
            None => {
                let number = ordinals.next(&leaf_kind(web, kv, &c.origin));
                t::KbNode::MapLeaf(t::KbNode_MapLeaf { leaf: leaf(web, kv, c, number) })
            }
        })
        .collect()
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
        let shown = layout(web, &body_origin);
        leaves = leaves_of(&shown).into_iter().map(|c| leaf(web, kv, c, 0)).collect();
        tree = wire_tree(web, kv, &shown);
    }

    Ok(t::KbPageRender {
        title: titles.first().cloned().unwrap_or_default(),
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
    let tree = body_origin_of(web, page_obj).map(|body| layout(web, &body)).unwrap_or_default();
    Ok(frags_in(web, &leaves_of(&tree)))
}

/// Every thread's fragments across `flat`'s blocks, by tag.
fn frags_in(web: &HashWeb, flat: &[&Shown]) -> BTreeMap<Id, Vec<Frag>> {
    let mut by_tag: BTreeMap<Id, Vec<Frag>> = BTreeMap::new();
    for c in flat {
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
                        last.quote.push_str(&wire_text(text.clone()));
                        last.end = pos + n;
                        last.end16 = pos16 + n16;
                    }
                    _ => frags.push(Frag {
                        obj,
                        start: pos,
                        end: pos + n,
                        start16: pos16,
                        end16: pos16 + n16,
                        quote: wire_text(text.clone()),
                    }),
                }
            }
            pos += n;
            pos16 += n16;
        }
    }
    by_tag
}

/// Splits a thread line's parts (see `kb_edit::reply_comment`).
pub(crate) const AUTHOR_SEP: char = '\u{1F}';

/// A thread line as a message: `<lead> U+001F <author> U+001F <text>`; before leads,
/// `<author> U+001F <text>`, or unattributed text.
pub(crate) fn message_of(line: &str) -> t::KbMessage {
    let mut parts = line.rsplitn(3, AUTHOR_SEP);
    let text = parts.next().unwrap_or_default().to_string();
    t::KbMessage { author: parts.next().unwrap_or_default().to_string(), text }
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

/// A page-tree node as the walk renders it.
pub(crate) struct TreeNode {
    pub obj: Id,
    pub origin: Id,
    pub titles: Vec<String>,
    /// Where it renders: the object whose children list holds it; none for an unplaced root.
    pub parent: Option<Id>,
    /// Where its placement claims it, whether or not that renders: `parent`, or for a looped
    /// node the loop member it claims. What a move must not create a loop through.
    pub claimed: Option<Id>,
    pub depth: usize,
    pub orphan: bool,
    pub looped: bool,
    pub conflicted: bool,
    child: Option<PageChild>,
}

impl TreeNode {
    pub(crate) fn title(&self) -> String {
        self.titles.first().cloned().unwrap_or_default()
    }
}

/// kb.js openPagesUnder and the orphan scan, flattened pre-order: the workspace's page tree,
/// then every registered page the walk never reached (a loop, a conflict without agreement, a
/// stale delete), so none silently vanishes. Unregistered (legacy-unreachable) pages stay out.
///
/// The unreached pages are placed by PLACEMENT_SPEC.md "Cycles — D4": their claimed parents
/// (each rendered placement's home) form a graph in which every node has at most one parent,
/// so its cyclic components are simple loops. Every loop member is detached to a root of its
/// own (`looped`); every other unreached page renders under its claimed parent, and one with
/// no claimed parent among them is a root.
pub(crate) fn tree_walk(web: &HashWeb) -> Vec<TreeNode> {
    let ws = ws_obj();
    let mut out = Vec::new();
    let mut visited = HashSet::from([ws]); // the root sits on no board, whatever a peer links
    let none = HashSet::new();
    walk_pages(web, &ws, 0, &mut visited, &mut out, false, &none);

    let mut kvs: Vec<(Id, Id)> = web
        .objects()
        .filter_map(|obj| web.kv(obj).map(|kv| (*obj, kv.origin())))
        .collect();
    kvs.sort();
    let mut unreached: Vec<(Id, Id, Vec<String>)> = Vec::new();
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
        unreached.push((obj, origin, titles));
    }

    // Claimed parents among the unreached.
    let pending: HashSet<Id> = unreached.iter().map(|(obj, _, _)| *obj).collect();
    let mut claimed: HashMap<Id, Id> = HashMap::new();
    for (parent, _, _) in &unreached {
        for c in page_children(web, parent) {
            let obj = object_id(KIND_KV, &c.origin);
            if pending.contains(&obj) {
                claimed.entry(obj).or_insert(*parent);
            }
        }
    }
    let looped = loop_members(&claimed);

    for (obj, origin, titles) in unreached {
        if visited.contains(&obj) || (claimed.contains_key(&obj) && !looped.contains(&obj)) {
            continue; // rendered under its parent (or about to be, from its root)
        }
        visited.insert(obj);
        out.push(TreeNode {
            obj,
            origin,
            titles,
            parent: None,
            claimed: claimed.get(&obj).copied(),
            depth: 0,
            orphan: true,
            looped: looped.contains(&obj),
            conflicted: kv_conflicted(web, &obj),
            child: None,
        });
        walk_pages(web, &obj, 1, &mut visited, &mut out, true, &looped);
    }
    out
}

/// The nodes on a cycle of a parent map (each node has at most one parent, so every cyclic
/// component is one loop).
fn loop_members(parent: &HashMap<Id, Id>) -> HashSet<Id> {
    let mut looped = HashSet::new();
    let mut done: HashSet<Id> = HashSet::new();
    let mut starts: Vec<&Id> = parent.keys().collect();
    starts.sort();
    for start in starts {
        let mut path: Vec<Id> = Vec::new();
        let mut on_path: HashSet<Id> = HashSet::new();
        let mut at = Some(*start);
        while let Some(n) = at {
            if done.contains(&n) {
                break;
            }
            if on_path.contains(&n) {
                let from = path.iter().position(|p| *p == n).expect("on the path");
                looped.extend(path[from..].iter().copied());
                break;
            }
            on_path.insert(n);
            path.push(n);
            at = parent.get(&n).copied();
        }
        done.extend(path);
    }
    looped
}

/// The page tree as `kb_page_tree` answers it.
pub(crate) fn page_tree(web: &HashWeb) -> Vec<t::KbPage> {
    page_tree_as_of(web, &HashMap::new())
}

/// The page tree with the titles of the documents in `committed` as of that version.
pub(crate) fn page_tree_as_of(web: &HashWeb, committed: &HashMap<Id, Arc<AsOf>>) -> Vec<t::KbPage> {
    tree_walk(web)
        .into_iter()
        .map(|n| t::KbPage {
            obj: wire_id(&n.obj),
            origin: wire_id(&n.origin),
            title: committed.get(&n.obj).map_or_else(|| n.title(), |s| s.card.title.clone()),
            title_conflict: if n.titles.len() > 1 { n.titles.clone() } else { Vec::new() },
            parent: n.parent.map(|p| wire_id(&p)),
            depth: wire_idx(n.depth),
            orphan: n.orphan,
            conflicted: n.conflicted,
            atom: n.child.as_ref().map(|c| wire_id(&c.atom)),
            list_obj: n.child.as_ref().map(|c| wire_id(&c.list_obj)),
            raw_idx: n.child.as_ref().map(|c| wire_idx(c.raw_idx)),
        })
        .collect()
}

fn walk_pages(
    web: &HashWeb,
    parent_obj: &Id,
    depth: usize,
    visited: &mut HashSet<Id>,
    out: &mut Vec<TreeNode>,
    orphan: bool,
    detached: &HashSet<Id>,
) {
    // A stack of its own: pages nest as deep as peers' ops say.
    let mut open = vec![(*parent_obj, depth, page_children(web, parent_obj).into_iter())];
    while let Some((parent, depth, children)) = open.last_mut() {
        let (parent, depth) = (*parent, *depth);
        let Some(c) = children.next() else {
            open.pop();
            continue;
        };
        let page_obj = object_id(KIND_KV, &c.origin);
        if detached.contains(&page_obj) || !visited.insert(page_obj) {
            continue; // a loop member (a root of its own), a duplicate atom, or a cycle
        }
        let titles = web.kv(&page_obj).map(|kv| strings_of(web, kv, "title")).unwrap_or_default();
        out.push(TreeNode {
            obj: page_obj,
            origin: c.origin,
            titles,
            parent: Some(parent),
            claimed: Some(parent),
            depth,
            orphan,
            looped: false,
            conflicted: c.conflicted,
            child: Some(c),
        });
        open.push((page_obj, depth + 1, page_children(web, &page_obj).into_iter()));
    }
}

// --- the canvas (boards) ---------------------------------------------------------------------------

/// The board log's seq origin: ASCII "nool.board-log.v1" zero-padded to 32 bytes, so every
/// peer appends to one seq.
pub(crate) fn board_log_origin() -> Id {
    let mut b = [0u8; 32];
    let label = b"nool.board-log.v1";
    b[..label.len()].copy_from_slice(label);
    Id(b)
}

/// A card's position key on its board's kv.
pub(crate) fn pos_key(origin: &Id) -> String {
    format!("pos:{}", hex::encode(origin.0))
}

/// A reference's key on the board it sits on.
pub(crate) fn ref_key(origin: &Id) -> String {
    format!("ref:{}", hex::encode(origin.0))
}

/// Auto-layout for a card without a stored position: the i-th card of a board.
const GRID_COLS: usize = 4;
const GRID_W: i32 = 320;
const GRID_H: i32 = 240;

fn grid(i: usize) -> (i32, i32) {
    let (col, row) = (i % GRID_COLS, i / GRID_COLS);
    (col as i32 * GRID_W, i32::try_from(row).unwrap_or(i32::MAX / GRID_H) * GRID_H)
}

/// A stored position ("x,y"), its values sorted; the smallest wins, more than one distinct
/// value is a conflict. None when the key is absent or holds nothing readable.
pub(crate) fn read_pos(web: &HashWeb, board: &Id, key: &str) -> Option<((i32, i32), bool)> {
    let kv = web.kv(board)?;
    let mut vals = strings_of(web, kv, key);
    vals.sort();
    vals.dedup();
    let first = vals.iter().find_map(|v| parse_pos(v))?;
    Some((first, vals.len() > 1))
}

pub(crate) fn parse_pos(v: &str) -> Option<(i32, i32)> {
    let (x, y) = v.split_once(',')?;
    Some((x.trim().parse().ok()?, y.trim().parse().ok()?))
}

/// The value a tidied position holds: present, but no position, so the view lays it out.
pub(crate) const AUTO_POS: &str = "auto";

pub(crate) fn fmt_pos(x: i32, y: i32) -> String {
    format!("{x},{y}")
}

/// Whether a page kv is marked a board (`kind` = "board").
pub(crate) fn marked_board(web: &HashWeb, obj: &Id) -> bool {
    web.kv(obj).is_some_and(|kv| strings_of(web, kv, "kind").iter().any(|k| k == "board"))
}

/// The objects in `tree` that hold subpages.
pub(crate) fn with_children(tree: &[TreeNode]) -> HashSet<Id> {
    tree.iter().filter_map(|n| n.parent).collect()
}

/// Whether `obj` is a board: the root, a page marked one, or a page with subpages.
pub(crate) fn is_board(web: &HashWeb, parents: &HashSet<Id>, obj: &Id) -> bool {
    *obj == ws_obj() || parents.contains(obj) || marked_board(web, obj)
}

/// The artifacts of a block's images, in order.
fn images_of(web: &HashWeb, obj: &Id) -> Vec<Id> {
    let Some(seq) = web.seq(obj) else {
        return Vec::new();
    };
    (0..seq.len())
        .filter_map(|i| seq.id_at(i).and_then(|id| seq.payload_of(&id)))
        .filter(|p| matches!(web.resolve(p), Some(Value::Bytes(b)) if sniff_image(&b).is_some()))
        .collect()
}

/// How deep a card's outline goes, how many columns of a row it keeps, and the layout depth
/// past which rows are read as plain lines.
const OUTLINE_LINES: usize = 8;
const OUTLINE_COLS: usize = 6;
const OUTLINE_DEPTH: usize = 6;

fn outline_group(kind: t::KbOutlineLine_Kind, children: Vec<t::KbOutlineLine>) -> t::KbOutlineLine {
    t::KbOutlineLine { kind, text: String::new(), artifact: None, children: Some(children) }
}

/// The lines an outline line is tall: a row is as tall as its tallest column.
fn outline_height(line: &t::KbOutlineLine) -> usize {
    let children = line.children.iter().flatten().map(outline_height);
    match line.kind {
        t::KbOutlineLine_Kind::Row => children.max().unwrap_or(0),
        t::KbOutlineLine_Kind::Col => children.sum(),
        _ => 1,
    }
}

/// How many characters of a block an outline line holds.
const OUTLINE_CHARS: usize = 120;

/// `text`, or as many of its words as fit an outline line and "…". A word too long to leave
/// out is cut.
fn clipped(text: &str) -> String {
    let Some((end, _)) = text.char_indices().nth(OUTLINE_CHARS) else { return text.to_string() };
    let cut = &text[..end];
    let whole = if text[end..].starts_with(char::is_whitespace) { cut } else { cut.rfind(char::is_whitespace).map_or(cut, |i| &cut[..i]) };
    let kept = if whole.len() * 2 > cut.len() { whole } else { cut };
    format!("{}…", kept.trim_end())
}

/// A block's text as it reads: a page link is its page's title, other objects are left out.
fn read_as_text(web: &HashWeb, obj: &Id) -> String {
    let Some(seq) = web.seq(obj) else { return String::new() };
    let mut out = String::new();
    for (i, c) in seq.iter().enumerate() {
        match seq.id_at(i).and_then(|id| seq.payload_of(&id)) {
            None if wire_char(c) != '\u{FFFC}' => out.push(wire_char(c)),
            None => {}
            Some(page) => {
                if let Some(kv) = web.kv(&page) {
                    out.push_str(strings_of(web, kv, "title").first().map_or("Untitled", |t| t.as_str()));
                }
            }
        }
    }
    out
}

/// One text block's outline: its first words, then its images (the editor shows them
/// under the text).
fn outline_leaf(web: &HashWeb, kv: &HashKv, origin: &Id) -> Vec<t::KbOutlineLine> {
    use t::KbOutlineLine_Kind as K;
    let obj = object_id(KIND_SEQ, origin);
    let full = text_of(web, &obj);
    let mut out = Vec::new();
    let raw = if full.contains('\u{FFFC}') { read_as_text(web, &obj) } else { full.clone() };
    let line = raw.trim();
    if !line.is_empty() {
        let kind = leaf_kind(web, kv, origin);
        let code = kind.starts_with("lang:")
            || web.seq(&obj).is_some_and(|s| {
                marked_spans(web, s).iter().any(|sp| sp.marks.iter().any(|m| m.kind == "codeblock"))
            });
        let hashes = line.chars().take_while(|c| *c == '#').count();
        let heading = hashes > 0 && line[hashes..].starts_with(' ');
        let (kind, text) = if code {
            (K::Code, line)
        } else if heading {
            (if hashes == 1 { K::H1 } else { K::H2 }, line[hashes..].trim_start())
        } else if list_kind(&kind).is_some() {
            (K::Li, line)
        } else {
            (K::P, line)
        };
        let text = clipped(text);
        out.push(t::KbOutlineLine { kind, text, artifact: None, children: None });
    }
    if full.contains('\u{FFFC}') {
        out.extend(images_of(web, &obj).into_iter().map(|artifact| t::KbOutlineLine {
            kind: K::Img,
            text: String::new(),
            artifact: Some(wire_id(&artifact)),
            children: None,
        }));
    }
    out
}

/// The outline of the layout `nodes`, at most `room` lines tall; the body is
/// `depth` 1. Containers among the body's blocks are rows, those in a row columns, and so on; empty columns are left out, and a row of one is no row.
fn outline_tree(web: &HashWeb, kv: &HashKv, nodes: &[Shown], depth: usize, room: usize) -> Vec<t::KbOutlineLine> {
    let row = depth.is_multiple_of(2) && depth <= OUTLINE_DEPTH;
    let mut out: Vec<t::KbOutlineLine> = Vec::new();
    let mut used = 0;
    for c in nodes {
        if if row { out.len() == OUTLINE_COLS } else { used >= room } {
            break;
        }
        let room = if row { room } else { room - used };
        let mut lines = match &c.children {
            Some(children) => outline_tree(web, kv, children, depth + 1, room),
            None => outline_leaf(web, kv, &c.origin),
        };
        lines.truncate(room);
        if !row {
            used += lines.iter().map(outline_height).sum::<usize>();
            out.extend(lines);
        } else if lines.len() == 1 {
            out.append(&mut lines);
        } else if !lines.is_empty() {
            out.push(outline_group(t::KbOutlineLine_Kind::Col, lines));
        }
    }
    if !row {
        return out;
    }
    match out.len() {
        0 => out,
        1 if out[0].kind == t::KbOutlineLine_Kind::Col => out.remove(0).children.unwrap_or_default(),
        1 => out,
        _ => vec![outline_group(t::KbOutlineLine_Kind::Row, out)],
    }
}

/// What a card shows of a page.
pub(crate) struct Card {
    pub title: String,
    pub outline: Vec<t::KbOutlineLine>,
    pub blocks: u32,
}

pub(crate) fn card(web: &HashWeb, page_obj: &Id) -> Card {
    let title = web.kv(page_obj).and_then(|kv| strings_of(web, kv, "title").into_iter().next()).unwrap_or_default();
    let (outline, blocks, _) = page_summary(web, page_obj);
    Card { title, outline, blocks }
}

/// What a card shows of a page's body: its outline (the first non-empty blocks, laid out as
/// the page lays them out), the block count and the open comment threads.
fn page_summary(web: &HashWeb, page_obj: &Id) -> (Vec<t::KbOutlineLine>, u32, u32) {
    let (Some(kv), Some(body)) = (web.kv(page_obj), body_origin_of(web, page_obj)) else {
        return (Vec::new(), 0, 0);
    };
    let tree = layout(web, &body);
    let flat = leaves_of(&tree);
    let outline = outline_tree(web, kv, &tree, 1, OUTLINE_LINES);
    let comments = frags_in(web, &flat).len();
    (outline, wire_idx(flat.len()), wire_idx(comments))
}

/// The boards that show each document besides its own: `ref:<origin hex>` keys on every board.
fn boards_showing(web: &HashWeb, tree: &[TreeNode], parents: &HashSet<Id>) -> HashMap<Id, Vec<t::KbCanvasRef>> {
    let ws = ws_obj();
    let by_origin: HashMap<Id, &TreeNode> = tree.iter().map(|n| (n.origin, n)).collect();
    let mut refs: HashMap<Id, Vec<t::KbCanvasRef>> = HashMap::new();
    let boards = std::iter::once(ws).chain(tree.iter().map(|n| n.obj));
    for board in boards {
        if !is_board(web, parents, &board) {
            continue;
        }
        let Ok(mut keys) = crate::doc::keys(web, &board) else { continue };
        keys.sort();
        for key in keys {
            let Some(origin) = key.strip_prefix("ref:").and_then(parse_tag) else { continue };
            let Some(doc) = by_origin.get(&origin) else { continue };
            if doc.parent == Some(board) || is_board(web, parents, &doc.obj) {
                continue;
            }
            let ((x, y), pos_conflict) = read_pos(web, &board, &key).unwrap_or(((0, 0), false));
            refs.entry(doc.obj).or_default().push(t::KbCanvasRef { board: wire_id(&board), x, y, pos_conflict });
        }
    }
    refs
}

/// Where a page is: its board and the others that show it.
pub(crate) struct Place {
    pub obj: Id,
    pub title: String,
    pub board: bool,
    pub parent: Option<Id>,
    pub refs: Vec<Id>,
}

/// Every page and board, as `canvas` lists them, without what is on them.
pub(crate) fn canvas_places(web: &HashWeb) -> Vec<Place> {
    let tree = tree_walk(web);
    let parents = with_children(&tree);
    let mut refs = boards_showing(web, &tree, &parents);
    tree.iter()
        .map(|n| Place {
            obj: n.obj,
            title: n.title(),
            board: is_board(web, &parents, &n.obj),
            parent: n.parent,
            refs: refs.remove(&n.obj).unwrap_or_default().iter().map(|r| crate::error::core_id(&r.board)).collect(),
        })
        .collect()
}

/// The page tree as cards on boards (`kb_canvas`).
#[cfg(test)]
pub(crate) fn canvas(web: &HashWeb) -> Vec<t::KbCanvasNode> {
    canvas_as_of(web, &HashMap::new())
}

/// The canvas with the documents in `committed` as of that version.
pub(crate) fn canvas_as_of(web: &HashWeb, committed: &HashMap<Id, Arc<AsOf>>) -> Vec<t::KbCanvasNode> {
    let ws = ws_obj();
    let tree = tree_walk(web);
    let parents = with_children(&tree);

    let mut refs = boards_showing(web, &tree, &parents);

    // The i-th card of each board, for auto-layout; unplaced roots continue the root's count.
    let mut index: HashMap<Id, usize> = HashMap::new();
    tree.iter()
        .map(|n| {
            let board = n.parent.unwrap_or(ws);
            let i = index.entry(board).or_insert(0);
            let at = *i;
            *i += 1;
            let stored = read_pos(web, &board, &pos_key(&n.origin));
            let ((x, y), pos_conflict) = stored.unwrap_or((grid(at), false));
            let body = body_origin_of(web, &n.obj).is_some();
            let (mut outline, mut blocks, comments) =
                if body { page_summary(web, &n.obj) } else { (Vec::new(), 0, 0) };
            let mut title = n.title();
            if let Some(s) = committed.get(&n.obj) {
                (title, outline, blocks) = (s.card.title.clone(), s.card.outline.clone(), s.card.blocks);
            }
            t::KbCanvasNode {
                obj: wire_id(&n.obj),
                origin: wire_id(&n.origin),
                title,
                title_conflict: if n.titles.len() > 1 { n.titles.clone() } else { Vec::new() },
                kind: if is_board(web, &parents, &n.obj) {
                    t::KbCanvasNode_Kind::Board
                } else {
                    t::KbCanvasNode_Kind::Doc
                },
                parent: n.parent.map(|p| wire_id(&p)),
                depth: wire_idx(n.depth),
                x,
                y,
                placed: stored.is_some(),
                pos_conflict,
                conflicted: n.conflicted,
                orphan: n.orphan,
                looped: n.looped,
                refs: refs.remove(&n.obj).unwrap_or_default(),
                body,
                outline,
                blocks,
                comments,
            }
        })
        .collect()
}

/// The board log, newest first, at most `limit` entries; unreadable lines are skipped.
pub(crate) fn board_log(web: &HashWeb, limit: usize) -> Vec<t::KbBoardLogEntry> {
    let text = text_of(web, &object_id(KIND_SEQ, &board_log_origin()));
    folded(text.split('\n').rev().filter_map(log_entry)).take(limit).collect()
}

/// How long after a rename or a move the next one of the same thing still belongs to it.
const LOG_FOLD_MS: u64 = 10 * 60 * 1000;

/// A log, newest first, without the steps on the way: a title being typed is stored at every
/// pause, but is one rename, to what it ended as.
fn folded(newest_first: impl Iterator<Item = t::KbBoardLogEntry>) -> impl Iterator<Item = t::KbBoardLogEntry> {
    let mut later: Option<t::KbBoardLogEntry> = None;
    newest_first.filter(move |e| {
        let step = matches!(e.op.as_str(), "rename" | "move")
            && later.as_ref().is_some_and(|l| {
                l.op == e.op && l.node == e.node && l.author == e.author && l.to == e.to && l.at_ms.abs_diff(e.at_ms) <= LOG_FOLD_MS
            });
        later = Some(e.clone());
        !step
    })
}

fn log_entry(line: &str) -> Option<t::KbBoardLogEntry> {
    // `lead U+001F author U+001F unix_ms U+001F json`; the lead is random (see append_log).
    let mut parts = line.splitn(4, AUTHOR_SEP);
    let (_lead, author, at, json) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let v: serde_json::Value = serde_json::from_str(json).ok()?;
    let id = |k: &str| v.get(k).and_then(|x| x.as_str()).and_then(parse_tag).map(|i| wire_id(&i));
    let int = |k: &str| v.get(k).and_then(|x| x.as_i64()).and_then(|n| i32::try_from(n).ok());
    let text = |k: &str| v.get(k).and_then(|x| x.as_str()).map(|s| wire_text(s.to_string()));
    Some(t::KbBoardLogEntry {
        author: author.to_string(),
        at_ms: at.parse().ok()?,
        op: text("op")?,
        node: id("node")?,
        title: text("title").unwrap_or_default(),
        kind: text("kind"),
        from: id("from"),
        to: id("to"),
        x: int("x"),
        y: int("y"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_line_ends_at_a_word() {
        assert_eq!(clipped("short"), "short");
        let exact = "x".repeat(OUTLINE_CHARS);
        assert_eq!(clipped(&exact), exact);
        assert_eq!(clipped(&format!("{exact}y")), format!("{exact}…"), "one long word is cut");
        let words = "çédille ".repeat(40);
        assert_eq!(clipped(&words), format!("{}…", "çédille ".repeat(15).trim_end()));
        assert_eq!(clipped(&format!("a {}", "é".repeat(200))), format!("a {}…", "é".repeat(OUTLINE_CHARS - 2)));
    }

    #[test]
    fn the_log_folds_the_steps_of_a_rename() {
        let e = |at_ms, op: &str, node: u8, title: &str, author: &str| t::KbBoardLogEntry {
            author: author.into(), at_ms, op: op.into(), node: wire_id(&Id([node; 32])), title: title.into(),
            kind: None, from: None, to: None, x: None, y: None,
        };
        let far = LOG_FOLD_MS + 1;
        let log = vec![
            e(far + 900, "rename", 1, "Report", "ana"),
            e(far + 800, "rename", 1, "Repo", "ana"),
            e(far + 700, "rename", 1, "R", "ben"),
            e(far + 600, "rename", 2, "x", "ben"),
            e(500, "rename", 2, "old", "ben"),
            e(400, "create", 2, "", "ben"),
            e(300, "create", 2, "", "ben"),
        ];
        let got: Vec<String> = folded(log.into_iter()).map(|e| e.title.to_string()).collect();
        assert_eq!(got, ["Report", "R", "x", "old", "", ""]);
    }

    #[test]
    fn nested_lists_number_per_level() {
        let mut o = Ordinals::default();
        let kinds = ["number", "number:1", "number:1", "number", "bullet:1", "number:1", "", "number@3", "number", "bullet", "number"];
        let got: Vec<u32> = kinds.iter().map(|k| o.next(k)).collect();
        assert_eq!(got, [1, 1, 2, 2, 0, 1, 0, 3, 4, 0, 1]);
    }

    #[test]
    fn list_kinds_from_peers_stay_in_range() {
        assert_eq!(list_kind("bullet:99").map(|k| k.level), Some(LIST_LEVELS - 1));
        for k in ["", "lang:rust", "quote", "number:x", "number@", "number@99999999999", "bullets"] {
            assert!(list_kind(k).is_none(), "{k}");
        }
    }

    #[test]
    fn headings_have_three_levels() {
        let levels: Vec<usize> = ["# a", "## a", "### a", "#### a", "#a", "a # b", ""].map(heading_level).into();
        assert_eq!(levels, [1, 2, 3, 0, 0, 0, 0]);
    }
}
