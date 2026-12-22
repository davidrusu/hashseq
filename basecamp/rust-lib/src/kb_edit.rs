//! The kb editor's gestures, hub-side: kb.js's authoring conventions as one function per
//! gesture, each run under the space's lock by `Hub::author`, so its ops land together and
//! ride out in one delta. Ported from the Qt backend (which drove them as 5-10 round trips
//! each) and kb.js.
//!
//! Conventions (kb.js):
//! - Page graph: every object owns a children list (the seq whose origin is
//!   `object_id(KIND_SEQ, parent)`); a page is linked by a ref atom there and claims that atom
//!   in its placement register at birth. Deleting detaches the register (tombstone) first, then
//!   removes the atom as hygiene.
//! - Layout tree: a page body is a seq of block refs; a container is a seq whose first atom is
//!   the container mark. A move is a fresh link + claim: the old atom stays as a dead ghost, so
//!   positions are always re-derived from atoms, never from live indexes.
//! - Block kinds live on the page kv under `blockKind:<origin hex>`.
//!
//! Text positions arrive in UTF-16 code units and are converted against the text they index.

use hashseq::hash_node::Anchor;
use hashseq::hashkv::Read;
use hashseq::value::{KIND_SEQ, TOMBSTONE, Value, object_id};
use hashseq::{HashSeq, Id};

use crate::error::{HubError, HubResult, core_id};
use crate::generated::nool_module_types::nool as t;
use crate::space::SpaceState;
use crate::{doc, kb, md};

/// Where the caret goes after a gesture: a block's seq object and a UTF-16 offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Focus {
    pub block: Id,
    pub caret: usize,
}

pub(crate) const OBJ_CHAR: char = '\u{FFFC}';

// --- units ---------------------------------------------------------------------------------------

/// Chars before UTF-16 position `pos` (clamped; inside a surrogate pair floors to its start).
pub(crate) fn chars_before_u16(text: &str, pos: usize) -> usize {
    let mut units = 0;
    let mut n = 0;
    for c in text.chars() {
        units += c.len_utf16();
        if units > pos {
            break;
        }
        n += 1;
    }
    n
}

fn u16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

pub(crate) fn random_origin() -> HubResult<Id> {
    let mut b = [0u8; 32];
    getrandom::getrandom(&mut b).map_err(|e| HubError::failed(format!("no randomness: {e}")))?;
    Ok(Id(b))
}

pub(crate) fn kind_key(origin: &Id) -> String {
    format!("blockKind:{}", hex::encode(origin.0))
}

fn is_list(kind: &str) -> bool {
    kb::list_kind(kind).is_some()
}

// --- primitives ----------------------------------------------------------------------------------

fn seq<'a>(sp: &'a SpaceState, obj: &Id) -> HubResult<&'a HashSeq> {
    sp.web.seq(obj).ok_or_else(|| HubError::not_found("no such seq object"))
}

fn seq_mut<'a>(sp: &'a mut SpaceState, obj: &Id) -> HubResult<&'a mut HashSeq> {
    sp.web.seq_mut(obj).ok_or_else(|| HubError::not_found("no such seq object"))
}

fn kv_mut<'a>(sp: &'a mut SpaceState, obj: &Id) -> HubResult<&'a mut hashseq::HashKv> {
    sp.web.kv_mut(obj).ok_or_else(|| HubError::not_found("no such kv object"))
}

fn text(sp: &SpaceState, obj: &Id) -> HubResult<String> {
    Ok(seq(sp, obj)?.iter().collect())
}

fn len(sp: &SpaceState, obj: &Id) -> HubResult<usize> {
    Ok(seq(sp, obj)?.len())
}

fn position_of(sp: &SpaceState, obj: &Id, atom: &Id) -> HubResult<Option<usize>> {
    Ok(seq(sp, obj)?.position_of(atom))
}

fn payload_at(sp: &SpaceState, obj: &Id, i: usize) -> HubResult<Option<Id>> {
    let s = seq(sp, obj)?;
    Ok(s.id_at(i).and_then(|id| s.payload_of(&id)))
}

/// Opening is idempotent: every peer derives the same object from an origin.
pub(crate) fn open_seq(sp: &mut SpaceState, origin: Id) -> Id {
    sp.web.create_seq(origin)
}

pub(crate) fn insert_ref(sp: &mut SpaceState, obj: &Id, at: usize, payload: Id) -> HubResult<Id> {
    let s = seq_mut(sp, obj)?;
    let at = at.min(s.len());
    Ok(s.insert_value(at, payload).id())
}

pub(crate) fn insert_text(sp: &mut SpaceState, obj: &Id, at: usize, text: &str) -> HubResult<()> {
    if text.is_empty() {
        return Ok(());
    }
    let s = seq_mut(sp, obj)?;
    let at = at.min(s.len());
    s.insert_batch(at, text.chars());
    Ok(())
}

fn remove(sp: &mut SpaceState, obj: &Id, at: usize, n: usize) -> HubResult<()> {
    let s = seq_mut(sp, obj)?;
    if at.checked_add(n).is_none_or(|end| end > s.len()) {
        return Err(HubError::out_of_range(format!("{at}+{n} is past the end ({})", s.len())));
    }
    if n > 0 {
        s.remove_batch(at, n);
    }
    Ok(())
}

fn place(sp: &mut SpaceState, obj: &Id, at: Id) -> HubResult<()> {
    if let Some(s) = sp.web.seq_mut(obj) {
        s.place(at);
    } else {
        kv_mut(sp, obj)?.place(at);
    }
    Ok(())
}

pub(crate) fn put_string(sp: &mut SpaceState, kv: &Id, key: &str, value: &str) -> HubResult<()> {
    let (key, value) = (Value::String(key.into()), Value::String(value.into()));
    sp.provide_value(&key);
    sp.provide_value(&value);
    kv_mut(sp, kv)?.put(key, value);
    Ok(())
}

pub(crate) fn put_ref(sp: &mut SpaceState, kv: &Id, key: &str, r: Id) -> HubResult<()> {
    let key = Value::String(key.into());
    sp.provide_value(&key);
    let kv = kv_mut(sp, kv)?;
    let key_id = kv.provide_value(&key);
    kv.put_ids(key_id, r);
    Ok(())
}

fn del_key(sp: &mut SpaceState, kv: &Id, key: &str) -> HubResult<()> {
    kv_mut(sp, kv)?.del(Value::String(key.into()));
    Ok(())
}

fn refused(e: impl std::fmt::Debug) -> HubError {
    HubError::invalid(format!("refused: {e:?}"))
}

/// Marks chars [start, end). Closed marks end `After(last)`: text typed right after the region
/// lands outside it.
pub(crate) fn mark(sp: &mut SpaceState, obj: &Id, start: usize, end: usize, kind: &str, value: &str, closed: bool) -> HubResult<()> {
    let k = sp.provide_value(&Value::String(kind.into()));
    let v = sp.provide_value(&Value::String(value.into()));
    let s = seq_mut(sp, obj)?;
    let (a, b) = if closed {
        doc::anchor_range_closed(s, start, end)?
    } else {
        doc::anchor_range(s, start, end)?
    };
    s.mark_range(a, b, k, v).map_err(refused)?;
    Ok(())
}

/// A live mark over chars [start, end), by its kind and value strings.
struct LiveMark {
    start: usize,
    end: usize,
    kind: String,
    value: String,
}

/// The live marks within chars [from, to) of `obj`, positions relative to `from`, coalesced
/// per kind/value: what a gesture moving that text elsewhere re-applies there.
fn live_marks(sp: &SpaceState, obj: &Id, from: usize, to: usize) -> HubResult<Vec<LiveMark>> {
    let seq = seq(sp, obj)?;
    let mut out: Vec<LiveMark> = Vec::new();
    let mut pos = 0usize;
    for (text, set) in seq.marked_spans() {
        let n = text.chars().count();
        let (s, e) = (pos.max(from), (pos + n).min(to));
        pos += n;
        if s >= e {
            continue;
        }
        for (kind_id, lives) in set.iter() {
            let Some(v) = lives.iter().map(|(_, v)| *v).find(|v| *v != *TOMBSTONE) else { continue };
            let (Some(Value::String(kind)), Some(Value::String(value))) = (sp.web.resolve(kind_id), sp.web.resolve(&v)) else {
                continue;
            };
            match out.iter_mut().rev().find(|m| m.kind == kind && m.value == value && m.end == s - from) {
                Some(m) => m.end = e - from,
                None => out.push(LiveMark { start: s - from, end: e - from, kind, value }),
            }
        }
    }
    Ok(out)
}

/// Re-applies `marks` on `obj` shifted by `at` chars. Comments expand (as `add_comment` makes
/// them); everything else is closed (as `mark_range` makes it).
fn apply_marks(sp: &mut SpaceState, obj: &Id, at: usize, marks: &[LiveMark]) -> HubResult<()> {
    for m in marks {
        let closed = !m.kind.starts_with("comment:");
        mark(sp, obj, at + m.start, at + m.end, &m.kind, &m.value, closed)?;
    }
    Ok(())
}

fn unmark(sp: &mut SpaceState, obj: &Id, start: usize, end: usize, kind: &str) -> HubResult<()> {
    let k = sp.provide_value(&Value::String(kind.into()));
    let s = seq_mut(sp, obj)?;
    let (a, b) = doc::anchor_range(s, start, end)?;
    s.unmark_range(a, b, k).map_err(refused)?;
    Ok(())
}

/// Moves element `from` to slot `to_slot` (0..=len) as one Move op.
fn move_in_seq(sp: &mut SpaceState, obj: &Id, from: usize, to_slot: usize) -> HubResult<()> {
    let s = seq_mut(sp, obj)?;
    let len = s.len();
    if from >= len || to_slot > len {
        return Err(HubError::out_of_range(format!("move {from} -> {to_slot} (len {len})")));
    }
    let target = s.id_at(from).expect("from < len");
    let to = if to_slot == len {
        Anchor::After(s.id_at(len - 1).expect("len > 0"))
    } else {
        Anchor::Before(s.id_at(to_slot).expect("to_slot < len"))
    };
    if *to.id() != target {
        s.move_element(target, to).map_err(refused)?;
    }
    Ok(())
}

/// Range [start16, end16) of `obj`'s text, in chars; refuses an empty one.
fn char_range(sp: &SpaceState, obj: &Id, start16: usize, end16: usize) -> HubResult<(usize, usize)> {
    let text = text(sp, obj)?;
    let (s, e) = (chars_before_u16(&text, start16), chars_before_u16(&text, end16));
    if s >= e {
        return Err(HubError::invalid(format!("{start16}..{end16} is an empty range")));
    }
    Ok((s, e))
}

// --- the page as the gestures see it ---------------------------------------------------------------

#[derive(Debug, Clone)]
struct Node {
    origin: Id,
    obj: Id,
    atom: Id,
    parent_origin: Id,
    depth: usize,
    /// Some for containers.
    children: Option<Vec<Node>>,
}

#[derive(Debug, Clone)]
struct Leaf {
    origin: Id,
    obj: Id,
    atom: Id,
    parent_obj: Id,
    kind: String,
}

struct PageView {
    body_origin: Option<Id>,
    leaves: Vec<Leaf>,
    tree: Vec<Node>,
}

fn node_of(n: &t::KbNode) -> Node {
    let (b, children) = match n {
        t::KbNode::MapLeaf(l) => (&l.leaf.block, None),
        t::KbNode::MapChildrenContainer(c) => (&c.container, Some(c.children.iter().map(node_of).collect())),
    };
    Node {
        origin: core_id(&b.origin),
        obj: core_id(&b.obj),
        atom: core_id(&b.atom),
        parent_origin: core_id(&b.parent_origin),
        depth: b.depth as usize,
        children,
    }
}

fn view(sp: &SpaceState, page: &Id) -> HubResult<PageView> {
    let r = kb::page_blocks(&sp.web, page)?;
    Ok(PageView {
        body_origin: r.body_origin.as_ref().map(core_id),
        leaves: r
            .leaves
            .iter()
            .map(|l| Leaf {
                origin: core_id(&l.block.origin),
                obj: core_id(&l.block.obj),
                atom: core_id(&l.block.atom),
                parent_obj: core_id(&l.block.parent_obj),
                kind: l.kind.clone(),
            })
            .collect(),
        tree: r.tree.iter().map(node_of).collect(),
    })
}

fn find_in<'a>(nodes: &'a [Node], origin: &Id) -> Option<&'a Node> {
    nodes.iter().find_map(|n| {
        if n.origin == *origin {
            Some(n)
        } else {
            n.children.as_deref().and_then(|c| find_in(c, origin))
        }
    })
}

impl PageView {
    fn leaf_index(&self, block: &Id) -> HubResult<usize> {
        self.leaves
            .iter()
            .position(|l| l.obj == *block)
            .ok_or_else(|| HubError::not_found("the block is not on this page"))
    }

    fn body(&self) -> HubResult<Id> {
        self.body_origin.ok_or_else(|| HubError::not_found("the page has no body"))
    }

    fn find(&self, origin: &Id) -> Option<&Node> {
        find_in(&self.tree, origin)
    }

    /// A layout node's live children (the body's when `parent` is the body).
    fn children_of(&self, parent: &Id) -> &[Node] {
        if Some(*parent) == self.body_origin {
            return &self.tree;
        }
        self.find(parent).and_then(|n| n.children.as_deref()).unwrap_or(&[])
    }
}

// --- layout primitives ---------------------------------------------------------------------------

/// Links `origin`'s block into `parent_obj` right after atom `after` (raw slot 0 when none)
/// and claims that atom. A live index is not a raw position once ghost atoms accumulate, so the
/// slot is always re-derived from the preceding sibling's atom.
fn insert_leaf_after(sp: &mut SpaceState, parent_obj: &Id, after: Option<Id>, origin: Id) -> HubResult<Id> {
    link_leaf_after(sp, parent_obj, after, origin).map(|(leaf, _)| leaf)
}

/// `insert_leaf_after`, answering the claimed atom too.
pub(crate) fn link_leaf_after(sp: &mut SpaceState, parent_obj: &Id, after: Option<Id>, origin: Id) -> HubResult<(Id, Id)> {
    let leaf = open_seq(sp, origin);
    let raw = match after {
        Some(a) => position_of(sp, parent_obj, &a)?
            .ok_or_else(|| HubError::not_found("the block above is not in its parent"))?
            + 1,
        None => 0,
    };
    let atom = insert_ref(sp, parent_obj, raw, origin)?;
    place(sp, &leaf, atom)?;
    Ok((leaf, atom))
}

/// Links layout node `child` into `parent` at live index `idx` (the end when past it), anchored
/// on the live child there, and claims it.
fn insert_child_at(sp: &mut SpaceState, v: &PageView, parent: &Id, child: &Id, idx: usize) -> HubResult<()> {
    let parent_obj = open_seq(sp, *parent);
    let child_obj = open_seq(sp, *child);
    let anchored = match v.children_of(parent).get(idx) {
        Some(k) => position_of(sp, &parent_obj, &k.atom)?,
        None => None,
    };
    let raw = match anchored {
        Some(r) => r,
        None => len(sp, &parent_obj)?,
    };
    let atom = insert_ref(sp, &parent_obj, raw, *child)?;
    place(sp, &child_obj, atom)
}

/// A fresh container claiming `children` in order.
fn make_container(sp: &mut SpaceState, children: &[Id]) -> HubResult<Id> {
    let origin = random_origin()?;
    let obj = open_seq(sp, origin);
    insert_ref(sp, &obj, 0, kb::container_mark_id())?;
    for (i, c) in children.iter().enumerate() {
        let child_obj = open_seq(sp, *c);
        let atom = insert_ref(sp, &obj, 1 + i, *c)?;
        place(sp, &child_obj, atom)?;
    }
    Ok(origin)
}

/// Deletes a block, its text with it: what someone writes there without having seen this is then
/// all it holds, and brings it back (`kb::slots`). Its slot stays, for that.
fn remove_block(sp: &mut SpaceState, obj: &Id) -> HubResult<()> {
    let n = len(sp, obj)?;
    remove(sp, obj, 0, n)?;
    place(sp, obj, *TOMBSTONE)
}

/// Before writing in a block: one that came back after it was deleted (`kb::slots`) is claimed
/// again, or it would be gone once more as soon as it is empty.
fn keep_block(sp: &mut SpaceState, obj: &Id) -> HubResult<()> {
    let slot = match sp.web.seq(obj) {
        Some(s) if kb::deleted(s) => s.placement().chain().into_iter().find(|slot| *slot != *TOMBSTONE),
        _ => None,
    };
    slot.map_or(Ok(()), |slot| place(sp, obj, slot))
}

fn random_column() -> HubResult<[u8; 16]> {
    Ok(random_origin()?.0[..16].try_into().expect("16 of 32"))
}

fn new_table(sp: &mut SpaceState, rows: usize, cols: usize) -> HubResult<Id> {
    let table = random_origin()?;
    let table_obj = open_seq(sp, table);
    let columns = (0..cols).map(|_| random_column()).collect::<HubResult<Vec<_>>>()?;
    for r in 0..rows {
        let row = random_origin()?;
        let row_obj = open_seq(sp, row);
        for (c, column) in columns.iter().enumerate() {
            new_cell(sp, &row_obj, c, kb::cell_origin(column, &row))?;
        }
        insert_ref(sp, &table_obj, r, row)?;
    }
    Ok(table)
}

fn new_cell(sp: &mut SpaceState, row_obj: &Id, at: usize, cell: Id) -> HubResult<()> {
    open_seq(sp, cell);
    insert_ref(sp, row_obj, at, cell).map(drop)
}

// --- pages ---------------------------------------------------------------------------------------

/// A page claimed at the end of `parent`'s children (the workspace's when none): title, body,
/// one empty block, and the tree-schema flag.
pub(crate) fn create_page(sp: &mut SpaceState, parent: Option<Id>) -> HubResult<Id> {
    let page = new_page_kv(sp, parent)?;
    let body = random_origin()?;
    put_ref(sp, &page, "body", body)?;
    let body_obj = open_seq(sp, body);
    insert_leaf_after(sp, &body_obj, None, random_origin()?)?;
    put_string(sp, &page, "bodySchema", "tree")?;
    Ok(page)
}

/// A page kv with an empty title, claimed at the end of `parent`'s children (the workspace's
/// when none).
pub(crate) fn new_page_kv(sp: &mut SpaceState, parent: Option<Id>) -> HubResult<Id> {
    let parent = parent.unwrap_or_else(kb::ws_obj);
    if parent == kb::ws_obj() {
        sp.web.create_kv(kb::ws_origin());
    } else if sp.web.kv(&parent).is_none() {
        return Err(HubError::not_found("no such parent page"));
    }
    let list = open_seq(sp, kb::children_list_origin(&parent));
    let origin = random_origin()?;
    let at = len(sp, &list)?;
    let elem = insert_ref(sp, &list, at, origin)?;
    let page = sp.web.create_kv(origin);
    place(sp, &page, elem)?; // claimed at birth
    put_string(sp, &page, "title", "")?;
    Ok(page)
}

/// kb.js ensureTreeSchema, flag-only: new-era pages are always "tree". A reader opens a page
/// without it, and authors nothing.
pub(crate) fn open_page(sp: &mut SpaceState, page: &Id) -> HubResult<()> {
    let kv = sp.web.kv(page).ok_or_else(|| HubError::not_found("no such page"))?;
    if sp.access.may_edit() && matches!(kv.read(&Value::String("bodySchema".into())), Read::Absent) {
        put_string(sp, page, "bodySchema", "tree")?;
    }
    Ok(())
}

fn find_page(pages: &[t::KbPage], obj: &Id) -> Option<usize> {
    pages.iter().position(|p| core_id(&p.obj) == *obj)
}

pub(crate) fn delete_page(sp: &mut SpaceState, page: &Id, actor: Option<&Actor>) -> HubResult<()> {
    if sp.web.kv(page).is_none() {
        return Err(HubError::not_found("no such page"));
    }
    if let Some(actor) = actor {
        let tree = kb::tree_walk(&sp.web);
        if let Some(n) = tree.iter().find(|n| n.obj == *page) {
            let kind = kind_name(sp, &tree, page);
            log(sp, actor, "delete", n, kind, n.parent, None, None)?;
        }
    }
    let pages = kb::page_tree(&sp.web);
    place(sp, page, *TOMBSTONE)?;
    if let Some(p) = find_page(&pages, page).map(|i| &pages[i]) {
        if let (Some(list), Some(atom)) = (&p.list_obj, &p.atom) {
            let list = core_id(list);
            if let Some(raw) = position_of(sp, &list, &core_id(atom))? {
                remove(sp, &list, raw, 1)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn set_title(sp: &mut SpaceState, page: &Id, title: &str, actor: Option<&Actor>) -> HubResult<()> {
    let kv = sp.web.kv(page).ok_or_else(|| HubError::not_found("no such page"))?;
    if kb::strings_of(&sp.web, kv, "title") == [title] {
        return Ok(());
    }
    put_string(sp, page, "title", title)?;
    if let Some(actor) = actor {
        let tree = kb::tree_walk(&sp.web);
        if let Some(n) = tree.iter().find(|n| n.obj == *page) {
            let kind = kind_name(sp, &tree, page);
            log(sp, actor, "rename", n, kind, None, None, None)?;
        }
    }
    Ok(())
}

pub(crate) fn move_page(sp: &mut SpaceState, page: &Id, target: &Id, zone: &t::KbMovePageRequest_Zone) -> HubResult<()> {
    if page == target {
        return Ok(());
    }
    let pages = kb::page_tree(&sp.web);
    let (Some(si), Some(ti)) = (find_page(&pages, page), find_page(&pages, target)) else {
        return Err(HubError::not_found("no such page"));
    };
    let (src, tgt) = (&pages[si], &pages[ti]);
    // Dropping into your own subtree would orphan it.
    let mut anc = Some(*target);
    let mut above = std::collections::HashSet::new();
    while let Some(a) = anc.filter(|a| above.insert(*a)) {
        if a == *page {
            return Ok(());
        }
        anc = find_page(&pages, &a).and_then(|i| pages[i].parent.as_ref().map(core_id));
    }
    let src_list = src.list_obj.as_ref().map(core_id);
    let src_idx = match (&src_list, &src.atom) {
        (Some(list), Some(atom)) => position_of(sp, list, &core_id(atom))?,
        _ => None,
    };
    let src_origin = core_id(&src.origin);

    let (list, slot) = match zone {
        t::KbMovePageRequest_Zone::Into => {
            let list = open_seq(sp, kb::children_list_origin(target));
            (list, len(sp, &list)?)
        }
        t::KbMovePageRequest_Zone::Above | t::KbMovePageRequest_Zone::Below => {
            let (Some(list), Some(atom)) = (&tgt.list_obj, &tgt.atom) else {
                return Ok(()); // no ordered slot beside an unplaced page
            };
            let list = core_id(list);
            let Some(at) = position_of(sp, &list, &core_id(atom))? else { return Ok(()) };
            let below = matches!(zone, t::KbMovePageRequest_Zone::Below);
            (list, at + usize::from(below))
        }
    };
    match src_idx {
        Some(from) if src_list == Some(list) => {
            if slot == from || slot == from + 1 {
                return Ok(()); // its own slot
            }
            move_in_seq(sp, &list, from, slot) // order only: one Move op
        }
        _ => {
            // Reparent: link + claim; the page's register decides membership.
            let elem = insert_ref(sp, &list, slot, src_origin)?;
            place(sp, page, elem)
        }
    }
}

// --- blocks --------------------------------------------------------------------------------------

/// An edit of version `base` of the block (seen.rs); the number of that version edited.
pub(crate) fn edit_seen(sp: &mut SpaceState, block: &Id, base: Option<u64>, pos16: usize, removed16: usize, inserted: &str) -> HubResult<u64> {
    if !inserted.is_empty() {
        keep_block(sp, block)?;
    }
    let seq = sp.web.seq_mut(block).ok_or_else(|| HubError::not_found("no such seq object"))?;
    Ok(sp.seen.edit(*block, seq, base, pos16, removed16, inserted))
}

/// Where a position in version `base` of the block is now.
pub(crate) fn now(sp: &mut SpaceState, block: &Id, base: Option<u64>, pos16: usize) -> HubResult<usize> {
    let seq = sp.web.seq(block).ok_or_else(|| HubError::not_found("no such seq object"))?;
    Ok(sp.seen.place(block, seq, base, pos16))
}

/// Where what is left of a range of version `base` of the block is now.
pub(crate) fn now_range(sp: &mut SpaceState, block: &Id, base: Option<u64>, start16: usize, end16: usize) -> HubResult<(usize, usize)> {
    let seq = sp.web.seq(block).ok_or_else(|| HubError::not_found("no such seq object"))?;
    Ok(sp.seen.range(block, seq, base, start16, end16))
}

/// Numbers the versions a page's blocks and table cells are read at.
pub(crate) fn number_versions(sp: &mut SpaceState, page: &mut t::KbPageRender) {
    // A cell a peer's row or column brought about may not be open here yet.
    let tables = page.leaves.iter().flat_map(|l| &l.embeds).filter_map(|e| match e {
        t::KbEmbed::Table(table) => Some(core_id(&table.payload)),
        _ => None,
    });
    for table in tables {
        for cell in kb::table_cells(&sp.web, &table).into_iter().flatten() {
            open_seq(sp, cell);
        }
    }
    let SpaceState { web, seen, .. } = sp;
    let mut number = |obj: &t::Id| web.seq(&core_id(obj)).map_or(0, |seq| seen.current(core_id(obj), seq));
    let mut leaf = |l: &mut t::KbLeaf| {
        l.rev = number(&l.block.obj);
        for embed in &mut l.embeds {
            if let t::KbEmbed::Table(table) = embed {
                for cell in table.rows.iter_mut().flatten() {
                    cell.rev = number(&cell.obj);
                }
            }
        }
    };
    page.leaves.iter_mut().for_each(&mut leaf);
    let mut nodes: Vec<&mut t::KbNode> = page.tree.iter_mut().collect();
    while let Some(n) = nodes.pop() {
        match n {
            t::KbNode::MapLeaf(l) => leaf(&mut l.leaf),
            t::KbNode::MapChildrenContainer(c) => nodes.extend(c.children.iter_mut()),
        }
    }
}

#[cfg(test)]
pub(crate) fn edit(sp: &mut SpaceState, block: &Id, pos16: usize, removed16: usize, inserted: &str) -> HubResult<()> {
    edit_seen(sp, block, None, pos16, removed16, inserted).map(drop)
}

pub(crate) fn insert_block(sp: &mut SpaceState, page: &Id, after: Option<Id>, act: &str) -> HubResult<Focus> {
    let v = view(sp, page)?;
    let (parent, after_atom) = match after {
        Some(b) => {
            let l = &v.leaves[v.leaf_index(&b)?];
            (l.parent_obj, Some(l.atom))
        }
        None => (object_id(KIND_SEQ, &v.body()?), None),
    };
    let origin = random_origin()?;
    let leaf = insert_leaf_after(sp, &parent, after_atom, origin)?;
    match act {
        "bullet" | "number" => put_string(sp, page, &kind_key(&origin), act)?,
        "codeblock" | "eqblock" => make_region(sp, &leaf, act)?,
        "heading" => insert_text(sp, &leaf, 0, "# ")?,
        "table" => {
            let table = new_table(sp, 2, 2)?;
            insert_ref(sp, &leaf, 0, table)?;
        }
        _ => {}
    }
    Ok(Focus { block: leaf, caret: if act == "heading" { 2 } else { 0 } })
}

pub(crate) fn append_block(sp: &mut SpaceState, page: &Id) -> HubResult<Focus> {
    let v = view(sp, page)?;
    let body = v.body()?;
    let origin = random_origin()?;
    insert_child_at(sp, &v, &body, &origin, v.tree.len())?;
    Ok(Focus { block: object_id(KIND_SEQ, &origin), caret: 0 })
}

pub(crate) fn split_block(sp: &mut SpaceState, page: &Id, block: &Id, caret16: usize) -> HubResult<Focus> {
    let v = view(sp, page)?;
    let cur = v.leaves[v.leaf_index(block)?].clone();
    keep_block(sp, block)?;
    let text = text(sp, block)?;
    // Enter on an empty list item ends the list.
    if is_list(&cur.kind) && text.is_empty() {
        del_key(sp, page, &kind_key(&cur.origin))?;
        return Ok(Focus { block: *block, caret: 0 });
    }
    let at = chars_before_u16(&text, caret16);
    let mut tail: String = text.chars().skip(at).collect();
    if tail.contains(OBJ_CHAR) {
        tail.clear(); // a tail holding embeds stays put
    }
    let origin = random_origin()?;
    let leaf = insert_leaf_after(sp, &cur.parent_obj, Some(cur.atom), origin)?;
    if !tail.is_empty() {
        let n = tail.chars().count();
        // The tail's formatting and comment threads travel with it.
        let marks = live_marks(sp, block, at, at + n)?;
        remove(sp, block, at, n)?;
        insert_text(sp, &leaf, 0, &tail)?;
        apply_marks(sp, &leaf, 0, &marks)?;
    }
    if is_list(&cur.kind) {
        // The list continues, at its level; an explicit first number was that item's own.
        let kind = cur.kind.split('@').next().unwrap_or_default();
        put_string(sp, page, &kind_key(&origin), kind)?;
    }
    Ok(Focus { block: leaf, caret: 0 })
}

pub(crate) fn join_block(sp: &mut SpaceState, page: &Id, block: &Id) -> HubResult<Option<Focus>> {
    let v = view(sp, page)?;
    let ci = v.leaf_index(block)?;
    let cur = v.leaves[ci].clone();
    if is_list(&cur.kind) {
        del_key(sp, page, &kind_key(&cur.origin))?; // unwraps first; the next press merges
        return Ok(Some(Focus { block: *block, caret: 0 }));
    }
    let raw = text(sp, block)?;
    let plain: String = raw.chars().filter(|c| *c != OBJ_CHAR).collect();
    if plain.is_empty() {
        // Empty or embed-only: the block goes, unless it is the only one.
        if v.leaves.len() <= 1 {
            return Ok(None);
        }
        remove_block(sp, &cur.obj)?;
        return Ok(Some(if ci > 0 {
            let prev = v.leaves[ci - 1].obj;
            Focus { block: prev, caret: u16_len(&text(sp, &prev)?) }
        } else {
            Focus { block: v.leaves[1].obj, caret: 0 }
        }));
    }
    if ci == 0 || raw.contains(OBJ_CHAR) {
        return Ok(None); // nothing above, or embeds with nowhere to go
    }
    let prev = v.leaves[ci - 1].obj;
    let prev_text = text(sp, &prev)?;
    let at = prev_text.chars().count();
    let marks = live_marks(sp, block, 0, plain.chars().count())?;
    keep_block(sp, &prev)?;
    insert_text(sp, &prev, at, &plain)?;
    apply_marks(sp, &prev, at, &marks)?;
    remove_block(sp, &cur.obj)?;
    Ok(Some(Focus { block: prev, caret: u16_len(&prev_text) }))
}

pub(crate) fn set_block_kind(sp: &mut SpaceState, page: &Id, block: &Id, kind: &str) -> HubResult<()> {
    let key = kind_key(&seq(sp, block)?.origin());
    if kind.is_empty() { del_key(sp, page, &key) } else { put_string(sp, page, &key, kind) }
}

pub(crate) fn mark_range(sp: &mut SpaceState, block: &Id, start16: usize, end16: usize, kind: &str, value: &str) -> HubResult<()> {
    let (s, e) = char_range(sp, block, start16, end16)?;
    mark(sp, block, s, e, kind, value, true)
}

pub(crate) fn unmark_range(sp: &mut SpaceState, block: &Id, start16: usize, end16: usize, kind: &str) -> HubResult<()> {
    let (s, e) = char_range(sp, block, start16, end16)?;
    unmark(sp, block, s, e, kind)
}

pub(crate) fn make_heading(sp: &mut SpaceState, block: &Id) -> HubResult<()> {
    if kb::heading_level(&text(sp, block)?) > 0 { Ok(()) } else { insert_text(sp, block, 0, "# ") }
}

/// The whole block as a closed region; an empty block is seeded first (a region needs content
/// to anchor on).
pub(crate) fn make_region(sp: &mut SpaceState, block: &Id, kind: &str) -> HubResult<()> {
    let mut n = len(sp, block)?;
    if n == 0 {
        let seed = if kind == "eqblock" { "a^2 + b^2 = c^2" } else { " " };
        insert_text(sp, block, 0, seed)?;
        n = seed.chars().count();
    }
    mark(sp, block, 0, n, kind, "", true)
}

/// Stores `image` (a Bytes value the caller sized against the frame cap) and embeds it as its
/// own block.
pub(crate) fn insert_image(sp: &mut SpaceState, page: &Id, block: &Id, image: &Value) -> HubResult<Id> {
    let Value::Bytes(bytes) = image else {
        return Err(HubError::invalid("an image is bytes"));
    };
    if kb::sniff_image(bytes).is_none() {
        return Err(HubError::invalid("not a PNG, JPEG, GIF or WebP image"));
    }
    let v = view(sp, page)?;
    let cur = v.leaves[v.leaf_index(block)?].clone();
    let artifact = sp.provide_value(image);
    let target = if len(sp, block)? == 0 {
        *block
    } else {
        insert_leaf_after(sp, &cur.parent_obj, Some(cur.atom), random_origin()?)?
    };
    insert_ref(sp, &target, 0, artifact)?;
    Ok(artifact)
}

pub(crate) fn insert_table(sp: &mut SpaceState, block: &Id, pos16: usize) -> HubResult<()> {
    let at = chars_before_u16(&text(sp, block)?, pos16);
    let table = new_table(sp, 2, 2)?;
    insert_ref(sp, block, at, table)?;
    Ok(())
}

pub(crate) fn table_add_row(sp: &mut SpaceState, table: &Id) -> HubResult<()> {
    let table_obj = open_seq(sp, *table);
    let rows = len(sp, &table_obj)?;
    let row = random_origin()?;
    let row_obj = open_seq(sp, row);
    match payload_at(sp, &table_obj, 0)? {
        Some(first) => {
            let cells = kb::table_cells(&sp.web, table).swap_remove(0);
            for (c, cell) in cells.iter().enumerate() {
                let cell = match kb::column_of(cell, &first) {
                    Some(column) => kb::cell_origin(&column, &row),
                    None => random_origin()?,
                };
                new_cell(sp, &row_obj, c, cell)?;
            }
        }
        None => new_cell(sp, &row_obj, 0, kb::cell_origin(&random_column()?, &row))?,
    }
    insert_ref(sp, &table_obj, rows, row)?;
    Ok(())
}

pub(crate) fn table_add_col(sp: &mut SpaceState, table: &Id) -> HubResult<()> {
    let table_obj = open_seq(sp, *table);
    let column = random_column()?;
    for r in 0..len(sp, &table_obj)? {
        let Some(row) = payload_at(sp, &table_obj, r)? else { continue };
        let row_obj = open_seq(sp, row);
        let n = len(sp, &row_obj)?;
        new_cell(sp, &row_obj, n, kb::cell_origin(&column, &row))?;
    }
    Ok(())
}

pub(crate) fn insert_page_link(sp: &mut SpaceState, block: &Id, pos16: usize, target: &Id) -> HubResult<()> {
    if sp.web.kv(target).is_none() {
        return Err(HubError::not_found("no such page"));
    }
    let at = chars_before_u16(&text(sp, block)?, pos16);
    insert_ref(sp, block, at, *target)?;
    Ok(())
}

/// Within one parent only. A move is a fresh link + claim; the old atom stays a dead ghost.
pub(crate) fn move_block(sp: &mut SpaceState, page: &Id, block: &Id, delta: i32) -> HubResult<Option<Focus>> {
    let v = view(sp, page)?;
    let ci = v.leaf_index(block)?;
    let Some(ti) = ci.checked_add_signed(delta as isize).filter(|ti| *ti < v.leaves.len() && delta != 0) else {
        return Ok(None);
    };
    let (cur, target) = (&v.leaves[ci], &v.leaves[ti]);
    if target.parent_obj != cur.parent_obj {
        return Ok(None);
    }
    // By child index, not raw slot: a container's slot 0 is its container mark, and linking
    // in front of it unmade the container.
    let Some(parent) = v.find(&cur.origin).map(|n| n.parent_origin) else { return Ok(None) };
    let Some(tpos) = v.children_of(&parent).iter().position(|n| n.origin == target.origin) else {
        return Ok(None);
    };
    insert_child_at(sp, &v, &parent, &cur.origin, if delta > 0 { tpos + 1 } else { tpos })?;
    Ok(Some(Focus { block: *block, caret: 0 }))
}

/// kb.js dropOnLeaf: along the target's parent axis, a sibling insert; across it, a wrap in a
/// new container one level deeper (body children sit at depth 1, whose axis is vertical).
pub(crate) fn drop_block(sp: &mut SpaceState, page: &Id, src: &Id, target: &Id, dir: &t::KbDropBlockRequest_Dir) -> HubResult<Option<Focus>> {
    use t::KbDropBlockRequest_Dir as D;
    if src == target {
        return Ok(None);
    }
    let v = view(sp, page)?;
    let Some(tn) = v.find(target).cloned() else { return Ok(None) };
    let Some(ti) = v.children_of(&tn.parent_origin).iter().position(|n| n.origin == *target) else {
        return Ok(None);
    };
    // A row cannot go into itself.
    if v.find(src).and_then(|n| n.children.as_deref()).is_some_and(|c| find_in(c, target).is_some()) {
        return Ok(None);
    }
    let parent_vertical = tn.depth.saturating_sub(1) % 2 == 0;
    let horizontal = matches!(dir, D::Left | D::Right);
    let before = matches!(dir, D::Left | D::Top);
    if parent_vertical != horizontal {
        insert_child_at(sp, &v, &tn.parent_origin, src, ti + usize::from(!before))?;
    } else {
        // The container claims both, then takes the target's old slot (ti predates the move).
        let kids = if before { [*src, *target] } else { [*target, *src] };
        let cont = make_container(sp, &kids)?;
        insert_child_at(sp, &v, &tn.parent_origin, &cont, ti)?;
    }
    Ok(view(sp, page)?.find(src).map(|n| Focus { block: n.obj, caret: 0 }))
}

pub(crate) fn drop_to_end(sp: &mut SpaceState, page: &Id, src: &Id) -> HubResult<()> {
    let v = view(sp, page)?;
    let body = v.body()?;
    insert_child_at(sp, &v, &body, src, v.tree.len())
}

/// A table holding `rows`, as wide as its widest.
pub(crate) fn filled_table(sp: &mut SpaceState, rows: &[Vec<String>]) -> HubResult<Id> {
    let cols = rows.iter().map(|r| r.len()).max().unwrap_or(1).max(1);
    let table = new_table(sp, rows.len(), cols)?;
    for (origins, cells) in kb::table_cells(&sp.web, &table).into_iter().zip(rows) {
        for (origin, text) in origins.into_iter().zip(cells) {
            let cell = open_seq(sp, origin);
            insert_text(sp, &cell, 0, text)?;
        }
    }
    Ok(table)
}

/// One pasted block's text, kind, region and marks onto a (fresh or emptied) leaf.
fn shape(sp: &mut SpaceState, page: &Id, leaf: &Id, origin: &Id, b: &md::Block) -> HubResult<()> {
    if !b.table.is_empty() {
        let table = filled_table(sp, &b.table)?;
        insert_ref(sp, leaf, 0, table)?;
        return Ok(());
    }
    insert_text(sp, leaf, 0, &b.text)?;
    if !b.list_kind.is_empty() {
        put_string(sp, page, &kind_key(origin), b.list_kind)?;
    }
    let n = b.text.chars().count();
    if !b.region.is_empty() && n > 0 {
        mark(sp, leaf, 0, n, b.region, "", true)?;
        if b.region == "codeblock" && !b.lang.is_empty() {
            put_string(sp, page, &kind_key(origin), &format!("lang:{}", b.lang))?;
        }
    }
    for m in b.marks.iter().filter(|m| m.start < m.end && m.end <= n) {
        mark(sp, leaf, m.start, m.end, m.kind, "", true)?;
    }
    Ok(())
}

/// Parsed blocks land at the caret: after `block`, chained atom to atom, or before it; an empty `block` takes the first.
pub(crate) fn paste_markdown(sp: &mut SpaceState, page: &Id, block: &Id, caret16: usize, blocks: &[md::Block]) -> HubResult<Focus> {
    // Mid-block: the tail splits off first (keeping its marks), and the paste goes between.
    let full = text(sp, block)?;
    if caret16 > 0 && caret16 < u16_len(&full) && !full.chars().skip(chars_before_u16(&full, caret16)).any(|c| c == OBJ_CHAR) {
        split_block(sp, page, block, caret16)?;
    }
    let v = view(sp, page)?;
    let cur = v.leaves[v.leaf_index(block)?].clone();
    keep_block(sp, block)?;
    let cur_text = text(sp, block)?;
    let mut rest = blocks;
    if let Some(first) = blocks.first() {
        if cur_text.trim().is_empty() && !cur_text.contains(OBJ_CHAR) {
            remove(sp, block, 0, cur_text.chars().count())?;
            shape(sp, page, block, &cur.origin, first)?;
            rest = &blocks[1..];
        }
    }
    if caret16 == 0 && !cur_text.is_empty() && rest.len() == blocks.len() {
        // At the start of a block with something in it: above it, and the caret stays.
        for b in rest {
            let origin = random_origin()?;
            let at = position_of(sp, &cur.parent_obj, &cur.atom)?.unwrap_or(0);
            let leaf = open_seq(sp, origin);
            let atom = insert_ref(sp, &cur.parent_obj, at, origin)?;
            place(sp, &leaf, atom)?;
            shape(sp, page, &leaf, &origin, b)?;
        }
        return Ok(Focus { block: *block, caret: 0 });
    }
    let mut prev_atom = cur.atom;
    let mut last = *block;
    for b in rest {
        let origin = random_origin()?;
        let (leaf, atom) = link_leaf_after(sp, &cur.parent_obj, Some(prev_atom), origin)?;
        shape(sp, page, &leaf, &origin, b)?;
        prev_atom = atom;
        last = leaf;
    }
    Ok(Focus { block: last, caret: u16_len(&text(sp, &last)?) })
}

// --- comments ------------------------------------------------------------------------------------

/// A fresh thread seq whose origin tags an expanding `comment:<tag hex>` mark.
pub(crate) fn add_comment(sp: &mut SpaceState, block: &Id, start16: usize, end16: usize) -> HubResult<Id> {
    let (s, e) = char_range(sp, block, start16, end16)?;
    let tag = random_origin()?;
    open_seq(sp, tag);
    mark(sp, block, s, e, &format!("comment:{}", hex::encode(tag.0)), "on", false)?;
    Ok(tag)
}

/// Appends a message to thread `tag`: one line, `<lead> U+001F <author> U+001F <text>`, the lead
/// as in `append_log`. Line breaks and separators inside either part would split or
/// mis-attribute the line, so they become spaces.
pub(crate) fn reply_comment(sp: &mut SpaceState, tag: &Id, message: &str, author: &str) -> HubResult<()> {
    let flat = |s: &str| s.replace(['\n', '\r', kb::AUTHOR_SEP], " ").trim().to_string();
    let message = flat(message);
    if message.is_empty() {
        return Err(HubError::invalid("an empty message"));
    }
    let (lead, author, sep) = (random_lead()?, flat(author), kb::AUTHOR_SEP);
    let thread = open_seq(sp, *tag);
    let at = len(sp, &thread)?;
    insert_text(sp, &thread, at, &format!("{lead}{sep}{author}{sep}{message}\n"))
}

pub(crate) fn resolve_comment(sp: &mut SpaceState, page: &Id, tag: &Id) -> HubResult<()> {
    let kind = format!("comment:{}", hex::encode(tag.0));
    for (obj, s, e) in kb::comment_ranges(&sp.web, page, tag)? {
        unmark(sp, &obj, s, e, &kind)?;
    }
    Ok(())
}

// --- boards (the canvas) -------------------------------------------------------------------------
//
// Conventions (contracts/nool_module.cddl, "kb canvas"): a board is a page kv with `kind` =
// "board" (or any page with subpages); a card's position is `pos:<origin hex>` = "x,y" on its
// board's kv; a document's reference on another board is `ref:<origin hex>` = "x,y" there. Each
// structure gesture appends one line to the board log seq.

/// Who a logged gesture is by (the writer's handle) and when (unix ms).
pub(crate) struct Actor<'a> {
    pub author: &'a str,
    pub at_ms: u64,
}

fn kind_name(sp: &SpaceState, tree: &[kb::TreeNode], obj: &Id) -> &'static str {
    if kb::is_board(&sp.web, &kb::with_children(tree), obj) { "board" } else { "doc" }
}

/// Appends one line to the board log: `<author> U+001F <unix ms> U+001F <json>`.
#[allow(clippy::too_many_arguments)]
fn log(
    sp: &mut SpaceState,
    actor: &Actor,
    op: &str,
    node: &kb::TreeNode,
    kind: &str,
    from: Option<Id>,
    to: Option<Id>,
    at: Option<(i32, i32)>,
) -> HubResult<()> {
    let mut entry = serde_json::json!({
        "op": op,
        "node": hex::encode(node.obj.0),
        "title": node.title(),
        "kind": kind,
    });
    if let Some(from) = from {
        entry["from"] = hex::encode(from.0).into();
    }
    if let Some(to) = to {
        entry["to"] = hex::encode(to.0).into();
    }
    if let Some((x, y)) = at {
        entry["x"] = x.into();
        entry["y"] = y.into();
    }
    append_log(sp, actor, &entry)
}

/// A board-log line about the root board itself (no page of its own).
fn log_root(sp: &mut SpaceState, actor: &Actor, op: &str) -> HubResult<()> {
    let entry = serde_json::json!({
        "op": op,
        "node": hex::encode(kb::ws_obj().0),
        "title": "Root",
        "kind": "board",
    });
    append_log(sp, actor, &entry)
}

/// What an appended line starts with: hashseq content-addresses each character, so two peers
/// appending the same text after the same line at once (one person on two devices, in the same
/// ms) write the same ops and merge into one; the lines would then share a head and one would
/// lose it. The lead diverges at once, and a shared prefix only ever eats lead characters.
fn random_lead() -> HubResult<String> {
    let mut nonce = [0u8; 4];
    getrandom::getrandom(&mut nonce).map_err(|e| HubError::failed(format!("no randomness: {e}")))?;
    Ok(hex::encode(nonce))
}

fn append_log(sp: &mut SpaceState, actor: &Actor, entry: &serde_json::Value) -> HubResult<()> {
    append_line(sp, kb::board_log_origin(), actor, entry)
}

/// One line at the end of the log at `origin`.
pub(crate) fn append_line(sp: &mut SpaceState, origin: Id, actor: &Actor, entry: &serde_json::Value) -> HubResult<()> {
    let author = actor.author.replace(['\n', '\r', kb::AUTHOR_SEP], " ").trim().to_string();
    let sep = kb::AUTHOR_SEP;
    let lead = random_lead()?;
    let line = format!("{lead}{sep}{author}{sep}{}{sep}{entry}\n", actor.at_ms);
    let log = open_seq(sp, origin);
    let at = len(sp, &log)?;
    insert_text(sp, &log, at, &line)
}

fn find_node<'a>(tree: &'a [kb::TreeNode], obj: &Id) -> HubResult<&'a kb::TreeNode> {
    tree.iter().find(|n| n.obj == *obj).ok_or_else(|| HubError::not_found("no such page"))
}

/// The board a gesture names: the root (absent, or the workspace kv) or a page in the tree.
fn board_of(sp: &mut SpaceState, tree: &[kb::TreeNode], board: Option<Id>) -> HubResult<Id> {
    let ws = kb::ws_obj();
    match board {
        None => {}
        Some(b) if b == ws => {}
        Some(b) => {
            find_node(tree, &b).map_err(|_| HubError::not_found("no such board"))?;
            return Ok(b);
        }
    }
    sp.web.create_kv(kb::ws_origin());
    Ok(ws)
}

/// Writes a position key unless it already holds exactly that. Answers whether it wrote.
fn put_pos(sp: &mut SpaceState, board: &Id, key: &str, x: i32, y: i32) -> HubResult<bool> {
    if kb::read_pos(&sp.web, board, key) == Some(((x, y), false)) {
        return Ok(false);
    }
    put_string(sp, board, key, &kb::fmt_pos(x, y))?;
    Ok(true)
}

fn has_key(sp: &SpaceState, board: &Id, key: &str) -> bool {
    sp.web.kv(board).is_some_and(|kv| !matches!(kv.read(&Value::String(key.into())), Read::Absent))
}

/// A board on `parent` (the root when absent) at `at`, or laid out by the view when absent: a
/// page kv marked `kind` = "board", with no body.
pub(crate) fn create_board(sp: &mut SpaceState, parent: Option<Id>, at: Option<(i32, i32)>, actor: &Actor) -> HubResult<Id> {
    let tree = kb::tree_walk(&sp.web);
    let parent = board_of(sp, &tree, parent)?;
    let board = new_page_kv(sp, Some(parent))?;
    put_string(sp, &board, "kind", "board")?;
    created(sp, &board, parent, at, actor)?;
    Ok(board)
}

/// A document (as `create_page`) on `parent` (the root when absent) at `at`, or laid out by
/// the view when absent.
pub(crate) fn create_doc(sp: &mut SpaceState, parent: Option<Id>, at: Option<(i32, i32)>, actor: &Actor) -> HubResult<Id> {
    let tree = kb::tree_walk(&sp.web);
    let parent = board_of(sp, &tree, parent)?;
    let page = create_page(sp, Some(parent))?;
    created(sp, &page, parent, at, actor)?;
    Ok(page)
}

fn created(sp: &mut SpaceState, page: &Id, parent: Id, at: Option<(i32, i32)>, actor: &Actor) -> HubResult<()> {
    if let Some((x, y)) = at {
        let origin = sp.web.kv(page).expect("just created").origin();
        put_pos(sp, &parent, &kb::pos_key(&origin), x, y)?;
    }
    let tree = kb::tree_walk(&sp.web);
    let kind = kind_name(sp, &tree, page);
    log(sp, actor, "create", find_node(&tree, page)?, kind, None, Some(parent), at)
}

/// Hands `board`'s own children back to the view's layout: every stored position on it reads
/// as unplaced (kb::AUTO_POS). One board-log line, on the board itself; nothing when every
/// child is already unplaced.
pub(crate) fn tidy(sp: &mut SpaceState, board: Option<Id>, actor: &Actor) -> HubResult<()> {
    let tree = kb::tree_walk(&sp.web);
    let board = board_of(sp, &tree, board)?;
    let mut changed = false;
    for n in tree.iter().filter(|n| n.parent.unwrap_or_else(kb::ws_obj) == board) {
        let key = kb::pos_key(&n.origin);
        if kb::read_pos(&sp.web, &board, &key).is_some() {
            put_string(sp, &board, &key, kb::AUTO_POS)?;
            changed = true;
        }
    }
    if !changed {
        return Ok(());
    }
    match tree.iter().find(|n| n.obj == board) {
        Some(b) => {
            let kind = kind_name(sp, &tree, &board);
            log(sp, actor, "tidy", b, kind, None, None, None)
        }
        // The root board is no page: log it under the workspace's own name.
        None => log_root(sp, actor, "tidy"),
    }
}

/// Puts `child` at (x, y) on `board`: its own position where it sits (its parent, or the root
/// for an unplaced node), else its reference's.
pub(crate) fn set_pos(sp: &mut SpaceState, board: &Id, child: &Id, x: i32, y: i32, actor: &Actor) -> HubResult<()> {
    let tree = kb::tree_walk(&sp.web);
    let board = board_of(sp, &tree, Some(*board))?;
    let n = find_node(&tree, child)?;
    let key = if n.parent.unwrap_or_else(kb::ws_obj) == board {
        kb::pos_key(&n.origin)
    } else if has_key(sp, &board, &kb::ref_key(&n.origin)) {
        kb::ref_key(&n.origin)
    } else {
        return Err(HubError::not_found("the page is not on that board"));
    };
    if put_pos(sp, &board, &key, x, y)? {
        let kind = kind_name(sp, &tree, child);
        log(sp, actor, "move", n, kind, None, Some(board), Some((x, y)))?;
    }
    Ok(())
}

/// Moves `node` onto `board` at (x, y): a fresh link in the board's children list and a claim
/// overwriting every current placement head (so a conflicted or looped node settles). Refused
/// with "loop" when `board` is `node` or sits under it, by claimed placement (so a looped
/// node cannot be moved into the rest of its own loop).
pub(crate) fn reparent(sp: &mut SpaceState, node: &Id, board: &Id, x: i32, y: i32, actor: &Actor) -> HubResult<()> {
    let tree = kb::tree_walk(&sp.web);
    let n = find_node(&tree, node)?;
    let board = board_of(sp, &tree, Some(*board))?;
    let claimed: std::collections::HashMap<Id, Option<Id>> = tree.iter().map(|t| (t.obj, t.claimed)).collect();
    let mut at = Some(board);
    let mut seen = std::collections::HashSet::new();
    while let Some(a) = at {
        if a == *node {
            return Err(HubError::invalid("loop"));
        }
        if !seen.insert(a) {
            break;
        }
        at = claimed.get(&a).copied().flatten();
    }
    let kind = kind_name(sp, &tree, node);
    let origin = n.origin;
    if n.parent == Some(board) && !n.conflicted && !n.orphan {
        // Settled there already: a position change only.
        if put_pos(sp, &board, &kb::pos_key(&origin), x, y)? {
            log(sp, actor, "move", n, kind, None, Some(board), Some((x, y)))?;
        }
        return Ok(());
    }
    let list = open_seq(sp, kb::children_list_origin(&board));
    let slot = len(sp, &list)?;
    let elem = insert_ref(sp, &list, slot, origin)?;
    place(sp, node, elem)?; // overwrites every head this replica sees
    put_pos(sp, &board, &kb::pos_key(&origin), x, y)?;
    let rk = kb::ref_key(&origin);
    if has_key(sp, &board, &rk) {
        del_key(sp, &board, &rk)?;
    }
    log(sp, actor, "reparent", n, kind, n.parent, Some(board), Some((x, y)))
}

/// Puts document `doc` on `board` as a reference at (x, y).
pub(crate) fn add_ref(sp: &mut SpaceState, board: &Id, doc: &Id, x: i32, y: i32, actor: &Actor) -> HubResult<()> {
    let tree = kb::tree_walk(&sp.web);
    let board = board_of(sp, &tree, Some(*board))?;
    let n = find_node(&tree, doc)?;
    let parents = kb::with_children(&tree);
    if kb::is_board(&sp.web, &parents, doc) {
        return Err(HubError::invalid("a board sits on one board only"));
    }
    if !kb::is_board(&sp.web, &parents, &board) {
        return Err(HubError::invalid("not a board"));
    }
    if n.parent == Some(board) {
        return Err(HubError::invalid("the document is already on that board"));
    }
    if put_pos(sp, &board, &kb::ref_key(&n.origin), x, y)? {
        log(sp, actor, "ref_add", n, "doc", None, Some(board), Some((x, y)))?;
    }
    Ok(())
}

/// Takes `doc`'s reference off `board`; nothing when there is none.
pub(crate) fn remove_ref(sp: &mut SpaceState, board: &Id, doc: &Id, actor: &Actor) -> HubResult<()> {
    let tree = kb::tree_walk(&sp.web);
    let board = board_of(sp, &tree, Some(*board))?;
    let n = find_node(&tree, doc)?;
    let key = kb::ref_key(&n.origin);
    if !has_key(sp, &board, &key) {
        return Ok(());
    }
    del_key(sp, &board, &key)?;
    log(sp, actor, "ref_remove", n, "doc", Some(board), None, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::space;

    fn ws_page(sp: &mut SpaceState) -> (Id, Id) {
        let page = create_page(sp, None).unwrap();
        let first = view(sp, &page).unwrap().leaves[0].obj;
        (page, first)
    }

    fn texts(sp: &SpaceState, page: &Id) -> Vec<String> {
        view(sp, page).unwrap().leaves.iter().map(|l| text(sp, &l.obj).unwrap()).collect()
    }

    #[test]
    fn utf16_positions_floor_into_chars() {
        let s = "a😀b";
        assert_eq!(chars_before_u16(s, 0), 0);
        assert_eq!(chars_before_u16(s, 1), 1);
        assert_eq!(chars_before_u16(s, 2), 1); // inside the pair
        assert_eq!(chars_before_u16(s, 3), 2);
        assert_eq!(chars_before_u16(s, 99), 3);
    }

    #[test]
    fn a_new_page_is_in_the_tree_with_one_empty_block() {
        let mut sp = space::in_memory();
        let (page, first) = ws_page(&mut sp);
        let tree = kb::page_tree(&sp.web);
        assert_eq!(tree.len(), 1);
        assert_eq!(core_id(&tree[0].obj), page);
        // What an empty title looks like is the view's to say: a word put here comes back as text.
        assert_eq!(tree[0].title, "");
        set_title(&mut sp, &page, "Plan", None).unwrap();
        set_title(&mut sp, &page, "", None).unwrap();
        assert_eq!(kb::page_tree(&sp.web)[0].title, "");
        assert_eq!(texts(&sp, &page), vec![String::new()]);
        assert_eq!(text(&sp, &first).unwrap(), "");
    }

    #[test]
    fn typing_splitting_and_joining_round_trip() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "héllo 😀 world").unwrap();
        // Split after the emoji (UTF-16: "héllo " = 6, emoji = 2).
        let f = split_block(&mut sp, &page, &b0, 8).unwrap();
        assert_eq!(texts(&sp, &page), vec!["héllo 😀", " world"]);
        assert_eq!(f.caret, 0);
        let back = join_block(&mut sp, &page, &f.block).unwrap().unwrap();
        assert_eq!(back, Focus { block: b0, caret: 8 });
        assert_eq!(texts(&sp, &page), vec!["héllo 😀 world"]);
        // A replace over the emoji.
        edit(&mut sp, &b0, 6, 2, ":)").unwrap();
        assert_eq!(texts(&sp, &page), vec!["héllo :) world"]);
    }

    #[test]
    fn list_items_continue_and_end() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        set_block_kind(&mut sp, &page, &b0, "bullet").unwrap();
        edit(&mut sp, &b0, 0, 0, "one").unwrap();
        let f = split_block(&mut sp, &page, &b0, 3).unwrap();
        let v = view(&sp, &page).unwrap();
        assert_eq!(v.leaves.iter().map(|l| l.kind.as_str()).collect::<Vec<_>>(), ["bullet", "bullet"]);
        // Enter on the empty item ends the list in place.
        let g = split_block(&mut sp, &page, &f.block, 0).unwrap();
        assert_eq!(g, Focus { block: f.block, caret: 0 });
        assert_eq!(view(&sp, &page).unwrap().leaves[1].kind, "");
    }

    #[test]
    fn moving_and_dropping_blocks_reorders_and_wraps() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "a").unwrap();
        let b1 = insert_block(&mut sp, &page, Some(b0), "").unwrap().block;
        edit(&mut sp, &b1, 0, 0, "b").unwrap();
        move_block(&mut sp, &page, &b1, -1).unwrap().unwrap();
        assert_eq!(texts(&sp, &page), vec!["b", "a"]);

        // Dropping "a" on the right of "b" wraps both in a container; dropping it back to
        // the end leaves a row of one, which is just that block.
        let origin = |sp: &SpaceState, b: &Id| seq(sp, b).unwrap().origin();
        let (oa, ob) = (origin(&sp, &b0), origin(&sp, &b1));
        drop_block(&mut sp, &page, &oa, &ob, &t::KbDropBlockRequest_Dir::Right).unwrap();
        let v = view(&sp, &page).unwrap();
        assert_eq!(v.tree.len(), 1);
        assert_eq!(v.tree[0].children.as_ref().map(Vec::len), Some(2));
        drop_to_end(&mut sp, &page, &oa).unwrap();
        let v = view(&sp, &page).unwrap();
        assert!(v.tree.iter().all(|n| n.children.is_none()), "{:?}", v.tree);
        assert_eq!(texts(&sp, &page), vec!["b", "a"]);
    }

    #[test]
    fn split_and_join_carry_marks_and_comments() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "hello world").unwrap();
        mark_range(&mut sp, &b0, 6, 11, "bold", "on").unwrap();
        add_comment(&mut sp, &b0, 6, 11).unwrap();
        let kinds = |sp: &SpaceState, b: &Id| {
            let mut k: Vec<(usize, usize, String)> =
                live_marks(sp, b, 0, len(sp, b).unwrap()).unwrap().into_iter().map(|m| (m.start, m.end, m.kind)).collect();
            k.sort();
            k
        };
        let threads = |sp: &SpaceState| kb::comments(&sp.web, &page).unwrap().len();

        let f = split_block(&mut sp, &page, &b0, 6).unwrap();
        assert_eq!(texts(&sp, &page), vec!["hello ", "world"]);
        let k = kinds(&sp, &f.block);
        assert!(k.iter().any(|m| m == &(0, 5, "bold".to_string())), "{k:?}");
        assert!(k.iter().any(|m| m.2.starts_with("comment:") && (m.0, m.1) == (0, 5)), "{k:?}");
        assert_eq!(threads(&sp), 1);

        join_block(&mut sp, &page, &f.block).unwrap();
        assert_eq!(texts(&sp, &page), vec!["hello world"]);
        let k = kinds(&sp, &b0);
        assert!(k.iter().any(|m| m == &(6, 11, "bold".to_string())), "{k:?}");
        assert_eq!(threads(&sp), 1);
    }

    #[test]
    fn alt_up_inside_a_side_by_side_pair_keeps_the_pair() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "a").unwrap();
        let b1 = insert_block(&mut sp, &page, Some(b0), "").unwrap().block;
        edit(&mut sp, &b1, 0, 0, "b").unwrap();
        let b2 = insert_block(&mut sp, &page, Some(b1), "").unwrap().block;
        edit(&mut sp, &b2, 0, 0, "c").unwrap();
        let origin = |sp: &SpaceState, b: &Id| seq(sp, b).unwrap().origin();
        let (oa, ob) = (origin(&sp, &b0), origin(&sp, &b1));
        drop_block(&mut sp, &page, &ob, &oa, &t::KbDropBlockRequest_Dir::Right).unwrap(); // [a,b],c
        move_block(&mut sp, &page, &b1, -1).unwrap().unwrap(); // [b,a],c
        let v = view(&sp, &page).unwrap();
        assert_eq!(v.tree.len(), 2, "{:?}", v.tree);
        assert_eq!(v.tree[0].children.as_ref().map(Vec::len), Some(2));
        assert_eq!(texts(&sp, &page), vec!["b", "a", "c"]);
    }

    #[test]
    fn joining_away_one_of_a_pair_unwraps_the_container() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "a").unwrap();
        let b1 = insert_block(&mut sp, &page, Some(b0), "").unwrap().block;
        let origin = |sp: &SpaceState, b: &Id| seq(sp, b).unwrap().origin();
        let (oa, ob) = (origin(&sp, &b0), origin(&sp, &b1));
        drop_block(&mut sp, &page, &ob, &oa, &t::KbDropBlockRequest_Dir::Right).unwrap();
        join_block(&mut sp, &page, &b1).unwrap(); // empty: removed
        let v = view(&sp, &page).unwrap();
        assert!(v.tree.iter().all(|n| n.children.is_none()), "{:?}", v.tree);
        assert_eq!(texts(&sp, &page), vec!["a"]);
    }

    #[test]
    fn markdown_pastes_at_the_caret() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "headtail").unwrap();
        let f = paste_markdown(&mut sp, &page, &b0, 4, &md::parse("one\n\ntwo")).unwrap();
        assert_eq!(texts(&sp, &page), vec!["head", "one", "two", "tail"]);
        let v = view(&sp, &page).unwrap();
        assert_eq!(f, Focus { block: v.leaves[2].obj, caret: 3 });
    }

    // Caught live: Enter at the end of a pasted numbered list, Enter again to leave it, then a
    // paste — the pasted blocks landed between the second and third items.
    #[test]
    fn paste_after_leaving_a_list_lands_after_it() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        let f = paste_markdown(&mut sp, &page, &b0, 0, &md::parse("Intro\n\n1. one\n2. two\n3. three\n")).unwrap();
        assert_eq!(texts(&sp, &page), vec!["Intro", "one", "two", "three"]);
        let f = split_block(&mut sp, &page, &f.block, 5).unwrap();
        let f = split_block(&mut sp, &page, &f.block, 0).unwrap(); // leaves the list
        assert_eq!(texts(&sp, &page), vec!["Intro", "one", "two", "three", ""]);
        paste_markdown(&mut sp, &page, &f.block, 0, &md::parse("## After\n\ntext\n")).unwrap();
        assert_eq!(texts(&sp, &page), vec!["Intro", "one", "two", "three", "## After", "text"]);
    }

    #[test]
    fn a_pasted_pipe_table_is_a_table() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        paste_markdown(&mut sp, &page, &b0, 0, &md::parse("Before\n\n| A | B |\n| - | - |\n| 1 | 2 |\n\nAfter\n")).unwrap();
        let v = view(&sp, &page).unwrap();
        assert_eq!(v.leaves.len(), 3);
        assert_eq!(text(&sp, &v.leaves[0].obj).unwrap(), "Before");
        assert_eq!(text(&sp, &v.leaves[1].obj).unwrap(), OBJ_CHAR.to_string());
        assert_eq!(text(&sp, &v.leaves[2].obj).unwrap(), "After");
        let r = kb::page_blocks(&sp.web, &page).unwrap();
        match &r.leaves[1].embeds[0] {
            t::KbEmbed::Table(tb) => {
                let rows: Vec<Vec<String>> =
                    tb.rows.iter().map(|row| row.iter().map(|c| c.text.clone()).collect()).collect();
                assert_eq!(rows, vec![vec!["A", "B"], vec!["1", "2"]]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_table_pasted_over_a_cleared_block_replaces_it() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        paste_markdown(&mut sp, &page, &b0, 0, &md::parse("Intro\n\n| H | I |\n\nAfter\n")).unwrap();
        let v = view(&sp, &page).unwrap();
        let mid = v.leaves[1].obj;
        let n = u16_len(&text(&sp, &mid).unwrap());
        edit(&mut sp, &mid, 0, n, "").unwrap();
        paste_markdown(&mut sp, &page, &mid, 0, &md::parse("| H | I |\n| - | - |\n| 1 | 2 |\n")).unwrap();
        let v = view(&sp, &page).unwrap();
        let texts: Vec<String> = v.leaves.iter().map(|l| text(&sp, &l.obj).unwrap()).collect();
        assert_eq!(texts, vec!["Intro".to_string(), OBJ_CHAR.to_string(), "After".to_string()]);
    }

    #[test]
    fn pages_nest_move_and_delete() {
        let mut sp = space::in_memory();
        let a = create_page(&mut sp, None).unwrap();
        let b = create_page(&mut sp, None).unwrap();
        let c = create_page(&mut sp, Some(a)).unwrap();
        let order = |sp: &SpaceState| kb::page_tree(&sp.web).iter().map(|p| core_id(&p.obj)).collect::<Vec<_>>();
        assert_eq!(order(&sp), vec![a, c, b]);
        move_page(&mut sp, &b, &a, &t::KbMovePageRequest_Zone::Above).unwrap();
        assert_eq!(order(&sp), vec![b, a, c]);
        move_page(&mut sp, &a, &c, &t::KbMovePageRequest_Zone::Into).unwrap(); // own subtree: no-op
        assert_eq!(order(&sp), vec![b, a, c]);
        set_title(&mut sp, &c, "Child", None).unwrap();
        // Deleting a parent leaves its subpages claimed under a detached page: they surface as
        // orphans rather than vanish.
        delete_page(&mut sp, &a, None).unwrap();
        assert_eq!(order(&sp), vec![b, c]);
        assert!(kb::page_tree(&sp.web)[1].orphan);
    }

    #[test]
    fn paste_comment_and_resolve() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        let f = paste_markdown(&mut sp, &page, &b0, 0, &md::parse("# Hi\n\n- **x** y\n")).unwrap();
        assert_eq!(texts(&sp, &page), vec!["# Hi", "x y"]);
        assert_eq!(f.caret, 3);
        let tag = add_comment(&mut sp, &f.block, 0, 1).unwrap();
        reply_comment(&mut sp, &tag, " looks good ", "ana").unwrap();
        reply_comment(&mut sp, &tag, "two\nlines", "").unwrap();
        reply_comment(&mut sp, &tag, "sep\u{1F}in text", "b\u{1F}o\nb").unwrap();
        let threads = kb::comments(&sp.web, &page).unwrap();
        assert_eq!(threads.len(), 1);
        let msgs: Vec<(&str, &str)> =
            threads[0].messages.iter().map(|m| (m.author.as_str(), m.text.as_str())).collect();
        assert_eq!(
            msgs,
            vec![("ana", "looks good"), ("", "two lines"), ("b o b", "sep in text")],
            "one line per message, attributed when signed"
        );
        assert_eq!((threads[0].fragments[0].start, threads[0].fragments[0].end), (0, 1));
        resolve_comment(&mut sp, &page, &tag).unwrap();
        assert!(kb::comments(&sp.web, &page).unwrap().is_empty());
    }

    #[test]
    fn tables_and_images_embed() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "t").unwrap();
        insert_table(&mut sp, &b0, 1).unwrap();
        let r = kb::page_blocks(&sp.web, &page).unwrap();
        let table = match &r.leaves[0].embeds[0] {
            t::KbEmbed::Table(tb) => core_id(&tb.payload),
            other => panic!("{other:?}"),
        };
        table_add_row(&mut sp, &table).unwrap();
        table_add_col(&mut sp, &table).unwrap();
        let r = kb::page_blocks(&sp.web, &page).unwrap();
        match &r.leaves[0].embeds[0] {
            t::KbEmbed::Table(tb) => {
                assert_eq!(tb.index, 1);
                assert_eq!((tb.rows.len(), tb.rows[0].len()), (3, 3));
            }
            other => panic!("{other:?}"),
        }
        let mut png = vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
        png.resize(64, 0);
        insert_image(&mut sp, &page, &b0, &Value::Bytes(png)).unwrap();
        let v = view(&sp, &page).unwrap();
        assert_eq!(v.leaves.len(), 2, "a non-empty block gets the image below it");
        // The card's outline carries the image in place, as a line of its own.
        let lines = card(&sp, &page).outline;
        let kinds: Vec<_> = lines.iter().map(|l| (l.kind.clone(), l.artifact.is_some())).collect();
        assert_eq!(kinds, vec![(t::KbOutlineLine_Kind::P, false), (t::KbOutlineLine_Kind::Img, true)]);
        assert!(insert_image(&mut sp, &page, &b0, &Value::Bytes(vec![1; 64])).is_err());
    }

    /// The outline as text: a row in brackets, its columns split by bars.
    fn sketch(lines: &[t::KbOutlineLine]) -> String {
        use t::KbOutlineLine_Kind as K;
        let one = |l: &t::KbOutlineLine| {
            let kids = l.children.as_deref().unwrap_or_default();
            match l.kind {
                K::Row => {
                    let cols: Vec<_> = kids.iter().map(|c| sketch(std::slice::from_ref(c))).collect();
                    format!("[{}]", cols.join(" | "))
                }
                K::Col => sketch(kids),
                K::Img => "img".into(),
                _ => l.text.clone(),
            }
        };
        lines.iter().map(one).collect::<Vec<_>>().join(", ")
    }

    #[test]
    fn a_cards_outline_keeps_blocks_side_by_side() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        edit(&mut sp, &a, 0, 0, "a").unwrap();
        let add = |sp: &mut SpaceState, text: &str| {
            let f = append_block(sp, &page).unwrap();
            edit(sp, &f.block, 0, 0, text).unwrap();
            f.block
        };
        let (b, c) = (add(&mut sp, "b"), add(&mut sp, "c"));
        add(&mut sp, "d");
        let drop = |sp: &mut SpaceState, src: &Id, target: &Id, dir| {
            let v = view(sp, &page).unwrap();
            let origin = |o: &Id| v.leaves.iter().find(|l| l.obj == *o).unwrap().origin;
            let (s, t) = (origin(src), origin(target));
            drop_block(sp, &page, &s, &t, &dir).unwrap();
        };
        use t::KbDropBlockRequest_Dir as D;
        drop(&mut sp, &b, &a, D::Right);
        assert_eq!(sketch(&card(&sp, &page).outline), "[a | b], c, d");
        drop(&mut sp, &c, &b, D::Bottom);
        assert_eq!(sketch(&card(&sp, &page).outline), "[a | b, c], d");

        // A tall column takes nothing from the one beside it, nor the row from its neighbours.
        edit(&mut sp, &b, 0, 1, "").unwrap();
        edit(&mut sp, &c, 0, 1, "").unwrap();
        assert_eq!(sketch(&card(&sp, &page).outline), "a, d", "empty columns are left out");
        let mut last = b;
        for i in 0..10 {
            edit(&mut sp, &last, 0, 0, &format!("b{i}")).unwrap();
            let end = format!("b{i}").len();
            last = split_block(&mut sp, &page, &last, end).unwrap().block;
        }
        assert_eq!(sketch(&card(&sp, &page).outline), "[a | b0, b1, b2, b3, b4, b5, b6, b7]");
    }

    #[test]
    fn a_cards_outline_names_the_pages_it_links_to() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        let (other, _) = ws_page(&mut sp);
        set_title(&mut sp, &other, "Mix", None).unwrap();
        edit(&mut sp, &a, 0, 0, "cover for the .").unwrap();
        insert_page_link(&mut sp, &a, 14, &other).unwrap();
        assert_eq!(sketch(&card(&sp, &page).outline), "cover for the Mix.");
    }

    // --- two people at once ---

    /// xorshift: the same run for the same seed.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 16) as usize % n.max(1)
        }
    }

    /// One gesture a person could make on what `sp` shows. Text only ever moves; `next` is the
    /// next character nobody has typed yet.
    fn gesture(sp: &mut SpaceState, page: &Id, rng: &mut Rng, next: &mut u32) -> String {
        use t::KbDropBlockRequest_Dir as D;
        let v = view(sp, page).unwrap();
        let all: Vec<Leaf> = v.leaves.clone();
        let one = all[rng.below(all.len())].clone();
        let mut nodes: Vec<&Node> = v.tree.iter().collect();
        let mut i = 0;
        while i < nodes.len() {
            nodes.extend(nodes[i].children.iter().flatten());
            i += 1;
        }
        let (src, target) = (nodes[rng.below(nodes.len())].origin, all[rng.below(all.len())].origin);
        let n = u16_len(&text(sp, &one.obj).unwrap());
        let mut typed = || {
            *next += 1;
            char::from_u32(0x4E00 + *next).unwrap().to_string()
        };
        match rng.below(12) {
            0..=3 => {
                let c = typed();
                edit(sp, &one.obj, rng.below(n + 1), 0, &c).unwrap();
                format!("type {c}")
            }
            4 | 5 => {
                split_block(sp, page, &one.obj, rng.below(n + 1)).unwrap();
                "split".into()
            }
            6 | 7 => {
                join_block(sp, page, &one.obj).unwrap();
                "join".into()
            }
            8 => {
                move_block(sp, page, &one.obj, if rng.below(2) == 0 { 1 } else { -1 }).unwrap();
                "move".into()
            }
            9 | 10 => {
                let dir = [D::Left, D::Right, D::Top, D::Bottom][rng.below(4)].clone();
                let what = format!("drop {:02x} on {:02x} {dir:?}", src.0[0], target.0[0]);
                drop_block(sp, page, &src, &target, &dir).unwrap();
                what
            }
            _ => {
                let (a, b) = (typed(), typed());
                paste_markdown(sp, page, &one.obj, rng.below(n + 1), &md::parse(&format!("{a}\n\n- {b}"))).unwrap();
                format!("paste {a} {b}")
            }
        }
    }

    fn shape_of(nodes: &[Node]) -> String {
        nodes
            .iter()
            .map(|n| match &n.children {
                Some(c) => format!("[{}]", shape_of(c)),
                None => format!("{:02x}{:02x}", n.origin.0[0], n.origin.0[1]),
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn whatever_two_people_do_at_once_nothing_is_lost() {
        for seed in 1..=400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut base = space::in_memory();
            let (page, b0) = ws_page(&mut base);
            edit(&mut base, &b0, 0, 0, "start").unwrap();
            let mut next = 0;
            let mut said = Vec::new();
            for _ in 0..rng.below(8) {
                said.push(gesture(&mut base, &page, &mut rng, &mut next));
            }
            for round in 0..4 {
                said.push(format!("-- {round}: {}", shape_of(&view(&base, &page).unwrap().tree)));
                let was = kb::page_blocks(&base.web, &page).unwrap();
                let someone = Actor { author: "ann", at_ms: 0 };
                let version = crate::version::commit(&mut base, &page, None, usize::MAX, &someone, "").unwrap();
                let turns = [1 + rng.below(4), 1 + rng.below(4)];
                let mut each = [space::in_memory_with(base.web.clone()), space::in_memory_with(base.web.clone())];
                for (who, sp) in each.iter_mut().enumerate() {
                    for _ in 0..turns[who] {
                        said.push(format!("{who}: {}", gesture(sp, &page, &mut rng, &mut next)));
                    }
                }
                let [mut a, mut b] = each;
                let web = a.web.clone();
                a.web.merge(b.web.clone());
                b.web.merge(web);
                let (va, vb) = (view(&a, &page).unwrap(), view(&b, &page).unwrap());
                assert_eq!(shape_of(&va.tree), shape_of(&vb.tree), "seed {seed}: {said:#?}");
                assert_eq!(texts(&a, &page), texts(&b, &page), "seed {seed}");
                assert_eq!(crate::version::shown(&mut a, &page, &version).unwrap().render, was, "seed {seed}: {said:#?}");
                let shown = texts(&a, &page).concat();
                for c in "start".chars().chain((1..=next).map(|n| char::from_u32(0x4E00 + n).unwrap())) {
                    assert!(shown.contains(c), "seed {seed}: {c} is gone: {:?} after {said:#?}", texts(&a, &page));
                }
                base = a;
            }
        }
    }

    #[test]
    fn a_block_split_off_in_a_row_that_empties_is_still_there() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        edit(&mut sp, &a, 0, 0, "a").unwrap();
        let b = append_block(&mut sp, &page).unwrap().block;
        edit(&mut sp, &b, 0, 0, "bc").unwrap();
        let origin = |sp: &SpaceState, o: &Id| seq(sp, o).unwrap().origin();
        let (oa, ob) = (origin(&sp, &a), origin(&sp, &b));
        drop_block(&mut sp, &page, &ob, &oa, &t::KbDropBlockRequest_Dir::Right).unwrap();
        let (x, y) = concurrently(
            &sp,
            |sp| drop_to_end(sp, &page, &oa).unwrap(),
            |sp| {
                split_block(sp, &page, &b, 1).unwrap();
            },
        );
        assert_eq!(texts(&x, &page), vec!["b", "c", "a"]);
        assert_eq!(texts(&y, &page), vec!["b", "c", "a"]);
    }

    #[test]
    fn rows_dragged_into_each_other_stay_on_the_page() {
        let mut sp = space::in_memory();
        let (page, first) = ws_page(&mut sp);
        edit(&mut sp, &first, 0, 0, "a").unwrap();
        for text in ["b", "c", "d"] {
            let f = append_block(&mut sp, &page).unwrap();
            edit(&mut sp, &f.block, 0, 0, text).unwrap();
        }
        let o: Vec<Id> = view(&sp, &page).unwrap().leaves.iter().map(|l| l.origin).collect();
        use t::KbDropBlockRequest_Dir as D;
        drop_block(&mut sp, &page, &o[1], &o[0], &D::Right).unwrap();
        drop_block(&mut sp, &page, &o[3], &o[2], &D::Right).unwrap();
        let rows: Vec<Id> = view(&sp, &page).unwrap().tree.iter().map(|n| n.origin).collect();
        assert!(drop_block(&mut sp, &page, &rows[0], &o[1], &D::Bottom).unwrap().is_none(), "into itself");
        let (x, y) = concurrently(
            &sp,
            |sp| {
                drop_block(sp, &page, &rows[0], &o[2], &D::Bottom).unwrap();
            },
            |sp| {
                drop_block(sp, &page, &rows[1], &o[0], &D::Bottom).unwrap();
            },
        );
        let mut all = texts(&x, &page);
        assert_eq!(all, texts(&y, &page));
        all.sort();
        assert_eq!(all, vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn writing_in_a_block_a_peer_joins_away_is_kept() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        edit(&mut sp, &a, 0, 0, "one ").unwrap();
        let b = append_block(&mut sp, &page).unwrap().block;
        edit(&mut sp, &b, 0, 0, "two").unwrap();
        let (mut x, y) = concurrently(
            &sp,
            |sp| {
                join_block(sp, &page, &b).unwrap();
            },
            |sp| edit(sp, &b, 3, 0, " three").unwrap(),
        );
        assert_eq!(texts(&x, &page), vec!["one two", " three"]);
        assert_eq!(texts(&y, &page), vec!["one two", " three"]);
        // Written in again, it stays when emptied, as any block.
        edit(&mut x, &b, 0, 0, "!").unwrap();
        edit(&mut x, &b, 0, 7, "").unwrap();
        assert_eq!(texts(&x, &page), vec!["one two", ""]);
        // Joined by both: once.
        let join = |sp: &mut SpaceState| {
            join_block(sp, &page, &b).unwrap();
        };
        assert_eq!(texts(&concurrently(&sp, join, join).0, &page), vec!["one two"]);
    }

    #[test]
    fn columns_and_rows_added_at_once_line_up() {
        for _ in 0..20 {
            let mut sp = space::in_memory();
            let (page, a) = ws_page(&mut sp);
            insert_table(&mut sp, &a, 0).unwrap();
            let table = |sp: &SpaceState| payload_at(sp, &a, 0).unwrap().unwrap();
            let fill = |sp: &mut SpaceState, text: &str| {
                let table = table(sp);
                table_add_col(sp, &table).unwrap();
                for row in kb::table_cells(&sp.web, &table) {
                    let cell = open_seq(sp, *row.last().unwrap());
                    insert_text(sp, &cell, 0, text).unwrap();
                }
            };
            let (mut x, _) = concurrently(
                &sp,
                |sp| {
                    fill(sp, "x");
                    let table = table(sp);
                    table_add_row(sp, &table).unwrap();
                },
                |sp| fill(sp, "y"),
            );
            let mut render = kb::page_blocks(&x.web, &page).unwrap();
            number_versions(&mut x, &mut render);
            let t::KbEmbed::Table(shown) = &render.leaves[0].embeds[0] else { panic!("no table") };
            let rows: Vec<Vec<&str>> = shown.rows.iter().map(|r| r.iter().map(|c| c.text.as_str()).collect()).collect();
            assert_eq!(rows.iter().map(Vec::len).collect::<Vec<_>>(), vec![4, 4, 4]);
            assert_eq!(rows[0], rows[1]);
            // The new row has a cell in the other's column, and it can be written in.
            for cell in &shown.rows[2] {
                edit(&mut x, &core_id(&cell.obj), 0, 0, "z").unwrap();
            }
        }
    }

    #[test]
    fn replies_sent_at_once_are_both_there() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        edit(&mut sp, &a, 0, 0, "text").unwrap();
        let tag = add_comment(&mut sp, &a, 0, 4).unwrap();
        let say = |sp: &mut SpaceState| reply_comment(sp, &tag, "agreed", "ana").unwrap();
        let (x, _) = concurrently(&sp, say, say);
        let messages = kb::comments(&x.web, &page).unwrap().remove(0).messages;
        assert_eq!(messages.iter().map(|m| (m.author.as_str(), m.text.as_str())).collect::<Vec<_>>(), vec![("ana", "agreed"); 2]);
        let old = kb::message_of("ana\u{1F}hi");
        assert_eq!((old.author.as_str(), old.text.as_str()), ("ana", "hi"));
        assert_eq!(kb::message_of("hi").text, "hi");
    }

    #[test]
    fn a_paste_at_the_start_of_a_block_goes_above_it() {
        let mut sp = space::in_memory();
        let (page, a) = ws_page(&mut sp);
        edit(&mut sp, &a, 0, 0, "below").unwrap();
        let f = paste_markdown(&mut sp, &page, &a, 0, &md::parse("one\n\ntwo")).unwrap();
        assert_eq!(texts(&sp, &page), vec!["one", "two", "below"]);
        assert_eq!((f.block, f.caret), (a, 0));
    }

    // --- boards (the canvas) ---

    const ANA: Actor = Actor { author: "ana", at_ms: 1_800_000_000_000 };
    const BO: Actor = Actor { author: "bo", at_ms: 1_800_000_000_500 };

    fn card(sp: &SpaceState, obj: &Id) -> t::KbCanvasNode {
        kb::canvas(&sp.web).into_iter().find(|n| core_id(&n.obj) == *obj).expect("on the canvas")
    }

    fn parent(sp: &SpaceState, obj: &Id) -> Option<Id> {
        card(sp, obj).parent.as_ref().map(core_id)
    }

    /// Two replicas of `base`, each with its own edit, then synced both ways.
    fn concurrently(base: &SpaceState, a: impl FnOnce(&mut SpaceState), b: impl FnOnce(&mut SpaceState)) -> (SpaceState, SpaceState) {
        let mut ra = space::in_memory_with(base.web.clone());
        let mut rb = space::in_memory_with(base.web.clone());
        a(&mut ra);
        b(&mut rb);
        let (wa, wb) = (ra.web.clone(), rb.web.clone());
        ra.web.merge(wb);
        rb.web.merge(wa);
        (ra, rb)
    }

    fn is_loop(e: HubError) -> bool {
        let f = e.into_failure();
        f.code == t::FailureCode::InvalidArgument && f.detail.is_some_and(|d| d.as_str() == "loop")
    }

    #[test]
    fn unplaced_creates_and_tidy_hand_cards_to_the_view() {
        let mut sp = space::in_memory();
        let board = create_board(&mut sp, None, None, &ANA).unwrap();
        let a = create_doc(&mut sp, Some(board), None, &ANA).unwrap();
        let b = create_doc(&mut sp, Some(board), Some((40, 50)), &ANA).unwrap();
        assert!(!card(&sp, &board).placed && !card(&sp, &a).placed, "created without a position");
        assert!(card(&sp, &b).placed);
        let create = &kb::board_log(&sp.web, 10)[2];
        assert_eq!((create.op.as_str(), create.x, create.y), ("create", None, None));

        set_pos(&mut sp, &board, &a, 7, 8, &ANA).unwrap();
        tidy(&mut sp, Some(board), &BO).unwrap();
        assert!(!card(&sp, &a).placed && !card(&sp, &b).placed, "tidy unplaces every child");
        let log = kb::board_log(&sp.web, 10);
        assert_eq!((log[0].op.as_str(), log[0].author.as_str()), ("tidy", "bo"));
        tidy(&mut sp, Some(board), &BO).unwrap();
        assert_eq!(kb::board_log(&sp.web, 10).len(), log.len(), "nothing placed: not logged");

        // A placement after tidy holds again; the root tidies too.
        set_pos(&mut sp, &board, &a, 1, 2, &ANA).unwrap();
        assert_eq!((card(&sp, &a).x, card(&sp, &a).y, card(&sp, &a).placed), (1, 2, true));
        set_pos(&mut sp, &kb::ws_obj(), &board, 3, 4, &ANA).unwrap();
        tidy(&mut sp, None, &ANA).unwrap();
        assert!(!card(&sp, &board).placed);
        assert_eq!(kb::board_log(&sp.web, 1)[0].title, "Root");
    }

    #[test]
    fn boards_and_docs_are_created_positioned_and_logged() {
        let mut sp = space::in_memory();
        let ws = kb::ws_obj();
        let board = create_board(&mut sp, None, Some((10, 20)), &ANA).unwrap();
        let doc = create_doc(&mut sp, Some(board), Some((5, 6)), &ANA).unwrap();
        let legacy = create_page(&mut sp, None).unwrap(); // no position: auto-laid

        let b = card(&sp, &board);
        assert_eq!((b.kind.clone(), parent(&sp, &board)), (t::KbCanvasNode_Kind::Board, Some(ws)));
        assert_eq!((b.x, b.y, b.placed, b.body), (10, 20, true, false));
        let d = card(&sp, &doc);
        assert_eq!((d.kind.clone(), parent(&sp, &doc)), (t::KbCanvasNode_Kind::Doc, Some(board)));
        assert_eq!((d.x, d.y, d.body, d.blocks), (5, 6, true, 1));
        let l = card(&sp, &legacy);
        assert_eq!((l.x, l.y, l.placed), (320, 0, false), "the root's second card, auto-laid");

        // A page with subpages is a board; its body is its notes.
        create_page(&mut sp, Some(legacy)).unwrap();
        let l = card(&sp, &legacy);
        assert_eq!((l.kind, l.body), (t::KbCanvasNode_Kind::Board, true));

        // The outline reads the body's first blocks.
        let b0 = view(&sp, &doc).unwrap().leaves[0].obj;
        paste_markdown(&mut sp, &doc, &b0, 0, &md::parse("# Plan\n\nfirst line\n\n- item\n")).unwrap();
        let f = append_block(&mut sp, &doc).unwrap();
        edit(&mut sp, &f.block, 0, 0, "## Next").unwrap(); // typed: paste makes one level
        let outline: Vec<_> = card(&sp, &doc).outline.into_iter().map(|o| (o.kind, o.text)).collect();
        use t::KbOutlineLine_Kind as K;
        assert_eq!(
            outline,
            vec![(K::H1, "Plan".into()), (K::P, "first line".into()), (K::Li, "item".into()), (K::H2, "Next".into())]
        );

        set_pos(&mut sp, &board, &doc, 50, 60, &ANA).unwrap();
        assert_eq!((card(&sp, &doc).x, card(&sp, &doc).y), (50, 60));
        set_pos(&mut sp, &board, &doc, 50, 60, &ANA).unwrap(); // unchanged: not logged
        assert!(set_pos(&mut sp, &ws, &doc, 1, 1, &ANA).is_err(), "not on the root");

        reparent(&mut sp, &doc, &ws, 1, 2, &BO).unwrap();
        assert_eq!(parent(&sp, &doc), Some(ws));
        assert_eq!((card(&sp, &doc).x, card(&sp, &doc).y), (1, 2));

        // References.
        add_ref(&mut sp, &board, &doc, 7, 8, &ANA).unwrap();
        let refs = card(&sp, &doc).refs;
        assert_eq!(refs.len(), 1);
        assert_eq!((core_id(&refs[0].board), refs[0].x, refs[0].y), (board, 7, 8));
        assert_eq!(parent(&sp, &doc), Some(ws), "a reference does not move the document");
        assert!(add_ref(&mut sp, &ws, &board, 0, 0, &ANA).is_err(), "boards sit on one board");
        assert!(add_ref(&mut sp, &ws, &doc, 0, 0, &ANA).is_err(), "already on the root");
        set_pos(&mut sp, &board, &doc, 70, 80, &ANA).unwrap();
        assert_eq!((card(&sp, &doc).refs[0].x, card(&sp, &doc).refs[0].y), (70, 80));
        remove_ref(&mut sp, &board, &doc, &ANA).unwrap();
        assert!(card(&sp, &doc).refs.is_empty());
        remove_ref(&mut sp, &board, &doc, &ANA).unwrap(); // gone already: nothing

        // Moving a referenced document onto that board drops the reference.
        add_ref(&mut sp, &board, &doc, 7, 8, &ANA).unwrap();
        reparent(&mut sp, &doc, &board, 3, 4, &ANA).unwrap();
        assert!(card(&sp, &doc).refs.is_empty());
        assert_eq!(parent(&sp, &doc), Some(board));

        set_title(&mut sp, &doc, "Plan", Some(&ANA)).unwrap();
        set_title(&mut sp, &doc, "Plan", Some(&ANA)).unwrap(); // unchanged: not logged
        delete_page(&mut sp, &legacy, Some(&BO)).unwrap();

        let log = kb::board_log(&sp.web, 100);
        let ops: Vec<&str> = log.iter().map(|e| e.op.as_str()).collect();
        assert_eq!(
            ops,
            vec![
                "delete", "rename", "reparent", "ref_add", "ref_remove", "move", "ref_add", "reparent", "move",
                "create", "create"
            ],
            "newest first"
        );
        let create = &log[10];
        assert_eq!((create.author.as_str(), create.at_ms, create.kind.as_deref()), ("ana", ANA.at_ms, Some("board")));
        assert_eq!((create.to.as_ref().map(core_id), create.x, create.y), (Some(ws), Some(10), Some(20)));
        let moved = &log[7];
        assert_eq!(moved.author, "bo");
        assert_eq!(
            (core_id(&moved.node), moved.from.as_ref().map(core_id), moved.to.as_ref().map(core_id)),
            (doc, Some(board), Some(ws))
        );
        assert_eq!((log[1].title.as_str(), log[0].from.as_ref().map(core_id)), ("Plan", Some(ws)));
        assert_eq!(kb::board_log(&sp.web, 2).len(), 2);
    }

    #[test]
    fn concurrent_gestures_all_reach_the_board_log() {
        let mut base = space::in_memory();
        let [f, l, al, be, c] = [0, 1, 2, 3, 4].map(|i| create_board(&mut base, None, Some((i * 100, 0)), &ANA).unwrap());
        reparent(&mut base, &l, &f, 0, 0, &ANA).unwrap();
        let before = kb::board_log(&base.web, 1000).len();
        let (a, b) = concurrently(
            &base,
            |a| { reparent(a, &c, &f, 1, 1, &ANA).unwrap(); reparent(a, &al, &be, 1, 1, &ANA).unwrap(); },
            |b| { reparent(b, &c, &l, 2, 2, &BO).unwrap(); reparent(b, &be, &al, 2, 2, &BO).unwrap(); },
        );
        for r in [&a, &b] {
            let log = kb::board_log(&r.web, 1000);
            let raw: Vec<String> = log.iter().map(|e| format!("{}:{}", e.op, e.title)).collect();
            assert_eq!(log.len(), before + 4, "every concurrent line survives: {raw:?}");
        }
    }

    #[test]
    fn concurrent_gestures_reach_the_board_log_through_delta_frames() {
        let mut base = space::in_memory();
        let [f, l, al, be, c] = [0, 1, 2, 3, 4].map(|i| create_board(&mut base, None, Some((i * 100, 0)), &ANA).unwrap());
        reparent(&mut base, &l, &f, 0, 0, &ANA).unwrap();
        let before = kb::board_log(&base.web, 1000).len();
        let mut a = space::in_memory_with(base.web.clone());
        let mut b = space::in_memory_with(base.web.clone());
        a.drain_deltas(usize::MAX);
        b.drain_deltas(usize::MAX);
        let mut fa = Vec::new();
        let mut fb = Vec::new();
        reparent(&mut a, &c, &f, 1, 1, &ANA).unwrap();
        fa.extend(a.drain_deltas(64 * 1024));
        reparent(&mut a, &al, &be, 1, 1, &ANA).unwrap();
        fa.extend(a.drain_deltas(64 * 1024));
        reparent(&mut b, &c, &l, 2, 2, &BO).unwrap();
        fb.extend(b.drain_deltas(64 * 1024));
        reparent(&mut b, &be, &al, 2, 2, &BO).unwrap();
        fb.extend(b.drain_deltas(64 * 1024));
        for fr in &fb { space::merge_frame(&mut a, fr, 64 * 1024).unwrap(); }
        for fr in &fa { space::merge_frame(&mut b, fr, 64 * 1024).unwrap(); }
        for r in [&a, &b] {
            let log: Vec<String> = kb::board_log(&r.web, 1000).iter().map(|e| format!("{}:{}", e.op, e.title)).collect();
            assert_eq!(log.len(), before + 4, "{log:?}");
        }
    }

    #[test]
    fn one_author_on_two_devices_keeps_every_log_line() {
        // The same author and ms on both replicas: the lines' heads would be the same ops.
        let mut base = space::in_memory();
        let [f, l, al, be, c] = [0, 1, 2, 3, 4].map(|i| create_board(&mut base, None, Some((i * 100, 0)), &ANA).unwrap());
        reparent(&mut base, &l, &f, 0, 0, &ANA).unwrap();
        let before = kb::board_log(&base.web, 1000).len();
        let (a, b) = concurrently(
            &base,
            |a| { reparent(a, &c, &f, 1, 1, &ANA).unwrap(); reparent(a, &al, &be, 1, 1, &ANA).unwrap(); },
            |b| { reparent(b, &c, &l, 2, 2, &ANA).unwrap(); reparent(b, &be, &al, 2, 2, &ANA).unwrap(); },
        );
        for r in [&a, &b] {
            let log: Vec<String> = kb::board_log(&r.web, 1000).iter().map(|e| format!("{}:{}", e.op, e.title)).collect();
            assert_eq!(log.len(), before + 4, "{log:?}");
        }
    }

    #[test]
    fn concurrent_reparents_freeze_and_a_further_move_resolves() {
        let mut base = space::in_memory();
        let [x, y, z] = [0, 1, 2].map(|i| create_board(&mut base, None, Some((i * 100, 0)), &ANA).unwrap());
        let n = create_board(&mut base, Some(x), Some((0, 0)), &ANA).unwrap();

        let (mut a, b) = concurrently(
            &base,
            |a| reparent(a, &n, &y, 1, 1, &ANA).unwrap(),
            |b| reparent(b, &n, &z, 2, 2, &BO).unwrap(),
        );
        for r in [&a, &b] {
            let c = card(r, &n);
            assert!(c.conflicted && !c.orphan, "frozen, flagged");
            assert_eq!(parent(r, &n), Some(x), "at the last agreed place");
        }
        assert_eq!(kb::canvas(&a.web), kb::canvas(&b.web), "both replicas read the same canvas");

        // Moving it again (here, back where it froze) overwrites both heads.
        reparent(&mut a, &n, &x, 5, 5, &ANA).unwrap();
        let mut b = b;
        b.web.merge(a.web.clone());
        for r in [&a, &b] {
            assert!(!card(r, &n).conflicted);
            assert_eq!(parent(r, &n), Some(x));
            assert_eq!((card(r, &n).x, card(r, &n).y), (5, 5));
        }
    }

    #[test]
    fn concurrent_drags_of_one_card_conflict_on_its_position() {
        let mut base = space::in_memory();
        let d = create_doc(&mut base, None, Some((0, 0)), &ANA).unwrap();
        let ws = kb::ws_obj();
        let (mut a, _) = concurrently(
            &base,
            |a| set_pos(a, &ws, &d, 30, 40, &ANA).unwrap(),
            |b| set_pos(b, &ws, &d, 10, 90, &BO).unwrap(),
        );
        let c = card(&a, &d);
        assert!(c.pos_conflict);
        assert_eq!((c.x, c.y), (10, 90), "the smallest value");
        set_pos(&mut a, &ws, &d, 10, 90, &ANA).unwrap(); // the next drop settles it
        assert!(!card(&a, &d).pos_conflict);
    }

    #[test]
    fn concurrent_moves_into_each_other_detach_both_to_the_root() {
        let mut base = space::in_memory();
        let ws = kb::ws_obj();
        let p = create_board(&mut base, None, Some((0, 0)), &ANA).unwrap();
        let q = create_board(&mut base, None, Some((100, 0)), &ANA).unwrap();
        let child = create_doc(&mut base, Some(p), Some((0, 0)), &ANA).unwrap();

        let (mut a, b) = concurrently(
            &base,
            |a| reparent(a, &p, &q, 0, 0, &ANA).unwrap(),
            |b| reparent(b, &q, &p, 0, 0, &BO).unwrap(),
        );
        for r in [&a, &b] {
            for obj in [p, q] {
                let c = card(r, &obj);
                assert!(c.looped && c.orphan, "flagged");
                assert_eq!(c.parent, None, "on the root, detached");
            }
            assert_eq!(parent(r, &child), Some(p), "a loop member keeps its other children");
            let tree = kb::page_tree(&r.web);
            for obj in [p, q] {
                let e = tree.iter().find(|e| core_id(&e.obj) == obj).unwrap();
                assert!(e.orphan && e.parent.is_none());
            }
        }
        // Moving into the rest of its own loop would keep the loop: refused.
        assert!(is_loop(reparent(&mut a, &p, &q, 0, 0, &ANA).unwrap_err()));
        // "Put it here" on the root resolves it.
        reparent(&mut a, &p, &ws, 0, 0, &ANA).unwrap();
        assert_eq!(parent(&a, &p), Some(ws));
        assert_eq!(parent(&a, &q), Some(p));
        assert!(kb::canvas(&a.web).iter().all(|n| !n.looped && !n.orphan));
    }

    #[test]
    fn reparenting_into_its_own_subtree_is_refused() {
        let mut sp = space::in_memory();
        let a = create_board(&mut sp, None, Some((0, 0)), &ANA).unwrap();
        let b = create_board(&mut sp, Some(a), Some((0, 0)), &ANA).unwrap();
        let c = create_board(&mut sp, Some(b), Some((0, 0)), &ANA).unwrap();
        let before = kb::board_log(&sp.web, 100).len();
        assert!(is_loop(reparent(&mut sp, &a, &c, 0, 0, &ANA).unwrap_err()));
        assert!(is_loop(reparent(&mut sp, &a, &a, 0, 0, &ANA).unwrap_err()));
        assert_eq!(parent(&sp, &c), Some(b));
        assert_eq!(kb::board_log(&sp.web, 100).len(), before, "nothing logged");
        reparent(&mut sp, &c, &a, 0, 0, &ANA).unwrap(); // up the tree is fine
        assert_eq!(parent(&sp, &c), Some(a));
    }

    /// Peers' ops can nest anything as deep as they like: reading it must not overflow the
    /// stack, which would take the whole process with it.
    #[test]
    fn deep_nesting_is_read_without_recursing_that_deep() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "above").unwrap();
        let body = view(&sp, &page).unwrap().body().unwrap();
        let mut list = object_id(KIND_SEQ, &body);
        for i in 0..5000u32 {
            let mut origin = [7u8; 32];
            origin[..4].copy_from_slice(&i.to_le_bytes());
            let origin = Id(origin);
            let n = len(&sp, &list).unwrap();
            insert_ref(&mut sp, &list, n, origin).unwrap();
            list = open_seq(&mut sp, origin);
            insert_ref(&mut sp, &list, 0, kb::container_mark_id()).unwrap();
        }
        let render = kb::page_blocks(&sp.web, &page).unwrap();
        assert_eq!(render.leaves[0].text, "above");
        kb::canvas(&sp.web);

        let mut parent = page;
        for i in 0..5000u32 {
            let mut origin = [8u8; 32];
            origin[..4].copy_from_slice(&i.to_le_bytes());
            let kv = sp.web.create_kv(Id(origin));
            put_string(&mut sp, &kv, "title", "deep").unwrap();
            let list = open_seq(&mut sp, kb::children_list_origin(&parent));
            insert_ref(&mut sp, &list, 0, Id(origin)).unwrap();
            parent = kv;
        }
        assert_eq!(kb::page_tree(&sp.web).len(), 5001);
    }

    #[test]
    fn the_root_board_is_never_a_card() {
        let mut sp = space::in_memory();
        let (page, _) = ws_page(&mut sp);
        let list = open_seq(&mut sp, kb::children_list_origin(&page));
        insert_ref(&mut sp, &list, 0, kb::ws_origin()).unwrap();
        let pages = kb::page_tree(&sp.web);
        assert_eq!(pages.len(), 1);
        assert!(move_page(&mut sp, &page, &kb::ws_obj(), &t::KbMovePageRequest_Zone::Into).is_err());
    }

    /// A NUL cannot cross the wire: one block with it made the whole page unreadable.
    #[test]
    fn a_nul_reads_as_a_replacement_character() {
        let mut sp = space::in_memory();
        let (page, b0) = ws_page(&mut sp);
        edit(&mut sp, &b0, 0, 0, "a\0b").unwrap();
        put_string(&mut sp, &page, "title", "t\0").unwrap();
        let render = kb::page_blocks(&sp.web, &page).unwrap();
        assert_eq!((render.leaves[0].text.as_str(), render.title.as_str()), ("a\u{FFFD}b", "t\u{FFFD}"));
        assert_eq!(render.leaves[0].spans[0].text, "a\u{FFFD}b");
        assert_eq!(kb::page_tree(&sp.web)[0].title, "t\u{FFFD}");
    }
}
