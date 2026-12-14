//! The op DAG behind one page, annotated with the semantic layer the kb reads each node as:
//! the read the visualizer draws. A page is a handful of hashseq objects (its kv, the layout
//! body and its containers, a text seq per block, tables, comment threads); every applied node
//! of each is listed with its edges, in walk order, then each object's apply order.

use std::collections::{HashMap, VecDeque};

use hashseq::hash_node::{Op, Payload};
use hashseq::value::{KIND_SEQ, TOMBSTONE, Value, object_id};
use hashseq::{HashNode, HashWeb, Id};
use logos_sdk::typed::BoundedText;

use crate::error::{HubError, HubResult, wire_id};
use crate::generated::hashweb_module_types::hashweb as t;
use crate::kb;

/// The character an embedded atom reads as in a seq's text.
const OBJ_CHAR: char = '\u{FFFC}';

pub(crate) const DEFAULT_MAX_NODES: usize = 4000;
pub(crate) const MAX_NODES: usize = 20_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Page,
    Layout,
    Block,
    Table,
    Thread,
}

impl Role {
    fn layer(self) -> &'static str {
        match self {
            Role::Page => "page",
            Role::Layout => "layout",
            Role::Block => "text",
            Role::Table => "table",
            Role::Thread => "comment",
        }
    }
}

struct Walk<'a> {
    web: &'a HashWeb,
    objects: Vec<(Id, Role, String)>,
    seen: HashMap<Id, usize>,
    queue: VecDeque<usize>,
}

impl<'a> Walk<'a> {
    /// Adds an object to the walk (once); its index, if the replica holds it.
    fn add(&mut self, obj: Id, role: Role, label: String) -> Option<usize> {
        if let Some(&i) = self.seen.get(&obj) {
            return Some(i);
        }
        if self.web.seq(&obj).is_none() && self.web.kv(&obj).is_none() {
            return None;
        }
        self.objects.push((obj, role, label));
        let i = self.objects.len() - 1;
        self.seen.insert(obj, i);
        self.queue.push_back(i);
        Some(i)
    }

    /// A seq's opening text, embeds as ▣.
    fn preview(&self, obj: &Id) -> String {
        let text: String = self
            .web
            .seq(obj)
            .map(|s| s.iter().take(32).map(|c| if c == OBJ_CHAR { '▣' } else { c }).collect())
            .unwrap_or_default();
        text.trim().to_string()
    }

    fn nodes(&self, obj: &Id) -> Vec<(Id, HashNode)> {
        match self.web.seq(obj) {
            Some(s) => s.nodes_in_apply_order().collect(),
            None => self.web.kv(obj).map(|k| k.nodes_in_apply_order().collect()).unwrap_or_default(),
        }
    }

    /// The objects a node of `role` leads to: a layout atom's block or container, a block's
    /// table, a comment mark's thread, a table's rows and cells.
    fn follow(&mut self, role: Role, node: &HashNode) -> Option<usize> {
        match (&node.op, role) {
            (Op::Insert { payload: Payload::Id(p), .. }, Role::Layout) if *p != kb::container_mark_id() => {
                if kb::node_is_container(self.web, p) {
                    self.add(object_id(KIND_SEQ, p), Role::Layout, "container".into())
                } else {
                    let obj = object_id(KIND_SEQ, p);
                    let label = format!("block · {}", self.preview(&obj));
                    self.add(obj, Role::Block, label)
                }
            }
            (Op::Insert { payload: Payload::Id(p), .. }, Role::Block) => {
                self.add(object_id(KIND_SEQ, p), Role::Table, "table".into())
            }
            (Op::Insert { payload: Payload::Id(p), .. }, Role::Table) => {
                let obj = object_id(KIND_SEQ, p);
                let label = match self.web.seq(&obj) {
                    Some(s) if s.iter().any(|c| c != OBJ_CHAR) => format!("cell · {}", self.preview(&obj)),
                    Some(s) if s.is_empty() => "cell".into(),
                    _ => "row".into(),
                };
                self.add(obj, Role::Table, label)
            }
            (Op::Mark { kind_v, .. }, Role::Block) => {
                let tag = string(self.web, kind_v)?.strip_prefix("comment:").and_then(kb::parse_tag)?;
                self.add(object_id(KIND_SEQ, &tag), Role::Thread, "comment thread".into())
            }
            _ => None,
        }
    }
}

fn string(web: &HashWeb, id: &Id) -> Option<String> {
    match web.resolve(id) {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

/// A value commitment as a short label: its string, `∅` for the tombstone, else a short id.
fn value_label(web: &HashWeb, id: &Id) -> String {
    if id == &*TOMBSTONE {
        return "∅".into();
    }
    match web.resolve(id) {
        Some(Value::String(s)) => format!("{s:?}"),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Int(i)) => i.to_string(),
        Some(Value::Char(c)) => format!("{c:?}"),
        Some(Value::Bytes(b)) => format!("{} bytes", b.len()),
        _ => format!("#{}", &hex::encode(id.0)[..8]),
    }
}

/// The layer a node is part of, its op name, and its label.
fn classify(web: &HashWeb, role: Role, node: &HashNode) -> (&'static str, &'static str, String) {
    let base = role.layer();
    match &node.op {
        Op::Place { .. } => ("placement", "place", "place".into()),
        Op::Insert { payload: Payload::Char(c), .. } => {
            let label = match c {
                '\n' => "⏎".to_string(),
                ' ' => "␣".to_string(),
                c => c.to_string(),
            };
            (base, "insert", label)
        }
        Op::Insert { payload: Payload::Id(p), .. } => match role {
            Role::Layout if *p == kb::container_mark_id() => ("layout", "insert", "container".into()),
            Role::Layout => ("layout", "insert", "slot".into()),
            Role::Block => ("embed", "insert", "embed".into()),
            _ => (base, "insert", "ref".into()),
        },
        Op::Remove(ts) => (base, "remove", format!("× {}", ts.len())),
        Op::Move { .. } => (base, "move", "move".into()),
        Op::Put { key, value, .. } => {
            let k = string(web, key).unwrap_or_else(|| value_label(web, key));
            let layer = if role != Role::Page {
                base
            } else if k == "title" {
                "title"
            } else if k.starts_with("blockKind:") {
                "kind"
            } else {
                "page"
            };
            let shown = k.split(':').next().unwrap_or(&k).to_string();
            (layer, "put", format!("{shown} = {}", value_label(web, value)))
        }
        Op::Mark { kind_v, value, .. } => {
            let kind = string(web, kind_v).unwrap_or_else(|| value_label(web, kind_v));
            let layer = if kind.starts_with("comment:") { "comment" } else { "format" };
            let shown = kind.split(':').next().unwrap_or(&kind).to_string();
            let label = if value == &*TOMBSTONE { format!("un-{shown}") } else { shown };
            (layer, "mark", label)
        }
    }
}

/// Each insert-run element and backspace-chain link → the one before it in its chain, read
/// straight from the seqs' stored runs (`HashSeq::runs`, `HashSeq::remove_runs`).
fn chain_links<'a>(web: &HashWeb, objs: impl Iterator<Item = &'a Id>) -> HashMap<Id, Id> {
    let mut prev = HashMap::new();
    for seq in objs.filter_map(|o| web.seq(o)) {
        let chains = seq.runs.values().map(|r| &r.elements).chain(seq.remove_runs.values().map(|r| &r.links));
        for chain in chains {
            for w in chain.windows(2) {
                prev.insert(*seq.interns.id(w[1]), *seq.interns.id(w[0]));
            }
        }
    }
    prev
}

/// A typing run's text as it was typed (its chars in chain order), newlines as ⏎.
fn run_label<'a>(nodes: impl Iterator<Item = &'a HashNode>) -> String {
    nodes
        .filter_map(|n| match &n.op {
            Op::Insert { payload: Payload::Char(c), .. } => Some(if *c == '\n' { '⏎' } else { *c }),
            _ => None,
        })
        .collect()
}

fn text<const MIN: u64, const MAX: u64>(s: &str) -> BoundedText<MIN, MAX> {
    text_upto(s, 60)
}

/// At most `chars` characters (an ellipsis marks a cut), and within the wire bound.
fn text_upto<const MIN: u64, const MAX: u64>(s: &str, chars: usize) -> BoundedText<MIN, MAX> {
    let cut = s.chars().nth(chars).is_some();
    let mut s: String = s.chars().take(chars).collect();
    while s.len() as u64 > MAX - u64::from(cut) * 3 {
        s.pop();
    }
    if cut {
        s.push('…');
    }
    if (s.len() as u64) < MIN {
        s = "?".into();
    }
    BoundedText::new(s).expect("bounded above")
}

pub(crate) fn page_dag(web: &HashWeb, page_obj: &Id, max_nodes: usize) -> HubResult<t::KbDag> {
    let kv = web.kv(page_obj).ok_or_else(|| HubError::not_found("no such page"))?;
    let title = kb::strings_of(web, kv, "title").into_iter().next().unwrap_or_else(|| "Untitled".into());
    let mut walk = Walk { web, objects: Vec::new(), seen: HashMap::new(), queue: VecDeque::new() };
    walk.add(*page_obj, Role::Page, format!("page · {title}"));
    if let Some(body) = kb::body_origin_of(web, page_obj) {
        walk.add(object_id(KIND_SEQ, &body), Role::Layout, "body".into());
    }

    // Walk breadth-first, collecting every object's nodes and where each leads.
    let mut per_obj: Vec<Vec<(Id, HashNode, Option<usize>)>> = Vec::new();
    while let Some(i) = walk.queue.pop_front() {
        let (obj, role, _) = walk.objects[i];
        let nodes: Vec<_> = walk.nodes(&obj).into_iter().map(|(id, n)| {
            let opens = walk.follow(role, &n);
            (id, n, opens)
        }).collect();
        if per_obj.len() <= i {
            per_obj.resize_with(i + 1, Vec::new);
        }
        per_obj[i] = nodes;
    }

    // Every op, in walk order: each object's ops in apply order, refs first.
    let all: Vec<(usize, Id, HashNode, Option<usize>)> = per_obj
        .into_iter()
        .enumerate()
        .flat_map(|(i, nodes)| nodes.into_iter().map(move |(id, n, opens)| (i, id, n, opens)))
        .collect();
    let total = all.len();
    let at: HashMap<Id, usize> = all.iter().enumerate().map(|(k, (_, id, _, _))| (*id, k)).collect();
    let chain_prev = chain_links(web, walk.objects.iter().map(|(obj, _, _)| obj));

    // Typing runs and backspace chains, segmented: an op joins the segment its chain
    // predecessor ends, if it reads the same and every edge it has outside the chain points
    // to an op older than the segment's first. That keeps the segment graph acyclic (all of
    // a segment's edges point to older segments), so an interior pin on a remove made
    // mid-burst starts a new segment rather than a loop.
    let classes: Vec<(&'static str, &'static str, String)> =
        all.iter().map(|(i, _, n, _)| classify(web, walk.objects[*i].1, n)).collect();
    let mut seg_of = vec![0usize; total];
    let mut segs: Vec<Vec<usize>> = Vec::new();
    for (k, (_, id, n, opens)) in all.iter().enumerate() {
        let prev = chain_prev.get(id).and_then(|p| at.get(p)).copied();
        let join = prev.filter(|&p| {
            let s = seg_of[p];
            let head = segs[s][0];
            *segs[s].last().unwrap() == p
                && opens.is_none()
                && classes[p].0 == classes[k].0
                && classes[p].1 == classes[k].1
                && n.iter_refs().all(|r| at.get(r).is_none_or(|&t| t == p || t < head))
        });
        match join {
            Some(p) => {
                seg_of[k] = seg_of[p];
                segs[seg_of[p]].push(k);
            }
            None => {
                seg_of[k] = segs.len();
                segs.push(vec![k]);
            }
        }
    }

    let kept = segs.len().min(max_nodes);
    let nodes = segs[..kept]
        .iter()
        .enumerate()
        .map(|(s, members)| {
            let head = members[0];
            let (i, id, n, opens) = &all[head];
            let (layer, op, label) = &classes[head];
            let mut pins: Vec<u32> = Vec::new();
            let mut named: Vec<u32> = Vec::new();
            for &m in members {
                let n = &all[m].2;
                let outside = |r: &Id| at.get(r).map(|&t| seg_of[t]).filter(|&t| t != s && t < kept);
                pins.extend(n.pins.iter().filter_map(outside).map(|t| t as u32));
                named.extend(n.iter_refs().filter(|r| !n.pins.contains(*r)).filter_map(outside).map(|t| t as u32));
            }
            for v in [&mut pins, &mut named] {
                v.sort_unstable();
                v.dedup();
            }
            let label = match (members.len(), *op) {
                (1, _) => label.clone(),
                (c, "remove") => format!("× {c}"),
                _ => run_label(members.iter().map(|&m| &all[m].2)),
            };
            t::KbDagNode {
                id: wire_id(id),
                obj: *i as u32,
                layer: text(layer),
                op: text(op),
                label: text_upto::<0, 256>(&label, 200),
                pins,
                named,
                opens: opens.filter(|o| o != i).map(|o| o as u32),
                places: match &n.op {
                    Op::Place { placed_at, .. } => at.get(placed_at).map(|&t| seg_of[t]).filter(|&t| t < kept).map(|t| t as u32),
                    _ => None,
                },
                count: (members.len() > 1).then_some(members.len() as u32),
            }
        })
        .collect();
    let objects = walk
        .objects
        .iter()
        .map(|(obj, role, label)| t::KbDagObject { obj: wire_id(obj), layer: text(role.layer()), label: text(label) })
        .collect();
    Ok(t::KbDag { objects, nodes, total: total as u32, truncated: kept < segs.len() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{kb_edit, space};
    use std::collections::HashSet;

    #[test]
    fn a_page_dag_names_every_layer_it_uses() {
        let mut sp = space::in_memory();
        let page = kb_edit::create_page(&mut sp, None).unwrap();
        kb_edit::set_title(&mut sp, &page, "Plan").unwrap();
        let leaves = kb::page_blocks(&sp.web, &page).unwrap().leaves;
        let block = crate::error::core_id(&leaves[0].block.obj);
        kb_edit::edit(&mut sp, &block, 0, 0, "hi there").unwrap();
        kb_edit::mark_range(&mut sp, &block, 0, 2, "bold", "true").unwrap();
        kb_edit::add_comment(&mut sp, &block, 3, 8).unwrap();
        kb_edit::insert_table(&mut sp, &block, 8).unwrap();
        kb_edit::set_block_kind(&mut sp, &page, &block, "bullet").unwrap();
        let dag = page_dag(&sp.web, &page, DEFAULT_MAX_NODES).unwrap();
        let layers: HashSet<&str> = dag.nodes.iter().map(|n| n.layer.as_str()).collect();
        for want in ["title", "page", "kind", "layout", "text", "format", "comment", "embed", "table"] {
            assert!(layers.contains(want), "{want} missing from {layers:?}");
        }
        assert!(!dag.truncated);
        assert_eq!(dag.total, dag.nodes.iter().map(|n| n.count.unwrap_or(1)).sum::<u32>());
        // Edges point backwards: apply order lists refs first.
        for (k, n) in dag.nodes.iter().enumerate() {
            assert!(n.pins.iter().chain(&n.named).all(|&e| (e as usize) < k));
        }
        // The block's text reads back from its text-layer inserts, in apply order.
        let typed: String = dag
            .nodes
            .iter()
            .filter(|n| n.layer.as_str() == "text" && n.op.as_str() == "insert")
            .map(|n| n.label.as_str().replace('␣', " "))
            .collect();
        assert!(typed.contains("hi there"), "{typed}");
        // Every block is reached from a layout slot, and placed by its own place op.
        let blocks: Vec<usize> = (0..dag.objects.len()).filter(|&o| dag.objects[o].layer.as_str() == "text").collect();
        assert!(!blocks.is_empty());
        for &b in &blocks {
            assert!(dag.nodes.iter().any(|n| n.opens == Some(b as u32) && n.layer.as_str() == "layout"));
            assert!(dag.nodes.iter().any(|n| n.obj == b as u32 && n.places.is_some_and(|s| dag.nodes[s as usize].opens == Some(b as u32))));
        }
        // A tight cap cuts and says so.
        let cut = page_dag(&sp.web, &page, 3).unwrap();
        assert!(cut.truncated && cut.nodes.len() == 3);
    }

    /// Edges point backwards (to earlier nodes), so the segment graph has no cycles.
    fn assert_backwards(dag: &t::KbDag) {
        for (k, n) in dag.nodes.iter().enumerate() {
            assert!(n.pins.iter().chain(&n.named).all(|&e| (e as usize) < k), "node {k} {:?}", n.label.as_str());
            assert!(n.places.is_none_or(|p| (p as usize) < k));
        }
    }

    fn block_of(sp: &space::SpaceState, page: &Id) -> Id {
        let leaves = kb::page_blocks(&sp.web, page).unwrap().leaves;
        crate::error::core_id(&leaves[0].block.obj)
    }

    #[test]
    fn typing_runs_and_backspace_chains_draw_as_one_node_each() {
        let mut sp = space::in_memory();
        let page = kb_edit::create_page(&mut sp, None).unwrap();
        let block = block_of(&sp, &page);
        for (i, c) in "hello world".chars().enumerate() {
            kb_edit::edit(&mut sp, &block, i, 0, &c.to_string()).unwrap();
        }
        for i in 0..3 {
            kb_edit::edit(&mut sp, &block, 10 - i, 1, "").unwrap();
        }
        let dag = page_dag(&sp.web, &page, DEFAULT_MAX_NODES).unwrap();
        assert_backwards(&dag);
        let text: Vec<_> = dag.nodes.iter().filter(|n| n.layer.as_str() == "text").collect();
        let run = text.iter().find(|n| n.op.as_str() == "insert").unwrap();
        assert_eq!((run.label.as_str(), run.count), ("hello world", Some(11)));
        let rm = text.iter().find(|n| n.op.as_str() == "remove").unwrap();
        assert_eq!((rm.label.as_str(), rm.count), ("× 3", Some(3)));
        assert_eq!(dag.total, dag.nodes.iter().map(|n| n.count.unwrap_or(1)).sum::<u32>());
    }

    #[test]
    fn a_burst_typed_across_a_backspace_splits_instead_of_looping() {
        // Type, backspace, keep typing, backspace the new char: the run carries a pin on the
        // first remove, and the remove chain then targets a char typed after it began.
        let mut sp = space::in_memory();
        let page = kb_edit::create_page(&mut sp, None).unwrap();
        let block = block_of(&sp, &page);
        for (i, c) in "abc".chars().enumerate() {
            kb_edit::edit(&mut sp, &block, i, 0, &c.to_string()).unwrap();
        }
        kb_edit::edit(&mut sp, &block, 2, 1, "").unwrap();
        kb_edit::edit(&mut sp, &block, 2, 0, "d").unwrap();
        kb_edit::edit(&mut sp, &block, 2, 1, "").unwrap();
        kb_edit::edit(&mut sp, &block, 1, 1, "").unwrap();
        for (i, c) in "xyz".chars().enumerate() {
            kb_edit::edit(&mut sp, &block, 1 + i, 0, &c.to_string()).unwrap();
        }
        let dag = page_dag(&sp.web, &page, DEFAULT_MAX_NODES).unwrap();
        assert_backwards(&dag);
        assert_eq!(dag.total, dag.nodes.iter().map(|n| n.count.unwrap_or(1)).sum::<u32>());
        let typed: String = dag
            .nodes
            .iter()
            .filter(|n| n.layer.as_str() == "text" && n.op.as_str() == "insert")
            .map(|n| n.label.as_str())
            .collect();
        assert_eq!(typed, "abcdxyz");
    }
}
