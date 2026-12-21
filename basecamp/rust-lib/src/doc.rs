//! Document reads and range anchoring, as the contract's types: placement, MVR key reads,
//! keys, kv objects, marked spans. Ported from src/wasm.rs so the QML editor sees what the web
//! editor sees.

use hashseq::hash_node::Anchor;
use hashseq::hashweb::HashWeb;
use hashseq::value::{TOMBSTONE, Value};
use hashseq::{HashSeq, Id};

use crate::error::{HubError, HubResult, wire_id};
use crate::generated::nool_module_types::nool as t;

/// Anchors for a visible range `[start, end)`: expanding ends (`Before(next)`), the document
/// tail falling back to `After(last)`.
pub(crate) fn anchor_range(seq: &HashSeq, start: usize, end: usize) -> HubResult<(Anchor, Anchor)> {
    range_bounds(seq, start, end)?;
    let s = Anchor::Before(seq.id_at(start).expect("start < len"));
    let e = if end < seq.len() {
        Anchor::Before(seq.id_at(end).expect("end < len"))
    } else {
        Anchor::After(seq.id_at(end - 1).expect("end - 1 < len"))
    };
    Ok((s, e))
}

/// Anchors for a CLOSED range: end = `After(last covered)`, so text typed right after the
/// region deterministically lands outside it.
pub(crate) fn anchor_range_closed(
    seq: &HashSeq,
    start: usize,
    end: usize,
) -> HubResult<(Anchor, Anchor)> {
    range_bounds(seq, start, end)?;
    let s = Anchor::Before(seq.id_at(start).expect("start < len"));
    let e = Anchor::After(seq.id_at(end - 1).expect("end - 1 < len"));
    Ok((s, e))
}

fn range_bounds(seq: &HashSeq, start: usize, end: usize) -> HubResult<()> {
    if start >= end || end > seq.len() {
        return Err(HubError::out_of_range(format!(
            "range {start}..{end} is not a non-empty range of the document (len {})",
            seq.len()
        )));
    }
    Ok(())
}

/// A value id as text: the string it resolves to, else a debug rendering, else its hex.
fn resolve_str(web: &HashWeb, id: &Id) -> String {
    match web.resolve(id) {
        Some(Value::String(s)) => s,
        Some(other) => format!("{other:?}"),
        None => hex::encode(id.0),
    }
}

/// The rendered document as coalesced marked spans. Fully unmarked kinds are left out; more
/// than one value on a kind is an MVR conflict, surfaced whole.
pub(crate) fn marked_spans(web: &HashWeb, seq: &HashSeq) -> Vec<t::Span> {
    seq.marked_spans()
        .iter()
        .map(|(text, set)| t::Span {
            text: crate::kb::wire_text(text.clone()),
            marks: set
                .iter()
                .filter_map(|(kind, lives)| {
                    let values: Vec<String> = lives
                        .iter()
                        .filter(|(_, v)| *v != *TOMBSTONE)
                        .map(|(_, v)| resolve_str(web, v))
                        .collect();
                    (!values.is_empty())
                        .then(|| t::Mark { kind: resolve_str(web, kind), values })
                })
                .collect(),
        })
        .collect()
}

/// The PLACEMENT_SPEC read of an object's containment register.
pub(crate) fn placement(web: &HashWeb, obj: &Id) -> HubResult<t::Register> {
    let reg = if let Some(seq) = web.seq(obj) {
        seq.placement()
    } else if let Some(kv) = web.kv(obj) {
        kv.placement()
    } else {
        return Err(HubError::not_found("no such object"));
    };
    Ok(t::Register {
        empty: reg.is_empty(),
        conflicted: reg.conflicted(),
        heads: reg.heads().iter().map(wire_id).collect(),
        chain: reg.chain().iter().map(wire_id).collect(),
    })
}

/// A multi-value register read: none (absent), one (settled) or several (a conflict).
pub(crate) fn read_key(web: &HashWeb, obj: &Id, key: &str) -> HubResult<Vec<t::KvValue>> {
    let kv = web.kv(obj).ok_or_else(|| HubError::not_found("no such kv object"))?;
    let describe = |vid: &Id| -> t::KvValue {
        if *vid == *TOMBSTONE {
            return t::KvValue::True(t::KvValue_True {});
        }
        match web.resolve(vid).or_else(|| kv.resolve(vid)) {
            Some(Value::String(s)) => t::KvValue::MapString(t::KvValue_MapString { string: s }),
            Some(other) => {
                t::KvValue::MapString(t::KvValue_MapString { string: format!("{other:?}") })
            }
            // Unresolvable: a raw-id value (a link or origin, never a provided artifact), or an
            // artifact whose bytes have not arrived.
            None => t::KvValue::MapRef(t::KvValue_MapRef { r#ref: wire_id(vid) }),
        }
    };
    Ok(match kv.read(&Value::String(key.to_owned())) {
        hashseq::hashkv::Read::Absent => Vec::new(),
        hashseq::hashkv::Read::One(vid) => vec![describe(&vid)],
        hashseq::hashkv::Read::Conflict(vids) => vids.iter().map(describe).collect(),
    })
}

/// Live string keys of a kv (keys whose artifact has not arrived are left out).
pub(crate) fn keys(web: &HashWeb, obj: &Id) -> HubResult<Vec<String>> {
    let kv = web.kv(obj).ok_or_else(|| HubError::not_found("no such kv object"))?;
    Ok(kv
        .keys()
        .filter_map(|kid| match web.resolve(kid).or_else(|| kv.resolve(kid)) {
            Some(Value::String(s)) => Some(s),
            _ => None,
        })
        .collect())
}

/// Every kv in the space with its origin, sorted by id: the page and orphan scan.
pub(crate) fn kv_objects(web: &HashWeb) -> Vec<t::KvObject> {
    let mut list: Vec<(Id, Id)> = web
        .objects()
        .filter_map(|obj| web.kv(obj).map(|kv| (*obj, kv.origin())))
        .collect();
    list.sort();
    list.into_iter()
        .map(|(obj, origin)| t::KvObject { obj: wire_id(&obj), origin: wire_id(&origin) })
        .collect()
}
