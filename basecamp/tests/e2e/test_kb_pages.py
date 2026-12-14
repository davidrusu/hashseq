"""kb page-model e2e: createPage composed from primitives exactly as kb.js
does it (childrenListOf ref + place-at-birth + title + body + first leaf),
then the hub's composed reads (kb_page_tree / kb_page_blocks) must surface
the same graph — and converge across two hubs."""

from __future__ import annotations

import base64
import json

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import MODULE, apply_frame, assert_ok, wait_until


def _snapshot(hub: Hub, space: str) -> bytes:
    """CLI-safe snapshot read (raw bstr returns cross the CLI lossily)."""
    b64 = assert_ok(hub.client.call(MODULE, "snapshot_b64", space), "snapshot_b64")
    return base64.urlsafe_b64decode(b64 + "=" * (-len(b64) % 4))

# kb.js WS_ORIGIN: ascii "hashweb-kb.workspace.v1" zero-padded to 32 bytes.
WS_ORIGIN = ("hashweb-kb.workspace.v1".encode() + b"\0" * 32)[:32].hex()


def _origin(tag: str) -> str:
    return (tag.encode() + b"\0" * 32)[:32].hex()


def _call(hub: Hub, method: str, *args):
    return assert_ok(hub.client.call(MODULE, method, *args), method)


def create_page(hub: Hub, space: str, parent_obj: str, tag: str, title: str) -> str:
    """kb.js createPage, 1:1 in primitives."""
    origin = _origin(tag)
    ws = _call(hub, "create_kv", space, WS_ORIGIN)  # idempotent open
    del ws
    # childrenListOf(parentObj): seq whose origin is seqId(parentObj).
    list_origin = _call(hub, "seq_id", parent_obj)
    list_obj = _call(hub, "create_seq", space, list_origin)
    n = int(_call(hub, "text_len", space, list_obj))
    elem = _call(hub, "seq_insert_ref", space, list_obj, n, origin)
    page = _call(hub, "create_kv", space, origin)
    _call(hub, "place_at", space, page, elem)  # claimed at birth
    _call(hub, "put_string", space, page, "title", title)
    body_origin = _origin(tag + ".body")
    _call(hub, "put_ref", space, page, "body", body_origin)
    body = _call(hub, "create_seq", space, body_origin)
    leaf_origin = _origin(tag + ".leaf0")
    _call(hub, "create_seq", space, leaf_origin)
    leaf = _call(hub, "seq_id", leaf_origin)
    leaf_elem = _call(hub, "seq_insert_ref", space, body, 0, leaf_origin)
    _call(hub, "place_at", space, leaf, leaf_elem)
    _call(hub, "put_string", space, page, "bodySchema", "tree")
    return page


def tree_of(hub: Hub, space: str) -> list[dict]:
    return json.loads(_call(hub, "kb_page_tree", space))["pages"]


def tree_shape(pages: list[dict]) -> list[tuple[str, int]]:
    return [(p["title"], p["depth"]) for p in pages]


def test_split_layout_containers(hub_a: Hub, space_id: str) -> None:
    """The split-layout subtree: a perpendicular drop wraps target+src in a
    container (kb.js dropOnLeaf/makeContainerNode); the tree read surfaces
    it with depth-parity orientation; unwrapping normalizes away."""
    _call(hub_a, "join_space", space_id)
    ws = _call(hub_a, "create_kv", space_id, WS_ORIGIN)
    page = create_page(hub_a, space_id, ws, "lay.p", "Layout Page")
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))
    body_obj = pb["body_obj"]
    leaf_a = pb["leaves"][0]

    # Two more leaves after the first (insertChildAt at end = raw len).
    origins = [leaf_a["origin"]]
    for tag in ("lay.b", "lay.c"):
        o = _origin(tag)
        obj = _call(hub_a, "create_seq", space_id, o)
        n = int(_call(hub_a, "text_len", space_id, body_obj))
        atom = _call(hub_a, "seq_insert_ref", space_id, body_obj, n, o)
        _call(hub_a, "place_at", space_id, obj, atom)
        origins.append(o)
    for o, txt in zip(origins, ("alpha", "beta", "gamma")):
        _call(hub_a, "text_insert", space_id, _call(hub_a, "seq_id", o), 0, txt)

    # Perpendicular drop: gamma dropped RIGHT of beta → wrap both in a
    # container at beta's slot (kb.js: kids order [target, src]).
    mark = _call(hub_a, "kb_container_mark")
    cont_origin = _origin("lay.cont")
    cont_obj = _call(hub_a, "create_seq", space_id, cont_origin)
    _call(hub_a, "seq_insert_ref", space_id, cont_obj, 0, mark)
    for i, child in enumerate((origins[1], origins[2])):
        atom = _call(hub_a, "seq_insert_ref", space_id, cont_obj, 1 + i, child)
        _call(hub_a, "place_at", space_id, _call(hub_a, "seq_id", child), atom)
    # insertChildAt(body, cont, ti of beta): anchor at beta's OLD atom.
    tree = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["tree"]
    # After the container claimed beta/gamma, the body tree shows [alpha];
    # the container is not yet linked — link it at the end.
    n = int(_call(hub_a, "text_len", space_id, body_obj))
    atom = _call(hub_a, "seq_insert_ref", space_id, body_obj, n, cont_origin)
    _call(hub_a, "place_at", space_id, cont_obj, atom)

    tree = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["tree"]
    assert [n["t"] for n in tree] == ["leaf", "cont"], tree
    assert tree[0]["text"] == "alpha" and tree[0]["depth"] == 1
    kids = tree[1]["children"]
    assert [k["text"] for k in kids] == ["beta", "gamma"], kids
    assert all(k["depth"] == 2 for k in kids)
    # Flat leaves stay in document order across the subtree.
    leaves = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["leaves"]
    assert [l["text"] for l in leaves] == ["alpha", "beta", "gamma"]

    # Unwrap semantics: detach gamma (register delete + atom hygiene);
    # a single-child container is normalize-bait — kb hoists beta. Here we
    # verify the read keeps working mid-normalize: one child remains.
    g = kids[1]
    tomb = _call(hub_a, "tombstone_id")
    _call(hub_a, "place_at", space_id, g["obj"], tomb)
    raw = int(_call(hub_a, "seq_position_of", space_id, g["parent_obj"], g["atom"]))
    if raw >= 0:
        _call(hub_a, "text_remove", space_id, g["parent_obj"], raw, 1)
    tree = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["tree"]
    assert [n["t"] for n in tree] == ["leaf", "cont"]
    assert [k["text"] for k in tree[1]["children"]] == ["beta"]


def test_placement_freeze_fallback(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    """PLACEMENT_SPEC freeze walk: a block whose winning placement names an
    atom in a DELETED container must fall down the chain to its retained
    ghost (the old slot) instead of rendering nowhere — and a concurrent
    two-instance move freezes there too, flagged conflicted, until the next
    place resolves."""
    for hub in (hub_a, hub_b):
        _call(hub, "join_space", space_id)
    ws = _call(hub_a, "create_kv", space_id, WS_ORIGIN)
    page = create_page(hub_a, space_id, ws, "fz.p", "Freeze Page")
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))
    body_obj = pb["body_obj"]
    x = pb["leaves"][0]  # placed at birth: registered, atom in body
    _call(hub_a, "text_insert", space_id, x["obj"], 0, "alpha")

    # Move X into a container C linked at the body's end.
    mark = _call(hub_a, "kb_container_mark")
    c_origin = _origin("fz.cont")
    c_obj = _call(hub_a, "create_seq", space_id, c_origin)
    _call(hub_a, "seq_insert_ref", space_id, c_obj, 0, mark)
    a_in_c = _call(hub_a, "seq_insert_ref", space_id, c_obj, 1, x["origin"])
    _call(hub_a, "place_at", space_id, x["obj"], a_in_c)
    n = int(_call(hub_a, "text_len", space_id, body_obj))
    c_atom = _call(hub_a, "seq_insert_ref", space_id, body_obj, n, c_origin)
    _call(hub_a, "place_at", space_id, c_obj, c_atom)
    tree = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["tree"]
    assert tree[-1]["t"] == "cont", tree
    assert [k["text"] for k in tree[-1]["children"]] == ["alpha"]

    # Delete C (normalize hygiene: tombstone + atom removal). X's winning
    # placement now names an atom in an unrendered container.
    tomb = _call(hub_a, "tombstone_id")
    _call(hub_a, "place_at", space_id, c_obj, tomb)
    raw = int(_call(hub_a, "seq_position_of", space_id, body_obj, c_atom))
    _call(hub_a, "text_remove", space_id, body_obj, raw, 1)
    leaves = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["leaves"]
    # The freeze walk falls back to the retained ghost — X is VISIBLE.
    assert [l["text"] for l in leaves] == ["alpha"], leaves
    assert not leaves[0]["conflicted"]

    def hub_b_sees_alpha() -> bool:
        lv = json.loads(_call(hub_b, "kb_page_blocks", space_id, page))["leaves"]
        if [l["text"] for l in lv] == ["alpha"]:
            return True
        raise AssertionError(f"B sees {lv!r}")
    wait_until(hub_b_sees_alpha, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="B converges to the recovered block")

    # Concurrent moves to DIFFERENT destinations: A offline, both re-place
    # X. (Identical gestures would content-address to the SAME ops and
    # dedupe on merge — no conflict; destinations must differ, as in a
    # real two-instance drag race.)
    _call(hub_a, "set_offline", True)
    na = _call(hub_a, "seq_insert_ref", space_id, body_obj,
               int(_call(hub_a, "text_len", space_id, body_obj)), x["origin"])
    _call(hub_a, "place_at", space_id, x["obj"], na)
    nb = _call(hub_b, "seq_insert_ref", space_id, body_obj, 0, x["origin"])
    _call(hub_b, "place_at", space_id, x["obj"], nb)
    _call(hub_a, "set_offline", False)

    # Deterministic heal for the assertion — exchange snapshots directly.
    # (Network reconnect healing is covered by test_offline_edits_heal_on_
    # reconnect; this test is about the freeze/fallback READ semantics, and
    # the public fleet is too flaky to gate them on.)
    apply_frame(hub_a.client, space_id, _snapshot(hub_b, space_id), "b->a")
    apply_frame(hub_b.client, space_id, _snapshot(hub_a, space_id), "a->b")
    for hub in (hub_a, hub_b):
        lv = json.loads(_call(hub, "kb_page_blocks", space_id, page))["leaves"]
        pl = json.loads(_call(hub, "placement_of", space_id, x["obj"]))
        assert [l["text"] for l in lv] == ["alpha"], (hub.label, lv)
        # Frozen at last-agreed (which is itself in the dead container —
        # the walk falls to the body ghost), flagged conflicted.
        assert lv[0]["conflicted"], (hub.label, pl, lv)

    # The next place names both heads and resolves.
    na = _call(hub_a, "seq_insert_ref", space_id, body_obj,
               int(_call(hub_a, "text_len", space_id, body_obj)), x["origin"])
    _call(hub_a, "place_at", space_id, x["obj"], na)
    lv = json.loads(_call(hub_a, "kb_page_blocks", space_id, page))["leaves"]
    assert [l["text"] for l in lv] == ["alpha"] and not lv[0]["conflicted"], lv


def test_page_graph_and_blocks(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    for hub in (hub_a, hub_b):
        _call(hub, "join_space", space_id)

    ws = _call(hub_a, "create_kv", space_id, WS_ORIGIN)
    root = create_page(hub_a, space_id, ws, "p.root", "Root Page")
    sub = create_page(hub_a, space_id, root, "p.sub", "Sub Page")
    create_page(hub_a, space_id, ws, "p.two", "Second Page")

    got = tree_shape(tree_of(hub_a, space_id))
    assert got == [("Root Page", 0), ("Sub Page", 1), ("Second Page", 0)], got

    # Blocks read: type into the root page's first leaf, mark a range.
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, root))
    assert pb["title"] == "Root Page"
    assert len(pb["leaves"]) == 1
    leaf = pb["leaves"][0]["obj"]
    _call(hub_a, "text_insert", space_id, leaf, 0, "hello marked world")
    _call(hub_a, "mark_range_closed", space_id, leaf, 6, 12, "bold", "on")
    _call(hub_a, "put_string", space_id, root, "blockKind:" + pb["leaves"][0]["origin"], "bullet")

    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, root))
    lf = pb["leaves"][0]
    assert lf["text"] == "hello marked world"
    assert lf["kind"] == "bullet"
    kinds = [frozenset(m["kind"] for m in s["marks"]) for s in lf["spans"]]
    assert frozenset({"bold"}) in kinds, lf["spans"]

    # Image embed: a ref atom whose payload is a provided artifact must
    # classify as "image" (placeholder-first classification, resolved case).
    png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
    png_b64 = base64.urlsafe_b64encode(png).decode().rstrip("=")
    aid = _call(hub_a, "provide_bytes_b64", space_id, png_b64)
    n = int(_call(hub_a, "text_len", space_id, leaf))
    _call(hub_a, "seq_insert_ref", space_id, leaf, n, aid)
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, root))
    embeds = pb["leaves"][0]["embeds"]
    assert [e["kind"] for e in embeds] == ["image"], embeds
    assert embeds[0]["payload"] == aid

    # Table embed: a seq of row refs, rows of cell refs, cells text seqs
    # (kb.js insertTableAt) — the read must surface rows/cells inline.
    t_origin = _origin("p.root.tbl")
    t_obj = _call(hub_a, "create_seq", space_id, t_origin)
    for r in range(2):
        r_origin = _origin(f"p.root.tbl.r{r}")
        r_obj = _call(hub_a, "create_seq", space_id, r_origin)
        for c in range(2):
            c_origin = _origin(f"p.root.tbl.r{r}c{c}")
            _call(hub_a, "create_seq", space_id, c_origin)
            _call(hub_a, "seq_insert_ref", space_id, r_obj, c, c_origin)
        _call(hub_a, "seq_insert_ref", space_id, t_obj, r, r_origin)
    n = int(_call(hub_a, "text_len", space_id, leaf))
    _call(hub_a, "seq_insert_ref", space_id, leaf, n, t_origin)
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, root))
    tbl = [e for e in pb["leaves"][0]["embeds"] if e["kind"] == "table"]
    assert len(tbl) == 1 and len(tbl[0]["rows"]) == 2, tbl
    assert len(tbl[0]["rows"][0]) == 2
    cell = tbl[0]["rows"][0][0]["obj"]
    _call(hub_a, "text_insert", space_id, cell, 0, "cell A1")
    pb = json.loads(_call(hub_a, "kb_page_blocks", space_id, root))
    tbl = [e for e in pb["leaves"][0]["embeds"] if e["kind"] == "table"]
    assert tbl[0]["rows"][0][0]["text"] == "cell A1", tbl

    # Comments: mark a range comment:<tag>, thread = seq at the tag origin.
    tag = _origin("p.root.cmt")
    _call(hub_a, "create_seq", space_id, tag)
    _call(hub_a, "mark_range", space_id, leaf, 0, 5, "comment:" + tag, "on")
    thread = _call(hub_a, "seq_id", tag)
    _call(hub_a, "text_insert", space_id, thread, 0, "first message\n")
    cs = json.loads(_call(hub_a, "kb_comments", space_id, root))
    assert len(cs) == 1 and cs[0]["tag"] == tag, cs
    assert cs[0]["fragments"][0]["quote"] == "hello", cs
    assert cs[0]["messages"] == ["first message"], cs
    # Resolve: tombstone every fragment; the thread drops out of the read.
    f = cs[0]["fragments"][0]
    _call(hub_a, "unmark_range", space_id, f["obj"], f["start"], f["end"], "comment:" + tag)
    cs = json.loads(_call(hub_a, "kb_comments", space_id, root))
    assert cs == [], cs

    # Delete the second page: register detach + atom hygiene (kb.js delete).
    pages = tree_of(hub_a, space_id)
    second = next(p for p in pages if p["title"] == "Second Page")
    tomb = _call(hub_a, "tombstone_id")
    _call(hub_a, "place_at", space_id, second["obj"], tomb)
    _call(hub_a, "text_remove", space_id, second["list_obj"], second["raw_idx"], 1)
    got = tree_shape(tree_of(hub_a, space_id))
    assert got == [("Root Page", 0), ("Sub Page", 1)], got

    # Raya converges to the same graph and page content.
    def raya_converged() -> bool:
        shape = tree_shape(tree_of(hub_b, space_id))
        if shape != [("Root Page", 0), ("Sub Page", 1)]:
            raise AssertionError(f"Raya tree: {shape!r}")
        pb_b = json.loads(_call(hub_b, "kb_page_blocks", space_id, root))
        # The leaf ends with the embedded image's U+FFFC atom.
        if pb_b["leaves"] and pb_b["leaves"][0]["text"].startswith("hello marked world"):
            return True
        raise AssertionError(f"Raya leaves: {pb_b['leaves']!r}")

    wait_until(raya_converged, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya converges to the page graph")
