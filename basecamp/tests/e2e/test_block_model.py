"""The Stage-1 block-document model, exercised through the same hub call
sequence the Nool backend uses (openDocument / splitBlock / joinBlock). Proves
the flat-block composition — body seq of ref-atoms + per-leaf placement
membership — builds and converges across two hubs, independent of the QML.
"""

from __future__ import annotations

import json

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import MODULE, assert_ok, wait_until

# Mirror the Nool backend's well-known seeds (ASCII, padded to 32 bytes, hex).
BODY_ORIGIN = ("hashweb.kb.body.v1".encode() + b"\0" * 32)[:32].hex()
LEAF0_ORIGIN = ("hashweb.kb.body.v1.leaf0".encode() + b"\0" * 32)[:32].hex()


def _rand_origin(tag: str) -> str:
    return (tag.encode() + b"\0" * 32)[:32].hex()


def blocks_of(hub: Hub, space: str, body: str) -> list[tuple[str, str, str]]:
    """Replicate rebuildBlocks: walk body atoms, placement-filter to live
    leaves, dedup by origin. Returns [(leaf_object, text, winning_atom)] —
    the atom is the anchor structural edits use to find a block's RAW seq
    position (live indices diverge from raw positions once ghosts exist)."""
    c = hub.client
    tomb = assert_ok(c.call(MODULE, "tombstone_id"), "tomb")
    n = int(assert_ok(c.call(MODULE, "text_len", space, body), "body len"))
    out: list[tuple[str, str, str]] = []
    seen: set[str] = set()
    for i in range(n):
        origin = assert_ok(c.call(MODULE, "payload_at", space, body, i), "payload")
        if not origin or origin in seen:
            continue
        atom = assert_ok(c.call(MODULE, "seq_id_at", space, body, i), "atom")
        leaf = assert_ok(c.call(MODULE, "create_seq", space, origin), "leaf")
        pl = json.loads(assert_ok(c.call(MODULE, "placement_of", space, leaf), "pl"))
        live = pl["empty"]
        if not live:
            head = pl["chain"][0] if pl["chain"] else ""
            live = head == atom and head != tomb
        if not live:
            continue
        seen.add(origin)
        out.append((leaf, assert_ok(c.call(MODULE, "text", space, leaf), "text"), atom))
    return out


def texts_of(hub: Hub, space: str, body: str) -> list[str]:
    return [t for _, t, _ in blocks_of(hub, space, body)]


def open_document(hub: Hub, space: str) -> str:
    c = hub.client
    assert_ok(c.call(MODULE, "join_space", space), "join")
    body = assert_ok(c.call(MODULE, "create_seq", space, BODY_ORIGIN), "body")
    if not blocks_of(hub, space, body):
        c.call(MODULE, "create_seq", space, LEAF0_ORIGIN)
        leaf = assert_ok(c.call(MODULE, "seq_id", LEAF0_ORIGIN), "leaf0 id")
        atom = assert_ok(c.call(MODULE, "seq_insert_ref", space, body, 0, LEAF0_ORIGIN), "ref")
        assert_ok(c.call(MODULE, "place_at", space, leaf, atom), "place")
    return body


def split(hub: Hub, space: str, body: str, block: str, caret: int, blocks: list) -> str:
    """Mirror splitBlock: authoritative text from the hub; the new ref is
    anchored at the block's winning atom's RAW position (a live index is not
    a raw position once ghost atoms accumulate)."""
    c = hub.client
    ci = next(i for i, (obj, _, _) in enumerate(blocks) if obj == block)
    new_origin = _rand_origin(f"leaf.{block[:8]}.{caret}")
    new_leaf = assert_ok(c.call(MODULE, "create_seq", space, new_origin), "new leaf")
    text = assert_ok(c.call(MODULE, "text", space, block), "text")
    tail = text[caret:]
    if tail:
        assert_ok(c.call(MODULE, "text_remove", space, block, caret, len(tail)), "detach tail")
        assert_ok(c.call(MODULE, "text_insert", space, new_leaf, 0, tail), "move tail")
    raw = int(assert_ok(c.call(MODULE, "seq_position_of", space, body, blocks[ci][2]), "raw pos"))
    assert raw >= 0, "block atom not found in body seq"
    atom = assert_ok(c.call(MODULE, "seq_insert_ref", space, body, raw + 1, new_origin), "ref")
    assert_ok(c.call(MODULE, "place_at", space, new_leaf, atom), "place")
    return new_leaf


def join(hub: Hub, space: str, body: str, blocks: list, ci: int) -> None:
    """Mirror joinBlock: merge text up, tombstone the register, and remove
    the raw atom as hygiene so ghosts don't accumulate."""
    c = hub.client
    prev_obj = blocks[ci - 1][0]
    cur_obj, _, cur_atom = blocks[ci]
    cur_text = assert_ok(c.call(MODULE, "text", space, cur_obj), "cur text")
    join_at = int(assert_ok(c.call(MODULE, "text_len", space, prev_obj), "prev len"))
    if cur_text:
        assert_ok(c.call(MODULE, "text_insert", space, prev_obj, join_at, cur_text), "merge")
    tomb = assert_ok(c.call(MODULE, "tombstone_id"), "tomb")
    assert_ok(c.call(MODULE, "place_at", space, cur_obj, tomb), "tombstone")
    raw = int(assert_ok(c.call(MODULE, "seq_position_of", space, body, cur_atom), "raw pos"))
    if raw >= 0:
        assert_ok(c.call(MODULE, "text_remove", space, body, raw, 1), "remove atom")


def test_block_document_converges(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    body_a = open_document(hub_a, space_id)

    # Saro writes one block, splits it into three.
    b = blocks_of(hub_a, space_id, body_a)
    assert len(b) == 1, f"seeded exactly one block, got {b}"
    first = b[0][0]
    assert_ok(hub_a.client.call(MODULE, "text_insert", space_id, first, 0, "one two three"), "type")
    b = blocks_of(hub_a, space_id, body_a)
    split(hub_a, space_id, body_a, first, 7, b)   # "one two| three" -> two blocks
    b = blocks_of(hub_a, space_id, body_a)
    assert [t for _, t, _ in b] == ["one two", " three"], b
    split(hub_a, space_id, body_a, b[0][0], 3, blocks_of(hub_a, space_id, body_a))
    got = texts_of(hub_a, space_id, body_a)
    assert got == ["one", " two", " three"], got

    # Raya derives the same document from the same seeds and converges to the
    # same three blocks in the same order.
    body_b = open_document(hub_b, space_id)

    def raya_has_three() -> bool:
        rb = texts_of(hub_b, space_id, body_b)
        if rb == ["one", " two", " three"]:
            return True
        raise AssertionError(f"Raya sees {rb!r}")

    wait_until(raya_has_three, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya converges to the three split blocks")

    # Join: the middle block merges up and drops on both sides.
    join(hub_a, space_id, body_a, blocks_of(hub_a, space_id, body_a), 1)

    got2 = texts_of(hub_a, space_id, body_a)
    assert got2 == ["one two", " three"], got2

    def raya_joined() -> bool:
        rb = texts_of(hub_b, space_id, body_b)
        if rb == ["one two", " three"]:
            return True
        raise AssertionError(f"Raya sees {rb!r}")

    wait_until(raya_joined, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya sees the join")


def test_split_after_ghost_keeps_order(hub_a: Hub, space_id: str) -> None:
    """Regression: ghost atoms (a dead ref left behind — e.g. an old-style
    join that only tombstoned, or a kb.js move) make raw body positions
    diverge from live indices. The split anchored on the block's winning atom
    must still place the new block right after it; the old live-index insert
    scattered it into the middle of the document."""
    c = hub_a.client
    body = open_document(hub_a, space_id)
    b = blocks_of(hub_a, space_id, body)
    first = b[0][0]
    assert_ok(c.call(MODULE, "text_insert", space_id, first, 0, "one two three"), "type")
    split(hub_a, space_id, body, first, 7, blocks_of(hub_a, space_id, body))
    b = blocks_of(hub_a, space_id, body)
    split(hub_a, space_id, body, b[0][0], 3, blocks_of(hub_a, space_id, body))
    assert texts_of(hub_a, space_id, body) == ["one", " two", " three"]

    # Old-style join of the middle block: tombstone only — the dead ref atom
    # stays in the body seq as a ghost (as pre-fix documents have).
    b = blocks_of(hub_a, space_id, body)
    prev_obj, mid = b[0][0], b[1]
    join_at = int(assert_ok(c.call(MODULE, "text_len", space_id, prev_obj), "len"))
    assert_ok(c.call(MODULE, "text_insert", space_id, prev_obj, join_at, mid[1]), "merge")
    tomb = assert_ok(c.call(MODULE, "tombstone_id"), "tomb")
    assert_ok(c.call(MODULE, "place_at", space_id, mid[0], tomb), "tombstone")
    assert texts_of(hub_a, space_id, body) == ["one two", " three"]

    # Split the LAST block: with the ghost present, live index 1 is raw
    # position 2 — the anchored insert must land after " th", not before it.
    b = blocks_of(hub_a, space_id, body)
    split(hub_a, space_id, body, b[1][0], 3, b)  # " th|ree"
    got = texts_of(hub_a, space_id, body)
    assert got == ["one two", " th", "ree"], got
