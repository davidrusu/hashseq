"""Structural document API over two hubs: kv registers, seq ref-atoms,
placement, and moves all converge across the delivery network — the
foundation the QML block editor is built on."""

from __future__ import annotations

import json

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import MODULE, assert_ok, wait_until

# A page-like kv seed (letters, per the CLI all-digit gotcha).
PAGE_ORIGIN = "cd" * 32
DOC_ORIGIN = "ce" * 32


def test_kv_registers_and_refs_converge(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    a, b = hub_a.client, hub_b.client
    assert_ok(a.call(MODULE, "join_space", space_id), "join Saro")
    assert_ok(b.call(MODULE, "join_space", space_id), "join Raya")

    # Derivation is pure + identical on both hubs.
    kv_a = assert_ok(a.call(MODULE, "kv_id", PAGE_ORIGIN), "kv_id Saro")
    kv_b = assert_ok(b.call(MODULE, "kv_id", PAGE_ORIGIN), "kv_id Raya")
    assert kv_a == kv_b and len(kv_a) == 64

    page = assert_ok(a.call(MODULE, "create_kv", space_id, PAGE_ORIGIN), "create_kv")
    assert page == kv_a, "opened id must equal the derived id"
    assert assert_ok(a.call(MODULE, "is_kv", space_id, page), "is_kv") is True

    # Saro sets a title register; Raya must read it back over the wire.
    assert_ok(a.call(MODULE, "put_string", space_id, page, "title", "Shared Page"), "put title")

    def raya_sees_title() -> bool:
        assert_ok(b.call(MODULE, "create_kv", space_id, PAGE_ORIGIN), "raya open page")
        read = json.loads(assert_ok(b.call(MODULE, "read_key", space_id, page, "title"), "read"))
        return read.get("kind") == "one" and read["values"][0].get("value") == "Shared Page"

    wait_until(raya_sees_title, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya reads the title register")

    # Ref-atom: embed a doc's origin into a children-list seq, then claim it
    # via the placement register (the birth primitive insertChildAt).
    doc = assert_ok(a.call(MODULE, "create_seq", space_id, DOC_ORIGIN), "create doc seq")
    list_id = assert_ok(a.call(MODULE, "seq_id", page), "children-list id (derived)")
    assert_ok(a.call(MODULE, "create_seq", space_id, page), "open children list")
    # NB: the children-list seq's ORIGIN is `page` (the object id), and its
    # object id is seq_id(page) — mirrors kb's childrenListOf.
    atom = assert_ok(a.call(MODULE, "seq_insert_ref", space_id, list_id, 0, DOC_ORIGIN), "insert ref")
    assert len(atom) == 64
    place = assert_ok(a.call(MODULE, "place_at", space_id, doc, atom), "place_at")
    assert len(place) == 64

    # payload_at reads the embedded origin back; placement chain names the atom.
    assert assert_ok(a.call(MODULE, "payload_at", space_id, list_id, 0), "payload_at") == DOC_ORIGIN
    pl = json.loads(assert_ok(a.call(MODULE, "placement_of", space_id, doc), "placement_of"))
    assert pl["empty"] is False and pl["chain"] and pl["chain"][0] == atom

    # It all converges: Raya independently derives the list, reads the atom
    # payload, and sees the same winning placement.
    def raya_sees_structure() -> bool:
        assert_ok(b.call(MODULE, "create_seq", space_id, page), "raya open list")
        payload = assert_ok(b.call(MODULE, "payload_at", space_id, list_id, 0), "raya payload_at")
        if payload != DOC_ORIGIN:
            return False
        assert_ok(b.call(MODULE, "create_seq", space_id, DOC_ORIGIN), "raya open doc")
        rpl = json.loads(assert_ok(b.call(MODULE, "placement_of", space_id, doc), "raya placement"))
        return bool(rpl["chain"]) and rpl["chain"][0] == atom

    wait_until(raya_sees_structure, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya sees the ref-atom + placement")


def test_kv_objects_and_delete(hub_a: Hub, space_id: str) -> None:
    a = hub_a.client
    assert_ok(a.call(MODULE, "join_space", space_id), "join")
    page = assert_ok(a.call(MODULE, "create_kv", space_id, PAGE_ORIGIN), "create_kv")
    assert_ok(a.call(MODULE, "put_string", space_id, page, "title", "T"), "put title")
    assert_ok(a.call(MODULE, "put_string", space_id, page, "blockKind:x", "bullet"), "put reg")

    keys = json.loads(assert_ok(a.call(MODULE, "keys", space_id, page), "keys"))
    assert set(keys) == {"title", "blockKind:x"}

    objs = json.loads(assert_ok(a.call(MODULE, "kv_objects", space_id), "kv_objects"))
    assert any(o["obj"] == page for o in objs)

    assert_ok(a.call(MODULE, "del_key", space_id, page, "blockKind:x"), "del")
    keys2 = json.loads(assert_ok(a.call(MODULE, "keys", space_id, page), "keys after del"))
    assert keys2 == ["title"]

    # tombstone_id is a stable derived constant.
    tomb = assert_ok(a.call(MODULE, "tombstone_id"), "tombstone")
    assert len(tomb) == 64
