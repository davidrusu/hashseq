"""Document-API e2e: real authoring, no fixtures. Saro types into a text
object through the hub's document API; Raya derives the same object from the
same seed and reads Saro's words off the delivery network; then Raya replies
and both replicas converge to the same interleaved text."""

from __future__ import annotations

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import MODULE, assert_ok, wait_until

# Any 32-byte seed both sides agree on out-of-band; the derived object id is
# what actually names the document. Must contain a non-digit: the logoscore
# CLI coerces all-digit args to numbers (a 64-digit hex seed became a double
# and reached the module as ""), so e.g. "22"*32 is unusable via the CLI.
ORIGIN_HEX = "ab" * 32

SARO_SAYS = "saro: typed through the hub\n"
RAYA_SAYS = "raya: read off the network, replying\n"


def _open_doc(hub: Hub, space_id: str) -> str:
    assert_ok(hub.client.call(MODULE, "join_space", space_id), f"join_space ({hub.label})")
    obj = assert_ok(
        hub.client.call(MODULE, "create_seq", space_id, ORIGIN_HEX),
        f"create_seq ({hub.label})",
    )
    assert isinstance(obj, str) and len(obj) == 64, f"object id shape: {obj!r}"
    return obj


def _read_text(hub: Hub, space_id: str, obj: str) -> str:
    return assert_ok(hub.client.call(MODULE, "text", space_id, obj), f"text ({hub.label})")


def test_two_hubs_type_at_each_other(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    obj_a = _open_doc(hub_a, space_id)
    obj_b = _open_doc(hub_b, space_id)
    assert obj_a == obj_b, "same seed must derive the same object id on both hubs"
    obj = obj_a

    # Saro types; the edit must reach Raya's replica over delivery.
    assert_ok(
        hub_a.client.call(MODULE, "text_insert", space_id, obj, 0, SARO_SAYS),
        "text_insert (Saro)",
    )
    assert _read_text(hub_a, space_id, obj) == SARO_SAYS

    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == SARO_SAYS or None,
        timeout=CONVERGE_TIMEOUT,
        interval=3.0,
        desc=f"Raya reads Saro's text in {space_id}",
    )

    # Raya replies at the end; both must converge to identical text.
    raya_len = assert_ok(hub_b.client.call(MODULE, "text_len", space_id, obj), "text_len (Raya)")
    assert_ok(
        hub_b.client.call(MODULE, "text_insert", space_id, obj, raya_len, RAYA_SAYS),
        "text_insert (Raya)",
    )

    def converged() -> bool:
        a = _read_text(hub_a, space_id, obj)
        b = _read_text(hub_b, space_id, obj)
        if a == b and SARO_SAYS in a and RAYA_SAYS in a:
            return True
        raise AssertionError(f"Saro sees {a!r}, Raya sees {b!r}")

    wait_until(
        converged,
        timeout=CONVERGE_TIMEOUT,
        interval=3.0,
        desc="both hubs at identical text containing both lines",
    )

    # And a removal round-trips too: Saro deletes Raya's line.
    text = _read_text(hub_a, space_id, obj)
    start = text.index(RAYA_SAYS)
    assert_ok(
        hub_a.client.call(MODULE, "text_remove", space_id, obj, start, len(RAYA_SAYS)),
        "text_remove (Saro)",
    )
    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == SARO_SAYS or None,
        timeout=CONVERGE_TIMEOUT,
        interval=3.0,
        desc="Raya sees the removal",
    )


def test_cursor_stability_under_remote_edits(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    """The reason cursors are objects: Saro's caret is anchored in the CRDT,
    so Raya's concurrent edits shift it with its neighborhood, and Saro's
    continued typing stays contiguous with what Saro already typed."""
    obj = _open_doc(hub_a, space_id)
    assert _open_doc(hub_b, space_id) == obj

    # Saro types "abc" as three keystrokes through one cursor.
    cid = assert_ok(
        hub_a.client.call(MODULE, "cursor_create", space_id, obj, 0), "cursor_create"
    )
    for ch in "abc":
        assert_ok(
            hub_a.client.call(MODULE, "cursor_insert", space_id, cid, ch),
            f"cursor_insert({ch!r})",
        )
    assert _read_text(hub_a, space_id, obj) == "abc"
    assert assert_ok(hub_a.client.call(MODULE, "cursor_pos", space_id, cid), "cursor_pos") == 3

    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == "abc" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Raya sees 'abc'",
    )

    # Raya prefixes the line; Saro's caret must ride along: 3 -> 5.
    assert_ok(hub_b.client.call(MODULE, "text_insert", space_id, obj, 0, "> "), "prefix (Raya)")
    wait_until(
        lambda: _read_text(hub_a, space_id, obj) == "> abc" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Saro sees the prefix",
    )
    assert assert_ok(hub_a.client.call(MODULE, "cursor_pos", space_id, cid), "cursor_pos") == 5

    # Saro keeps typing through the same cursor: contiguous with "abc".
    assert_ok(hub_a.client.call(MODULE, "cursor_insert", space_id, cid, "def"), "cursor_insert")
    assert _read_text(hub_a, space_id, obj) == "> abcdef"

    # Backspace erases what the cursor just typed.
    assert_ok(hub_a.client.call(MODULE, "cursor_backspace", space_id, cid, 3), "cursor_backspace")
    assert _read_text(hub_a, space_id, obj) == "> abc"

    # Anchor heal: Raya deletes the very char Saro's caret anchors on ("c").
    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == "> abc" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Raya caught up to '> abc'",
    )
    assert_ok(hub_b.client.call(MODULE, "text_remove", space_id, obj, 4, 1), "remove 'c' (Raya)")
    wait_until(
        lambda: _read_text(hub_a, space_id, obj) == "> ab" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Saro sees 'c' removed",
    )
    healed = assert_ok(hub_a.client.call(MODULE, "cursor_pos", space_id, cid), "cursor_pos")
    assert healed == 4, f"caret heals to clamped last-known position, got {healed}"
    assert_ok(hub_a.client.call(MODULE, "cursor_insert", space_id, cid, "!"), "insert post-heal")
    assert _read_text(hub_a, space_id, obj) == "> ab!"

    # Move + forward-delete round out the surface; drop is idempotent.
    assert_ok(hub_a.client.call(MODULE, "cursor_move", space_id, cid, 0), "cursor_move")
    assert_ok(hub_a.client.call(MODULE, "cursor_delete", space_id, cid, 2), "cursor_delete")
    assert _read_text(hub_a, space_id, obj) == "ab!"
    assert_ok(hub_a.client.call(MODULE, "cursor_drop", space_id, cid), "cursor_drop")
    assert_ok(hub_a.client.call(MODULE, "cursor_drop", space_id, cid), "cursor_drop (again)")

    # And the whole dance converges: Raya ends at Saro's exact text.
    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == "ab!" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Raya converges to 'ab!'",
    )


def test_offline_edits_heal_on_reconnect(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    """set_offline mutes the network both ways; edits made while offline are
    CONCURRENT with the other side's, and reconnecting heals to one text
    (the reconnect hello pushes ours out; peers answer with catch-ups)."""
    obj = _open_doc(hub_a, space_id)
    assert _open_doc(hub_b, space_id) == obj

    # Baseline so both replicas share history before diverging.
    assert_ok(hub_a.client.call(MODULE, "text_insert", space_id, obj, 0, "base\n"), "seed")
    wait_until(
        lambda: _read_text(hub_b, space_id, obj) == "base\n" or None,
        timeout=CONVERGE_TIMEOUT, interval=3.0, desc="Raya sees the seed",
    )

    # Saro goes dark and both sides edit concurrently.
    assert assert_ok(hub_a.client.call(MODULE, "set_offline", True), "set_offline") is True
    status = hub_a.client.call(MODULE, "status")
    assert status["delivery_state"] == "offline", status

    assert_ok(
        hub_a.client.call(MODULE, "text_insert", space_id, obj, 5, "saro offline\n"),
        "offline edit (Saro)",
    )
    assert_ok(
        hub_b.client.call(MODULE, "text_insert", space_id, obj, 5, "raya online\n"),
        "concurrent edit (Raya)",
    )

    # Reconnect: the hello exchange must merge both edits on both hubs.
    assert assert_ok(hub_a.client.call(MODULE, "set_offline", False), "set_offline off") is False

    def healed() -> bool:
        a = _read_text(hub_a, space_id, obj)
        b = _read_text(hub_b, space_id, obj)
        if a == b and "saro offline\n" in a and "raya online\n" in a and a.startswith("base\n"):
            return True
        raise AssertionError(f"Saro sees {a!r}, Raya sees {b!r}")

    wait_until(healed, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="offline + online edits merged identically on both hubs")


def test_document_api_errors(hub_a: Hub, space_id: str) -> None:
    """Error paths return result errors — never crash the module (panic=abort
    would take the whole process down, so bounds land here as errors)."""
    assert_ok(hub_a.client.call(MODULE, "join_space", space_id), "join_space")
    obj = assert_ok(hub_a.client.call(MODULE, "create_seq", space_id, ORIGIN_HEX), "create_seq")

    for op, args in [
        ("create_seq", [space_id, "zz"]),                # bad seed hex
        ("text", [space_id, "ab" * 32]),                 # unknown object
        ("text_insert", [space_id, obj, 5, "x"]),        # idx > len
        ("text_insert", [space_id, obj, -1, "x"]),       # negative idx
        ("text_remove", [space_id, obj, 0, 1]),          # remove from empty
        ("text_insert", ["not-joined", obj, 0, "x"]),    # unknown space
    ]:
        result = hub_a.client.call(MODULE, op, *args)
        assert isinstance(result, dict) and result.get("success") is False, (
            f"{op}{args!r} should fail cleanly, got {result!r}"
        )

    # The module is still alive and consistent after all of that.
    assert assert_ok(hub_a.client.call(MODULE, "text", space_id, obj), "text") == ""
