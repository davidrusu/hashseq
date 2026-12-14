"""Marks + artifact authoring e2e: the surface the kb editor's formatting and
image embeds ride on. Saro marks a range and provides an artifact; Raya sees
the same coalesced spans and resolves the same bytes off the network."""

from __future__ import annotations

import base64
import json

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import MODULE, as_bytes, assert_ok, wait_until

ORIGIN_HEX = "cd" * 32


def _open_doc(hub: Hub, space_id: str) -> str:
    assert_ok(hub.client.call(MODULE, "join_space", space_id), f"join_space ({hub.label})")
    return assert_ok(
        hub.client.call(MODULE, "create_seq", space_id, ORIGIN_HEX),
        f"create_seq ({hub.label})",
    )


def _spans(hub: Hub, space_id: str, obj: str) -> list:
    return json.loads(
        assert_ok(hub.client.call(MODULE, "marked_spans", space_id, obj), "marked_spans")
    )


def _mark_shape(spans: list) -> list[tuple[str, frozenset]]:
    """(text, kinds) per span, adjacent same-kinds spans coalesced — the
    store may keep boundaries where tombstoned marks start/stop."""
    out: list[tuple[str, frozenset]] = []
    for s in spans:
        kinds = frozenset(m["kind"] for m in s["marks"])
        if out and out[-1][1] == kinds:
            out[-1] = (out[-1][0] + s["text"], kinds)
        else:
            out.append((s["text"], kinds))
    return out


def test_marks_converge(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    obj = _open_doc(hub_a, space_id)
    assert _open_doc(hub_b, space_id) == obj

    assert_ok(
        hub_a.client.call(MODULE, "text_insert", space_id, obj, 0, "one two three"),
        "type",
    )
    # bold "two" (closed range: typing after must land outside).
    assert_ok(
        hub_a.client.call(MODULE, "mark_range_closed", space_id, obj, 4, 7, "bold", "1"),
        "mark",
    )
    want = [("one ", frozenset()), ("two", {"bold"}), (" three", frozenset())]
    got = _mark_shape(_spans(hub_a, space_id, obj))
    assert got == [(t, frozenset(k)) for t, k in want], got

    def raya_sees_marks() -> bool:
        got = _mark_shape(_spans(hub_b, space_id, obj))
        if got == [(t, frozenset(k)) for t, k in want]:
            return True
        raise AssertionError(f"Raya sees {got!r}")

    wait_until(raya_sees_marks, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya converges to the marked spans")

    # Partial unmark: "tw" loses bold, "o" keeps it.
    assert_ok(
        hub_a.client.call(MODULE, "unmark_range", space_id, obj, 4, 6, "bold"),
        "unmark",
    )
    got = _mark_shape(_spans(hub_a, space_id, obj))
    assert got == [
        ("one tw", frozenset()),
        ("o", frozenset({"bold"})),
        (" three", frozenset()),
    ], got


def test_artifact_roundtrip(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    _open_doc(hub_a, space_id)
    _open_doc(hub_b, space_id)

    payload = b"\x89PNG fake image bytes \x00\x01\x02" * 10
    payload_b64 = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    # provide_bytes' raw-bstr param doesn't survive the CLI transport (see
    # helpers.apply_frame); module peers use the binary form.
    aid = assert_ok(
        hub_a.client.call(MODULE, "provide_bytes_b64", space_id, payload_b64),
        "provide_bytes_b64",
    )
    assert isinstance(aid, str) and len(aid) == 64, aid
    # Identical bytes dedupe to the same id.
    assert assert_ok(
        hub_a.client.call(MODULE, "provide_bytes_b64", space_id, payload_b64), "dedupe"
    ) == aid

    def bytes_of(hub: Hub) -> bytes:
        # bstr returns cross the CLI lossily; the b64 twin is the text-safe read.
        b64 = assert_ok(
            hub.client.call(MODULE, "resolve_bytes_b64", space_id, aid), "resolve_bytes_b64"
        )
        return base64.urlsafe_b64decode(b64 + "=" * (-len(b64) % 4))

    assert bytes_of(hub_a) == payload

    def raya_has_bytes() -> bool:
        got = bytes_of(hub_b)
        if got == payload:
            return True
        raise AssertionError(f"Raya has {len(got)} bytes")

    wait_until(raya_has_bytes, timeout=CONVERGE_TIMEOUT, interval=3.0,
               desc="Raya resolves the artifact bytes")
