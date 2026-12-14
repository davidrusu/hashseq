"""Single-hub lifecycle: everything here is local to one daemon — no
cross-hub gossip — so it validates the module surface even when the fleet
is having a bad day (only the online gate in setup depends on it)."""

from __future__ import annotations

from conftest import Hub, HubFactory
from libs.helpers import (
    MODULE,
    apply_frame,
    assert_ok,
    get_snapshot,
    get_status,
    read_fixture,
)


def test_lifecycle_smoke(hub_factory: HubFactory, space_id: str) -> None:
    hub: Hub = hub_factory("Solo")
    client = hub.client

    status = get_status(client)
    assert status["delivery_state"] == "online"
    assert status["space_count"] == 0

    # Join is idempotent; the space starts empty.
    assert_ok(client.call(MODULE, "join_space", space_id), "join_space")
    assert_ok(client.call(MODULE, "join_space", space_id), "join_space (again)")
    assert client.call(MODULE, "list_spaces") == [space_id]
    empty = get_snapshot(client, space_id)
    assert isinstance(empty, bytes)

    # Applying a snapshot frame into an empty space makes the hub's canonical
    # ops snapshot EQUAL the fixture bytes: same op set, same encoding — no
    # network involved.
    snap_a = read_fixture("snapshot-a.bin")
    apply_frame(client, space_id, snap_a, "apply_frame")
    assert get_snapshot(client, space_id) == snap_a

    space_status = client.call(MODULE, "space_status", space_id)
    assert space_status["space_id"] == space_id
    assert space_status["object_count"] == 1

    # Replays are CRDT no-ops.
    apply_frame(client, space_id, snap_a, "apply_frame (replay)")
    assert get_snapshot(client, space_id) == snap_a

    # Persistence: the space reloads from disk after leave + rejoin.
    # list_spaces reports KNOWN spaces (memory ∪ disk), so the left space
    # stays listed — leave persists its state file by design.
    assert_ok(client.call(MODULE, "leave_space", space_id), "leave_space")
    assert client.call(MODULE, "list_spaces") == [space_id]
    assert_ok(client.call(MODULE, "join_space", space_id), "join_space (reload)")
    assert get_snapshot(client, space_id) == snap_a

    # Shutdown is idempotent.
    assert_ok(client.call(MODULE, "shutdown"), "shutdown")
    assert_ok(client.call(MODULE, "shutdown"), "shutdown (again)")
