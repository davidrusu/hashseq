"""The phase-1 milestone (BASECAMP_MODULE.md): two hub replicas, each fed
DIFFERENT knowledge of the same document, converge over the delivery network
to byte-identical snapshots.

The fixtures (regenerate with `cargo run --example basecamp_e2e_fixtures`)
were authored into the same derived object from two stores, and `merged.bin`
is their union's canonical encoding — "equal op sets ⟺ identical snapshots"
makes it the exact oracle: no decoding happens in this test, byte equality
IS the convergence check.
"""

from __future__ import annotations

from conftest import CONVERGE_TIMEOUT, Hub
from libs.helpers import (
    MODULE,
    apply_frame,
    assert_ok,
    get_snapshot,
    read_fixture,
    wait_until,
)


def test_two_hubs_converge(hub_a: Hub, hub_b: Hub, space_id: str) -> None:
    merged = read_fixture("merged.bin")

    # Join on both sides first: each hub subscribes the space's topic and
    # broadcasts its snapshot hello once the subscribe lands.
    assert_ok(hub_a.client.call(MODULE, "join_space", space_id), "join_space (Saro)")
    assert_ok(hub_b.client.call(MODULE, "join_space", space_id), "join_space (Raya)")

    # Feed each hub a DIFFERENT half of the document.
    apply_frame(hub_a.client, space_id, read_fixture("snapshot-a.bin"), "apply_frame (Saro)")
    apply_frame(hub_b.client, space_id, read_fixture("snapshot-b.bin"), "apply_frame (Raya)")

    # Convergence: gossip (post-merge broadcasts + snapshot hellos + catch-up
    # replies) must drive BOTH hubs to exactly the merged canonical bytes.
    # Not-yet-converged raises, so wait_until's timeout message carries the
    # last observed sizes as the diagnostic.
    def check() -> bool:
        a = get_snapshot(hub_a.client, space_id)
        b = get_snapshot(hub_b.client, space_id)
        if a == merged and b == merged:
            return True
        raise AssertionError(
            f"Saro={len(a)}B{' (=merged)' if a == merged else ''}, "
            f"Raya={len(b)}B{' (=merged)' if b == merged else ''}"
        )

    wait_until(
        check,
        timeout=CONVERGE_TIMEOUT,
        interval=3.0,
        desc=f"both hubs at merged.bin ({len(merged)}B) in space {space_id}",
    )

    for hub in (hub_a, hub_b):
        space_status = hub.client.call(MODULE, "space_status", space_id)
        assert space_status["object_count"] == 1, f"{hub.label}: {space_status!r}"
