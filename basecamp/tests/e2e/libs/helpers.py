"""Call/assert helpers for the hashweb_module e2e tests.

Wire conventions (see rust-lib/hashweb_module.lidl and the generated
dispatch in rust-lib/generated/provider_gen.rs):

- `result`-returning methods come back as ``{"success": bool, "value": ...,
  "error": ...}``.
- ``bstr`` returns cross as the tagged ``{"_bytes": <base64url>}`` form,
  which the logoscore python client decodes to ``bytes`` at its boundary.
- ``bstr`` params are passed as python ``bytes`` — the client sends them as
  latin-1 through the CLI, whose type coercion rebuilds the byte array.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Callable

MODULE = "hashweb_module"

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"


def read_fixture(name: str) -> bytes:
    return (FIXTURES_DIR / name).read_bytes()


def assert_ok(result: Any, op: str) -> Any:
    """Unwrap a `result`-returning method's reply; raise with detail on failure.

    Tolerates envelope-shape drift (the exact wrapping between the rust
    dispatch and the CLI has changed before): a dict with `success` is
    checked, a bare None/True passes, anything else is surfaced verbatim so
    the assertion message teaches us the real shape.
    """
    if isinstance(result, dict) and "success" in result:
        if not result["success"]:
            raise AssertionError(f"{op} failed: {result.get('error')!r} (raw: {result!r})")
        return result.get("value")
    if result is None or result is True:
        return result
    raise AssertionError(f"{op}: unexpected result shape: {result!r}")


def as_bytes(value: Any, op: str) -> bytes:
    """Normalize a bstr return to bytes; explain what arrived otherwise."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, dict) and set(value.keys()) == {"_bytes"}:
        # The client normally decodes this form already; handle it anyway.
        import base64

        s = value["_bytes"]
        return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))
    if isinstance(value, str):
        # CLI byte-array contract: raw latin-1 characters.
        return value.encode("latin-1")
    raise AssertionError(f"{op}: expected bytes, got {type(value).__name__}: {value!r}")


def get_status(client: Any) -> dict[str, Any]:
    result = client.call(MODULE, "status")
    if isinstance(result, str):
        result = json.loads(result)
    if not isinstance(result, dict):
        raise AssertionError(f"status: expected a dict, got {result!r}")
    return result


def get_snapshot(client: Any, space_id: str) -> bytes:
    return as_bytes(client.call(MODULE, "snapshot", space_id), f"snapshot({space_id})")


def apply_frame(client: Any, space_id: str, frame: bytes, op: str) -> Any:
    """Apply a frame through the CLI-safe text variant.

    `apply_frame`'s bstr param doesn't survive the CLI: raw bytes in an argv
    element hit `execve`'s NUL rejection, and the CLI's type coercion turns
    everything non-numeric into a plain JSON string, which the dispatch's
    tagged-bytes decode rejects. `apply_frame_b64` exists for exactly this
    transport (module peers use the binary `apply_frame`).
    """
    import base64

    frame_b64 = base64.urlsafe_b64encode(frame).decode("ascii").rstrip("=")
    return assert_ok(client.call(MODULE, "apply_frame_b64", space_id, frame_b64), op)


def wait_until(
    check: Callable[[], Any],
    *,
    timeout: float,
    interval: float = 2.0,
    desc: str,
) -> Any:
    """Poll `check` until it returns a truthy value; raise on deadline with
    the last observation (truthy return value or exception) in the message."""
    deadline = time.time() + timeout
    last: Any = None
    while time.time() < deadline:
        try:
            value = check()
        except Exception as e:  # noqa: BLE001 — surfaced in the timeout error
            last = f"raised {e!r}"
        else:
            if value:
                return value
            last = value
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {desc}; last: {last!r}")


def wait_online(client: Any, *, label: str, timeout: float) -> None:
    """Wait for the hub's delivery node to finish its start handshake.

    Delivery bootstrap against the public fleet can take tens of seconds
    (cold peer discovery); an intermediate "error" is kept as diagnosis but
    polling continues until the deadline — createNode/start failures are
    permanent and will simply exhaust it with the detail in the message.
    """
    deadline = time.time() + timeout
    last: Any = None
    while time.time() < deadline:
        last = get_status(client)
        if last.get("delivery_state") == "online":
            return
        time.sleep(2.0)
    raise AssertionError(f"{label}: delivery not online after {timeout}s; last status: {last!r}")
