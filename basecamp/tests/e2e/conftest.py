"""Two LOCAL logoscore daemons, each hosting hashweb_module + delivery_module,
joined to the public delivery fleet (preset logos.test by default).

Unlike logos-chat-module's e2e (docker containers + a hermetic nwaku
bootstrap), this harness runs local daemons with host-native module builds
and rides the public fleet — the phase-1 milestone is exactly "two hubs
converge over logos.test" (BASECAMP_MODULE.md). That keeps it runnable on
macOS, where the docker route would require linux module builds. A hermetic
variant is possible later (delivery createNode accepts entryNodes/clusterId)
once linux builds are in reach.

Environment:
  LOGOSCORE_BIN      path to the logoscore CLI binary (else `logoscore` on PATH)
                     — e.g. `nix build github:logos-co/logos-logoscore-cli`
  LOGOS_MODULES_DIR  os.pathsep-separated module dirs; must jointly provide
                     hashweb_module/manifest.json and delivery_module/manifest.json
                     — e.g. `nix build .#install -o result-install` (hashweb) and
                     `nix build github:logos-co/logos-delivery-module/v0.1.3#install
                      -o result-delivery-install`, then
                     LOGOS_MODULES_DIR="result-install/modules:result-delivery-install/modules"
  HASHWEB_E2E_PRESET           delivery network preset (default logos.test)
  HASHWEB_E2E_ONLINE_TIMEOUT   seconds for delivery bootstrap (default 120)
  HASHWEB_E2E_CONVERGE_TIMEOUT seconds for cross-hub convergence (default 180)
"""

from __future__ import annotations

import os
import shutil
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

import pytest

from libs.helpers import MODULE, assert_ok, wait_online

if TYPE_CHECKING:
    from logoscore import LogoscoreClient

PRESET = os.environ.get("HASHWEB_E2E_PRESET", "logos.test")
ONLINE_TIMEOUT = float(os.environ.get("HASHWEB_E2E_ONLINE_TIMEOUT", "120"))
CONVERGE_TIMEOUT = float(os.environ.get("HASHWEB_E2E_CONVERGE_TIMEOUT", "180"))


@dataclass
class Hub:
    """One initialised hashweb_module instance with delivery online."""

    client: LogoscoreClient
    label: str
    instance_dir: Path


class HubFactory(Protocol):
    def __call__(self, label: str) -> Hub: ...


@pytest.fixture(scope="session")
def _e2e_env_or_skip() -> tuple[str, list[Path]]:
    """Single gate: skip unless the binary and both module manifests exist."""
    binary = os.environ.get("LOGOSCORE_BIN") or shutil.which("logoscore")
    if not binary:
        pytest.skip("logoscore binary not found (set LOGOSCORE_BIN or add to PATH)")
    if not Path(binary).is_file():
        pytest.skip(f"LOGOSCORE_BIN={binary!r} is not a file")

    modules_env = os.environ.get("LOGOS_MODULES_DIR")
    if not modules_env:
        pytest.skip("LOGOS_MODULES_DIR not set (see conftest docstring for nix build steps)")
    dirs = [Path(p) for p in modules_env.split(os.pathsep) if p]
    for d in dirs:
        if not d.is_dir():
            pytest.skip(f"LOGOS_MODULES_DIR entry {d} is not a directory")
    for needed in ("hashweb_module", "delivery_module"):
        if not any((d / needed / "manifest.json").is_file() for d in dirs):
            pytest.skip(
                f"no {needed}/manifest.json under LOGOS_MODULES_DIR entries {dirs} — "
                "did you run the `nix build ...#install` steps in the conftest docstring?"
            )
    return binary, dirs


def _make_hub_factory(
    binary: str, module_dirs: list[Path]
) -> Iterator[HubFactory]:
    """Spawn a daemon, load hashweb_module (deps resolve transitively), init
    against the fleet, and wait for the delivery start handshake.

    All teardown lands on one ExitStack closed when the owning fixture's
    scope ends: daemons stop before their instance tmpdirs are removed
    (LIFO), and daemon stderr is copied out first for post-mortems.
    """

    from logoscore import LogoscoreDaemon  # noqa: PLC0415 — keep collect importable

    log_dir = Path(os.environ.get("E2E_LOG_DIR", tempfile.gettempdir())) / "hashweb-e2e-logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    def _save_logs(label: str, config_dir: Path) -> None:
        # Runs BEFORE daemon teardown removes its temp config dir (LIFO), so
        # a failed run still leaves the daemon's stderr for diagnosis.
        for name in ("daemon.stderr.log", "daemon.stdout.log"):
            src = config_dir / name
            if src.exists():
                shutil.copy(src, log_dir / f"{label.lower()}-{name}")

    with ExitStack() as stack:
        def _create(label: str) -> Hub:
            instance_dir = Path(tempfile.mkdtemp(prefix=f"hashweb-e2e-{label.lower()}-"))
            stack.callback(shutil.rmtree, instance_dir, ignore_errors=True)
            daemon = stack.enter_context(
                LogoscoreDaemon(
                    modules_dir=list(module_dirs),
                    binary=binary,
                    # cold-start delivery bootstrap happens later (init), but
                    # module load itself can be slow on first run
                    startup_timeout=60.0,
                    extra_args=["--verbose"],
                )
            )
            stack.callback(_save_logs, label, Path(daemon.config_dir))
            client = daemon.client()
            client.load_module(MODULE)
            # tcp_port 0: the OS assigns free ports, so two hubs on one
            # machine never collide (same convention as logos-delivery-demo).
            assert_ok(
                client.call(MODULE, "init", str(instance_dir), PRESET, 0),
                f"init for {label}",
            )
            wait_online(client, label=label, timeout=ONLINE_TIMEOUT)
            return Hub(client=client, label=label, instance_dir=instance_dir)

        yield _create


@pytest.fixture(scope="session")
def shared_hub_factory(_e2e_env_or_skip: tuple[str, list[Path]]) -> Iterator[HubFactory]:
    """ONE daemon pool for the whole session. Spinning up a fresh delivery
    node pair per test file made the fleet stop relaying for the later pairs
    (every network test failed with zero propagation when the suite ran three
    pairs back-to-back; each file passes alone) — so cross-network tests
    share long-lived hubs and isolate via fresh space ids instead."""
    binary, module_dirs = _e2e_env_or_skip
    yield from _make_hub_factory(binary, module_dirs)


@pytest.fixture(scope="module")
def hub_factory(_e2e_env_or_skip: tuple[str, list[Path]]) -> Iterator[HubFactory]:
    """Module-scoped pool for tests that CONSUME their hub (e.g. lifecycle's
    shutdown) and must not poison the shared session pair."""
    binary, module_dirs = _e2e_env_or_skip
    yield from _make_hub_factory(binary, module_dirs)


@pytest.fixture(scope="session")
def hub_a(shared_hub_factory: HubFactory) -> Hub:
    return shared_hub_factory("Saro")


@pytest.fixture(scope="session")
def hub_b(shared_hub_factory: HubFactory) -> Hub:
    return shared_hub_factory("Raya")


@pytest.fixture()
def space_id() -> str:
    """A fresh space per test: the public fleet is a shared medium, so a fixed
    id would couple runs (and machines) through leftover gossip."""
    return f"e2e-{uuid.uuid4().hex[:12]}"
