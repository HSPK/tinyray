"""Shared registry process and endpoint helpers."""

from __future__ import annotations

import socket
import subprocess
from pathlib import Path

from examples._harness import TINYRAY as BIN
from examples._harness import LocalRegistry
from tests.support.registry_wire import health

ROOT = Path(__file__).resolve().parents[2]


def free_port() -> int:
    """Return an unreserved port for tests that need an unused address."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RegistryProc(LocalRegistry):
    """A registry we can kill and restart, because soft state is the point."""

    @property
    def proc(self) -> subprocess.Popen | None:
        return self.registry

    def start(self) -> None:
        assert BIN.exists(), f"{BIN} missing; run: maturin develop --release"

        def healthy(endpoint: str) -> None:
            if health(endpoint, timeout=5)["status"] != "ok":
                raise RuntimeError("registry is not healthy")

        self.start_registry(healthy)

    def stop(self) -> None:
        self.stop_registry()
