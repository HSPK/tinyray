"""Shared plumbing for the examples: start a registry, run some roles.

Every example is a single file that can be run directly. This module exists so
none of them has to repeat forty lines of process bookkeeping.
"""

from __future__ import annotations

import os
import re
import select
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Sequence
from pathlib import Path

TINYRAY = Path(sys.executable).parent / "tinyray"


class LocalRegistry:
    """Own a registry child; never infer its identity from a listening port."""

    def __init__(self, ttl_ms: int):
        self.ttl_ms = ttl_ms
        self.port = 0  # Let the first child bind atomically; reuse its port on restart.
        self.registry: subprocess.Popen | None = None

    @property
    def endpoint(self) -> str:
        return f"127.0.0.1:{self.port}"

    def start_registry(self, check_ready: Callable[[str], None] | None = None) -> None:
        if self.registry is not None:
            raise RuntimeError("stop the registry before starting it again")
        requested = self.endpoint
        with tempfile.TemporaryFile() as errors:
            proc = self.registry = subprocess.Popen(
                [str(TINYRAY), "--listen", requested, "--ttl-ms", str(self.ttl_ms)],
                stdout=subprocess.PIPE,
                stderr=errors,
            )
            try:
                # Only this child's post-bind announcement can establish ownership.
                assert proc.stdout is not None
                with proc.stdout as ready:
                    if not select.select([ready], [], [], 10)[0]:
                        raise TimeoutError("no listening address after 10 seconds")
                    line = ready.read1(128)
                match = re.fullmatch(rb"127\.0\.0\.1:(\d{1,5})\n", line)
                if match is None:
                    raise ValueError(f"expected a listening address, got {line!r}")
                port = int(match[1])
                if not 0 < port <= 65535 or self.port not in (0, port):
                    raise ValueError(f"unexpected port {port}")
                if check_ready is not None:
                    check_ready(f"127.0.0.1:{port}")
                if proc.poll() is not None:
                    raise RuntimeError("registry exited during startup")
                self.port = port
            except BaseException as exc:
                self.stop_registry()
                if not isinstance(exc, Exception):
                    raise
                errors.seek(0)
                detail = errors.read(4096).decode(errors="replace").strip()
                raise RuntimeError(
                    f"could not start registry at {requested} (exit {proc.returncode}): "
                    f"{exc}; {detail}"
                ) from exc

    def stop_registry(self) -> None:
        if self.registry is not None:
            self.registry.terminate()
            try:
                self.registry.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.registry.kill()
                self.registry.wait(timeout=5)
            self.registry = None


class Fleet(LocalRegistry):
    """A registry plus a set of child processes, all cleaned up on exit."""

    def __init__(self, ttl_ms: int = 2000):
        if not TINYRAY.exists():
            raise SystemExit(f"install first: maturin develop --release ({TINYRAY} missing)")
        super().__init__(ttl_ms)
        self.procs: list[tuple[str, subprocess.Popen]] = []

    @property
    def env(self) -> dict[str, str]:
        return dict(os.environ, TINYRAY_REGISTRY=self.endpoint)

    def spawn(
        self, script: str, *args: object, label: str | None = None, cwd: Path | None = None
    ) -> subprocess.Popen:
        cmd = [sys.executable, script, *[str(a) for a in args]]
        p = subprocess.Popen(cmd, env=self.env, cwd=cwd)
        self.procs.append((label or " ".join(str(a) for a in args), p))
        return p

    def wait_all(self, timeout: float = 120, expect_nonzero: Sequence[str] = ()) -> int:
        """Share one deadline; exactly the named roles must exit nonzero."""
        deadline = time.monotonic() + timeout
        rc = 0
        missing = set(expect_nonzero) - {label for label, _ in self.procs}
        if missing:
            print(f"!! expected roles never spawned: {sorted(missing)}")
            rc = 1
        for label, p in self.procs:
            try:
                code = p.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                print(f"!! {label} timed out")
                self._kill_children()
                return 1
            expected_failure = label in expect_nonzero
            if (code != 0) != expected_failure:
                print(
                    f"!! {label} exited {code}, expected {'nonzero' if expected_failure else '0'}"
                )
                rc = 1
        return rc

    def _kill_children(self) -> None:
        for _, p in self.procs:
            if p.poll() is None:
                p.kill()
        for _, p in self.procs:
            p.wait()

    def __enter__(self) -> Fleet:
        self.start_registry()
        return self

    def __exit__(self, *exc: object) -> None:
        try:
            self._kill_children()
        finally:
            self.stop_registry()


def role_main(roles: dict[str, Callable[[list[str]], None]], driver: Callable[[], int]) -> int:
    """Dispatch to a role when given one, otherwise run the driver."""
    if len(sys.argv) > 1 and sys.argv[1] in roles:
        roles[sys.argv[1]](sys.argv[2:])
        return 0
    return driver()
