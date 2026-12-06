"""The public Rust SDK shares membership and method RPC with Python."""

from __future__ import annotations

import asyncio
import json
import pathlib
import subprocess

import pytest
import tinyray

ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def rust_examples():
    subprocess.run(
        [
            "cargo",
            "build",
            "-q",
            "-p",
            "tinyray",
            "--example",
            "rust_service",
            "--example",
            "rust_client",
        ],
        cwd=ROOT,
        check=True,
        timeout=180,
    )
    return (
        ROOT / "target/debug/examples/rust_service",
        ROOT / "target/debug/examples/rust_client",
    )


class PythonPeer:
    def ping_raw(self):
        return "pong"

    def ping(self):
        return "pong"

    def echo(self, value, context: tinyray.CallContext):
        self.last_caller = context
        return value

    def echo_bytes(self, value: bytes):
        return value

    def bytes_len(self, value: bytes):
        return len(value)

    def job(self, value):
        return value

    def context(self, context: tinyray.CallContext):
        return {"caller": context.identity, "request_id": context.request_id}

    def sleep_ms(self, millis: int):
        return millis

    def fail(self):
        raise RuntimeError("expected Python failure")


def test_python_handle_calls_rust_service_and_mixed_pool(registry, rust_examples):
    rust_service, _ = rust_examples
    proc = subprocess.Popen(
        [str(rust_service), registry.endpoint, "mixed-sdk", "0"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout.readline().startswith("READY ")
        with pytest.raises(tinyray.SeatTaken, match="already held"):
            tinyray.join("mixed-sdk", slot=0)
        with tinyray.join(
            "mixed-sdk",
            slot=1,
            serves=PythonPeer(),
            coalesce_ms=0,
        ) as python_member:
            python_member.publish({"language": "python"}, ready=True).flush(timeout=5)
            pool = tinyray.pool("mixed-sdk")
            members = pool.wait(count=2, timeout=15)
            assert {member.state["language"] for member in members} == {"python", "rust"}
            assert pool.slot(0).echo({"from": "python"}) == {"from": "python"}
            assert pool.slot(1).echo({"from": "python"}) == {"from": "python"}
            with tinyray.request_id("python-to-rust"):
                context = pool.slot(0).context()
            assert context == {
                "caller": python_member.identity,
                "caller_seated": True,
                "request_id": "python-to-rust",
            }
            with pytest.raises(tinyray.RemoteError) as caught:
                pool.slot(0).fail()
            assert caught.value.type == "RustError"
            with pytest.raises(tinyray.BatchError) as failed:
                tinyray.batch(pool.slot(0), [tinyray.Call("echo", (17,)), tinyray.Call("busy")])
            assert failed.value.failed_index == 1
            assert failed.value.completed_results == [17]
            assert isinstance(failed.value.cause, tinyray.NotDelivered)

            async def call_async():
                return await tinyray.apool("mixed-sdk").slot(0).sleep_ms(7)

            assert asyncio.run(call_async()) == 7
            job = {"task_id": "sdk", "step": 3, "scores": [0.25, 0.75]}
            assert pool.slot(0).job(job) == job
            assert set(pool.slot(0)._methods) == {
                "busy",
                "context",
                "bytes_len",
                "echo",
                "echo_bytes",
                "fail",
                "job",
                "ping",
                "ping_raw",
                "sleep_ms",
            }
        with tinyray.join("jobs/blue", slot=7) as member:
            rust = tinyray.pool("mixed-sdk").wait(count=1, timeout=10)[0]
            with tinyray.request_id("sparse-seat-to-rust"):
                assert rust.context() == {
                    "caller": member.identity,
                    "caller_seated": True,
                    "request_id": "sparse-seat-to-rust",
                }
    finally:
        if proc.stdin is not None:
            proc.stdin.write("\n")
            proc.stdin.flush()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        assert proc.returncode == 0, proc.stderr.read()[-1000:]


def test_rust_client_calls_python_service(registry, rust_examples):
    rust_service, rust_client = rust_examples
    service = PythonPeer()
    with tinyray.join(
        "python-for-rust",
        slot=0,
        serves=service,
        coalesce_ms=0,
    ) as member:
        member.publish({"language": "python"}, ready=True).flush(timeout=5)
        refused = subprocess.run(
            [str(rust_service), registry.endpoint, member.pool, "0"],
            input="\n",
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert refused.returncode != 0 and "already held" in refused.stderr, refused
        handle = tinyray.pool(member.pool).slot(0)
        completed = subprocess.run(
            [
                str(rust_client),
                handle.url,
                handle.identity,
                json.dumps({"from": "rust"}),
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert completed.returncode == 0, completed.stderr
        assert json.loads(completed.stdout) == {"from": "rust"}
        # A standalone Rust client's string carries no explicit seat metadata.
        context = service.last_caller
        assert (context.identity, context.slot, context.request_id) == (
            "rust-client/0#1",
            0,
            "rust-client-call",
        )
