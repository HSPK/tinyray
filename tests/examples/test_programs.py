"""示例是文档表面的一部分，但它们不在默认测试里，只有人想起来才会跑。

join 遇拒绝抛错、state 有预算、TTL 有下限、首次查询等回音、方法服务端答复超预算，
这些行为的改动都可能让示例静默失效。

用 `-m examples` 跑。默认排除，因为它要几分钟。

19_pool_size_guard 还要 `cargo build --release --bin loadgen`：它不在 wheel 里，
在写这些示例的机器上早就存在，所以这个依赖一直没被发现，直到 CI 第一次跑它们。
"""

from __future__ import annotations

import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import time
from unittest.mock import Mock

import pytest

from examples import _harness, dataloader_to_trainer
from tests.support.registry import ROOT

EXAMPLES = sorted(
    p
    for p in list(ROOT.glob("examples/*.py")) + list(ROOT.glob("examples/*/*.py"))
    if not p.name.startswith("_")
)


def test_the_probe_found_some_examples():
    assert len(EXAMPLES) >= 20, f"只找到 {len(EXAMPLES)} 个示例，收集方式坏了"


def test_examples_do_not_shadow_the_installed_wheel():
    shadow = 'sys.path.insert(0, str(HERE.parent / "python"))'
    offenders = [path.name for path in EXAMPLES if shadow in path.read_text()]
    assert not offenders, f"这些示例会绕过已安装 wheel，直接导入无扩展的源码包: {offenders}"


@pytest.mark.parametrize("failing_role", ["probe", "trainer", "dataworker"])
def test_dataloader_parent_propagates_role_exit(monkeypatch, tmp_path, failing_role):
    child = tmp_path / "role.py"
    child.write_text(f"import sys\nsys.exit(23 if sys.argv[1] == {failing_role!r} else 0)\n")
    monkeypatch.setattr(dataloader_to_trainer, "__file__", str(child))
    monkeypatch.setattr(sys, "argv", ["dataloader_to_trainer.py"])
    assert dataloader_to_trainer.main() == 23


def test_fleet_deadline_covers_all_children_and_reaps_survivors(monkeypatch):
    fleet = _harness.Fleet()
    first, second, last = Mock(), Mock(), Mock()
    fleet.procs = [("first", first), ("second", second), ("last", last)]
    clock = Mock()
    clock.monotonic.return_value = 10.0
    monkeypatch.setattr(_harness, "time", clock)

    def wait_first(timeout=None):
        clock.monotonic.return_value = 10.75
        return 0

    def wait_second(timeout=None):
        if timeout is None:
            return -9  # reaped after kill
        if timeout < 0.5:
            raise subprocess.TimeoutExpired("second", timeout)
        return 0  # would fit in a fresh budget, but not the remaining 0.25s

    first.wait.side_effect = wait_first
    first.poll.return_value = 0
    second.wait.side_effect = wait_second
    second.poll.return_value = last.poll.return_value = None
    assert fleet.wait_all(timeout=1, expect_nonzero=("second",)) != 0
    first.kill.assert_not_called()
    for proc in (second, last):
        proc.kill.assert_called_once()
        proc.wait.assert_called_with()


@pytest.mark.parametrize(
    ("code", "expected", "rc"),
    [(1, (), 1), (1, ("role",), 0), (0, ("role",), 1), (0, ("absent",), 1)],
)
def test_fleet_verifies_expected_exits(code, expected, rc):
    fleet = _harness.Fleet()
    proc = Mock()
    proc.wait.return_value = code
    fleet.procs = [("role", proc)]
    assert fleet.wait_all(expect_nonzero=expected) == rc


def run_example(path: pathlib.Path, *, timeout: float = 300, grace: float = 2):
    with subprocess.Popen(
        [sys.executable, str(path)],
        cwd=ROOT,
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as proc:
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired as exc:

            def signal_group(sig):
                try:
                    os.killpg(proc.pid, sig)
                    return True
                except ProcessLookupError:
                    return False

            signal_group(signal.SIGTERM)
            deadline = time.monotonic() + grace
            try:
                proc.communicate(timeout=grace)
                while time.monotonic() < deadline and signal_group(0):
                    time.sleep(0.01)
            except subprocess.TimeoutExpired:
                pass
            finally:
                # Even if the driver exited and closed the pipes, a role
                # that redirected its output may still be alive.
                signal_group(signal.SIGKILL)
            stdout, stderr = proc.communicate(timeout=grace)
            raise TimeoutError(
                f"{path.name} timed out after {timeout}s\nstdout:\n{stdout}\nstderr:\n{stderr}"
            ) from exc
        return subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)


def test_program_timeout_reports_output_and_stops_a_stubborn_descendant(tmp_path):
    child = tmp_path / "role.py"
    child.write_text(
        "import signal, socket, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "s = socket.socket(); s.bind(('127.0.0.1', 0)); s.listen()\n"
        "print('role port:', s.getsockname()[1], flush=True)\n"
        "time.sleep(30)\n"
    )
    driver = tmp_path / "driver.py"
    driver.write_text(f"import subprocess, sys\nsubprocess.run([sys.executable, {str(child)!r}])\n")
    with pytest.raises(TimeoutError, match="timed out") as caught:
        run_example(driver, timeout=1, grace=0.25)
    port = int(re.search(r"role port: (\d+)", str(caught.value))[1])
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=1)


@pytest.mark.examples
@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.stem)
def test_example_runs_clean(path: pathlib.Path):
    out = run_example(path)
    assert out.returncode == 0, (
        f"{path.name} 退出码 {out.returncode}\n{out.stdout[-800:]}\n{out.stderr[-800:]}"
    )
    if path.name == "dataloader_to_trainer.py":
        assert f"[probe] inline batch delivered: {dataloader_to_trainer.BATCH_BYTES} bytes" in (
            out.stdout
        )
        assert sorted(re.findall(r"\[trainer/(\d+)\] consumed (\d+) batches", out.stdout)) == [
            (str(rank), str(dataloader_to_trainer.STEPS))
            for rank in range(dataloader_to_trainer.WORLD)
        ]
    elif path.name == "async_rl_fleet.py":
        assert "[agent n1-w0] dying while holding dp0-task-0" in out.stdout
        summaries = re.findall(
            r"\[dispatcher/(\d+)\] collected (\d+)/(\d+) requeued=(\d+)", out.stdout
        )
        assert sorted((dp, count, total) for dp, count, total, _ in summaries) == [
            ("0", "40", "40"),
            ("1", "40", "40"),
        ]
        assert any(dp == "0" and int(requeued) >= 1 for dp, _, _, requeued in summaries)
        completed = re.findall(r"\[agent [^]]+\] finished (\d+) attempts", out.stdout)
        assert len(completed) == 5 and sum(map(int, completed)) == 80
