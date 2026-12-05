"""Mutation controls run only against disposable sources, never the checkout."""

import multiprocessing
import os
import signal
import subprocess
import textwrap
from pathlib import Path

import pytest

import mutation_check as runner


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "ROOT", tmp_path)
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    (tmp_path / "tests").mkdir()
    return tmp_path


def python_control(project, monkeypatch, test_source, *replacements):
    source = project / "subject.py"
    source.write_text("number = 1\n")
    selector = "tests/test_subject.py"
    (project / selector).write_text(textwrap.dedent(test_source))
    monkeypatch.setattr(
        runner,
        "MUTANTS",
        [(f"replace with {new}", "subject.py", "1", new, selector) for new in replacements],
    )
    return source


def test_genuine_failure_and_noop_without_optional_plugins(project, monkeypatch, capsys):
    source = python_control(
        project,
        monkeypatch,
        """
        from subject import number
        def test_value():
            assert number == 1
    """,
        "2",
        "1",
    )
    source.chmod(0o444)
    assert runner.main() != 0
    output = capsys.readouterr().out
    assert "CAUGHT  replace with 2" in output
    assert "MISSED  replace with 1" in output
    assert "1 of 2 caught" in output
    assert source.read_text() == "number = 1\n"


@pytest.mark.parametrize("escape", ["link", "catalog"])
def test_snapshot_rejects_targets_outside_source(project, monkeypatch, capsys, escape):
    source = python_control(project, monkeypatch, "def test_value(): pass\n", "2")
    external = project.with_name(project.name + "-external")
    source.rename(external)
    if escape == "link":
        source.symlink_to(external)
    else:
        monkeypatch.setattr(runner, "MUTANTS", [("escape", str(external), "1", "2", "tests/")])
    assert runner.main() != 0
    assert "outside" in capsys.readouterr().out
    assert external.read_text() == "number = 1\n"


@pytest.mark.parametrize("terminate", [False, True])
def test_concurrent_save_survives_even_if_runner_is_terminated(project, monkeypatch, terminate):
    source = python_control(
        project,
        monkeypatch,
        "from subject import number\ndef test_value(): assert number == 1\n",
        "2",
    )
    (project / ".gitignore").write_text("private\n")
    (project / "private").write_text("not project source")
    subprocess.run(["git", "init", "-q"], cwd=project, check=True)
    subprocess.run(["git", "add", "subject.py"], cwd=project, check=True)
    source.write_text("number = 1  # dirty\n")

    ctx = multiprocessing.get_context("fork")
    reader, writer = ctx.Pipe()
    real_test = runner.test_result

    def hold(work, selector, mutated=None):
        if mutated:
            writer.send((mutated.read_text(), (work.root / "private").exists()))
            assert writer.poll(30)
            writer.recv()
        return real_test(work, selector, mutated)

    monkeypatch.setattr(runner, "test_result", hold)
    # Also contain the deliberately unclean SIGTERM exit inside the fixture.
    scratch = project.with_name(project.name + "-scratch")
    scratch.mkdir()
    monkeypatch.setenv("TMPDIR", str(scratch))
    process = ctx.Process(target=runner.run_mutations)
    process.start()
    try:
        assert reader.poll(30), "the dirty source and untracked test never reached the mutant"
        assert reader.recv() == ("number = 2  # dirty\n", False)
        assert source.read_text() == "number = 1  # dirty\n"
        source.write_text("editor saved\n")
        if terminate:
            os.kill(process.pid, signal.SIGTERM)
        else:
            reader.send("continue")
        process.join(30)
        assert process.exitcode == (-signal.SIGTERM if terminate else 0)
        assert source.read_text() == "editor saved\n"
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        reader.close()
        writer.close()


@pytest.mark.parametrize("reason", ["missing-plugin", "already-failing", "external-temp"])
def test_bad_baseline_never_mutates(project, monkeypatch, capsys, reason):
    assertion = "False"
    if reason == "missing-plugin":
        (project / "pytest.ini").write_text("[pytest]\nrequired_plugins = missing-test-plugin\n")
        assertion = "True"
    elif reason == "external-temp":
        monkeypatch.setenv("PYTEST_ADDOPTS", f"--basetemp={project}")
        assertion = "True"
    source = python_control(project, monkeypatch, f"def test_baseline(): assert {assertion}\n", "2")
    mtime = source.stat().st_mtime_ns
    assert runner.main() != 0
    output = capsys.readouterr().out
    assert "BROKEN" in output and "CAUGHT" not in output
    expected = {
        "missing-plugin": "Missing required plugins",
        "already-failing": "clean baseline failed",
        "external-temp": "PYTEST_ADDOPTS",
    }
    assert expected[reason] in output
    assert source.stat().st_mtime_ns == mtime


@pytest.mark.parametrize("mode", ["setup", "empty", "aborted"])
def test_non_test_failures_after_mutation_are_not_kills(project, monkeypatch, capsys, mode):
    source = python_control(
        project,
        monkeypatch,
        f"""
        import os
        import pytest
        from subject import number

        @pytest.fixture
        def setup():
            if number == 2 and {mode!r} == "setup":
                raise RuntimeError("fixture failed")

        if number == 1 or {mode!r} != "empty":
            def test_selected(setup):
                if number == 2 and {mode!r} == "aborted":
                    os._exit(1)
    """,
        "2",
    )
    assert runner.main() != 0
    output = capsys.readouterr().out
    assert "BROKEN" in output and "CAUGHT" not in output
    assert source.read_text() == "number = 1\n"


def test_cargo_requires_a_test_failure_or_local_compiler_diagnostic(project, monkeypatch, capsys):
    (project / "Cargo.toml").write_text(
        '[workspace]\n[package]\nname = "control"\nversion = "0.1.0"\n'
    )
    (project / "src").mkdir()
    source = project / "src/lib.rs"
    original = "fn value() -> u32 { 1 }\n#[test] fn check() { assert_eq!(value(), 1); }\n"
    source.write_text(original)
    (project / "build.rs").write_text("""
        fn main() {
            println!("cargo:rerun-if-changed=src/lib.rs");
            if std::fs::read_to_string("src/lib.rs").unwrap().contains("{ 3 }") {
                panic!("environment failure");
            }
        }
    """)
    monkeypatch.setenv("CARGO_TARGET_DIR", str(project / "target"))
    monkeypatch.setattr(
        runner,
        "MUTANTS",
        [
            (label, "src/lib.rs", "{ 1 }", replacement, "cargo:control:check")
            for label, replacement in [
                ("assertion", "{ 2 }"),
                ("type", '{ "bad" }'),
                ("build", "{ 3 }"),
            ]
        ],
    )
    assert runner.main() != 0
    output = capsys.readouterr().out
    assert "CAUGHT  assertion" in output
    assert "INVALID type  (catalog error: rustc:" in output and "CAUGHT  type" not in output
    assert "BROKEN" in output and "CAUGHT  build" not in output
    assert source.read_text() == original
    assert not (project / "target").exists()

    monkeypatch.setattr(runner, "MUTANTS", runner.MUTANTS[:2])
    assert runner.main() != 0
    assert "1 of 2 caught by tests; 1 compiler rejections" in capsys.readouterr().out

    monkeypatch.setattr(
        runner, "MUTANTS", [("typo", "src/lib.rs", "{ 1 }", "{ 2 }", "cargo:control:typo")]
    )
    assert runner.main() != 0
    assert "BROKEN" in capsys.readouterr().out


def test_native_install_failure_is_not_a_compiler_kill(project, monkeypatch, capsys):
    source = project / "native.rs"
    source.write_text("const VALUE: u8 = 1;")
    selector = "tests/test_install.py"
    (project / selector).write_text("def test_clean(): pass\n")
    monkeypatch.setattr(runner, "MUTANTS", [("native", "native.rs", "1", "2", selector)])
    real_run = runner.run

    def run(command, **kwargs):
        if command[:2] == ["cargo", "build"]:
            return subprocess.CompletedProcess(command, 0, "", "")
        if command[1:2] == ["develop"]:
            # rustc succeeded, but the mutant wheel could not be installed.
            root = kwargs["cwd"]
            env = kwargs["env"]
            assert not root.is_relative_to(project)
            assert Path(env["CARGO_TARGET_DIR"]) == root / "target"
            assert Path(env["VIRTUAL_ENV"]).parent == root.parent
            failed = "2" in (root / source.name).read_text()
            return subprocess.CompletedProcess(command, int(failed), "", "wheel install failed")
        return real_run(command, **kwargs)

    monkeypatch.setattr(runner, "run", run)
    assert runner.main() != 0
    output = capsys.readouterr().out
    assert "BROKEN" in output and "wheel install failed" in output and "CAUGHT" not in output
    assert source.read_text() == "const VALUE: u8 = 1;"
