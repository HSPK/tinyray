"""Every change is checked, but ordinary CI must never build a release."""

import re
import shlex
from itertools import product

from _pytest.mark.expression import Expression
from packaging.specifiers import SpecifierSet

from mutation_check import check_anchors
from tests.support.registry import ROOT

WORKFLOW = ROOT / ".github/workflows/release.yml"


def test_mutations_still_target_the_intended_code():
    broken = check_anchors()
    assert not broken, "\n".join(broken)


def test_code_quality_runs_for_pull_requests_and_main():
    text = WORKFLOW.read_text()
    triggers = text.split("\npermissions:", 1)[0]
    assert re.search(r"^  pull_request:\s*$", triggers, re.MULTILINE)
    assert re.search(r"^    branches:\n      - main$", triggers, re.MULTILINE)
    check = re.search(r"^  check:\n(.*?)(?=^  wheels:)", text, re.MULTILINE | re.DOTALL)[1]
    assert not re.search(r"^    if:", check, re.MULTILINE)
    for command in ("cargo test --workspace", "pytest tests/ -q", "ruff check", "mypy"):
        assert command in check


def test_release_jobs_are_not_enabled_by_pull_requests_or_main_pushes():
    text = WORKFLOW.read_text()
    for name in ("wheels", "sdist", "publish"):
        body = re.search(rf"^  {name}:\n(.*?)(?=^  \w|\Z)", text, re.MULTILINE | re.DOTALL)[1]
        guard = re.search(r"^    if: (.+)$", body, re.MULTILINE)[1]
        assert guard in (
            "github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/v')",
            "startsWith(github.ref, 'refs/tags/v') || github.event_name == 'workflow_dispatch'",
        )


def test_release_test_gates_cover_every_marker_combination(pytestconfig):
    check = WORKFLOW.read_text().split("  check:\n")[1].split("  wheels:\n")[0]
    gates = []
    for step in re.split(r"^      - ", check, flags=re.MULTILINE):
        run = re.search(r"^\s*run: pytest tests/ (.+)$", step, re.MULTILINE)
        if not run:
            continue
        guard = re.search(r"^\s*if: (.+)$", step, re.MULTILINE)
        if guard and guard[1] != (
            "github.event_name == 'workflow_dispatch' || startsWith(github.ref, 'refs/tags/v')"
        ):
            continue  # Not guaranteed to run on both tag and manual releases.
        opts = [*pytestconfig.getini("addopts"), *shlex.split(run[1])]
        selectors = [opts[i + 1] for i, opt in enumerate(opts) if opt == "-m"]
        gates.append(Expression.compile(selectors[-1]) if selectors else None)
    for slow, examples in product((False, True), repeat=2):
        marks = {"slow": slow, "examples": examples}
        assert any(gate is None or gate.evaluate(marks.__getitem__) for gate in gates), marks


def test_declared_python_support_matches_the_non_abi3_wheel_matrix():
    versions = re.search(r"python-version: \[(.+)\]", WORKFLOW.read_text())[1]
    supported = {version.strip(' "') for version in versions.split(",")}
    spec = SpecifierSet(
        re.search(r'requires-python = "([^"]+)"', (ROOT / "pyproject.toml").read_text())[1]
    )
    assert {v for n in range(8, 16) if (v := f"3.{n}") in spec} == supported
