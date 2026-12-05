#!/usr/bin/env python3
"""How big is it, and how much of that is actually code?

Comments are counted apart on purpose. They carry the measurements that
justify the decisions -- "940ms against 1-2ms", "8.78ms against 0.40ms" --
and deleting them to look smaller would only mean the next person has to
measure it all again.

Rust sources with inline test markers are reported as mixed files rather
than counted as pure production code.
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent
RUST_TEST_CODE = re.compile(
    r"^\s*#\[\s*(?:cfg\s*\(\s*test\s*\)|(?:[\w:]+::)?test(?=\s*[\](]))", re.MULTILINE
)


def source_groups(
    root: pathlib.Path,
) -> tuple[list[pathlib.Path], list[pathlib.Path], list[pathlib.Path], list[pathlib.Path]]:
    rust = []
    mixed = []
    tests = list((root / "tests").rglob("*.py"))
    crates = root / "crates"
    tests.extend(crates.glob("*/tests/**/*.rs"))
    for src in crates.glob("*/src"):
        for path in src.rglob("*.rs"):
            if (
                path.stem == "tests"
                or path.stem.endswith("_tests")
                or "tests" in path.relative_to(src).parts
            ):
                tests.append(path)
            elif RUST_TEST_CODE.search(path.read_text()):
                mixed.append(path)
            else:
                rust.append(path)
    package = root / "python" / "tinyray"
    python = [*package.rglob("*.py"), *package.rglob("*.pyi")]
    return sorted(rust), sorted(python), sorted(tests), sorted(mixed)


def split(path: pathlib.Path) -> tuple[int, int, int]:
    """(code, comment, blank) for one file."""
    rust = path.suffix == ".rs"
    code = comment = blank = 0
    in_doc = False
    for line in path.read_text().splitlines():
        t = line.strip()
        if not t:
            blank += 1
            continue
        if rust:
            if t.startswith("//"):
                comment += 1
                continue
        else:
            if t.startswith("#"):
                comment += 1
                continue
            quotes = t.count('"""')
            if in_doc:
                comment += 1
                in_doc = quotes % 2 == 0
                continue
            if t.startswith(('"""', 'r"""')) or quotes:
                comment += 1
                in_doc = quotes % 2 == 1
                continue
        code += 1
    return code, comment, blank


def tally(paths: list[pathlib.Path]) -> tuple[int, int, int]:
    totals = [0, 0, 0]
    for path in paths:
        for i, n in enumerate(split(path)):
            totals[i] += n
    return totals[0], totals[1], totals[2]


def main() -> int:
    rust, python, tests, mixed = source_groups(ROOT)
    print(f"{'':10}{'代码':>8}{'注释':>8}{'空行':>8}{'总行':>8}")
    for label, group in (("Rust", rust), ("Python", python), ("纯生产合计", rust + python)):
        c, m, b = tally(group)
        print(f"  {label:<8}{c:>8}{m:>8}{b:>8}{c + m + b:>8}")

    c, m, b = tally(tests)
    print(f"  {'测试':<8}{c:>8}{m:>8}{b:>8}{c + m + b:>8}   ({len(tests)} 个文件)")
    c, m, b = tally(mixed)
    print(f"  {'Rust 混合':<8}{c:>8}{m:>8}{b:>8}{c + m + b:>8}   (含测试标记，不计入纯生产合计)")

    n = subprocess.run(
        [sys.executable, str(ROOT / "mutation_check.py"), "--count"],
        capture_output=True,
        text=True,
    )
    if n.returncode == 0 and n.stdout.strip():
        print(f"\n  变异条目 {n.stdout.strip()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
