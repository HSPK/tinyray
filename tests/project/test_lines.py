from lines import source_groups


def test_nested_modules_and_tests_are_counted_once_in_the_correct_group(tmp_path):
    layout = (
        ["crates/membership/src/cache/nested.rs"],
        ["python/tinyray/submodule/api.py", "python/tinyray/binding.pyi"],
        [
            "crates/membership/src/cache_tests.rs",
            "crates/membership/tests/sdk.rs",
            "tests/rpc/test_calls.py",
        ],
        ["crates/membership/src/service.rs"],
    )
    for group in layout:
        for name in group:
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
    (tmp_path / layout[-1][0]).write_text(
        "fn dispatch() {}\n#[cfg(test)]\nmod tests {\n  #[test] fn smoke() {}\n}\n"
    )
    assert source_groups(tmp_path) == tuple(
        sorted(tmp_path / name for name in group) for group in layout
    )
