"""Large RPC error payloads."""

import subprocess
import sys
import textwrap

import pytest
import tinyray

FAT = textwrap.dedent(
    """
    import sys, tinyray
    class S:
        def small(self) -> str: return "x" * 1024
        def fat_error(self): raise ValueError("y" * (8 << 20))
    with tinyray.join("s", slot=0, serves=S()) as me:
        me.publish(ready=True); print("READY", flush=True); sys.stdin.readline()
    """
)


def test_an_error_over_budget_arrives_whole(registry):
    p = subprocess.Popen(
        [sys.executable, "-c", FAT], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert p.stdout.readline().strip() == "READY"
    try:
        with tinyray.join("c", slot=0) as c:
            c.publish(ready=True)
            h = tinyray.pool("s").wait(count=1, timeout=15)[0]
            with pytest.raises(tinyray.RemoteError) as caught:
                h.fat_error()
            exc = caught.value
            assert exc.type == "ValueError"
            assert len(exc.message) == (8 << 20), "异常正文不该被裁"
            assert len(h.small()) == 1024, "之后连接必须还能用"
    finally:
        try:
            p.stdin.write("\n")
            p.stdin.flush()
            p.wait(timeout=5)
        except Exception:
            p.kill()
