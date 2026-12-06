"""注册中心得自报能做什么，而不是让客户端靠属性探测去猜。

猜不出来：老注册中心对长轮询请求的回答**又快又对**，只是不挂起而已，所以
"挂起了但什么都没发生"和"根本不会挂起"从客户端看一模一样。实测对着 v0.6.1：
每秒 14.5 次请求，而当前版本 0.12 次 —— 一百倍，旧健康探针只说 "ok"，
客户端也没有任何入口能问。

包版本 (`tinyray.__version__`) 说的是本地这一侧能做什么。注册中心是另一个进程，
可以独立升级，所以那是另一个问题，得单独有答案。
"""

from __future__ import annotations

import select
import signal
import socketserver
import subprocess
import sys
import threading

import msgspec
import pytest
import tinyray

from tests.support.registry_wire import decode_envelope, health, read_frame, write_frame


def test_python_registry_cli_stops_on_sigint():
    proc = subprocess.Popen(
        [sys.executable, "-m", "tinyray.registry", "--listen", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert select.select([proc.stdout], [], [], 5)[0]
        assert health(proc.stdout.readline().strip(), timeout=2)["status"] == "ok"
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=5) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)


def test_health_names_the_registry(registry):
    """不加入也要能看出版本，部署检查用得上。"""
    body = health(registry.endpoint, timeout=2)
    assert body["status"] == "ok"
    assert body["version"] == tinyray.__version__
    assert body["protocol"] >= 5
    assert body["connections_accepted"] >= 1
    assert body["connections_active"] >= 1
    assert body["frames_received"] >= 1


def test_a_member_can_ask_what_the_registry_can_do(registry):
    with tinyray.join("p", slot=0) as m:
        m.publish(ready=True)
        info = m.registry
        assert info.version == tinyray.__version__
        assert info.protocol >= 5
        assert info.supports("long_poll") is True
        assert info.supports("publication_ordering") is True
        assert info.supports("native_registry") is True
        assert info.supports("paged_rosters") is True
        assert info.supports("slotted_membership") is True


def test_an_unknown_feature_is_an_error_not_a_false(registry):
    """猜错功能名要当场报错。返回 False 的话，写错一个名字就会安静地走进降级
    分支，而那正是这套机制要消灭的东西。"""
    with tinyray.join("p", slot=0) as m:
        m.publish(ready=True)
        with pytest.raises(ValueError, match="no such feature"):
            m.registry.supports("teleportation")


def test_registry_info_describes_historical_feature_boundaries():
    assert tinyray.RegistryInfo(0, "").supports("long_poll") is False
    assert tinyray.RegistryInfo(1, "0.8.1").supports("long_poll") is True
    assert tinyray.RegistryInfo(1, "0.14.0").supports("publication_ordering") is False
    assert tinyray.RegistryInfo(2, "").supports("publication_ordering") is True
    assert tinyray.RegistryInfo(2, "").supports("native_registry") is False
    assert tinyray.RegistryInfo(3, "").supports("paged_rosters") is False
    assert tinyray.RegistryInfo(4, "").supports("paged_rosters") is True
    assert tinyray.RegistryInfo(4, "").supports("slotted_membership") is False
    assert tinyray.RegistryInfo(5, "").supports("slotted_membership") is True


@pytest.mark.parametrize("protocol", [None, 4, 5], ids=["missing", "v4", "v5"])
def test_client_checks_the_protocol_of_a_successful_beat_ack(protocol):
    requests = []

    class Acknowledge(socketserver.BaseRequestHandler):
        def handle(self):
            self.request.settimeout(2)
            envelope = decode_envelope(read_frame(self.request))
            requests.append(envelope)
            reply = {
                "request_id": envelope["request_id"],
                "operation": "beat_ack",
                "payload": {"epoch": 1, "ttl_ms": 2000, "accepted": True},
            }
            if protocol is not None:
                reply["payload"]["protocol"] = protocol
            write_frame(self.request, msgspec.msgpack.encode(reply))

    with socketserver.TCPServer(("127.0.0.1", 0), Acknowledge) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        endpoint = f"127.0.0.1:{server.server_address[1]}"
        try:
            if protocol != 5:
                with pytest.raises(tinyray.Unreachable, match="protocol"):
                    tinyray.join("probe", slot=7, registry_url=endpoint, timeout=1)
            else:
                with tinyray.join("probe", slot=7, registry_url=endpoint, timeout=2) as member:
                    assert member.registry.protocol == protocol
        finally:
            server.shutdown()
            thread.join()
    assert requests
    for envelope in requests:
        assert envelope["operation"] == "beat_v5"
        payload = envelope["payload"]
        assert payload["slot"] == 7 and "incarnation" in payload
        assert not {"policy", "id", "exclusive", "size"}.intersection(payload)
