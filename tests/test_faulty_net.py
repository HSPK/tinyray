import socket

from tests.support.faulty_net import FaultyProxy


def test_close_disconnects_both_ends_of_an_established_stream():
    with socket.socket() as upstream:
        upstream.bind(("127.0.0.1", 0))
        upstream.listen()
        upstream.settimeout(2)
        proxy = FaultyProxy(f"127.0.0.1:{upstream.getsockname()[1]}")
        try:
            with socket.create_connection(("127.0.0.1", proxy.port), timeout=2) as client:
                server, _ = upstream.accept()
                with server:
                    server.settimeout(2)
                    client.sendall(b"x")
                    assert server.recv(1) == b"x"
                    proxy.close()
                    assert client.recv(1) == server.recv(1) == b""
        finally:
            proxy.close()
