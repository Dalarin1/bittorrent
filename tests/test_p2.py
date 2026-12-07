"""Loopback tests for peer discovery, tracker fallback and block selection."""

from contextlib import ExitStack
import hashlib
from pathlib import Path
import re
import socket
import subprocess
import struct
import sys
import tempfile
import threading
import time

from itest import BIN, Tracker, benc, bits, handshake, listener_port, msg, peer_listener, read_log
from itest import read_msg, recv_exact, setup, start, stop, wait_log
from test_block_requests import BLOCK, Download, request


def bdecode(data):
    def value(offset):
        tag = data[offset:offset + 1]
        if tag == b"i":
            end = data.index(b"e", offset + 1)
            return int(data[offset + 1:end]), end + 1
        if tag in (b"d", b"l"):
            items = {} if tag == b"d" else []
            offset += 1
            while data[offset:offset + 1] != b"e":
                first, offset = value(offset)
                if tag == b"d":
                    second, offset = value(offset)
                    items[first] = second
                else:
                    items.append(first)
            return items, offset + 1
        end = data.index(b":", offset)
        size = int(data[offset:end])
        return data[end + 1:end + 1 + size], end + 1 + size
    return value(0)[0]


def udp_socket(stack, ipv6=False):
    sock = stack.enter_context(socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET, socket.SOCK_DGRAM))
    sock.bind(("::1" if ipv6 else "127.0.0.1", 0))
    sock.settimeout(8)
    return sock


def launch(download, stack, metadata, extra):
    Path(download.directory, "good.torrent").write_bytes(benc(metadata))
    download.process = start(download.directory, extra)
    stack.callback(stop, download.process, 4)
    return listener_port(download.directory)


def dht():
    with ExitStack() as stack:
        first = udp_socket(stack)
        second = udp_socket(stack)
        peer_server = stack.enter_context(peer_listener())
        stalled = stack.enter_context(peer_listener())
        download = Download(stack, 0)
        metadata = {"announce": f"http://127.0.0.1:{stalled.getsockname()[1]}/",
                    "nodes": [["127.0.0.1", first.getsockname()[1]]], "info": download.info}
        port = launch(download, stack, metadata, ["--no-seed", "--debug"])
        data, address = first.recvfrom(4096)
        query = bdecode(data)
        assert query[b"q"] == b"get_peers" and query[b"a"][b"info_hash"] == download.info_hash
        node = b"B" * 20 + socket.inet_aton("127.0.0.1") + struct.pack(">H", second.getsockname()[1])
        first.sendto(benc({"t": query[b"t"], "y": "r", "r": {"id": b"A" * 20, "nodes": node}}), address)
        data, address = second.recvfrom(4096)
        query = bdecode(data)
        assert query[b"q"] == b"get_peers"
        peer = socket.inet_aton("127.0.0.1") + struct.pack(">H", peer_server.getsockname()[1])
        second.sendto(benc({"t": b"wrong", "y": "r", "r": {"id": b"B" * 20, "values": []}}), address)
        second.sendto(benc({"t": query[b"t"], "y": "r", "r": {
            "id": b"B" * 20, "values": [peer], "token": b"ticket"}}), address)
        data, address = second.recvfrom(4096)
        announce = bdecode(data)
        assert announce[b"q"] == b"announce_peer"
        assert announce[b"a"][b"port"] == port and announce[b"a"][b"token"] == b"ticket"
        second.sendto(benc({"t": announce[b"t"], "y": "r", "r": {"id": b"B" * 20}}), address)
        client = download.accept_peer(stack, peer_server)
        assert wait_log(download.directory, "Peer connected via TCP, source=DHT"), read_log(download.directory)
        client.sendall(msg(1))
        client.sendall(download.piece(request(client)))
        assert download.process.wait(8) == 0, read_log(download.directory)
        assert Path(download.directory, "dest", "blocks.bin").read_bytes() == download.payload

    with ExitStack() as stack:
        seed = udp_socket(stack)
        seed.settimeout(0.75)
        tracker = Tracker()
        stack.callback(tracker.stop)
        download = Download(stack, 0)
        info = dict(download.info, private=1)
        launch(download, stack, {"announce": f"http://127.0.0.1:{tracker.port}/", "info": info},
               ["--dht-bootstrap", f"127.0.0.1:{seed.getsockname()[1]}"])
        try:
            seed.recvfrom(4096)
        except socket.timeout:
            pass
        else:
            raise AssertionError("private torrent queried DHT")
        assert stop(download.process, 5) == 0 and tracker.events() == ["started", "stopped"]


def no_loopback():
    with ExitStack() as stack:
        dht_node = udp_socket(stack)
        tracker_peer = stack.enter_context(peer_listener())
        dht_peer = stack.enter_context(peer_listener())
        tracker_port = tracker_peer.getsockname()[1]
        dht_port = dht_peer.getsockname()[1]
        tracker = Tracker([("127.0.0.1", tracker_port)])
        stack.callback(tracker.stop)
        download = Download(stack, 0)
        metadata = {"announce": f"http://127.0.0.1:{tracker.port}/",
                    "nodes": [["127.0.0.1", dht_node.getsockname()[1]]],
                    "info": download.info}
        listen = launch(download, stack, metadata, ["--no-loopback", "--debug"])
        data, address = dht_node.recvfrom(4096)
        query = bdecode(data)
        assert query[b"q"] == b"get_peers"
        compact = socket.inet_aton("127.0.0.1") + struct.pack(">H", dht_port)
        dht_node.sendto(benc({"t": query[b"t"], "y": "r",
                             "r": {"id": b"A" * 20, "values": [compact]}}), address)

        for port in (tracker_port, dht_port):
            assert wait_log(download.directory, f"Skipping loopback peer 127.0.0.1:{port}"), read_log(download.directory)
        assert wait_log(download.directory, "DHT lookup finished: 1 nodes replied")
        assert "DHT get_peers returned 1 peer candidates" in read_log(download.directory)
        with socket.create_connection(("127.0.0.1", listen), timeout=3) as incoming:
            incoming.sendall(b"\x13BitTorrent protocol" + b"\0" * 8 + download.info_hash
                             + b"-XX0002-abcdefghijkl")
            assert recv_exact(incoming, 68)[28:48] == download.info_hash
        assert stop(download.process, 5) == 0
        for server in (tracker_peer, dht_peer):
            server.setblocking(False)
            try:
                connection, _ = server.accept()
            except BlockingIOError:
                continue
            connection.close()
            raise AssertionError("an outgoing loopback connection reached the listener")


def peer_limits():
    for flag, value in (("--max-connections", "0"), ("--max-outgoing", "1025"),
                        ("--max-outgoing", "1.5")):
        result = subprocess.run([BIN, flag, value], capture_output=True, timeout=5)
        assert result.returncode == 2 and f"{flag} expects an integer".encode() in result.stdout

    with ExitStack() as stack:
        outgoing = stack.enter_context(peer_listener())
        tracker = Tracker([("127.0.0.1", outgoing.getsockname()[1])])
        stack.callback(tracker.stop)
        download = Download(stack, 0)
        metadata = {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info}
        listen = launch(download, stack, metadata, ["--max-connections", "1", "--no-dht", "--debug"])
        outgoing.settimeout(4)
        peer, _ = outgoing.accept()
        stack.enter_context(peer)
        peer.settimeout(3)
        assert recv_exact(peer, 68)[28:48] == download.info_hash

        greeting = b"\x13BitTorrent protocol" + b"\0" * 8 + download.info_hash + b"-XX0002-abcdefghijkl"
        with socket.create_connection(("127.0.0.1", listen), timeout=3) as incoming:
            incoming.sendall(greeting)
            assert incoming.recv(1) == b"", "outgoing handshake must occupy the shared slot"
        peer.close()
        assert wait_log(download.directory, "coroutine exited"), read_log(download.directory)
        with socket.create_connection(("127.0.0.1", listen), timeout=3) as incoming:
            incoming.sendall(greeting)
            assert recv_exact(incoming, 68)[28:48] == download.info_hash
        assert stop(download.process, 5) == 0

        download = Download(stack, 0)
        listen = launch(download, stack, metadata, ["--max-outgoing", "0", "--no-dht", "--debug"])
        assert wait_log(download.directory, "RET async_send_start_and_recv_peers"), read_log(download.directory)
        with socket.create_connection(("127.0.0.1", listen), timeout=3) as incoming:
            incoming.sendall(greeting)
            assert recv_exact(incoming, 68)[28:48] == download.info_hash
        assert stop(download.process, 5) == 0
        outgoing.setblocking(False)
        try:
            peer, _ = outgoing.accept()
        except BlockingIOError:
            return
        peer.close()
        raise AssertionError("an outgoing connection bypassed the limit")


def transfer_limits():
    with ExitStack() as stack:
        peer = stack.enter_context(peer_listener())
        tracker = Tracker([("127.0.0.1", peer.getsockname()[1])])
        stack.callback(tracker.stop)
        download = Download(stack, 2)
        metadata = {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info}
        launch(download, stack, metadata, ["--download-limit", "32", "--no-seed", "--no-dht"])
        client = download.accept_peer(stack, peer)
        client.sendall(msg(1))
        first = request(client)
        start_time = time.monotonic()
        client.sendall(download.piece(first))
        second = request(client)
        assert time.monotonic() - start_time >= 0.35
        client.sendall(download.piece(second))
        client.sendall(download.piece(request(client)))
        download.tracker = tracker
        download.verify(len(download.payload))

    with ExitStack() as stack:
        tracker = Tracker()
        stack.callback(tracker.stop)
        download = Download(stack, 2)
        dest = Path(download.directory, "dest")
        dest.mkdir()
        (dest / "blocks.bin").write_bytes(download.payload)
        metadata = {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info}
        listen = launch(download, stack, metadata, ["--upload-limit", "32", "--reuse-files", "--no-dht"])
        peers = []
        for n in range(2):
            peer = stack.enter_context(socket.create_connection(("127.0.0.1", listen), timeout=3))
            peer.sendall(b"\x13BitTorrent protocol" + b"\0" * 8 + download.info_hash +
                         f"-XX0002-abcdefghijk{n}".encode())
            assert recv_exact(peer, 68)[28:48] == download.info_hash
            assert read_msg(peer)[0] == 5
            peer.sendall(msg(2))
            assert read_msg(peer)[0] == 1
            peers.append(peer)
        peers[0].sendall(msg(6, struct.pack(">III", *download.requests[0])))
        assert read_msg(peers[0])[0] == 7
        start_time = time.monotonic()
        peers[1].sendall(msg(6, struct.pack(">III", *download.requests[1])))
        assert read_msg(peers[1])[0] == 7
        assert time.monotonic() - start_time >= 0.35
        assert stop(download.process, 5) == 0


def log_rotation():
    with tempfile.TemporaryDirectory() as workdir:
        path = Path(workdir, "client.log")
        backup = path.with_suffix(".1.log")
        original = b"previous log\n" * 100
        path.write_bytes(original)
        backup.write_bytes(b"oldest log\n")
        result = subprocess.run(
            [BIN, "--torrent", "missing.torrent", "--log-file", path,
             "--log-size-kib", "1", "--log-backups", "1", "--debug"],
            cwd=workdir, capture_output=True, timeout=5,
        )
        assert result.returncode == 2, result
        assert backup.read_bytes() == original
        assert not path.with_suffix(".2.log").exists()
        current = path.read_bytes()
        assert b"[error]" in current
        assert any(line in result.stdout for line in current.splitlines())

        result = subprocess.run(
            [BIN, "--torrent", "missing.torrent", "--log-backups", "1"],
            cwd=workdir, capture_output=True, timeout=5,
        )
        assert result.returncode == 2
        assert b"require --log-file" in result.stdout


def unchoke_policy():
    with ExitStack() as stack:
        tracker = Tracker()
        stack.callback(tracker.stop)
        download = Download(stack, 2)
        dest = Path(download.directory, "dest")
        dest.mkdir()
        (dest / "blocks.bin").write_bytes(download.payload)
        metadata = {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info}
        listen = launch(download, stack, metadata, ["--reuse-files", "--no-dht", "--debug"])
        peers = {}
        for n in range(6):
            peer = stack.enter_context(socket.create_connection(("127.0.0.1", listen), timeout=3))
            peer.sendall(b"\x13BitTorrent protocol" + b"\0" * 8 + download.info_hash +
                         f"-XX0002-abcdefghijk{n}".encode())
            assert recv_exact(peer, 68)[28:48] == download.info_hash
            assert read_msg(peer)[0] == 5
            peer.sendall(msg(2))
            peers[peer.getsockname()[1]] = peer

        pattern = r"\[127\.0\.0\.1:(\d+)\] Optimistic unchoke"
        assert wait_log(download.directory, "Optimistic unchoke", 14), read_log(download.directory)
        first = int(re.findall(pattern, read_log(download.directory))[0])
        peer = peers[first]
        peer.sendall(msg(6, struct.pack(">III", *download.requests[0])))
        while read_msg(peer)[0] != 7:
            pass

        deadline = time.monotonic() + 13
        while time.monotonic() < deadline:
            slots = re.findall(pattern, read_log(download.directory))
            if len(slots) >= 2:
                assert int(slots[1]) != first, "optimistic peer retained the slot after joining the top four"
                break
            time.sleep(0.1)
        else:
            raise AssertionError(read_log(download.directory))
        assert stop(download.process, 5) == 0


def utp_transport():
    for seed_transport, ipv6 in (("utp", False), ("tcp", False), ("utp", True)):
        with ExitStack() as stack:
            listen_args = ["--listen", "[::1]:0"] if ipv6 else []
            tracker = Tracker()
            if ipv6:
                handler = tracker.srv.RequestHandlerClass

                class IPv6Tracker(handler):
                    def do_GET(self):
                        import urllib.parse
                        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                        tracker.log.append({key: value[0] for key, value in query.items()})
                        compact = b"".join(socket.inet_pton(socket.AF_INET6, host) + struct.pack(">H", port)
                                           for host, port in tracker.peers)
                        body = benc({"interval": 1800, "peers": b"", "peers6": compact})
                        self.send_response(200)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)

                tracker.srv.RequestHandlerClass = IPv6Tracker
            stack.callback(tracker.stop)
            download = Download(stack, 4)
            seed_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="bittorrent-utp-seed-")))
            destination = seed_dir / "dest"
            destination.mkdir()
            (destination / "blocks.bin").write_bytes(download.payload)
            metadata = {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info}
            (seed_dir / "good.torrent").write_bytes(benc(metadata))
            seed = start(str(seed_dir), ["--transport", seed_transport, "--reuse-files", "--no-dht", "--debug",
                                         "--encryption", "required", "--max-outgoing", "0", *listen_args])
            stack.callback(stop, seed, 5)
            if seed_transport == "utp":
                prefix = "Listening for incoming uTP peers on port "
                assert wait_log(str(seed_dir), prefix), read_log(str(seed_dir))
                port = int(re.search(prefix + r"(\d+)", read_log(str(seed_dir)))[1])
            else:
                port = listener_port(str(seed_dir))
            tracker.peers = [("::1" if ipv6 else "127.0.0.1", port)]

            launch(download, stack, metadata, ["--transport", "auto", "--no-dht", "--debug",
                                               "--encryption", "required", "--no-seed", *listen_args])
            download.tracker = tracker
            download.verify(len(download.payload))
            name = "uTP" if seed_transport == "utp" else "TCP"
            log = read_log(download.directory)
            assert f"Peer connected via {name}, source=tracker" in log, log
            assert "Handshake OK (outgoing) MSE/PE" in log
            assert ("uTP failed, trying TCP" in log) == (seed_transport == "tcp")
            assert stop(seed, 5) == 0


def udp_tracker_case(ipv6):
    with ExitStack() as stack:
        udp = udp_socket(stack, ipv6=ipv6)
        host = "::1" if ipv6 else "127.0.0.1"
        url_host = "[::1]" if ipv6 else host
        family = socket.AF_INET6 if ipv6 else socket.AF_INET
        peer = stack.enter_context(socket.socket(family, socket.SOCK_STREAM))
        peer.bind((host, 0))
        peer.listen()
        invalid = Tracker()
        stack.callback(invalid.stop)
        ignored = Tracker()
        stack.callback(ignored.stop)
        handler = invalid.srv.RequestHandlerClass

        class Reject(handler):
            def do_GET(self):
                invalid.log.append(self.path)
                self.send_error(503)

        invalid.srv.RequestHandlerClass = Reject
        download = Download(stack, 0)
        metadata = {"announce": f"http://127.0.0.1:{ignored.port}/",
                    "announce-list": [[f"http://127.0.0.1:{invalid.port}/"],
                                      [f"udp://{url_host}:{udp.getsockname()[1]}/announce"]],
                    "info": download.info}
        events, failures = [], []

        def exchange():
            try:
                for _ in range(3):
                    connect, address = udp.recvfrom(2048)
                    magic, action, tid = struct.unpack(">QII", connect)
                    assert magic == 0x41727101980 and action == 0
                    udp.sendto(struct.pack(">IIQ", 0, tid, 42), address)
                    announce, address = udp.recvfrom(2048)
                    ident, action, tid = struct.unpack_from(">QII", announce)
                    assert ident == 42 and action == 1 and announce[16:36] == download.info_hash
                    event, = struct.unpack_from(">I", announce, 80)
                    events.append(event)
                    compact = socket.inet_pton(family, host) + struct.pack(">H", peer.getsockname()[1])
                    udp.sendto(struct.pack(">IIIII", 1, tid, 1800, 0, 1) + compact, address)
            except Exception as error:
                failures.append(error)

        worker = threading.Thread(target=exchange, daemon=True)
        worker.start()
        listen = launch(download, stack, metadata, ["--listen", f"{url_host}:0", "--no-seed", "--no-dht", "--debug"])
        with socket.create_connection((host, listen), timeout=3) as incoming:
            incoming.sendall(b"\x13BitTorrent protocol" + b"\0" * 8 + download.info_hash
                             + b"-XX0002-abcdefghijkl")
            assert recv_exact(incoming, 68)[28:48] == download.info_hash
        client = download.accept_peer(stack, peer)
        assert wait_log(download.directory, "Peer connected via TCP, source=tracker"), read_log(download.directory)
        client.sendall(msg(1))
        client.sendall(download.piece(request(client)))
        assert download.process.wait(10) == 0, read_log(download.directory)
        worker.join(2)
        assert events == [2, 1, 3] and not failures, (events, failures)
        assert invalid.log and not ignored.log
        assert Path(download.directory, "dest", "blocks.bin").read_bytes() == download.payload

def trackers():
    udp_tracker_case(False)
    udp_tracker_case(True)
    # Exercise HTTP's separate compact IPv6 peer field and IPv6 URL parsing.
    with ExitStack() as stack:
        peer = stack.enter_context(socket.socket(socket.AF_INET6, socket.SOCK_STREAM))
        peer.bind(("::1", 0))
        peer.listen()
        tracker = Tracker()
        stack.callback(tracker.stop)
        handler = tracker.srv.RequestHandlerClass

        class Peers6(handler):
            def do_GET(self):
                compact = socket.inet_pton(socket.AF_INET6, "::1") + struct.pack(">H", peer.getsockname()[1])
                body = benc({"interval": 1800, "peers6": compact})
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        tracker.srv.RequestHandlerClass = Peers6
        download = Download(stack, 0)
        launch(download, stack, {"announce": f"http://127.0.0.1:{tracker.port}/", "info": download.info},
               ["--no-seed"])
        client = download.accept_peer(stack, peer)
        client.sendall(msg(1))
        client.sendall(download.piece(request(client)))
        assert download.process.wait(8) == 0, read_log(download.directory)
        assert Path(download.directory, "dest", "blocks.bin").read_bytes() == download.payload


def selection():
    with ExitStack() as stack:
        first_server = stack.enter_context(peer_listener())
        second_server = stack.enter_context(peer_listener())
        tracker = Tracker(peers=[server.getsockname() for server in (first_server, second_server)])
        stack.callback(tracker.stop)
        work = str(Path(stack.enter_context(tempfile.TemporaryDirectory()), "rarest"))
        setup(work, set(), tracker)
        process = start(work)
        stack.callback(stop, process, 4)
        listener_port(work)
        for server, have in ((second_server, {0, 2}), (first_server, {0, 1, 2})):
            server.settimeout(5)
            conn, _ = server.accept()
            stack.enter_context(conn)
            conn.settimeout(5)
            recv_exact(conn, 68)
            handshake(conn)
            conn.sendall(msg(5, bits(have)))
            assert read_msg(conn)[0] == 2
        conn.sendall(msg(1))
        assert request(conn)[0] == 1, "piece 1 is only available from one peer"
        assert stop(process, 5) == 0

    with ExitStack() as stack:
        first_server = stack.enter_context(peer_listener())
        second_server = stack.enter_context(peer_listener())
        download = Download(stack, 2)
        download.launch(stack, first_server, second_server)
        first = download.accept_peer(stack, first_server)
        second = download.accept_peer(stack, second_server)
        first.sendall(msg(1))
        expected = download.requests
        assert [request(first) for _ in expected] == expected
        second.sendall(msg(1))
        assert [request(second) for _ in expected] == expected
        first.sendall(download.piece(expected[0]))
        assert read_msg(second) == (8, struct.pack(">III", *expected[0]))
        second.sendall(download.piece(expected[0], b"x" * BLOCK))
        for item in expected[1:]:
            second.sendall(download.piece(item))
            assert read_msg(first) == (8, struct.pack(">III", *item))
        download.verify(len(download.payload) + BLOCK)


if __name__ == "__main__":
    tests = {"dht": dht, "trackers": trackers, "selection": selection, "no_loopback": no_loopback, "peer_limits": peer_limits, "transfer_limits": transfer_limits, "log_rotation": log_rotation, "unchoke_policy": unchoke_policy,
             "utp_transport": utp_transport}
    tests[sys.argv[1]]()
    print(f"{sys.argv[1]} passed")
