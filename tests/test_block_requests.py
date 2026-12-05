"""Check request windows and piece reassignment using local wire peers."""

from contextlib import ExitStack
import hashlib
from pathlib import Path
import socket
import struct
import sys
import tempfile
import time

from itest import Tracker, benc, listener_port, msg, peer_listener, read_log, read_msg
from itest import recv_exact, start, stop, wait_log


BLOCK = 16 * 1024
WINDOW = 8


class Download:
    def __init__(self, resources, block_count):
        self.payload = b"".join(bytes([i + 1]) * BLOCK for i in range(block_count)) + b"tail"
        self.requests = [
            (0, begin, min(BLOCK, len(self.payload) - begin))
            for begin in range(0, len(self.payload), BLOCK)
        ]
        self.directory = resources.enter_context(tempfile.TemporaryDirectory(prefix="bittorrent-blocks-"))
        self.info = {
            "name": "blocks.bin",
            "length": len(self.payload),
            "piece length": len(self.payload),
            "pieces": hashlib.sha1(self.payload).digest(),
        }
        self.info_hash = hashlib.sha1(benc(self.info)).digest()

    def launch(self, resources, *peers):
        tracker = self.tracker = Tracker(peers=[server.getsockname() for server in peers])
        resources.callback(tracker.stop)
        torrent = benc({"announce": f"http://127.0.0.1:{tracker.port}/announce", "info": self.info})
        Path(self.directory, "good.torrent").write_bytes(torrent)
        self.process = start(self.directory, ["--no-seed"])
        resources.callback(stop, self.process, 3)
        port = listener_port(self.directory)
        assert port != 0

    def accept_peer(self, resources, server):
        server.settimeout(8)
        client, _ = server.accept()
        resources.enter_context(client)
        client.settimeout(5)
        assert recv_exact(client, 68)[28:48] == self.info_hash
        client.sendall(b"\x13BitTorrent protocol" + b"\0" * 8 + self.info_hash
                       + b"-XX0001-abcdefghijkl" + msg(5, b"\x80"))
        assert read_msg(client)[0] == 2, "client must declare interest before sending requests"
        return client

    def piece(self, request, replace=None):
        index, begin, length = request
        data = self.payload[begin:begin + length] if replace is None else replace
        return msg(7, struct.pack(">II", index, begin) + data)

    def verify(self, received):
        result = self.process.wait(10)
        assert result == 0, read_log(self.directory)
        completed = next(entry for entry in self.tracker.log if entry.get("event") == "completed")
        assert int(completed["left"]) == 0 and int(completed["downloaded"]) == received, completed
        assert Path(self.directory, "dest", self.info["name"]).read_bytes() == self.payload


def request(client, timeout=8):
    kind, body = read_msg(client, timeout)
    assert kind == 6, f"expected request, received message {kind}"
    return struct.unpack(">III", body)


def no_refill(client):
    try:
        extra = read_msg(client, 0.2)
    except socket.timeout:
        return
    raise AssertionError(f"unexpected message before a requested block arrived: {extra!r}")


def window_test():
    with ExitStack() as resources:
        server = resources.enter_context(peer_listener())
        download = Download(resources, 10)
        download.launch(resources, server)
        client = download.accept_peer(resources, server)
        client.sendall(msg(1))
        expected = download.requests
        assert [request(client) for _ in range(WINDOW)] == expected[:WINDOW]
        no_refill(client)
        block = expected[0]
        client.sendall(
            download.piece(expected[-1], b"x" * expected[-1][2])
            + download.piece(block, b"x" * (BLOCK - 1))
            + download.piece((0, 1, BLOCK), b"x" * BLOCK)
        )
        no_refill(client)

        out_of_order = expected[4]
        client.sendall(download.piece(out_of_order))
        assert request(client) == expected[WINDOW]
        client.sendall(download.piece(out_of_order, b"x" * BLOCK))
        no_refill(client)

        next_request = WINDOW + 1
        for item in reversed(expected[:WINDOW]):
            if item == out_of_order:
                continue
            client.sendall(download.piece(item))
            if next_request < len(expected):
                assert request(client) == expected[next_request]
                next_request += 1
        for item in reversed(expected[WINDOW:]):
            client.sendall(download.piece(item))

        download.verify(len(download.payload) + expected[-1][2] + 3 * BLOCK - 1)
        assert "Wrong SHA1" not in read_log(download.directory)


def failover_test(mode):
    with ExitStack() as resources:
        first_server = resources.enter_context(peer_listener())
        second_server = resources.enter_context(peer_listener())
        download = Download(resources, 2)
        download.launch(resources, first_server, second_server)
        first = download.accept_peer(resources, first_server)
        second = download.accept_peer(resources, second_server)

        first.sendall(msg(1))
        expected = download.requests
        assert [request(first) for _ in expected] == expected
        second.sendall(msg(1))

        if mode == "bad_hash":
            first.sendall(download.piece(expected[0], b"x" * BLOCK))
            for item in expected[1:]:
                first.sendall(download.piece(item))
            marker = "Wrong SHA1 for piece"
        else:
            first.sendall(download.piece(expected[0]))
            if mode == "choke":
                first.sendall(msg(0) + download.piece(expected[1]))
                marker = "Choked"
            elif mode == "disconnect":
                first.shutdown(socket.SHUT_WR)
                marker = "End of file"
            else:
                marker = "block request timed out"
                # Keep the connection alive without answering the rest of the window.
                for _ in range(5):
                    first.sendall(struct.pack(">I", 0))
                    time.sleep(4)

        assert wait_log(download.directory, marker, 20 if mode == "timeout" else 8), read_log(download.directory)
        assert [request(second) for _ in expected] == expected
        for item in reversed(expected):
            second.sendall(download.piece(item))
        extra = {"bad_hash": len(download.payload), "choke": 2 * BLOCK}.get(mode, BLOCK)
        download.verify(len(download.payload) + extra)


if __name__ == "__main__":
    scenario = sys.argv[1]
    if scenario == "window":
        window_test()
    elif scenario in {"choke", "disconnect", "bad_hash", "timeout"}:
        failover_test(scenario)
    else:
        raise ValueError(f"unknown scenario: {scenario}")
    print(f"request handling: {scenario} passed")
