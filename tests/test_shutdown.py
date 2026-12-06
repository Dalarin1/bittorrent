"""Lifecycle checks with deterministic loopback tracker and peer connections."""

from contextlib import ExitStack
import errno
import hashlib
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
from types import SimpleNamespace

from itest import BIN, INFO_HASH, Tracker, listener_port, msg, peer_listener, read_log, setup, start, stop, wait_log
from test_block_requests import BLOCK, WINDOW, Download, request


def started(tracker, directory):
    assert wait_log(directory, "RET async_send_start_and_recv_peers"), read_log(directory)
    assert tracker.events() == ["started"], tracker.log


def check_state(directory):
    assert len(list(Path(directory).glob("*.*.state"))) == 1, read_log(directory)


def stalled_announce(root):
    with ExitStack() as stack:
        server = stack.enter_context(peer_listener())
        server.settimeout(8)
        tracker = SimpleNamespace(port=server.getsockname()[1])
        setup(root, set(), tracker)
        process = start(root)
        stack.callback(stop, process, 3)
        port = listener_port(root)
        peer = stack.enter_context(socket.create_connection(("127.0.0.1", port), timeout=3))
        peer.sendall(b"\x13")  # Handshake remains incomplete.
        client, _ = server.accept()
        stack.enter_context(client)
        client.settimeout(3)
        headers = b""
        while b"\r\n\r\n" not in headers:
            block = client.recv(4096)
            assert block
            headers += block
        assert b"event=started" in headers
        assert stop(process, 5) == 0, read_log(root)
        try:
            assert peer.recv(1) == b""
        except ConnectionResetError:
            pass
        check_state(root)


def unavailable_listener(root):
    with ExitStack() as stack:
        tcp = stack.enter_context(peer_listener())
        udp = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        try:
            udp.bind(("127.0.0.1", 6881))
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                raise
        tracker = Tracker()
        stack.callback(tracker.stop)
        setup(root, set(), tracker)
        process = start(root, ["-d", "--listen", f"127.0.0.1:{tcp.getsockname()[1]}",
                               "--dht-bootstrap", "127.0.0.1:1"])
        stack.callback(stop, process, 3)
        started(tracker, root)
        assert tracker.log[0]["port"] == "0", tracker.log
        assert "DHT unavailable" in read_log(root)
        assert stop(process, 5) == 0, read_log(root)
        assert tracker.events() == ["started", "stopped"]
        check_state(root)


def refused_tracker(root):
    with socket.socket() as bound:
        bound.bind(("127.0.0.1", 0))
        tracker = SimpleNamespace(port=bound.getsockname()[1])
        setup(root, set(), tracker)
        process = start(root)
        try:
            assert wait_log(root, "Failed to notify tracker on startup"), read_log(root)
            assert stop(process, 5) == 0, read_log(root)
            check_state(root)
        finally:
            stop(process, 3)


def stalled_stopped(root):
    tracker = Tracker()
    original = tracker.srv.RequestHandlerClass
    waiting = threading.Event()
    release = threading.Event()

    class Handler(original):
        def do_GET(self):
            if "event=stopped" in self.path:
                waiting.set()
                release.wait(5)
                return
            super().do_GET()

    tracker.srv.RequestHandlerClass = Handler
    setup(root, {0, 1, 2}, tracker)
    process = start(root, ["-d"])
    try:
        started(tracker, root)
        assert stop(process, 5) == 0, read_log(root)
        assert waiting.is_set(), read_log(root)
        assert "Tracker request timed out" in read_log(root)
        check_state(root)
    finally:
        release.set()
        stop(process, 3)
        tracker.stop()


def failed_checkpoint(root):
    tracker = Tracker()
    setup(root, {0, 1, 2}, tracker)
    process = start(root, ["-d"])
    try:
        started(tracker, root)
        layout = hashlib.sha1(f"standard\n{Path(root, 'dest').resolve()}".encode()).hexdigest()
        Path(root, f"{INFO_HASH.hex()}.{layout}.state").mkdir()
        assert stop(process, 5) == 1, read_log(root)
        assert "Could not save final torrent state" in read_log(root)
        assert tracker.events() == ["started", "stopped"]
    finally:
        stop(process, 3)
        tracker.stop()


def partial_piece():
    with ExitStack() as stack:
        server = stack.enter_context(peer_listener())
        download = Download(stack, WINDOW + 1)
        download.launch(stack, server)
        client = download.accept_peer(stack, server)
        client.sendall(msg(1))
        assert [request(client) for _ in range(WINDOW)] == download.requests[:WINDOW]
        client.sendall(download.piece(download.requests[0]))
        assert request(client) == download.requests[WINDOW]
        assert stop(download.process, 5) == 0, read_log(download.directory)
        stopped = next(entry for entry in download.tracker.log if entry.get("event") == "stopped")
        assert int(stopped["downloaded"]) == BLOCK and int(stopped["left"]) == len(download.payload), stopped


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="bittorrent-shutdown-") as directory:
        missing = subprocess.run([BIN, "-t", "missing.torrent"], cwd=directory,
                                 capture_output=True, text=True, timeout=3)
        assert missing.returncode == 2 and "Listening for incoming" not in missing.stdout
        for test in (stalled_announce, unavailable_listener, refused_tracker, stalled_stopped, failed_checkpoint):
            test(str(Path(directory, test.__name__)))
            print(f"{test.__name__} passed")
        partial_piece()
        print("partial piece counters passed")
