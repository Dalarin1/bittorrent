"""Exercise tracker scheduling, peer identity, and CLI validation."""

from contextlib import ExitStack
import hashlib
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.parse import parse_qs, urlsplit

from itest import BIN, Tracker, benc, listener_port, msg, peer_listener, read_log, recv_exact, start, stop
from test_block_requests import Download, request


def announce():
    with ExitStack() as stack:
        server = stack.enter_context(peer_listener())
        server.settimeout(20)
        download = Download(stack, 0)
        tracker = Tracker()
        stack.callback(tracker.stop)
        handler = tracker.srv.RequestHandlerClass
        log = []
        starts = 0

        class Handler(handler):
            def do_GET(self):
                nonlocal starts
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                event = query.get("event", [""])[0]
                log.append((event, time.monotonic(), query))
                if event == "started":
                    starts += 1
                    if starts == 1:
                        self.send_error(503)
                        return
                periodic = sum(item[0] == "" for item in log)
                peers = b""
                if periodic >= 2:
                    peers = socket.inet_aton("127.0.0.1") + server.getsockname()[1].to_bytes(2, "big")
                body = benc({"interval": -1 if starts == 2 else 1 if event == "started" else 2,
                             "peers": peers})
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        tracker.srv.RequestHandlerClass = Handler
        Path(download.directory, "good.torrent").write_bytes(
            benc({"announce": f"http://127.0.0.1:{tracker.port}/announce", "info": download.info}))
        process = start(download.directory, ["--no-seed"])
        stack.callback(stop, process, 3)
        port = listener_port(download.directory)
        # Reject the client's own peer ID on an incoming connection.
        server_conn, _ = server.accept()
        stack.enter_context(server_conn)
        server_conn.settimeout(5)
        handshake = recv_exact(server_conn, 68)
        assert len(handshake[48:]) == 20
        assert handshake[48:].decode() == log[0][2]["peer_id"][0]
        with socket.create_connection(("127.0.0.1", port), timeout=3) as self_peer:
            self_peer.sendall(handshake)
            assert self_peer.recv(1) == b""

        # The first outgoing connection echoes the client's ID and must be closed.
        server_conn.sendall(handshake)
        assert server_conn.recv(1) == b""

        # Accept a different source without waiting for the rejected address's backoff.
        backup = stack.enter_context(peer_listener())
        backup.settimeout(12)
        server = backup
        client = download.accept_peer(stack, backup)
        client.sendall(msg(1))
        item = request(client)
        client.sendall(download.piece(item))
        assert process.wait(8) == 0, read_log(download.directory)
        assert Path(download.directory, "dest", "blocks.bin").read_bytes() == download.payload

        events = [entry[0] for entry in log]
        assert events[:5] == ["started", "started", "started", "", ""], log
        assert events[-2:] == ["completed", "stopped"], log
        assert "event" not in log[3][2]
        assert log[1][1] - log[0][1] >= 1.9 and log[2][1] - log[1][1] >= 3.9
        assert log[4][1] - log[3][1] >= 1.9
        output = read_log(download.directory)
        assert "status 503" in output and "Invalid tracker interval" in output


def cli():
    with tempfile.TemporaryDirectory(prefix="bittorrent-cli-") as directory:
        root = Path(directory)
        cases = [(["--help"], 0, "Usage:"), ([], 2, "--torrent is required"),
                 (["--unknown"], 2, "Unknown option"), (["-t", "--no-seed"], 2, "requires a value"),
                 (["--listen", "127.0.0.1:65536"], 2, "Invalid listen port")]
        for arguments, code, marker in cases:
            result = subprocess.run([BIN, *arguments], cwd=root, capture_output=True, text=True, timeout=3)
            assert result.returncode == code and marker in result.stdout, result
            assert "Listening for incoming peers" not in result.stdout
        info = {"length": 0, "name": "empty", "piece length": 16384, "pieces": b""}
        (root / "good.torrent").write_bytes(benc({"announce": "http://127.0.0.1:1/", "info": info}))
        process = start(str(root), ["--state-dir", "saved", "--no-seed"])
        assert process.wait(5) == 0, read_log(str(root))
        state = list((root / "saved").glob("*.state"))
        assert len(state) == 1 and state[0].name.startswith(hashlib.sha1(benc(info)).hexdigest())
        assert not list(root.glob("*.state"))


if __name__ == "__main__":
    cli()
    announce()
    print("CLI, tracker backoff and intervals, announce lifecycle and self-connect passed")
