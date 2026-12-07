"""Optional interoperability test using Python bindings for libtorrent."""

import argparse
from contextlib import ExitStack
import hashlib
from pathlib import Path
import random
import socket
import tempfile
import time

import libtorrent as lt

from itest import Tracker, benc, listener_port, recv_exact, start, stop, wait_log


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--encryption", choices=("disabled", "allowed", "required"), default="disabled")
    parser.add_argument("--transport", choices=("tcp", "utp", "auto"), default="tcp")
    args = parser.parse_args()
    mode = args.encryption
    use_utp = args.transport == "utp"
    client_options = ["--encryption", mode, "--transport", args.transport, "--debug"]
    policy = lt.enc_policy.disabled if mode == "disabled" else lt.enc_policy.forced
    level = lt.enc_level.rc4
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="bittorrent-interop-")))
        destination = directory / "dest" / "interop"
        destination.mkdir(parents=True)
        receiver = directory / "receiver"
        generator = random.Random(412)
        data = generator.randbytes(64 * 1024 * 1024 + 271)
        piece_length = 16 * 1024 * 1024
        files = [("a.bin", 7 * 1024 * 1024 + 9), ("b.bin", len(data) - (7 * 1024 * 1024 + 9))]
        start_offset = 0
        for name, length in files:
            (destination / name).write_bytes(data[start_offset:start_offset + length])
            start_offset += length
        info = {"name": "interop", "piece length": piece_length,
                "pieces": b"".join(hashlib.sha1(data[i:i + piece_length]).digest()
                                  for i in range(0, len(data), piece_length)),
                "files": [{"length": length, "path": [name]} for name, length in files]}
        tracker = Tracker()
        stack.callback(tracker.stop)
        metainfo = directory / "good.torrent"
        metainfo.write_bytes(benc({"announce": f"http://127.0.0.1:{tracker.port}/announce", "info": info}))
        process = start(str(directory), ["--reuse-files", *client_options])
        stack.callback(stop, process, 5)
        if use_utp:
            marker = "Listening for incoming uTP peers on port "
            assert wait_log(str(directory), marker), (directory / "out.log").read_text()
            port = int(next(line.split(marker)[1] for line in (directory / "out.log").read_text().splitlines()
                            if marker in line))
        else:
            port = listener_port(str(directory))
        info_hash = hashlib.sha1(benc(info)).digest()
        greeting = b"\x13BitTorrent protocol" + bytes(8) + info_hash + b"-XX0002-abcdefghijkl"
        if not use_utp:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as plaintext_peer:
                plaintext_peer.sendall(greeting)
                if mode == "required":
                    try:
                        assert plaintext_peer.recv(1) == b"", "required mode accepted plaintext"
                    except ConnectionResetError:
                        pass  # The listener can close with unread handshake bytes in the socket.
                else:
                    assert recv_exact(plaintext_peer, 68)[28:48] == info_hash
        session = lt.session({"listen_interfaces": "127.0.0.1:0", "enable_dht": False,
                              "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
                              "enable_incoming_utp": use_utp, "enable_outgoing_utp": use_utp,
                              "enable_incoming_tcp": not use_utp, "enable_outgoing_tcp": not use_utp,
                              "in_enc_policy": int(policy), "out_enc_policy": int(policy),
                              "allowed_enc_level": int(level)})
        torrent = session.add_torrent({"ti": lt.torrent_info(str(metainfo)), "save_path": str(receiver)})
        torrent.connect_peer(("127.0.0.1", port))
        deadline = time.monotonic() + 30
        while not torrent.status().is_seeding and time.monotonic() < deadline:
            time.sleep(0.1)
        assert torrent.status().is_seeding, torrent.status().errc.message()
        assert b"".join((receiver / "interop" / name).read_bytes() for name, _ in files) == data
        assert stop(process, 5) == 0
        if use_utp:
            assert "Peer connected via uTP, source=incoming" in (directory / "out.log").read_text()
        if mode != "disabled":
            assert "Handshake OK (incoming) MSE/PE" in (directory / "out.log").read_text()
        tracker.peers = [("127.0.0.1", session.listen_port())]
        process = start(str(directory), ["--folder", "second", "--no-seed", *client_options])
        stack.callback(stop, process, 5)
        assert process.wait(40) == 0, (directory / "out.log").read_text()
        assert b"".join((directory / "second" / "interop" / name).read_bytes() for name, _ in files) == data
        if use_utp:
            assert "Peer connected via uTP, source=tracker" in (directory / "out.log").read_text()
        if args.transport == "auto":
            assert "uTP failed, trying TCP" in (directory / "out.log").read_text()
            assert "Peer connected via TCP, source=tracker" in (directory / "out.log").read_text()
        if mode != "disabled":
            assert "Handshake OK (outgoing) MSE/PE" in (directory / "out.log").read_text()
        print(f"{args.transport}/{mode}: libtorrent {lt.__version__}: verified {len(data)} bytes in each direction")


if __name__ == "__main__":
    main()
