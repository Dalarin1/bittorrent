"""Optional interoperability test using Python bindings for libtorrent."""

from contextlib import ExitStack
import hashlib
from pathlib import Path
import random
import tempfile
import time

import libtorrent as lt

from itest import Tracker, benc, listener_port, start, stop


def main():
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
        process = start(str(directory), ["--reuse-files"])
        stack.callback(stop, process, 5)
        port = listener_port(str(directory))
        session = lt.session({"listen_interfaces": "127.0.0.1:0", "enable_dht": False,
                              "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False})
        torrent = session.add_torrent({"ti": lt.torrent_info(str(metainfo)), "save_path": str(receiver)})
        torrent.connect_peer(("127.0.0.1", port))
        deadline = time.monotonic() + 30
        while not torrent.status().is_seeding and time.monotonic() < deadline:
            time.sleep(0.1)
        assert torrent.status().is_seeding, torrent.status().errc.message()
        assert b"".join((receiver / "interop" / name).read_bytes() for name, _ in files) == data
        assert stop(process, 5) == 0
        tracker.peers = [("127.0.0.1", session.listen_port())]
        process = start(str(directory), ["--folder", "second", "--no-seed"])
        stack.callback(stop, process, 5)
        assert process.wait(40) == 0, (directory / "out.log").read_text()
        assert b"".join((directory / "second" / "interop" / name).read_bytes() for name, _ in files) == data
        print(f"libtorrent {lt.__version__}: verified {len(data)} bytes in each direction")


if __name__ == "__main__":
    main()
