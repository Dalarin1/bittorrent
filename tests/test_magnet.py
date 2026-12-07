"""Download BEP 9 metadata from a direct peer and reject a mismatched hash."""

import base64
import hashlib
from pathlib import Path
import subprocess
import tempfile

from itest import BIN, benc, bits, msg, peer_listener, read_msg, recv_exact, stop
from test_p2 import bdecode


def scenario(corrupt):
    payload = b"magnet data"
    info = benc({"name": "magnet.bin", "length": len(payload), "piece length": 16384,
                 "pieces": hashlib.sha1(payload).digest(), "padding": "x" * 17000})
    expected = hashlib.sha1(info).digest()
    encoded = expected.hex() if corrupt else base64.b32encode(expected).decode()
    if corrupt:
        info = info.replace(b"x" * 17000, b"y" * 17000)
    greeting = b"\x13BitTorrent protocol" + bytes(5) + b"\x10\0\0" + expected + b"-XX0002-abcdefghijkl"
    with tempfile.TemporaryDirectory() as workdir, peer_listener() as server:
        server.settimeout(8)
        uri = f"magnet:?xt=urn:btih:{encoded}&x.pe=127.0.0.1%3A{server.getsockname()[1]}"
        process = subprocess.Popen([BIN, "--magnet", uri, "--no-dht", "--no-seed", "--listen", "127.0.0.1:0"],
                                   cwd=workdir, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            peer, _ = server.accept()
            with peer:
                peer.settimeout(5)
                assert recv_exact(peer, 68)[28:48] == expected
                peer.sendall(greeting)
                assert read_msg(peer)[0] == 20
                peer.sendall(msg(20, b"\0" + benc({"m": {"ut_metadata": 7}, "metadata_size": len(info)})))
                for piece in range(2):
                    assert read_msg(peer) == (20, b"\x07" + benc({"msg_type": 0, "piece": piece}))
                    header = benc({"msg_type": 1, "piece": piece, "total_size": len(info)})
                    peer.sendall(msg(20, b"\1" + header + info[piece * 16384:(piece + 1) * 16384]))
            if not corrupt:
                peer, _ = server.accept()
                with peer:
                    peer.settimeout(5)
                    assert recv_exact(peer, 68)[28:48] == expected
                    peer.sendall(greeting + msg(5, bits({0})) + msg(1))
                    while read_msg(peer)[0] != 6:
                        pass
                    peer.sendall(msg(7, bytes(8) + payload))
                    output, _ = process.communicate(timeout=10)
                assert process.returncode == 0, output
                assert (Path(workdir) / "magnet.bin").read_bytes() == payload
            else:
                output, _ = process.communicate(timeout=10)
                assert process.returncode == 2 and b"Magnet info-hash mismatch" in output, output
                assert not (Path(workdir) / "magnet.bin").exists()
        finally:
            stop(process, 5)


if __name__ == "__main__":
    scenario(False)
    scenario(True)
