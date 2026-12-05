"""Check metainfo rejection before the CLI starts its listener or creates files."""

import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile

from itest import benc


ANNOUNCE = "http://127.0.0.1:1/announce"
EMPTY = {"name": "empty", "length": 0, "piece length": 16384, "pieces": b""}


def document(info, **fields):
    return benc({"announce": ANNOUNCE, "info": info, **fields})


def invoke(binary, directory, source):
    return subprocess.run(
        [binary, "--listen", "127.0.0.1:0", "--no-seed", "-t", source, "-f", "dest"],
        cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, errors="replace", timeout=5,
    )


def reject(binary, name, data, message):
    with tempfile.TemporaryDirectory(prefix="bittorrent-metainfo-") as directory:
        root = Path(directory)
        if data is not None:
            (root / "input.torrent").write_bytes(data)
        result = invoke(binary, root, "input.torrent")
        expected_files = {"input.torrent"} if data is not None else set()
        if (result.returncode != 2 or message not in result.stdout
                or "Listening for incoming peers" in result.stdout
                or {path.name for path in root.iterdir()} != expected_files):
            raise AssertionError(f"{name}: exit {result.returncode}\n{result.stdout}")


def check_original_info_bytes(binary):
    # The comment contains a decoy and the real info keys are in a different
    # order from map sorting. Hash exactly the dictionary that is on disk.
    raw_info = b"d" + b"".join(benc(key) + benc(value) for key, value in EMPTY.items()) + b"e"
    raw = (b"d8:announce" + benc(ANNOUNCE) + b"7:comment" + benc(b"4:infode")
           + b"4:info" + raw_info + b"e")
    with tempfile.TemporaryDirectory(prefix="bittorrent-metainfo-") as directory:
        root = Path(directory)
        (root / "input.torrent").write_bytes(raw)
        result = invoke(binary, root, "input.torrent")
        digest = hashlib.sha1(raw_info).hexdigest()
        destination = root / "dest" / "empty"
        if (result.returncode != 0 or f"info_hash: {digest}" not in result.stdout
                or not destination.is_file() or destination.stat().st_size != 0):
            raise AssertionError(f"zero-length torrent: exit {result.returncode}\n{result.stdout}")


def main(binary):
    good = document(EMPTY)
    cases = [
        ("missing torrent", None, "Cannot open torrent file"),
        ("not a dictionary", b"le", "'root'"),
        ("truncated dictionary", good[:-1], "unexpected end"),
        ("truncated string", b"5:abc", "truncated string"),
        ("unterminated integer", b"i1", "missing delimiter"),
        ("invalid integer", b"i1-2e", "invalid integer"),
        ("empty integer", b"ie", "invalid integer"),
        ("integer overflow", b"i9223372036854775808e", "invalid integer"),
        ("invalid string length", b"01:a", "invalid string length"),
        ("string length overflow", b"18446744073709551616:", "invalid string length"),
        ("unknown value", b"lxe", "invalid value"),
        ("duplicate info", good[:-1] + b"4:info" + benc(EMPTY) + b"e", "duplicate dictionary key"),
        ("trailing bytes", good + b"x", "trailing bytes"),
        ("deeply nested", b"l" * 70 + b"0:" + b"e" * 70, "nesting limit"),
        ("too many values", b"l" + b"0:" * 250001 + b"e", "value count limit"),
        ("too many bytes", b"x" * (16 * 1024 * 1024 + 1), "exceeds 16 MiB"),
        ("missing info", benc({"announce": ANNOUNCE}), "'info'"),
        ("wrong info type", document([]), "'info'"),
        ("bad announce", benc({"announce": " ", "info": EMPTY}), "'announce'"),
        ("missing tracker host", benc({"announce": "http://", "info": EMPTY}), "'announce'"),
        ("missing file mode", document({k: v for k, v in EMPTY.items() if k != "length"}), "exactly one"),
        ("both file modes", document(dict(EMPTY, files=[])), "exactly one"),
        ("negative length", document(dict(EMPTY, length=-1)), "'length'"),
        ("bad length type", document(dict(EMPTY, length=b"0")), "'length'"),
        ("zero piece length", document(dict(EMPTY, **{"piece length": 0})), "'piece length'"),
        ("oversized piece length", document(dict(EMPTY, **{"piece length": 64 * 1024 * 1024 + 1})),
         "'piece length'"),
        ("bad hash length", document(dict(EMPTY, pieces=b"x")), "'pieces'"),
        ("missing piece hash", document(dict(EMPTY, length=1)), "'pieces'"),
        ("extra piece hash", document(dict(EMPTY, pieces=b"x" * 20)), "'pieces'"),
        ("wider than one piece", document(dict(EMPTY, length=16385, pieces=b"x" * 20)), "'pieces'"),
        ("invalid name", document(dict(EMPTY, name=b"a\0b")), "'name'"),
        ("empty file list", document(dict(name="multi", files=[], pieces=b"", **{"piece length": 1})), "'files'"),
        ("empty path", document(dict(name="multi", files=[{"length": 0, "path": []}],
                                     pieces=b"", **{"piece length": 1})), "'files.path'"),
        ("total length overflow", document(dict(name="multi", files=[
            {"length": 2**63 - 1, "path": ["first"]}, {"length": 1, "path": ["second"]},
        ], pieces=b"", **{"piece length": 16384})), "exceeds the supported range"),
    ]
    for name, data, message in cases:
        reject(binary, name, data, message)
    check_original_info_bytes(binary)
    print(f"{len(cases)} invalid inputs rejected; exact info-hash and zero-length file verified")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
