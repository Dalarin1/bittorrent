"""Exercise layout conflicts and existing-file policy through the CLI."""

import hashlib
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from itest import benc


def torrent(paths):
    info = {"name": "tree", "piece length": 16, "pieces": b"",
            "files": [{"length": 0, "path": path} for path in paths]}
    return benc({"announce": "http://127.0.0.1:1/announce", "info": info})


def run(binary, root, paths, *options):
    source = root / "input.torrent"
    source.write_bytes(torrent(paths))
    return subprocess.run(
        [binary, "--listen", "127.0.0.1:0", "--no-seed", "-t", source,
         "-f", root / "dest", *options],
        cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=8,
    )


def expect(result, code, message=""):
    if result.returncode != code or message not in result.stdout:
        raise AssertionError(f"expected exit {code} and {message!r}, got:\n{result.stdout}")


def main(binary):
    with tempfile.TemporaryDirectory(prefix="bittorrent-layout-") as directory:
        root = Path(directory)
        dest = root / "dest"
        target = dest / "tree"
        outside = root / "outside"
        outside.mkdir()

        expect(run(binary, root, [["a"], ["a"]]), 2, "Conflicting output file paths")
        expect(run(binary, root, [["a"], ["a", "child"]]), 2, "both file and directory")
        expect(run(binary, root, [["a", "child"], ["a"]]), 2, "Conflicting output file paths")
        assert not dest.exists()

        dest.mkdir()
        target.symlink_to(outside, target_is_directory=True)
        expect(run(binary, root, [["new"]]), 2, "not a plain directory")
        assert not list(outside.iterdir())
        target.unlink()

        target.mkdir()
        (target / "nested").symlink_to(outside, target_is_directory=True)
        expect(run(binary, root, [["untouched"], ["nested", "new"]]), 2, "not a plain directory")
        assert not (target / "untouched").exists() and not list(outside.iterdir())

        sentinel = outside / "sentinel"
        sentinel.write_bytes(b"keep")
        leaf = target / "a"
        leaf.symlink_to(sentinel)
        expect(run(binary, root, [["a"]], "--reuse-files"), 2, "not a plain file")
        leaf.unlink()
        leaf.hardlink_to(sentinel)
        expect(run(binary, root, [["a"]], "--reuse-files"), 2, "not a plain file")
        leaf.unlink()
        assert sentinel.read_bytes() == b"keep"

        leaf.write_bytes(b"keep size")
        expect(run(binary, root, [["new"], ["a"]], "--reuse-files"), 2, "wrong size")
        assert not (target / "new").exists() and leaf.read_bytes() == b"keep size"

        leaf.write_bytes(b"")
        expect(run(binary, root, [["a"]]), 2, "--reuse-files")
        expect(run(binary, root, [["a"]], "--reuse-files"), 0)
        assert leaf.stat().st_size == 0

        expect(run(binary, root, [["legacy"]], "--legacy-layout"), 0)
        assert (dest / "legacy").is_file() and not (target / "legacy").exists()

        # Do not silently switch a recognizable legacy layout to a new directory.
        info = {"name": "tree", "piece length": 16, "pieces": b"",
                "files": [{"length": 0, "path": ["saved"]}]}
        (root / (hashlib.sha1(benc(info)).hexdigest() + ".state")).write_bytes(
            struct.pack("<?Q", True, 0)
        )
        (dest / "saved").touch()
        # No previous files from this torrent exist in the standard layout.
        leaf.unlink()
        (target / "nested").unlink()
        target.rmdir()
        expect(run(binary, root, [["saved"]]), 2, "--legacy-layout")
        assert not (target / "saved").exists()
        expect(run(binary, root, [["saved"]], "--legacy-layout"), 0)
        print("layout, links, existing files and legacy resume verified")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
