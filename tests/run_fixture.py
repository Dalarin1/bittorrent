"""Run a native test with a local fixture."""

from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    mode, binary = sys.argv[1:]
    tools = Path(__file__).resolve().parent
    if mode == "storage":
        with tempfile.TemporaryDirectory(prefix="bittorrent-storage-") as workdir:
            subprocess.run([sys.executable, tools / "make_test_torrents.py"],
                           cwd=workdir, check=True)
            return subprocess.run([binary], cwd=workdir).returncode

    with subprocess.Popen([sys.executable, tools / "srv.py", "0", mode],
                          stdout=subprocess.PIPE, text=True) as server:
        try:
            port = int(server.stdout.readline())
            client = subprocess.run([binary, f"http://127.0.0.1:{port}/ann?uk=test"],
                                    timeout=10)
            server_log, _ = server.communicate(timeout=5)
            if server.returncode or client.returncode:
                raise RuntimeError(f"HTTP fixture failed ({server.returncode}, {client.returncode})")
            if f"GET /ann?uk=test&info_hash=abc HTTP/1.1 | Host: 127.0.0.1:{port}" not in server_log:
                raise RuntimeError(server_log)
            return 0
        finally:
            if server.poll() is None:
                server.kill()


if __name__ == "__main__":
    sys.exit(main())
