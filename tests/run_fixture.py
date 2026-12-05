"""Run a native test with a local fixture."""

from pathlib import Path
import os
import subprocess
import sys
import tempfile


def tracker_fixture(tools, binary, mode, workdir, openssl=None):
    server_mode = mode
    server_config = []
    host, scheme = "127.0.0.1", "http"
    env = os.environ.copy()
    reject_tls = mode in {"tls_untrusted", "tls_wrong_name"}
    rejected = reject_tls or mode in {
        "short_length", "short_chunk", "conflicting", "long_header", "long_body",
    }
    if mode.startswith("tls_"):
        scheme = "https"
        host = "127.0.0.1" if mode == "tls_wrong_name" else "localhost"
        server_mode = "length"
        cert = Path(workdir) / "certificate.pem"
        key = Path(workdir) / "key.pem"
        subprocess.run(
            [openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
             "-keyout", key, "-out", cert],
            check=True, capture_output=True,
        )
        if mode != "tls_untrusted":
            env["SSL_CERT_FILE"] = str(cert)
        server_config = [cert, key]

    with subprocess.Popen([sys.executable, tools / "srv.py", "0", server_mode, *server_config],
                          stdout=subprocess.PIPE, text=True) as server:
        try:
            port = int(server.stdout.readline())
            client = subprocess.run(
                [binary, f"{scheme}://{host}:{port}/ann?uk=private-test-key",
                 "reject" if rejected else "accept"],
                env=env, timeout=10, capture_output=True, text=True,
            )
            server_log, _ = server.communicate(timeout=5)
            if server.returncode or client.returncode:
                raise RuntimeError(f"HTTP fixture failed ({server.returncode}, {client.returncode})\n"
                                   + client.stdout + client.stderr)
            if reject_tls:
                if "SERVER GOT" in server_log:
                    raise RuntimeError("Client sent HTTP despite a failed TLS identity check")
            elif (f"GET /ann?uk=private-test-key&info_hash=abc HTTP/1.1 | Host: {host}:{port}"
                  not in server_log or "User-Agent: bittorrent-client/" not in server_log):
                raise RuntimeError(server_log)
            # Debug and normal output must not leak the tracker query or response bytes.
            if any(item in client.stdout + client.stderr
                   for item in ("private-test-key", "private-response-marker", "d8:interval")):
                raise RuntimeError("Tracker secrets or payload appeared in client logs")
            return 0
        finally:
            if server.poll() is None:
                server.kill()


def main():
    mode, binary, *options = sys.argv[1:]
    tools = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory(prefix="bittorrent-fixture-") as workdir:
        if mode == "storage":
            subprocess.run([sys.executable, tools / "make_test_torrents.py"],
                           cwd=workdir, check=True)
            return subprocess.run([binary], cwd=workdir).returncode
        return tracker_fixture(tools, binary, mode, workdir, *options)


if __name__ == "__main__":
    sys.exit(main())
