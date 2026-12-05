"""Single-request loopback HTTP or TLS tracker fixture."""

import contextlib
import socket
import ssl
import sys
import time


BODY = b"d8:intervali1800e5:peers6:\x01\x02\x03\x04\x1a\xe1e"
STATUS = b"HTTP/1.1 200 OK\r\n"
CHUNKED = b"Transfer-Encoding: chunked\r\n\r\n"
PROBE = b"private-response-marker"


def length_header(size):
    return f"Content-Length: {size}\r\n\r\n".encode()


def chunk(data):
    return f"{len(data):x};test=value\r\n".encode() + data + b"\r\n"


def handle(client, mode):
    raw = b""
    while b"\r\n\r\n" not in raw:
        data = client.recv(4096)
        if not data:
            raise EOFError("HTTP request closed before headers")
        raw += data
    lines = raw.decode("ascii").split("\r\n")
    print("SERVER GOT:", lines[0], "|", next(line for line in lines if line.lower().startswith("host:")),
          flush=True)
    print(next(line for line in lines if line.lower().startswith("user-agent:")), flush=True)

    if mode == "split":
        client.sendall(STATUS + b"Connection: close\r\n\r\n")
        time.sleep(0.1)
        client.sendall(BODY)
    elif mode == "chunked":
        client.sendall(STATUS + CHUNKED + chunk(BODY[:10]))
        time.sleep(0.1)
        client.sendall(chunk(BODY[10:]) + b"0\r\nX-Test: trailer\r\n\r\n")
    elif mode == "length":
        client.sendall(STATUS + length_header(len(BODY)) + BODY)
    elif mode == "short_length":
        client.sendall(STATUS + length_header(len(PROBE) + 1) + PROBE)
    elif mode == "short_chunk":
        client.sendall(STATUS + CHUNKED + chunk(PROBE) + b"0\r\n")
    elif mode == "conflicting":
        client.sendall(STATUS + b"Content-Length: 0\r\n" + CHUNKED + b"0\r\n\r\n")
    elif mode == "long_header":
        client.sendall(STATUS + b"X-Test: " + b"a" * (64 * 1024) + b"\r\n\r\n")
    elif mode == "long_body":
        client.sendall(STATUS + length_header(4 * 1024 * 1024 + 1))
    else:
        raise ValueError(f"Unknown fixture mode {mode}")


def main(port, mode, certificate=None, key=None):
    context = None
    if certificate:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certificate, key)
    with socket.socket() as server:
        server.bind(("127.0.0.1", int(port)))
        server.listen(1)
        print(server.getsockname()[1], flush=True)
        client, _ = server.accept()
        with client, contextlib.suppress(BrokenPipeError, ConnectionResetError):
            if context is None:
                handle(client, mode)
            else:
                try:
                    wrapped = context.wrap_socket(client, server_side=True)
                except ssl.SSLError:
                    return  # the client rejected the certificate
                with wrapped:
                    handle(wrapped, mode)


if __name__ == "__main__":
    main(*sys.argv[1:])
