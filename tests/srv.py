import socket, sys, time, threading
def handle(c, mode):
    data=b''
    while b'\r\n\r\n' not in data:
        chunk = c.recv(4096)
        if not chunk:
            raise EOFError("HTTP request closed before headers")
        data += chunk
    first=data.split(b'\r\n')[0]; print("SERVER GOT:", first.decode(), "|", [l for l in data.split(b'\r\n') if l.lower().startswith(b'host')][0].decode(), flush=True)
    body=b'd8:intervali1800e5:peers6:\x01\x02\x03\x04\x1a\xe1e'
    if mode=='split':   # заголовки, пауза, потом тело отдельным пакетом
        c.sendall(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n'); time.sleep(0.4); c.sendall(body)
    else:               # chunked, в два чанка
        c.sendall(b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n')
        a,b=body[:10],body[10:]
        c.sendall(b'%x\r\n'%len(a)+a+b'\r\n'); time.sleep(0.2); c.sendall(b'%x\r\n'%len(b)+b+b'\r\n0\r\n\r\n')
    c.close()
port=int(sys.argv[1]); mode=sys.argv[2]
s=socket.socket(); s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); s.bind(('127.0.0.1',port)); s.listen(1)
print(s.getsockname()[1], flush=True)
with s:
    c,_=s.accept()
    with c:
        handle(c,mode)
