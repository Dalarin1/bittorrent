#!/usr/bin/env python3
"""Интеграционные тесты: настоящий бинарник против поддельного трекера и пиров."""
import socket, struct, threading, hashlib, os, random, subprocess, time, signal, sys
from pathlib import Path
from tempfile import TemporaryDirectory
import http.server, urllib.parse

BIN = Path(os.environ.get('SHITTER_BIN', 'build/main')).resolve()
PL = 16384
FILES = [('a.bin', 10000), ('empty.txt', 0), ('b.bin', 30000)]
rnd = random.Random(1)
DATA = bytes(rnd.getrandbits(8) for _ in range(40000))
NP = 3
def piece(i): return DATA[i*PL:(i+1)*PL]

def benc(x):
    if isinstance(x, int): return b'i%de' % x
    if isinstance(x, bytes): return b'%d:' % len(x) + x
    if isinstance(x, str): return benc(x.encode())
    if isinstance(x, list): return b'l' + b''.join(benc(i) for i in x) + b'e'
    if isinstance(x, dict): return b'd' + b''.join(benc(k) + benc(x[k]) for k in sorted(x)) + b'e'
INFO = {'name': 't', 'piece length': PL,
        'pieces': b''.join(hashlib.sha1(piece(i)).digest() for i in range(NP)),
        'files': [{'length': l, 'path': [n]} for n, l in FILES]}
INFO_HASH = hashlib.sha1(benc(INFO)).digest()
TORRENT = benc({'announce': 'http://127.0.0.1:2710/announce', 'info': INFO})

ok_count = fail_count = 0
def check(cond, what):
    global ok_count, fail_count
    if cond: ok_count += 1; print('  ok:  ', what)
    else: fail_count += 1; print('  FAIL:', what)

# ---------------- трекер ----------------
class Tracker:
    def __init__(self, peers=()):
        self.peers = list(peers); self.log = []
        outer = self
        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.0'
            def log_message(self, *a): pass
            def do_GET(self):
                q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                outer.log.append({k: v[0] for k, v in q.items()})
                compact = b''.join(socket.inet_aton(h) + struct.pack('>H', p) for h, p in outer.peers)
                body = b'd8:intervali1800e5:peers%d:' % len(compact) + compact + b'e'
                self.send_response(200); self.send_header('Content-Length', str(len(body))); self.end_headers()
                self.wfile.write(body)
        self.srv = http.server.ThreadingHTTPServer(('127.0.0.1', 2710), H)
        self.srv.allow_reuse_address = True
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
    def stop(self): self.srv.shutdown(); self.srv.server_close()
    def events(self): return [e.get('event', '') for e in self.log]

# ---------------- проволока ----------------
def recv_exact(s, n):
    b = b''
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c: raise EOFError
        b += c
    return b
def msg(i, payload=b''): return struct.pack('>IB', 1 + len(payload), i) + payload
def read_msg(s, timeout=5):
    s.settimeout(timeout)
    n = struct.unpack('>I', recv_exact(s, 4))[0]
    if n == 0: return ('ka', b'')
    b = recv_exact(s, n)
    return (b[0], b[1:])
def handshake(s):
    s.sendall(b'\x13BitTorrent protocol' + b'\0' * 8 + INFO_HASH + b'-XX0001-abcdefghijkl')
def bits(have):
    v = 0
    for i in have: v |= 0x80 >> i
    return bytes([v])
def req(i, b, l): return msg(6, struct.pack('>III', i, b, l))

# ---------------- окружение ----------------
def setup(workdir, have):
    os.makedirs(workdir + '/dest')
    open(workdir + '/good.torrent', 'wb').write(TORRENT)
    buf = bytearray(40000)
    for i in have: buf[i*PL:(i+1)*PL] = piece(i)
    off = 0
    for n, l in FILES:
        open(f'{workdir}/dest/{n}', 'wb').write(bytes(buf[off:off+l])); off += l
    if have:  # состояние: files_built=1, куски из have -- Done
        st = struct.pack('<?Q', True, NP)
        for i in range(NP):
            total = PL if i < NP - 1 else 40000 - PL * (NP - 1)
            done = i in have
            st += struct.pack('<BQII', 2 if done else 0, 0, total if done else 0, total)
        open(f'{workdir}/{INFO_HASH.hex()}.state', 'wb').write(st)

def start(workdir, extra=()):
    log = open(workdir + '/out.log', 'wb')
    p = subprocess.Popen([BIN, '-t', 'good.torrent', '-f', 'dest', *extra], cwd=workdir,
                         stdout=log, stderr=subprocess.STDOUT)
    return p
def read_log(workdir): return open(workdir + '/out.log', 'rb').read().decode('utf8', 'replace')
def wait_log(workdir, text, t=8):
    end = time.time() + t
    while time.time() < end:
        if text in read_log(workdir): return True
        time.sleep(0.1)
    return False
def stop(p, t=10):
    if p.poll() is None: p.send_signal(signal.SIGINT)
    try: return p.wait(t)
    except subprocess.TimeoutExpired: p.kill(); return None
def files_match(workdir):
    got = b''.join(open(f'{workdir}/dest/{n}', 'rb').read() for n, _ in FILES)
    return got == DATA

# ====================== сценарий 1: входящее, раздача ======================
def scenario_seed_incoming(wd):
    print('SCENARIO 1: раздача входящему пиру')
    setup(wd, {0, 1, 2})
    tr = Tracker(); p = start(wd)
    try:
        check(wait_log(wd, 'Listening for incoming'), 'listener запущен')
        time.sleep(1.0)
        s = socket.create_connection(('127.0.0.1', 6888), timeout=5)
        handshake(s)
        hs = recv_exact(s, 68)
        check(hs[0] == 19 and hs[28:48] == INFO_HASH, 'ответный handshake с нашим info_hash')
        m = read_msg(s)
        check(m[0] == 5 and m[1] == bits({0, 1, 2}), 'первое сообщение после handshake -- bitfield 111')
        # запрос ДО interested/unchoke должен быть проигнорирован
        s.sendall(req(0, 0, 16384))
        s.settimeout(1.0)
        try: got = read_msg(s, 1.0)
        except socket.timeout: got = None
        check(got is None, 'запрос от choke-нутого пира игнорируется')
        s.sendall(msg(2))  # interested
        m = read_msg(s)
        check(m[0] == 1, 'после interested приходит unchoke')
        served = 0
        for (i, b, l) in [(0, 0, 16384), (0, 9990, 20), (2, 0, 7232), (1, 16000, 384)]:
            s.sendall(req(i, b, l))
            m = read_msg(s)
            exp = piece(i)[b:b+l]
            check(m[0] == 7 and struct.unpack('>II', m[1][:8]) == (i, b) and m[1][8:] == exp,
                  f'блок piece={i} begin={b} len={l} отдан верно')
            served += l
        # кривой запрос -> соединение закрывают
        s.sendall(req(9, 0, 16384))
        try: read_msg(s, 3); closed = False
        except (EOFError, ConnectionError): closed = True
        except socket.timeout: closed = False
        check(closed, 'запрос несуществующего куска -> соединение закрыто')
        s.close()
        time.sleep(0.5)
        rc = stop(p)
        check(rc == 0, f'Ctrl+C: корректный выход (код {rc})')
        ev = tr.events()
        check(ev[:1] == ['started'] and ev[-1:] == ['stopped'], f'события трекера {ev}')
        last = tr.log[-1]
        check(int(last.get('uploaded', -1)) == served, f"uploaded={last.get('uploaded')} (ожидали {served})")
        check(int(last.get('left', -1)) == 0, 'left=0 при раздаче')
    finally:
        stop(p, 3); tr.stop()

# ====================== сценарий 2: исходящее, скачивание+отдача, Have ======================
def scenario_outgoing_bidir(wd):
    print('SCENARIO 2: исходящее соединение (качаем и отдаём), рассылка Have')
    setup(wd, {2})
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(('127.0.0.1', 7000)); srv.listen(1)
    tr = Tracker(peers=[('127.0.0.1', 7000)])
    res = {}
    p2_ready = threading.Event()

    def peer1():  # у него куски 0,1; нужен наш кусок 2
        try:
            srv.settimeout(15); c, _ = srv.accept()
            hs = recv_exact(c, 68); res['hs_ok'] = hs[28:48] == INFO_HASH
            handshake(c)
            m = read_msg(c); res['our_bitfield'] = m  # мы имеем кусок 2
            c.sendall(msg(5, bits({0, 1})))
            c.sendall(msg(2))      # мы заинтересованы в его куске 2
            c.sendall(msg(1))      # unchoke
            p2_ready.wait(10)      # ждём второго пира, чтобы проверить Have
            got_unchoke = False; reqs = []; sent_req2 = False; served = set()
            end = time.time() + 20
            while time.time() < end and not (got_unchoke and len(served) == 2 and 'p2_piece' in res):
                try: m = read_msg(c, 2)
                except socket.timeout: continue
                if m[0] == 1 and not got_unchoke:
                    got_unchoke = True
                    c.sendall(req(2, 0, 7232)); sent_req2 = True
                elif m[0] == 6:
                    i, b, l = struct.unpack('>III', m[1])
                    reqs.append((i, b, l))
                    c.sendall(msg(7, struct.pack('>II', i, b) + piece(i)[b:b+l])); served.add(i)
                elif m[0] == 7:
                    i, b = struct.unpack('>II', m[1][:8]); res['p2_piece'] = (i, b, m[1][8:] == piece(2)[b:b+7232])
            res['p1_unchoked'] = got_unchoke; res['p1_requests'] = reqs; res['p1_served'] = served
            c.close()
        except Exception as e:
            res['p1_err'] = repr(e)

    def peer2():  # входящий, ничего не имеет: должен получить Have 0 и Have 1
        try:
            time.sleep(0.5)
            for _ in range(60):
                try: s = socket.create_connection(('127.0.0.1', 6888), timeout=2); break
                except OSError: time.sleep(0.2)
            handshake(s); recv_exact(s, 68)
            m = read_msg(s); res['p2_first'] = m
            p2_ready.set()
            haves = set(); end = time.time() + 20
            while time.time() < end and haves != {0, 1}:
                try: m = read_msg(s, 2)
                except socket.timeout: continue
                if m[0] == 4: haves.add(struct.unpack('>I', m[1])[0])
            res['p2_haves'] = haves; s.close()
        except Exception as e:
            res['p2_err'] = repr(e); p2_ready.set()

    t1 = threading.Thread(target=peer1); t1.start()
    p = start(wd)
    try:
        wait_log(wd, 'Listening for incoming')
        t2 = threading.Thread(target=peer2); t2.start()
        t1.join(25); t2.join(25)
        check('p1_err' not in res, f"peer1 без ошибок {res.get('p1_err','')}")
        check('p2_err' not in res, f"peer2 без ошибок {res.get('p2_err','')}")
        check(res.get('hs_ok') is True, 'исходящий handshake корректен')
        check(res.get('our_bitfield', (None,))[0] == 5 and res['our_bitfield'][1] == bits({2}),
              'исходящее соединение шлёт bitfield первым (кусок 2)')
        check(res.get('p1_unchoked') is True, 'мы unchoke-нули заинтересованного пира (исходящее)')
        check(res.get('p1_served') == {0, 1}, f"скачали куски 0 и 1 от пира: {res.get('p1_served')}")
        check(res.get('p2_piece') == (2, 0, True), f"наш кусок 2 отдан по ИСХОДЯЩЕМУ соединению: {res.get('p2_piece')}")
        check(res.get('p2_first', (None,))[0] == 5 and res['p2_first'][1] == bits({2}), 'второй пир получил bitfield')
        check(res.get('p2_haves') == {0, 1}, f"рассылка Have для новых кусков: {res.get('p2_haves')}")
        time.sleep(1.0)
        check(files_match(wd), 'файлы на диске совпадают с оригиналом')
        check('completed' in tr.events(), f'трекер получил completed {tr.events()}')
        check(p.poll() is None, 'после завершения процесс продолжает раздачу')
        rc = stop(p)
        check(rc == 0, f'Ctrl+C: корректный выход (код {rc})')
        check(tr.events()[-1] == 'stopped', f'последнее событие stopped {tr.events()}')
    finally:
        stop(p, 3); tr.stop(); srv.close()

# ====================== сценарий 3: --no-seed ======================
def scenario_no_seed(wd):
    print('SCENARIO 3: --no-seed завершает программу после скачивания')
    setup(wd, set())
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(('127.0.0.1', 7000)); srv.listen(1)
    tr = Tracker(peers=[('127.0.0.1', 7000)])
    def seed():
        try:
            srv.settimeout(15); c, _ = srv.accept()
            recv_exact(c, 68); handshake(c)
            read_msg(c) if False else None
            c.sendall(msg(5, bits({0, 1, 2}))); c.sendall(msg(1))
            end = time.time() + 20
            while time.time() < end:
                try: m = read_msg(c, 2)
                except socket.timeout: continue
                except EOFError: break
                if m[0] == 6:
                    i, b, l = struct.unpack('>III', m[1])
                    c.sendall(msg(7, struct.pack('>II', i, b) + piece(i)[b:b+l]))
        except Exception as e: pass
    t = threading.Thread(target=seed); t.start()
    p = start(wd, ['--no-seed'])
    try:
        try: rc = p.wait(25)
        except subprocess.TimeoutExpired: rc = None
        check(rc == 0, f'процесс сам завершился после скачивания (код {rc})')
        check(files_match(wd), 'файлы совпадают с оригиналом')
        check('completed' in tr.events(), f'completed отправлен {tr.events()}')
    finally:
        stop(p, 3); tr.stop(); srv.close(); t.join(3)


# ====================== сценарий 4: пир пропал, держа кусок ======================
def scenario_dead_peer(wd):
    print('SCENARIO 4: пир оборвал соединение с занятым куском -- другой пир его подхватывает')
    setup(wd, set())
    sa = socket.socket(); sa.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); sa.bind(('127.0.0.1', 7000)); sa.listen(1)
    sb = socket.socket(); sb.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); sb.bind(('127.0.0.1', 7001)); sb.listen(1)
    tr = Tracker(peers=[('127.0.0.1', 7000), ('127.0.0.1', 7001)])
    res = {}
    def peer_a():   # разблокирует нас сразу, получает первый запрос и рвёт соединение
        try:
            sa.settimeout(15); c, _ = sa.accept(); recv_exact(c, 68); handshake(c)
            c.sendall(msg(5, bits({0, 1, 2}))); c.sendall(msg(1))
            while True:
                m = read_msg(c, 5)
                if m[0] == 6: res['a_got_request'] = time.time(); time.sleep(2.0); c.close(); res['a_closed'] = time.time(); return
        except Exception as e: res['a_err'] = repr(e)
    def peer_b():   # unchoke чуть позже и честно раздаёт
        try:
            sb.settimeout(15); c, _ = sb.accept(); recv_exact(c, 68); handshake(c)
            c.sendall(msg(5, bits({0, 1, 2}))); c.sendall(msg(1))
            served = set(); end = time.time() + 30
            while time.time() < end and len(served) < 3:
                try: m = read_msg(c, 2)
                except socket.timeout: continue
                if m[0] == 6:
                    i, b, l = struct.unpack('>III', m[1]); served.add(i)
                    c.sendall(msg(7, struct.pack('>II', i, b) + piece(i)[b:b+l]))
            res['b_served'] = served; res['b_done'] = time.time()
        except Exception as e: res['b_err'] = repr(e)
    ta = threading.Thread(target=peer_a); tb = threading.Thread(target=peer_b); ta.start(); tb.start()
    p = start(wd, ['--no-seed'])
    try:
        t0 = time.time()
        try: rc = p.wait(40)
        except subprocess.TimeoutExpired: rc = None
        el = time.time() - t0
        check('a_got_request' in res, f"пир A получил запрос и оборвал соединение {res.get('a_err','')}")
        check(rc == 0 and el < 15, f'скачано целиком за {el:.1f} c (код {rc}), без ожидания 60 с таймаута куска')
        check(res.get('b_served') == {0, 1, 2}, f"пир B раздал все куски {res.get('b_served')} {res.get('b_err','')}")
        check(files_match(wd), 'файлы совпадают с оригиналом')
        lg = read_log(wd)
        check('End of file' in lg or 'asio error' in lg, 'обрыв соединения замечен сразу (а не по таймауту 180 с)')
        if 'a_closed' in res and 'b_done' in res:
            check(res['b_done'] - res['a_closed'] < 8, f"кусок подхвачен простаивавшим пиром через {res['b_done']-res['a_closed']:.1f} c после обрыва")
    finally:
        stop(p, 3); tr.stop(); sa.close(); sb.close(); ta.join(2); tb.join(2)

if __name__ == '__main__':
    which = sys.argv[1:] or ['1', '2', '3', '4']
    with TemporaryDirectory(prefix='bittorrent-itest-') as tmp:
        for w in which:
            {'1': scenario_seed_incoming, '2': scenario_outgoing_bidir, '3': scenario_no_seed, '4': scenario_dead_peer}[w](os.path.join(tmp, 'w' + w))
            time.sleep(1.0)
    print(f'\nRESULT: {ok_count} ok, {fail_count} failed')
    sys.exit(1 if fail_count else 0)
