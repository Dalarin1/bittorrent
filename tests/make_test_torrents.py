# Делает good.torrent (multi-file с пустым файлом посередине) и evil.torrent (путь с "..")
import hashlib
def b(x):
    if isinstance(x,int): return b'i%de'%x
    if isinstance(x,bytes): return b'%d:'%len(x)+x
    if isinstance(x,str): return b(x.encode())
    if isinstance(x,list): return b'l'+b''.join(b(i) for i in x)+b'e'
    if isinstance(x,dict): return b'd'+b''.join(b(k)+b(x[k]) for k in sorted(x))+b'e'
def make(files, path):
    data=b''.join(bytes([i+1])*l for i,(l,_) in enumerate(files)); PL=16384
    pieces=b''.join(hashlib.sha1(data[i:i+PL]).digest() for i in range(0,len(data),PL))
    info={'name':'t','piece length':PL,'pieces':pieces,'files':[{'length':l,'path':p} for l,p in files]}
    open(path,'wb').write(b({'announce':'http://localhost:2710/announce','info':info}))
make([(10000,['a.bin']),(0,['empty.txt']),(30000,['b.bin'])],'good.torrent')
make([(100,['..','evil.bin'])],'evil.torrent')
