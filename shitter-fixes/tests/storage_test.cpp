#include "torrent.hpp"
#include <iostream>
#define CHECK(c) do { if(!(c)) { std::cout << "FAIL: " #c "\n"; fails++; } else std::cout << "ok:   " #c "\n"; } while(0)
static std::string slurp(const char* p){ std::ifstream f(p, std::ios::binary); return {std::istreambuf_iterator<char>(f), {}}; }
int main() {
    int fails = 0;
    fs::create_directories("dest");
    Torrent t("good.torrent");
    TorrentState ts(t, "dest");   // a.bin=10000, empty.txt=0, b.bin=30000
    std::vector<uint8_t> data(20); for (int i = 0; i < 20; i++) data[i] = 100 + i;
    CHECK(ts.write_range(9990, data.data(), 20));            // 10 байт в a.bin, 10 байт в b.bin
    std::vector<uint8_t> back(20);
    CHECK(ts.read_range(9990, back.data(), 20) && back == data);
    std::string a = slurp("dest/a.bin"), b = slurp("dest/b.bin");
    CHECK(a.size() == 10000 && b.size() == 30000);
    CHECK((uint8_t)a[9990] == 100 && (uint8_t)a[9999] == 109);   // хвост a.bin
    CHECK((uint8_t)b[0] == 110 && (uint8_t)b[9] == 119);          // начало b.bin
    // блок внутри куска 0 через границу файлов: piece 0 = байты 0..16383
    std::vector<uint8_t> blk;
    CHECK(ts.read_block(0, 9990, 20, blk) && blk == data);
    // последний кусок: 40000 - 2*16384 = 7232 байта
    CHECK(ts.read_block(2, 0, 7232, blk) && blk.size() == 7232);
    CHECK(!ts.read_block(2, 0, 7233, blk));                  // за границей куска
    CHECK(!ts.read_block(3, 0, 1, blk));                     // нет такого куска
    CHECK(!ts.read_range(39990, back.data(), 20));           // за концом торрента
    CHECK(ts.get_piece_by_index(2).size() == 7232);
    std::cout << (fails ? "FAILURES: " : "ALL OK ") << fails << "\n"; return fails;
}
