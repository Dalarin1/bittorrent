#include "torrent.hpp"
#include <iostream>
#define CHECK(c) do { if(!(c)) { std::cout << "FAIL: " #c "\n"; fails++; } else std::cout << "ok:   " #c "\n"; } while(0)
int main() {
    int fails = 0;
    fs::create_directory("dest");
    {
        Torrent t("good.torrent");
        TorrentState ts(t, "dest");
        std::cout << "pieces=" << ts.pieces.size() << " torfiles=" << ts.torfiles.size() << "\n";
        CHECK(ts.torfiles.size() == 2);               // пустой файл не в set -> b.bin не потерян
        CHECK(fs::exists("dest/empty.txt") && fs::file_size("dest/empty.txt") == 0);
        CHECK(fs::file_size("dest/b.bin") == 30000);
        // состояние: 0 готов, 1 качается (с частичным буфером), 2 пуст
        ts.pieces[0].state = PieceStatus::State::Done; ts.pieces[0].downloaded = ts.pieces[0].total_size;
        ts.pieces[1].state = PieceStatus::State::Downloading; ts.pieces[1].buffer.assign(5000, 0xAB); ts.pieces[1].downloaded = 5000;
        CHECK(ts.try_save(fs::path("x.state"), {}));
        CHECK(!fs::exists("x.state.tmp"));
    }
    {
        Torrent t("good.torrent");
        TorrentState ts(t, "dest");
        // подсунем другой размер, чтобы убедиться что load перезаписывает
        CHECK(ts.try_load(fs::path("x.state")));
        CHECK(ts.pieces[0].state == PieceStatus::State::Done && ts.pieces[0].downloaded == ts.pieces[0].total_size);
        CHECK(ts.pieces[1].state == PieceStatus::State::Missing && ts.pieces[1].downloaded == 0);
        CHECK(ts.pieces[2].state == PieceStatus::State::Missing);
        CHECK(ts.pieces[2].total_size == 40000 - 2 * 16384);
        // битый файл: обрезаем
        fs::resize_file("x.state", fs::file_size("x.state") - 7);
        CHECK(!ts.try_load(fs::path("x.state")));
        CHECK(ts.pieces[0].state == PieceStatus::State::Done);   // при неудаче состояние не испорчено
        // состояние от другого торрента (другое число кусков)
        { std::ofstream f("y.state", std::ios::binary); bool b=true; size_t n=999; f.write(reinterpret_cast<const char *>(&b), sizeof b); f.write(reinterpret_cast<const char *>(&n), sizeof n); }
        CHECK(!ts.try_load(fs::path("y.state")));
    }
    try { Torrent t("evil.torrent"); TorrentState ts(t, "dest"); std::cout << "FAIL: evil torrent accepted\n"; fails++; }
    catch (const std::exception &e) { std::cout << "ok:   evil path rejected: " << e.what() << "\n"; }
    CHECK(!fs::exists("evil.bin") && !fs::exists("dest/../evil.bin"));
    std::cout << (fails ? "FAILURES: " : "ALL OK ") << fails << "\n";
    return fails;
}
