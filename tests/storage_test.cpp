#include "torrent.hpp"
#include <csignal>
#include <iostream>
#ifdef _WIN32
#include <winioctl.h>
#else
#include <sys/resource.h>
#endif
#define CHECK(c) do { if(!(c)) { std::cout << "FAIL: " #c "\n"; fails++; } else std::cout << "ok:   " #c "\n"; } while(0)
static std::string slurp(const char* p){ std::ifstream f(p, std::ios::binary); return {std::istreambuf_iterator<char>(f), {}}; }
int main() {
    int fails = 0;
    fs::create_directories("dest");
    Torrent t("good.torrent");
    TorrentState ts(t, "dest");   // a.bin=10000, empty.txt=0, b.bin=30000
    bool locked = false;
    try {
        TorrentState second(t, "dest", {.reuse_existing = true});
    } catch (const fs::filesystem_error &e) {
#ifdef _WIN32
        locked = e.code().value() == ERROR_SHARING_VIOLATION;
#else
        locked = e.code() == std::errc::resource_unavailable_try_again;
#endif
    }
    CHECK(locked);
    std::vector<uint8_t> data(20); for (int i = 0; i < 20; i++) data[i] = 100 + i;
    CHECK(ts.write_range(9990, data.data(), 20));            // 10 байт в a.bin, 10 байт в b.bin
    std::vector<uint8_t> back(20);
    CHECK(ts.read_range(9990, back.data(), 20) && back == data);
    std::string a = slurp("dest/t/a.bin"), b = slurp("dest/t/b.bin");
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
    CHECK(!ts.write_range(39990, data.data(), data.size()));
    CHECK(slurp("dest/t/b.bin") == b);

#ifndef _WIN32
    // Force pwrite to write only the first half, then return EFBIG.
    rlimit original{};
    if (getrlimit(RLIMIT_FSIZE, &original) != 0)
        throw std::runtime_error("getrlimit failed");
    const auto old_signal = std::signal(SIGXFSZ, SIG_IGN);
    rlimit limited = original;
    limited.rlim_cur = 10;
    if (old_signal == SIG_ERR || setrlimit(RLIMIT_FSIZE, &limited) != 0)
        throw std::runtime_error("Cannot limit output size");
    CHECK(!ts.write_range(5, data.data(), 10));
    CHECK(setrlimit(RLIMIT_FSIZE, &original) == 0);
    std::signal(SIGXFSZ, old_signal);
    CHECK(fs::file_size("dest/t/a.bin") == 10000);
    CHECK(static_cast<uint8_t>(slurp("dest/t/a.bin")[9]) == 104);
    CHECK(slurp("dest/t/a.bin")[10] == a[10]);

    // External truncation must be reported as a short read, not success.
    fs::resize_file("dest/t/b.bin", 1);
    CHECK(!ts.read_range(10000, back.data(), back.size()));
#endif
    // Reserve without allocating buffers, then verify both release paths.
    for (auto &piece : ts.pieces)
        piece.total_size = 64 * 1024 * 1024;
    int first_owner = 0, second_owner = 0;
    CHECK(ts.claim_next_missing_piece({true, true, true}, &first_owner) == 0);
    CHECK(ts.claim_next_missing_piece({true, true, true}, &second_owner) == 1);
    CHECK(ts.claim_next_missing_piece({true, true, true}, &first_owner) == -1);
    ts.pieces[0].state = PieceStatus::State::Done;
    ts.release_piece(0, &first_owner);
    CHECK(ts.claim_next_missing_piece({true, true, true}, &first_owner) == 2);
    ts.release_piece(1, &second_owner);
    ts.release_piece(2, &first_owner);
    CHECK(ts.reserved_piece_bytes == 0);
    // A sparse file exercises offsets above 4 GiB without allocating 4 GiB of data.
    constexpr uint64_t large_offset = (uint64_t{1} << 32) + 37;
    Torrent large("large.torrent");
    {
        const auto directory = fs::path(u8"сохранение");
#ifdef _WIN32
        fs::create_directory(directory);
        {
            const auto filename = directory / fs::path(u8"данные.bin");
            storage::FileHandle file(CreateFileW(filename.c_str(), GENERIC_WRITE, 0, nullptr,
                                                CREATE_NEW, FILE_ATTRIBUTE_NORMAL, nullptr));
            DWORD returned = 0;
            if (file.get() == INVALID_HANDLE_VALUE ||
                !DeviceIoControl(file.get(), FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, &returned, nullptr))
                throw std::runtime_error("Cannot create sparse test file");
        }
#endif
        TorrentState large_state(large, directory, {.reuse_existing = true});
        CHECK(fs::file_size(fs::path(u8"сохранение") / fs::path(u8"данные.bin")) == large.info.length);
        CHECK(large_state.write_range(large_offset, data.data(), data.size()));
        CHECK(large_state.read_range(large_offset, back.data(), back.size()) && back == data);
        CHECK(large_state.read_range(37, back.data(), back.size()) &&
              back == std::vector<uint8_t>(data.size(), 0));
    }
    std::cout << (fails ? "FAILURES: " : "ALL OK ") << fails << "\n"; return fails;
}
