#include "torrent.hpp"
#include <csignal>
#include <iostream>
#ifndef _WIN32
#include <sys/resource.h>
#endif

namespace {

void check(bool condition, const char *description) {
    if (!condition)
        throw std::runtime_error(description);
}

fs::path find_state(const Torrent &torrent, const fs::path &exclude = {}) {
    for (const auto &entry : fs::directory_iterator(fs::current_path())) {
        const auto name = entry.path().filename().string();
        if (entry.path() != exclude && name.starts_with(torrent.info_hash + ".") && name.ends_with(".state"))
            return entry.path();
    }
    throw std::runtime_error("No scoped state file");
}

#ifndef _WIN32
std::string read_bytes(const fs::path &path) {
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), {}};
}

void check_failed_save(const TorrentState &state, const fs::path &path) {
    const auto previous = read_bytes(path);
    rlimit original{};
    check(getrlimit(RLIMIT_FSIZE, &original) == 0, "read file size limit");
    auto limited = original;
    limited.rlim_cur = 1;
    const auto handler = std::signal(SIGXFSZ, SIG_IGN);
    check(handler != SIG_ERR, "ignore SIGXFSZ for the test");
    check(setrlimit(RLIMIT_FSIZE, &limited) == 0, "limit temp output size");
    const bool saved = state.try_save();
    check(setrlimit(RLIMIT_FSIZE, &original) == 0, "restore file size limit");
    std::signal(SIGXFSZ, handler);
    check(!saved && read_bytes(path) == previous, "failed save preserves existing state");
    for (const auto &entry : fs::directory_iterator(fs::current_path()))
        check(entry.path().extension() != ".tmp", "failed state write cleans its temporary file");
}

#endif

} // namespace

int main() {
    try {
        Torrent t("good.torrent");
        std::vector<uint8_t> expected(40000, 3);
        std::fill_n(expected.begin(), 10000, 1);
        {
            TorrentState ts(t, "dest");
            check(ts.torfiles.size() == 2, "empty file must not shadow the next byte range");
            check(fs::file_size("dest/t/empty.txt") == 0, "empty file");
            check(ts.write_range(0, expected.data(), expected.size()), "write test data");
            ts.pieces[0].state = PieceStatus::State::Done;
            ts.pieces[1].state = PieceStatus::State::Downloading;
            check(ts.try_save(), "save state");
        }

        const auto state = find_state(t);
        const auto full = fs::file_size(state);
        {
            TorrentState ts(t, "dest/.");
            check(ts.is_done(), "find verified pieces that were absent from the saved bitmap");
#ifndef _WIN32
            check_failed_save(ts, state);
#endif
            check(ts.try_save(), "atomically replace state");
            const uint8_t bad = 0xff;
            check(ts.write_range(16384, &bad, 1), "damage one stored piece");
        }
        {
            TorrentState ts(t, "dest");
            check(ts.pieces[0].state == PieceStatus::State::Done, "first piece is intact");
            check(ts.pieces[1].state == PieceStatus::State::Missing, "saved piece fails hash check");
            check(ts.pieces[2].state == PieceStatus::State::Done, "last piece is intact");
        }

        fs::resize_file("dest/t/b.bin", 10000);
        {
            TorrentState ts(t, "dest");
            check(ts.downloaded() == 16384, "reuse only complete bytes of a truncated file");
            check(fs::file_size("dest/t/b.bin") == 30000, "extend short file for download");
        }
        fs::remove("dest/t/b.bin");
        {
            TorrentState ts(t, "dest");
            check(ts.downloaded() == 0, "missing file invalidates all overlapping pieces");
            check(fs::file_size("dest/t/b.bin") == 30000, "recreate missing file");
            check(ts.write_range(0, expected.data(), expected.size()), "restore test data");
        }

        fs::resize_file(state, full / 2);
        {
            TorrentState ts(t, "dest", {.reuse_existing = true});
            check(ts.is_done(), "rebuild progress despite a corrupt state");
        }
        fs::remove(state);
        {
            TorrentState ts(t, "dest", {.reuse_existing = true});
            check(ts.is_done(), "restore progress without a state file");
            check(ts.try_save(), "save reconstructed progress");
        }

        fs::rename("dest", "moved");
        bool needs_consent = false;
        try {
            TorrentState ts(t, "moved");
        } catch (const std::exception &error) {
            needs_consent = std::string_view(error.what()).find("--reuse-files") != std::string_view::npos;
        }
        check(needs_consent, "old layout state must not authorize reusing another directory");
        {
            TorrentState ts(t, "moved", {.reuse_existing = true});
            check(ts.is_done(), "verify moved files after explicit reuse");
            check(ts.try_save(), "save progress scoped to moved directory");
        }
        const auto moved_state = find_state(t, state);
        fs::copy_file(state, moved_state, fs::copy_options::overwrite_existing);
        needs_consent = false;
        try {
            TorrentState ts(t, "moved");
        } catch (const std::exception &error) {
            needs_consent = std::string_view(error.what()).find("--reuse-files") != std::string_view::npos;
        }
        check(needs_consent, "renamed state is rejected when its embedded layout differs");

        bool rejected = false;
        try {
            Torrent invalid("evil.torrent");
        } catch (const std::exception &) {
            rejected = true;
        }
        check(rejected && !fs::exists("evil.bin"), "reject unsafe path");
        std::cout << "verified state versioning, recheck, damage, missing and moved files\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
