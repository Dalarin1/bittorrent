#include "torrent.hpp"
#include "disk.hpp"
#include <limits>
#include <random>

namespace {

struct OutputFile {
    fs::path path;
    uint64_t size;
    bool exists = false;
    uint64_t existing_size = 0;
};

struct OutputPathLess {
    bool operator()(const fs::path &left, const fs::path &right) const {
#ifdef _WIN32
        if (const int order = CompareStringOrdinal(left.c_str(), -1, right.c_str(), -1, TRUE))
            return order == CSTR_LESS_THAN;
#endif
        return left < right;
    }
};

void inspect_layout(std::vector<OutputFile> &layout, bool resume, bool reuse) {
    std::set<fs::path, OutputPathLess> files;
    std::set<fs::path, OutputPathLess> directories;
    for (auto &entry : layout) {
        if (directories.contains(entry.path) || !files.insert(entry.path).second)
            throw std::runtime_error("Conflicting output file paths: " + entry.path.string());
        auto parent = entry.path.parent_path();
        if (!directories.contains(parent))
            storage::check_directory_chain(parent);
        while (parent != parent.root_path()) {
            if (files.contains(parent))
                throw std::runtime_error("Output path is both file and directory: " + parent.string());
            if (!directories.insert(parent).second)
                break;
            parent = parent.parent_path();
        }

        std::error_code error;
        const auto status = fs::symlink_status(entry.path, error);
        if (error && error != std::errc::no_such_file_or_directory)
            throw fs::filesystem_error("Cannot inspect output file", entry.path, error);
        entry.exists = fs::exists(status);
        if (!entry.exists)
            continue;
        if (!fs::is_regular_file(status) || fs::hard_link_count(entry.path) != 1)
            throw std::runtime_error("Output target is not a plain file: " + entry.path.string());
        if (!resume && !reuse)
            throw std::runtime_error("Output file already exists; use --reuse-files to reuse it: " +
                                     entry.path.string());
        entry.existing_size = fs::file_size(entry.path);
        if (entry.existing_size > entry.size)
            throw std::runtime_error("Existing output file has the wrong size: " + entry.path.string());
    }
}

} // namespace

void TorrentState::init_torfiles(const fs::path &where, StorageOptions options, bool resume) {
    auto root = fs::absolute(where).lexically_normal();
    std::vector<OutputFile> layout;
    if (torrent.info.files.empty()) {
        layout.push_back({root / storage::path_from_utf8(torrent.info.name), torrent.info.length});
    } else {
        if (!options.legacy_layout)
            root /= storage::path_from_utf8(torrent.info.name);
        layout.reserve(torrent.info.files.size());
        for (const auto &file : torrent.info.files) {
            auto path = root;
            for (const auto &component : file.path)
                path /= storage::path_from_utf8(component);
            layout.push_back({std::move(path), file.length});
        }
    }

    inspect_layout(layout, resume, options.reuse_existing);

    decltype(torfiles) opened;
    uint64_t offset = 0;
    for (const auto &entry : layout) {
        auto descriptor = SFile::open(entry.path, entry.exists ? entry.existing_size : entry.size,
                                      entry.exists);
        if (entry.exists && entry.existing_size < entry.size && !descriptor.resize(entry.size))
            throw std::runtime_error("Cannot extend short output file: " + entry.path.string());
        // Empty files share the next file's offset and have no byte range.
        if (entry.size != 0) {
            auto file = std::make_unique<TorFile>();
            file->descriptor = std::move(descriptor);
            file->path = entry.path;
            file->global_offset = offset;
            file->size = entry.size;
            file->existing_size = entry.existing_size;
            opened.emplace(std::move(file));
        }
        offset += entry.size;
    }
    torfiles.swap(opened);
    files_built = true;
}

namespace {

constexpr std::string_view STATE_MAGIC = "BTSTATE1\n";

std::optional<std::vector<bool>> read_legacy_state(std::istream &file,
                                                   const std::deque<PieceStatus> &pieces) {
    // Older releases stored native size_t and little/native-endian integers.
    // Read the flag and enum as bytes to avoid constructing invalid values.
    char built = 0;
    size_t count = 0;
    if (!file.get(built) || built != 1 ||
        !file.read(reinterpret_cast<char *>(&count), sizeof(count)) || count != pieces.size())
        return std::nullopt;

    std::vector<bool> hint(count);
    for (size_t i = 0; i < count; ++i) {
        char status = 0;
        size_t buffered = 0;
        uint32_t downloaded = 0, total = 0;
        if (!file.get(status) || static_cast<unsigned char>(status) > 3 ||
            !file.read(reinterpret_cast<char *>(&buffered), sizeof(buffered)) ||
            buffered > pieces[i].total_size ||
            !file.seekg(static_cast<std::streamoff>(buffered), std::ios::cur) ||
            !file.read(reinterpret_cast<char *>(&downloaded), sizeof(downloaded)) ||
            !file.read(reinterpret_cast<char *>(&total), sizeof(total)) ||
            total != pieces[i].total_size || downloaded > total)
            return std::nullopt;
        hint[i] = status == static_cast<char>(PieceStatus::State::Done) && downloaded == total;
    }
    if (file.peek() != std::char_traits<char>::eof() || file.bad())
        return std::nullopt;
    return hint;
}

} // namespace

std::optional<std::vector<bool>> TorrentState::read_state_hint(const fs::path &path, bool legacy) const {
    try {
        std::error_code error;
        const auto status = fs::symlink_status(path, error);
        if (error == std::errc::no_such_file_or_directory || status.type() == fs::file_type::not_found)
            return std::nullopt;
        if (error || !fs::is_regular_file(status))
            throw std::runtime_error("State is not a readable regular file");
        std::ifstream file(path, std::ios::binary);
        if (!file)
            throw std::runtime_error("Cannot open state file");
        if (legacy) {
            if (auto hint = read_legacy_state(file, pieces))
                return hint;
            throw std::runtime_error("Invalid legacy state");
        }

        std::array<char, STATE_MAGIC.size()> header{};
        if (!file.read(header.data(), header.size()) ||
            std::string_view(header.data(), header.size()) != STATE_MAGIC)
            throw std::runtime_error("Unsupported state version");

        const auto value = read_bencode(file);
        const auto &state = value.get_dict();
        const auto &bitmap = state.at("pieces").get_str();
        if (state.at("info_hash").get_str() != torrent.info_hash ||
            state.at("layout").get_str() != layout_id ||
            state.at("count").get_int() != static_cast<int64_t>(pieces.size()) ||
            bitmap.size() != (pieces.size() + 7) / 8)
            throw std::runtime_error("State does not match the torrent and output layout");

        std::vector<bool> hint(pieces.size());
        for (size_t i = 0; i < hint.size(); ++i)
            hint[i] = (static_cast<unsigned char>(bitmap[i / 8]) & (0x80 >> (i % 8))) != 0;
        return hint;
    } catch (const std::exception &error) {
        spdlog::warn("Ignoring state: {}", error.what());
        return std::nullopt;
    }
}

bool TorrentState::try_save() const {
    return files_built && write_state(snapshot_state());
}

asio::awaitable<bool> TorrentState::save_async() {
    if (!files_built)
        co_return false;
    const auto data = snapshot_state();
    co_return co_await run_disk(disk, [&] { return write_state(data); });
}

std::string TorrentState::snapshot_state() const {
    std::string bitmap((pieces.size() + 7) / 8, '\0');
    for (size_t i = 0; i < pieces.size(); ++i) {
        if (pieces[i].state == PieceStatus::State::Done)
            bitmap[i / 8] |= static_cast<char>(0x80 >> (i % 8));
    }
    std::string data(STATE_MAGIC);
    data += bencode_dict({
        {"count", bencode_int(static_cast<uint64_t>(pieces.size()))},
        {"info_hash", bencode_string(torrent.info_hash)},
        {"layout", bencode_string(layout_id)},
        {"pieces", bencode_string(bitmap)},
    });

    return data;
}

bool TorrentState::write_state(std::string_view data) const {
    auto temp = state_path;
    temp += "." + std::to_string(std::random_device{}()) + ".tmp";
    bool created = false;
    try {
        {
            auto file = SFile::open(temp, 0, false);
            created = true;
            if (!file.write(data.data(), data.size(), 0) || !file.sync())
                throw std::runtime_error("Cannot write or sync temporary state");
        }
        fs::rename(temp, state_path);
        return true;
    } catch (const std::exception &error) {
        if (created) {
            std::error_code remove_error;
            fs::remove(temp, remove_error);
        }
        spdlog::error("Cannot save state: {}", error.what());
        return false;
    }
}

void TorrentState::check_existing_pieces(const std::optional<std::vector<bool>> &hint) {
    if (std::none_of(torfiles.begin(), torfiles.end(), [](const auto &file) {
            return file->existing_size != 0;
        }))
        return;

    std::vector<uint8_t> data;
    size_t verified = 0, invalidated = 0;
    for (size_t i = 0; i < pieces.size(); ++i) {
        auto &piece = pieces[i];
        data.resize(piece.total_size);
        const auto offset = static_cast<uint64_t>(i) * torrent.info.piece_length;
        if (read_range(offset, data.data(), data.size(), true) && sha1(data) == torrent.info.pieces[i]) {
            piece.state = PieceStatus::State::Done;
            piece.downloaded = piece.total_size;
            ++verified;
        } else if (hint && (*hint)[i]) {
            ++invalidated;
        }
    }
    spdlog::info("Verified {} of {} pieces on disk ({} saved pieces did not match)",
                 verified, pieces.size(), invalidated);
}

// --- get_piece_by_index
bool TorrentState::read_range(uint64_t offset, uint8_t *out, size_t len) const {
    return read_range(offset, out, len, false);
}

bool TorrentState::read_range(uint64_t offset, uint8_t *out, size_t len, bool existing_only) const {
    if (offset > torrent.total_length || len > torrent.total_length - offset)
        return false;
    if (len == 0)
        return true;
    // первый файл с global_offset > offset, нам нужен предыдущий
    auto it = torfiles.upper_bound(offset);
    if (it == torfiles.begin())
        return false;
    --it;
    while (len > 0) {
        if (it == torfiles.end())
            return false;
        TorFile &tf = **it;
        if (offset < tf.global_offset || offset >= tf.global_offset + tf.size)
            return false; // дыра в раскладке (не должно быть)
        const uint64_t file_off = offset - tf.global_offset;
        const size_t n = static_cast<size_t>(std::min<uint64_t>(len, tf.size - file_off));
        if (existing_only && (file_off >= tf.existing_size || n > tf.existing_size - file_off))
            return false;
        if (!tf.descriptor.read(reinterpret_cast<char *>(out), n, file_off))
            return false;
        offset += n;
        out += n;
        len -= n;
        ++it;
    }
    return true;
}

bool TorrentState::write_range(uint64_t offset, const uint8_t *data, size_t len) {
    if (offset > torrent.total_length || len > torrent.total_length - offset)
        return false;
    if (len == 0)
        return true;
    auto it = torfiles.upper_bound(offset);
    if (it == torfiles.begin())
        return false;
    --it;
    while (len > 0) {
        if (it == torfiles.end())
            return false;
        TorFile &tf = **it;
        if (offset < tf.global_offset || offset >= tf.global_offset + tf.size)
            return false;
        const uint64_t file_off = offset - tf.global_offset;
        const size_t n = static_cast<size_t>(std::min<uint64_t>(len, tf.size - file_off));
        if (!tf.descriptor.write(reinterpret_cast<const char *>(data), n, file_off))
            return false;
        offset += n;
        data += n;
        len -= n;
        ++it;
    }
    return true;
}

bool TorrentState::read_block(size_t piece_index, uint32_t begin, uint32_t length,
                              std::vector<uint8_t> &out) const {
    if (piece_index >= pieces.size())
        return false;
    if (static_cast<uint64_t>(begin) + length > pieces[piece_index].total_size)
        return false;
    out.resize(length);
    const uint64_t off =
        static_cast<uint64_t>(piece_index) * torrent.info.piece_length + begin;
    return read_range(off, out.data(), length);
}

std::vector<uint8_t> TorrentState::get_piece_by_index(size_t index) const {
    std::vector<uint8_t> buffer;
    read_block(index, 0, pieces[index].total_size, buffer);
    return buffer;
}
