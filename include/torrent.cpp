#include "torrent.hpp"
#include "wire.hpp"
#include "disk.hpp"
#include "protocol.hpp"
#include <limits>
#include <optional>
#include <random>
#include <string_view>
#include "spdlog/spdlog.h"
#include "defer.hpp"
#undef min

// ─── Peer ────────────────────────────────────────────────────────────────────

std::string Peer::ip_str() const {
    return endpoint().address().to_string();
}
std::string Peer::port_str() const { return std::to_string(port); }
std::string Peer::str() const {
    return ipv6 ? "[" + ip_str() + "]:" + port_str() : ip_str() + ":" + port_str();
}

std::vector<Peer> parse_peers(const std::string &peers_binary, bool ipv6) {
    std::vector<Peer> peers;
    const size_t width = ipv6 ? 16 : 4;
    for (size_t i = 0; i + width + 2 <= peers_binary.size(); i += width + 2) {
        const auto *data = reinterpret_cast<const uint8_t *>(peers_binary.data() + i);
        const auto port = static_cast<uint16_t>((uint16_t(data[width]) << 8) | data[width + 1]);
        if (ipv6) {
            asio::ip::address_v6::bytes_type bytes{};
            std::copy_n(data, width, bytes.begin());
            peers.push_back(Peer::from_endpoint({asio::ip::address_v6(bytes), port}));
        } else {
            asio::ip::address_v4::bytes_type bytes{};
            std::copy_n(data, width, bytes.begin());
            peers.push_back(Peer::from_endpoint({asio::ip::address_v4(bytes), port}));
        }
    }
    return peers;
}

// ─── TorrentState ────────────────────────────────────────────────────────────

TorrentState::TorrentState(const Torrent &t, fs::path dest_folder, StorageOptions options)
    : torrent(t), piece_orderer(t.info.pieces.size()) {
    pieces.resize(t.info.pieces.size());
    availability.resize(pieces.size());

    client_id = "-BT0100-";
    std::random_device random;
    for (int i = 0; i < 12; ++i)
        client_id += "0123456789abcdef"[random() & 15];
    for (size_t i = 0; i < pieces.size(); i++) {
        bool is_last = (i == pieces.size() - 1);
        pieces[i].total_size =
            is_last ? t.total_length % t.info.piece_length : t.info.piece_length;
        if (is_last && pieces[i].total_size == 0)
            pieces[i].total_size = t.info.piece_length;
        pieces[i].state = PieceStatus::State::Missing;
    }

    auto destination = fs::absolute(dest_folder).lexically_normal();
    if (destination.filename().empty() && destination != destination.root_path())
        destination = destination.parent_path();
    const auto path_bytes = destination.generic_u8string();
    const bool legacy_layout = options.legacy_layout && !t.info.files.empty();
    std::string layout_key = legacy_layout ? "legacy\n" : "standard\n";
    layout_key.append(reinterpret_cast<const char *>(path_bytes.data()), path_bytes.size());
    layout_id = sha1_hex(layout_key);
    const auto state_directory = options.state_directory.empty()
        ? fs::current_path() : fs::absolute(options.state_directory).lexically_normal();
    state_path = state_directory / (t.info_hash + "." + layout_id + ".state");

    auto hint = read_state_hint(state_path, false);
    if (!hint && !fs::exists(state_path)) {
        hint = read_state_hint(fs::current_path() / (t.info_hash + ".state"), true);
        if (hint && !legacy_layout && !options.reuse_existing && !t.info.files.empty()) {
            const auto any_files_at = [&](const fs::path &root) {
                return std::any_of(t.info.files.begin(), t.info.files.end(),
                    [&](const Torrent::file &file) {
                        auto path = root;
                        for (const auto &component : file.path)
                            path /= component;
                        return fs::exists(path);
                    });
            };
            if (!any_files_at(destination / t.info.name) && any_files_at(destination))
                throw std::runtime_error("Legacy output files found; use --legacy-layout to resume");
        }
    }
    init_torfiles(destination, options, hint.has_value());
    check_existing_pieces(hint);

    spdlog::debug("TorrentState initialized: {} pieces, total {} bytes", pieces.size(),
                  t.total_length);
}

// Ищет следующий Missing кусок который есть у пира
int TorrentState::next_missing_piece(const std::vector<bool> &peer_bitfield) const {
    for (size_t i = 0; i < pieces.size(); i++) {
        if (pieces[i].state == PieceStatus::State::Missing && i < peer_bitfield.size() &&
            peer_bitfield[i]) {
            spdlog::debug("Thread {} requesting piece {}",
                          std::hash<std::thread::id>{}(std::this_thread::get_id()), i);
            return (int)i;
        }
    }
    if (!is_done()) {
        spdlog::error("Torrent state is not done, but next_missing_piece returned -1");
    }
    return -1;
}

int TorrentState::claim_next_missing_piece(const std::vector<bool> &peer_bitfield,
                                           const void *owner) {
    // порядок блокировок везде один: pieces_mutex -> pieces[i].mut
    std::lock_guard<std::mutex> all(pieces_mutex);
    const size_t n = std::min(pieces.size(), peer_bitfield.size());
    size_t chosen = n;
    for (size_t i = 0; i < n; ++i) {
        if (peer_bitfield[i] && pieces[i].state == PieceStatus::State::Missing &&
            pieces[i].total_size <= PIECE_BUFFER_BUDGET - reserved_piece_bytes &&
            (chosen == n || availability[i] < availability[chosen]))
            chosen = i;
    }
    if (chosen != n) {
        auto &piece = pieces[chosen];
        piece.received_blocks.assign((piece.total_size + wire::BLOCK_SIZE - 1) / wire::BLOCK_SIZE, false);
        reserved_piece_bytes += piece.total_size;
        piece.state = PieceStatus::State::Downloading;
        piece.owner = owner;
        piece.downloaded = 0;
        return static_cast<int>(chosen);
    }

    // Duplicate at most one owner per piece, and only for the final small tail.
    size_t remaining = 0;
    for (const auto &piece : pieces) {
        if (piece.state == PieceStatus::State::Missing)
            return -1;
        if (piece.state == PieceStatus::State::Downloading) {
            remaining += (piece.total_size - piece.downloaded + wire::BLOCK_SIZE - 1) / wire::BLOCK_SIZE;
            if (remaining > 8)
                return -1;
        }
    }
    for (size_t i = 0; i < n; ++i) {
        auto &piece = pieces[i];
        if (peer_bitfield[i] && piece.state == PieceStatus::State::Downloading &&
            piece.owner != owner && !piece.duplicate_owner) {
            piece.duplicate_owner = owner;
            return static_cast<int>(i);
        }
    }
    return -1;
}

void TorrentState::release_piece(size_t index, const void *owner) {
    if (index >= pieces.size())
        return;
    auto &piece = pieces[index];
    std::lock_guard<std::mutex> lock(piece.mut);
    if (piece.duplicate_owner == owner) {
        piece.duplicate_owner = nullptr;
        return;
    }
    if (piece.owner != owner)
        return;
    if (piece.duplicate_owner) {
        piece.owner = std::exchange(piece.duplicate_owner, nullptr);
        return;
    }
    reserved_piece_bytes -= piece.total_size;
    piece.owner = nullptr;
    piece.received_blocks.clear();
    if (piece.state != PieceStatus::State::Done) {
        piece.state = PieceStatus::State::Missing;
        std::vector<uint8_t>().swap(piece.buffer);
        piece.downloaded = 0;
    }
}

// Оставляем старую версию для совместимости
int TorrentState::next_missing_piece() const {
    for (size_t i = 0; i < pieces.size(); i++)
        if (pieces[i].state == PieceStatus::State::Missing)
            return (int)i;
    return -1;
}

bool TorrentState::is_done() const {
    return std::all_of(pieces.begin(), pieces.end(), [](const PieceStatus &s) {
        return s.state == PieceStatus::State::Done;
    });
}

namespace {

constexpr uint64_t MAX_PIECE_LENGTH = 64 * 1024 * 1024;
constexpr size_t PIECE_HASH_SIZE = 20;
constexpr uint64_t MAX_TOTAL_LENGTH =
    std::min<uint64_t>((std::numeric_limits<size_t>::max)(),
                       (std::numeric_limits<int64_t>::max)());

[[noreturn]] void invalid_metadata(std::string_view field, std::string_view reason) {
    throw std::runtime_error("Invalid torrent field '" + std::string(field) +
                             "': " + std::string(reason));
}

const BencodeVal &required(const BEN_Dict &dict, const char *name) {
    const auto it = dict.find(name);
    if (it == dict.end())
        invalid_metadata(name, "required field is missing");
    return it->second;
}

const BEN_Dict &dictionary(const BencodeVal &value, const char *field) {
    if (const auto *dict = value.get_if_dict())
        return *dict;
    invalid_metadata(field, "expected a dictionary");
}

const BEN_List &list(const BencodeVal &value, const char *field) {
    if (const auto *items = value.get_if_list())
        return *items;
    invalid_metadata(field, "expected a list");
}

const BEN_Str &byte_string(const BencodeVal &value, const char *field) {
    if (const auto *text = value.get_if_str())
        return *text;
    invalid_metadata(field, "expected a byte string");
}

uint64_t unsigned_integer(const BencodeVal &value, const char *field) {
    const auto *number = value.get_if_int();
    if (!number || *number < 0)
        invalid_metadata(field, "expected a non-negative integer");
    return static_cast<uint64_t>(*number);
}

const BEN_Str &path_component(const BencodeVal &value, const char *field) {
    const auto &text = byte_string(value, field);
    if (text.empty() || text == "." || text == ".." ||
        text.find_first_of("/\\") != std::string::npos ||
        text.find('\0') != std::string::npos || fs::path(text).has_root_path())
        invalid_metadata(field, "expected a single relative path component");
#ifdef _WIN32
    if (text.find_first_of("<>:\"|?*") != std::string::npos ||
        text.back() == '.' || text.back() == ' ' ||
        std::any_of(text.begin(), text.end(), [](unsigned char ch) { return ch < 0x20; }))
        invalid_metadata(field, "invalid Windows filename");
    auto device = fs::path(text).wstring();
    if (const auto dot = device.find(L'.'); dot != std::wstring::npos)
        device.resize(dot);
    while (!device.empty() && device.back() == L' ')
        device.pop_back();
    const auto equals = [&](const wchar_t *name) {
        return CompareStringOrdinal(device.c_str(), -1, name, -1, TRUE) == CSTR_EQUAL;
    };
    if (equals(L"CON") || equals(L"PRN") || equals(L"AUX") || equals(L"NUL") ||
        equals(L"CONIN$") || equals(L"CONOUT$") ||
        (device.size() == 4 &&
         ((device.back() >= L'1' && device.back() <= L'9') ||
          device.back() == L'\u00b9' || device.back() == L'\u00b2' || device.back() == L'\u00b3') &&
         (CompareStringOrdinal(device.c_str(), 3, L"COM", 3, TRUE) == CSTR_EQUAL ||
          CompareStringOrdinal(device.c_str(), 3, L"LPT", 3, TRUE) == CSTR_EQUAL)))
        invalid_metadata(field, "reserved Windows device name");
#endif
    return text;
}

} // namespace

Torrent::Torrent(fs::path filename) {
    std::ifstream file(filename, std::ios::binary);
    if (!file)
        throw std::runtime_error("Cannot open torrent file: " + filename.string());
    std::string raw_info;
    const auto data = read_bencode(file, &raw_info);
    const auto &dict = dictionary(data, "root");
    const auto &metadata = dictionary(required(dict, "info"), "info");

    if (const auto flag = metadata.find("private"); flag != metadata.end())
        private_torrent = unsigned_integer(flag->second, "private") != 0;

    if (!private_torrent) {
        if (const auto found = dict.find("nodes"); found != dict.end()) {
            if (const auto *nodes = found->second.get_if_list()) {
                for (const auto &value : *nodes) {
                    const auto *node = value.get_if_list();
                    if (!node || node->size() != 2)
                        continue;
                    const auto *host = (*node)[0].get_if_str();
                    const auto *port = (*node)[1].get_if_int();
                    if (host && !host->empty() && host->size() <= 253 && port && *port > 0 && *port <= 65535 &&
                        std::all_of(host->begin(), host->end(), [](unsigned char ch) {
                            return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                                   (ch >= '0' && ch <= '9') || ch == '.' || ch == '-';
                        }))
                        dht_nodes.push_back(*host + ":" + std::to_string(*port));
                    if (dht_nodes.size() == 16)
                        break;
                }
            }
        }
    }

    const auto tracker_url = [](const BencodeVal &value) {
        const auto &text = byte_string(value, "announce");
        if (text.empty() || std::any_of(text.begin(), text.end(),
                [](unsigned char ch) { return ch <= 0x20 || ch == 0x7f; }))
            invalid_metadata("announce", "expected a URL without whitespace or control characters");
        const auto url = parse_url(text);
        if (url.host.empty() || (url.protocol != "http" && url.protocol != "https" &&
                                 url.protocol != "udp"))
            invalid_metadata("announce", "expected an HTTP, HTTPS or UDP tracker URL");
        return text;
    };
    if (const auto tiers = dict.find("announce-list"); tiers != dict.end()) {
        std::set<std::string> seen;
        for (const auto &tier : list(tiers->second, "announce-list")) {
            std::vector<std::string> urls;
            for (const auto &value : list(tier, "announce-list tier")) {
                auto url = tracker_url(value);
                if (seen.insert(url).second)
                    urls.push_back(std::move(url));
                if (seen.size() > 32)
                    invalid_metadata("announce-list", "too many trackers");
            }
            if (!urls.empty())
                tracker_tiers.push_back(std::move(urls));
        }
    }
    if (tracker_tiers.empty()) {
        if (const auto found = dict.find("announce"); found != dict.end())
            tracker_tiers.push_back({tracker_url(found->second)});
    }
    if (tracker_tiers.empty() && private_torrent)
        invalid_metadata("announce", "private torrent requires a tracker");
    if (!tracker_tiers.empty())
        announce_url = tracker_tiers.front().front();

    info.name = path_component(required(metadata, "name"), "name");
    info.piece_length = unsigned_integer(required(metadata, "piece length"), "piece length");
    if (info.piece_length == 0 || info.piece_length > MAX_PIECE_LENGTH)
        invalid_metadata("piece length", "supported range is 1 byte to 64 MiB");

    const auto length = metadata.find("length");
    const auto files = metadata.find("files");
    if ((length == metadata.end()) == (files == metadata.end()))
        invalid_metadata("info", "expected exactly one of length or files");

    info.length = 0;
    uint64_t total = 0;
    if (length != metadata.end()) {
        info.length = unsigned_integer(length->second, "length");
        if (info.length > MAX_TOTAL_LENGTH)
            invalid_metadata("length", "file size exceeds the supported range");
        total = info.length;
    } else {
        const auto &entries = list(files->second, "files");
        if (entries.empty())
            invalid_metadata("files", "file list is empty");
        info.files.reserve(entries.size());
        for (const auto &item : entries) {
            const auto &entry = dictionary(item, "files entry");
            Torrent::file part;
            part.length = unsigned_integer(required(entry, "length"), "files.length");
            if (part.length > MAX_TOTAL_LENGTH - total)
                invalid_metadata("files.length", "total file size exceeds the supported range");
            const auto &parts = list(required(entry, "path"), "files.path");
            if (parts.empty())
                invalid_metadata("files.path", "path is empty");
            for (const auto &component : parts)
                part.path.push_back(path_component(component, "files.path"));
            total += part.length;
            info.files.push_back(std::move(part));
        }
    }
    total_length = static_cast<size_t>(total);

    const auto &hashes = byte_string(required(metadata, "pieces"), "pieces");
    const auto expected = total / info.piece_length + (total % info.piece_length != 0);
    if (hashes.size() % PIECE_HASH_SIZE != 0 || hashes.size() / PIECE_HASH_SIZE != expected)
        invalid_metadata("pieces", "hash count does not match file size and piece length");
    info.pieces.reserve(hashes.size() / PIECE_HASH_SIZE);
    for (size_t offset = 0; offset < hashes.size(); offset += PIECE_HASH_SIZE)
        info.pieces.push_back(hashes.substr(offset, PIECE_HASH_SIZE));

    const auto digest = sha1(raw_info);
    constexpr std::string_view hex = "0123456789abcdef";
    constexpr std::string_view upper_hex = "0123456789ABCDEF";
    for (size_t i = 0; i < info_hash_raw.size(); ++i) {
        const auto byte = static_cast<uint8_t>(digest[i]);
        info_hash_raw[i] = byte;
        info_hash.push_back(hex[byte >> 4]);
        info_hash.push_back(hex[byte & 0x0F]);
        urlencoded_info_hash += {'%', upper_hex[byte >> 4], upper_hex[byte & 0x0F]};
    }

    spdlog::info("info_hash: {}", info_hash);
    spdlog::info("Torrent name: {}", info.name);
    spdlog::info("{}-file mode, size: {} bytes",
                 info.files.empty() ? "Single" : "Multi", total_length);
    spdlog::debug("Piece length: {}, loaded {} pieces", info.piece_length, info.pieces.size());
}

// ─── print_torrent ───────────────────────────────────────────────────────────

void print_torrent(const Torrent &t) {
    auto print_safe = [](const std::string &s) {
        for (unsigned char c : s) {
            if (std::isprint(c))
                std::cout << c;
            else
                std::cout << "\\x" << std::hex << std::setw(2) << std::setfill('0')
                          << (int)c << std::dec;
        }
    };

    std::cout << "Torrent:\n";
    std::cout << "  tracker host: " << get_url_hostname(t.announce_url) << "\n";
    std::cout << "  info_hash: ";
    print_safe(t.info_hash);
    std::cout << "\n";
    std::cout << "  info:\n";
    std::cout << "    name: " << t.info.name << "\n";
    std::cout << "    piece_length: " << t.info.piece_length << "\n";
    std::cout << "    pieces: " << t.info.pieces.size() << " pieces\n";

    if (t.info.files.empty()) {
        std::cout << "    length: " << t.info.length << "\n";
    } else {
        std::cout << "    files:\n";
        for (const auto &f : t.info.files) {
            std::cout << "      length: " << f.length << "\n";
            std::cout << "      path: ";
            for (const auto &part : f.path)
                std::cout << part << "/";
            std::cout << "\n";
        }
    }
}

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
        layout.push_back({root / torrent.info.name, torrent.info.length});
    } else {
        if (!options.legacy_layout)
            root /= torrent.info.name;
        layout.reserve(torrent.info.files.size());
        for (const auto &file : torrent.info.files) {
            auto path = root;
            for (const auto &component : file.path)
                path /= component;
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

uint64_t TorrentState::downloaded() const {
    uint64_t downloaded = 0;
    uint64_t size = pieces.size();
    for (uint64_t i = 0; i < size; i++) {
        if (pieces[i].state != PieceStatus::State::Missing) {
            downloaded += pieces[i].downloaded;
        }
    }
    return downloaded;
}

uint64_t TorrentState::verified_bytes() const {
    uint64_t verified = 0;
    for (const auto &piece : pieces) {
        if (piece.state == PieceStatus::State::Done)
            verified += piece.total_size;
    }
    return verified;
}

Peer Peer::from_endpoint(const asio::ip::tcp::endpoint &ep) {
    Peer p{};
    auto address = ep.address();
    if (address.is_v6() && address.to_v6().is_v4_mapped())
        address = asio::ip::make_address_v4(asio::ip::v4_mapped, address.to_v6());
    if (address.is_v6()) {
        p.ipv6 = address.to_v6();
    } else {
        const auto bytes = address.to_v4().to_bytes();
        std::copy(bytes.begin(), bytes.end(), p.ip);
    }
    p.port = ep.port();
    return p;
}
