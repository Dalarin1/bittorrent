#include "torrent.hpp"
#include "wire.hpp"
#include "protocol.hpp"
#include <limits>
#include <optional>
#include <random>
#include <string_view>
#include "spdlog/spdlog.h"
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
                            path /= storage::path_from_utf8(component);
                        return fs::exists(path);
                    });
            };
            if (!any_files_at(destination / storage::path_from_utf8(t.info.name)) && any_files_at(destination))
                throw std::runtime_error("Legacy output files found; use --legacy-layout to resume");
        }
    }
    init_torfiles(destination, options, hint.has_value());
    check_existing_pieces(hint);

    spdlog::debug("TorrentState initialized: {} pieces, total {} bytes", pieces.size(),
                  t.total_length);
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
        text.find('\0') != std::string::npos || storage::path_from_utf8(text).has_root_path())
        invalid_metadata(field, "expected a single relative path component");
#ifdef _WIN32
    if (text.find_first_of("<>:\"|?*") != std::string::npos ||
        text.back() == '.' || text.back() == ' ' ||
        std::any_of(text.begin(), text.end(), [](unsigned char ch) { return ch < 0x20; }))
        invalid_metadata(field, "invalid Windows filename");
    auto device = storage::path_from_utf8(text).wstring();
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
    load(file);
}

Torrent::Torrent(std::istream &input) { load(input); }

void Torrent::load(std::istream &input) {
    std::string raw_info;
    const auto data = read_bencode(input, &raw_info);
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
