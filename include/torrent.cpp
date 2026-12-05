#include "torrent.hpp"
#include "protocol.hpp"
#include <limits>
#include <string_view>
#include "spdlog/spdlog.h"
#include "defer.hpp"
#undef min

// ─── Peer ────────────────────────────────────────────────────────────────────

std::string Peer::ip_str() const {
    return std::to_string(ip[0]) + "." + std::to_string(ip[1]) + "." +
           std::to_string(ip[2]) + "." + std::to_string(ip[3]);
}
std::string Peer::port_str() const { return std::to_string(port); }
std::string Peer::str() const { return ip_str() + ":" + port_str(); }

std::vector<Peer> parse_peers(const std::string &peers_binary) {
    std::vector<Peer> res;
    res.reserve(peers_binary.size() / 6);
    Peer tmp = Peer();
    for (size_t i = 0; i + 5 < peers_binary.size(); i += 6) {
        tmp.ip[0] = static_cast<uint8_t>(peers_binary[i]);
        tmp.ip[1] = static_cast<uint8_t>(peers_binary[i + 1]);
        tmp.ip[2] = static_cast<uint8_t>(peers_binary[i + 2]);
        tmp.ip[3] = static_cast<uint8_t>(peers_binary[i + 3]);
        tmp.port = static_cast<uint8_t>(peers_binary[i + 4]) << 8 |
                   static_cast<uint8_t>(peers_binary[i + 5]);
        res.push_back(tmp);
    }
    spdlog::debug("Parsed {} peers from binary", res.size());
    return res;
}

// ─── TorrentState ────────────────────────────────────────────────────────────

TorrentState::TorrentState(const Torrent &t, fs::path dest_folder = fs::current_path())
    : torrent(t), piece_orderer(t.info.pieces.size()) {
    torrent_map[torrent.info_hash_raw] = this;

    pieces.resize(t.info.pieces.size());
    // for(size_t i = 0; i < t.info.pieces.size(); i++){
    //     pieces.push_back();
    // }


    client_id = "-BT7105-123456789101";
    for (size_t i = 0; i < pieces.size(); i++) {
        bool is_last = (i == pieces.size() - 1);
        pieces[i].total_size =
            is_last ? t.total_length % t.info.piece_length : t.info.piece_length;
        if (is_last && pieces[i].total_size == 0)
            pieces[i].total_size = t.info.piece_length;
        pieces[i].state = PieceStatus::State::Missing;
        pieces[i].last_interacted = std::chrono::steady_clock::now();
    }

    if (fs::exists(fs::path(torrent.info_hash + ".state"))) {
        bool success = try_load(fs::path(torrent.info_hash + ".state"));

        if (!success) {
            spdlog::error("State file loading failed; Creating torrent files");
            if (!preallocate_files(dest_folder)) {
                throw std::runtime_error("Cannot create torrent files in " +
                                         dest_folder.string());
            }
        } else {
            init_torfiles(dest_folder);
            spdlog::info("State successfully loaded");
        }
    } else {
        spdlog::warn("State file not exists; Creating torrent files");
        // Результат раньше игнорировался: при ошибке (нет прав, небезопасный путь
        // в торренте) торрент "качался" с пустым torfiles, а данные уходили в никуда.
        if (!preallocate_files(dest_folder)) {
            throw std::runtime_error("Cannot create torrent files in " +
                                     dest_folder.string());
        }
    }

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
    for (size_t i = 0; i < n; i++) {
        if (!peer_bitfield[i])
            continue;
        std::lock_guard<std::mutex> lock(pieces[i].mut);
        if (pieces[i].state != PieceStatus::State::Missing)
            continue;
        pieces[i].state = PieceStatus::State::Downloading;
        pieces[i].owner = owner;
        pieces[i].buffer.clear();
        pieces[i].downloaded = 0;
        pieces[i].last_interacted = std::chrono::steady_clock::now();
        return (int)i;
    }
    return -1;
}

void TorrentState::release_piece(size_t index, const void *owner) {
    if (index >= pieces.size())
        return;
    std::lock_guard<std::mutex> lock(pieces[index].mut);
    auto &p = pieces[index];
    if (p.state == PieceStatus::State::Downloading && p.owner == owner) {
        p.state = PieceStatus::State::Missing;
        p.owner = nullptr;
        p.buffer.clear();
        p.downloaded = 0;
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

    announce_url = byte_string(required(dict, "announce"), "announce");
    if (announce_url.empty() || std::any_of(announce_url.begin(), announce_url.end(),
            [](unsigned char ch) { return ch <= 0x20 || ch == 0x7f; }))
        invalid_metadata("announce", "expected a non-empty URL without whitespace or control characters");
    const auto tracker = parse_url(announce_url);
    if (tracker.host.empty() || (tracker.protocol != "http" && tracker.protocol != "https" &&
                                 tracker.protocol != "udp"))
        invalid_metadata("announce", "expected an HTTP, HTTPS or UDP tracker URL");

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
    std::cout << "  announce_url: " << t.announce_url << "\n";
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

// ─── preallocate_files ─────────────────────────────────────────────────────────
bool TorrentState::preallocate_files(fs::path where) {
    spdlog::debug("Preallocating files");
    try {
        fs::create_directories(where);
        init_torfiles(where);
        return true;
    } catch (const std::exception &e) {
        spdlog::error("preallocate_files failed: {}", e.what());
        return false;
    }
}

// ─── init_torfiles ─────────────────────────────────────────────────────────

void TorrentState::init_torfiles(fs::path where) {
    if (!torfiles.empty()) {
        spdlog::error("init_torfiles: torfiles not empty");
        return;
    }
    defer({ files_built = true; });

    // multi-file
    if (!torrent.info.files.empty()) {

        size_t offset = 0;
        for (auto &file : torrent.info.files) {
            fs::path file_path = where;
            for (auto &entry : file.path) {
                // Пути приходят из .torrent -- не даём вылезти из папки загрузки
                if (entry.empty() || entry == "." || entry == ".." ||
                    entry.find_first_of("/\\") != std::string::npos ||
                    fs::path(entry).is_absolute()) {
                    throw std::runtime_error("unsafe path component in torrent: " + entry);
                }
                file_path /= entry;
            }
            fs::create_directories(file_path.parent_path());

            // Файл нулевой длины: создаём пустой и НЕ кладём в torfiles. Иначе у него
            // совпадает global_offset со следующим файлом, и std::set молча
            // отбрасывал следующий (настоящий) файл -- его данные нигде не писались.
            if (file.length == 0) {
                std::ofstream(file_path, std::ios::binary | std::ios::app);
                continue;
            }
            // make torfile
            auto tf = std::make_unique<TorFile>();
#ifdef USING_SFILE
            tf->descriptor = SFile(file_path, SFILE_READ | SFILE_WRITE);
            if(!tf->descriptor.is_open()){
                spdlog::error("Cant open file {}", file_path.string());
                throw std::runtime_error("Cant open file");
            }
#else
            spdlog::debug("Creating file {}", file_path.string());
            tf->descriptor =
                std::fstream(file_path, std::ios::in | std::ios::out | std::ios::binary |
                                            std::ios::trunc);
            if(!tf->descriptor.open()){
                spdlog::error("Cant open file {}", file_path.string());
                throw std::runtime_error("Cant open file");
            }

#endif
            if (!files_built) {
                fs::resize_file(file_path, file.length);
            }
            tf->global_offset = offset;
            tf->path = file_path;
            tf->size = file.length;
            offset += file.length;

            torfiles.emplace(std::move(tf));
        }

        return;
    }
    // single-file
    {
        const std::string &n = torrent.info.name;
        if (n.empty() || n == "." || n == ".." ||
            n.find_first_of("/\\") != std::string::npos || fs::path(n).is_absolute()) {
            throw std::runtime_error("unsafe torrent name: " + n);
        }
    }
    fs::path file_path = where / torrent.info.name;
    auto tf = std::make_unique<TorFile>();
#ifdef USING_SFILE
    tf->descriptor = SFile(file_path, SFILE_READ | SFILE_WRITE);
#else
    spdlog::debug("Creating file {}", file_path.string());
    tf->descriptor = std::fstream(file_path, std::ios::in | std::ios::out |
                                                 std::ios::binary | std::ios::trunc);
#endif
    if (!files_built) {
        fs::resize_file(file_path, torrent.info.length);
    }
    tf->global_offset = 0;
    tf->path = file_path;
    tf->size = torrent.info.length;
    torfiles.emplace(std::move(tf));
}

// --- try_save
bool TorrentState::try_save(fs::path filename,
                            const std::set<Peer, PeerComparer> &peers) {
    (void)peers;
    const fs::path target =
        filename == fs::path() ? fs::path(torrent.info_hash + ".state") : filename;
    // Пишем во временный файл и переименовываем: обрыв посреди записи больше не
    // оставляет обрезанный .state.
    fs::path tmp = target;
    tmp += ".tmp";
    {
        std::ofstream file(tmp, std::ios::binary | std::ios::trunc);
        if (!file) {
            spdlog::error("Cannot save Torrent State to file! Aborting");
            return false;
        }
        file.write(reinterpret_cast<const char *>(&files_built), sizeof(bool));
        size_t pieces_count = pieces.size();
        file.write(reinterpret_cast<const char *>(&pieces_count), sizeof(size_t));
        for (auto &i : pieces) {
            // Сохраняем только Done. Всё остальное (Missing, Downloading,
            // Verifying) после рестарта -- Missing, частичные буферы не пишем.
            // Раньше для Downloading писался размер буфера без самих данных, и
            // try_load читал дальше мусор, сдвигая все следующие записи.
            const bool done = i.state == PieceStatus::State::Done;
            PieceStatus::State save_state =
                done ? PieceStatus::State::Done : PieceStatus::State::Missing;
            size_t size = 0;
            uint32_t downloaded_bytes = done ? i.downloaded : 0;
            file.write(reinterpret_cast<const char *>(&save_state),
                       sizeof(PieceStatus::State));
            file.write(reinterpret_cast<const char *>(&size), sizeof(size_t));
            file.write(reinterpret_cast<const char *>(&downloaded_bytes), sizeof(uint32_t));
            file.write(reinterpret_cast<const char *>(&i.total_size), sizeof(uint32_t));
        }
        file.flush();
        if (!file) {
            spdlog::error("Failed to write state file {}", tmp.string());
            return false;
        }
    }
    std::error_code ec;
    fs::rename(tmp, target, ec);
    if (ec) {
        spdlog::error("Failed to replace state file: {}", ec.message());
        return false;
    }
    return true;
}

bool TorrentState::try_load(fs::path filepath, std::set<Peer, PeerComparer> &peers) {
    (void)peers;
    return try_load(std::move(filepath));
}

bool TorrentState::try_load(fs::path filepath) {
    std::ifstream file(filepath, std::ios::binary);
    if (!file) {
        spdlog::error("Cannot open file {}", filepath.string());
        return false;
    }
    bool built = false;
    size_t pieces_count = 0;
    file.read(reinterpret_cast<char *>(&built), sizeof(bool));
    file.read(reinterpret_cast<char *>(&pieces_count), sizeof(size_t));
    // Раньше размер и содержимое никак не проверялись: состояние от другого
    // торрента / битый файл давали произвольный pieces.resize() и мусорные куски.
    if (!file || pieces_count != pieces.size()) {
        spdlog::error("State file does not match this torrent ({} pieces vs {})",
                      pieces_count, pieces.size());
        return false;
    }

    // Сначала читаем и проверяем всё, и только потом применяем.
    std::vector<bool> done(pieces_count, false);
    for (size_t i = 0; i < pieces_count; i++) {
        PieceStatus::State st;
        size_t size = 0;
        uint32_t downloaded_bytes = 0, total = 0;
        file.read(reinterpret_cast<char *>(&st), sizeof(PieceStatus::State));
        file.read(reinterpret_cast<char *>(&size), sizeof(size_t));
        // старые файлы могли хранить данные куска -- пропускаем
        if (size > pieces[i].total_size) {
            spdlog::error("State file is corrupted (piece {})", i);
            return false;
        }
        if (size > 0) {
            file.seekg(static_cast<std::streamoff>(size), std::ios::cur);
        }
        file.read(reinterpret_cast<char *>(&downloaded_bytes), sizeof(uint32_t));
        file.read(reinterpret_cast<char *>(&total), sizeof(uint32_t));
        if (!file || static_cast<uint8_t>(st) > static_cast<uint8_t>(PieceStatus::State::Verifying)) {
            spdlog::error("State file is corrupted (piece {})", i);
            return false;
        }
        done[i] = st == PieceStatus::State::Done && total == pieces[i].total_size &&
                  downloaded_bytes == pieces[i].total_size;
    }

    files_built = built;
    for (size_t i = 0; i < pieces_count; i++) {
        pieces[i].buffer.clear();
        pieces[i].owner = nullptr;
        pieces[i].state = done[i] ? PieceStatus::State::Done : PieceStatus::State::Missing;
        pieces[i].downloaded = done[i] ? pieces[i].total_size : 0;
    }
    return true;
}

// --- get_piece_by_index
bool TorrentState::read_range(uint64_t offset, uint8_t *out, size_t len) const {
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

// Раньше сбрасывались ВСЕ куски в Downloading раз в 30 секунд, включая те, что
// прямо сейчас качаются -- из-за этого куски не могли дойти до конца.
// Теперь сбрасываем только те, по которым давно не приходило ни одного блока.
void TorrentState::clear_downloading_pieces() {
    constexpr auto STALE_AFTER = std::chrono::seconds(60);
    std::lock_guard<std::mutex> all(pieces_mutex);
    const auto now = std::chrono::steady_clock::now();

    for (auto &i : pieces) {
        std::lock_guard<std::mutex> lock(i.mut);
        if (i.state == PieceStatus::State::Downloading &&
            now - i.last_interacted > STALE_AFTER) {
            spdlog::debug("Releasing stale piece");
            i.state = PieceStatus::State::Missing;
            i.owner = nullptr;
            i.buffer.clear();
            i.downloaded = 0;
        }
    }
}

void TorrentState::set_descriptors_to_readonly() {
    for (auto &i : torfiles) {
#ifdef USING_SFILE
        i->descriptor.change_mode(SFILE_READ);
#else
        i->descriptor.close();
        i->descriptor = std::ifstream(i->path, std::ios::binary);
#endif
    }
}

Peer Peer::from_endpoint(const asio::ip::tcp::endpoint &ep) {
    Peer p;
    auto addr = ep.address().to_v4().to_bytes(); // std::array<uint8_t,4>
    std::memcpy(p.ip, addr.data(), 4);
    p.port = ep.port();
    return p;
}
