#include "torrent.hpp"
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

// ─── find_info_hash ──────────────────────────────────────────────────────────

std::string find_info_hash(std::istream &file) {
    std::string raw((std::istreambuf_iterator<char>(file)),
                    std::istreambuf_iterator<char>());
    size_t pos = raw.find("4:info");
    if (pos == std::string::npos)
        throw std::runtime_error("No info key in torrent file");
    pos += 6;
    std::istringstream ss(raw.substr(pos));
    std::streampos start = ss.tellg();
    BencodeVal info_val = read_bencode(ss);
    std::streampos end = ss.tellg();
    std::string info_raw = raw.substr(pos, (size_t)end - (size_t)start);
    std::string hash = sha1_hex(info_raw);
    spdlog::debug("Computed info_hash: {}", hash);
    return hash;
}

// ─── Torrent ─────────────────────────────────────────────────────────────────

Torrent::Torrent(fs::path filename) {
    auto file = std::ifstream(filename, std::ios::binary);
    BencodeVal data = read_bencode(file);

    if (!data.is_dict())
        throw std::runtime_error(
            "Invalid torrent file: top-level element is not a dictionary");

    BEN_Dict dict = data.get_dict();
    BEN_Dict info_dict = dict.at("info").get_dict();
    announce_url = dict.at("announce").get_str();
    spdlog::debug("Announce URL: {}", announce_url);

    auto f = std::ifstream(fs::path(filename), std::ios::binary);
    info_hash = find_info_hash(f);
    spdlog::info("info_hash: {}", info_hash);

    for (int i = 0; i < 40; i += 2)
        info_hash_raw[i / 2] =
            static_cast<uint8_t>(std::stoi(info_hash.substr(i, 2), 0, 16));

    for (size_t i = 0; i < 40; i += 2) {
        unsigned char byte = std::stoi(info_hash.substr(i, 2), 0, 16);
        char buf[4];
        snprintf(buf, sizeof(buf), "%%%02X", byte);
        urlencoded_info_hash += buf;
    }

    info.piece_length = info_dict.at("piece length").get_int();
    info.name = info_dict.at("name").get_str();
    spdlog::info("Torrent name: {}", info.name);
    spdlog::debug("Piece length: {}", info.piece_length);

    if (info_dict.count("length") > 0) {
        info.length = info_dict.at("length").get_int();
        total_length = info.length;
        spdlog::info("Single-file mode, size: {} bytes", total_length);
    } else
        info.length = 0;

    if (info_dict.count("files") > 0) {
        size_t len = 0;
        for (const auto &file : info_dict.at("files").get_list()) {
            auto f = Torrent::file();
            f.length = file.get_dict().at("length").get_int();
            len += f.length;
            for (const auto &path_part : file.get_dict().at("path").get_list())
                f.path.push_back(path_part.get_str());
            info.files.push_back(f);
        }
        total_length = len;
        spdlog::info("Multi-file mode, {} files, total size: {} bytes", info.files.size(),
                     total_length);
    }

    std::string pieces_str = dict["info"].get_dict().at("pieces").get_str();
    for (size_t i = 0; i < pieces_str.size(); i += 20)
        info.pieces.push_back(pieces_str.substr(i, 20));
    spdlog::debug("Loaded {} pieces", info.pieces.size());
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
    if (torrent.info.length == 0) {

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
