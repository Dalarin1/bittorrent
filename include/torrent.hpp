#ifndef INCLUDE_TORRENT_HPP_
#define INCLUDE_TORRENT_HPP_
#include <array>
#include <atomic>
#include <algorithm>
#include <iomanip>
#include <iostream>
#include <fstream>
#include <sstream>
#include <mutex>
#include <set>
#include <filesystem>
#include <chrono>
#include <unordered_map>
#include <deque>
#include "bencode.hpp"
#include "protocol.hpp"
#include "sha1.hpp"
#include "file.hpp"
#include <optional>
#include "asio.hpp"
#undef min
#undef max

namespace fs = std::filesystem;

struct Peer;
struct PeerComparer;

inline std::string u32_to_str(uint32_t val) {
    uint32_t net_val = htonl(val);
    return std::string((char *)&net_val, 4);
}

struct Torrent {
    struct file {
        uint64_t length;
        std::vector<std::string> path;
    };
    std::string urlencoded_info_hash; // 40 hex chars, encoded for sending via url
    std::string info_hash;            // 40 hex char string (SHA1 hash of _info_ value)
    std::array<uint8_t, 20> info_hash_raw; // 20 bytes
    std::string announce_url;
    std::vector<std::vector<std::string>> tracker_tiers;
    bool private_torrent = false;
    std::vector<std::string> dht_nodes;
    size_t total_length; // total length of all files in bytes
    struct Info {
        std::string name;                // Name to save the file/directory as.
        uint64_t piece_length;           // Number of bytes in each piece
        std::vector<std::string> pieces; // Each pieces[i] represents SHA1 of _i_th piece
        uint64_t length;                 // Length of single file; 0 if multiple files
        std::vector<file> files;         // If only single file present, files.size = 0
    } info;

    Torrent(fs::path filename);
    ~Torrent() = default;
};

struct PieceStatus {
    std::mutex mut;
    // Verifying добавлен в конец, чтобы не менять числовые значения в старых .state
    enum class State : uint8_t { Missing, Downloading, Done, Verifying } state = State::Missing;
    // Соединение (PeerConn*), которое сейчас качает этот кусок. Нужно, чтобы блоки
    // от других пиров / запоздавшие блоки не мешались в чужой буфер.
    const void *owner = nullptr;
    const void *duplicate_owner = nullptr;
    std::vector<bool> received_blocks;
    std::vector<uint8_t> buffer;
    uint32_t downloaded = 0;
    uint32_t total_size = 0;

    bool operator==(const PieceStatus &other) const {
        return state == other.state && buffer == other.buffer &&
               downloaded == other.downloaded && total_size == other.total_size;
    }
};

struct TorFile {
    fs::path path;
    size_t size;
    size_t global_offset; // смещение начала файла в общем потоке байт торрента
    uint64_t existing_size = 0;
    SFile descriptor;
    std::mutex mut;

    // не копируемый и не перемещаемый из-за mutex и fstream
    TorFile() = default;
    TorFile(const TorFile &) = delete;
    TorFile &operator=(const TorFile &) = delete;
    TorFile(TorFile &&) = delete;
    TorFile &operator=(TorFile &&) = delete;
};

struct TorFileOffsetComparer {
    using is_transparent = void;

    bool operator()(const std::unique_ptr<TorFile> &a,
                    const std::unique_ptr<TorFile> &b) const {
        return a->global_offset < b->global_offset;
    }
    bool operator()(const std::unique_ptr<TorFile> &a, uint64_t b) const {
        return a->global_offset < b;
    }
    bool operator()(uint64_t a, const std::unique_ptr<TorFile> &b) const {
        return a < b->global_offset;
    }
};

// TODO
// прямо сейчас - не работает вообще, переписать надобно
struct PieceOrderer {
    std::vector<int> counts;

    PieceOrderer() = default;
    PieceOrderer(int total_pieces) : counts(total_pieces) {}

    void add_bitfield(const std::vector<bool> &bitfield) {
        for (size_t i = 0; i < bitfield.size(); i++)
            counts[i]++;
    }
    void remove_bitfield(const std::vector<bool> &bitfield) {
        for (size_t i = 0; i < bitfield.size(); i++)
            counts[i]--;
    }

    //
    int get_next(const std::vector<bool> &bitfield, const std::vector<PieceStatus>& pieces) {
        int next = INT_MAX;
        for(size_t i = 0; i < bitfield.size(); i++){
            if(counts[i] > 0 && bitfield[i] && pieces[i].state == PieceStatus::State::Missing){
                next = std::min(next, counts[i]);
            }
        }
        return next == INT_MAX? -1 : next;
    }
};

struct StorageOptions {
    bool reuse_existing = false;
    bool legacy_layout = false;
    fs::path state_directory;
};

struct TorrentState {
    bool files_built = false;

    Torrent torrent;
    std::string client_id;

    std::mutex pieces_mutex;
    std::deque<PieceStatus> pieces;
    std::vector<uint16_t> availability;

    std::set<std::unique_ptr<TorFile>, TorFileOffsetComparer> torfiles;

    asio::thread_pool disk{1};
    static constexpr uint64_t PIECE_BUFFER_BUDGET = 128 * 1024 * 1024;
    uint64_t reserved_piece_bytes = 0;
    PieceOrderer piece_orderer;

    TorrentState(const Torrent &t, fs::path dest_folder, StorageOptions options = {});
    int next_missing_piece() const;
    int next_missing_piece(const std::vector<bool> &peer_bitfield) const;
    /// Атомарно находит Missing-кусок, который есть у пира, и помечает его
    /// Downloading за `owner`. Возвращает индекс или -1.
    int claim_next_missing_piece(const std::vector<bool> &peer_bitfield, const void *owner);
    /// Возвращает кусок в Missing, если он всё ещё Downloading и принадлежит `owner`.
    void release_piece(size_t index, const void *owner);
    bool is_done() const;

    // сохранение и загрузка из файла
    bool try_save() const;
    asio::awaitable<bool> save_async();
    // отдача
    std::vector<uint8_t> get_piece_by_index(size_t index) const;

    /// Читает/пишет произвольный диапазон торрента (в глобальных смещениях), даже
    /// если он пересекает границы файлов. Единственное место, где обходятся файлы.
    /// Возвращают false при ошибке ввода-вывода или дыре в раскладке файлов.
    bool read_range(uint64_t offset, uint8_t *out, size_t len) const;
    bool write_range(uint64_t offset, const uint8_t *data, size_t len);
    /// Блок внутри куска (для ответа на Request). false если вышли за границы.
    bool read_block(size_t piece_index, uint32_t begin, uint32_t length,
                    std::vector<uint8_t> &out) const;

    // Счётчики для трекера и (потом) для UI
    std::atomic<uint64_t> uploaded_bytes{0}; // отдано пирам (payload)
    std::atomic<uint64_t> received_bytes{0}; // получено от пиров (payload, включая брак)
    uint64_t downloaded() const;
    uint64_t verified_bytes() const;

  private:
    std::string snapshot_state() const;
    bool write_state(std::string_view data) const;
    fs::path state_path;
    std::string layout_id;

    void init_torfiles(const fs::path &where, StorageOptions options, bool resume);
    std::optional<std::vector<bool>> read_state_hint(const fs::path &path, bool legacy) const;
    void check_existing_pieces(const std::optional<std::vector<bool>> &hint);
    bool read_range(uint64_t offset, uint8_t *out, size_t len, bool existing_only) const;
};

enum class MessageType : uint8_t {
    Handshake = 255,
    KeepAlive = 254,
    Choke = 0,
    Unchoke = 1,
    Interested = 2,
    Not_Interested = 3,
    Have = 4,
    Bitfield = 5,
    Request = 6,
    Piece = 7,
    Cancel = 8,
    Port = 9
};

struct Message {
    MessageType type;
    uint32_t index = 0;
    uint32_t begin = 0;
    uint32_t length = 0;
    std::vector<uint8_t> data;
};

struct Peer {
    uint8_t ip[4];
    uint16_t port;
    std::optional<asio::ip::address_v6> ipv6;

    auto ntohl_ip() const {
        uint32_t ip_net;
        std::memcpy(&ip_net, ip, 4);
        return ntohl(ip_net);
    }
    asio::ip::tcp::endpoint endpoint() const {
        return {ipv6 ? asio::ip::address(*ipv6) : asio::ip::address_v4(ntohl_ip()), port};
    }
    std::string ip_str() const;
    std::string port_str() const;
    std::string str() const;

    static Peer from_endpoint(const asio::ip::tcp::endpoint &ep);
    Peer() = default;
    explicit Peer(uint8_t* _ip, uint16_t _port) {
        ip[0] = _ip[0];
        ip[1] = _ip[1];
        ip[2] = _ip[2];
        ip[3] = _ip[3];
        port = _port;
    }
};

struct PeerComparer {
    using is_transparent = void;

    bool operator()(const Peer &a, const Peer &b) const {
        return a.endpoint() < b.endpoint();
    }
};

std::vector<Peer> parse_peers(const std::string &peers_binary, bool ipv6 = false);

void print_torrent(const Torrent &torrent);

#endif // INCLUDE_TORRENT_HPP_