#ifndef INCLUDE_ASYNC_HPP_
#define INCLUDE_ASYNC_HPP_
#include <coroutine>
#include <deque>
#include <functional>
#include "torrent.hpp"
#include "wire.hpp"
#include "asio.hpp"
#include "peer_encryption.hpp"
#include "utp_transport.hpp"

using tcp = asio::ip::tcp;
using asio::awaitable;
#undef min

struct AsyncConn {

    static awaitable<AsyncConn> connect(asio::any_io_executor executor, Peer peer);
    awaitable<void> start_mse(const std::string &hash, const std::string &initial, PeerEncryption policy);
    awaitable<void> accept_mse(const std::string &hash, const std::vector<uint8_t> &first, PeerEncryption policy);
    static AsyncConn from_utp(UtpStream stream) {
        AsyncConn c(stream.executor());
        c.utp.emplace(std::move(stream));
        return c;
    }
    asio::any_io_executor executor() { return sock.get_executor(); }
    void close() noexcept;
    bool is_utp() const { return utp.has_value(); }
    bool encrypted() const { return send_cipher.has_value(); }
    awaitable<void> send(const std::string &data);
    awaitable<std::vector<uint8_t>> recv_exact(uint64_t n);
    awaitable<void> recv_into(void *buf, uint64_t size);
    static AsyncConn from_socket(tcp::socket sock) {
        AsyncConn c(sock.get_executor());
        c.sock = std::move(sock);
        return c;
    }

  private:
    tcp::socket sock;
    std::optional<UtpStream> utp;
    awaitable<void> send_raw(const std::string &data);
    std::optional<MseCipher> send_cipher;
    std::optional<MseCipher> receive_cipher;
    std::vector<uint8_t> buffered;
    size_t buffered_offset = 0;
    explicit AsyncConn(asio::any_io_executor ex) : sock(ex) {}
};

/// Прочитать ОДНО сообщение пира. Единый разбор для входящих и исходящих
/// соединений (раньше он был написан дважды: в PeerConn2 и в SeedConn).
/// Бросает исключение на кривом формате / слишком длинном сообщении.
awaitable<Message> read_wire_message(AsyncConn &conn, const std::string &tag);

struct TransferRate {
    uint64_t bytes_per_second = 0;
    std::chrono::steady_clock::time_point next{};

    void charge(uint32_t bytes, std::chrono::steady_clock::time_point now) {
        if (bytes_per_second != 0) {
            const auto time = std::chrono::ceil<std::chrono::steady_clock::duration>(
                std::chrono::duration<double>(static_cast<double>(bytes) / bytes_per_second));
            next = now + time;
        }
    }
};

struct PeerConn;

/// Колбэки, через которые соединение сообщает рою (Downloader) о событиях.
/// Так PeerConn не знает про рой, а рой знает про все свои соединения:
/// он рассылает Have и решает, кого unchoke'ить.
struct PeerHooks {
    PeerEncryption encryption = PeerEncryption::disabled;
    PeerTransport transport = PeerTransport::tcp;
    UtpService *utp = nullptr;
    TransferRate *download_rate = nullptr;
    TransferRate *upload_rate = nullptr;
    std::function<void(PeerConn &)> on_open;      // handshake прошёл
    std::function<void(PeerConn &)> on_close;     // соединение закрылось (после on_open)
    std::function<void(PeerConn &)> on_interest;  // peer_interested изменился
    std::function<void(PeerConn &, uint32_t, uint32_t, uint32_t)> on_block;
    std::function<void(PeerConn &, uint32_t)> on_piece_done; // кусок скачан и проверен
};

/// Одно соединение с пиром. Одинаково работает для исходящих (мы подключились) и
/// входящих (подключились к нам): качает то, что нам нужно, и отдаёт то, что просят.
/// Различается только порядок handshake.
///
/// Чтение и запись разведены: читает reader(), а всё исходящее идёт через очередь
/// (enqueue) и пишет её единственный писатель writer(). Поэтому из любого места
/// (ответ на Request, Have от роя, запросы блоков) можно безопасно вызвать
/// enqueue() -- байты разных сообщений не перемешаются в сокете.
/// ВАЖНО: корутины соединения предполагают один рабочий поток io_context.
struct PeerConn {
    Peer peer;
    AsyncConn conn;
    TorrentState &torrent_state;
    bool incoming; // true -- handshake пира уже прочитан Listener'ом
    PeerHooks hooks;

    bool handshook = false;
    bool opened = false; // on_open был вызван

    bool am_choking = true; // мы choke'аем пира (не отдаём ему)
    bool am_interested = false;
    bool peer_choking = true;
    bool peer_interested = false;

    std::vector<bool> bitfield{};
    bool downloaded_all_what_can = false;
    bool nothing_to_do = false; // закрыли, потому что друг другу не нужны

    // статистика (для choker'а и UI)
    uint64_t uploaded_to_peer = 0;
    uint64_t downloaded_from_peer = 0;
    uint64_t up_mark = 0, down_mark = 0; // снимок на прошлом раунде choker'а
    std::chrono::steady_clock::time_point opened_at{};
    std::chrono::steady_clock::time_point last_write{};

    // очередь исходящих сообщений
    struct Out {
        std::string data;
        enum class Kind { Control, DownloadRequest, UploadBlock } kind = Kind::Control;
        uint32_t index = 0, begin = 0, length = 0;
    };
    std::deque<Out> out_queue;
    size_t out_queue_bytes = 0;
    asio::steady_timer out_signal; // будит писателя, когда в очереди что-то появилось

    PeerConn(Peer p, AsyncConn c, TorrentState &ts, bool is_incoming, PeerHooks h)
        : peer(p), conn(std::move(c)), torrent_state(ts), incoming(is_incoming),
          hooks(std::move(h)), out_signal(conn.executor()) {}
    PeerConn(const PeerConn &) = delete;
    PeerConn &operator=(const PeerConn &) = delete;

    /// Исходящее: подключиться к пиру
    static awaitable<std::shared_ptr<PeerConn>> connect(asio::io_context &ioc, Peer p,
                                                        TorrentState &ts, PeerHooks hooks);
    /// Входящее: принять уже подключённый сокет (handshake пира прочитан)
    static std::shared_ptr<PeerConn> accepted(AsyncConn conn, Peer p, TorrentState &ts,
                                              PeerHooks hooks);

    /// Основной цикл. Возвращается / бросает исключение, когда соединение закончилось.
    awaitable<void> run();

    // --- отправка (всё через очередь) ---
    void enqueue(std::string data);
    void send_interested() { enqueue(wire::interested()); }
    /// choke/unchoke пира с нашей стороны. При choke отбрасывает неотправленные блоки.
    void set_choking(bool choke);
    /// Убрать из очереди ещё не отправленный блок (Cancel от пира)
    void cancel_queued(uint32_t index, uint32_t begin, uint32_t length);
    void cancel_download(uint32_t index, uint32_t begin, uint32_t length);

    /// true, если пир уже имеет все куски торрента
    bool peer_is_seed() const;

  private:
    struct BlockRequest {
        uint32_t begin;
        uint32_t length;
        std::chrono::steady_clock::time_point deadline;
        bool sent = false;
    };
    int current_piece = -1;
    uint32_t next_request_offset = 0;
    std::vector<BlockRequest> outstanding;

    void try_request();
    void fill_request_window();
    void release_current_piece();
    std::vector<BlockRequest>::iterator find_request(uint32_t begin);
    void push_out(Out o);
    awaitable<bool> do_handshake(bool encrypted = false);
    awaitable<bool> establish_handshake();
    awaitable<std::optional<Message>> recv_message_timeout(std::chrono::seconds timeout);
    awaitable<void> reader();
    awaitable<void> writer();
    awaitable<void> housekeeper();
    void on_exit();
    void send_bitfield_if_any();
    awaitable<void> handle_piece(const Message &msg);
    awaitable<void> handle_request(const Message &msg);
};

#endif // INCLUDE_ASYNC_HPP_
