#include <chrono>
#include "async.hpp"
#include "defer.hpp"
#include "race.hpp"

using namespace std::chrono_literals;

// Пир может молчать долго (особенно если он нас choke'нул): keep-alive по
// спецификации приходит раз в ~2 минуты.
static constexpr auto PEER_IDLE_TIMEOUT = 180s;
// Без этих таймаутов мёртвый пир из списка трекера держит слот минуты
// (системный таймаут connect: ~2 мин на Linux, ~21 с на Windows).
static constexpr auto CONNECT_TIMEOUT = 10s;
static constexpr auto HANDSHAKE_TIMEOUT = 15s;
// Верхняя граница длины сообщения от пира (пир мог прислать 0xFFFFFFFF и заставить
// нас выделить 4 ГБ).
static constexpr uint32_t MAX_PEER_MESSAGE = 4 * 1024 * 1024;
// Отдача: самый большой блок, который мы согласны отдать за один Request
static constexpr uint32_t MAX_REQUEST_LEN = 128 * 1024;
// Сколько неотправленных данных можно накопить для одного пира. Нормальный пир
// держит ~250 запросов по 16 КиБ (4 МиБ); больше -- значит нас заливают запросами.
static constexpr size_t MAX_UPLOAD_QUEUE = 32 * 1024 * 1024;
// Мы сами шлём keep-alive, если ничего не писали столько времени
static constexpr auto KEEPALIVE_EVERY = 90s;
// Соединение, где ни нам, ни пиру ничего не нужно, закрываем через это время
static constexpr auto USELESS_AFTER = 60s;

// ───────────────────────────── AsyncConn ─────────────────────────────

awaitable<AsyncConn> AsyncConn::connect(asio::io_context &ctx, Peer peer) {
    AsyncConn c(ctx);
    asio::ip::tcp::endpoint ep(asio::ip::address_v4(peer.ntohl_ip()), peer.port);

    // with_timeout пробрасывает ошибку подключения сразу (отказ, недоступна сеть), а не
    // после истечения таймера
    const bool connected = co_await race::with_timeout(
        [&]() -> awaitable<void> {
            co_await c.sock.async_connect(ep, asio::use_awaitable);
        }(),
        CONNECT_TIMEOUT);
    if (!connected) {
        throw std::runtime_error("connect timeout");
    }

    // запросы по 17 байт -- без этого Nagle склеивает/задерживает их
    c.sock.set_option(asio::ip::tcp::no_delay(true));
    co_return std::move(c);
}

awaitable<void> AsyncConn::send(const std::string &data) {
    co_await asio::async_write(sock, asio::buffer(data.data(), data.size()),
                               asio::use_awaitable);
}

awaitable<std::vector<uint8_t>> AsyncConn::recv_exact(uint64_t n) {
    std::vector<uint8_t> buf(n);
    co_await asio::async_read(sock, asio::buffer(buf.data(), n), asio::use_awaitable);
    co_return buf;
}

awaitable<void> AsyncConn::recv_into(void *buf, uint64_t size) {
    co_await asio::async_read(sock, asio::buffer(buf, size), asio::use_awaitable);
}

// ───────────────────────────── разбор сообщений ─────────────────────────────

static uint32_t read_be32(const uint8_t *p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return ntohl(v);
}

awaitable<Message> read_wire_message(AsyncConn &conn, const std::string &tag) {
    auto buf4 = co_await conn.recv_exact(4);
    const uint32_t len = read_be32(buf4.data());

    Message msg;
    msg.length = len;

    if (len > MAX_PEER_MESSAGE) {
        throw std::runtime_error("peer message too large: " + std::to_string(len));
    }
    if (len == 0) {
        msg.type = MessageType::KeepAlive;
        co_return msg;
    }

    uint8_t id;
    co_await conn.recv_into(&id, 1);
    msg.type = static_cast<MessageType>(id);

    switch (msg.type) {
    case MessageType::Choke:
    case MessageType::Unchoke:
    case MessageType::Interested:
    case MessageType::Not_Interested:
        if (len != 1) {
            throw std::runtime_error("malformed choke/interested message");
        }
        spdlog::debug("[{}] Recv id={}", tag, (int)msg.type);
        co_return msg;

    case MessageType::Have: {
        if (len != 5) {
            throw std::runtime_error("malformed have message");
        }
        auto b = co_await conn.recv_exact(4);
        msg.index = read_be32(b.data());
        spdlog::debug("[{}] Recv Have piece={}", tag, msg.index);
        co_return msg;
    }

    case MessageType::Bitfield:
        msg.data = co_await conn.recv_exact(len - 1);
        spdlog::debug("[{}] Recv Bitfield ({} bytes)", tag, msg.data.size());
        co_return msg;

    case MessageType::Request:
    case MessageType::Cancel: {
        if (len != 13) {
            throw std::runtime_error("malformed request/cancel message");
        }
        auto b = co_await conn.recv_exact(12);
        msg.index = read_be32(b.data());
        msg.begin = read_be32(b.data() + 4);
        msg.length = read_be32(b.data() + 8); // для Request/Cancel -- запрошенная длина
        spdlog::debug("[{}] Recv {} index={} begin={} length={}", tag,
                      msg.type == MessageType::Request ? "Request" : "Cancel", msg.index,
                      msg.begin, msg.length);
        co_return msg;
    }

    case MessageType::Piece: {
        if (len < 9) { // иначе len - 9 уходит в ~4 миллиарда
            throw std::runtime_error("malformed piece message");
        }
        auto b = co_await conn.recv_exact(8);
        msg.index = read_be32(b.data());
        msg.begin = read_be32(b.data() + 4);
        msg.data = co_await conn.recv_exact(len - 9);
        spdlog::debug("[{}] Recv Piece index={} begin={} size={}", tag, msg.index,
                      msg.begin, msg.data.size());
        co_return msg;
    }

    default:
        break;
    }

    spdlog::debug("[{}] Recv unknown id={}, skipping {} bytes", tag, (int)msg.type,
                  len - 1);
    co_await conn.recv_exact(len - 1);
    co_return msg;
}

// ───────────────────────────── создание ─────────────────────────────

awaitable<std::shared_ptr<PeerConn>> PeerConn::connect(asio::io_context &ioc, Peer p,
                                                       TorrentState &ts, PeerHooks hooks) {
    AsyncConn c = co_await AsyncConn::connect(ioc, p);
    co_return std::make_shared<PeerConn>(p, std::move(c), ts, false, std::move(hooks));
}

std::shared_ptr<PeerConn> PeerConn::accepted(tcp::socket sock, Peer p, TorrentState &ts,
                                             PeerHooks hooks) {
    return std::make_shared<PeerConn>(p, AsyncConn::from_socket(std::move(sock)), ts, true,
                                      std::move(hooks));
}

awaitable<bool> PeerConn::do_handshake() {
    co_await conn.send(
        wire::handshake(torrent_state.torrent.info_hash_raw, torrent_state.client_id));

    if (incoming) {
        // handshake пира уже прочитан и проверен Listener'ом (по нему он нашёл торрент)
        co_return true;
    }

    auto resp = co_await conn.recv_exact(68);
    if (!wire::handshake_protocol_ok(resp.data()))
        co_return false;
    if (wire::handshake_info_hash(resp.data()) != torrent_state.torrent.info_hash_raw)
        co_return false;
    co_return true;
}

awaitable<std::optional<Message>>
PeerConn::recv_message_timeout(std::chrono::seconds timeout) {
    // Обрыв соединения (EOF, reset) пробрасывается сразу. С operator|| из asio мы
    // узнавали о нём только по таймеру, то есть через 180 секунд.
    co_return co_await race::with_timeout(read_wire_message(conn, peer.str()), timeout);
}

// ───────────────────────────── очередь отправки ─────────────────────────────

void PeerConn::push_out(Out o) {
    out_queue_bytes += o.data.size();
    out_queue.push_back(std::move(o));
    out_signal.cancel(); // разбудить писателя (если он спит)
}

void PeerConn::enqueue(std::string data) {
    Out o;
    o.data = std::move(data);
    push_out(std::move(o));
}

void PeerConn::set_choking(bool choke) {
    if (choke == am_choking)
        return;
    am_choking = choke;
    if (choke) {
        // По протоколу choke отменяет все запросы пира: неотправленные блоки не шлём.
        for (auto it = out_queue.begin(); it != out_queue.end();) {
            if (it->is_piece) {
                out_queue_bytes -= it->data.size();
                it = out_queue.erase(it);
            } else {
                ++it;
            }
        }
        enqueue(wire::choke());
    } else {
        enqueue(wire::unchoke());
    }
    spdlog::info("[{}] {} peer", peer.str(), choke ? "Choking" : "Unchoking");
}

void PeerConn::cancel_queued(uint32_t index, uint32_t begin, uint32_t length) {
    for (auto it = out_queue.begin(); it != out_queue.end(); ++it) {
        if (it->is_piece && it->index == index && it->begin == begin &&
            it->length == length) {
            out_queue_bytes -= it->data.size();
            out_queue.erase(it);
            return;
        }
    }
}

awaitable<void> PeerConn::writer() {
    auto cs = co_await asio::this_coro::cancellation_state;
    for (;;) {
        while (out_queue.empty()) {
            out_signal.expires_at(asio::steady_timer::time_point::max());
            asio::error_code ec;
            co_await out_signal.async_wait(asio::redirect_error(asio::use_awaitable, ec));
            // ec == operation_aborted -- это и наш "проснись" (enqueue), и отмена
            // всей группы корутин; отличаем по состоянию отмены.
            if (cs.cancelled() != asio::cancellation_type::none)
                co_return;
        }
        Out o = std::move(out_queue.front());
        out_queue.pop_front();
        out_queue_bytes -= o.data.size();

        co_await conn.send(o.data);
        last_write = std::chrono::steady_clock::now();
        if (o.is_piece) {
            uploaded_to_peer += o.length;
            torrent_state.uploaded_bytes += o.length;
        }
    }
}

awaitable<void> PeerConn::housekeeper() {
    asio::steady_timer t(co_await asio::this_coro::executor);
    for (;;) {
        t.expires_after(5s);
        co_await t.async_wait(asio::use_awaitable);
        const auto now = std::chrono::steady_clock::now();

        if (out_queue.empty() && now - last_write > KEEPALIVE_EVERY) {
            enqueue(wire::keep_alive());
        }

        // Если мы простаиваем, а у пира появилось что-то нужное (кусок освободили:
        // другой пир отвалился/choke'нул нас/кусок завис), сами просим. Иначе
        // простаивающее соединение узнает об этом только по входящему событию.
        if (current_piece < 0 && !torrent_state.is_done() && !bitfield.empty()) {
            const size_t n = std::min(bitfield.size(), torrent_state.pieces.size());
            bool wants = false;
            for (size_t i = 0; i < n && !wants; i++) {
                wants = bitfield[i] && torrent_state.pieces[i].state == PieceStatus::State::Missing;
            }
            if (wants) {
                downloaded_all_what_can = false;
                if (!am_interested) {
                    am_interested = true;
                    send_interested();
                }
                try_request();
            }
        }

        // Ни нам от пира, ни ему от нас ничего не нужно -- не держим слот.
        const bool useless =
            !peer_interested && (torrent_state.is_done() || downloaded_all_what_can);
        if (useless && now - opened_at > USELESS_AFTER) {
            spdlog::info("[{}] Nothing to exchange, closing", peer.str());
            nothing_to_do = true;
            co_return;
        }
    }
}

// ───────────────────────────── состояние ─────────────────────────────

void PeerConn::release_current_piece() {
    if (current_piece >= 0) {
        torrent_state.release_piece(static_cast<size_t>(current_piece), this);
        current_piece = -1;
    }
}

bool PeerConn::peer_is_seed() const {
    return !bitfield.empty() &&
           std::all_of(bitfield.begin(), bitfield.end(), [](bool b) { return b; });
}

void PeerConn::send_bitfield_if_any() {
    const size_t n = torrent_state.pieces.size();
    std::string bits((n + 7) / 8, '\0');
    bool any = false;
    for (size_t i = 0; i < n; i++) {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[i].mut);
        if (torrent_state.pieces[i].state == PieceStatus::State::Done) {
            bits[i / 8] |= static_cast<char>(0x80 >> (i % 8));
            any = true;
        }
    }
    // Пустой bitfield слать не обязательно (BEP 3)
    if (any) {
        enqueue(wire::bitfield(bits));
    }
}

void PeerConn::on_exit() {
    release_current_piece();
    out_queue.clear();
    out_queue_bytes = 0;
    if (opened && hooks.on_close) {
        hooks.on_close(*this);
    }
}

bool PeerConn::request_next_piece() {
    if (current_piece >= 0) {
        return true; // уже что-то качаем у этого пира, не дублируем запросы
    }
    // выбор и пометка Downloading -- одним атомарным действием
    int piece_idx = torrent_state.claim_next_missing_piece(bitfield, this);
    if (piece_idx < 0) {
        return false; // нечего качать у этого пира
    }
    current_piece = piece_idx;
    const uint32_t total = torrent_state.pieces[piece_idx].total_size;
    // TODO (следующий шаг): скользящее окно запросов вместо "весь кусок сразу"
    for (uint32_t off = 0; off < total; off += wire::BLOCK_SIZE) {
        enqueue(wire::request(piece_idx, off, std::min(wire::BLOCK_SIZE, total - off)));
    }
    return true;
}

// Просим следующий кусок. Если у пира для нас ничего нет -- снимаем интерес.
void PeerConn::try_request() {
    if (peer_choking || torrent_state.is_done())
        return;
    if (request_next_piece()) {
        downloaded_all_what_can = false;
        if (!am_interested) {
            am_interested = true;
            send_interested();
        }
        return;
    }
    downloaded_all_what_can = true;
    if (am_interested) {
        am_interested = false;
        enqueue(wire::not_interested());
    }
}

// ───────────────────────────── скачивание ─────────────────────────────

void PeerConn::handle_piece(const Message &msg) {
    if (msg.index >= torrent_state.pieces.size()) {
        return;
    }
    bool piece_complete = false;
    std::vector<uint8_t> completed_buffer;
    {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        auto &piece = torrent_state.pieces[msg.index];
        // принимаем блоки только для куска, который качаем именно мы
        if (piece.state != PieceStatus::State::Downloading || piece.owner != this) {
            return;
        }
        if (piece.buffer.empty()) {
            piece.buffer.resize(piece.total_size);
        }
        if (msg.data.size() + msg.begin > piece.buffer.size()) {
            return;
        }

        std::copy(msg.data.begin(), msg.data.end(), piece.buffer.data() + msg.begin);
        piece.last_interacted = std::chrono::steady_clock::now();
        piece.downloaded += msg.data.size();
        if (piece.downloaded >= piece.total_size) {
            piece_complete = true;
            completed_buffer = std::move(piece.buffer);
            piece.buffer.clear();
            // пока идёт sha1 и запись -- блоки для этого куска больше не принимаем
            piece.state = PieceStatus::State::Verifying;
        }
    }
    if (!piece_complete) {
        return;
    }

    auto reset_piece = [&]() {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        auto &piece = torrent_state.pieces[msg.index];
        piece.state = PieceStatus::State::Missing;
        piece.owner = nullptr;
        piece.downloaded = 0;
    };

    std::string hashsum = sha1(completed_buffer);
    if (hashsum != torrent_state.torrent.info.pieces.at(msg.index)) {
        spdlog::error("[{}] Wrong SHA1 for piece {}", peer.str(), msg.index);
        reset_piece();
        return;
    }

    const uint64_t global_offset =
        static_cast<uint64_t>(msg.index) * torrent_state.torrent.info.piece_length;
    // Результат записи нельзя игнорировать: при нехватке места / частичной записи
    // кусок всё равно был бы помечен Done и в файле осталась бы дыра.
    if (!torrent_state.write_range(global_offset, completed_buffer.data(),
                                   completed_buffer.size())) {
        spdlog::error("[{}] Disk write failed for piece {}", peer.str(), msg.index);
        reset_piece();
        throw std::runtime_error("disk write failed");
    }

    {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        torrent_state.pieces[msg.index].state = PieceStatus::State::Done;
    }
    if (msg.index < downloaded.size()) {
        downloaded[msg.index] = true;
        if (downloaded == bitfield) {
            downloaded_all_what_can = true;
        }
    }
    spdlog::info("[{}] Piece {} written to disk", peer.str(), msg.index);
    // рой разошлёт Have остальным пирам
    if (hooks.on_piece_done) {
        hooks.on_piece_done(*this, msg.index);
    }
}

// ───────────────────────────── отдача ─────────────────────────────

void PeerConn::handle_request(const Message &msg) {
    if (am_choking) {
        return; // пир choke'нут: его запросы игнорируем (так по протоколу)
    }
    // Поля приходят от удалённого пира -- проверяем, иначе чтение за границами.
    if (msg.index >= torrent_state.pieces.size() || msg.length == 0 ||
        msg.length > MAX_REQUEST_LEN ||
        static_cast<uint64_t>(msg.begin) + msg.length >
            torrent_state.pieces[msg.index].total_size) {
        throw std::runtime_error("invalid block request from peer");
    }
    {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        if (torrent_state.pieces[msg.index].state != PieceStatus::State::Done) {
            return; // этого куска у нас (ещё) нет
        }
    }
    if (out_queue_bytes > MAX_UPLOAD_QUEUE) {
        throw std::runtime_error("peer flooded us with requests");
    }

    std::vector<uint8_t> block;
    if (!torrent_state.read_block(msg.index, msg.begin, msg.length, block)) {
        spdlog::error("[{}] Cannot read block {}:{}+{} from disk", peer.str(), msg.index,
                      msg.begin, msg.length);
        return;
    }
    Out o;
    o.data = wire::piece(msg.index, msg.begin, block.data(), block.size());
    o.is_piece = true;
    o.index = msg.index;
    o.begin = msg.begin;
    o.length = msg.length;
    push_out(std::move(o));
}

// ───────────────────────────── основной цикл ─────────────────────────────

awaitable<void> PeerConn::reader() {
    for (;;) {
        auto msg_opt = co_await recv_message_timeout(PEER_IDLE_TIMEOUT);
        if (!msg_opt) {
            spdlog::warn("[{}] Peer idle for {}s, dropping", peer.str(),
                         PEER_IDLE_TIMEOUT.count());
            co_return;
        }
        Message msg = std::move(*msg_opt);
        switch (msg.type) {
        case MessageType::KeepAlive:
            break;

        case MessageType::Choke:
            peer_choking = true;
            spdlog::info("[{}] Choked", peer.str());
            // пир отбросил наши запросы, кусок отсюда не дойдёт -- отдаём его другим
            release_current_piece();
            break;

        case MessageType::Unchoke:
            peer_choking = false;
            spdlog::info("[{}] Unchoked", peer.str());
            try_request();
            break;

        case MessageType::Interested:
            peer_interested = true;
            if (hooks.on_interest)
                hooks.on_interest(*this);
            break;

        case MessageType::Not_Interested:
            peer_interested = false;
            if (hooks.on_interest)
                hooks.on_interest(*this);
            break;

        case MessageType::Have: {
            // Пир мог не прислать bitfield (у него ничего не было) -- тогда
            // Have надо учитывать так же.
            const size_t total = torrent_state.pieces.size();
            if (bitfield.size() < total) {
                bitfield.resize(total, false);
                downloaded.resize(total, false);
            }
            if (msg.index < total && !bitfield[msg.index]) {
                bitfield[msg.index] = true;
                const bool we_need_it =
                    torrent_state.pieces[msg.index].state == PieceStatus::State::Missing;
                downloaded[msg.index] = !we_need_it;
                if (we_need_it) {
                    downloaded_all_what_can = false;
                    if (!am_interested) {
                        am_interested = true;
                        send_interested();
                    }
                    try_request();
                }
            }
            break;
        }

        case MessageType::Bitfield: {
            const size_t total = torrent_state.pieces.size();
            // Длина bitfield обязана быть ровно ceil(pieces/8).
            if (msg.data.size() != (total + 7) / 8) {
                spdlog::warn("[{}] Bad bitfield length {} (expected {}), dropping peer",
                             peer.str(), msg.data.size(), (total + 7) / 8);
                co_return;
            }
            bitfield.clear();
            downloaded.clear();
            bitfield.reserve(total);
            downloaded.reserve(total);
            for (size_t i = 0; i < total; i++) {
                const bool has = (msg.data[i / 8] >> (7 - i % 8)) & 1;
                bitfield.push_back(has);
                downloaded.push_back(has && torrent_state.pieces[i].state !=
                                                PieceStatus::State::Missing);
            }
            if (bitfield == downloaded) {
                downloaded_all_what_can = true;
                break;
            }
            spdlog::info("[{}] Got bitfield", peer.str());
            downloaded_all_what_can = false;
            // Заявляем интерес сразу, не дожидаясь unchoke: большинство клиентов
            // вообще не снимают choke с тех, кто не interested.
            if (!am_interested) {
                am_interested = true;
                send_interested();
            }
            try_request();
            break;
        }

        case MessageType::Piece: {
            if (msg.index >= torrent_state.pieces.size()) {
                break; // мусорный индекс от пира
            }
            downloaded_from_peer += msg.data.size();
            torrent_state.received_bytes += msg.data.size();
            handle_piece(msg);

            if (current_piece == static_cast<int>(msg.index)) {
                bool still_mine;
                {
                    std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
                    const auto &p = torrent_state.pieces[msg.index];
                    still_mine =
                        p.state == PieceStatus::State::Downloading && p.owner == this;
                }
                // Кусок собран (Done), не сошёлся sha1 (Missing) или у нас его
                // отобрали по таймауту -- в любом случае он больше не наш.
                if (!still_mine) {
                    current_piece = -1;
                }
            }
            if (current_piece < 0) {
                try_request();
            }
            break;
        }

        case MessageType::Request:
            handle_request(msg);
            break;

        case MessageType::Cancel:
            cancel_queued(msg.index, msg.begin, msg.length);
            break;

        default:
            spdlog::debug("[{}] Unknown msg type={}", peer.str(), (int)msg.type);
            break;
        }
    }
}

awaitable<void> PeerConn::run() {
    // при любом выходе (ошибка, таймаут, отмена) отдаём недокачанный кусок обратно,
    // выписываемся из роя и чистим очередь
    defer({ on_exit(); });

    {
        auto hs = co_await race::with_timeout(do_handshake(), HANDSHAKE_TIMEOUT);
        if (!hs || !*hs) {
            spdlog::warn("[{}] Handshake failed or timed out", peer.str());
            co_return;
        }
    }
    handshook = true;
    spdlog::info("[{}] Handshake OK ({})", peer.str(), incoming ? "incoming" : "outgoing");

    opened = true;
    opened_at = last_write = std::chrono::steady_clock::now();
    // Регистрируемся в рое и сразу, без пауз, ставим bitfield первым в очередь:
    // так Have от других соединений гарантированно пойдёт после него.
    if (hooks.on_open) {
        hooks.on_open(*this);
    }
    send_bitfield_if_any();

    // Любая из трёх корутин завершилась (в том числе ошибкой) -- останавливаем остальные.
    co_await race::first_of(reader(), race::first_of(writer(), housekeeper()));
    spdlog::info("[{}] Finish", peer.str());
}
