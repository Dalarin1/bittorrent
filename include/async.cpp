#include <chrono>
#include "async.hpp"
#include "disk.hpp"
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
static constexpr size_t REQUEST_WINDOW = 8;
static constexpr auto BLOCK_REQUEST_TIMEOUT = 30s;
// Отдача: самый большой блок, который мы согласны отдать за один Request
static constexpr uint32_t MAX_REQUEST_LEN = 128 * 1024;
// Сколько неотправленных данных можно накопить для одного пира. Нормальный пир
// держит ~250 запросов по 16 КиБ (4 МиБ); больше -- значит нас заливают запросами.
static constexpr size_t MAX_UPLOAD_QUEUE = 4 * 1024 * 1024;
static constexpr size_t MAX_OUT_MESSAGES = 2048;

// Мы сами шлём keep-alive, если ничего не писали столько времени
static constexpr auto KEEPALIVE_EVERY = 90s;
// Соединение, где ни нам, ни пиру ничего не нужно, закрываем через это время
static constexpr auto USELESS_AFTER = 60s;

// ───────────────────────────── AsyncConn ─────────────────────────────

awaitable<AsyncConn> AsyncConn::connect(asio::any_io_executor executor, Peer peer) {
    AsyncConn c(executor);
    const auto ep = peer.endpoint();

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
    if (send_cipher) {
        auto ciphertext = data;
        send_cipher->apply(ciphertext.data(), ciphertext.size());
        co_await send_raw(ciphertext);
    } else {
        co_await send_raw(data);
    }
}

awaitable<void> AsyncConn::send_raw(const std::string &data) {
    if (utp)
        co_await utp->write(data.data(), data.size());
    else
        co_await asio::async_write(sock, asio::buffer(data), asio::use_awaitable);
}

void AsyncConn::close() noexcept {
    if (utp) {
        utp->close();
    } else {
        asio::error_code ignored;
        sock.close(ignored);
    }
}

awaitable<std::vector<uint8_t>> AsyncConn::recv_exact(uint64_t n) {
    std::vector<uint8_t> buf(n);
    co_await recv_into(buf.data(), n);
    co_return buf;
}

awaitable<void> AsyncConn::recv_into(void *buf, uint64_t size) {
    const auto copied = std::min<size_t>(size, buffered.size() - buffered_offset);
    auto *destination = static_cast<uint8_t *>(buf);
    if (copied != 0) {
        std::copy_n(buffered.data() + buffered_offset, copied, destination);
        buffered_offset += copied;
        if (buffered_offset == buffered.size()) {
            buffered.clear();
            buffered_offset = 0;
        }
    }
    if (copied == size)
        co_return;
    if (utp)
        co_await utp->read(destination + copied, size - copied);
    else
        co_await asio::async_read(sock, asio::buffer(destination + copied, size - copied), asio::use_awaitable);
    if (receive_cipher)
        receive_cipher->apply(destination + copied, size - copied);
}

// ───────────────────────────── создание ─────────────────────────────

awaitable<std::shared_ptr<PeerConn>> PeerConn::connect(asio::io_context &ioc, Peer p,
                                                       TorrentState &ts, PeerHooks hooks) {
    if (hooks.utp && hooks.transport != PeerTransport::tcp) {
        try {
            auto c = AsyncConn::from_utp(co_await hooks.utp->connect(p.endpoint()));
            auto result = std::make_shared<PeerConn>(p, std::move(c), ts, false, hooks);
            if (hooks.transport == PeerTransport::utp)
                co_return result;
            if (co_await result->establish_handshake()) {
                result->handshook = true;
                co_return result;
            }
        } catch (const std::exception &) {
            if (hooks.transport == PeerTransport::utp)
                throw;
        }
        const auto cancellation = co_await asio::this_coro::cancellation_state;
        if (cancellation.cancelled() != asio::cancellation_type::none)
            throw asio::system_error(asio::error::operation_aborted);
        spdlog::debug("[{}] uTP failed, trying TCP", p.str());
    }
    AsyncConn c = co_await AsyncConn::connect(ioc.get_executor(), p);
    co_return std::make_shared<PeerConn>(p, std::move(c), ts, false, std::move(hooks));
}

std::shared_ptr<PeerConn> PeerConn::accepted(AsyncConn conn, Peer p, TorrentState &ts,
                                             PeerHooks hooks) {
    return std::make_shared<PeerConn>(p, std::move(conn), ts, true,
                                      std::move(hooks));
}

awaitable<bool> PeerConn::do_handshake(bool encrypted) {
    const auto &hash = torrent_state.torrent.info_hash_raw;
    const auto greeting = wire::handshake(hash, torrent_state.client_id);
    if (encrypted)
        co_await conn.start_mse(std::string(hash.begin(), hash.end()), greeting, hooks.encryption);
    else
        co_await conn.send(greeting);

    if (incoming) {
        // handshake пира уже прочитан и проверен Listener'ом (по нему он нашёл торрент)
        co_return true;
    }

    auto resp = co_await conn.recv_exact(68);
    if (!wire::handshake_protocol_ok(resp.data()))
        co_return false;
    if (wire::handshake_info_hash(resp.data()) != torrent_state.torrent.info_hash_raw)
        co_return false;
    if (std::equal(resp.begin() + 48, resp.end(), torrent_state.client_id.begin()))
        co_return false;
    co_return true;
}

awaitable<bool> PeerConn::establish_handshake() {
    if (incoming || hooks.encryption != PeerEncryption::allowed) {
        const auto result = co_await race::with_timeout(
            do_handshake(!incoming && hooks.encryption == PeerEncryption::required), HANDSHAKE_TIMEOUT);
        co_return result.value_or(false);
    }
    try {
        const auto result = co_await race::with_timeout(do_handshake(), HANDSHAKE_TIMEOUT);
        if (result.value_or(false))
            co_return true;
    } catch (const asio::system_error &error) {
        if (error.code() != asio::error::eof && error.code() != asio::error::connection_reset &&
            error.code() != asio::error::broken_pipe)
            throw;
    }
    const auto cancellation = co_await asio::this_coro::cancellation_state;
    if (cancellation.cancelled() != asio::cancellation_type::none)
        co_return false;
    const auto executor = conn.executor();
    const bool was_utp = conn.is_utp();
    conn.close();
    if (was_utp)
        conn = AsyncConn::from_utp(co_await hooks.utp->connect(peer.endpoint()));
    else
        conn = co_await AsyncConn::connect(executor, peer);
    const auto result = co_await race::with_timeout(do_handshake(true), HANDSHAKE_TIMEOUT);
    co_return result.value_or(false);
}

awaitable<std::optional<Message>>
PeerConn::recv_message_timeout(std::chrono::seconds timeout) {
    // Обрыв соединения (EOF, reset) пробрасывается сразу. С operator|| из asio мы
    // узнавали о нём только по таймеру, то есть через 180 секунд.
    co_return co_await race::with_timeout(read_wire_message(conn, peer.str()), timeout);
}

// ───────────────────────────── очередь отправки ─────────────────────────────

void PeerConn::push_out(Out o) {
    if (out_queue.size() >= MAX_OUT_MESSAGES || o.data.size() > MAX_UPLOAD_QUEUE - out_queue_bytes) {
        spdlog::warn("[{}] Peer output queue limit exceeded", peer.str());
        conn.close();
        return;
    }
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
            if (it->kind == Out::Kind::UploadBlock) {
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
        if (it->kind == Out::Kind::UploadBlock && it->index == index && it->begin == begin &&
            it->length == length) {
            out_queue_bytes -= it->data.size();
            out_queue.erase(it);
            return;
        }
    }
}

void PeerConn::cancel_download(uint32_t index, uint32_t begin, uint32_t length) {
    if (current_piece < 0 || index != static_cast<uint32_t>(current_piece))
        return;
    const auto request = find_request(begin);
    if (request != outstanding.end()) {
        if (request->sent) {
            enqueue(wire::cancel(index, begin, length));
        } else {
            for (auto it = out_queue.begin(); it != out_queue.end(); ++it) {
                if (it->kind == Out::Kind::DownloadRequest && it->index == index && it->begin == begin) {
                    out_queue_bytes -= it->data.size();
                    out_queue.erase(it);
                    break;
                }
            }
        }
        outstanding.erase(request);
    }
    const auto &piece = torrent_state.pieces[index];
    if (piece.owner != this && piece.duplicate_owner != this)
        release_current_piece();
    else if (!peer_choking && piece.state == PieceStatus::State::Downloading)
        fill_request_window();
}

awaitable<void> PeerConn::writer() {
    auto cs = co_await asio::this_coro::cancellation_state;
    for (;;) {
        const auto now = std::chrono::steady_clock::now();
        auto wake_at = asio::steady_timer::time_point::max();
        TransferRate *rate = nullptr;
        auto ready = std::find_if(out_queue.begin(), out_queue.end(), [&](const Out &item) {
            rate = nullptr;
            if (item.kind == Out::Kind::DownloadRequest)
                rate = hooks.download_rate;
            else if (item.kind == Out::Kind::UploadBlock)
                rate = hooks.upload_rate;
            if (!rate || rate->next <= now)
                return true;
            wake_at = std::min(wake_at, rate->next);
            return false;
        });
        if (ready == out_queue.end()) {
            out_signal.expires_at(wake_at);
            asio::error_code ec;
            co_await out_signal.async_wait(asio::redirect_error(asio::use_awaitable, ec));
            // ec == operation_aborted -- это и наш "проснись" (enqueue), и отмена
            // всей группы корутин; отличаем по состоянию отмены.
            if (cs.cancelled() != asio::cancellation_type::none)
                co_return;
            continue;
        }
        Out o = std::move(*ready);
        out_queue.erase(ready);
        out_queue_bytes -= o.data.size();

        if (o.kind == Out::Kind::DownloadRequest) {
            // A response can arrive while async_write is still completing.
            auto request = find_request(o.begin);
            if (request == outstanding.end() || current_piece != static_cast<int>(o.index))
                continue;
            request->sent = true;
            request->deadline = std::chrono::steady_clock::now() + BLOCK_REQUEST_TIMEOUT;
        }
        if (rate)
            rate->charge(o.length, now);
        co_await conn.send(o.data);
        last_write = std::chrono::steady_clock::now();
        if (o.kind == Out::Kind::UploadBlock) {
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

        if (std::any_of(outstanding.begin(), outstanding.end(), [now](const BlockRequest &request) {
                return request.deadline <= now;
            }))
            throw std::runtime_error("block request timed out");

        // A piece can become available when another connection releases it.
        if (current_piece < 0 && !bitfield.empty())
            try_request();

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

std::vector<PeerConn::BlockRequest>::iterator PeerConn::find_request(uint32_t begin) {
    return std::find_if(outstanding.begin(), outstanding.end(), [begin](const BlockRequest &request) {
        return request.begin == begin;
    });
}

void PeerConn::release_current_piece() {
    if (current_piece < 0)
        return;

    // Choke cancels requests already sent. Withdraw any still in the writer queue.
    for (auto it = out_queue.begin(); it != out_queue.end();) {
        if (it->kind == Out::Kind::DownloadRequest) {
            out_queue_bytes -= it->data.size();
            it = out_queue.erase(it);
        } else {
            ++it;
        }
    }
    torrent_state.release_piece(static_cast<size_t>(current_piece), this);
    current_piece = -1;
    next_request_offset = 0;
    outstanding.clear();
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
    for (size_t i = 0; i < bitfield.size(); ++i)
        if (bitfield[i])
            --torrent_state.availability[i];
    out_queue.clear();
    out_queue_bytes = 0;
    if (opened && hooks.on_close) {
        hooks.on_close(*this);
    }
}

void PeerConn::fill_request_window() {
    const auto index = static_cast<uint32_t>(current_piece);
    const auto &piece = torrent_state.pieces[index];
    const auto total = piece.total_size;
    while (outstanding.size() < REQUEST_WINDOW && next_request_offset < total) {
        const auto begin = next_request_offset;
        const auto length = std::min(wire::BLOCK_SIZE, total - begin);
        next_request_offset += length;
        if (piece.received_blocks[begin / wire::BLOCK_SIZE])
            continue;
        // Waiting for the session rate limiter is local queue time.
        const auto deadline = hooks.download_rate ? std::chrono::steady_clock::time_point::max()
                                                  : std::chrono::steady_clock::now() + BLOCK_REQUEST_TIMEOUT;
        outstanding.push_back({begin, length, deadline});
        push_out({wire::request(index, begin, length), Out::Kind::DownloadRequest,
                  index, begin, length});
    }
}

void PeerConn::try_request() {
    if (current_piece >= 0)
        return;

    if (!peer_choking)
        current_piece = torrent_state.claim_next_missing_piece(bitfield, this);

    // Stay interested even if another connection owns the remaining piece.
    const auto size = std::min(bitfield.size(), torrent_state.pieces.size());
    bool wants = current_piece >= 0;
    for (size_t i = 0; i < size && !wants; ++i)
        wants = bitfield[i] && torrent_state.pieces[i].state != PieceStatus::State::Done;
    downloaded_all_what_can = !wants;
    if (am_interested != wants) {
        am_interested = wants;
        enqueue(wants ? wire::interested() : wire::not_interested());
    }
    if (current_piece >= 0)
        fill_request_window();
}

// ───────────────────────────── скачивание ─────────────────────────────

awaitable<void> PeerConn::handle_piece(const Message &msg) {
    if (current_piece < 0 || msg.index != static_cast<uint32_t>(current_piece))
        co_return;

    const auto request = find_request(msg.begin);
    if (request == outstanding.end() || !request->sent || msg.data.size() != request->length)
        co_return;

    auto &piece = torrent_state.pieces[msg.index];
    std::vector<uint8_t> completed_buffer;
    {
        std::lock_guard<std::mutex> lock(piece.mut);
        const auto block = msg.begin / wire::BLOCK_SIZE;
        if (piece.state != PieceStatus::State::Downloading ||
            (piece.owner != this && piece.duplicate_owner != this) || piece.received_blocks[block])
            co_return;
        piece.received_blocks[block] = true;
        if (piece.buffer.empty())
            piece.buffer.resize(piece.total_size);

        std::copy(msg.data.begin(), msg.data.end(), piece.buffer.begin() + msg.begin);
        piece.downloaded += request->length;
        downloaded_from_peer += request->length;
        outstanding.erase(request);
        if (piece.downloaded == piece.total_size) {
            completed_buffer = std::move(piece.buffer);
            piece.state = PieceStatus::State::Verifying;
            piece.owner = this;
            piece.duplicate_owner = nullptr;
        }
    }

    if (hooks.on_block)
        hooks.on_block(*this, msg.index, msg.begin, static_cast<uint32_t>(msg.data.size()));
    if (completed_buffer.empty()) {
        fill_request_window();
        co_return;
    }

    // Disconnect on a bad hash so that a different peer can claim this piece.
    // on_exit releases the piece on both hash and disk failures.
    const auto offset = static_cast<uint64_t>(msg.index) * torrent_state.torrent.info.piece_length;
    enum class WriteResult { Ok, BadHash, DiskError };
    const auto result = co_await run_disk(torrent_state.disk, [&, offset] {
        if (sha1(completed_buffer) != torrent_state.torrent.info.pieces[msg.index])
            return WriteResult::BadHash;
        if (!torrent_state.write_range(offset, completed_buffer.data(), completed_buffer.size()))
            return WriteResult::DiskError;
        return WriteResult::Ok;
    });
    if (result == WriteResult::BadHash)
        throw std::runtime_error("Wrong SHA1 for piece " + std::to_string(msg.index));
    if (result == WriteResult::DiskError)
        throw std::runtime_error("Disk write failed for piece " + std::to_string(msg.index));
    std::vector<uint8_t>().swap(completed_buffer);

    {
        std::lock_guard<std::mutex> lock(piece.mut);
        piece.state = PieceStatus::State::Done;
    }
    release_current_piece();
    spdlog::info("[{}] Piece {} written to disk", peer.str(), msg.index);
    if (hooks.on_piece_done)
        hooks.on_piece_done(*this, msg.index);

    try_request();
}

// ───────────────────────────── отдача ─────────────────────────────

awaitable<void> PeerConn::handle_request(const Message &msg) {
    if (am_choking) {
        co_return; // пир choke'нут: его запросы игнорируем (так по протоколу)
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
            co_return; // этого куска у нас (ещё) нет
        }
    }
    std::vector<uint8_t> block;
    const bool read = co_await run_disk(torrent_state.disk, [&] {
        return torrent_state.read_block(msg.index, msg.begin, msg.length, block);
    });
    if (!read) {
        spdlog::error("[{}] Cannot read block {}:{}+{} from disk", peer.str(), msg.index,
                      msg.begin, msg.length);
        co_return;
    }
    if (am_choking)
        co_return;
    Out o;
    o.data = wire::piece(msg.index, msg.begin, block.data(), block.size());
    o.kind = Out::Kind::UploadBlock;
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
            const size_t total = torrent_state.pieces.size();
            if (msg.index < total) {
                if (bitfield.empty())
                    bitfield.resize(total, false);
                if (!bitfield[msg.index]) {
                    bitfield[msg.index] = true;
                    ++torrent_state.availability[msg.index];
                    try_request();
                }
            }
            break;
        }

        case MessageType::Bitfield: {
            const size_t total = torrent_state.pieces.size();
            if (msg.data.size() != (total + 7) / 8) {
                spdlog::warn("[{}] Bad bitfield length {} (expected {}), dropping peer",
                             peer.str(), msg.data.size(), (total + 7) / 8);
                co_return;
            }
            bitfield.resize(total);
            for (size_t i = 0; i < total; ++i) {
                const bool present = (msg.data[i / 8] >> (7 - i % 8)) & 1;
                if (present != bitfield[i]) {
                    if (present)
                        ++torrent_state.availability[i];
                    else
                        --torrent_state.availability[i];
                    bitfield[i] = present;
                }
            }
            spdlog::info("[{}] Got bitfield", peer.str());
            try_request();
            break;
        }

        case MessageType::Piece:
            torrent_state.received_bytes += msg.data.size();
            co_await handle_piece(msg);
            break;

        case MessageType::Request:
            co_await handle_request(msg);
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
        if (!handshook && !(co_await establish_handshake())) {
            spdlog::warn("[{}] Handshake failed or timed out", peer.str());
            co_return;
        }
    }
    handshook = true;
    spdlog::info("[{}] Handshake OK ({}){}", peer.str(), incoming ? "incoming" : "outgoing",
                 conn.encrypted() ? " MSE/PE" : "");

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
