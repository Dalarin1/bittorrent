#include <chrono>
#include "async.hpp"
#include "defer.hpp"
#include <asio/experimental/awaitable_operators.hpp>

using namespace asio::experimental::awaitable_operators;
using namespace std::chrono_literals;

// Пир может молчать долго (особенно если он нас choke'нул): keep-alive по
// спецификации приходит раз в ~2 минуты. Раньше тут было 3 секунды, из-за чего
// почти любое соединение рвалось, не успев начать раздачу.
static constexpr auto PEER_IDLE_TIMEOUT = 180s;
// Без этих таймаутов мёртвый пир из списка трекера держит слот минуты
// (системный таймаут connect: ~2 мин на Linux, ~21 с на Windows).
static constexpr auto CONNECT_TIMEOUT = 10s;
static constexpr auto HANDSHAKE_TIMEOUT = 15s;
// Верхняя граница длины сообщения от пира. Раньше длина не проверялась вообще:
// пир мог прислать 0xFFFFFFFF и заставить нас выделить 4 ГБ.
static constexpr uint32_t MAX_PEER_MESSAGE = 4 * 1024 * 1024;

awaitable<AsyncConn> AsyncConn::connect(asio::io_context &ctx, Peer peer) {
    AsyncConn c(ctx);
    asio::ip::tcp::endpoint ep(asio::ip::address_v4(peer.ntohl_ip()), peer.port);

    auto timer = asio::steady_timer(co_await asio::this_coro::executor);
    timer.expires_after(CONNECT_TIMEOUT);

    auto result = co_await ([&]() -> awaitable<bool> {
        co_await c.sock.async_connect(ep, asio::use_awaitable);
        co_return true;
    }() || [&]() -> awaitable<bool> {
        co_await timer.async_wait(asio::use_awaitable);
        co_return false;
    }());
    if (result.index() == 1) {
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

awaitable<std::shared_ptr<PeerConn2>> PeerConn2::create(asio::io_context &ioc, Peer p,
                                                        TorrentState &ts) {
    if (ts.is_done()) {
        throw std::runtime_error("TorrentState is done, abort connection");
    }
    auto c = std::make_shared<PeerConn2>(
        PeerConn2{p, co_await AsyncConn::connect(ioc, p), ts});
    co_return c;
}

awaitable<bool> PeerConn2::do_handshake() {
    // отправляем
    std::string hs;
    hs.reserve(68);
    hs += static_cast<char>(19);
    hs += "BitTorrent protocol";
    hs += std::string(8, '\0');

    // if DHT
    // reserved-байты -- это hs[20..27]; hs[0..19] это длина + "BitTorrent protocol".
    // Раньше тут было hs[7] / hs[4], то есть портилась строка протокола и
    // хендшейк отвергался бы всеми пирами.
#ifdef DHT_ENABLED
    hs[20 + 7] |= 0x01; // BEP 5: DHT
#endif
    // if FPEX
#ifdef PEX_ENABLED
    hs[20 + 5] |= 0x10; // BEP 10: extension protocol (нужен для PEX)
#endif

    for (int i = 0; i < 20; i++)
        hs += static_cast<char>(torrent_state.torrent.info_hash_raw[i]);
    hs += torrent_state.client_id;
    co_await conn.send(hs);

    // получаем
    auto resp = co_await conn.recv_exact(68);

    if (resp[0] != 19)
        co_return false;
    if (std::string(resp.begin() + 1, resp.begin() + 20) != "BitTorrent protocol")
        co_return false;
#ifdef DHT_ENABLE
    // check if resp.reserved[7] & 0x01 == 1
#endif
#ifdef PEX_ENABLE
    // check if resp.reserved[7] & 0x04 == 1
#endif
    for (int i = 0; i < 20; i++)
        if (resp[28 + i] != torrent_state.torrent.info_hash_raw[i])
            co_return false;

    co_return true;
}

awaitable<Message> PeerConn2::recv_message() {
    auto buf4 = co_await conn.recv_exact(4);
    uint32_t len = ntohl(*reinterpret_cast<uint32_t *>(buf4.data()));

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
    msg.type = (MessageType)id;

    if (msg.type == MessageType::Choke || msg.type == MessageType::Unchoke ||
        msg.type == MessageType::Interested || msg.type == MessageType::Not_Interested) {
        if (len != 1) {
            throw std::runtime_error("malformed choke/interested message");
        }
        spdlog::debug("[{}] Recv id={}", peer.str(), (int)msg.type);
        co_return msg;
    }

    if (msg.type == MessageType::Have) {
        if (len != 5) {
            throw std::runtime_error("malformed have message");
        }
        uint32_t b;
        co_await conn.recv_into(&b, 4);
        msg.index = ntohl(b);

        spdlog::debug("[{}] Recv Have piece={}", peer.str(), msg.index);
        co_return msg;
    }

    if (msg.type == MessageType::Bitfield) {
        msg.data = co_await conn.recv_exact(msg.length - 1);
        spdlog::debug("[{}] Recv Bitfield ({} bytes)", peer.str(), msg.data.size());
        co_return msg;
    }

    if (msg.type == MessageType::Piece) {
        if (len < 9) { // иначе len - 9 уходит в ~4 миллиарда
            throw std::runtime_error("malformed piece message");
        }
        uint32_t idx, beg;
        co_await conn.recv_into(&idx, 4);
        co_await conn.recv_into(&beg, 4);

        msg.index = ntohl(idx);
        msg.begin = ntohl(beg);
        msg.data = co_await conn.recv_exact(msg.length - 9);

        spdlog::debug("[{}] Recv Piece index={} begin={} size={}", peer.str(), msg.index,
                      msg.begin, msg.data.size());

        co_return msg;
    }

    spdlog::debug("[{}] Recv unknown id={}, skipping {} bytes", peer.str(), (int)msg.type,
                  len - 1);

    co_await conn.recv_exact(msg.length - 1);
    co_return msg;
}

awaitable<void> PeerConn2::send_interested() {
    std::string buf = u32_to_str(1);
    buf += static_cast<char>(2);
    co_await conn.send(buf);
}

awaitable<void> PeerConn2::send_not_interested() {
    std::string buf = u32_to_str(1);
    buf += static_cast<char>(3);
    co_await conn.send(buf);
}

awaitable<void> PeerConn2::send_keep_alive() {
    std::string buf(4, '\0');
    co_await conn.send(buf);
}

awaitable<void> PeerConn2::send_request(uint32_t index, uint32_t begin, uint32_t length) {
    spdlog::debug("[{}] Requesting piece {} at {}, length = {}", peer.str(), index, begin,
                  length);
    std::string req = u32_to_str(13);
    req += static_cast<char>(6);
    req += u32_to_str(index);
    req += u32_to_str(begin);
    req += u32_to_str(length);
    co_await conn.send(req);
}

awaitable<void> PeerConn2::send_bitfield() {
    size_t num_pieces = torrent_state.torrent.info.pieces.size();
    size_t num_bytes = (num_pieces + 7) / 8;
    std::string payload(num_bytes, '\0');
    std::string msg = u32_to_str(1 + num_bytes);
    msg += static_cast<char>(5);
    msg += payload;
    co_await conn.send(msg);
}

awaitable<void> PeerConn2::send_have(uint32_t index) {
    std::string payload;
    payload += u32_to_str(5);
    payload += static_cast<char>(4);
    payload += u32_to_str(index);
    co_await conn.send(payload);
}

awaitable<void> PeerConn2::send_unchoke() {
    std::string buf = u32_to_str(1);
    buf += static_cast<char>(1);
    co_await conn.send(buf);
}

void PeerConn2::release_current_piece() {
    if (current_piece >= 0) {
        torrent_state.release_piece(static_cast<size_t>(current_piece), this);
        current_piece = -1;
    }
}

awaitable<void> PeerConn2::handle_piece(const Message &msg) {
    if (msg.index >= torrent_state.pieces.size()) {
        co_return;
    }
    bool piece_complete = false;
    std::vector<uint8_t> completed_buffer;
    {
        // TODO заменить TorrentState::pieces_mutex на отдельный мьютекс для каждого
        // куска, ибо ваще
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        auto &piece = torrent_state.pieces[msg.index];
        // принимаем блоки только для куска, который качаем именно мы
        if (piece.state != PieceStatus::State::Downloading || piece.owner != this) {
            co_return;
        }
        if (piece.buffer.empty()) {
            piece.buffer.resize(piece.total_size);
        }
        if (msg.data.size() + msg.begin > piece.buffer.size()) {
            co_return;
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
        co_return;
    }

    std::string hashsum = sha1(completed_buffer);
    if (hashsum != torrent_state.torrent.info.pieces.at(msg.index)) {
        spdlog::error("[{}] Wrong SHA1 for piece {}", peer.str(), msg.index);
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        auto &piece = torrent_state.pieces[msg.index];
        piece.state = PieceStatus::State::Missing;
        piece.owner = nullptr;
        piece.downloaded = 0;
        co_return;
    }

    size_t global_offset = msg.index * torrent_state.torrent.info.piece_length;
    size_t remain = completed_buffer.size();
    size_t buf_offset = 0;

    auto it = torrent_state.torfiles.lower_bound(global_offset);
    if (it != torrent_state.torfiles.begin())
        --it;
    while (remain > 0 && it != torrent_state.torfiles.end()) {
        TorFile &tf = **it;
        size_t file_offset = global_offset - tf.global_offset;
        size_t to_write = std::min(remain, tf.size - file_offset);

        spdlog::debug("[{}] Writing {} bytes in {}, pos: {}", peer.str(), to_write,
                      tf.path.string(), file_offset);
#ifdef USING_SFILE
        // Результат write() раньше игнорировался: при нехватке места / частичной
        // записи кусок всё равно помечался Done и в файле оставалась дыра.
        if (to_write > 0 &&
            !tf.descriptor.write(
                reinterpret_cast<const char *>(completed_buffer.data() + buf_offset),
                to_write, file_offset)) {
            spdlog::error("[{}] Disk write failed for piece {} ({})", peer.str(),
                          msg.index, tf.path.string());
            {
                std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
                auto &piece = torrent_state.pieces[msg.index];
                piece.state = PieceStatus::State::Missing;
                piece.owner = nullptr;
                piece.downloaded = 0;
            }
            throw std::runtime_error("disk write failed");
        }
#else
        {
            std::lock_guard<std::mutex> flock(tf.mut); // мьютекс только на этот файл

            tf.descriptor.seekp(file_offset, std::ios::beg);
            tf.descriptor.write(
                reinterpret_cast<const char *>(completed_buffer.data() + buf_offset),
                to_write);
            tf.descriptor.flush();
        }

#endif

        remain -= to_write;
        buf_offset += to_write;
        global_offset += to_write;
        it++;
    }

    // ШАГ 4: помечаем Done под pieces_mutex
    {
        std::lock_guard<std::mutex> lock(torrent_state.pieces[msg.index].mut);
        torrent_state.pieces[msg.index].state = PieceStatus::State::Done;
    }
    downloaded[msg.index] = true;
    if (downloaded == bitfield) {
        downloaded_all_what_can = true;
    }
    spdlog::info("[{}] Piece {} written to disk", peer.str(), msg.index);
}

awaitable<std::optional<Message>>
PeerConn2::recv_message_timeout(std::chrono::seconds timeout) {

    auto ex = co_await asio::this_coro::executor;
    auto timer = asio::steady_timer(ex);
    timer.expires_after(timeout);

    using Opt = std::optional<Message>;

    auto result = co_await ([&]() -> awaitable<Opt> {
        co_return co_await recv_message();
    }() || [&]() -> awaitable<Opt> {
        co_await timer.async_wait(asio::use_awaitable);
        co_return std::nullopt;
    }());

    if (result.index() == 1)
        co_return std::nullopt;
    co_return std::move(std::get<0>(result));
}

awaitable<void> PeerConn2::run() {
    // при любом выходе (ошибка, таймаут, отмена) отдаём недокачанный кусок обратно
    defer({ release_current_piece(); });

    {
        auto hs_timer = asio::steady_timer(co_await asio::this_coro::executor);
        hs_timer.expires_after(HANDSHAKE_TIMEOUT);
        auto hs = co_await ([&]() -> awaitable<bool> {
            co_return co_await do_handshake();
        }() || [&]() -> awaitable<bool> {
            co_await hs_timer.async_wait(asio::use_awaitable);
            co_return false;
        }());
        if (hs.index() == 1 || !std::get<0>(hs)) {
            spdlog::warn("[{}] Handshake failed or timed out", peer.str());
            co_return;
        }
    }
    spdlog::info("[{}] Handshake OK", peer.str());

    while (!torrent_state.is_done() || !downloaded_all_what_can) {
        auto msg_opt = co_await recv_message_timeout(PEER_IDLE_TIMEOUT);
        if (!msg_opt) {
            spdlog::warn("[{}] Peer idle for {}s, dropping", peer.str(),
                         PEER_IDLE_TIMEOUT.count());
            co_return;
        }
        Message msg = std::move(*msg_opt);
        switch (msg.type) {
        case MessageType::KeepAlive:
            co_await send_keep_alive();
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
            if (am_interested) {
                co_await request_next_piece();
            } else {
                am_interested = true;
                co_await send_interested();
                co_await request_next_piece();
            }
            break;

        case MessageType::Have: {
            // Пир мог не прислать bitfield (у него ничего не было) -- тогда
            // раньше Have молча игнорировался и мы никогда не узнавали о его кусках.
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
                        co_await send_interested();
                    }
                    if (!peer_choking && current_piece < 0) {
                        co_await request_next_piece();
                    }
                }
            }
            break;
        }

        case MessageType::Bitfield: {
            const size_t total = torrent_state.pieces.size();
            // Длина bitfield обязана быть ровно ceil(pieces/8). Раньше слишком
            // длинный bitfield приводил к чтению pieces[] за границей массива.
            if (msg.data.size() != (total + 7) / 8) {
                spdlog::warn("[{}] Bad bitfield length {} (expected {}), dropping peer",
                             peer.str(), msg.data.size(), (total + 7) / 8);
                co_return;
            }
            bitfield.clear();
            downloaded.clear(); // раньше при повторном bitfield копилось старое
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
            // Заявляем интерес сразу, не дожидаясь unchoke: большинство клиентов
            // вообще не снимают choke с тех, кто не interested.
            if (!am_interested) {
                am_interested = true;
                co_await send_interested();
            }
            if (!peer_choking) {
                co_await request_next_piece();
            }
            break;
        }

        case MessageType::Piece: {
            if (msg.index >= torrent_state.pieces.size()) {
                break; // мусорный индекс от пира
            }
            co_await handle_piece(msg);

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

            if (current_piece < 0 && !peer_choking && am_interested) {
                if (!co_await request_next_piece()) {
                    spdlog::info("Downloaded all what could from [{}]", peer.str());
                    downloaded_all_what_can = true;
                }
            }
            break;
        }

        default:
            spdlog::debug("[{}] Unknown msg type={}", peer.str(), (int)msg.type);
            break;
        }
    }

    // убираем вклад этого пира из ордерера
    // if (!bitfield.empty()) {
    //     std::lock_guard lock(torrent_state.pieces_mutex);
    //     torrent_state.piece_orderer.remove_bitfield(bitfield);
    // }

    spdlog::info("[{}] Finish", peer.str());
}

awaitable<bool> PeerConn2::request_next_piece() {
    if (current_piece >= 0) {
        co_return true; // уже что-то качаем у этого пира, не дублируем запросы
    }
    // выбор и пометка Downloading -- одним атомарным действием, иначе два потока
    // могли взять один и тот же кусок
    int piece_idx = torrent_state.claim_next_missing_piece(bitfield, this);
    if (piece_idx < 0) {
        co_return false;
    } // нечего качать у этого пира
    current_piece = piece_idx;
    if (torrent_state.pieces[piece_idx].total_size <= 16384) {
        co_await send_request(piece_idx, 0, torrent_state.pieces[piece_idx].total_size);
        co_return true;
    }
    // отправлять максимум по 10 кусков по 16 кб максимум
    for (size_t i = 0; i < torrent_state.pieces[piece_idx].total_size; i += 16384) {
        co_await send_request(
            piece_idx, i,
            std::min((size_t)(torrent_state.pieces[piece_idx].total_size - i),
                     (size_t)(16384)));
    }
    co_return true;
    // co_await send_request(piece, 0, 16384);
}
