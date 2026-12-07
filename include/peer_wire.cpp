#include "async.hpp"

// Верхняя граница длины сообщения от пира (пир мог прислать 0xFFFFFFFF и заставить
// нас выделить 4 ГБ).
static constexpr uint32_t MAX_PEER_MESSAGE = 256 * 1024;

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
