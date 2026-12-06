#include "udp_tracker.hpp"
#include "race.hpp"

#include <random>

namespace {
using Udp = asio::ip::udp;

void append64(std::string &packet, uint64_t value) {
    packet += u32_to_str(static_cast<uint32_t>(value >> 32));
    packet += u32_to_str(static_cast<uint32_t>(value));
}

uint32_t read32(std::string_view packet, size_t offset) {
    uint32_t value;
    std::memcpy(&value, packet.data() + offset, sizeof(value));
    return ntohl(value);
}

asio::awaitable<std::string> exchange(Udp::socket &socket, const std::string &request,
                                      uint32_t action, uint32_t transaction) {
    co_await socket.async_send(asio::buffer(request), asio::use_awaitable);
    std::array<char, 65536> bytes{};
    for (;;) {
        const auto size = co_await socket.async_receive(asio::buffer(bytes), asio::use_awaitable);
        const std::string_view reply(bytes.data(), size);
        if (size < 8 || read32(reply, 4) != transaction)
            continue;
        if (read32(reply, 0) == 3)
            throw std::runtime_error("UDP tracker refused announce");
        if (read32(reply, 0) == action)
            co_return std::string(reply);
    }
}
}

asio::awaitable<BencodeVal> udp_announce(asio::io_context &io, URL url,
    const TorrentState &state, uint16_t port, std::string event, uint32_t key,
    std::chrono::seconds timeout) {
    auto request = [&]() -> asio::awaitable<BencodeVal> {
        if (url.port.empty())
            throw std::runtime_error("UDP tracker requires a port");
        Udp::resolver resolver(io);
        const auto targets = co_await resolver.async_resolve(url.host, url.port, asio::use_awaitable);
        if (targets.empty())
            throw std::runtime_error("UDP tracker has no address");
        auto endpoint = targets.begin()->endpoint();
        for (const auto &target : targets) {
            if (target.endpoint().address().is_v4()) {
                endpoint = target.endpoint();
                break;
            }
        }
        Udp::socket socket(io, endpoint.protocol());
        co_await socket.async_connect(endpoint, asio::use_awaitable);
        std::random_device random;
        const uint32_t connect_id = random();
        std::string connect;
        append64(connect, 0x41727101980ULL);
        connect += u32_to_str(0) + u32_to_str(connect_id);
        const auto connected = co_await exchange(socket, connect, 0, connect_id);
        if (connected.size() < 16)
            throw std::runtime_error("Truncated UDP tracker connect response");
        const uint32_t announce_id = random();
        std::string announce = connected.substr(8, 8) + u32_to_str(1) + u32_to_str(announce_id);
        const auto &hash = state.torrent.info_hash_raw;
        announce.append(reinterpret_cast<const char *>(hash.data()), hash.size());
        announce += state.client_id;
        append64(announce, state.received_bytes.load());
        append64(announce, state.torrent.total_length - state.verified_bytes());
        append64(announce, state.uploaded_bytes.load());
        announce += u32_to_str(event == "completed" ? 1 : event == "started" ? 2 : event == "stopped" ? 3 : 0);
        announce += u32_to_str(0) + u32_to_str(key) + u32_to_str(event == "stopped" ? 0 : 50);
        announce.push_back(static_cast<char>(port >> 8));
        announce.push_back(static_cast<char>(port));
        // Preserve tracker paths and passkeys using BEP 41 URLData.
        if (url.path != "/" && url.path != "/announce") {
            if (url.path.size() > 255)
                throw std::runtime_error("UDP tracker URL data is too long");
            announce.push_back(2);
            announce.push_back(static_cast<char>(url.path.size()));
            announce += url.path;
        }
        const auto reply = co_await exchange(socket, announce, 1, announce_id);
        const size_t stride = endpoint.address().is_v6() ? 18 : 6;
        if (reply.size() < 20 || (reply.size() - 20) % stride != 0)
            throw std::runtime_error("Invalid UDP tracker peer list");
        BEN_Dict dict;
        dict.emplace("interval", BencodeVal(static_cast<int64_t>(read32(reply, 8))));
        dict.emplace(stride == 18 ? "peers6" : "peers", BencodeVal(reply.substr(20)));
        co_return BencodeVal(std::move(dict));
    };
    auto result = co_await race::with_timeout(request(), timeout);
    if (!result)
        throw std::runtime_error("UDP tracker timed out");
    co_return std::move(*result);
}
