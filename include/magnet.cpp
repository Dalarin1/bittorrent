#include "magnet.hpp"
#include "race.hpp"

#include <charconv>
#include <cctype>
#include <random>
#include <sstream>

namespace {
using namespace std::chrono_literals;
constexpr size_t block_size = 16384;
constexpr size_t max_metadata = 4 * 1024 * 1024;
constexpr uint8_t extended = 20;
constexpr uint8_t metadata_id = 1;

struct Magnet {
    std::array<uint8_t, 20> hash{};
    std::vector<std::string> trackers;
    std::vector<std::string> peers;
};

std::array<uint8_t, 20> decode_hash(std::string_view text) {
    constexpr std::string_view hex = "0123456789ABCDEF";
    constexpr std::string_view base32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    if (text.size() != 40 && text.size() != 32)
        throw std::runtime_error("Invalid magnet info-hash length");
    const unsigned width = text.size() == 40 ? 4 : 5;
    const auto alphabet = width == 4 ? hex : base32;
    std::array<uint8_t, 20> hash{};
    unsigned bits = 0;
    uint32_t accumulator = 0;
    size_t index = 0;
    for (const unsigned char c : text) {
        const auto digit = alphabet.find(static_cast<char>(std::toupper(c)));
        if (digit == std::string_view::npos)
            throw std::runtime_error("Invalid magnet info-hash");
        accumulator = (accumulator << width) | static_cast<uint32_t>(digit);
        bits += width;
        if (bits >= 8) {
            bits -= 8;
            hash[index++] = static_cast<uint8_t>(accumulator >> bits);
        }
    }
    return hash;
}

Magnet parse_magnet(std::string_view uri) {
    if (!uri.starts_with("magnet:?") || uri.size() > 32768)
        throw std::runtime_error("Invalid magnet URI");
    uri.remove_prefix(8);
    Magnet result;
    bool found_hash = false;
    while (!uri.empty()) {
        const auto end = uri.find('&');
        const auto parameter = uri.substr(0, end);
        const auto delimiter = parameter.find('=');
        const auto name = parameter.substr(0, delimiter);
        if (delimiter != std::string_view::npos && (name == "xt" || name == "tr" || name == "x.pe")) {
            const auto encoded = parameter.substr(delimiter + 1);
            for (size_t pos = 0; (pos = encoded.find('%', pos)) != std::string_view::npos; pos += 3)
                if (pos + 2 >= encoded.size() || !std::isxdigit(static_cast<unsigned char>(encoded[pos + 1])) ||
                    !std::isxdigit(static_cast<unsigned char>(encoded[pos + 2])))
                    throw std::runtime_error("Invalid magnet escape");
            const auto value = urldecode(std::string(encoded));
            if (name == "xt" && value.starts_with("urn:btih:")) {
                const auto hash = decode_hash(std::string_view(value).substr(9));
                if (found_hash && hash != result.hash)
                    throw std::runtime_error("Conflicting magnet info-hashes");
                result.hash = hash;
                found_hash = true;
            } else if (name == "tr" && result.trackers.size() < 32) {
                result.trackers.push_back(bencode_string(value));
            } else if (name == "x.pe" && result.peers.size() < 16) {
                result.peers.push_back(value);
            }
        }
        if (end == std::string_view::npos)
            break;
        uri.remove_prefix(end + 1);
    }
    if (!found_hash)
        throw std::runtime_error("Magnet requires a v1 urn:btih info-hash");
    if (result.peers.empty())
        throw std::runtime_error("Magnet metadata lookup currently requires x.pe=HOST:PORT");
    return result;
}

int64_t integer(const BEN_Dict &dict, const char *key) {
    const auto it = dict.find(key);
    if (it == dict.end() || !it->second.is_int())
        throw std::runtime_error("Invalid metadata message");
    return it->second.get_int();
}

std::string extension(uint8_t id, const std::string &body) {
    auto message = u32_to_str(static_cast<uint32_t>(body.size() + 2));
    message.push_back(extended);
    message.push_back(static_cast<char>(id));
    return message + body;
}

awaitable<std::vector<uint8_t>> next_extension(AsyncConn &conn, uint8_t id) {
    for (unsigned count = 0; count < 128; ++count) {
        const auto prefix = co_await conn.recv_exact(4);
        uint32_t size = 0;
        for (auto byte : prefix)
            size = (size << 8) | byte;
        if (size > 256 * 1024)
            throw std::runtime_error("Oversized metadata frame");
        auto bytes = co_await conn.recv_exact(size);
        if (size >= 2 && bytes[0] == extended && bytes[1] == id)
            co_return bytes;
    }
    throw std::runtime_error("Peer did not send the requested extension message");
}

awaitable<std::string> fetch_info(Peer peer, const Magnet &magnet, PeerEncryption encryption) {
    const auto executor = co_await asio::this_coro::executor;
    auto conn = co_await AsyncConn::connect(executor, peer);
    std::string id = "-BT0100-";
    std::random_device random;
    for (unsigned i = 0; i < 12; ++i)
        id += "0123456789abcdef"[random() & 15];
    auto greeting = wire::handshake(magnet.hash, id);
    greeting[25] |= 0x10;
    const std::string hash(magnet.hash.begin(), magnet.hash.end());
    if (encryption == PeerEncryption::required)
        co_await conn.start_mse(hash, greeting, encryption);
    else
        co_await conn.send(greeting);
    const auto response = co_await conn.recv_exact(68);
    if (!wire::handshake_protocol_ok(response.data()) ||
        wire::handshake_info_hash(response.data()) != magnet.hash || (response[25] & 0x10) == 0)
        throw std::runtime_error("Peer did not negotiate metadata extensions");
    co_await conn.send(extension(0, "d1:md11:ut_metadatai1eee"));
    const auto handshake = co_await next_extension(conn, 0);
    std::istringstream hello(std::string(handshake.begin() + 2, handshake.end()));
    const auto values = read_bencode(hello);
    const auto &dict = values.get_dict();
    const auto size = integer(dict, "metadata_size");
    const auto remote_id = integer(dict.at("m").get_dict(), "ut_metadata");
    if (size < 1 || size > max_metadata || remote_id < 1 || remote_id > 255)
        throw std::runtime_error("Invalid metadata extension parameters");
    std::string info;
    info.reserve(static_cast<size_t>(size));
    for (size_t piece = 0; info.size() < static_cast<size_t>(size); ++piece) {
        const auto payload = bencode_dict({{"msg_type", bencode_int(0)}, {"piece", bencode_int(piece)}});
        co_await conn.send(extension(static_cast<uint8_t>(remote_id), payload));
        const auto packet = co_await next_extension(conn, metadata_id);
        std::string_view data(reinterpret_cast<const char *>(packet.data() + 2), packet.size() - 2);
        const auto header = read_bencode_prefix(data);
        const auto &fields = header.get_dict();
        if (integer(fields, "msg_type") != 1 || integer(fields, "piece") != static_cast<int64_t>(piece) ||
            integer(fields, "total_size") != size)
            throw std::runtime_error("Invalid metadata block response");
        if (data.size() != std::min(block_size, static_cast<size_t>(size) - info.size()))
            throw std::runtime_error("Invalid metadata block size");
        info += data;
    }
    if (sha1(info) != hash)
        throw std::runtime_error("Magnet info-hash mismatch");
    co_return info;
}

awaitable<std::unique_ptr<MagnetMetadata>> fetch(const Magnet &magnet, bool no_loopback, PeerEncryption encryption) {
    const auto executor = co_await asio::this_coro::executor;
    tcp::resolver resolver(executor);
    std::string failure = "No usable magnet metadata peer";
    for (const auto &name : magnet.peers) {
        try {
            const auto colon = name.rfind(':');
            if (colon == std::string::npos || (name.starts_with('[') && name.find(']') + 1 != colon) ||
                name.find_first_of("/?#@\r\n\t ") != std::string::npos)
                continue;
            const auto url = parse_url("http://" + name);
            uint16_t port = 0;
            const auto end = url.port.data() + url.port.size();
            const auto parsed = std::from_chars(url.port.data(), end, port);
            if (url.path != "/" || parsed.ptr != end ||
                parsed.ec != std::errc{} || port == 0)
                continue;
            const auto endpoints = co_await race::with_timeout(
                resolver.async_resolve(url.host, std::to_string(port), asio::use_awaitable), 3s);
            if (!endpoints)
                continue;
            for (const auto &entry : *endpoints) {
                try {
                    const auto peer = Peer::from_endpoint(entry.endpoint());
                    const auto address = peer.endpoint().address();
                    if ((no_loopback && address.is_loopback()) || address.is_unspecified() || address.is_multicast())
                        continue;
                    auto raw = co_await race::with_timeout(fetch_info(peer, magnet, encryption), 12s);
                    if (!raw) {
                        failure = "Magnet metadata peer timed out";
                        continue;
                    }
                    std::vector<std::pair<std::string, std::string>> fields{{"info", std::move(*raw)}};
                    if (!magnet.trackers.empty())
                        fields.emplace_back("announce-list", bencode_list({bencode_list(magnet.trackers)}));
                    std::istringstream input(bencode_dict(fields));
                    Torrent torrent(input);
                    if (torrent.private_torrent)
                        throw std::runtime_error("Private torrent metadata requires a .torrent file");
                    co_return std::make_unique<MagnetMetadata>(MagnetMetadata{std::move(torrent), peer});
                } catch (const std::exception &error) {
                    failure = error.what();
                }
            }
        } catch (const std::exception &error) {
            failure = error.what();
        }
    }
    throw std::runtime_error(failure);
}
} // namespace

MagnetMetadata fetch_magnet(std::string_view uri, bool no_loopback, PeerEncryption encryption) {
    const auto magnet = parse_magnet(uri);
    asio::io_context ctx;
    std::unique_ptr<MagnetMetadata> result;
    std::exception_ptr failure;
    asio::co_spawn(ctx, race::with_timeout(fetch(magnet, no_loopback, encryption), 30s),
        [&](std::exception_ptr error, std::optional<std::unique_ptr<MagnetMetadata>> value) {
            failure = error;
            if (value)
                result = std::move(*value);
        });
    ctx.run();
    if (failure)
        std::rethrow_exception(failure);
    if (!result)
        throw std::runtime_error("Magnet metadata lookup timed out");
    return std::move(*result);
}
