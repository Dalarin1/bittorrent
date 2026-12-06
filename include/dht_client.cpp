#include "dht_client.hpp"
#include "protocol.hpp"
#include "race.hpp"
#include "spdlog/spdlog.h"

using namespace std::chrono_literals;

namespace {
bool closer(std::string_view a, std::string_view b, std::string_view target) {
    for (size_t i = 0; i < target.size(); ++i) {
        const auto x = static_cast<unsigned char>(a[i] ^ target[i]);
        const auto y = static_cast<unsigned char>(b[i] ^ target[i]);
        if (x != y)
            return x < y;
    }
    return false;
}
}

DhtClient::DhtClient(asio::io_context &io, Udp::endpoint local)
    : socket(io, local), resolver(io), refresh(io), id(20, '\0') {
    for (auto &byte : id)
        byte = static_cast<char>(random());
}

void DhtClient::stop() {
    asio::error_code error;
    socket.close(error);
    resolver.cancel();
    refresh.cancel();
}

asio::awaitable<BEN_Dict> DhtClient::exchange(
    Udp::endpoint endpoint, std::string method,
    std::vector<std::pair<std::string, std::string>> args) {
    auto transaction = u32_to_str(random());
    args.emplace_back("id", bencode_string(id));
    std::sort(args.begin(), args.end());
    const auto packet = bencode_dict({{"a", bencode_dict(args)}, {"q", bencode_string(method)},
                                      {"ro", "i1e"}, {"t", bencode_string(transaction)},
                                      {"y", "1:q"}});
    auto exchange_packet = [&]() -> asio::awaitable<BEN_Dict> {
        co_await socket.async_send_to(asio::buffer(packet), endpoint, asio::use_awaitable);
        std::array<char, 4096> buffer{};
        for (;;) {
            Udp::endpoint sender;
            const auto length = co_await socket.async_receive_from(
                asio::buffer(buffer), sender, asio::use_awaitable);
            if (sender != endpoint)
                continue;
            try {
                std::istringstream input(std::string(buffer.data(), length));
                const auto message = read_bencode(input);
                const auto &dict = message.get_dict();
                if (dict.at("t").get_str() != transaction)
                    continue;
                if (dict.at("y").get_str() != "r")
                    co_return BEN_Dict{};
                const auto &reply = dict.at("r").get_dict();
                if (reply.at("id").get_str().size() == 20)
                    co_return reply;
            } catch (const std::exception &) {
                // Invalid datagrams do not extend the request deadline.
            }
        }
    };
    try {
        auto result = co_await race::with_timeout(exchange_packet(), 1200ms);
        co_return result ? std::move(*result) : BEN_Dict{};
    } catch (const std::exception &) {
        co_return BEN_Dict{};
    }
}

asio::awaitable<void> DhtClient::run(std::string hash, uint16_t port,
                                    std::vector<std::string> bootstrap, Publish publish) {
    while (socket.is_open()) {
        const auto deadline = std::chrono::steady_clock::now() + 15s;
        auto candidates = routing;
        if (candidates.empty()) {
            for (const auto &seed : bootstrap) {
                if (!socket.is_open())
                    co_return;
                if (std::chrono::steady_clock::now() >= deadline)
                    break;
                const auto url = parse_url("udp://" + seed);
                try {
                    const auto result = co_await race::with_timeout(
                        resolver.async_resolve(Udp::v4(), url.host, url.port, asio::use_awaitable), 2s);
                    if (result) {
                        for (const auto &endpoint : *result) {
                            if (candidates.size() >= 16)
                                break;
                            candidates.push_back({endpoint.endpoint(), {}});
                        }
                    }
                } catch (const std::exception &) {
                    // Try another configured bootstrap address.
                }
            }
        }
        spdlog::debug("DHT lookup started with {} candidate nodes", candidates.size());
        std::set<Udp::endpoint> queried;
        std::vector<std::pair<Node, std::string>> tokens;
        std::vector<Node> verified;
        for (size_t attempts = 0; socket.is_open() && !candidates.empty() && attempts < 24 &&
                                  std::chrono::steady_clock::now() < deadline;) {
            const auto next = std::min_element(candidates.begin(), candidates.end(),
                [&](const Node &a, const Node &b) {
                    if (a.id.empty() || b.id.empty())
                        return a.id.empty() && !b.id.empty();
                    return closer(a.id, b.id, hash);
                });
            Node node = std::move(*next);
            candidates.erase(next);
            if (!queried.insert(node.endpoint).second || node.endpoint.port() == 0)
                continue;
            ++attempts;
            std::vector<std::pair<std::string, std::string>> query;
            query.emplace_back("info_hash", bencode_string(hash));
            const auto reply = co_await exchange(node.endpoint, "get_peers", std::move(query));
            if (reply.empty())
                continue;
            node.id = reply.at("id").get_str();
            verified.push_back(node);
            if (const auto it = reply.find("token"); it != reply.end()) {
                const auto *token = it->second.get_if_str();
                if (token && !token->empty() && token->size() <= 64)
                    tokens.emplace_back(node, *token);
            }
            if (const auto it = reply.find("nodes"); it != reply.end()) {
                const auto *nodes = it->second.get_if_str();
                if (nodes && nodes->size() % 26 == 0) {
                    for (size_t i = 0; i < nodes->size() && candidates.size() < 64; i += 26) {
                        const auto compact = parse_peers(nodes->substr(i + 20, 6));
                        if (!compact.empty()) {
                            const auto ep = compact.front().endpoint();
                            if (!ep.address().is_unspecified() && !ep.address().is_multicast() &&
                                !queried.contains(Udp::endpoint(ep.address(), ep.port())))
                                candidates.push_back({{ep.address(), ep.port()}, nodes->substr(i, 20)});
                        }
                    }
                }
            }
            if (const auto it = reply.find("values"); it != reply.end()) {
                if (const auto *values = it->second.get_if_list()) {
                    std::vector<Peer> peers;
                    for (const auto &value : *values) {
                        const auto *compact = value.get_if_str();
                        if (!compact || compact->size() != 6)
                            continue;
                        const auto entries = parse_peers(*compact);
                        if (!entries.empty() && peers.size() < 64)
                            peers.push_back(entries.front());
                    }
                    if (!peers.empty()) {
                        spdlog::debug("DHT get_peers returned {} peer candidates", peers.size());
                        publish(std::move(peers));
                    }
                }
            }
        }
        if (socket.is_open())
            spdlog::debug("DHT lookup finished: {} nodes replied", verified.size());
        routing = std::move(verified);
        std::sort(tokens.begin(), tokens.end(), [&](const auto &a, const auto &b) {
            return closer(a.first.id, b.first.id, hash);
        });
        for (size_t i = 0; port != 0 && socket.is_open() && i < std::min<size_t>(4, tokens.size()); ++i) {
            std::vector<std::pair<std::string, std::string>> args;
            args.emplace_back("info_hash", bencode_string(hash));
            args.emplace_back("port", bencode_int(static_cast<uint64_t>(port)));
            args.emplace_back("token", bencode_string(tokens[i].second));
            co_await exchange(tokens[i].first.endpoint, "announce_peer", std::move(args));
        }
        if (!socket.is_open())
            co_return;
        refresh.expires_after(routing.empty() ? 30s : 5min);
        asio::error_code error;
        co_await refresh.async_wait(asio::redirect_error(asio::use_awaitable, error));
        if (error)
            co_return;
    }
}
