#pragma once

#include "torrent.hpp"
#include <functional>
#include <random>

class DhtClient {
public:
    using Udp = asio::ip::udp;
    using Publish = std::function<void(std::vector<Peer>)>;

    DhtClient(asio::io_context &io, Udp::endpoint local);
    asio::awaitable<void> run(std::string info_hash, uint16_t tcp_port,
                             std::vector<std::string> bootstrap, Publish publish);
    void stop();

private:
    struct Node {
        Udp::endpoint endpoint;
        std::string id;
    };
    Udp::socket socket;
    Udp::resolver resolver;
    asio::steady_timer refresh;
    std::mt19937 random{std::random_device{}()};
    std::string id;
    std::vector<Node> routing;

    asio::awaitable<BEN_Dict> exchange(Udp::endpoint endpoint, std::string method,
                                     std::vector<std::pair<std::string, std::string>> args);
};
