#pragma once

#include "protocol.hpp"
#include "torrent.hpp"

asio::awaitable<BencodeVal> udp_announce(asio::io_context &io, URL url,
    const TorrentState &state, uint16_t port, std::string event, uint32_t key,
    std::chrono::seconds timeout);
