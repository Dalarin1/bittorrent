#ifndef INCLUDE_MAGNET_HPP_
#define INCLUDE_MAGNET_HPP_

#include "async.hpp"

struct MagnetMetadata {
    Torrent torrent;
    Peer source;
};

MagnetMetadata fetch_magnet(std::string_view uri, bool no_loopback, PeerEncryption encryption);

#endif
