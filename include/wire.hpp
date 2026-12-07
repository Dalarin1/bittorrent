#ifndef INCLUDE_WIRE_HPP_
#define INCLUDE_WIRE_HPP_
// Формат сообщений BitTorrent peer wire protocol -- ОДНО место для сборки.
// (Разбор входящих сообщений -- read_wire_message() в peer_wire.cpp.)
// Раньше PeerConn2 и SeedConn собирали и разбирали сообщения каждый по-своему.
#include <array>
#include <string>
#include "torrent.hpp"

namespace wire {

constexpr uint32_t BLOCK_SIZE = 16384; // стандартный размер блока

inline std::string simple(MessageType t) {
    std::string s = u32_to_str(1);
    s += static_cast<char>(t);
    return s;
}
inline std::string choke() { return simple(MessageType::Choke); }
inline std::string unchoke() { return simple(MessageType::Unchoke); }
inline std::string interested() { return simple(MessageType::Interested); }
inline std::string not_interested() { return simple(MessageType::Not_Interested); }
inline std::string keep_alive() { return std::string(4, '\0'); }

inline std::string have(uint32_t index) {
    std::string s = u32_to_str(5);
    s += static_cast<char>(MessageType::Have);
    s += u32_to_str(index);
    return s;
}

/// bits -- уже упакованный bitfield (первый кусок -- старший бит первого байта)
inline std::string bitfield(const std::string &bits) {
    std::string s = u32_to_str(static_cast<uint32_t>(1 + bits.size()));
    s += static_cast<char>(MessageType::Bitfield);
    s += bits;
    return s;
}

inline std::string request(uint32_t index, uint32_t begin, uint32_t length) {
    std::string s = u32_to_str(13);
    s += static_cast<char>(MessageType::Request);
    s += u32_to_str(index);
    s += u32_to_str(begin);
    s += u32_to_str(length);
    return s;
}

inline std::string cancel(uint32_t index, uint32_t begin, uint32_t length) {
    auto packet = request(index, begin, length);
    packet[4] = static_cast<char>(MessageType::Cancel);
    return packet;
}

inline std::string piece(uint32_t index, uint32_t begin, const uint8_t *data,
                         size_t len) {
    std::string s;
    s.reserve(13 + len);
    s += u32_to_str(static_cast<uint32_t>(9 + len));
    s += static_cast<char>(MessageType::Piece);
    s += u32_to_str(index);
    s += u32_to_str(begin);
    s.append(reinterpret_cast<const char *>(data), len);
    return s;
}

/// Наш handshake: 68 байт.
inline std::string handshake(const std::array<uint8_t, 20> &info_hash,
                             const std::string &peer_id) {
    std::string hs;
    hs.reserve(68);
    hs += static_cast<char>(19);
    hs += "BitTorrent protocol";
    hs += std::string(8, '\0');
    // reserved-байты -- это hs[20..27]; hs[0..19] это длина + "BitTorrent protocol".
#ifdef DHT_ENABLED
    hs[20 + 7] |= 0x01; // BEP 5: DHT
#endif
#ifdef PEX_ENABLED
    hs[20 + 5] |= 0x10; // BEP 10: extension protocol (нужен для PEX)
#endif
    hs.append(reinterpret_cast<const char *>(info_hash.data()), 20);
    hs += peer_id;
    return hs;
}

/// Проверка чужого handshake (68 байт): протокол совпадает?
inline bool handshake_protocol_ok(const uint8_t *hs) {
    return hs[0] == 19 && std::string(reinterpret_cast<const char *>(hs + 1), 19) ==
                              "BitTorrent protocol";
}
/// info_hash из чужого handshake
inline std::array<uint8_t, 20> handshake_info_hash(const uint8_t *hs) {
    std::array<uint8_t, 20> h;
    std::copy(hs + 28, hs + 48, h.begin());
    return h;
}

} // namespace wire

#endif // INCLUDE_WIRE_HPP_
