#ifndef INCLUDE_PEER_LISTENER_HPP_
#define INCLUDE_PEER_LISTENER_HPP_
#include <functional>
#include <list>
#include "async.hpp"

/// Принимает входящие соединения. Читает handshake пира, по info_hash находит
/// торрент и передаёт сокет рою (Downloader) этого торрента -- дальше им занимается
/// обычный PeerConn (тот же, что и для исходящих). Больше Listener ничего не делает.
/// (Раньше здесь были SeedServer + SeedConn: отдельный класс соединения только для
/// отдачи, с дублированным handshake/разбором сообщений.)
struct Listener {
    /// Вызывается после успешного handshake. Должен вернуть true, если торрент
    /// найден и сокет принят; иначе соединение будет закрыто.
    using Dispatcher =
        std::function<bool(const std::array<uint8_t, 20> &, AsyncConn &&, Peer, std::string_view)>;

    asio::io_context &ctx;
    tcp::acceptor acceptor;
    Dispatcher dispatch;
    uint16_t bound_port = 0;
    bool listening = false;
    std::list<AsyncConn> pending; // соединения, у которых handshake ещё не получен

    Listener(asio::io_context &ioc, tcp::endpoint endpoint, Dispatcher d,
             std::string hash, PeerEncryption encryption, bool enable_tcp);
    awaitable<void> run();
    void stop();
    void accept_stream(AsyncConn conn, Peer peer);

  private:
    std::string info_hash;
    PeerEncryption encryption;
    awaitable<std::vector<uint8_t>> read_handshake(AsyncConn &conn);
    awaitable<void> handle(AsyncConn &conn, Peer peer);
};

#endif // INCLUDE_PEER_LISTENER_HPP_
