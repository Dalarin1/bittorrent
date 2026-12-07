#include "peer_listener.hpp"
#include "race.hpp"

using namespace std::chrono_literals;

static constexpr auto INCOMING_HANDSHAKE_TIMEOUT = 15s;
// Столько соединений одновременно может ждать handshake: иначе молчащие сокеты
// можно копить бесконечно.
static constexpr size_t MAX_PENDING_HANDSHAKES = 100;

Listener::Listener(asio::io_context &ioc, tcp::endpoint ep, Dispatcher d)
    : ctx(ioc), acceptor(ioc), dispatch(std::move(d)) {
    bound_port = ep.port();
    try {
        acceptor.open(ep.protocol());
#ifndef _WIN32
        // На Windows SO_REUSEADDR позволяет второму процессу занять тот же порт.
        acceptor.set_option(tcp::acceptor::reuse_address(true));
#endif
        if (ep.address().is_v6())
            acceptor.set_option(asio::ip::v6_only(!ep.address().is_unspecified()));
        acceptor.bind(ep);
        acceptor.listen();
        bound_port = acceptor.local_endpoint().port();
        listening = true;
        spdlog::info("Listening for incoming peers on port {}", bound_port);
    } catch (const std::exception &e) {
        // Порт занят -- не повод падать: качать и отдавать по исходящим можно и так.
        spdlog::warn("Cannot listen on port {}: {} (incoming connections disabled)", ep.port(),
                     e.what());
    }
}

awaitable<void> Listener::run() {
    if (!listening) {
        co_return;
    }
    while (listening) {
        bool failed = false;
        try {
            tcp::socket sock = co_await acceptor.async_accept(asio::use_awaitable);
            if (!listening || pending.size() >= MAX_PENDING_HANDSHAKES)
                continue;
            const auto entry = pending.emplace(pending.end(), std::move(sock));
            asio::co_spawn(ctx, handle(*entry), [this, entry](std::exception_ptr error) {
                pending.erase(entry);
                if (error)
                    spdlog::warn("Incoming handshake failed");
            });
        } catch (const asio::system_error &e) {
            if (!listening || e.code() == asio::error::operation_aborted) {
                co_return; // acceptor закрыт
            }
            spdlog::warn("accept failed: {}", e.what());
            failed = true;
        }
        if (failed) {
            // небольшая пауза, чтобы не крутиться в цикле при EMFILE и т.п.
            asio::steady_timer t(ctx, 200ms);
            co_await t.async_wait(asio::use_awaitable);
        }
    }
}

void Listener::stop() {
    listening = false;
    asio::error_code error;
    acceptor.close(error);
    for (auto &socket : pending)
        socket.close(error);
}

awaitable<void> Listener::handle(tcp::socket &sock) {
    try {
        Peer peer = Peer::from_endpoint(sock.remote_endpoint());
        sock.set_option(asio::ip::tcp::no_delay(true));

        std::array<uint8_t, 68> hs;
        const bool got = co_await race::with_timeout(
            [](tcp::socket &socket, std::array<uint8_t, 68> &buffer) -> awaitable<void> {
                co_await asio::async_read(socket, asio::buffer(buffer), asio::use_awaitable);
            }(sock, hs),
            INCOMING_HANDSHAKE_TIMEOUT);
        if (!got) {
            spdlog::debug("[{}] incoming: handshake timeout", peer.str());
            co_return;
        }
        if (!wire::handshake_protocol_ok(hs.data())) {
            spdlog::debug("[{}] incoming: not a BitTorrent handshake", peer.str());
            co_return;
        }
        auto info_hash = wire::handshake_info_hash(hs.data());
        if (!dispatch || !dispatch(info_hash, std::move(sock), peer,
                std::string_view(reinterpret_cast<const char *>(hs.data() + 48), 20))) {
            spdlog::debug("[{}] incoming: unknown torrent", peer.str());
        }
    } catch (const std::exception &e) {
        spdlog::debug("incoming connection dropped: {}", e.what());
    }
}
