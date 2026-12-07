#include "peer_listener.hpp"
#include "race.hpp"

using namespace std::chrono_literals;

static constexpr auto INCOMING_HANDSHAKE_TIMEOUT = 15s;
// Столько соединений одновременно может ждать handshake: иначе молчащие сокеты
// можно копить бесконечно.
static constexpr size_t MAX_PENDING_HANDSHAKES = 100;

Listener::Listener(asio::io_context &ioc, tcp::endpoint ep, Dispatcher d,
                   std::string hash, PeerEncryption policy, bool enable_tcp)
    : ctx(ioc), acceptor(ioc), dispatch(std::move(d)), info_hash(std::move(hash)), encryption(policy) {
    bound_port = ep.port();
    if (!enable_tcp)
        return;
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
            const auto peer = Peer::from_endpoint(sock.remote_endpoint());
            sock.set_option(tcp::no_delay(true));
            accept_stream(AsyncConn::from_socket(std::move(sock)), peer);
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

void Listener::accept_stream(AsyncConn conn, Peer peer) {
    if (pending.size() >= MAX_PENDING_HANDSHAKES)
        return;
    const auto entry = pending.emplace(pending.end(), std::move(conn));
    asio::co_spawn(ctx, handle(*entry, peer), [this, entry](std::exception_ptr error) {
        pending.erase(entry);
        if (error)
            spdlog::warn("Incoming handshake failed");
    });
}

void Listener::stop() {
    listening = false;
    asio::error_code error;
    acceptor.close(error);
    for (auto &conn : pending)
        conn.close();
}

awaitable<std::vector<uint8_t>> Listener::read_handshake(AsyncConn &conn) {
    auto first = co_await conn.recv_exact(20);
    if (wire::handshake_protocol_ok(first.data())) {
        if (encryption == PeerEncryption::required)
            throw std::runtime_error("Plaintext peer handshake rejected");
        const auto tail = co_await conn.recv_exact(48);
        first.insert(first.end(), tail.begin(), tail.end());
        co_return first;
    }
    if (encryption == PeerEncryption::disabled)
        throw std::runtime_error("Not a BitTorrent handshake");
    co_await conn.accept_mse(info_hash, first, encryption);
    co_return co_await conn.recv_exact(68);
}

awaitable<void> Listener::handle(AsyncConn &conn, Peer peer) {
    try {

        auto handshake = co_await race::with_timeout(read_handshake(conn), INCOMING_HANDSHAKE_TIMEOUT);
        if (!handshake) {
            spdlog::debug("[{}] incoming: handshake timeout", peer.str());
            co_return;
        }
        const auto &hs = *handshake;
        if (!wire::handshake_protocol_ok(hs.data())) {
            spdlog::debug("[{}] incoming: not a BitTorrent handshake", peer.str());
            co_return;
        }
        auto info_hash = wire::handshake_info_hash(hs.data());
        if (!dispatch || !dispatch(info_hash, std::move(conn), peer,
                std::string_view(reinterpret_cast<const char *>(hs.data() + 48), 20))) {
            spdlog::debug("[{}] incoming: unknown torrent", peer.str());
        }
    } catch (const std::exception &e) {
        spdlog::debug("incoming connection dropped: {}", e.what());
    }
}
