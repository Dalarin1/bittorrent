#ifndef INCLUDE_SESSION_HPP_
#define INCLUDE_SESSION_HPP_
#include <csignal>
#include <cstdlib>
#include <optional>
#include <filesystem>
#include "torrent.hpp"
#include "downloader.hpp"
#include "peer_listener.hpp"
#include "dht_client.hpp"

namespace fs = std::filesystem;

// Одна сессия - один скачиватель, один State
struct TorrentSession {
    asio::io_context &ctx;
    TorrentState torrent_state;
    Downloader downloader;

    explicit TorrentSession(asio::io_context &ioc, const Torrent &t, fs::path dst,
                            StorageOptions options)
        : ctx(ioc), torrent_state(t, dst, options), downloader(torrent_state, ctx) {}
};

struct App {
    // Keep the session alive until the io_context has drained its callbacks.
    std::optional<TorrentSession> session;
    asio::io_context ctx;
    asio::signal_set signals{ctx, SIGINT, SIGTERM};
    asio::steady_timer shutdown_deadline{ctx};
    asio::cancellation_signal download_cancel;
    std::optional<Listener> listener;
    std::optional<UtpService> utp;
    std::optional<DhtClient> dht_client;
    std::vector<std::string> dht_bootstrap;
    bool stopping = false;
    bool interrupted = false;
    int result = 0;

    App(const Torrent &torrent, const fs::path &destination, StorageOptions options,
        tcp::endpoint endpoint, bool seed, bool no_loopback, bool dht_enabled,
        std::vector<std::string> bootstrap, PeerLimits peer_limits)
        : dht_bootstrap(std::move(bootstrap)) {
        // Prepare storage before opening any sockets.
        session.emplace(ctx, torrent, destination, options);
        auto &downloader = session->downloader;
        downloader.seed_after_complete = seed;
        downloader.no_loopback = no_loopback;
        downloader.peer_limits = peer_limits;
        downloader.download_rate.bytes_per_second = peer_limits.download_bytes_per_second;
        downloader.upload_rate.bytes_per_second = peer_limits.upload_bytes_per_second;
        listener.emplace(ctx, endpoint,
            [this](const std::array<uint8_t, 20> &hash, AsyncConn &&socket, Peer peer, std::string_view peer_id) {
                if (stopping || session->torrent_state.torrent.info_hash_raw != hash ||
                    peer_id == session->torrent_state.client_id)
                    return false;
                session->downloader.add_incoming(std::move(socket), peer);
                return true;
            }, std::string(torrent.info_hash_raw.begin(), torrent.info_hash_raw.end()), peer_limits.encryption,
            peer_limits.transport != PeerTransport::utp);
        downloader.port = listener->listening ? listener->bound_port : 0;
        if (peer_limits.transport != PeerTransport::tcp) {
            const tcp::endpoint bind(endpoint.address(), listener->listening ? listener->bound_port : endpoint.port());
            try {
                utp.emplace(ctx, bind, endpoint.address().is_unspecified(),
                    [this](UtpStream stream, tcp::endpoint peer) {
                        if (!stopping)
                            listener->accept_stream(AsyncConn::from_utp(std::move(stream)), Peer::from_endpoint(peer));
                    });
                downloader.utp = &*utp;
                downloader.port = utp->port();
                spdlog::info("Listening for incoming uTP peers on port {}", downloader.port);
            } catch (const std::exception &error) {
                if (peer_limits.transport == PeerTransport::utp)
                    throw;
                spdlog::warn("uTP unavailable: {}", error.what());
            }
        }
        if (!dht_enabled || torrent.private_torrent)
            return;
        if (dht_bootstrap.empty())
            dht_bootstrap = torrent.dht_nodes;
        if (dht_bootstrap.empty()) {
            if (endpoint.address().is_loopback())
                return;
            dht_bootstrap = {"router.bittorrent.com:6881", "router.utorrent.com:6881",
                             "dht.transmissionbt.com:6881"};
        }
        try {
            const auto address = endpoint.address().is_v4()
                ? endpoint.address().to_v4() : asio::ip::address_v4::any();
            dht_client.emplace(ctx, DhtClient::Udp::endpoint(address, endpoint.port() && (!utp || utp->port() != 6881) ? 6881 : 0));
        } catch (const std::exception &error) {
            spdlog::warn("DHT unavailable: {}", error.what());
        }
    }

    int run() {
        arm_signals();
        asio::co_spawn(ctx, listener->run(), [this](std::exception_ptr error) {
            if (report_failure(error))
                request_stop();
        });
        if (utp) {
            asio::co_spawn(ctx, utp->run(), [this](std::exception_ptr error) {
                if (report_failure(error))
                    request_stop();
            });
        }
        if (dht_client && (session->downloader.seed_after_complete || !session->torrent_state.is_done())) {
            const auto &hash = session->torrent_state.torrent.info_hash_raw;
            asio::co_spawn(ctx, dht_client->run(std::string(hash.begin(), hash.end()),
                session->downloader.port, dht_bootstrap, [this](std::vector<Peer> peers) {
                    if (!stopping)
                        session->downloader.add_discovered_peers(std::move(peers));
                }), [this](std::exception_ptr error) {
                    if (error && !stopping)
                        spdlog::warn("DHT discovery failed");
                });
        }
        asio::co_spawn(ctx, run_session(),
            asio::bind_cancellation_slot(download_cancel.slot(), [this](std::exception_ptr error) {
                report_failure(error);
                stop_services();
                asio::co_spawn(ctx, session->downloader.shutdown(),
                    [this](std::exception_ptr failure, bool saved) {
                        report_failure(failure);
                        if (!saved) {
                            spdlog::error("Could not save final torrent state");
                            result = 1;
                        }
                        shutdown_deadline.cancel();
                        signals.cancel();
                    });
            }));
        ctx.run();
        return result;
    }

  private:
    awaitable<void> run_session() {
        if (!stopping)
            co_await session->downloader.run();
    }

    bool report_failure(std::exception_ptr error) {
        if (!error)
            return false;
        try {
            std::rethrow_exception(error);
        } catch (const asio::system_error &failure) {
            if (stopping && failure.code() == asio::error::operation_aborted)
                return false;
            spdlog::error("Session operation failed: {}", failure.what());
        } catch (const std::exception &failure) {
            spdlog::error("Session operation failed: {}", failure.what());
        } catch (...) {
            spdlog::error("Unknown session failure");
        }
        result = 1;
        return true;
    }

    void stop_services() {
        if (stopping)
            return;
        stopping = true;
        session->downloader.request_stop();
        listener->stop();
        if (utp)
            utp->stop();
        if (dht_client)
            dht_client->stop();

        shutdown_deadline.expires_after(std::chrono::seconds(5));
        shutdown_deadline.async_wait([](const asio::error_code &error) {
            if (!error) {
                spdlog::error("Shutdown deadline exceeded");
                std::_Exit(1);
            }
        });
    }

    void request_stop() {
        if (stopping)
            return;
        stop_services();
        download_cancel.emit(asio::cancellation_type::terminal);
    }

    void arm_signals() {
        signals.async_wait([this](const asio::error_code &error, int signal) {
            if (error)
                return;
            if (interrupted) {
                spdlog::warn("Forced exit");
                std::_Exit(128 + signal);
            }
            interrupted = true;
            spdlog::info("Signal {} received: stopping gracefully", signal);
            request_stop();
            arm_signals();
        });
    }
};

#endif // INCLUDE_SESSION_HPP_
