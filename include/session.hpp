#ifndef INCLUDE_SESSION_HPP_
#define INCLUDE_SESSION_HPP_
#include <csignal>
#include <cstdlib>
#include <optional>
#include <filesystem>
#include "torrent.hpp"
#include "boss.hpp"
#include "sender.hpp"
#include "dht-slop.hpp"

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
    std::optional<DHTClient> dht_client;
    bool stopping = false;
    bool interrupted = false;
    int result = 0;

    App(const Torrent &torrent, const fs::path &destination, StorageOptions options,
        tcp::endpoint endpoint, bool seed) {
        // Prepare storage before opening any sockets.
        session.emplace(ctx, torrent, destination, options);
        auto &downloader = session->downloader;
        downloader.seed_after_complete = seed;
        listener.emplace(ctx, endpoint,
            [this](const std::array<uint8_t, 20> &hash, tcp::socket &&socket, Peer peer, std::string_view peer_id) {
                if (stopping || session->torrent_state.torrent.info_hash_raw != hash ||
                    peer_id == session->torrent_state.client_id)
                    return false;
                session->downloader.add_incoming(std::move(socket), peer);
                return true;
            });
        downloader.port = listener->listening ? listener->bound_port : 0;
        try {
            dht_client.emplace(ctx, udp::endpoint(endpoint.address(), endpoint.port() ? 6881 : 0));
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
        if (stopping)
            co_return;
        auto &downloader = session->downloader;
        if (dht_client) {
            try {
                downloader.add_peers(
                    co_await dht_client->find_peers(session->torrent_state.torrent.info_hash_raw));
            } catch (const std::exception &error) {
                if (!stopping)
                    spdlog::warn("DHT peer lookup failed: {}", error.what());
            }
        }
        if (!stopping)
            co_await downloader.run();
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
