#ifndef INCLUDE_SESSION_HPP_
#define INCLUDE_SESSION_HPP_
#include <csignal>
#include <list>
#include <mutex>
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
    // ВАЖЕН ПОРЯДОК ЧЛЕНОВ. sessions объявлены ПЕРВЫМИ, значит уничтожаются
    // ПОСЛЕДНИМИ -- уже после ctx. При разрушении ctx asio уничтожает ещё не
    // завершённые корутины, а их деструкторы (хуки PeerConn, release_current_piece)
    // обращаются к сессиям. Раньше сессии умирали раньше ctx.
    std::list<TorrentSession> sessions;
    std::mutex sessions_mutex; // add_torrent вызывается из main-потока, остальное из io
    asio::io_context ctx;
    asio::executor_work_guard<asio::io_context::executor_type> work_guard;
    asio::signal_set signals;
    std::vector<std::thread> download_threads;
    Listener listener;
    DHTClient dht_client;

    bool seed = true; // продолжать раздачу после окончания загрузки
    int signal_count = 0;

    explicit App(tcp::endpoint endpoint = tcp::endpoint(tcp::v4(), 6888))
        : work_guard(asio::make_work_guard(ctx)), signals(ctx, SIGINT, SIGTERM),
          listener(ctx, endpoint,
                   [this](const std::array<uint8_t, 20> &hash, tcp::socket &&sock,
                          Peer peer) { return dispatch_incoming(hash, std::move(sock), peer); }),
          dht_client(ctx, udp::endpoint(endpoint.address(), endpoint.port() ? 6881 : 0)) {
        spdlog::debug("App built");

        arm_signals();
        // Listener запускаем до рабочих потоков
        asio::co_spawn(ctx, listener.run(), asio::detached);

        for (short i = 0; i < THREAD_COUNT; i++) {
            download_threads.emplace_back([this]() { ctx.run(); });
        }
        spdlog::debug("Started {} threads", THREAD_COUNT);
    }

    void add_torrent(const Torrent &t, fs::path dest_folder, StorageOptions options) {
        Downloader *dl;
        {
            std::lock_guard<std::mutex> lock(sessions_mutex);
            sessions.emplace_back(ctx, t, dest_folder, options);
            dl = &sessions.back().downloader;
            dl->port = listener.bound_port;
        }
        spdlog::debug("Added new session for torrent {}", t.info_hash);

        dl->seed_after_complete = seed;
        dl->on_complete = [this]() {
            // run() каждой сессии закончился -- можно останавливаться
            bool all_finished = true;
            {
                std::lock_guard<std::mutex> lock(sessions_mutex);
                for (auto &s : sessions) {
                    if (!s.downloader.finished) {
                        all_finished = false;
                        break;
                    }
                }
            }
            if (all_finished) {
                spdlog::debug("Work guard reset");
                work_guard.reset();
                ctx.stop();
            }
        };

        asio::co_spawn(
            ctx,
            [dl, this]() -> awaitable<void> {
                dl->add_peers(
                    co_await dht_client.find_peers(dl->ts.torrent.info_hash_raw));
                co_await dl->run();
            },
            asio::detached);
        spdlog::debug("Spawned downloader.run()");
    }

    void remove_torrent(...);

    /// Входящее соединение с уже прочитанным handshake: отдаём рою нужного торрента.
    bool dispatch_incoming(const std::array<uint8_t, 20> &hash, tcp::socket &&sock,
                           Peer peer) {
        std::lock_guard<std::mutex> lock(sessions_mutex);
        for (auto &s : sessions) {
            if (s.torrent_state.torrent.info_hash_raw == hash) {
                s.downloader.add_incoming(std::move(sock), peer);
                return true;
            }
        }
        return false;
    }

    /// Мягкая остановка: рои дошлют трекеру 'stopped', сохранят состояние и выйдут.
    void stop_all() {
        std::lock_guard<std::mutex> lock(sessions_mutex);
        if (sessions.empty()) {
            work_guard.reset();
            ctx.stop();
            return;
        }
        for (auto &s : sessions) {
            s.downloader.request_stop();
        }
    }

    void arm_signals() {
        signals.async_wait([this](const asio::error_code &ec, int sig) {
            if (ec)
                return;
            if (++signal_count == 1) {
                spdlog::info("Signal {} received: stopping gracefully "
                             "(press Ctrl+C again to force)",
                             sig);
                stop_all();
                arm_signals();
            } else {
                spdlog::warn("Forced exit");
                work_guard.reset();
                ctx.stop();
            }
        });
    }

    ~App() {
        for (size_t i = 0; i < download_threads.size(); i++) {
            if (download_threads[i].joinable()) {
                download_threads[i].join();
            }
        }
    }
};

#endif // INCLUDE_SESSION_HPP_
