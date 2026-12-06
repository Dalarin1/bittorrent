#ifndef INCLUDE_BOSS_HPP_
#define INCLUDE_BOSS_HPP_

#include <sstream>
#include <thread>
#include <list>
#include <map>
#include <random>
#include <algorithm>
#include <chrono>
#include "torrent.hpp"
#include "async.hpp"
#include "defer.hpp"

// Один рабочий поток. При нескольких потоках ctx.run() без strand'ов все
// std::set / std::list / состояния кусков (connected_peers, peer_list, peer_handles,
// pieces[i].state, DHT-таблица...) читались и менялись одновременно без защиты.
// Узкое место здесь сеть, а не CPU, так что выигрыша от потоков почти нет.

struct PeerHandle {
    Peer peer;
    asio::cancellation_signal cancel;
    bool finished = false; // корутина пира завершилась
    std::chrono::steady_clock::time_point finished_at{};
};

struct Downloader {
    TorrentState &ts;
    asio::io_context &ctx;
    std::string announce_path;
    AsyncHttpConn async_http_tracker_conn;
    struct Candidate {
        std::chrono::steady_clock::time_point seen;
        std::chrono::steady_clock::time_point retry{};
        unsigned failures = 0;
    };
    std::map<Peer, Candidate, PeerComparer> peer_list;
    std::set<Peer, PeerComparer> connected_peers;
    std::list<PeerHandle> peer_handles;
    static constexpr size_t MAX_CONNECTIONS = 64;
    static constexpr size_t MAX_OUTGOING = 50;
    static constexpr size_t MAX_CANDIDATES = 1024;
    size_t active_connections = 0;
    uint16_t port = 6888;
    int interval = 30;

    std::chrono::steady_clock::time_point next_announce{};
    std::chrono::steady_clock::time_point last_saved_progress = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point next_progress{};
    unsigned tracker_failures = 0;
    bool started = false;

    bool seed_after_complete = true;  // продолжать раздавать после скачивания
    bool stop_requested = false;      // просили остановиться (Ctrl+C)
    bool completion_scheduled = false;
    bool completed_announced = false; // 'completed' шлётся один раз, при переходе в done

    // Все живые соединения (и входящие, и исходящие): по ним рассылаем Have и
    // решаем, кого unchoke'ить. Заполняется хуками PeerConn.
    std::vector<PeerConn *> conns;
    PeerConn *optimistic = nullptr; // "оптимистичный" unchoke
    int choke_rounds = 0;
    std::chrono::steady_clock::time_point last_choke_round =
        std::chrono::steady_clock::now();
    std::mt19937 rng{std::random_device{}()};
    static constexpr size_t UNCHOKE_SLOTS = 4;

    Downloader(TorrentState &_ts, asio::io_context &_ctx)
        : ts(_ts), ctx(_ctx), announce_path(get_url_path(ts.torrent.announce_url)),
          async_http_tracker_conn(_ctx, parse_url(ts.torrent.announce_url)) {}

    awaitable<void> run() {
        if (ts.is_done()) {
            if (!seed_after_complete) {
                spdlog::warn("Torrent already done, aborting");
                co_return;
            }
            spdlog::info("Torrent already complete, seeding");
            completed_announced = true; // 'completed' шлётся только при переходе в done
        }

        asio::steady_timer timer(ctx);
        while (!stop_requested) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= next_progress) {
                spdlog::info("Progress: {} / {} bytes verified, {} bytes received, {} peers",
                             ts.verified_bytes(), ts.torrent.total_length,
                             ts.received_bytes.load(), active_connections);
                next_progress = now + std::chrono::seconds(5);
            }

            const bool completed = ts.is_done() && !completed_announced;
            if (completed && !completion_scheduled) {
                next_announce = now;
                completion_scheduled = true;
            }
            if (now >= next_announce) {
                const std::string event = !started ? "started" : completed ? "completed" : "";
                try {
                    const auto response = co_await async_send_request(event);
                    apply_tracker_response(parse_tracker_response(response));
                    tracker_failures = 0;
                    next_announce = std::chrono::steady_clock::now() +
                        std::chrono::seconds(event == "started" && completed ? 0 : interval);
                    if (event == "started") {
                        started = true;
                        spdlog::debug("RET async_send_start_and_recv_peers");
                    } else if (event == "completed") {
                        completed_announced = true;
                        spdlog::info("Torrent {} done", ts.torrent.info_hash);
                        if (seed_after_complete)
                            spdlog::info("Seeding now (Ctrl+C to stop)");
                    }
                } catch (const std::exception &error) {
                    if (stop_requested)
                        break;
                    const auto retry = std::chrono::seconds(2u << std::min(tracker_failures++, 6u));
                    next_announce = std::chrono::steady_clock::now() + retry;
                    spdlog::warn("{}: {} (retry in {}s)",
                        started ? "Tracker re-announce failed" : "Failed to notify tracker on startup",
                        error.what(), retry.count());
                }
                if (!seed_after_complete && completed && (!started || event == "completed"))
                    break;
            }

            if (stop_requested)
                break;
            spawn_new_peers();

            // раз в 10 секунд пересматриваем, кого unchoke'ить
            if (now - last_choke_round >= std::chrono::seconds(10)) {
                choke_round();
                last_choke_round = now;
            }

            // сохраняем стейт
            auto save_elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                                    now - last_saved_progress)
                                    .count();
            if (save_elapsed > 10) {
                try {
                    co_await ts.save_async();
                } catch (const std::exception &e) {
                    spdlog::error("Failed to save state: {}", e.what());
                }
                last_saved_progress = now;
            }
            timer.expires_after(std::chrono::seconds(1));
            co_await timer.async_wait(asio::use_awaitable);
        }
    }

    /// Cancel all peer operations before checkpoints and the final announce.
    awaitable<bool> shutdown() {
        request_stop();
        for (auto &h : peer_handles) {
            if (!h.finished)
                h.cancel.emit(asio::cancellation_type::terminal);
        }
        asio::steady_timer drain(ctx);
        while (std::any_of(peer_handles.begin(), peer_handles.end(),
                           [](const PeerHandle &h) { return !h.finished; })) {
            drain.expires_after(std::chrono::milliseconds(10));
            co_await drain.async_wait(asio::use_awaitable);
        }
        const bool saved = co_await ts.save_async();
        if (started) {
            const auto response = co_await async_send_request("stopped", std::chrono::seconds(2));
            if (!response.success && response.status_code != 0)
                spdlog::warn("Tracker refused stopped announce (HTTP {})", response.status_code);
        }
        co_return saved;
    }

    void request_stop() { stop_requested = true; }

    /// Принять входящее соединение (handshake пира уже прочитан Listener'ом).
    void add_incoming(tcp::socket sock, Peer peer) {
        if (stop_requested || active_connections >= MAX_CONNECTIONS ||
            peer_handles.size() >= 2 * MAX_CONNECTIONS) {
            return; // сокет закроется деструктором
        }
        auto &handle = peer_handles.emplace_back(peer);
        ++active_connections;
        asio::co_spawn(
            ctx,
            [this, peer, s = std::move(sock)]() mutable -> awaitable<void> {
                try {
                    auto pc = PeerConn::accepted(std::move(s), peer, ts, make_hooks());
                    co_await pc->run();
                } catch (const asio::system_error &e) {
                    spdlog::warn("[{}] (incoming) asio error: {} ({})", peer.str(),
                                 e.what(), e.code().message());
                } catch (const std::exception &e) {
                    spdlog::warn("[{}] (incoming) error: {}", peer.str(), e.what());
                } catch (...) {
                    spdlog::warn("[{}] (incoming) unknown exception", peer.str());
                }
            },
            asio::bind_cancellation_slot(handle.cancel.slot(),
                [this, &handle](std::exception_ptr error) { finish_peer(handle, error); }));
    }

    // ───────────── реестр соединений, Have и choker ─────────────

    PeerHooks make_hooks() {
        PeerHooks h;
        h.on_open = [this](PeerConn &c) { conns.push_back(&c); };
        h.on_close = [this](PeerConn &c) {
            conns.erase(std::remove(conns.begin(), conns.end(), &c), conns.end());
            if (optimistic == &c)
                optimistic = nullptr;
        };
        h.on_interest = [this](PeerConn &c) { on_peer_interest(c); };
        h.on_piece_done = [this](PeerConn &, uint32_t index) { broadcast_have(index); };
        return h;
    }

    /// Мы докачали и проверили кусок: сообщаем всем, кто его ещё не имеет.
    void broadcast_have(uint32_t index) {
        for (auto *c : conns) {
            const bool has = index < c->bitfield.size() && c->bitfield[index];
            if (!has) {
                c->enqueue(wire::have(index));
            }
        }
    }

    /// Пир стал (не)заинтересован в нас: если есть свободный слот -- сразу unchoke,
    /// не дожидаясь очередного раунда choker'а.
    void on_peer_interest(PeerConn &c) {
        if (c.peer_interested) {
            const size_t unchoked = std::count_if(
                conns.begin(), conns.end(), [](PeerConn *p) { return !p->am_choking; });
            if (c.am_choking && unchoked < UNCHOKE_SLOTS + 1) {
                c.set_choking(false);
            }
        } else if (!c.am_choking) {
            c.set_choking(true);
        }
    }

    /// Раз в 10 секунд: лучшие UNCHOKE_SLOTS заинтересованных пиров + один
    /// "оптимистичный" (меняется раз в 3 раунда) получают unchoke, остальные choke.
    /// Лучшие -- по скорости: пока качаем, это те, кто больше дал нам (взаимность);
    /// когда раздаём -- те, кому мы больше отдали.
    void choke_round() {
        std::vector<PeerConn *> cand;
        for (auto *c : conns) {
            if (c->peer_interested)
                cand.push_back(c);
        }
        const bool seeding = ts.is_done();
        auto rate = [&](PeerConn *c) {
            return seeding ? c->uploaded_to_peer - c->up_mark
                           : c->downloaded_from_peer - c->down_mark;
        };
        std::sort(cand.begin(), cand.end(),
                  [&](PeerConn *a, PeerConn *b) { return rate(a) > rate(b); });

        std::set<PeerConn *> unchoke;
        for (size_t i = 0; i < cand.size() && unchoke.size() < UNCHOKE_SLOTS; i++)
            unchoke.insert(cand[i]);

        const bool opt_valid =
            optimistic != nullptr && optimistic->peer_interested &&
            std::find(conns.begin(), conns.end(), optimistic) != conns.end();
        if (!opt_valid || choke_rounds % 3 == 0) {
            std::vector<PeerConn *> rest;
            for (auto *c : cand) {
                if (!unchoke.count(c))
                    rest.push_back(c);
            }
            optimistic = rest.empty() ? nullptr : rest[rng() % rest.size()];
        }
        if (optimistic)
            unchoke.insert(optimistic);

        for (auto *c : conns) {
            c->set_choking(!unchoke.count(c));
        }
        for (auto *c : conns) {
            c->up_mark = c->uploaded_to_peer;
            c->down_mark = c->downloaded_from_peer;
        }
        choke_rounds++;
    }

    awaitable<AsyncHttpConn::response> async_send_request(
        std::string event = "", std::chrono::seconds timeout = std::chrono::seconds(20)) {
        spdlog::debug("CALL async_send_request");
        // clang-format off
        // announce-URL может уже содержать query (rutracker: "/ann?magnet" или
        // "/ann?uk=PASSKEY") -- тогда параметры надо добавлять через '&', а не '?'
        const char *sep = announce_path.find('?') == std::string::npos ? "?" : "&";
        std::string path =
            announce_path + sep +
            "info_hash=" + ts.torrent.urlencoded_info_hash +
            "&peer_id=" + ts.client_id + 
            "&port=" + std::to_string(port) + 
            "&uploaded=" + std::to_string(ts.uploaded_bytes.load()) +
            "&downloaded=" + std::to_string(ts.received_bytes.load()) +
            "&left=" + std::to_string(ts.torrent.total_length - ts.verified_bytes()) +
            "&compact=1" + (event.empty() ? "" : "&event=" + event);
        // clang-format on
        co_return co_await async_http_tracker_conn.async_get(path, timeout);
    }

    void add_peers(std::vector<Peer> peers) {
        const auto now = std::chrono::steady_clock::now();
        for (const auto &peer : peers) {
            if (peer.port == 0)
                continue;
            if (auto existing = peer_list.find(peer); existing != peer_list.end()) {
                existing->second.seen = now;
                continue;
            }
            if (peer_list.size() == MAX_CANDIDATES) {
                const auto stale = std::find_if(peer_list.begin(), peer_list.end(), [&](const auto &entry) {
                    return !connected_peers.contains(entry.first) && now - entry.second.seen > std::chrono::minutes(2);
                });
                if (stale == peer_list.end())
                    break;
                peer_list.erase(stale);
            }
            peer_list.emplace(peer, Candidate{now});
        }
    }

  private:
    // Разбирает ответ трекера и бросает исключение с понятным текстом, если
    // запрос не удался или трекер вернул "failure reason".
    static BencodeVal parse_tracker_response(const AsyncHttpConn::response &ans) {
        if (ans.status_code == 0)
            throw std::runtime_error(ans.error.empty() ? "Tracker transport failed" : ans.error);
        if (!ans.success) {
            throw std::runtime_error("tracker request failed (status " +
                                     std::to_string(ans.status_code) + ")");
        }
        std::istringstream in(ans.data);
        BencodeVal resp = read_bencode(in);
        if (!resp.is_dict()) {
            throw std::runtime_error("tracker returned a non-bencode response");
        }
        const auto &d = resp.get_dict();
        auto fail = d.find("failure reason");
        if (fail != d.end()) {
            throw std::runtime_error("Tracker refused the announce");
        }
        return resp;
    }

    void apply_tracker_response(const BencodeVal &resp) {
        const auto &dict = resp.get_dict();
        auto new_interval = interval;
        if (const auto found = dict.find("interval"); found != dict.end()) {
            if (!found->second.is_int() || found->second.get_int() < 1)
                throw std::runtime_error("Invalid tracker interval");
            new_interval = static_cast<int>(std::min<int64_t>(found->second.get_int(), 86400));
        }
        // peers may be absent, for example when the response only carries peers6.
        if (const auto found = dict.find("peers"); found != dict.end()) {
            const auto &peers = found->second.get_str();
            if (peers.size() % 6 != 0)
                throw std::runtime_error("Invalid compact peer list");
            add_peers(parse_peers(peers.substr(0, MAX_CANDIDATES * 6)));
        }
        interval = new_interval;
    }

    void spawn_new_peers() {
        using namespace std::chrono_literals;
        spdlog::debug("Spawning new peers");
        const auto now = std::chrono::steady_clock::now();

        // Чистим хендлы давно завершившихся корутин (с запасом по времени, чтобы
        // не удалить cancellation_signal, пока asio ещё может с ним работать).
        peer_handles.remove_if([&](const PeerHandle &h) {
            return h.finished && now - h.finished_at > 5s;
        });

        std::erase_if(peer_list, [&](const auto &entry) {
            return !connected_peers.contains(entry.first) && now - entry.second.seen > 30min;
        });
        size_t attempts = 0;
        for (auto &[peer, candidate] : peer_list) {
            if (active_connections >= MAX_CONNECTIONS || connected_peers.size() >= MAX_OUTGOING ||
                attempts == 8) {
                break;
            }
            if (connected_peers.count(peer)) {
                continue;
            }
            if (candidate.retry > now)
                continue;
            connected_peers.emplace(peer);
            ++attempts;
            ++active_connections;
            auto &handle = peer_handles.emplace_back(peer);
            asio::co_spawn(
                ctx,
                [this, peer]() -> awaitable<void> {
                    // сколько ждать до следующей попытки подключения к этому пиру
                    auto delay = 30s;
                    bool useful = false;
                    try {
                        auto pc = co_await PeerConn::connect(ctx, peer, ts, make_hooks());
                        co_await pc->run();
                        useful = pc->downloaded_from_peer || pc->uploaded_to_peer;
                        if (pc->nothing_to_do) {
                            // друг другу не нужны; раздатчикам-сидам не стучимся часто
                            delay = ts.is_done() ? 600s : 120s;
                        } else if (pc->downloaded_all_what_can) {
                            delay = 120s; // у него сейчас нечего взять
                        }
                    } catch (const asio::system_error &e) {
                        if (e.code() == asio::error::operation_aborted) {
                            delay = 2s; // нас отменили (reconnect_peers) -- можно быстро
                        }
                        spdlog::warn("[{}] asio error: {} ({})", peer.str(), e.what(),
                                     e.code().message());
                    } catch (const std::exception &e) {
                        spdlog::warn("[{}] error: {}", peer.str(), e.what());
                    } catch (...) {
                        spdlog::warn("[{}] unknown exception", peer.str());
                    }
                    spdlog::debug("[{}] coroutine exited", peer.str());
                    // Освобождаем слот: раньше пир оставался в connected_peers
                    // навсегда и больше никогда не переподключался.
                    const auto t = std::chrono::steady_clock::now();
                    auto &candidate = peer_list.at(peer);
                    candidate.failures = useful ? 0 : std::min(candidate.failures + 1, 5u);
                    candidate.retry = t + std::min(delay * (1u << candidate.failures), 15min + 0s);
                },
                asio::bind_cancellation_slot(handle.cancel.slot(),
                    [this, peer, &handle](std::exception_ptr error) {
                        connected_peers.erase(peer);
                        finish_peer(handle, error);
                    }));
        }
    }
    void finish_peer(PeerHandle &handle, std::exception_ptr error) {
        --active_connections;
        handle.finished_at = std::chrono::steady_clock::now();
        handle.finished = true;
        if (!error)
            return;
        try {
            std::rethrow_exception(error);
        } catch (const std::exception &failure) {
            spdlog::warn("Peer operation failed: {}", failure.what());
        } catch (...) {
            spdlog::warn("Unknown peer operation failure");
        }
    }


};

#endif
