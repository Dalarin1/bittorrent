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
#include "udp_tracker.hpp"
#include "async.hpp"
#include "defer.hpp"
#include "race.hpp"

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

struct PeerLimits {
    size_t total = 64;
    size_t outgoing = 50;
    uint64_t download_bytes_per_second = 0;
    uint64_t upload_bytes_per_second = 0;
};

struct Downloader {
    TorrentState &ts;
    asio::io_context &ctx;
    struct Tracker {
        std::string url;
        bool started = false;
    };
    std::vector<std::vector<Tracker>> trackers;
    std::string active_tracker;
    uint32_t tracker_key = std::random_device{}();
    enum class PeerSource { incoming, tracker, dht };
    struct Candidate {
        PeerSource source;
        std::chrono::steady_clock::time_point seen;
        std::chrono::steady_clock::time_point retry{};
        unsigned failures = 0;
    };
    std::map<Peer, Candidate, PeerComparer> peer_list;
    std::set<Peer, PeerComparer> connected_peers;
    std::list<PeerHandle> peer_handles;
    PeerLimits peer_limits;
    TransferRate download_rate;
    TransferRate upload_rate;
    static constexpr size_t MAX_CANDIDATES = 1024;
    size_t active_connections = 0;
    uint16_t port = 6888;
    int interval = 30;

    std::chrono::steady_clock::time_point next_announce{};
    std::chrono::steady_clock::time_point last_saved_progress = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point next_progress{};
    unsigned tracker_failures = 0;
    bool started = false;

    bool no_loopback = false;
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
        : ts(_ts), ctx(_ctx) {
        for (const auto &tier : ts.torrent.tracker_tiers) {
            auto &targets = trackers.emplace_back();
            for (const auto &url : tier)
                targets.push_back({url});
            std::shuffle(targets.begin(), targets.end(), rng);
        }
    }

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
                const auto verified = ts.verified_bytes();
                spdlog::info("Progress: {} / {} bytes verified, {} bytes received, {} peers",
                             verified, ts.torrent.total_length, ts.received_bytes.load(), conns.size());
                spdlog::debug("Swarm: {} bytes remaining, {} peer candidates, {} pending connections",
                              ts.torrent.total_length - verified, peer_list.size(),
                              active_connections - conns.size());
                next_progress = now + std::chrono::seconds(5);
            }

            const bool completed = ts.is_done() && !completed_announced;
            if (completed && !completion_scheduled) {
                next_announce = now;
                completion_scheduled = true;
            }
            if (trackers.empty() && completed && !seed_after_complete)
                break;
            if (!trackers.empty() && now >= next_announce) {
                const std::string event = !started ? "started" : completed ? "completed" : "";
                try {
                    co_await announce(event);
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
        if (started && !(co_await race::with_timeout(stop_trackers(), std::chrono::seconds(2))))
            spdlog::warn("Tracker request timed out");
        co_return saved;
    }

    void request_stop() { stop_requested = true; }

    /// Принять входящее соединение (handshake пира уже прочитан Listener'ом).
    void add_incoming(tcp::socket sock, Peer peer) {
        if (stop_requested || active_connections >= peer_limits.total ||
            peer_handles.size() >= 2 * peer_limits.total) {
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

    PeerHooks make_hooks(PeerSource source = PeerSource::incoming) {
        PeerHooks h;
        if (download_rate.bytes_per_second != 0)
            h.download_rate = &download_rate;
        if (upload_rate.bytes_per_second != 0)
            h.upload_rate = &upload_rate;
        h.on_open = [this, source](PeerConn &c) {
            conns.push_back(&c);
            const char *name = "incoming";
            switch (source) {
            case PeerSource::incoming: break;
            case PeerSource::tracker: name = "tracker"; break;
            case PeerSource::dht: name = "DHT"; break;
            }
            spdlog::debug("[{}] Peer connected via TCP, source={}", c.peer.str(), name);
        };
        h.on_close = [this](PeerConn &c) {
            conns.erase(std::remove(conns.begin(), conns.end(), &c), conns.end());
            if (optimistic == &c)
                optimistic = nullptr;
        };
        h.on_interest = [this](PeerConn &c) { on_peer_interest(c); };
        h.on_block = [this](PeerConn &source, uint32_t index, uint32_t begin, uint32_t length) {
            for (auto *peer : conns)
                if (peer != &source)
                    peer->cancel_download(index, begin, length);
        };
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
            optimistic != nullptr && optimistic->peer_interested && !unchoke.contains(optimistic);
        if (!opt_valid || choke_rounds % 3 == 0) {
            std::vector<PeerConn *> rest;
            for (auto *c : cand) {
                if (!unchoke.count(c))
                    rest.push_back(c);
            }
            optimistic = rest.empty() ? nullptr : rest[rng() % rest.size()];
        }
        if (optimistic) {
            unchoke.insert(optimistic);
            spdlog::debug("[{}] Optimistic unchoke", optimistic->peer.str());
        }

        for (auto *c : conns) {
            c->set_choking(!unchoke.count(c));
        }
        for (auto *c : conns) {
            c->up_mark = c->uploaded_to_peer;
            c->down_mark = c->downloaded_from_peer;
        }
        choke_rounds++;
    }

    void add_discovered_peers(std::vector<Peer> peers) {
        if (!stop_requested && !ts.torrent.private_torrent) {
            add_peers(std::move(peers), PeerSource::dht);
            spawn_new_peers();
        }
    }

    awaitable<BencodeVal> send_announce(const Tracker &tracker, std::string event,
                                       std::chrono::seconds timeout) {
        const auto url = parse_url(tracker.url);
        if (url.protocol == "udp")
            co_return co_await udp_announce(ctx, url, ts, port, std::move(event), tracker_key, timeout);

        // A tracker URL may already contain a query, including private credentials.
        const char *separator = url.path.find('?') == std::string::npos ? "?" : "&";
        std::string path = url.path + separator +
            "info_hash=" + ts.torrent.urlencoded_info_hash +
            "&peer_id=" + ts.client_id +
            "&port=" + std::to_string(port) +
            "&uploaded=" + std::to_string(ts.uploaded_bytes.load()) +
            "&downloaded=" + std::to_string(ts.received_bytes.load()) +
            "&left=" + std::to_string(ts.torrent.total_length - ts.verified_bytes()) +
            "&compact=1" + (event.empty() ? "" : "&event=" + event);
        AsyncHttpConn connection(ctx, url);
        co_return parse_tracker_response(co_await connection.async_get(std::move(path), timeout));
    }

    awaitable<void> stop_trackers() {
        for (auto &tier : trackers) {
            for (auto &tracker : tier) {
                if (!tracker.started || (ts.torrent.private_torrent && tracker.url != active_tracker))
                    continue;
                try {
                    co_await send_announce(tracker, "stopped", std::chrono::seconds(2));
                } catch (const std::exception &error) {
                    spdlog::debug("Tracker stopped announce failed: {}", error.what());
                }
            }
        }
    }

    awaitable<void> announce_to(Tracker &tracker, const std::string &event) {
        if (ts.torrent.private_torrent && !active_tracker.empty() && tracker.url != active_tracker) {
            for (auto &handle : peer_handles)
                if (!handle.finished)
                    handle.cancel.emit(asio::cancellation_type::terminal);
            peer_list.clear();
            active_tracker.clear();
        }
        auto response = co_await send_announce(tracker, tracker.started ? event : "started",
                                               std::chrono::seconds(3));
        apply_tracker_response(response);
        active_tracker = tracker.url;
        if (!tracker.started) {
            tracker.started = true;
            if (event == "completed")
                apply_tracker_response(co_await send_announce(tracker, event, std::chrono::seconds(3)));
        }
    }

    awaitable<void> announce(std::string event) {
        std::string failure = "No tracker available";
        const auto previous = active_tracker;
        if (ts.torrent.private_torrent && !previous.empty()) {
            for (auto &tier : trackers) {
                const auto tracker = std::find_if(tier.begin(), tier.end(),
                    [&](const Tracker &target) { return target.url == previous; });
                if (tracker != tier.end()) {
                    try {
                        co_await announce_to(*tracker, event);
                        co_return;
                    } catch (const std::exception &error) {
                        failure = error.what();
                    }
                    break;
                }
            }
        }
        for (auto &tier : trackers) {
            for (auto tracker = tier.begin(); tracker != tier.end() && !stop_requested; ++tracker) {
                if (ts.torrent.private_torrent && tracker->url == previous)
                    continue;
                try {
                    co_await announce_to(*tracker, event);
                    std::rotate(tier.begin(), tracker, std::next(tracker));
                    co_return;
                } catch (const std::exception &error) {
                    failure = error.what();
                }
            }
        }
        throw std::runtime_error(failure);
    }

    void add_peers(std::vector<Peer> peers, PeerSource source) {
        const auto now = std::chrono::steady_clock::now();
        for (const auto &peer : peers) {
            const auto address = peer.endpoint().address();
            if (peer.port == 0 || address.is_unspecified() || address.is_multicast())
                continue;
            if (no_loopback && address.is_loopback()) {
                spdlog::debug("Skipping loopback peer {}", peer.str());
                continue;
            }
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
            peer_list.emplace(peer, Candidate{source, now});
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
        for (const bool ipv6 : {false, true}) {
            if (const auto found = dict.find(ipv6 ? "peers6" : "peers"); found != dict.end()) {
                if (!ipv6 && found->second.is_list()) {
                    std::vector<Peer> peers;
                    for (const auto &entry : found->second.get_list()) {
                        const auto *peer = entry.get_if_dict();
                        if (!peer || !peer->contains("ip") || !peer->contains("port"))
                            continue;
                        const auto *ip = peer->at("ip").get_if_str();
                        const auto *port = peer->at("port").get_if_int();
                        if (!ip || !port || *port <= 0 || *port > 65535)
                            continue;
                        asio::error_code error;
                        const auto address = asio::ip::make_address(*ip, error);
                        if (!error)
                            peers.push_back(Peer::from_endpoint({address, static_cast<uint16_t>(*port)}));
                        if (peers.size() == MAX_CANDIDATES)
                            break;
                    }
                    add_peers(std::move(peers), PeerSource::tracker);
                } else {
                    const auto &peers = found->second.get_str();
                    const size_t width = ipv6 ? 18 : 6;
                    if (peers.size() % width != 0)
                        throw std::runtime_error("Invalid compact peer list");
                    add_peers(parse_peers(peers.substr(0, MAX_CANDIDATES * width), ipv6), PeerSource::tracker);
                }
            }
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
            if (active_connections >= peer_limits.total || connected_peers.size() >= peer_limits.outgoing ||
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
                [this, peer, source = candidate.source]() -> awaitable<void> {
                    // сколько ждать до следующей попытки подключения к этому пиру
                    auto delay = 30s;
                    bool useful = false;
                    try {
                        auto pc = co_await PeerConn::connect(ctx, peer, ts, make_hooks(source));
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
                    if (const auto entry = peer_list.find(peer); entry != peer_list.end()) {
                        auto &candidate = entry->second;
                        candidate.failures = useful ? 0 : std::min(candidate.failures + 1, 5u);
                        candidate.retry = t + std::min(delay * (1u << candidate.failures), 15min + 0s);
                    }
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
