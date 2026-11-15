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
#define THREAD_COUNT 1

struct PeerHandle {
    Peer peer;
    asio::cancellation_signal cancel;
    bool finished = false; // корутина пира завершилась
    std::chrono::steady_clock::time_point finished_at{};
};

struct Downloader {
    TorrentState &ts;
    asio::io_context &ctx;
    std::string announce_host;
    std::string announce_path;
    AsyncHttpConn async_http_tracker_conn;
    std::set<Peer, PeerComparer> peer_list;
    std::set<Peer, PeerComparer> connected_peers;
    std::list<PeerHandle> peer_handles;
    std::set<Peer, PeerComparer> bad_peers; // (больше не используется, см. retry_after)
    // когда можно снова пробовать подключиться к пиру (после обрыва / отказа)
    std::map<Peer, std::chrono::steady_clock::time_point, PeerComparer> retry_after;
    static constexpr size_t MAX_CONNECTIONS = 50;
    std::string client_id = "-BT7105-123456789101";
    uint16_t port = 6888;
    int interval = 30;

    std::chrono::steady_clock::time_point last_tracker_contact;
    std::chrono::steady_clock::time_point last_progress;
    std::chrono::steady_clock::time_point last_saved_progress;
    uint64_t last_downloaded = 0;
    bool started = false;
    std::function<void()> on_complete;

    bool finished = false;            // run() завершился
    bool seed_after_complete = true;  // продолжать раздавать после скачивания
    bool stop_requested = false;      // просили остановиться (Ctrl+C)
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
        : ts(_ts), ctx(_ctx), announce_host(get_url_hostname(ts.torrent.announce_url)),
          announce_path(get_url_path(ts.torrent.announce_url)),
          async_http_tracker_conn(_ctx, parse_url(ts.torrent.announce_url)),
          last_tracker_contact(std::chrono::steady_clock::now()),
          last_progress(std::chrono::steady_clock::now()),
          last_saved_progress(std::chrono::steady_clock::now()) {}

    awaitable<void> run() {
        // сохраняем стейт в конце при выходе из функции
        defer({
            try {
                ts.try_save(fs::path(ts.torrent.info_hash + ".state"), peer_list);
            } catch (const std::exception &e) {
                spdlog::error("Failed to save state: {}", e.what());
            }
        });

        defer({ 
            ts.set_descriptors_to_readonly(); });

        defer({
            finished = true;
            if (on_complete) {
                on_complete();
            }
        });

        if (ts.is_done()) {
            if (!seed_after_complete) {
                spdlog::warn("Torrent already done, aborting");
                co_return;
            }
            spdlog::info("Torrent already complete, seeding");
            completed_announced = true; // 'completed' шлётся только при переходе в done
        }

        if (!started) {
            try {
                co_await async_send_start_and_recv_peers();
                started = true;
            } catch (const std::exception &e) {
                // Раньше тут был co_return: один сбойный ответ трекера при старте
                // молча убивал всю загрузку. Теперь повторим из основного цикла.
                spdlog::warn("Failed to notify tracker on startup: {} (will retry)",
                             e.what());
                last_tracker_contact = std::chrono::steady_clock::now() -
                                       std::chrono::seconds(std::max(0, interval - 15));
            }
        }
        spawn_new_peers();

        asio::steady_timer timer(ctx);
        auto last_clear = std::chrono::steady_clock::now();

        while (!stop_requested) {
            timer.expires_after(asio::chrono::seconds(1));
            co_await timer.async_wait(asio::use_awaitable);

            auto now = std::chrono::steady_clock::now();

            if (ts.is_done()) {
                if (!completed_announced) {
                    completed_announced = true;
                    spdlog::info("Torrent {} done", ts.torrent.info_hash);
                    try {
                        co_await async_send_request("completed");
                    } catch (const std::exception &e) {
                        spdlog::warn("Failed to notify tracker about completion: {}",
                                     e.what());
                    }
                    if (!seed_after_complete) {
                        break;
                    }
                    spdlog::info("Seeding now (Ctrl+C to stop)");
                }
            } else {
                auto cur_progress = ts.downloaded();
                if (cur_progress > last_downloaded) {
                    last_downloaded = cur_progress;
                    last_progress = now;
                }

                auto progress_elapsed =
                    std::chrono::duration_cast<std::chrono::seconds>(now - last_progress)
                        .count();
                if (progress_elapsed > 40) {
                    reconnect_peers();
                    last_progress = now; // сбрасываем таймер
                }

                // проверка зависших кусков
                auto clear_elapsed =
                    std::chrono::duration_cast<std::chrono::seconds>(now - last_clear)
                        .count();
                if (clear_elapsed > 30) {
                    ts.clear_downloading_pieces();
                    last_clear = now;
                }
            }

            // проверка трекера
            auto tracker_elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                                       now - last_tracker_contact)
                                       .count();
            if (tracker_elapsed >= interval) {
                try {
                    if (!started) {
                        co_await async_send_start_and_recv_peers();
                        started = true;
                    } else {
                        co_await async_send_empty_and_recv_peers();
                    }
                    last_tracker_contact = now;
                } catch (const std::exception &e) {
                    spdlog::warn("Tracker re-announce failed: {}", e.what());
                    // Раньше last_tracker_contact тут не обновлялся и трекер
                    // долбили запросом каждую секунду. Повтор через ~60 с.
                    last_tracker_contact =
                        now - std::chrono::seconds(std::max(0, interval - 60));
                }
            }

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
                    ts.try_save(fs::path(ts.torrent.info_hash + ".state"), peer_list);
                } catch (const std::exception &e) {
                    spdlog::error("Failed to save state: {}", e.what());
                }
                last_saved_progress = now;
            }
        }

        // Выходим: закрываем соединения и говорим трекеру, что уходим.
        for (auto &h : peer_handles) {
            if (!h.finished)
                h.cancel.emit(asio::cancellation_type::terminal);
        }
        try {
            co_await async_send_request("stopped");
        } catch (const std::exception &e) {
            spdlog::warn("Failed to notify tracker on shutdown: {}", e.what());
        }
    }

    /// Попросить рой остановиться (Ctrl+C): run() выйдет в течение секунды.
    void request_stop() { stop_requested = true; }

    /// Принять входящее соединение (handshake пира уже прочитан Listener'ом).
    void add_incoming(tcp::socket sock, Peer peer) {
        if (stop_requested || conns.size() >= MAX_CONNECTIONS + 20) {
            return; // сокет закроется деструктором
        }
        auto &handle = peer_handles.emplace_back(peer);
        asio::co_spawn(
            ctx,
            [this, peer, &handle, s = std::move(sock)]() mutable -> awaitable<void> {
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
                handle.finished_at = std::chrono::steady_clock::now();
                handle.finished = true;
            },
            asio::bind_cancellation_slot(handle.cancel.slot(), asio::detached));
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

    awaitable<AsyncHttpConn::response> async_send_request(std::string event = "") {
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
            "&downloaded=" + std::to_string(ts.downloaded()) +
            "&left=" + std::to_string(ts.torrent.total_length - ts.downloaded()) +
            "&compact=1" + "&event=" + event;
        // clang-format on
        try {
            auto res = co_await async_http_tracker_conn.async_get(path);
            spdlog::debug("RET async_send_request");
            co_return res;
        } catch (std::exception &e) {
            spdlog::error("WHOA WHOA {}", e.what());
        }
        co_return AsyncHttpConn::response{false, 404, "OLEG"};
    }

    void add_peers(std::vector<Peer> peers){
        for(auto i: peers){
            peer_list.insert(i);
        }
    }

  private:
    // Разбирает ответ трекера и бросает исключение с понятным текстом, если
    // запрос не удался или трекер вернул "failure reason".
    static BencodeVal parse_tracker_response(const AsyncHttpConn::response &ans) {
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
            throw std::runtime_error("tracker refused: " + fail->second.get_str());
        }
        return resp;
    }

    void apply_tracker_peers(const BencodeVal &resp) {
        const auto &d = resp.get_dict();
        auto it = d.find("peers");
        // peers может отсутствовать (например, пустой ответ или только peers6)
        if (it != d.end()) {
            update_peer_list(it->second.get_str());
        }
    }

    awaitable<void> async_send_start_and_recv_peers() {
        spdlog::debug("CALL async_send_start_and_recv_peers");
        auto ans = co_await async_send_request("started");
        BencodeVal resp_decoded = parse_tracker_response(ans);
        try {
            interval = resp_decoded.get_dict().at("interval").get_int();
        } catch (const std::exception &e) {
            interval = 30;
        }
        apply_tracker_peers(resp_decoded);
        spdlog::debug("RET async_send_start_and_recv_peers");
    }

    awaitable<void> async_send_empty_and_recv_peers() {
        spdlog::debug("CALL async_send_empty_and_recv_peers");
        auto ans = co_await async_send_request();
        BencodeVal resp_decoded = parse_tracker_response(ans);
        apply_tracker_peers(resp_decoded);
        spdlog::debug("RET async_send_empty_and_recv_peers");
    }

    void update_peer_list(const std::string &peers_str) {
        auto peers = parse_peers(peers_str);
        for (auto &p : peers) {
            peer_list.emplace(p);
        }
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

        for (auto peer : peer_list) {
            if (connected_peers.size() >= MAX_CONNECTIONS) {
                break;
            }
            if (connected_peers.count(peer)) {
                continue;
            }
            auto retry = retry_after.find(peer);
            if (retry != retry_after.end() && retry->second > now) {
                continue; // недавно обрывался -- даём ему отдохнуть
            }
            connected_peers.emplace(peer);
            auto& handle = peer_handles.emplace_back(peer);
            asio::co_spawn(
                ctx,
                [this, peer, &handle]() -> awaitable<void> {
                    // сколько ждать до следующей попытки подключения к этому пиру
                    auto delay = 30s;
                    try {
                        auto pc = co_await PeerConn::connect(ctx, peer, ts, make_hooks());
                        co_await pc->run();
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
                    connected_peers.erase(peer);
                    retry_after[peer] = t + delay;
                    handle.finished_at = t;
                    handle.finished = true;
                },
                asio::bind_cancellation_slot(handle.cancel.slot(), asio::detached));
        }
    }
    void reconnect_peers() {
        // Только отменяем. Раньше тут были peer_handles.clear() (уничтожал signal,
        // пока корутина ещё держала его slot) и connected_peers.clear() (давал
        // запустить дубликаты). Каждая корутина сама освободит свой слот при выходе.
        for (auto &h : peer_handles) {
            if (!h.finished)
                h.cancel.emit(asio::cancellation_type::terminal);
        }
        spdlog::info("[{}] Reconnecting to peers", ts.torrent.info_hash);
    }
};

#endif
