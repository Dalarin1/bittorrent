#include "downloader.hpp"
#include "udp_tracker.hpp"

awaitable<BencodeVal> Downloader::send_announce(const Tracker &tracker, std::string event,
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

awaitable<void> Downloader::stop_trackers() {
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

awaitable<void> Downloader::announce_to(Tracker &tracker, const std::string &event) {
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

awaitable<void> Downloader::announce(std::string event) {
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

BencodeVal Downloader::parse_tracker_response(const AsyncHttpConn::response &ans) {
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

void Downloader::apply_tracker_response(const BencodeVal &resp) {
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
