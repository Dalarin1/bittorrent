#include <charconv>
#include <optional>
#include "torrent.hpp"
#include "spdlog/spdlog.h"
#include "spdlog/sinks/basic_file_sink.h"
#include "boss.hpp"
#include "sender.hpp"
#include "session.hpp"

int main(int argc, char **argv) {
    
    // auto file_logger = spdlog::basic_logger_mt("basic_logger", "logs/basic.txt");
    // spdlog::set_default_logger(file_logger);

    tcp::endpoint listen(tcp::v4(), 6888);
    bool seed = true;
    StorageOptions storage;
    

    fs::path torrent = fs::current_path() / "test" /
                       fs::path("tea.torrent");
    fs::path dest_folder = fs::current_path();
    for (int i = 1; i < argc; i++) {
        std::string arg(argv[i]);

        if (arg == "-d") {
            spdlog::set_level(spdlog::level::debug);
        }
        if (arg == "--no-seed") { // выйти сразу после скачивания
            seed = false;
        }
        if (arg == "--reuse-files") {
            storage.reuse_existing = true;
        }
        if (arg == "--legacy-layout") {
            storage.legacy_layout = true;
        }
        if (arg == "--listen") {
            if (++i >= argc) {
                spdlog::error("--listen expects an IPv4 address and port (ADDRESS:PORT)");
                return 2;
            }
            const std::string endpoint = argv[i];
            const auto colon = endpoint.find(':');
            asio::error_code ec;
            const auto address = asio::ip::make_address_v4(endpoint.substr(0, colon), ec);
            uint16_t port = 0;
            if (colon == std::string::npos || ec) {
                spdlog::error("Invalid IPv4 listen address: {}", endpoint);
                return 2;
            }
            const auto end = endpoint.data() + endpoint.size();
            const auto result = std::from_chars(endpoint.data() + colon + 1, end, port);
            if (result.ec != std::errc{} || result.ptr != end) {
                spdlog::error("Invalid listen port: {}", endpoint);
                return 2;
            }
            listen = tcp::endpoint(address, port);
        }
        if (arg == "-t" || arg == "--torrent") {
            if (++i >= argc) {
                spdlog::error("{} expects a torrent file", arg);
                return 2;
            }
            torrent = fs::path(argv[i]);
        }
        if(arg == "-f" || arg == "--folder"){
            if (++i >= argc) {
                spdlog::error("{} expects a destination directory", arg);
                return 2;
            }
            dest_folder = fs::path(argv[i]);
        }
    }

    std::optional<Torrent> metadata;
    try {
        metadata.emplace(torrent);
    } catch (const std::exception &error) {
        spdlog::error("{}", error.what());
        return 2;
    }

    App app(listen);
    app.seed = seed;
    try {
        app.add_torrent(*metadata, dest_folder, storage);
    } catch (const std::exception &error) {
        spdlog::error("{}", error.what());
        app.stop_all();
        return 2;
    }
}