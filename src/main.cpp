#include <charconv>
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
            if (i + 1 >= argc) {
                throw std::runtime_error("GDE TORRENT SUKA");
            }
            torrent = fs::path(argv[i + 1]);
        }
        if(arg == "-f" || arg == "--folder"){
            if (i + 1 >= argc) {
                throw std::runtime_error("GDE DESTINATION FOLDER SUKA");
            }
            dest_folder = fs::path(argv[i+1]);
        }
    }

    App app(listen);
    app.seed = seed;
    app.add_torrent(torrent, dest_folder);
}