#include <charconv>
#include <string_view>
#include "session.hpp"
#include "spdlog/sinks/basic_file_sink.h"

namespace {

constexpr std::string_view help =
    "Usage: main --torrent FILE [options]\n"
    "  -t, --torrent FILE       BitTorrent v1 metadata (required)\n"
    "  -f, --folder DIRECTORY   Download directory (default: current directory)\n"
    "      --state-dir DIR      State directory (default: current directory)\n"
    "      --listen ADDRESS:PORT Listen address (default: 0.0.0.0:6888; 0 chooses a port)\n"
    "      --no-loopback        Skip outgoing loopback peer candidates\n"
    "      --no-dht             Disable DHT discovery\n"
    "      --dht-bootstrap HOST:PORT  Override DHT bootstrap (repeatable)\n"
    "      --no-seed            Exit after the download is verified\n"
    "      --reuse-files        Check existing files for reusable pieces\n"
    "      --legacy-layout      Use the old flat multi-file layout\n"
    "  -d, --debug              Enable debug logs\n"
    "  -h, --help               Show this help\n";

tcp::endpoint parse_listen(std::string_view endpoint) {
    const auto colon = endpoint.rfind(':');
    if (colon == std::string_view::npos)
        throw std::runtime_error("--listen expects IPv4:PORT or [IPv6]:PORT");
    auto host = endpoint.substr(0, colon);
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']')
        host = host.substr(1, host.size() - 2);
    asio::error_code error;
    const auto address = asio::ip::make_address(host, error);
    if (error)
        throw std::runtime_error("Invalid listen address");
    uint16_t port = 0;
    const auto end = endpoint.data() + endpoint.size();
    const auto result = std::from_chars(endpoint.data() + colon + 1, end, port);
    if (result.ec != std::errc{} || result.ptr != end)
        throw std::runtime_error("Invalid listen port");
    return {address, port};
}

} // namespace

int main(int argc, char **argv) {
    // auto file_logger = spdlog::basic_logger_mt("basic_logger", "logs/basic.txt");
    // spdlog::set_default_logger(file_logger);
    try {
        tcp::endpoint listen(tcp::v4(), 6888);
        bool seed = true;
        bool dht = true;
        bool no_loopback = false;
        std::vector<std::string> bootstrap;
        StorageOptions storage;
        fs::path torrent;
        auto destination = fs::current_path();

        for (int i = 1; i < argc; ++i) {
            const std::string_view arg(argv[i]);
            const auto value = [&]() -> const char * {
                if (++i == argc || std::string_view(argv[i]).empty() || argv[i][0] == '-')
                    throw std::runtime_error(std::string(arg) + " requires a value");
                return argv[i];
            };
            if (arg == "--help" || arg == "-h") {
                std::cout << help;
                return 0;
            } else if (arg == "-d" || arg == "--debug") {
                spdlog::set_level(spdlog::level::debug);
            } else if (arg == "--no-loopback") {
                no_loopback = true;
            } else if (arg == "--no-dht") {
                dht = false;
            } else if (arg == "--dht-bootstrap") {
                const std::string seed = value();
                const auto url = parse_url("udp://" + seed);
                uint16_t port = 0;
                const auto result = std::from_chars(url.port.data(), url.port.data() + url.port.size(), port);
                if (url.host.empty() || result.ec != std::errc{} ||
                    result.ptr != url.port.data() + url.port.size() || port == 0 || url.path != "/" ||
                    bootstrap.size() >= 16)
                    throw std::runtime_error("Invalid DHT bootstrap address or too many addresses");
                bootstrap.push_back(seed);
            } else if (arg == "--no-seed") {
                seed = false;
            } else if (arg == "--reuse-files") {
                storage.reuse_existing = true;
            } else if (arg == "--legacy-layout") {
                storage.legacy_layout = true;
            } else if (arg == "--listen") {
                listen = parse_listen(value());
            } else if (arg == "-t" || arg == "--torrent") {
                torrent = value();
            } else if (arg == "-f" || arg == "--folder") {
                destination = value();
            } else if (arg == "--state-dir") {
                storage.state_directory = fs::absolute(value()).lexically_normal();
                if (storage.state_directory.filename().empty() && storage.state_directory.has_relative_path())
                    storage.state_directory = storage.state_directory.parent_path();
                storage::check_directory_chain(storage.state_directory);
            } else {
                throw std::runtime_error("Unknown option: " + std::string(arg));
            }
        }
        if (torrent.empty())
            throw std::runtime_error("--torrent is required. See --help.");

        Torrent metadata(torrent);
        App app(metadata, destination, storage, listen, seed, no_loopback, dht, std::move(bootstrap));
        return app.run();
    } catch (const std::exception &error) {
        spdlog::error("{}", error.what());
        return 2;
    }
}
