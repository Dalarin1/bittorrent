#include <charconv>
#include <string_view>
#include "session.hpp"
#include "magnet.hpp"
#include "spdlog/sinks/rotating_file_sink.h"

namespace {

constexpr std::string_view help =
    "Usage: main (--torrent FILE | --magnet URI) [options]\n"
    "  -t, --torrent FILE       BitTorrent v1 metadata\n"
    "      --magnet URI         BitTorrent v1 magnet with a direct x.pe peer\n"
    "  -f, --folder DIRECTORY   Download directory (default: current directory)\n"
    "      --state-dir DIR      State directory (default: current directory)\n"
    "      --listen ADDRESS:PORT Listen address (default: 0.0.0.0:6888; 0 chooses a port)\n"
    "      --max-connections N  Total torrent peer slots (1-1024, default: 64)\n"
    "      --max-outgoing N     Outgoing torrent peer slots (0-1024, default: 50)\n"
    "      --download-limit N  Torrent download limit in KiB/s (0 = unlimited, default)\n"
    "      --upload-limit N    Torrent upload limit in KiB/s (0 = unlimited, default)\n"
    "      --transport MODE    tcp (default), utp, or auto (uTP then TCP)\n"
    "      --encryption MODE   disabled (default), allowed, or required\n"
    "      --no-loopback        Skip outgoing loopback peer candidates\n"
    "      --no-dht             Disable DHT discovery\n"
    "      --dht-bootstrap HOST:PORT  Override DHT bootstrap (repeatable)\n"
    "      --no-seed            Exit after the download is verified\n"
    "      --reuse-files        Check existing files for reusable pieces\n"
    "      --legacy-layout      Use the old flat multi-file layout\n"
    "      --log-file FILE      Also write logs to a rotating file\n"
    "      --log-size-kib N     Rotate at N KiB (1-1048576, default: 10240)\n"
    "      --log-backups N      Keep N rotated files (1-32, default: 3)\n"
    "  -d, --debug              Enable debug logs\n"
    "  -h, --help               Show this help\n";

size_t parse_limit(std::string_view flag, std::string_view value, size_t minimum, size_t maximum) {
    size_t limit = 0;
    const auto end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, limit);
    if (result.ec != std::errc{} || result.ptr != end || limit < minimum || limit > maximum)
        throw std::runtime_error(std::string(flag) + " expects an integer from " +
                                 std::to_string(minimum) + " to " + std::to_string(maximum));
    return limit;
}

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

void enable_file_log(const fs::path &path, size_t max_bytes, size_t backups) {
#ifdef SPDLOG_WCHAR_FILENAMES
    const auto filename = path.wstring();
#else
    const auto filename = path.string();
#endif
    const auto console = spdlog::default_logger();
    auto sinks = console->sinks();
    sinks.push_back(std::make_shared<spdlog::sinks::rotating_file_sink_mt>(filename, max_bytes, backups));
    auto logger = std::make_shared<spdlog::logger>("", sinks.begin(), sinks.end());
    logger->set_level(console->level());
    logger->flush_on(spdlog::level::info);
    spdlog::set_default_logger(std::move(logger));
}

} // namespace

int main(int argc, char **argv) {
    try {
        tcp::endpoint listen(tcp::v4(), 6888);
        bool seed = true;
        bool dht = true;
        bool no_loopback = false;
        std::vector<std::string> bootstrap;
        StorageOptions storage;
        PeerLimits peer_limits;
        fs::path torrent;
        std::string magnet;
        fs::path log_file;
        size_t log_size_kib = 10240;
        size_t log_backups = 3;
        bool log_rotation_configured = false;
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
            } else if (arg == "--max-connections") {
                peer_limits.total = parse_limit(arg, value(), 1, 1024);
            } else if (arg == "--max-outgoing") {
                peer_limits.outgoing = parse_limit(arg, value(), 0, 1024);
            } else if (arg == "--download-limit") {
                peer_limits.download_bytes_per_second = parse_limit(arg, value(), 0, UINT32_MAX) * uint64_t{1024};
            } else if (arg == "--upload-limit") {
                peer_limits.upload_bytes_per_second = parse_limit(arg, value(), 0, UINT32_MAX) * uint64_t{1024};
            } else if (arg == "--log-file") {
                log_file = value();
            } else if (arg == "--log-size-kib") {
                log_size_kib = parse_limit(arg, value(), 1, 1048576);
                log_rotation_configured = true;
            } else if (arg == "--log-backups") {
                log_backups = parse_limit(arg, value(), 1, 32);
                log_rotation_configured = true;
            } else if (arg == "--transport") {
                const std::string_view mode = value();
                if (mode == "tcp")
                    peer_limits.transport = PeerTransport::tcp;
                else if (mode == "utp")
                    peer_limits.transport = PeerTransport::utp;
                else if (mode == "auto")
                    peer_limits.transport = PeerTransport::automatic;
                else
                    throw std::runtime_error("--transport expects tcp, utp, or auto");
            } else if (arg == "--encryption") {
                const std::string_view mode = value();
                if (mode == "disabled")
                    peer_limits.encryption = PeerEncryption::disabled;
                else if (mode == "allowed")
                    peer_limits.encryption = PeerEncryption::allowed;
                else if (mode == "required")
                    peer_limits.encryption = PeerEncryption::required;
                else
                    throw std::runtime_error("--encryption expects disabled, allowed, or required");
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
            } else if (arg == "--magnet") {
                magnet = value();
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
        if (torrent.empty() && magnet.empty())
            throw std::runtime_error("--torrent is required unless --magnet is supplied. See --help.");
        if (!torrent.empty() && !magnet.empty())
            throw std::runtime_error("Specify exactly one of --torrent and --magnet. See --help.");
        if (!magnet.empty() && peer_limits.transport == PeerTransport::utp)
            throw std::runtime_error("Magnet metadata lookup currently requires TCP");

        if (log_file.empty() && log_rotation_configured)
            throw std::runtime_error("--log-size-kib and --log-backups require --log-file");
        if (!log_file.empty())
            enable_file_log(log_file, log_size_kib * 1024, log_backups);

        std::optional<MagnetMetadata> resolved;
        if (!magnet.empty())
            resolved.emplace(fetch_magnet(magnet, no_loopback, peer_limits.encryption));
        Torrent metadata = resolved ? std::move(resolved->torrent) : Torrent(torrent);
        App app(metadata, destination, storage, listen, seed, no_loopback, dht, std::move(bootstrap), peer_limits);
        if (resolved)
            app.session->downloader.add_peers({resolved->source}, Downloader::PeerSource::magnet);
        return app.run();
    } catch (const std::exception &error) {
        spdlog::error("{}", error.what());
        return 2;
    }
}
