#include "protocol.hpp"

awaitable<void> check_response(AsyncHttpConn &conn, std::string path, bool reject) {
    const auto reply = co_await conn.async_get(path + "&info_hash=abc");
    if (reject) {
        if (reply.success || reply.status_code != 0 || !reply.data.empty())
            throw std::runtime_error("HTTP or TLS error was accepted");
    } else {
        const std::string expected = "d8:intervali1800e5:peers6:\x01\x02\x03\x04\x1a\xe1" "e";
        if (!reply.success || reply.status_code != 200 || reply.data != expected)
            throw std::runtime_error("unexpected HTTP status or body");
    }
}

int main(int argc, char **argv) {
    if (argc != 3)
        return 2;
    spdlog::set_level(spdlog::level::debug);
    asio::io_context ctx;
    const auto url = parse_url(argv[1]);
    AsyncHttpConn conn(ctx, url);
    auto result = asio::co_spawn(ctx, check_response(conn, url.path, std::string_view(argv[2]) == "reject"),
                                 asio::use_future);
    ctx.run();
    try {
        result.get();
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
