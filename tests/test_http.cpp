#include "protocol.hpp"

awaitable<void> check_response(AsyncHttpConn &conn, std::string path) {
    const auto reply = co_await conn.async_get(path + "&info_hash=abc");
    const std::string expected = "d8:intervali1800e5:peers6:\x01\x02\x03\x04\x1a\xe1" "e";
    if (!reply.success || reply.status_code != 200 || reply.data != expected)
        throw std::runtime_error("unexpected HTTP status or body");
}

int main(int argc, char **argv) {
    if (argc != 2)
        return 2;
    asio::io_context ctx;
    const auto url = parse_url(argv[1]);
    AsyncHttpConn conn(ctx, url);
    auto result = asio::co_spawn(ctx, check_response(conn, url.path), asio::use_future);
    ctx.run();
    try {
        result.get();
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
