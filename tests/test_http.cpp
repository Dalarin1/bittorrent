// Проверка AsyncHttpConn против локального сервера (tests/srv.py).
// Запуск:  python3 srv.py 2710 split &   ./test_http "http://localhost:2710/ann?uk=PASSKEY"
//          python3 srv.py 2710 chunked & ./test_http "http://localhost:2710/ann?uk=PASSKEY"
// Сборка: g++ -std=c++20 -I include -DASIO_STANDALONE test_http.cpp include/protocol.cpp -pthread
//         (в песочнице у меня asio/ssl.hpp был заглушен, у вас собирается как обычно)
#include "protocol.hpp"
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
int main(int, char** argv) {
    asio::io_context ctx;
    std::string url = argv[1];
    URL u = parse_url(url);
    std::cout << "parse: proto=" << u.protocol << " host=" << u.host << " port=" << u.port
              << " path=" << u.path << " | get_url_path=" << get_url_path(url) << "\n";
    AsyncHttpConn conn(ctx, u);
    asio::co_spawn(ctx, [&]() -> awaitable<void> {
        auto path = u.path + (u.path.find('?') == std::string::npos ? "?" : "&") + "info_hash=abc";
        auto r = co_await conn.async_get(path);
        std::cout << "success=" << r.success << " status=" << r.status_code
                  << " body_size=" << r.data.size() << "\n";
    }, asio::detached);
    ctx.run();
}
