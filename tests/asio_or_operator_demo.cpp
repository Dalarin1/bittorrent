#include "asio.hpp"
#include <asio/experimental/awaitable_operators.hpp>
#include <iostream>
using namespace asio::experimental::awaitable_operators;
using asio::awaitable;
awaitable<void> waiter() {   // обычное ожидание таймера, как housekeeper
    asio::steady_timer t(co_await asio::this_coro::executor, std::chrono::seconds(30));
    co_await t.async_wait(asio::use_awaitable);
}
awaitable<void> quick_ok() {
    asio::steady_timer t(co_await asio::this_coro::executor, std::chrono::milliseconds(50));
    co_await t.async_wait(asio::use_awaitable);
}
awaitable<void> quick_throw() { co_await quick_ok(); throw std::runtime_error("boom"); }
awaitable<void> run(int which) {
    try {
        if (which == 0) co_await (quick_ok() || waiter());
        else            co_await (quick_throw() || waiter());
        std::cout << "  group returned normally\n";
    } catch (const std::exception &e) { std::cout << "  group threw: " << e.what() << "\n"; }
}
int main() {
    const char* names[] = {"normal return || 30s wait", "throw || 30s wait"};
    for (int w = 0; w < 2; w++) {
        std::cout << names[w] << ":\n";
        asio::io_context ctx;
        asio::co_spawn(ctx, run(w), asio::detached);
        asio::steady_timer guard(ctx, std::chrono::seconds(2));
        guard.async_wait([&](auto) { std::cout << "  >>> STUCK for 2s\n"; ctx.stop(); });
        ctx.run();
    }
}
