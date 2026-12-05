#include "race.hpp"
#include <iostream>
using asio::awaitable;
using namespace std::chrono_literals;

awaitable<void> writerA(bool &exited) {   // redirect_error + cancellation_state, как в PeerConn::writer
    auto cs = co_await asio::this_coro::cancellation_state;
    asio::steady_timer t(co_await asio::this_coro::executor);
    for (int n = 0; n < 5; n++) {
        t.expires_at(asio::steady_timer::time_point::max());
        asio::error_code ec;
        co_await t.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (cs.cancelled() != asio::cancellation_type::none) { exited = true; co_return; }
    }
}
awaitable<void> thrower() {
    asio::steady_timer t(co_await asio::this_coro::executor, 50ms);
    co_await t.async_wait(asio::use_awaitable);
    throw std::runtime_error("reader failed");
}
awaitable<void> waiter() { asio::steady_timer t(co_await asio::this_coro::executor, 30s); co_await t.async_wait(asio::use_awaitable); }
awaitable<int> slow_int() { asio::steady_timer t(co_await asio::this_coro::executor, 5s); co_await t.async_wait(asio::use_awaitable); co_return 7; }
awaitable<int> fast_int() { asio::steady_timer t(co_await asio::this_coro::executor, 20ms); co_await t.async_wait(asio::use_awaitable); co_return 7; }
awaitable<int> failing_int() { throw std::runtime_error("eof"); co_return 0; }

void check(bool condition, const char *description) {
    if (!condition)
        throw std::runtime_error(description);
}

awaitable<void> run() {
    bool cancelled = false;
    bool threw = false;
    try {
        co_await race::first_of(thrower(), writerA(cancelled));
    } catch (const std::runtime_error &error) {
        threw = std::string_view(error.what()) == "reader failed";
    }
    check(threw && cancelled, "first_of must propagate the error and cancel the writer");

    threw = false;
    try {
        co_await race::first_of(thrower(), waiter());
    } catch (const std::runtime_error &error) {
        threw = std::string_view(error.what()) == "reader failed";
    }
    check(threw, "first_of must cancel a plain timer on error");

    const auto value = co_await race::with_timeout(fast_int(), 2s);
    check(value == 7, "fast operation must return its value");
    const auto timeout = co_await race::with_timeout(slow_int(), 200ms);
    check(!timeout, "slow value operation must time out");

    threw = false;
    try {
        co_await race::with_timeout(failing_int(), 10s);
    } catch (const std::runtime_error &error) {
        threw = std::string_view(error.what()) == "eof";
    }
    check(threw, "with_timeout must propagate the operation error");

    const auto completed = co_await race::with_timeout(waiter(), 100ms);
    check(!completed, "slow void operation must time out");
}

int main() {
    asio::io_context ctx;
    auto result = asio::co_spawn(ctx, run(), asio::use_future);
    ctx.run();
    try {
        result.get();
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
