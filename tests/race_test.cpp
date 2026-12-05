#include "race.hpp"
#include <asio/experimental/channel.hpp>
#include <iostream>
using asio::awaitable;
using namespace std::chrono_literals;
static const char* res;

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

awaitable<void> run() {
    auto t0 = std::chrono::steady_clock::now();
    auto el = [&]() { return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count(); };
    { bool exited = false; try { co_await race::first_of(thrower(), writerA(exited)); std::cout << "1 no throw?!\n"; }
      catch (const std::exception &e) { std::cout << "1 first_of: threw '" << e.what() << "' after " << el() << "ms, writer saw cancel: " << exited << "\n"; } }
    t0 = std::chrono::steady_clock::now();
    { try { co_await race::first_of(thrower(), waiter()); } catch (const std::exception &e) { std::cout << "2 first_of vs plain wait: threw after " << el() << "ms\n"; } }
    t0 = std::chrono::steady_clock::now();
    { auto r = co_await race::with_timeout(fast_int(), 2s);  std::cout << "3 with_timeout(fast): " << (r ? *r : -1) << " after " << el() << "ms\n"; }
    t0 = std::chrono::steady_clock::now();
    { auto r = co_await race::with_timeout(slow_int(), 200ms); std::cout << "4 with_timeout(slow): " << (r ? "value" : "nullopt(timeout)") << " after " << el() << "ms\n"; }
    t0 = std::chrono::steady_clock::now();
    { try { co_await race::with_timeout(failing_int(), 10s); } catch (const std::exception &e) { std::cout << "5 with_timeout(throws): rethrown '" << e.what() << "' after " << el() << "ms (not 10000)\n"; } }
    t0 = std::chrono::steady_clock::now();
    { bool ok = co_await race::with_timeout(waiter(), 100ms); std::cout << "6 with_timeout<void>(slow): completed=" << ok << " after " << el() << "ms\n"; }
}
int main() { asio::io_context ctx; asio::co_spawn(ctx, run(), asio::detached); ctx.run(); }
