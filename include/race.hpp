#ifndef INCLUDE_RACE_HPP_
#define INCLUDE_RACE_HPP_
// Вспомогательные "гонки" корутин.
//
// Почему не operator|| из asio::experimental::awaitable_operators: он отменяет
// соседнюю ветку, только если первая завершилась УСПЕШНО. Если ветка бросила
// исключение (обрыв соединения, EOF, ошибка записи), соседняя не отменяется и вся
// группа висит, пока та не закончится сама. На практике: пир закрыл соединение, а
// мы узнавали об этом только по таймауту (минуты).
// Здесь первая завершившаяся ветка (хоть успехом, хоть исключением) отменяет вторую.
#include <chrono>
#include <exception>
#include <optional>
#include <type_traits>
#include <asio/experimental/parallel_group.hpp>
#include "asio.hpp"

namespace race {

/// Выполняет a и b параллельно. Возвращается, когда завершилась любая из них,
/// вторая отменяется. Исключение первой завершившейся пробрасывается.
inline asio::awaitable<void> first_of(asio::awaitable<void> a, asio::awaitable<void> b) {
    auto ex = co_await asio::this_coro::executor;
    auto [order, ea, eb] =
        co_await asio::experimental::make_parallel_group(
            asio::co_spawn(ex, std::move(a), asio::deferred),
            asio::co_spawn(ex, std::move(b), asio::deferred))
            .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
    std::exception_ptr e = order[0] == 0 ? ea : eb;
    if (e)
        std::rethrow_exception(e);
}

/// Выполняет op с ограничением по времени. Для T != void возвращает optional
/// (nullopt -- время вышло), для void возвращает bool (false -- время вышло).
/// Исключение op пробрасывается сразу, не дожидаясь таймера.
template <typename T>
auto with_timeout(asio::awaitable<T> op, std::chrono::steady_clock::duration d)
    -> asio::awaitable<std::conditional_t<std::is_void_v<T>, bool, std::optional<T>>> {
    auto ex = co_await asio::this_coro::executor;
    asio::steady_timer timer(ex, d);
    if constexpr (std::is_void_v<T>) {
        auto [order, e_op, ec] =
            co_await asio::experimental::make_parallel_group(
                asio::co_spawn(ex, std::move(op), asio::deferred),
                timer.async_wait(asio::deferred))
                .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
        if (order[0] == 0) {
            if (e_op)
                std::rethrow_exception(e_op);
            co_return true;
        }
        co_return false;
    } else {
        auto [order, e_op, r_op, ec] =
            co_await asio::experimental::make_parallel_group(
                asio::co_spawn(ex, std::move(op), asio::deferred),
                timer.async_wait(asio::deferred))
                .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
        if (order[0] == 0) {
            if (e_op)
                std::rethrow_exception(e_op);
            co_return std::optional<T>(std::move(r_op));
        }
        co_return std::nullopt;
    }
}

} // namespace race

#endif // INCLUDE_RACE_HPP_
