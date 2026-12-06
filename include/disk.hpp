#pragma once
#include "asio.hpp"
#include <exception>
#include <type_traits>

template <class Operation>
auto run_disk(asio::thread_pool &pool, Operation operation) {
    using Result = std::invoke_result_t<Operation>;
    return asio::async_initiate<decltype(asio::use_awaitable), void(std::exception_ptr, Result)>(
        [&pool, operation = std::move(operation)](auto handler) mutable {
            auto guard = asio::make_work_guard(asio::get_associated_executor(handler));
            asio::post(pool, [operation = std::move(operation), handler = std::move(handler),
                              guard = std::move(guard)]() mutable {
                Result result{};
                std::exception_ptr error;
                try {
                    result = operation();
                } catch (...) {
                    error = std::current_exception();
                }
                asio::post(guard.get_executor(),
                    [handler = std::move(handler), result, error]() mutable { handler(error, result); });
            });
        }, asio::use_awaitable);
}
