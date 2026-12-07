#include "utp_transport.hpp"
#include "race.hpp"
#include "utp.h"

#include <array>
#include <deque>
#include <unordered_map>
#include <vector>

using namespace std::chrono_literals;
using Udp = asio::ip::udp;

namespace {
constexpr size_t receive_limit = 512 * 1024;
constexpr size_t socket_limit = 1200;

asio::awaitable<void> wait_signal(asio::steady_timer &signal) {
    signal.expires_at(asio::steady_timer::time_point::max());
    asio::error_code error;
    co_await signal.async_wait(asio::redirect_error(asio::use_awaitable, error));
    const auto cancellation = co_await asio::this_coro::cancellation_state;
    if (cancellation.cancelled() != asio::cancellation_type::none)
        throw asio::system_error(asio::error::operation_aborted);
}
} // namespace

struct UtpStream::State {
    utp_socket *socket;
    asio::steady_timer readable;
    asio::steady_timer writable;
    std::deque<std::vector<uint8_t>> received;
    size_t unread = 0;
    size_t offset = 0;
    bool connected = false;
    bool eof = false;
    asio::error_code error;

    State(utp_socket *socket, asio::any_io_executor executor)
        : socket(socket), readable(executor), writable(executor) {}

    void wake() {
        readable.cancel();
        writable.cancel();
    }

    void close() {
        if (auto *active = std::exchange(socket, nullptr))
            utp_close(active);
        wake();
    }

    void fail(asio::error_code reason) {
        if (!error)
            error = reason;
        wake();
    }

    void check() const {
        if (error)
            throw asio::system_error(error);
        if (!socket)
            throw asio::system_error(asio::error::operation_aborted);
    }
};

UtpStream::UtpStream(std::shared_ptr<State> s) : state(std::move(s)) {}
UtpStream::UtpStream(UtpStream &&) noexcept = default;
UtpStream &UtpStream::operator=(UtpStream &&other) noexcept {
    if (this != &other) {
        close();
        state = std::move(other.state);
    }
    return *this;
}
UtpStream::~UtpStream() { close(); }

UtpStream::Executor UtpStream::executor() const { return state->readable.get_executor(); }
void UtpStream::close() noexcept {
    if (state)
        state->close();
}

asio::awaitable<void> UtpStream::read(void *buffer, size_t size) {
    auto &s = *state;
    auto *destination = static_cast<uint8_t *>(buffer);
    while (size != 0) {
        if (s.error)
            throw asio::system_error(s.error);
        if (s.received.empty()) {
            if (s.eof)
                throw asio::system_error(asio::error::eof);
            s.check();
            co_await wait_signal(s.readable);
            continue;
        }
        auto &front = s.received.front();
        const auto count = std::min(size, front.size() - s.offset);
        std::copy_n(front.data() + s.offset, count, destination);
        destination += count;
        size -= count;
        s.unread -= count;
        s.offset += count;
        if (s.offset == front.size()) {
            s.received.pop_front();
            s.offset = 0;
        }
        if (s.socket)
            utp_read_drained(s.socket);
    }
}

asio::awaitable<void> UtpStream::write(const void *buffer, size_t size) {
    auto &s = *state;
    auto *data = static_cast<const uint8_t *>(buffer);
    while (size != 0) {
        s.check();
        const auto count = utp_write(s.socket, const_cast<uint8_t *>(data), size);
        if (count < 0)
            throw asio::system_error(asio::error::connection_reset);
        if (count == 0) {
            co_await wait_signal(s.writable);
            continue;
        }
        data += count;
        size -= static_cast<size_t>(count);
    }
}

struct UtpService::Impl {
    Udp::socket udp;
    asio::steady_timer timer;
    std::unique_ptr<utp_context, decltype(&utp_destroy)> context{nullptr, utp_destroy};
    Accept accept;
    std::unordered_map<utp_socket *, std::shared_ptr<UtpStream::State>> streams;
    const bool ipv6;
    bool stopped = false;

    Impl(asio::io_context &ctx, Endpoint bind, bool dual_stack, Accept callback)
        : udp(ctx), timer(ctx), accept(std::move(callback)), ipv6(bind.address().is_v6()) {
        const Udp::endpoint local(bind.address(), bind.port());
        udp.open(local.protocol());
        if (ipv6)
            udp.set_option(asio::ip::v6_only(!dual_stack));
        udp.bind(local);
        udp.non_blocking(true);
        context.reset(utp_init(2));
        if (!context)
            throw std::runtime_error("Cannot initialize libutp");
        utp_context_set_userdata(context.get(), this);
        utp_context_set_option(context.get(), UTP_RCVBUF, static_cast<int>(receive_limit / 2));
        for (const int event : {UTP_SENDTO, UTP_ON_FIREWALL, UTP_ON_ACCEPT, UTP_ON_CONNECT,
                                UTP_ON_ERROR, UTP_ON_READ, UTP_ON_STATE_CHANGE, UTP_GET_READ_BUFFER_SIZE})
            utp_set_callback(context.get(), event, &Impl::dispatch);
    }

    static uint64 dispatch(utp_callback_arguments *args) {
        return static_cast<Impl *>(utp_context_get_userdata(args->context))->on_event(*args);
    }

    Udp::endpoint endpoint(const sockaddr *address, socklen_t size) const {
        Udp::endpoint result;
        if (size > result.capacity())
            throw std::runtime_error("Invalid uTP endpoint size");
        std::memcpy(result.data(), address, size);
        result.resize(size);
        if (ipv6 && result.address().is_v4())
            result.address(asio::ip::make_address_v6(asio::ip::v4_mapped, result.address().to_v4()));
        return result;
    }

    std::shared_ptr<UtpStream::State> add(utp_socket *socket) {
        auto stream = std::make_shared<UtpStream::State>(socket, udp.get_executor());
        streams.emplace(socket, stream);
        return stream;
    }

    uint64 on_event(const utp_callback_arguments &a) {
        switch (a.callback_type) {
        case UTP_SENDTO: {
            if (stopped)
                return 0;
            asio::error_code error;
            udp.send_to(asio::buffer(a.buf, a.len), endpoint(a.address, a.address_len), 0, error);
            // Dropped datagrams are retransmitted by libutp.
            return 0;
        }
        case UTP_ON_FIREWALL:
            return stopped || !accept || streams.size() >= socket_limit;
        case UTP_ON_ACCEPT: {
            auto state = add(a.socket);
            state->connected = true;
            const auto remote = endpoint(a.address, a.address_len);
            asio::post(udp.get_executor(),
                [this, stream = UtpStream(std::move(state)), remote]() mutable {
                    if (!stopped)
                        accept(std::move(stream), {remote.address(), remote.port()});
                });
            return 0;
        }
        default:
            break;
        }
        const auto it = streams.find(a.socket);
        if (it == streams.end())
            return 0;
        auto &s = *it->second;
        switch (a.callback_type) {
        case UTP_GET_READ_BUFFER_SIZE:
            return s.unread;
        case UTP_ON_CONNECT:
            s.connected = true;
            s.writable.cancel();
            break;
        case UTP_ON_READ:
            if (s.socket && !s.error && a.len != 0) {
                if (a.len > receive_limit - s.unread) {
                    s.fail(asio::error::no_buffer_space);
                    break;
                }
                s.received.emplace_back(a.buf, a.buf + a.len);
                s.unread += a.len;
                s.readable.cancel();
            }
            break;
        case UTP_ON_ERROR:
            if (a.error_code == UTP_ETIMEDOUT)
                s.fail(asio::error::timed_out);
            else if (a.error_code == UTP_ECONNREFUSED)
                s.fail(asio::error::connection_refused);
            else
                s.fail(asio::error::connection_reset);
            break;
        case UTP_ON_STATE_CHANGE:
            switch (a.state) {
            case UTP_STATE_WRITABLE:
                s.writable.cancel();
                break;
            case UTP_STATE_EOF:
                s.eof = true;
                s.readable.cancel();
                break;
            case UTP_STATE_DESTROYING:
                s.socket = nullptr;
                s.fail(asio::error::operation_aborted);
                streams.erase(it);
                break;
            }
            break;
        }
        return 0;
    }

    void tick() {
        timer.expires_after(25ms);
        timer.async_wait([this](const asio::error_code &error) {
            if (!error && !stopped) {
                utp_check_timeouts(context.get());
                utp_issue_deferred_acks(context.get());
                tick();
            }
        });
    }
};

UtpService::UtpService(asio::io_context &ctx, Endpoint bind, bool dual_stack, Accept accept)
    : impl(std::make_unique<Impl>(ctx, bind, dual_stack, std::move(accept))) {}
UtpService::~UtpService() { stop(); }

uint16_t UtpService::port() const { return impl->udp.local_endpoint().port(); }

asio::awaitable<void> UtpService::run() {
    auto &s = *impl;
    if (s.stopped)
        co_return;
    s.tick();
    // Large enough to receive any UDP datagram without truncation.
    std::array<uint8_t, 65536> packet{};
    while (!s.stopped) {
        Udp::endpoint from;
        asio::error_code error;
        const auto size = co_await s.udp.async_receive_from(asio::buffer(packet), from,
            asio::redirect_error(asio::use_awaitable, error));
        if (s.stopped)
            break;
        if (error == asio::error::connection_reset || error == asio::error::message_size)
            continue;
        if (error)
            throw asio::system_error(error);
        utp_process_udp(s.context.get(), packet.data(), size, from.data(),
                        static_cast<socklen_t>(from.size()));
        utp_issue_deferred_acks(s.context.get());
    }
}

void UtpService::stop() noexcept {
    auto &s = *impl;
    if (std::exchange(s.stopped, true))
        return;
    asio::error_code ignored;
    s.udp.close(ignored);
    s.timer.cancel();
    s.context.reset();
}

asio::awaitable<UtpStream> UtpService::connect(Endpoint peer) {
    auto &s = *impl;
    if (s.stopped)
        throw asio::system_error(asio::error::operation_aborted);
    if (s.streams.size() >= socket_limit)
        throw asio::system_error(asio::error::no_buffer_space);
    Udp::endpoint target(peer.address(), peer.port());
    if (s.ipv6 && target.address().is_v4())
        target.address(asio::ip::make_address_v6(asio::ip::v4_mapped, target.address().to_v4()));
    if (target.address().is_v6() != s.ipv6)
        throw asio::system_error(asio::error::address_family_not_supported);
    auto *socket = utp_create_socket(s.context.get());
    if (!socket)
        throw asio::system_error(asio::error::no_buffer_space);
    auto state = s.add(socket);
    UtpStream stream(state);
    if (utp_connect(socket, target.data(), static_cast<socklen_t>(target.size())) != 0)
        throw asio::system_error(asio::error::connection_refused);
    const auto connected = co_await race::with_timeout(
        [](UtpStream::State &pending) -> asio::awaitable<void> {
            while (!pending.connected) {
                pending.check();
                co_await wait_signal(pending.writable);
            }
        }(*state), 4s);
    if (!connected)
        throw asio::system_error(asio::error::timed_out);
    co_return std::move(stream);
}
