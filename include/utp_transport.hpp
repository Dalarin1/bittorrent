#ifndef INCLUDE_UTP_TRANSPORT_HPP_
#define INCLUDE_UTP_TRANSPORT_HPP_

#include <functional>
#include <memory>
#include "asio.hpp"

enum class PeerTransport { tcp, utp, automatic };

class UtpService;

// One reliable byte stream, with its own cancellation-aware read/write waits.
class UtpStream {
  public:
    UtpStream(UtpStream &&) noexcept;
    UtpStream &operator=(UtpStream &&) noexcept;
    ~UtpStream();

    using Executor = asio::any_io_executor;
    Executor executor() const;
    void close() noexcept;
    asio::awaitable<void> read(void *buffer, size_t size);
    asio::awaitable<void> write(const void *buffer, size_t size);

  private:
    struct State;
    std::shared_ptr<State> state;
    explicit UtpStream(std::shared_ptr<State> s);
    friend class UtpService;
};

// A single UDP socket handles all uTP peers on the session's advertised port.
class UtpService {
  public:
    using Endpoint = asio::ip::tcp::endpoint;
    using Accept = std::function<void(UtpStream, Endpoint)>;

    UtpService(asio::io_context &ctx, Endpoint bind, bool dual_stack, Accept accept);
    ~UtpService();
    UtpService(const UtpService &) = delete;
    UtpService &operator=(const UtpService &) = delete;

    uint16_t port() const;
    asio::awaitable<void> run();
    void stop() noexcept;
    asio::awaitable<UtpStream> connect(Endpoint peer);

  private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

#endif
