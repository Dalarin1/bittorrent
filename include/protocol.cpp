#include "protocol.hpp"
#include "race.hpp"
#include "asio/ssl.hpp"
#include <array>
#include <charconv>
#include <string_view>
#include "spdlog/spdlog.h"

std::string urlencode(const std::string &url) {
    std::string result;
    for (char c : url) {
        if (std::isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~') {
            result.push_back(c);
        } else {
            result.push_back('%');
            char hex[3];
            snprintf(hex, sizeof(hex), "%02X", static_cast<unsigned char>(c));
            result.append(hex);
        }
    }
    return result;
}

std::string urldecode(const std::string &url) {
    std::string result;
    for (size_t i = 0; i < url.size(); i++) {
        if (url[i] == '%') {
            std::string hex = url.substr(i + 1, 2);
            char decoded = static_cast<int>(std::stoi(hex, nullptr, 16));
            i += 2;
            result.push_back(decoded);
        } else {
            result.push_back(url[i]);
        }
    }
    return result;
}

std::string get_url_hostname(const std::string &url) {
    return parse_url(url).host;
}

std::string get_url_path(const std::string &url) {
    // раньше для "http://host:2710/announce" возвращалось ":2710/announce"
    return parse_url(url).path;
}

URL parse_url(const std::string &url) {
    URL res;
    size_t prot_end, host_end, pos;
    prot_end = url.find("://");
    if (prot_end != std::string::npos) {
        res.protocol = url.substr(0, prot_end);
        pos = prot_end + 3;
    } else {
        res.protocol = "";
        pos = 0;
    }
    if (pos == url.size())
        return res;
    size_t p;
    if (url[pos] == '[') {
        host_end = url.find(']', pos + 1);
        if (host_end == std::string::npos)
            return res;
        res.host = url.substr(pos + 1, host_end - pos - 1);
        p = host_end + 1;
    } else {
        p = url.find_first_of(":/?#", pos);
        if (p == std::string::npos)
            p = url.size();
        res.host = url.substr(pos, p - pos);
    }
    if (p < url.size() && url[p] == ':') {
        size_t end = url.find_first_of("/?#", p + 1);
        if (end == std::string::npos)
            end = url.size();
        res.port = url.substr(p + 1, end - p - 1);
        p = end;
    }
    if (p < url.size() && url[p] != '/' && url[p] != '?' && url[p] != '#')
        return {};
    if (p == url.size()) {
        res.path = "/";
        return res;
    }
    res.path = url.substr(p, url.find('#', p) - p);
    if (res.path.empty() || res.path[0] != '/') // "http://host?x=1" -> "/?x=1"
        res.path.insert(0, "/");
    return res;
}

namespace {

constexpr size_t MAX_FRAMING = 64 * 1024;
constexpr size_t MAX_BODY = 4 * 1024 * 1024;

std::string_view trim_http(std::string_view text) {
    const auto first = text.find_first_not_of(" \t");
    if (first == std::string_view::npos)
        return {};
    return text.substr(first, text.find_last_not_of(" \t") - first + 1);
}

size_t http_number(std::string_view text, int base) {
    if (text.empty())
        throw std::runtime_error("Missing HTTP length");
    size_t number = 0;
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, number, base);
    if (result.ec != std::errc{} || result.ptr != end)
        throw std::runtime_error("Invalid HTTP length");
    return number;
}

template <class Stream> class HttpResponseReader {
  public:
    explicit HttpResponseReader(Stream &stream) : stream(stream) {}

    awaitable<AsyncHttpConn::response> read() {
        const auto status_line = co_await line();
        if (!(status_line.starts_with("HTTP/1.1 ") || status_line.starts_with("HTTP/1.0 ")) ||
            status_line.size() < 12 || (status_line.size() > 12 && status_line[12] != ' '))
            throw std::runtime_error("Invalid HTTP status line");
        const auto status = http_number(std::string_view(status_line).substr(9, 3), 10);
        if (status < 100 || status > 599)
            throw std::runtime_error("Invalid HTTP status code");

        bool chunked = false;
        std::optional<size_t> length;
        for (;;) {
            const auto header = co_await line();
            if (header.empty())
                break;
            const auto colon = header.find(':');
            if (colon == std::string::npos || colon == 0)
                throw std::runtime_error("Invalid HTTP header");
            auto name = lower(header.substr(0, colon));
            const auto value = trim_http(std::string_view(header).substr(colon + 1));
            if (name == "content-length") {
                if (length)
                    throw std::runtime_error("Duplicate Content-Length");
                length = http_number(value, 10);
            } else if (name == "transfer-encoding") {
                if (chunked || lower(std::string(value)) != "chunked")
                    throw std::runtime_error("Unsupported Transfer-Encoding");
                chunked = true;
            }
        }
        if (chunked && length)
            throw std::runtime_error("Conflicting HTTP body lengths");
        if (status != 200)
            co_return AsyncHttpConn::response{false, static_cast<int>(status), {}};

        std::string body;
        if (chunked) {
            for (;;) {
                const auto header = co_await line();
                const auto size = http_number(std::string_view(header).substr(0, header.find(';')), 16);
                if (size == 0) {
                    // The zero chunk is followed by optional trailers and a blank line.
                    for (;;) {
                        const auto trailer = co_await line();
                        if (trailer.empty())
                            break;
                        if (trailer.find(':') == std::string::npos)
                            throw std::runtime_error("Invalid HTTP trailer");
                    }
                    break;
                }
                co_await append_exact(body, size);
                std::string terminator;
                co_await append_exact(terminator, 2);
                if (terminator != "\r\n" || framing_left < 2)
                    throw std::runtime_error("Invalid HTTP chunk terminator or framing limit exceeded");
                framing_left -= 2;
            }
        } else if (length) {
            co_await append_exact(body, *length);
        } else {
            body.resize(buffer.size());
            take_buffer(body.data(), body.size());
            std::array<char, 8192> bytes;
            for (;;) {
                asio::error_code error;
                const auto count = co_await stream.async_read_some(
                    asio::buffer(bytes), asio::redirect_error(asio::use_awaitable, error));
                if (count > MAX_BODY - body.size())
                    throw std::runtime_error("HTTP body exceeds the size limit");
                body.append(bytes.data(), count);
                if (error == asio::error::eof)
                    break;
                if (error)
                    throw asio::system_error(error);
            }
        }
        co_return AsyncHttpConn::response{true, static_cast<int>(status), std::move(body)};
    }

  private:
    Stream &stream;
    asio::streambuf buffer{MAX_FRAMING};
    size_t framing_left = MAX_FRAMING;

    static std::string lower(std::string text) {
        std::transform(text.begin(), text.end(), text.begin(),
                       [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        return text;
    }

    void take_buffer(char *out, size_t count) {
        const auto copied = asio::buffer_copy(asio::buffer(out, count), buffer.data());
        buffer.consume(copied);
    }

    awaitable<std::string> line() {
        const auto count = co_await asio::async_read_until(stream, buffer, "\r\n", asio::use_awaitable);
        if (count > framing_left)
            throw std::runtime_error("HTTP framing exceeds the size limit");
        framing_left -= count;
        std::string value(count - 2, '\0');
        take_buffer(value.data(), value.size());
        buffer.consume(2);
        co_return value;
    }

    awaitable<void> append_exact(std::string &body, size_t count) {
        if (count > MAX_BODY - body.size())
            throw std::runtime_error("HTTP body exceeds the size limit");
        const auto start = body.size();
        body.resize(start + count);
        const auto buffered = std::min(buffer.size(), count);
        take_buffer(body.data() + start, buffered);
        if (buffered < count)
            co_await asio::async_read(stream, asio::buffer(body.data() + start + buffered, count - buffered),
                                      asio::use_awaitable);
    }
};

template <class Stream>
awaitable<AsyncHttpConn::response> do_request(Stream &stream, const std::string &host_header,
                                             const std::string &path) {
    const std::string request = "GET " + path + " HTTP/1.1\r\n"
        "Connection: close\r\nHost: " + host_header + "\r\n"
        "User-Agent: bittorrent-client/0.1\r\nAccept-Encoding: identity\r\n\r\n";
    co_await asio::async_write(stream, asio::buffer(request), asio::use_awaitable);
    HttpResponseReader reader(stream);
    co_return co_await reader.read();
}

} // namespace

awaitable<AsyncHttpConn::response> AsyncHttpConn::async_get(
    std::string path, std::chrono::seconds timeout) {
    auto result = co_await race::with_timeout(async_get_impl(std::move(path)), timeout);
    if (!result) {
        spdlog::warn("Tracker request timed out");
        co_return response{false, 0, {}, "Tracker request timed out"};
    }
    co_return std::move(*result);
}

awaitable<AsyncHttpConn::response> AsyncHttpConn::async_get_impl(std::string path) {
    if (protocol == "udp") {
        spdlog::warn("UDP trackers are not supported");
        co_return response{false, 0, {}, "UDP trackers are not supported"};
    }
    try {
        tcp::resolver resolver(ctx);
        auto endpoints = co_await resolver.async_resolve(host, port, asio::use_awaitable);
        if (use_ssl) {
            asio::ssl::context ssl_ctx(asio::ssl::context::tls_client);
            ssl_ctx.set_default_verify_paths();
            asio::ssl::stream<tcp::socket> socket(ctx, ssl_ctx);
            socket.set_verify_mode(asio::ssl::verify_peer);
            socket.set_verify_callback(asio::ssl::host_name_verification(host));
            asio::error_code address_error;
            asio::ip::make_address(host, address_error);
            if (address_error && !SSL_set_tlsext_host_name(socket.native_handle(), host.c_str()))
                throw std::runtime_error("Cannot set TLS server name");

            co_await asio::async_connect(socket.lowest_layer(), endpoints, asio::use_awaitable);
            co_await socket.async_handshake(asio::ssl::stream_base::client, asio::use_awaitable);
            co_return co_await do_request(socket, host_header, path);
        }
        tcp::socket socket(ctx);
        co_await asio::async_connect(socket, endpoints, asio::use_awaitable);
        co_return co_await do_request(socket, host_header, path);
    } catch (const std::exception &error) {
        spdlog::warn("Tracker request failed: {}", error.what());
        co_return response{false, 0, {}, error.what()};
    }
}
