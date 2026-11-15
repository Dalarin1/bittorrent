#ifndef INCLUDE_PROTOCOL_HPP_
#define INCLUDE_PROTOCOL_HPP_
#include <iostream>
#include <string>
#include <vector>
#include <sstream>
#include <algorithm>
#include <cctype>
#include "asio.hpp"
#include "race.hpp"
#include "asio/ssl.hpp"
#include "spdlog/spdlog.h"
using tcp = asio::ip::tcp;
using asio::awaitable;

#define MAX_PACKET_SIZE INT16_MAX

std::string urlencode(const std::string &url);

std::string urldecode(const std::string &url);

std::string get_url_hostname(const std::string &url);

std::string get_url_path(const std::string &url);

struct URL {
    std::string protocol, host, port, path; // port пустой, если в URL не указан
};
URL parse_url(const std::string &url);


struct AsyncHttpConn {
    asio::io_context &ctx;
    std::string protocol;
    std::string host;
    std::string port;
    std::string host_header; // значение заголовка Host (с портом, если он нестандартный)
    bool use_ssl;

    struct response {
        bool success;
        int status_code;
        std::string data;
    };

    AsyncHttpConn(asio::io_context &ioc, URL url) : ctx(ioc) {
        protocol = url.protocol;
        use_ssl = url.protocol == "https";
        host = url.host;
        const std::string default_port = use_ssl ? "443" : "80";
        // Раньше порт из URL игнорировался: трекеры на нестандартных портах
        // (http://host:2710/announce) вообще не работали.
        port = url.port.empty() ? default_port : url.port;
        host_header = port == default_port ? host : host + ":" + port;
    }
    ~AsyncHttpConn() {}

    // Тело ответа с Transfer-Encoding: chunked -> обычные байты
    static std::string decode_chunked(const std::string &raw) {
        std::string out;
        size_t pos = 0;
        while (pos < raw.size()) {
            size_t eol = raw.find("\r\n", pos);
            if (eol == std::string::npos)
                break;
            std::string size_str = raw.substr(pos, eol - pos);
            size_t semi = size_str.find(';'); // расширения чанка
            if (semi != std::string::npos)
                size_str.resize(semi);
            size_t chunk = 0;
            try {
                chunk = std::stoul(size_str, nullptr, 16);
            } catch (...) {
                break;
            }
            pos = eol + 2;
            if (chunk == 0)
                break;
            if (pos + chunk > raw.size()) { // оборванный ответ: берём что есть
                out.append(raw, pos, std::string::npos);
                break;
            }
            out.append(raw, pos, chunk);
            pos += chunk + 2;
        }
        return out;
    }

    // Общая часть для http и https: запрос, заголовки, тело. Всё асинхронно.
    template <class Stream>
    awaitable<response> do_request(Stream &s, const std::string &path) {
        std::string request = "GET " + path +
                              " HTTP/1.1\r\n"
                              "Connection: close\r\n"
                              "Host: " + host_header +
                              "\r\n"
                              "User-Agent: qBittorrent/4.6.0\r\n"
                              "Accept: text/*\r\n"
                              "Accept-Encoding: identity\r\n"
                              "\r\n";
        co_await asio::async_write(s, asio::buffer(request.data(), request.size()),
                                   asio::use_awaitable);

        asio::streambuf buf;
        co_await asio::async_read_until(s, buf, "\r\n\r\n", asio::use_awaitable);

        std::istream response_stream(&buf);
        std::string http_version;
        int status_code = 0;
        std::string status_message;
        response_stream >> http_version >> status_code;
        std::getline(response_stream, status_message);

        bool chunked = false;
        std::string header;
        while (std::getline(response_stream, header) && header != "\r") {
            std::string low = header;
            std::transform(low.begin(), low.end(), low.begin(),
                           [](unsigned char c) { return (char)std::tolower(c); });
            if (low.rfind("transfer-encoding:", 0) == 0 &&
                low.find("chunked") != std::string::npos)
                chunked = true;
        }

        // Тело: то, что уже лежит в буфере + всё до закрытия соединения.
        // Раньше "body << &response_buf" на пустом буфере ставил failbit и
        // всё тело терялось, а asio::read() внутри корутины блокировал поток.
        constexpr size_t MAX_BODY = 4 * 1024 * 1024;
        std::string raw;
        auto drain = [&]() {
            raw.append(asio::buffers_begin(buf.data()), asio::buffers_end(buf.data()));
            buf.consume(buf.size());
        };
        drain();
        asio::error_code ec;
        while (raw.size() < MAX_BODY) {
            co_await asio::async_read(s, buf, asio::transfer_at_least(1),
                                      asio::redirect_error(asio::use_awaitable, ec));
            drain();
            if (ec)
                break; // eof (или обрыв) -- тело закончилось
        }

        std::string body = chunked ? decode_chunked(raw) : std::move(raw);
        spdlog::debug("Got ans from thracker: {}", body);
        co_return response{status_code == 200, status_code, std::move(body)};
    }

    // Общий таймаут на весь запрос к трекеру (резолв + подключение + ответ): без него
    // зависший трекер подвешивал и обычный announce, и корректное завершение.
    awaitable<response> async_get(std::string path) {
        auto r = co_await race::with_timeout(async_get_impl(std::move(path)),
                                             std::chrono::seconds(20));
        if (!r) {
            spdlog::error("Tracker request timed out");
            co_return response{false, 0, "tracker request timed out"};
        }
        co_return std::move(*r);
    }

    awaitable<response> async_get_impl(std::string path) {
        spdlog::debug("CALL async_get ");
        if (protocol == "udp") {
            spdlog::error("UDP trackers are not supported yet ({})", host);
            co_return response{false, 0, "UDP trackers are not supported"};
        }
        try {
            tcp::resolver resolver = tcp::resolver(ctx);
            spdlog::debug("Host: [{}], port: [{}]", host, port);
            auto endpoints =
                co_await resolver.async_resolve(host, port, asio::use_awaitable);

            if (use_ssl) {
                // https
                asio::ssl::context ssl_ctx(asio::ssl::context::sslv23_client);
                asio::ssl::stream<tcp::socket> ssl_socket(ctx, ssl_ctx);
                // SNI: без него трекеры за общим IP / CDN рвут хендшейк
                SSL_set_tlsext_host_name(ssl_socket.native_handle(), host.c_str());

                co_await asio::async_connect(ssl_socket.lowest_layer(), endpoints,
                                             asio::use_awaitable);
                co_await ssl_socket.async_handshake(
                    asio::ssl::stream<tcp::socket>::client, asio::use_awaitable);
                co_return co_await do_request(ssl_socket, path);
            } else {
                // http
                tcp::socket socket(ctx);
                co_await asio::async_connect(socket, endpoints, asio::use_awaitable);
                co_return co_await do_request(socket, path);
            }
        } catch (std::exception &e) {
            spdlog::error("Tracker request failed: {}", e.what());
            co_return response{false, 0, "tracker request failed"};
        }
    }
};

#endif // INCLUDE_PROTOCOL_HPP_