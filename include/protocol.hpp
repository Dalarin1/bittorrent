#ifndef INCLUDE_PROTOCOL_HPP_
#define INCLUDE_PROTOCOL_HPP_
#include <iostream>
#include <string>
#include <vector>
#include <sstream>
#include <algorithm>
#include <cctype>
#include "asio.hpp"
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
        std::string error;
    };

    AsyncHttpConn(asio::io_context &ioc, URL url) : ctx(ioc) {
        protocol = url.protocol;
        use_ssl = url.protocol == "https";
        host = url.host;
        const std::string default_port = use_ssl ? "443" : "80";
        // Раньше порт из URL игнорировался: трекеры на нестандартных портах
        // (http://host:2710/announce) вообще не работали.
        port = url.port.empty() ? default_port : url.port;
        host_header = host.find(':') == std::string::npos ? host : "[" + host + "]";
        if (port != default_port)
            host_header += ":" + port;
    }
    awaitable<response> async_get(
        std::string path, std::chrono::seconds timeout = std::chrono::seconds(20));

  private:
    awaitable<response> async_get_impl(std::string path);
};

#endif // INCLUDE_PROTOCOL_HPP_
