#include "protocol.hpp"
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
    size_t scheme_end = url.find("://");
    size_t host_start = (scheme_end == std::string::npos) ? 0 : scheme_end + 3;
    size_t host_end = url.find_first_of(":/?#", host_start);
    if (host_end == std::string::npos)
        host_end = url.size();
    return url.substr(host_start, host_end - host_start);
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
    host_end = url.find_first_of("/?:#", pos);
    if (host_end == std::string::npos) {
        res.host = url.substr(pos);
        res.path = "/";
        return res;
    }
    res.host = url.substr(pos, host_end - pos);
    size_t p = host_end;
    if (url[p] == ':') { // порт: http://host:2710/announce
        size_t port_end = url.find_first_of("/?#", p + 1);
        res.port = url.substr(
            p + 1, port_end == std::string::npos ? std::string::npos : port_end - (p + 1));
        if (port_end == std::string::npos) {
            res.path = "/";
            return res;
        }
        p = port_end;
    }
    res.path = url.substr(p);
    if (res.path[0] != '/') // "http://host?x=1" -> "/?x=1"
        res.path.insert(0, "/");
    return res;
}