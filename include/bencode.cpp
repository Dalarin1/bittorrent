#include "bencode.hpp"

#include <array>
#include <charconv>
#include <stdexcept>
#include <string_view>

namespace {

constexpr size_t MAX_INPUT_BYTES = 16 * 1024 * 1024;
constexpr size_t MAX_DEPTH = 64;
constexpr size_t MAX_VALUES = 250000;

class Decoder {
  public:
    explicit Decoder(std::string_view input) : input(input) {}

    BencodeVal parse() {
        auto result = value(0);
        if (pos != input.size())
            fail("trailing bytes");
        return result;
    }

    BencodeVal parse_prefix(std::string_view &remaining) {
        auto result = value(0);
        remaining.remove_prefix(pos);
        return result;
    }

    std::string_view info_bytes;

  private:
    std::string_view input;
    size_t pos = 0;
    size_t remaining_values = MAX_VALUES;

    [[noreturn]] void fail(const char *reason) const {
        throw std::runtime_error("Invalid bencode at byte " + std::to_string(pos) +
                                 ": " + reason);
    }

    char peek() const {
        if (pos == input.size())
            fail("unexpected end of input");
        return input[pos];
    }

    std::string_view take_until(char delimiter) {
        const auto end = input.find(delimiter, pos);
        if (end == std::string_view::npos)
            fail("missing delimiter");
        const auto field = input.substr(pos, end - pos);
        pos = end + 1;
        return field;
    }

    std::string string() {
        const auto field = take_until(':');
        if (field.empty() || field.front() < '0' || field.front() > '9' ||
            (field.size() > 1 && field.front() == '0'))
            fail("invalid string length");
        size_t length = 0;
        const auto end = field.data() + field.size();
        const auto result = std::from_chars(field.data(), end, length);
        if (result.ec != std::errc{} || result.ptr != end)
            fail("invalid string length");
        if (length > input.size() - pos)
            fail("truncated string");
        const auto bytes = input.substr(pos, length);
        pos += length;
        return std::string(bytes);
    }

    BencodeVal integer() {
        ++pos;
        const auto field = take_until('e');
        BEN_Int number = 0;
        const auto end = field.data() + field.size();
        const auto result = std::from_chars(field.data(), end, number);
        if (result.ec != std::errc{} || result.ptr != end || field == "-0" ||
            (field.size() > 1 && field.front() == '0') ||
            (field.size() > 2 && field[0] == '-' && field[1] == '0'))
            fail("invalid integer");
        return BencodeVal(number);
    }

    BencodeVal list(size_t depth) {
        ++pos;
        BEN_List result;
        while (peek() != 'e')
            result.push_back(value(depth + 1));
        ++pos;
        return BencodeVal(std::move(result));
    }

    BencodeVal dictionary(size_t depth) {
        ++pos;
        BEN_Dict result;
        while (peek() != 'e') {
            auto key = string();
            const auto start = pos;
            auto item = value(depth + 1);
            if (depth == 0 && key == "info")
                info_bytes = input.substr(start, pos - start);
            if (!result.emplace(std::move(key), std::move(item)).second)
                fail("duplicate dictionary key");
        }
        ++pos;
        return BencodeVal(std::move(result));
    }

    BencodeVal value(size_t depth) {
        if (depth > MAX_DEPTH)
            fail("nesting limit exceeded");
        if (remaining_values == 0)
            fail("value count limit exceeded");
        --remaining_values;
        const char tag = peek();
        switch (tag) {
        case 'i': return integer();
        case 'l': return list(depth);
        case 'd': return dictionary(depth);
        default:
            if (tag >= '0' && tag <= '9')
                return BencodeVal(string());
            fail("invalid value");
        }
    }
};

} // namespace

BencodeVal read_bencode_prefix(std::string_view &input) {
    return Decoder(input).parse_prefix(input);
}

BencodeVal read_bencode(std::istream &file, std::string *raw_info) {
    std::string input;
    std::array<char, 8192> chunk;
    while (file.read(chunk.data(), chunk.size()) || file.gcount() != 0) {
        const auto size = static_cast<size_t>(file.gcount());
        if (size > MAX_INPUT_BYTES - input.size())
            throw std::runtime_error("Bencode input exceeds 16 MiB");
        input.append(chunk.data(), size);
    }
    if (file.bad() || !file.eof())
        throw std::runtime_error("Could not read bencode input");

    Decoder decoder(input);
    auto result = decoder.parse();
    if (raw_info)
        raw_info->assign(decoder.info_bytes);
    return result;
}

std::string encode_bencode(const BencodeVal &val) {
    std::string out;

    if (val.is_int()) {
        out += 'i';
        out += std::to_string(val.get_int());
        out += 'e';
    } else if (val.is_str()) {
        const std::string &s = val.get_str();
        out += std::to_string(s.size());
        out += ':';
        out += s;
    } else if (val.is_list()) {
        out += 'l';
        for (const auto &item : val.get_list())
            out += encode_bencode(item);
        out += 'e';
    } else if (val.is_dict()) {
        out += 'd';
        for (const auto &[key, value] : val.get_dict()) {
            out += std::to_string(key.size());
            out += ':';
            out += key;
            out += encode_bencode(value);
        }
        out += 'e';
    }

    return out;
}

std::string bencode_string(const std::string &s) {
    return std::to_string(s.size()) + ":" + s;
}

std::string bencode_int(int64_t i) { return "i" + std::to_string(i) + "e"; }
std::string bencode_int(uint64_t i) { return "i" + std::to_string(i) + "e"; }

std::string bencode_dict(const std::vector<std::pair<std::string, std::string>> &items) {
    std::string result = "d";
    for (const auto &[key, val] : items) {
        result += bencode_string(key) + val;
    }
    result += "e";
    return result;
}

std::string bencode_list(const std::vector<std::string> &items) {
    std::string result = "l";
    for (const auto &item : items) {
        result += item;
    }
    result += "e";
    return result;
}

void print_bencodeval(const BencodeVal &bv, std::ostream &out, bool _endl) {
    if (bv.is_int()) {
        out << bv.get_int();
    }
    if (bv.is_str()) {
        out << "\"" << bv.get_str() << "\"";
    }
    if (bv.is_list()) {
        out << "[ ";
        std::vector list = bv.get_list();
        for (const auto &i : list) {
            print_bencodeval(i, out, false);
        }
        out << " ]";
    }
    if (bv.is_dict()) {
        out << "{ ";
        for (const auto &[k, v] : bv.get_dict()) {
            out << "\"" << k << "\" : ";
            print_bencodeval(v, out, false);
        }
        out << " }";
    }
    if (_endl) {
        out << std::endl;
    } else {
        out << ", ";
    }
}
