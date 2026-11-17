#pragma once

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace oms {

struct CommandError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

struct TransportError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

inline uint64_t number(std::string_view word) {
    if (word.empty()) {
        throw CommandError("BAD_NUMBER");
    }
    uint64_t value{};
    const auto [end, error] = std::from_chars(word.data(), word.data() + word.size(), value);
    if (error != std::errc{} || end != word.data() + word.size()) {
        throw CommandError("BAD_NUMBER");
    }
    return value;
}

inline std::vector<std::string> split(std::string_view value, char separator = ' ') {
    std::vector<std::string> words;
    while (!value.empty()) {
        const auto end = value.find(separator);
        if (end == 0) {
            throw CommandError("BAD_FRAME");
        }
        words.emplace_back(value.substr(0, end));
        if (end == std::string_view::npos) {
            return words;
        }
        value.remove_prefix(end + 1);
        if (value.empty()) {
            throw CommandError("BAD_FRAME");
        }
    }
    return words;
}

inline void require(bool condition, const char* error) {
    if (!condition) {
        throw CommandError(error);
    }
}

inline void check_id(std::string_view id) {
    require(!id.empty() && id.size() <= 64 &&
                id.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                                     "abcdefghijklmnopqrstuvwxyz-_.") == std::string_view::npos,
            "BAD_ID");
}

}  // namespace oms
