#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace oms {

struct Endpoint {
    std::string address;
    uint16_t port;
    static Endpoint parse(std::string_view value);
};

std::string request(const Endpoint& endpoint, std::string_view line, int timeout_ms = 400);
void serve(const Endpoint& endpoint,
           const std::function<std::optional<std::string>(std::string_view)>& handler);

}  // namespace oms
