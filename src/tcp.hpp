#pragma once

#include <atomic>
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

using Handler = std::function<std::optional<std::string>(std::string_view)>;

class TcpListener {
public:
    explicit TcpListener(const Endpoint& endpoint);
    ~TcpListener();
    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    void serve(const Handler& handler, const std::atomic_bool* stopping = nullptr);

private:
    int fd_;
};

void serve(const Endpoint& endpoint, const Handler& handler);

}  // namespace oms
