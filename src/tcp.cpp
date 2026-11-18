#include "tcp.hpp"
#include "common.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace oms {
namespace {

using Clock = std::chrono::steady_clock;
constexpr size_t max_line = 16384;

[[noreturn]] void socket_error(const char* operation, int error = errno) {
    throw TransportError(std::string(operation) + ": " + std::strerror(error));
}

class Socket {
public:
    explicit Socket(int fd) : fd(fd) {
        if (fd == -1) {
            socket_error("socket");
        }
    }
    ~Socket() { ::close(fd); }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    const int fd;
};

sockaddr_in socket_address(const Endpoint& endpoint) {
    sockaddr_in peer{};
    peer.sin_family = AF_INET;
    peer.sin_port = htons(endpoint.port);
    require(::inet_pton(AF_INET, endpoint.address.c_str(), &peer.sin_addr) == 1, "BAD_ADDRESS");
    return peer;
}

void configure(int fd) {
    if (::fcntl(fd, F_SETFL, O_NONBLOCK) == -1 ||
        ::fcntl(fd, F_SETFD, FD_CLOEXEC) == -1) {
        socket_error("fcntl socket");
    }
    const int enabled = 1;
    if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled)) == -1) {
        socket_error("setsockopt TCP_NODELAY");
    }
}

void wait_for(int fd, short events, Clock::time_point deadline) {
    while (true) {
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
            deadline - Clock::now()).count();
        if (remaining <= 0) {
            throw TransportError("socket deadline expired");
        }
        pollfd descriptor{fd, events, 0};
        const int ready = ::poll(&descriptor, 1, static_cast<int>(remaining));
        if (ready > 0) {
            return;
        }
        if (ready == 0) {
            throw TransportError("socket deadline expired");
        }
        if (errno != EINTR) {
            socket_error("poll");
        }
    }
}

void send_line(int fd, std::string_view line, Clock::time_point deadline) {
    if (line.size() > max_line || line.find('\n') != std::string_view::npos) {
        throw TransportError("invalid outgoing TCP frame");
    }
    std::string frame(line);
    frame += '\n';
    std::string_view remaining(frame);
    while (!remaining.empty()) {
        wait_for(fd, POLLOUT, deadline);
        const auto sent = ::send(fd, remaining.data(), remaining.size(), 0);
        if (sent > 0) {
            remaining.remove_prefix(static_cast<size_t>(sent));
        } else if (sent == 0) {
            throw TransportError("socket send made no progress");
        } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
            socket_error("send");
        }
    }
}

std::string receive_line(int fd, Clock::time_point deadline) {
    std::string line;
    while (true) {
        wait_for(fd, POLLIN, deadline);
        char buffer[2048];
        const auto received = ::recv(fd, buffer, sizeof(buffer), 0);
        if (received == 0) {
            throw TransportError("connection closed before a reply");
        }
        if (received == -1) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                continue;
            }
            socket_error("recv");
        }
        const std::string_view chunk(buffer, static_cast<size_t>(received));
        const auto end = chunk.find('\n');
        const auto data = chunk.substr(0, end);
        if (line.size() + data.size() > max_line) {
            throw TransportError("incoming TCP frame exceeds size limit");
        }
        line.append(data);
        if (end != std::string_view::npos) {
            return line;
        }
    }
}

}  // namespace

Endpoint Endpoint::parse(std::string_view value) {
    const auto words = split(value, ':');
    require(words.size() == 2, "EXPECTED_IPV4_ADDRESS_AND_PORT");
    const auto port = number(words[1]);
    require(port > 0 && port <= 65535, "BAD_PORT");
    Endpoint endpoint{words[0], static_cast<uint16_t>(port)};
    socket_address(endpoint);
    return endpoint;
}

std::string request(const Endpoint& endpoint, std::string_view line, int timeout_ms) {
    const auto peer = socket_address(endpoint);
    Socket connection(::socket(AF_INET, SOCK_STREAM, 0));
    configure(connection.fd);
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
    if (::connect(connection.fd, reinterpret_cast<const sockaddr*>(&peer), sizeof(peer)) == -1) {
        if (errno != EINPROGRESS) {
            socket_error("connect");
        }
        wait_for(connection.fd, POLLOUT, deadline);
        int error = 0;
        socklen_t size = sizeof(error);
        if (::getsockopt(connection.fd, SOL_SOCKET, SO_ERROR, &error, &size) == -1) {
            socket_error("getsockopt SO_ERROR");
        }
        if (error != 0) {
            socket_error("connect", error);
        }
    }
    send_line(connection.fd, line, deadline);
    return receive_line(connection.fd, deadline);
}

TcpListener::TcpListener(const Endpoint& endpoint) {
    const auto local = socket_address(endpoint);
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ == -1) {
        socket_error("socket");
    }
    const int enabled = 1;
    if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) == -1 ||
        ::bind(fd_, reinterpret_cast<const sockaddr*>(&local), sizeof(local)) == -1 ||
        ::listen(fd_, 128) == -1) {
        const int error = errno;
        ::close(fd_);
        socket_error("listen", error);
    }
}

TcpListener::~TcpListener() {
    ::close(fd_);
}

void TcpListener::serve(const Handler& handler, const std::atomic_bool* stopping) {
    while (!stopping || !stopping->load()) {
        if (stopping) {
            pollfd descriptor{fd_, POLLIN, 0};
            const int ready = ::poll(&descriptor, 1, 50);
            if (ready == 0 || (ready == -1 && errno == EINTR)) {
                continue;
            }
            if (ready == -1) {
                socket_error("poll listener");
            }
        }
        const int fd = ::accept(fd_, nullptr, nullptr);
        if (fd == -1 && (errno == EINTR || errno == ECONNABORTED)) {
            continue;
        }
        Socket connection(fd);
        try {
            configure(connection.fd);
            const auto line = receive_line(connection.fd, Clock::now() + std::chrono::seconds(2));
            std::optional<std::string> reply;
            try {
                reply = handler(line);
            } catch (const CommandError& error) {
                reply = std::string("ERR ") + error.what();
            } catch (const TransportError&) {
                reply = "ERR UNAVAILABLE";
            }
            if (reply) {
                send_line(connection.fd, *reply, Clock::now() + std::chrono::seconds(2));
            }
        } catch (const TransportError&) {
            // A disconnected client can retry using the original request identity.
        }
    }
}

void serve(const Endpoint& endpoint, const Handler& handler) {
    TcpListener(endpoint).serve(handler);
}

}  // namespace oms
