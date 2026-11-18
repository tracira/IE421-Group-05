#include "storage.hpp"
#include "common.hpp"

#include <array>
#include <cerrno>
#include <fcntl.h>
#include <string_view>
#include <sys/file.h>
#include <system_error>
#include <unistd.h>

namespace oms {
namespace {

constexpr uint32_t max_payload = 512;
constexpr size_t legacy_header_size = 12;
constexpr size_t header_size = legacy_header_size + 4;
constexpr uint64_t initial_digest = 14695981039346656037ULL;
constexpr uint64_t digest_prime = 1099511628211ULL;

[[noreturn]] void io_error(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}

uint32_t checksum(std::string_view bytes) {
    uint32_t crc = 0xffffffff;
    for (const unsigned char byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ (0xedb88320U & (0U - (crc & 1U)));
        }
    }
    return ~crc;
}

uint64_t chain_digest(uint64_t previous, std::string_view bytes) {
    for (const unsigned char byte : bytes) {
        previous = (previous ^ byte) * digest_prime;
    }
    return (previous ^ 0xffU) * digest_prime;
}

void encode32(char* bytes, uint32_t value) {
    for (int i = 0; i < 4; ++i) {
        bytes[i] = static_cast<char>(value >> (8 * i));
    }
}

uint32_t decode32(const char* bytes) {
    uint32_t value = 0;
    for (int i = 0; i < 4; ++i) {
        value |= static_cast<uint32_t>(static_cast<unsigned char>(bytes[i])) << (8 * i);
    }
    return value;
}

size_t read_all(int fd, char* bytes, size_t size) {
    size_t offset = 0;
    while (offset < size) {
        const auto received = ::read(fd, bytes + offset, size - offset);
        if (received > 0) {
            offset += static_cast<size_t>(received);
        } else if (received == 0) {
            break;
        } else if (errno != EINTR) {
            io_error("read WAL");
        }
    }
    return offset;
}

void write_all(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto written = ::write(fd, bytes.data(), bytes.size());
        if (written > 0) {
            bytes.remove_prefix(static_cast<size_t>(written));
        } else if (written == 0) {
            throw std::runtime_error("write WAL made no progress");
        } else if (errno != EINTR) {
            io_error("write WAL");
        }
    }
}

void sync_file(int fd) {
    while (::fsync(fd) == -1) {
        if (errno != EINTR) {
            io_error("fsync");
        }
    }
}

void sync_parent(const std::filesystem::path& path) {
    const auto parent = path.has_parent_path() ? path.parent_path() : ".";
    const int directory = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory == -1) {
        io_error("open WAL directory");
    }
    try {
        sync_file(directory);
    } catch (...) {
        ::close(directory);
        throw;
    }
    ::close(directory);
}

}  // namespace

Journal::Journal(const std::filesystem::path& path)
    : fd_(::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0600)) {
    if (fd_ == -1) {
        io_error("open WAL");
    }
    try {
        if (::flock(fd_, LOCK_EX | LOCK_NB) == -1) {
            io_error("lock WAL");
        }
        sync_parent(path);
        off_t valid_end = 0;
        while (true) {
            std::array<char, header_size> header{};
            const size_t count = read_all(fd_, header.data(), legacy_header_size);
            if (count == 0) {
                break;
            }
            if (count < legacy_header_size) {
                if (::ftruncate(fd_, valid_end) == -1) {
                    io_error("truncate incomplete WAL record");
                }
                break;
            }
            const std::string_view version(header.data(), 4);
            if (version != "OMS1" && version != "OMS2") {
                throw std::runtime_error("invalid WAL header at record " +
                                         std::to_string(entries_.size() + 1));
            }
            if (version == "OMS2") {
                if (read_all(fd_, header.data() + legacy_header_size, 4) != 4) {
                    if (::ftruncate(fd_, valid_end) == -1) {
                        io_error("truncate incomplete WAL header");
                    }
                    break;
                }
                if (decode32(header.data() + legacy_header_size) !=
                    checksum(std::string_view(header.data(), legacy_header_size))) {
                    throw std::runtime_error("WAL header checksum mismatch at record " +
                                             std::to_string(entries_.size() + 1));
                }
            }
            const auto length = decode32(header.data() + 4);
            if (length == 0 || length > max_payload) {
                throw std::runtime_error("invalid WAL length at record " +
                                         std::to_string(entries_.size() + 1));
            }
            std::string payload(length, '\0');
            if (read_all(fd_, payload.data(), payload.size()) != payload.size()) {
                if (version == "OMS1") {
                    throw std::runtime_error("ambiguous OMS1 WAL tail at record " +
                                             std::to_string(entries_.size() + 1));
                }
                if (::ftruncate(fd_, valid_end) == -1) {
                    io_error("truncate incomplete WAL payload");
                }
                break;
            }
            if (decode32(header.data() + 8) != checksum(payload)) {
                throw std::runtime_error("WAL checksum mismatch at record " +
                                         std::to_string(entries_.size() + 1));
            }
            const auto previous = entries_.empty() ? initial_digest : entries_.back().digest;
            const auto digest = chain_digest(previous, payload);
            entries_.push_back({std::move(payload), digest});
            valid_end += static_cast<off_t>((version == "OMS2" ? header_size : legacy_header_size) +
                                            length);
        }
        // A previous process may have died before syncing its last complete record.
        sync_file(fd_);
    } catch (...) {
        ::close(fd_);
        throw;
    }
}

Journal::~Journal() {
    ::close(fd_);
}

void Journal::append(const std::string& payload) {
    if (payload.empty() || payload.size() > max_payload) {
        throw std::logic_error("invalid WAL payload size");
    }
    std::lock_guard lock(mutex_);
    std::string frame(header_size, '\0');
    frame.replace(0, 4, "OMS2");
    encode32(frame.data() + 4, static_cast<uint32_t>(payload.size()));
    encode32(frame.data() + 8, checksum(payload));
    encode32(frame.data() + legacy_header_size,
             checksum(std::string_view(frame.data(), legacy_header_size)));
    frame += payload;
    write_all(fd_, frame);
    sync_file(fd_);
    const auto previous = entries_.empty() ? initial_digest : entries_.back().digest;
    entries_.push_back({payload, chain_digest(previous, payload)});
}

uint64_t Journal::size() const {
    std::lock_guard lock(mutex_);
    return entries_.size();
}

uint64_t Journal::digest(uint64_t index) const {
    std::lock_guard lock(mutex_);
    require(index <= entries_.size(), "LOG_GAP");
    return index == 0 ? initial_digest : entries_[index - 1].digest;
}

std::vector<LogEntry> Journal::read(uint64_t first, uint64_t last) const {
    std::lock_guard lock(mutex_);
    require(first > 0 && first <= last && last <= entries_.size(), "LOG_GAP");
    return {entries_.begin() + (first - 1), entries_.begin() + last};
}

void create_promotion_marker(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600);
    if (fd == -1) {
        io_error("create promotion marker");
    }
    try {
        sync_file(fd);
    } catch (...) {
        ::close(fd);
        throw;
    }
    ::close(fd);
    sync_parent(path);
}

}  // namespace oms
