#pragma once

#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <vector>

namespace oms {

inline constexpr uint32_t max_wal_payload = 512;

struct LogEntry {
    std::string payload;
    uint64_t digest;
};

class Journal {
public:
    explicit Journal(const std::filesystem::path& path);
    ~Journal();
    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    void append(const std::string& payload);
    uint64_t size() const;
    uint64_t digest(uint64_t index) const;
    std::vector<LogEntry> read(uint64_t first, uint64_t last) const;

private:
    int fd_;
    mutable std::mutex mutex_;
    std::vector<LogEntry> entries_;
};

void create_promotion_marker(const std::filesystem::path& path);

}  // namespace oms
