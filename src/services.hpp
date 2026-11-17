#pragma once

#include "tcp.hpp"

#include <filesystem>

namespace oms {

enum class Role { primary, backup };
enum class Mode { sync, async };

void run_exchange(const Endpoint& listen, const std::filesystem::path& wal,
                  uint64_t max_quantity);
void run_oms(const Endpoint& listen, const std::filesystem::path& wal, const Endpoint& exchange,
             Role role, const std::optional<Endpoint>& peer, Mode mode);

}  // namespace oms
