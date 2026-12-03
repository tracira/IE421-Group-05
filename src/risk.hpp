#pragma once

#include "orders.hpp"

#include <optional>

namespace oms {

struct RiskLimits {
    uint64_t max_quantity = 1000;
    uint64_t min_price = 1;
    uint64_t max_price = 100000;
    uint64_t max_notional = 1000000;
    uint64_t max_exposure = 2000;
    std::optional<uint64_t> desk_limit;
};

struct VenueConfig {
    bool recovery = false;
    bool selective_recovery = false;
    static constexpr size_t instrument_page_size = 32;
    static constexpr uint64_t max_snapshot_page = 32;
    uint64_t snapshot_page = 1;
    std::string gateway_session;
    RiskLimits limits;
};

struct Exposure {
    uint64_t bought = 0;
    uint64_t sold = 0;
    uint64_t working_buy = 0;
    uint64_t working_sell = 0;

    uint64_t reserved() const;
    uint64_t minimum_position() const;
    void include(const Order& order);
    std::string view(const std::string& instrument) const;
};

Exposure exposure(const Orders& orders, const std::string& instrument);
std::map<std::string, Exposure> desk_exposures(const Orders& orders);
void check_trade_risk(const Event& event, const Orders& orders, const RiskLimits& limits,
                      bool already_reserved = false);

}  // namespace oms
