#pragma once

#include "orders.hpp"

namespace oms {

struct RiskLimits {
    uint64_t max_quantity = 1000;
    uint64_t min_price = 1;
    uint64_t max_price = 100000;
    uint64_t max_notional = 1000000;
    uint64_t max_exposure = 2000;
};

struct VenueConfig {
    bool recovery = false;
    std::string gateway_session;
    RiskLimits limits;
};

struct Exposure {
    uint64_t bought = 0;
    uint64_t sold = 0;
    uint64_t working_buy = 0;
    uint64_t working_sell = 0;

    uint64_t reserved() const;
    std::string view(const std::string& instrument) const;
};

Exposure exposure(const Orders& orders, const std::string& instrument);
void check_trade_risk(const Event& event, const Orders& orders, const RiskLimits& limits,
                      bool already_reserved = false);

}  // namespace oms
