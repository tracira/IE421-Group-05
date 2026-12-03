#include "risk.hpp"

#include <limits>

namespace oms {
namespace {

uint64_t add(uint64_t first, uint64_t second) {
    require(first <= std::numeric_limits<uint64_t>::max() - second, "RISK_EXPOSURE_OVERFLOW");
    return first + second;
}

}  // namespace

uint64_t Exposure::reserved() const {
    const auto net = bought >= sold ? bought - sold : sold - bought;
    return add(net, add(working_buy, working_sell));
}

std::string Exposure::view(const std::string& instrument) const {
    const auto net = bought >= sold ? std::to_string(bought - sold) :
                                    "-" + std::to_string(sold - bought);
    return "OK RISK " + instrument + " " + net + " " + std::to_string(working_buy) + " " +
           std::to_string(working_sell) + " " + std::to_string(reserved());
}

uint64_t Exposure::minimum_position() const {
    const bool long_position = bought >= sold;
    const auto net = long_position ? bought - sold : sold - bought;
    const auto opposite = long_position ? working_sell : working_buy;
    return net > opposite ? net - opposite : 0;
}

void Exposure::include(const Order& order) {
    const bool buy = order.submission.side == 'B';
    auto& filled = buy ? bought : sold;
    auto& working = buy ? working_buy : working_sell;
    filled = add(filled, order.filled());
    if (!order.terminal()) {
        working = add(working, order.submission.quantity - order.filled());
    }
}

Exposure exposure(const Orders& orders, const std::string& instrument) {
    Exposure totals;
    for (const auto& [id, order] : orders) {
        if (order.submission.instrument == instrument) {
            totals.include(order);
        }
    }
    return totals;
}

std::map<std::string, Exposure> desk_exposures(const Orders& orders) {
    std::map<std::string, Exposure> totals;
    for (const auto& [id, order] : orders) {
        totals[order.submission.instrument].include(order);
    }
    return totals;
}

void check_trade_risk(const Event& event, const Orders& orders, const RiskLimits& limits,
                      bool already_reserved) {
    require(!event.instrument.empty(), "RISK_REQUIRES_INSTRUMENT_SIDE_PRICE");
    require(event.quantity <= limits.max_quantity, "RISK_QUANTITY");
    require(event.price >= limits.min_price && event.price <= limits.max_price, "RISK_PRICE");
    require(event.quantity <= limits.max_notional / event.price, "RISK_NOTIONAL");
    const auto current = exposure(orders, event.instrument).reserved();
    const auto increment = already_reserved ? 0 : event.quantity;
    require(current <= limits.max_exposure && increment <= limits.max_exposure - current,
            "RISK_EXPOSURE");
}

}  // namespace oms
