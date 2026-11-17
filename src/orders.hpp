#pragma once

#include "common.hpp"

#include <map>
#include <utility>

namespace oms {

enum class State { open, partial, filled, cancelled, rejected };

struct Event {
    char kind{};
    std::string id;
    std::string order;
    uint64_t quantity{};
    uint64_t sequence{};
    State state{};

    static Event parse(const std::vector<std::string>& words);
    std::string encode(char separator = ',') const;
    bool operator==(const Event&) const = default;
};

bool terminal(State state);

struct Order {
    explicit Order(Event submission) : submission(std::move(submission)) {}

    bool terminal() const;
    uint64_t filled() const;
    std::string view() const;

    Event submission;
    std::string cancel_id;
    std::vector<Event> reports;
};

using Orders = std::map<std::string, Order, std::less<>>;
using Requests = std::map<std::string, Event, std::less<>>;

const Order& find_order(const Orders& orders, const std::string& id);

class OrderBook {
public:
    void verify(const Event& event) const;
    void apply(const Event& event);

    const Order& order(const std::string& id) const { return find_order(orders, id); }
    Orders orders;
    Requests requests;
};

}  // namespace oms
