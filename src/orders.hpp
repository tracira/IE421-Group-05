#pragma once

#include "common.hpp"

#include <map>
#include <set>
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
    std::string instrument{};
    char side{};
    uint64_t price{};
    std::string venue_order{};
    uint64_t execution{};

    static Event parse(const std::vector<std::string>& words);
    std::string encode(char separator = ',', bool include_venue = true) const;
    bool operator==(const Event&) const = default;
};

bool terminal(State state);
bool same_report(const Event& first, const Event& second);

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
    uint64_t venue_cursor = 0;

private:
    std::set<uint64_t> executions_;
};

}  // namespace oms
