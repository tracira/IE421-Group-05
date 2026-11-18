#include "orders.hpp"

namespace oms {
namespace {

std::string_view name(State state) {
    switch (state) {
        case State::open: return "OPEN";
        case State::partial: return "PARTIAL";
        case State::filled: return "FILLED";
        case State::cancelled: return "CANCELLED";
        case State::rejected: return "REJECTED";
    }
    throw std::logic_error("invalid order state");
}

State parse_state(const std::string& value) {
    for (const auto state : {State::open, State::partial, State::filled, State::cancelled,
                             State::rejected}) {
        if (value == name(state)) {
            return state;
        }
    }
    throw CommandError("BAD_STATE");
}

}  // namespace

Event Event::parse(const std::vector<std::string>& words) {
    require(!words.empty(), "BAD_EVENT");
    if (words[0] == "W") {
        require(words.size() == 2, "BAD_EVENT");
        return {'W', {}, {}, 0, number(words[1])};
    }
    if (words[0] == "R") {
        require(words.size() == 5 || words.size() == 7, "BAD_EVENT");
        check_id(words[1]);
        Event event{'R', {}, words[1], number(words[4]), number(words[2]), parse_state(words[3])};
        if (words.size() == 7) {
            check_id(words[5]);
            event.venue_order = words[5];
            event.execution = number(words[6]);
            require(event.execution > 0, "BAD_EXECUTION_ID");
        }
        return event;
    }
    require(words[0] == "S" || words[0] == "C" || words[0] == "F", "BAD_EVENT");
    const char kind = words[0][0];
    require(words.size() == (kind == 'C' ? 3U : 4U) ||
                (kind == 'S' && words.size() == 7), "BAD_EVENT");
    check_id(words[1]);
    check_id(words[2]);
    const auto quantity = kind == 'C' ? 0 : number(words[3]);
    require(kind == 'C' || quantity > 0, "BAD_QUANTITY");
    Event event{kind, words[1], words[2], quantity};
    if (words.size() == 7) {
        check_id(words[4]);
        require(words[5] == "BUY" || words[5] == "SELL", "BAD_SIDE");
        event.instrument = words[4];
        event.side = words[5] == "BUY" ? 'B' : 'S';
        event.price = number(words[6]);
        require(event.price > 0, "BAD_PRICE");
    }
    return event;
}

std::string Event::encode(char separator, bool include_venue) const {
    auto encoded = std::string(1, kind) + separator;
    if (kind == 'W') {
        return encoded + std::to_string(sequence);
    }
    if (kind == 'R') {
        encoded += order + separator + std::to_string(sequence) + separator;
        encoded += name(state);
        encoded += separator + std::to_string(quantity);
        if (include_venue && execution != 0) {
            encoded += separator + venue_order + separator + std::to_string(execution);
        }
        return encoded;
    }
    encoded += id + separator + order;
    if (kind != 'C') {
        encoded += separator + std::to_string(quantity);
    }
    if (!instrument.empty()) {
        encoded += separator + instrument + separator + (side == 'B' ? "BUY" : "SELL") +
                   separator + std::to_string(price);
    }
    return encoded;
}

bool terminal(State state) {
    return state == State::filled || state == State::cancelled || state == State::rejected;
}

bool same_report(const Event& first, const Event& second) {
    return first.order == second.order && first.sequence == second.sequence &&
           first.state == second.state && first.quantity == second.quantity &&
           (first.execution == 0 || second.execution == 0 ||
            (first.execution == second.execution && first.venue_order == second.venue_order));
}

bool Order::terminal() const {
    return !reports.empty() && oms::terminal(reports.back().state);
}

uint64_t Order::filled() const {
    return reports.empty() ? 0 : reports.back().quantity;
}

std::string Order::view() const {
    const auto state = reports.empty() ? "PENDING_NEW" :
                       !cancel_id.empty() && !terminal() ? "PENDING_CANCEL" :
                       name(reports.back().state);
    return "OK " + submission.order + " " + std::string(state) + " " +
           std::to_string(filled()) + " " + std::to_string(submission.quantity) + " " +
           std::to_string(reports.size());
}

const Order& find_order(const Orders& orders, const std::string& id) {
    const auto found = orders.find(id);
    require(found != orders.end(), "UNKNOWN_ORDER");
    return found->second;
}

void OrderBook::verify(const Event& event) const {
    if (event.kind == 'W') {
        require(event.sequence > venue_cursor, "VENUE_CURSOR_REGRESSION");
        return;
    }
    if (event.kind == 'S') {
        require(!orders.contains(event.order), "ORDER_CONFLICT");
        require(!requests.contains(event.id), "REQUEST_CONFLICT");
        return;
    }
    const auto& current = order(event.order);
    if (event.kind == 'C') {
        require(!requests.contains(event.id), "REQUEST_CONFLICT");
        require(!current.terminal(), "ORDER_TERMINAL");
        require(current.cancel_id.empty(), "CANCEL_PENDING");
        return;
    }
    require(event.kind == 'R', "BAD_EVENT");
    require(event.sequence == current.reports.size() + 1, "REPORT_GAP");
    if (event.execution != 0) {
        require(!executions_.contains(event.execution), "EXECUTION_ID_CONFLICT");
        if (!current.reports.empty() && current.reports.back().execution != 0) {
            require(event.venue_order == current.reports.back().venue_order, "VENUE_ORDER_CONFLICT");
        }
    }
    if (current.reports.empty()) {
        require(event.quantity == 0 && (event.state == State::open || event.state == State::rejected),
                "INVALID_TRANSITION");
        return;
    }
    require(!current.terminal(), "ORDER_TERMINAL");
    const auto total = current.submission.quantity;
    const auto filled = current.filled();
    const bool advances = event.quantity > filled;
    require((event.state == State::partial && advances && event.quantity < total) ||
                (event.state == State::filled && advances && event.quantity == total) ||
                (event.state == State::cancelled && event.quantity == filled),
            "INVALID_TRANSITION");
}

void OrderBook::apply(const Event& event) {
    switch (event.kind) {
        case 'S':
            orders.try_emplace(event.order, event);
            requests.emplace(event.id, event);
            break;
        case 'C':
            orders.at(event.order).cancel_id = event.id;
            requests.emplace(event.id, event);
            break;
        case 'R':
            orders.at(event.order).reports.push_back(event);
            if (event.execution != 0) {
                executions_.insert(event.execution);
            }
            break;
        case 'W':
            venue_cursor = event.sequence;
            break;
        default:
            throw std::logic_error("unsupported OMS event");
    }
}

}  // namespace oms
