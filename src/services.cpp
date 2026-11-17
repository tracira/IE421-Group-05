#include "services.hpp"
#include "orders.hpp"
#include "storage.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

namespace oms {
namespace {

Event command_event(std::vector<std::string> words, char kind) {
    words[0] = kind;
    return Event::parse(words);
}

Event log_event(const std::string& payload) {
    auto event = Event::parse(split(payload, ','));
    require(event.encode() == payload, "NONCANONICAL_EVENT");
    return event;
}

struct ExchangeOrderError : CommandError {
    using CommandError::CommandError;
};

std::vector<std::string> exchange_call(const Endpoint& endpoint, const std::string& line) {
    auto words = split(request(endpoint, line));
    if (words.size() == 2 && words[0] == "ERR") {
        const auto& reason = words[1];
        const auto error = "EXCHANGE_" + reason;
        if (reason == "REQUEST_CONFLICT" || reason == "ORDER_CONFLICT" ||
            reason == "UNKNOWN_ORDER" || reason == "REPORT_CURSOR_AHEAD") {
            throw ExchangeOrderError(error);
        }
        throw CommandError(error);
    }
    require(!words.empty() && words[0] == "OK", "BAD_EXCHANGE_REPLY");
    words.erase(words.begin());
    return words;
}

class Exchange {
public:
    Exchange(const std::filesystem::path& path, uint64_t max_quantity)
        : journal_(path), max_quantity_(max_quantity) {
        const auto size = journal_.size();
        for (uint64_t first = 1; first <= size; first += 256) {
            for (const auto& entry : journal_.read(first, std::min(size, first + 255))) {
                if (entry.payload.starts_with("S,")) {
                    auto words = split(entry.payload, ',');
                    require(words.size() == 5 && (words.back() == "A" || words.back() == "J"),
                            "BAD_EXCHANGE_SUBMISSION");
                    const auto decision = words.back();
                    words.pop_back();
                    const auto event = Event::parse(words);
                    require(event.encode() + "," + decision == entry.payload, "NONCANONICAL_EVENT");
                    apply_submission(event, decision == "A" ? State::open : State::rejected);
                    continue;
                }
                const auto event = log_event(entry.payload);
                verify(event);
                apply(event);
            }
        }
    }

    std::optional<std::string> handle(std::string_view line) {
        const auto words = split(line);
        require(!words.empty(), "BAD_COMMAND");
        const auto& command = words[0];
        if (command == "STATUS") {
            require(words.size() == 1, "BAD_COMMAND");
            return "OK EXCHANGE " + std::to_string(orders_.size()) + " " +
                   std::to_string(requests_.size());
        }
        if (command == "GET") {
            require(words.size() == 2, "BAD_COMMAND");
            check_id(words[1]);
            return find_order(orders_, words[1]).view();
        }
        if (command == "NEXT") {
            require(words.size() == 3, "BAD_COMMAND");
            check_id(words[1]);
            const auto& order = find_order(orders_, words[1]);
            const auto after = number(words[2]);
            require(after <= order.reports.size(), "REPORT_CURSOR_AHEAD");
            return after < order.reports.size() ? "OK " + order.reports[after].encode(' ') :
                                                   "OK NONE";
        }
        if (command == "DROP_NEXT") {
            require(words.size() == 2 && (words[1] == "SUBMIT" || words[1] == "CANCEL"),
                    "BAD_COMMAND");
            drop_next_ = words[1];
            return "OK";
        }

        require(command == "SUBMIT" || command == "CANCEL" || command == "FILL", "BAD_COMMAND");
        const auto event = command_event(words, command == "SUBMIT" ? 'S' :
                                                command == "CANCEL" ? 'C' : 'F');
        if (const auto found = requests_.find(event.id); found != requests_.end()) {
            require(found->second.event == event, "REQUEST_CONFLICT");
        } else {
            // Persist the venue's acceptance decision, so replay ignores new simulator settings.
            if (event.kind == 'S') {
                require(!orders_.contains(event.order), "ORDER_CONFLICT");
                const auto state = event.quantity <= max_quantity_ ? State::open : State::rejected;
                const auto payload = event.encode() + (state == State::open ? ",A" : ",J");
                journal_.append(payload);
                apply_submission(event, state);
            } else {
                verify(event);
                journal_.append(event.encode());
                apply(event);
            }
        }
        if (drop_next_ == command) {
            drop_next_.clear();
            return std::nullopt;
        }
        if (event.kind == 'C') {
            return "OK";
        }
        const auto& order = orders_.at(event.order);
        const auto sequence = requests_.at(event.id).report_sequence;
        return "OK " + order.reports.at(sequence - 1).encode(' ');
    }

private:
    struct Receipt {
        Event event;
        uint64_t report_sequence;
    };

    void verify(const Event& event) const {
        require(!requests_.contains(event.id), "REQUEST_CONFLICT");
        const auto& order = find_order(orders_, event.order);
        if (event.kind == 'F') {
            require(!order.terminal(), "ORDER_TERMINAL");
            require(event.quantity <= order.submission.quantity - order.filled(), "BAD_FILL");
        } else {
            require(event.kind == 'C', "BAD_EVENT");
        }
    }

    void apply_submission(const Event& event, State state) {
        auto [order, inserted] = orders_.try_emplace(event.order, event);
        require(inserted && !requests_.contains(event.id), "DUPLICATE_EXCHANGE_SUBMISSION");
        order->second.reports.push_back({'R', {}, event.order, 0, 1, state});
        requests_.emplace(event.id, Receipt{event, 1});
    }

    void apply(const Event& event) {
        auto& order = orders_.at(event.order);
        uint64_t sequence = 0;
        if (!order.terminal()) {
            const bool fill = event.kind == 'F';
            const auto total = order.filled() + (fill ? event.quantity : 0);
            const auto state = fill ? (total == order.submission.quantity ? State::filled :
                                       State::partial) : State::cancelled;
            sequence = order.reports.size() + 1;
            order.reports.push_back({'R', {}, event.order, total, sequence, state});
        }
        requests_.emplace(event.id, Receipt{event, sequence});
    }

    Journal journal_;
    uint64_t max_quantity_;
    Orders orders_;
    std::map<std::string, Receipt, std::less<>> requests_;
    std::string drop_next_;
};

class Replicator {
public:
    Replicator(Journal& journal, const Endpoint& peer, Mode mode)
        : journal_(journal), peer_(peer) {
        if (mode == Mode::async) {
            worker_ = std::thread([this] {
                while (!stopping_) {
                    try {
                        flush();
                    } catch (const TransportError&) {
                    } catch (const CommandError&) {
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                }
            });
        }
    }

    ~Replicator() {
        stopping_ = true;
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    void flush(bool refresh_head = false) {
        std::lock_guard lock(mutex_);
        try {
            if (refresh_head || !cursor_) {
                const auto [index, digest] = receipt(request(peer_, "HEAD"));
                require(index <= journal_.size() && digest == journal_.digest(index), "DIVERGED");
                cursor_ = index;
                confirmed_ = index;
            }
            const auto target = journal_.size();
            while (*cursor_ < target) {
                const auto first = *cursor_ + 1;
                const auto last = std::min(first + 31, target);
                const auto entries = journal_.read(first, last);
                auto frame = "APPEND " + std::to_string(first) + " " +
                             std::to_string(journal_.digest(*cursor_));
                for (const auto& entry : entries) {
                    frame += " " + entry.payload;
                }
                const auto [index, digest] = receipt(request(peer_, frame));
                require(index == last && digest == entries.back().digest, "DIVERGED");
                cursor_ = index;
                confirmed_ = index;
            }
        } catch (...) {
            cursor_.reset();
            throw;
        }
    }

    uint64_t confirmed() const { return confirmed_.load(); }

private:
    static std::pair<uint64_t, uint64_t> receipt(const std::string& line) {
        const auto words = split(line);
        if (words.size() == 2 && words[0] == "ERR") {
            throw CommandError("REPLICA_" + words[1]);
        }
        require(words.size() == 3 && words[0] == "OK", "BAD_REPLICA_REPLY");
        return {number(words[1]), number(words[2])};
    }

    Journal& journal_;
    Endpoint peer_;
    std::mutex mutex_;
    std::optional<uint64_t> cursor_;
    std::atomic<uint64_t> confirmed_{0};
    std::atomic<bool> stopping_{false};
    std::thread worker_;
};

class Oms {
public:
    Oms(const std::filesystem::path& path, const Endpoint& exchange, Role role,
        const std::optional<Endpoint>& peer, Mode mode)
        : journal_(path), marker_(path.string() + ".promoted"), exchange_(exchange),
          role_(std::filesystem::exists(marker_) ? Role::primary : role), mode_(mode) {
        require(role_ == Role::primary || !peer, "BACKUP_CANNOT_HAVE_PEER");
        const auto size = journal_.size();
        for (uint64_t first = 1; first <= size; first += 256) {
            for (const auto& entry : journal_.read(first, std::min(size, first + 255))) {
                const auto event = log_event(entry.payload);
                book_.verify(event);
                book_.apply(event);
            }
        }
        if (peer) {
            replica_ = std::make_unique<Replicator>(journal_, *peer, mode_);
        }
        if (role_ == Role::primary) {
            recover();
        }
    }

    std::string handle(std::string_view line) {
        const auto words = split(line);
        require(!words.empty(), "BAD_COMMAND");
        const auto& command = words[0];
        if (command == "STATUS") {
            require(words.size() == 1, "BAD_COMMAND");
            return std::string("OK ") + (role_ == Role::primary ? "PRIMARY" : "BACKUP") + " " +
                   std::to_string(journal_.size()) + " " +
                   std::to_string(replica_ ? replica_->confirmed() : 0);
        }
        if (command == "PROMOTE") {
            require(words.size() == 1, "BAD_COMMAND");
            if (role_ == Role::backup) {
                create_promotion_marker(marker_);
                role_ = Role::primary;
                recover();
            }
            return "OK PRIMARY";
        }
        if (command == "HEAD" || command == "APPEND") {
            require(role_ == Role::backup, "NOT_BACKUP");
            return command == "HEAD" ? head(words) : append(words);
        }
        if (command == "GET") {
            require(words.size() == 2, "BAD_COMMAND");
            check_id(words[1]);
            sync_if_required();
            return book_.order(words[1]).view();
        }
        require(role_ == Role::primary, "NOT_PRIMARY");
        if (command == "SYNC") {
            require(words.size() == 1 && replica_, "NO_REPLICA");
            replica_->flush(true);
            return "OK " + std::to_string(replica_->confirmed());
        }
        sync_if_required();
        if (command == "RECONCILE") {
            require(words.size() <= 2, "BAD_COMMAND");
            if (words.size() == 2) {
                check_id(words[1]);
                const auto& order = book_.order(words[1]);
                reconcile(order);
                return order.view();
            }
            return reconcile_all();
        }
        if (command == "REPORT") {
            const auto event = command_event(words, 'R');
            report(event);
            return book_.order(event.order).view();
        }
        require(command == "SUBMIT" || command == "CANCEL", "BAD_COMMAND");
        const auto event = command_event(words, command == "SUBMIT" ? 'S' : 'C');
        const auto existing = book_.requests.find(event.id);
        if (existing != book_.requests.end()) {
            require(existing->second == event, "REQUEST_CONFLICT");
            const auto& order = book_.order(event.order);
            reconcile(order);
            return order.view();
        }
        persist(event);
        const auto& order = book_.order(event.order);
        ensure_submission(order);
        if (event.kind == 'C') {
            finish_cancel(order);
        }
        return order.view();
    }

private:
    void sync_if_required() {
        if (mode_ == Mode::sync && replica_) {
            replica_->flush();
        }
    }

    void persist(const Event& event) {
        book_.verify(event);
        journal_.append(event.encode());
        book_.apply(event);
        sync_if_required();
    }

    std::string prefix_reply(uint64_t index) const {
        return "OK " + std::to_string(index) + " " + std::to_string(journal_.digest(index));
    }

    std::string head(const std::vector<std::string>& words) const {
        require(words.size() == 1, "BAD_COMMAND");
        return prefix_reply(journal_.size());
    }

    std::string append(const std::vector<std::string>& words) {
        require(words.size() >= 4 && words.size() <= 35, "BAD_APPEND");
        auto index = number(words[1]);
        const auto existing = journal_.size();
        require(index > 0 && index - 1 <= existing, "LOG_GAP");
        require(number(words[2]) == journal_.digest(index - 1), "DIVERGED");
        for (size_t offset = 3; offset < words.size(); ++offset, ++index) {
            const auto& payload = words[offset];
            if (index <= existing) {
                require(journal_.read(index, index).front().payload == payload, "DIVERGED");
            } else {
                persist(log_event(payload));
            }
        }
        return prefix_reply(index - 1);
    }

    void report(const Event& event) {
        const auto& order = book_.order(event.order);
        require(event.sequence > 0, "BAD_SEQUENCE");
        if (event.sequence <= order.reports.size()) {
            require(order.reports[event.sequence - 1] == event, "REPORT_CONFLICT");
        } else {
            persist(event);
        }
    }

    void ensure_submission(const Order& order) {
        if (!order.reports.empty()) {
            return;
        }
        const auto& event = order.submission;
        const auto words = exchange_call(exchange_, "SUBMIT " + event.id + " " + event.order +
                                                    " " + std::to_string(event.quantity));
        const auto reply = Event::parse(words);
        require(reply.kind == 'R' && reply.order == event.order, "BAD_EXCHANGE_REPLY");
        report(reply);
    }

    void drain_reports(const Order& order) {
        while (!order.terminal()) {
            const auto words = exchange_call(exchange_, "NEXT " + order.submission.order + " " +
                                                        std::to_string(order.reports.size()));
            if (words.size() == 1 && words.front() == "NONE") {
                return;
            }
            const auto reply = Event::parse(words);
            require(reply.kind == 'R' && reply.order == order.submission.order &&
                        reply.sequence == order.reports.size() + 1, "BAD_EXCHANGE_REPLY");
            report(reply);
        }
    }

    void finish_cancel(const Order& order) {
        if (order.terminal() || order.cancel_id.empty()) {
            return;
        }
        const auto words = exchange_call(exchange_, "CANCEL " + order.cancel_id + " " +
                                                    order.submission.order);
        require(words.empty(), "BAD_EXCHANGE_REPLY");
        drain_reports(order);
    }

    void reconcile(const Order& order) {
        ensure_submission(order);
        drain_reports(order);
        finish_cancel(order);
    }

    std::string reconcile_all() {
        // Bound the diagnostics so even a large failure summary fits on one TCP line.
        constexpr size_t detail_limit = 100;
        size_t succeeded = 0;
        size_t failed = 0;
        std::string details;
        for (const auto& [id, order] : book_.orders) {
            try {
                reconcile(order);
                ++succeeded;
            } catch (const ExchangeOrderError& error) {
                ++failed;
                std::cerr << "Reconciliation failed for order " << id << ": " << error.what()
                          << '\n';
                if (failed <= detail_limit) {
                    details += " " + id + "=" + error.what();
                }
            }
        }
        auto reply = "OK " + std::to_string(succeeded);
        if (failed > 0) {
            reply += " FAILED " + std::to_string(failed) + details;
        }
        if (failed > detail_limit) {
            reply += " OMITTED " + std::to_string(failed - detail_limit);
        }
        return reply;
    }

    void recover() {
        try {
            sync_if_required();
            reconcile_all();
        } catch (const TransportError& error) {
            std::cerr << "Recovery reconciliation deferred: " << error.what() << '\n';
        } catch (const CommandError& error) {
            std::cerr << "Recovery reconciliation deferred: " << error.what() << '\n';
        }
    }

    Journal journal_;
    std::filesystem::path marker_;
    Endpoint exchange_;
    Role role_;
    Mode mode_;
    OrderBook book_;
    std::unique_ptr<Replicator> replica_;
};

}  // namespace

void run_exchange(const Endpoint& listen, const std::filesystem::path& wal,
                  uint64_t max_quantity) {
    Exchange exchange(wal, max_quantity);
    serve(listen, [&](std::string_view command) { return exchange.handle(command); });
}

void run_oms(const Endpoint& listen, const std::filesystem::path& wal, const Endpoint& exchange,
             Role role, const std::optional<Endpoint>& peer, Mode mode) {
    Oms node(wal, exchange, role, peer, mode);
    serve(listen, [&](std::string_view command) { return node.handle(command); });
}

}  // namespace oms
