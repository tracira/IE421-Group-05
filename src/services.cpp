#include "services.hpp"
#include "orders.hpp"
#include "storage.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <iterator>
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
    Exchange(const std::filesystem::path& path, uint64_t max_quantity, std::string session)
        : journal_(path), max_quantity_(max_quantity), session_(std::move(session)) {
        const auto size = journal_.size();
        if (size == 0 && !session_.empty()) {
            journal_.append("V," + session_);
        } else if (size > 0) {
            const auto header = journal_.read(1, 1).front().payload;
            if (session_.empty()) {
                require(!header.starts_with("V,"), "GATEWAY_SESSION_MISMATCH");
            } else {
                require(header == "V," + session_, "GATEWAY_SESSION_MISMATCH");
            }
        }
        for (uint64_t first = session_.empty() ? 1 : 2; first <= size; first += 256) {
            for (const auto& entry : journal_.read(first, std::min(size, first + 255))) {
                if (entry.payload.starts_with("G,")) {
                    const auto words = split(entry.payload, ',');
                    require(!session_.empty() && words.size() == 3, "BAD_GATEWAY_WAL");
                    check_id(words[2]);
                    const auto term = number(words[1]);
                    require(term > gateway_term_, "BAD_GATEWAY_WAL");
                    gateway_term_ = term;
                    gateway_owner_ = words[2];
                    continue;
                }
                if (entry.payload.starts_with("S,")) {
                    auto words = split(entry.payload, ',');
                    require((words.size() == 5 || words.size() == 8) &&
                                (words.back() == "A" || words.back() == "J"),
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
        auto words = split(line);
        require(!words.empty(), "BAD_COMMAND");
        bool fenced = false;
        if (words[0] == "FENCED") {
            require(words.size() >= 5 && !session_.empty() && words[1] == session_,
                    "GATEWAY_SESSION_MISMATCH");
            require(gateway_term_ > 0 && number(words[2]) == gateway_term_ &&
                        words[3] == gateway_owner_, "STALE_GATEWAY");
            words.erase(words.begin(), words.begin() + 4);
            require(words[0] == "SUBMIT" || words[0] == "CANCEL", "BAD_GATEWAY_COMMAND");
            fenced = true;
        }
        const auto& command = words[0];
        if (command == "GATEWAY_CLAIM") {
            return claim_gateway(words);
        }
        if (command == "VENUE_HEAD") {
            require(words.size() == 1, "BAD_COMMAND");
            return "OK " + std::to_string(feed_.size());
        }
        if (command == "VENUE_NEXT") {
            require(words.size() == 2, "BAD_COMMAND");
            const auto after = number(words[1]);
            require(after <= feed_.size(), "VENUE_CURSOR_AHEAD");
            return after == feed_.size() ? "OK NONE" :
                "OK " + std::to_string(after + 1) + " " + feed_[after].encode();
        }
        if (command == "INSTRUMENT_CUT") {
            require(words.size() == 3, "BAD_COMMAND");
            const auto after = number(words[2]);
            const auto through = feed_.size();
            const auto [first, end] = instrument_range(words[1], after, through);
            return "OK " + std::to_string(through) + " " + std::to_string(end - first);
        }
        if (command == "INSTRUMENT_EVENTS") {
            require(words.size() == 4, "BAD_COMMAND");
            const auto [first, end] = instrument_range(words[1], number(words[2]), number(words[3]));
            std::string rows = "OK";
            const auto page_end = first + std::min<size_t>(end - first, VenueConfig::instrument_page_size);
            for (auto it = first; it != page_end; ++it) {
                rows += " " + std::to_string(*it) + " " + feed_[*it - 1].encode();
            }
            return rows;
        }
        if (command == "OPEN_AT") {
            require(words.size() == 3, "BAD_COMMAND");
            const auto rows = open_page(number(words[1]), number(words[2]), 1);
            return rows == "OK" ? "OK NONE" : rows;
        }
        if (command == "OPEN_PAGE") {
            require(words.size() == 4, "BAD_COMMAND");
            const auto limit = number(words[3]);
            require(limit >= 1 && limit <= VenueConfig::max_snapshot_page,
                    "BAD_SNAPSHOT_PAGE_SIZE");
            return open_page(number(words[1]), number(words[2]), limit);
        }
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
            const bool identified = words.size() == 4 && words[3] == "IDENTIFIED";
            require(words.size() == 3 || identified, "BAD_COMMAND");
            check_id(words[1]);
            const auto& order = find_order(orders_, words[1]);
            const auto after = number(words[2]);
            require(after <= order.reports.size(), "REPORT_CURSOR_AHEAD");
            return after < order.reports.size() ? "OK " + order.reports[after].encode(' ', identified) :
                                                   "OK NONE";
        }
        if (command == "DROP_NEXT") {
            require(words.size() == 2 && (words[1] == "SUBMIT" || words[1] == "CANCEL"),
                    "BAD_COMMAND");
            drop_next_ = words[1];
            return "OK";
        }

        require(command == "SUBMIT" || command == "CANCEL" || command == "FILL", "BAD_COMMAND");
        require(session_.empty() || fenced || command == "FILL", "GATEWAY_REQUIRED");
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
        return "OK " + order.reports.at(sequence - 1).encode(' ', fenced);
    }

private:
    using FeedPositions = std::vector<uint64_t>;

    std::pair<FeedPositions::const_iterator, FeedPositions::const_iterator>
    instrument_range(const std::string& instrument, uint64_t after, uint64_t through) const {
        check_id(instrument);
        require(after <= through && through <= feed_.size(), "VENUE_CURSOR_AHEAD");
        static const FeedPositions empty;
        const auto entry = instrument_feed_.find(instrument);
        const auto& positions = entry == instrument_feed_.end() ? empty : entry->second;
        const auto first = std::upper_bound(positions.begin(), positions.end(), after);
        return {first, std::upper_bound(first, positions.end(), through)};
    }

    void publish(const std::string& instrument, Event event) {
        feed_.push_back(std::move(event));
        if (!instrument.empty()) {
            instrument_feed_[instrument].push_back(feed_.size());
        }
    }

    struct Receipt {
        Event event;
        uint64_t report_sequence;
    };

    std::string claim_gateway(const std::vector<std::string>& words) {
        require(words.size() == 4 && !session_.empty() && words[1] == session_,
                "GATEWAY_SESSION_MISMATCH");
        const auto term = number(words[2]);
        check_id(words[3]);
        require(term > 0 && (term > gateway_term_ ||
                    (term == gateway_term_ && words[3] == gateway_owner_)), "STALE_GATEWAY");
        if (term > gateway_term_) {
            journal_.append("G," + std::to_string(term) + "," + words[3]);
            gateway_term_ = term;
            gateway_owner_ = words[3];
        }
        return "OK";
    }

    std::string open_page(uint64_t after, uint64_t through, uint64_t limit) const {
        require(after <= through && through <= feed_.size(), "VENUE_CURSOR_AHEAD");
        std::string rows = "OK";
        for (auto index = after; index < through; ++index) {
            const auto& entry = feed_[index];
            if (entry.kind != 'S') {
                continue;
            }
            const auto& reports = orders_.at(entry.order).reports;
            const auto next = std::upper_bound(reports.begin(), reports.end(), through,
                [](uint64_t watermark, const Event& report) {
                    return watermark < report.execution;
                });
            if (next != reports.begin() && !terminal(std::prev(next)->state)) {
                rows += " " + std::to_string(index + 1) + " " + entry.encode() + " " +
                        std::prev(next)->encode();
                if (--limit == 0) {
                    break;
                }
            }
        }
        return rows;
    }

    void publish_report(Order& order, Event report) {
        report.venue_order = order.reports.empty() ? "venue-" + std::to_string(feed_.size()) :
                                                    order.reports.front().venue_order;
        report.execution = feed_.size() + 1;
        order.reports.push_back(report);
        publish(order.submission.instrument, std::move(report));
    }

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
        publish(event.instrument, event);
        publish_report(order->second, {'R', {}, event.order, 0, 1, state});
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
            publish_report(order, {'R', {}, event.order, total, sequence, state});
        }
        requests_.emplace(event.id, Receipt{event, sequence});
    }

    Journal journal_;
    uint64_t max_quantity_;
    Orders orders_;
    std::map<std::string, Receipt, std::less<>> requests_;
    std::string drop_next_;
    std::vector<Event> feed_;
    std::map<std::string, FeedPositions> instrument_feed_;
    std::string session_;
    uint64_t gateway_term_ = 0;
    std::string gateway_owner_;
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
    struct RecoveryTrace {
        struct Stage {
            uint64_t ns = 0;
            uint64_t requests = 0;

            std::string view() const {
                return " " + std::to_string(ns) + " " + std::to_string(requests);
            }
        };

        bool ran = false;
        Stage replay;
        Stage snapshot;
        Stage reconcile;

        std::string view() const {
            return " RECOVERY " + std::to_string(ran) + replay.view() +
                   snapshot.view() + reconcile.view();
        }
    };

    struct ProcessingTrace {
        using Clock = std::chrono::steady_clock;
        Clock::time_point start = Clock::now();
        uint64_t intent_begin = 0;
        uint64_t intent = 0;
        uint64_t send = 0;
        uint64_t reply = 0;
        uint64_t report = 0;

        uint64_t elapsed() const {
            return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start)
                .count();
        }

        std::string view() const {
            return " TRACE " + std::to_string(intent_begin) + " " + std::to_string(intent) + " " +
                   std::to_string(send) + " " + std::to_string(reply) + " " +
                   std::to_string(report) + " " + std::to_string(elapsed());
        }
    };

public:
    Oms(const std::filesystem::path& path, const Endpoint& exchange, Role role,
        const std::optional<Endpoint>& peer, Mode mode, std::optional<RaftConfig> raft,
        VenueConfig venue)
        : marker_(path.string() + ".promoted"), exchange_(exchange), role_(role), mode_(mode),
          venue_config_(std::move(venue)), gateway_owner_(raft ? raft->id : std::string{}) {
        if (raft) {
            raft_ = std::make_unique<Raft>(path, std::move(*raft));
            apply_committed();
            return;
        }
        if (std::filesystem::exists(marker_)) {
            role_ = Role::primary;
        }
        require(role_ == Role::primary || !peer, "BACKUP_CANNOT_HAVE_PEER");
        journal_ = std::make_unique<Journal>(path);
        const auto size = journal_->size();
        for (uint64_t first = 1; first <= size; first += 256) {
            for (const auto& entry : journal_->read(first, std::min(size, first + 255))) {
                const auto event = log_event(entry.payload);
                book_.verify(event);
                book_.apply(event);
            }
        }
        if (peer) {
            replica_ = std::make_unique<Replicator>(*journal_, *peer, mode_);
        }
        if (role_ == Role::primary) {
            safe_to_submit_ = recover();
        }
    }

    std::string handle(std::string_view line, ProcessingTrace* trace = nullptr,
                       RecoveryTrace* recovery = nullptr) {
        if (line == "PROFILE READY") {
            require(raft_ && venue_config_.recovery, "RECOVERY_PROFILE_REQUIRES_VENUE_RAFT");
            RecoveryTrace measurement;
            const auto result = handle("READY", nullptr, &measurement);
            return result + measurement.view();
        }
        if (line.starts_with("PROFILE SUBMIT ")) {
            ProcessingTrace measurement;
            const auto result = handle(line.substr(8), &measurement);
            return result + measurement.view();
        }
        const auto words = split(line);
        require(!words.empty(), "BAD_COMMAND");
        const auto& command = words[0];
        const bool scoped = venue_config_.selective_recovery &&
            (command == "SUBMIT" || ((command == "READY" || command == "RISK") && words.size() == 2));
        if (command == "STATUS") {
            require(words.size() == 1, "BAD_COMMAND");
            if (raft_) {
                return raft_->status();
            }
            return std::string("OK ") + (role_ == Role::primary ? "PRIMARY" : "BACKUP") + " " +
                   std::to_string(journal_->size()) + " " +
                   std::to_string(replica_ ? replica_->confirmed() : 0);
        }
        if (raft_) {
            if (command == "RAFT_STATS") {
                require(words.size() == 1, "BAD_COMMAND");
                return raft_->rpc_stats();
            }
            if (command == "INSPECT") {
                require(words.size() == 2, "BAD_COMMAND");
                check_id(words[1]);
                apply_committed();
                return book_.order(words[1]).view();
            }
            require(command == "GET" || command == "RECONCILE" || command == "REPORT" ||
                        command == "SUBMIT" || command == "CANCEL" || command == "READY" ||
                        command == "RISK", "BAD_RAFT_CLIENT_COMMAND");
            begin_raft_request(command == "GET" || command == "RECONCILE" ||
                               command == "READY" || command == "RISK", recovery, scoped);
        }
        if (command == "PROMOTE") {
            require(words.size() == 1, "BAD_COMMAND");
            if (role_ == Role::backup) {
                create_promotion_marker(marker_);
                role_ = Role::primary;
                safe_to_submit_ = recover();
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
        require(raft_ || role_ == Role::primary, "NOT_PRIMARY");
        if (command == "READY" || command == "RISK") {
            require(venue_config_.recovery, "VENUE_RECOVERY_DISABLED");
            if (command == "READY") {
                if (scoped) {
                    refresh_instrument(words[1]);
                    return "OK READY " + words[1];
                }
                require(words.size() == 1, "BAD_COMMAND");
                refresh_before_submit(true);
                return "OK READY";
            }
            require(words.size() == 2, "BAD_COMMAND");
            check_id(words[1]);
            if (scoped) {
                refresh_instrument(words[1]);
            }
            return exposure(book_.orders, words[1]).view(words[1]);
        }
        if (command == "SYNC") {
            require(words.size() == 1 && replica_, "NO_REPLICA");
            replica_->flush(true);
            return "OK " + std::to_string(replica_->confirmed());
        }
        sync_if_required();
        if (command == "RECONCILE") {
            require(words.size() <= 2, "BAD_COMMAND");
            if (venue_config_.recovery) {
                sync_venue_feed();
            }
            if (words.size() == 2) {
                check_id(words[1]);
                const auto& order = book_.order(words[1]);
                reconcile(order);
                return order.view();
            }
            return reconcile_all();
        }
        if (command == "REPORT") {
            require(!venue_config_.recovery, "USE_VENUE_REPORT_STREAM");
            const auto event = command_event(words, 'R');
            if (raft_ && event.sequence <= book_.order(event.order).reports.size()) {
                raft_->confirm_read(raft_term_);
                apply_committed();
            }
            report(event);
            return book_.order(event.order).view();
        }
        require(command == "SUBMIT" || command == "CANCEL", "BAD_COMMAND");
        const auto event = command_event(words, command == "SUBMIT" ? 'S' : 'C');
        if (scoped) {
            require(!event.instrument.empty(), "RISK_REQUIRES_INSTRUMENT_SIDE_PRICE");
            refresh_instrument(event.instrument);
        } else if (event.kind == 'S' && venue_config_.recovery) {
            refresh_before_submit();
        }
        const auto existing = book_.requests.find(event.id);
        if (existing != book_.requests.end()) {
            require(existing->second == event, "REQUEST_CONFLICT");
            if (raft_) {
                raft_->confirm_read(raft_term_);
                apply_committed();
            }
            const auto& order = book_.order(event.order);
            reconcile(order);
            return order.view();
        }
        if (event.kind == 'S' && !venue_config_.gateway_session.empty()) {
            check_trade_risk(event, book_.orders, venue_config_.limits);
            if (venue_config_.limits.desk_limit) {
                check_desk_risk(event, scoped);
            }
        }
        if (trace) {
            trace->intent_begin = trace->elapsed();
        }
        persist(event);
        if (trace) {
            trace->intent = trace->elapsed();
        }
        const auto& order = book_.order(event.order);
        ensure_submission(order, trace, event.kind == 'S');
        if (event.kind == 'C') {
            finish_cancel(order);
        }
        return order.view();
    }

private:
    void apply_committed() {
        for (const auto& payload : raft_->committed_after(applied_)) {
            if (payload != raft_noop) {
                const auto event = log_event(payload);
                book_.verify(event);
                book_.apply(event);
            }
            ++applied_;
        }
    }

    void begin_raft_request(bool confirm_quorum, RecoveryTrace* recovery, bool scoped) {
        raft_term_ = raft_->ready(confirm_quorum);
        apply_committed();
        if (!scoped && (reconciled_term_ != raft_term_ || (venue_config_.recovery && !safe_to_submit_))) {
            safe_to_submit_ = recover(recovery);
            if (safe_to_submit_) {
                reconciled_term_ = raft_term_;
            }
            raft_->check_leader(raft_term_);
        }
    }

    void require_ready() {
        if (!raft_ && !safe_to_submit_) {
            safe_to_submit_ = recover();
        }
        require(safe_to_submit_, "RECOVERY_PENDING");
    }

    void refresh_before_submit(bool verify_gateway = false) {
        require_ready();
        safe_to_submit_ = false;
        if (verify_gateway) {
            claim_gateway();
        }
        sync_venue_feed();
        safe_to_submit_ = true;
    }

    void sync_if_required() {
        if (mode_ == Mode::sync && replica_) {
            replica_->flush();
        }
    }

    void persist(const Event& event) {
        book_.verify(event);
        if (raft_) {
            raft_->propose(event.encode(), raft_term_);
            apply_committed();
            return;
        }
        journal_->append(event.encode());
        book_.apply(event);
        sync_if_required();
    }

    std::string prefix_reply(uint64_t index) const {
        return "OK " + std::to_string(index) + " " + std::to_string(journal_->digest(index));
    }

    std::string head(const std::vector<std::string>& words) const {
        require(words.size() == 1, "BAD_COMMAND");
        return prefix_reply(journal_->size());
    }

    std::string append(const std::vector<std::string>& words) {
        require(words.size() >= 4 && words.size() <= 35, "BAD_APPEND");
        auto index = number(words[1]);
        const auto existing = journal_->size();
        require(index > 0 && index - 1 <= existing, "LOG_GAP");
        require(number(words[2]) == journal_->digest(index - 1), "DIVERGED");
        for (size_t offset = 3; offset < words.size(); ++offset, ++index) {
            const auto& payload = words[offset];
            if (index <= existing) {
                require(journal_->read(index, index).front().payload == payload, "DIVERGED");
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
            require(same_report(order.reports[event.sequence - 1], event), "REPORT_CONFLICT");
        } else {
            persist(event);
        }
    }

    std::vector<std::string> venue(const std::string& command) const {
        if (raft_) {
            raft_->check_leader(raft_term_);
        }
        ++venue_requests_;
        return exchange_call(exchange_, command);
    }

    void claim_gateway() {
        if (venue_config_.gateway_session.empty()) {
            return;
        }
        const auto reply = venue("GATEWAY_CLAIM " + venue_config_.gateway_session + " " +
                                std::to_string(raft_term_) + " " + gateway_owner_);
        require(reply.empty(), "BAD_EXCHANGE_REPLY");
        claimed_term_ = raft_term_;
    }

    std::vector<std::string> venue_trade(std::string command) const {
        if (!venue_config_.gateway_session.empty()) {
            require(claimed_term_ == raft_term_ && claimed_term_ != 0, "GATEWAY_NOT_READY");
            command = "FENCED " + venue_config_.gateway_session + " " + std::to_string(raft_term_) +
                      " " + gateway_owner_ + " " + command;
        }
        return venue(command);
    }

    uint64_t sync_venue_feed() {
        const auto position = venue("VENUE_HEAD");
        require(position.size() == 1, "BAD_VENUE_FEED");
        const auto head = number(position.front());
        require(head >= book_.venue_cursor, "VENUE_CURSOR_AHEAD");
        for (auto cursor = book_.venue_cursor; cursor < head; ++cursor) {
            const auto row = venue("VENUE_NEXT " + std::to_string(cursor));
            require(row.size() == 2 && number(row[0]) == cursor + 1, "BAD_VENUE_FEED");
            apply_venue_event(log_event(row[1]), cursor + 1);
        }
        if (head > book_.venue_cursor) {
            persist({'W', {}, {}, 0, head});
        }
        return head;
    }

    void apply_venue_event(const Event& event, uint64_t position) {
        if (event.kind == 'S') {
            if (const auto found = book_.orders.find(event.order); found != book_.orders.end()) {
                require(found->second.submission == event, "VENUE_SUBMISSION_CONFLICT");
            } else {
                persist(event);
            }
        } else {
            require(event.kind == 'R' && event.execution == position, "BAD_VENUE_FEED");
            report(event);
        }
    }

    void check_desk_risk(const Event& event, bool scoped) {
        const auto limit = *venue_config_.limits.desk_limit;
        require(event.quantity <= limit, "RISK_DESK_EXPOSURE");
        auto budget = limit - event.quantity;
        const auto totals = desk_exposures(book_.orders);
        struct UncertainSymbol {
            std::string symbol;
            uint64_t floor;
            uint64_t residual;
        };
        std::vector<UncertainSymbol> uncertain;
        // Charge the unavoidable part first. Only the residual can be released by replay.
        for (const auto& [symbol, risk] : totals) {
            const auto upper = risk.reserved();
            const auto floor = scoped && symbol != event.instrument ? risk.minimum_position() : upper;
            require(floor <= budget, "RISK_DESK_EXPOSURE");
            budget -= floor;
            if (upper > floor) {
                uncertain.push_back({symbol, floor, upper - floor});
            }
        }
        // Cache the remaining upper bounds. A positive order leaves budget < limit,
        // so saturation at limit preserves every comparison without overflowing.
        std::vector<uint64_t> suffix(uncertain.size() + 1);
        for (size_t i = uncertain.size(); i > 0; --i) {
            suffix[i - 1] = suffix[i] + std::min(limit - suffix[i], uncertain[i - 1].residual);
        }
        for (size_t i = 0; i < uncertain.size() && suffix[i] > budget; ++i) {
            const auto& [symbol, floor, residual] = uncertain[i];
            refresh_instrument(symbol);
            const auto observed = exposure(book_.orders, symbol).reserved();
            require(observed >= floor && observed - floor <= residual, "DESK_BOUND_CONFLICT");
            require(observed - floor <= budget, "RISK_DESK_EXPOSURE");
            budget -= observed - floor;
        }
    }

    void refresh_instrument(const std::string& instrument) {
        check_id(instrument);
        if (instrument_term_ != raft_term_) {
            claim_gateway();
            instrument_cursors_.clear();
            instrument_term_ = raft_term_;
        }
        auto& verified = instrument_cursors_[instrument];
        auto cursor = std::max(verified, book_.venue_cursor);
        const auto cut = venue("INSTRUMENT_CUT " + instrument + " " + std::to_string(cursor));
        require(cut.size() == 2, "BAD_INSTRUMENT_CUT");
        const auto through = number(cut[0]);
        auto remaining = number(cut[1]);
        require(through >= cursor && remaining <= through - cursor, "BAD_INSTRUMENT_CUT");
        while (remaining > 0) {
            const auto page = venue("INSTRUMENT_EVENTS " + instrument + " " +
                                    std::to_string(cursor) + " " + std::to_string(through));
            const auto entries = std::min<uint64_t>(remaining, VenueConfig::instrument_page_size);
            require(page.size() == 2 * entries, "BAD_INSTRUMENT_PAGE");
            for (size_t row = 0; row < page.size(); row += 2) {
                const auto position = number(page[row]);
                require(cursor < position && position <= through, "BAD_INSTRUMENT_PAGE");
                const auto event = log_event(page[row + 1]);
                const auto& symbol = event.kind == 'S' ? event.instrument :
                    book_.order(event.order).submission.instrument;
                require(symbol == instrument, "VENUE_INSTRUMENT_CONFLICT");
                apply_venue_event(event, position);
                cursor = position;
            }
            remaining -= entries;
        }
        // Resolve uncertain effects using their committed request IDs. Already
        // established orders are covered by the complete instrument feed.
        for (const auto& [id, order] : book_.orders) {
            if (order.submission.instrument == instrument && !order.terminal() &&
                (order.reports.empty() || !order.cancel_id.empty())) {
                reconcile(order);
            }
        }
        verified = through;
    }

    void verify_open_orders(uint64_t watermark) const {
        uint64_t cursor = 0;
        size_t count = 0;
        const auto page_size = venue_config_.snapshot_page;
        while (cursor < watermark) {
            const auto range = std::to_string(cursor) + " " + std::to_string(watermark);
            const auto page = page_size == 1 ? venue("OPEN_AT " + range) :
                venue("OPEN_PAGE " + range + " " + std::to_string(page_size));
            if (page_size == 1 && page.size() == 1 && page.front() == "NONE") {
                break;
            }
            const auto entries = page.size() / 3;
            require(page.size() % 3 == 0 && entries <= page_size &&
                        (page_size != 1 || entries == 1), "BAD_VENUE_SNAPSHOT");
            for (size_t row = 0; row < page.size(); row += 3) {
                const auto next = number(page[row]);
                require(cursor < next && next <= watermark, "BAD_VENUE_SNAPSHOT");
                const auto submission = log_event(page[row + 1]);
                const auto report = log_event(page[row + 2]);
                require(submission.kind == 'S' && report.kind == 'R' && report.execution > 0 &&
                            report.execution <= watermark && !terminal(report.state),
                        "BAD_VENUE_SNAPSHOT");
                const auto& local = book_.order(submission.order);
                require(local.submission == submission && !local.reports.empty() &&
                            same_report(local.reports.back(), report), "VENUE_SNAPSHOT_CONFLICT");
                cursor = next;
                ++count;
            }
            if (entries < page_size) {
                break;
            }
        }
        const auto known_open = std::count_if(book_.orders.begin(), book_.orders.end(),
            [](const auto& entry) {
                return !entry.second.reports.empty() && !entry.second.terminal();
            });
        require(count == static_cast<size_t>(known_open), "VENUE_SNAPSHOT_CONFLICT");
    }

    void ensure_submission(const Order& order, ProcessingTrace* trace = nullptr,
                           bool risk_checked = false) {
        if (!order.reports.empty()) {
            return;
        }
        const auto& event = order.submission;
        if (!risk_checked && !venue_config_.gateway_session.empty()) {
            check_trade_risk(event, book_.orders, venue_config_.limits, true);
        }
        if (trace) {
            trace->send = trace->elapsed();
        }
        const auto words = venue_trade("SUBMIT " + event.encode(' ').substr(2));
        if (trace) {
            trace->reply = trace->elapsed();
        }
        const auto reply = Event::parse(words);
        require(reply.kind == 'R' && reply.order == event.order, "BAD_EXCHANGE_REPLY");
        report(reply);
        if (trace) {
            trace->report = trace->elapsed();
        }
    }

    void drain_reports(const Order& order) {
        while (!order.terminal()) {
            const auto words = venue("NEXT " + order.submission.order + " " +
                                     std::to_string(order.reports.size()) +
                                     (venue_config_.recovery ? " IDENTIFIED" : ""));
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
        const auto words = venue_trade("CANCEL " + order.cancel_id + " " + order.submission.order);
        require(words.empty(), "BAD_EXCHANGE_REPLY");
        drain_reports(order);
    }

    void reconcile(const Order& order) {
        ensure_submission(order);
        drain_reports(order);
        finish_cancel(order);
    }

    std::string reconcile_all(bool require_clean = false) {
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
        require(!require_clean || failed == 0, "VENUE_RECONCILIATION_INCOMPLETE");
        auto reply = "OK " + std::to_string(succeeded);
        if (failed > 0) {
            reply += " FAILED " + std::to_string(failed) + details;
        }
        if (failed > detail_limit) {
            reply += " OMITTED " + std::to_string(failed - detail_limit);
        }
        return reply;
    }

    void measure_recovery(auto action, RecoveryTrace::Stage* stage) {
        if (!stage) {
            action();
            return;
        }
        const auto requests = venue_requests_;
        const auto start = std::chrono::steady_clock::now();
        action();
        stage->ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count();
        stage->requests = venue_requests_ - requests;
    }

    bool recover(RecoveryTrace* trace = nullptr) {
        try {
            sync_if_required();
            if (venue_config_.recovery) {
                claim_gateway();
                uint64_t watermark = 0;
                measure_recovery([&] { watermark = sync_venue_feed(); },
                                 trace ? &trace->replay : nullptr);
                measure_recovery([&] { verify_open_orders(watermark); },
                                 trace ? &trace->snapshot : nullptr);
            }
            measure_recovery([&] { reconcile_all(venue_config_.recovery); },
                             trace ? &trace->reconcile : nullptr);
            if (trace) {
                trace->ran = true;
            }
            return true;
        } catch (const TransportError& error) {
            std::cerr << "Recovery reconciliation deferred: " << error.what() << '\n';
        } catch (const CommandError& error) {
            std::cerr << "Recovery reconciliation deferred: " << error.what() << '\n';
        }
        return false;
    }

    std::unique_ptr<Journal> journal_;
    std::filesystem::path marker_;
    Endpoint exchange_;
    Role role_;
    Mode mode_;
    OrderBook book_;
    std::unique_ptr<Replicator> replica_;
    std::unique_ptr<Raft> raft_;
    uint64_t applied_ = 0;
    uint64_t raft_term_ = 0;
    uint64_t reconciled_term_ = 0;
    VenueConfig venue_config_;
    std::string gateway_owner_;
    uint64_t claimed_term_ = 0;
    uint64_t instrument_term_ = 0;
    std::map<std::string, uint64_t> instrument_cursors_;
    // Only the OMS client listener executes venue RPCs, one request at a time.
    mutable uint64_t venue_requests_ = 0;
    bool safe_to_submit_ = false;
};

}  // namespace

void run_exchange(const Endpoint& listen, const std::filesystem::path& wal,
                  uint64_t max_quantity, const std::string& gateway_session) {
    Exchange exchange(wal, max_quantity, gateway_session);
    serve(listen, [&](std::string_view command) { return exchange.handle(command); });
}

void run_oms(const Endpoint& listen, const std::filesystem::path& wal, const Endpoint& exchange,
             Role role, const std::optional<Endpoint>& peer, Mode mode,
             std::optional<RaftConfig> raft, VenueConfig venue) {
    TcpListener client(listen);
    Oms node(wal, exchange, role, peer, mode, std::move(raft), std::move(venue));
    client.serve([&](std::string_view command) { return node.handle(command); });
}

}  // namespace oms
